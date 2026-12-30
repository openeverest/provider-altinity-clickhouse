// Copyright (C) 2026 The OpenEverest Contributors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package provider

import (
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"helm.sh/helm/v3/pkg/chart/loader"
	"helm.sh/helm/v3/pkg/chartutil"
	"helm.sh/helm/v3/pkg/engine"
	"sigs.k8s.io/yaml"

	"github.com/openeverest/provider-altinity-clickhouse/internal/common"
)

const (
	chartDir         = "../../charts/provider-altinity-clickhouse"
	providerTemplate = "provider-altinity-clickhouse/templates/provider.yaml"
	presetsTemplate  = "provider-altinity-clickhouse/templates/clusterinstancepresets.yaml"
)

// renderChart renders the chart's templates with the values of values.yaml
// and the given presets in place of its own, and returns the rendered
// manifests by template path. The operator subchart is left out: the tests
// read the provider's own templates, and need neither the network nor a
// helm binary.
func renderChart(t *testing.T, presets []map[string]any) (map[string]string, error) {
	t.Helper()
	ch, err := loader.Load(chartDir)
	require.NoError(t, err)
	ch.Metadata.Dependencies = nil

	values := map[string]any{}
	if presets != nil {
		values["presets"] = presets
	}
	vals, err := chartutil.ToRenderValues(ch, values,
		chartutil.ReleaseOptions{Name: "provider-altinity-clickhouse", Namespace: "provider-system", IsInstall: true},
		chartutil.DefaultCapabilities)
	require.NoError(t, err)
	return engine.Render(ch, vals)
}

// valuesPresets returns the presets of values.yaml, as values to change.
func valuesPresets(t *testing.T) []map[string]any {
	t.Helper()
	data, err := os.ReadFile(chartValuesPath)
	require.NoError(t, err)
	var values struct {
		Presets []map[string]any `json:"presets"`
	}
	require.NoError(t, yaml.Unmarshal(data, &values))
	require.NotEmpty(t, values.Presets)
	return values.Presets
}

// renderedDefaultPresets returns spec.topologies.<name>.defaultPreset of the
// rendered Provider, by topology, for the topologies that set one, and
// checks that each names a ClusterInstancePreset the chart renders.
func renderedDefaultPresets(t *testing.T, manifests map[string]string) map[string]string {
	t.Helper()
	var provider struct {
		Kind string `json:"kind"`
		Spec struct {
			Topologies map[string]struct {
				DefaultPreset string `json:"defaultPreset"`
			} `json:"topologies"`
		} `json:"spec"`
	}
	require.NoError(t, yaml.Unmarshal([]byte(manifests[providerTemplate]), &provider), "the rendered Provider")
	require.Equal(t, "Provider", provider.Kind)

	presets := map[string]bool{}
	for doc := range strings.SplitSeq(manifests[presetsTemplate], "\n---") {
		var preset struct {
			Kind     string `json:"kind"`
			Metadata struct {
				Name string `json:"name"`
			} `json:"metadata"`
		}
		require.NoError(t, yaml.Unmarshal([]byte(doc), &preset))
		if preset.Kind == "ClusterInstancePreset" {
			presets[preset.Metadata.Name] = true
		}
	}

	defaults := map[string]string{}
	for topology, spec := range provider.Spec.Topologies {
		if spec.DefaultPreset == "" {
			continue
		}
		assert.True(t, presets[spec.DefaultPreset],
			"topology %s names %s as its default preset, which the chart does not render", topology, spec.DefaultPreset)
		defaults[topology] = spec.DefaultPreset
	}
	return defaults
}

// setPreset changes the named preset of presets.
func setPreset(t *testing.T, presets []map[string]any, name, key string, value any) {
	t.Helper()
	for _, p := range presets {
		if p["name"] == name {
			p[key] = value
			return
		}
	}
	t.Fatalf("no preset %s in values.yaml", name)
}

// The Provider names the default preset of each topology, from the presets
// marked default: true in values, as the name of the ClusterInstancePreset
// the chart renders for it (spec 015, openeverest/openeverest#4094).
func TestChartProviderNamesDefaultPresets(t *testing.T) {
	t.Parallel()

	t.Run("values.yaml", func(t *testing.T) {
		t.Parallel()
		manifests, err := renderChart(t, nil)
		require.NoError(t, err)
		assert.Equal(t, map[string]string{
			common.TopologyStandalone: "clickhouse-standalone",
			common.TopologyReplicated: "clickhouse-replicated",
		}, renderedDefaultPresets(t, manifests))
	})

	t.Run("the rest of the spec is the generated one", func(t *testing.T) {
		t.Parallel()
		manifests, err := renderChart(t, nil)
		require.NoError(t, err)
		var rendered struct {
			Spec map[string]any `json:"spec"`
		}
		require.NoError(t, yaml.Unmarshal([]byte(manifests[providerTemplate]), &rendered))
		for _, topology := range rendered.Spec["topologies"].(map[string]any) {
			delete(topology.(map[string]any), "defaultPreset")
		}
		data, err := os.ReadFile(providerSpecPath)
		require.NoError(t, err)
		var generated struct {
			Spec map[string]any `json:"spec"`
		}
		require.NoError(t, yaml.Unmarshal(data, &generated))
		assert.Equal(t, generated.Spec, rendered.Spec)
	})

	t.Run("moving default: true moves the default preset", func(t *testing.T) {
		t.Parallel()
		presets := valuesPresets(t)
		setPreset(t, presets, "replicated", "default", false)
		setPreset(t, presets, "production", "default", true)
		manifests, err := renderChart(t, presets)
		require.NoError(t, err)
		assert.Equal(t, map[string]string{
			common.TopologyStandalone: "clickhouse-standalone",
			common.TopologyReplicated: "clickhouse-production",
		}, renderedDefaultPresets(t, manifests))
	})

	t.Run("a disabled preset is not the default", func(t *testing.T) {
		t.Parallel()
		presets := valuesPresets(t)
		setPreset(t, presets, "standalone", "enabled", false)
		manifests, err := renderChart(t, presets)
		require.NoError(t, err)
		assert.Equal(t, map[string]string{common.TopologyReplicated: "clickhouse-replicated"},
			renderedDefaultPresets(t, manifests))
	})

	failures := []struct {
		name    string
		change  func(t *testing.T, presets []map[string]any) []map[string]any
		message string
	}{
		{
			name: "two default presets for one topology",
			change: func(t *testing.T, presets []map[string]any) []map[string]any {
				setPreset(t, presets, "production", "default", true)
				return presets
			},
			message: `presets replicated and production are both the default for topology "replicated"`,
		},
		{
			name: "a default preset without a topology",
			change: func(_ *testing.T, presets []map[string]any) []map[string]any {
				return append(presets, map[string]any{"name": "bare", "enabled": true, "default": true, "spec": map[string]any{}})
			},
			message: "preset bare is a default preset but sets no spec.topology.type",
		},
		{
			name: "a default preset of a topology the provider does not have",
			change: func(_ *testing.T, presets []map[string]any) []map[string]any {
				return append(presets, map[string]any{"name": "sharded", "enabled": true, "default": true,
					"spec": map[string]any{"topology": map[string]any{"type": "sharded"}}})
			},
			message: `the default preset clickhouse-sharded is for topology "sharded", which the provider does not have (it has: replicated, standalone)`,
		},
	}
	for _, tt := range failures {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			_, err := renderChart(t, tt.change(t, valuesPresets(t)))
			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.message)
		})
	}
}
