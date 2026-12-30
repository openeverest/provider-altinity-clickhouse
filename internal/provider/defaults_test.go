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
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"

	oecorev1 "github.com/openeverest/openeverest/api/v2/core/v1"

	"github.com/openeverest/provider-altinity-clickhouse/internal/common"
)

// withoutStorage drops the storage of the named component, as on an
// Instance stored before the size was required.
func withoutStorage(instance *oecorev1.Instance, name string) *oecorev1.Instance {
	out := instance.DeepCopy()
	component := out.Spec.Components[name]
	component.Storage = nil
	out.Spec.Components[name] = component
	return out
}

// requestedStorage is the size a volume claim template asks for.
func requestedStorage(spec corev1.PersistentVolumeClaimSpec) string {
	size := spec.Resources.Requests[corev1.ResourceStorage]
	return size.String()
}

// An Instance stored without a storage size, which Validate now rejects,
// keeps being applied by the runtime (SpecOutdated): Sync keeps the size of
// the deployed volumes rather than resizing them, and refuses to make one up
// when nothing is deployed.
func TestStoredInstanceWithoutStorageSizeKeepsDeployedSize(t *testing.T) {
	t.Run("engine", func(t *testing.T) {
		sized := withEngine(newTestInstance("db", "ns", ""), storage("50Gi", nil))
		live := deployedCHI(t, sized, 1)
		legacy := withoutStorage(sized, common.ComponentEngine)

		chi, err := buildCHI(newTestContext(t, legacy, live), replicasLayout(1))
		require.NoError(t, err)
		require.Len(t, chi.Spec.Templates.VolumeClaimTemplates, 1)
		assert.Equal(t, "50Gi", requestedStorage(chi.Spec.Templates.VolumeClaimTemplates[0].Spec))

		_, err = buildCHI(newTestContext(t, legacy), replicasLayout(1))
		require.Error(t, err)
		assert.Contains(t, err.Error(), "set the size of the engine volumes")
	})

	t.Run("keeper", func(t *testing.T) {
		sized := withKeeper(newReplicatedTestInstance(""), storage("20Gi", nil))
		live, _ := mustBuildCHK(t, sized)
		legacy := withoutStorage(sized, common.ComponentKeeper)

		chk, _ := mustBuildCHK(t, legacy, live)
		require.Len(t, chk.Spec.Templates.VolumeClaimTemplates, 1)
		assert.Equal(t, "20Gi", requestedStorage(chk.Spec.Templates.VolumeClaimTemplates[0].Spec))

		_, err := buildCHK(newTestContext(t, legacy))
		require.Error(t, err)
		assert.Contains(t, err.Error(), "set the size of the keeper volumes")
	})

	t.Run("no resize is reported against the deployed volumes", func(t *testing.T) {
		sized := withEngine(newReplicatedTestInstance(""), storage("50Gi", nil))
		sized = withKeeper(sized, storage("20Gi", nil))
		liveCHI := deployedCHI(t, sized, 2)
		liveCHK, _ := mustBuildCHK(t, sized)
		legacy := withoutStorage(withoutStorage(sized, common.ComponentEngine), common.ComponentKeeper)

		objects := []client.Object{
			liveCHI, liveCHK,
			volume("data-chi-db-clickhouse-0-0-0", "local-path", map[string]string{common.LabelCHIName: "db"}),
			volume("keeper-data-chk-db-keeper-keeper-0-0-0", "local-path", map[string]string{common.LabelCHKName: "db-keeper"}),
			storageClass("local-path", nil),
		}
		errs, err := New().ValidateReferences(newTestContext(t, legacy, objects...))
		require.NoError(t, err)
		assert.Empty(t, errs)
	})
}

// The error names the component and the default preset that carries a size.
func TestStorageSizeRequiredMessage(t *testing.T) {
	engine := storageSizeRequiredMessage(common.ComponentEngine)
	assert.Contains(t, engine, "engine volumes, for example 25Gi")
	assert.Contains(t, engine, "clickhouse-standalone or clickhouse-replicated")
	keeper := storageSizeRequiredMessage(common.ComponentKeeper)
	assert.Contains(t, keeper, "keeper volumes, for example 10Gi")
	assert.Contains(t, keeper, "(clickhouse-replicated)")
}

// topologyFile is the part of a definition/topologies/<name>/topology.yaml
// these tests read.
type topologyFile struct {
	Config struct {
		Components map[string]struct {
			Defaults map[string]any `json:"defaults"`
		} `json:"components"`
	} `json:"config"`
	UI map[string]any `json:"ui"`
}

func readTopology(t *testing.T, name string) topologyFile {
	t.Helper()
	data, err := os.ReadFile("../../definition/topologies/" + name + "/topology.yaml")
	require.NoError(t, err)
	var topology topologyFile
	require.NoError(t, yaml.Unmarshal(data, &topology))
	return topology
}

// uiPrefills returns the defaultValue of every uiSchema field by path, as a
// quantity in the field's unit.
func uiPrefills(t *testing.T, node any, out map[string]resource.Quantity) {
	t.Helper()
	switch n := node.(type) {
	case map[string]any:
		if path, ok := n["path"].(string); ok {
			if params, ok := n["fieldParams"].(map[string]any); ok {
				if value, ok := params["defaultValue"]; ok {
					unit, _ := params["unit"].(string)
					q, err := resource.ParseQuantity(fmt.Sprintf("%v%s", value, unit))
					if err == nil {
						out[path] = q
					}
				}
			}
		}
		for _, v := range n {
			uiPrefills(t, v, out)
		}
	case []any:
		for _, v := range n {
			uiPrefills(t, v, out)
		}
	}
}

// chartDefaultPresets returns the presets of values.yaml marked default:
// true, by topology, as Instances.
func chartDefaultPresets(t *testing.T) map[string]*oecorev1.Instance {
	t.Helper()
	presets := chartPresets(t)
	out := map[string]*oecorev1.Instance{}
	for _, p := range valuesPresets(t) {
		if p["default"] != true || p["enabled"] != true {
			continue
		}
		in := presets["clickhouse-"+p["name"].(string)]
		require.NotNil(t, in, "preset %v", p["name"])
		require.NotNil(t, in.Spec.Topology)
		require.NotContains(t, out, in.Spec.Topology.Type, "two default presets for %s", in.Spec.Topology.Type)
		out[in.Spec.Topology.Type] = in
	}
	return out
}

// The shape an Instance that leaves it out gets is the same in the Go code,
// the topology.yaml defaults: blocks and the default presets, the defaults:
// blocks carry nothing but that shape, and the form pre-fills equal the
// default preset's capacity (spec 015).
func TestShapeDefaultsMatchTopologiesAndPresets(t *testing.T) {
	defaults := chartDefaultPresets(t)
	spec := testProvider(t).Spec
	for name := range spec.Topologies {
		t.Run(name, func(t *testing.T) {
			preset, ok := defaults[name]
			require.True(t, ok, "the %s topology has a default preset", name)
			topology := readTopology(t, name)

			// An Instance of the topology that sets no replicas.
			bare := preset.DeepCopy()
			for component, cs := range bare.Spec.Components {
				cs.Replicas = nil
				bare.Spec.Components[component] = cs
			}
			goReplicas := map[string]int{common.ComponentEngine: layoutOf(bare).replicas}
			if name == common.TopologyReplicated {
				goReplicas[common.ComponentKeeper] = common.KeeperReplicas
			}

			for component, block := range topology.Config.Components {
				for key := range block.Defaults {
					assert.Equal(t, "replicas", key, "%s: the defaults: block carries shape only", component)
				}
				want, ok := goReplicas[component]
				require.True(t, ok, "%s: the provider runs a %s component", name, component)
				assert.EqualValues(t, want, block.Defaults["replicas"], "%s: defaults: replicas is the Go default", component)
				if replicas := preset.Spec.Components[component].Replicas; replicas != nil {
					assert.EqualValues(t, want, *replicas, "%s: the default preset runs the default replicas", component)
				}
			}

			prefills := map[string]resource.Quantity{}
			uiPrefills(t, topology.UI, prefills)
			for component, cs := range preset.Spec.Components {
				prefix := "spec.components." + component + "."
				require.NotNil(t, cs.Storage, "%s: the default preset sets the storage size", component)
				checkPrefill(t, prefills, prefix+"storage.size", cs.Storage.Size)
				require.NotNil(t, cs.Resources, "%s: the default preset sets resources", component)
				for _, r := range []corev1.ResourceName{corev1.ResourceCPU, corev1.ResourceMemory} {
					checkPrefill(t, prefills, prefix+"resources.limits."+string(r), cs.Resources.Limits[r])
				}
			}
			for path := range prefills {
				assert.False(t, strings.Contains(path, ".resources.requests."), "%s: the form pre-fills no request", path)
			}
		})
	}
}

func checkPrefill(t *testing.T, prefills map[string]resource.Quantity, path string, want resource.Quantity) {
	t.Helper()
	got, ok := prefills[path]
	if assert.True(t, ok, "the form pre-fills %s", path) {
		assert.Zero(t, want.Cmp(got), "%s: the form pre-fills %s, the default preset sets %s", path, got.String(), want.String())
	}
}
