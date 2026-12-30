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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"

	commonv1 "github.com/openeverest/openeverest/api/v2/common/v1"
	oecorev1 "github.com/openeverest/openeverest/api/v2/core/v1"
	"github.com/openeverest/openeverest/provider-runtime/v2/controller/validationtest"

	"github.com/openeverest/provider-altinity-clickhouse/internal/common"
)

func TestRequiresNodeSpread(t *testing.T) {
	t.Parallel()
	required := []corev1.TopologySpreadConstraint{{
		MaxSkew: 1, TopologyKey: corev1.LabelHostname, WhenUnsatisfiable: corev1.DoNotSchedule,
	}}
	soft := []corev1.TopologySpreadConstraint{{
		MaxSkew: 1, TopologyKey: corev1.LabelHostname, WhenUnsatisfiable: corev1.ScheduleAnyway,
	}}
	zone := []corev1.TopologySpreadConstraint{{
		MaxSkew: 1, TopologyKey: corev1.LabelTopologyZone, WhenUnsatisfiable: corev1.DoNotSchedule,
	}}
	requiredAffinity := &corev1.Affinity{PodAntiAffinity: &corev1.PodAntiAffinity{
		RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{{
			TopologyKey: corev1.LabelHostname,
		}},
	}}

	for _, tc := range []struct {
		name   string
		policy *commonv1.SchedulingPolicy
		want   bool
	}{
		{name: "unset"},
		{name: "empty", policy: &commonv1.SchedulingPolicy{}},
		{name: "soft hostname spread", policy: &commonv1.SchedulingPolicy{TopologySpreadConstraints: &soft}},
		{name: "required zone spread", policy: &commonv1.SchedulingPolicy{TopologySpreadConstraints: &zone}},
		{name: "required hostname spread", policy: &commonv1.SchedulingPolicy{TopologySpreadConstraints: &required}, want: true},
		{name: "required hostname affinity", policy: &commonv1.SchedulingPolicy{Affinity: requiredAffinity}, want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tc.want, requiresNodeSpread(tc.policy))
		})
	}
}

func TestProductionReadinessWarningsAreNonBlocking(t *testing.T) {
	t.Parallel()
	presets := chartPresets(t)
	normal := presets["clickhouse-production"]
	require.NotNil(t, normal)

	result := validationtest.New(t, New(), providerSpecPath).Run(normal, nil)
	require.Empty(t, result.Errors)
	assert.ElementsMatch(t, []string{
		"spec.monitoring.destinations: no monitoring destination is configured",
		"spec.backup: no backup storage is configured",
	}, result.Warnings)

	// Every warning can be resolved from the Instance.
	normal.Spec.Monitoring = &oecorev1.InstanceMonitoringSpec{Sources: &oecorev1.InstanceMonitoringSources{
		Metrics: &oecorev1.InstanceMetricsSource{Policy: oecorev1.MonitoringSourcePolicyAlways},
	}}
	normal.Spec.Backup = &oecorev1.InstanceBackupSpec{Enabled: true, Storages: []oecorev1.InstanceBackupStorage{{}}}
	assert.Empty(t, productionReadinessWarnings(normal))
}

func TestProductionWarningsDescribePermissiveSetups(t *testing.T) {
	t.Parallel()
	in := validationtestInstance(t, replicatedFixture)
	withParameters(in, tlsRequiredParams)
	component(common.ComponentEngine, replicas(1))(in)
	shards(2)(in)

	result := validationtest.New(t, New(), providerSpecPath).Run(in, nil)
	require.Empty(t, result.Errors)
	warnings := result.Warnings
	require.NotEmpty(t, warnings)
	assert.Contains(t, warnings,
		"spec.components[engine].replicas: one replica per shard is valid but outside the production profile; a host failure makes that shard unavailable")
	assert.Contains(t, warnings,
		"spec.components[engine].schedulingPolicy: replicas use only preferred/default placement; the production profile requires node spread")
	assert.NotContains(t, warnings,
		"spec.parameters.tls.mode: disabled does not enforce TLS-only client connections; the production profile uses requireTLS")
}

func validationtestInstance(t *testing.T, fixture string) *oecorev1.Instance {
	t.Helper()
	return validationtest.Load(t, fixture)
}
