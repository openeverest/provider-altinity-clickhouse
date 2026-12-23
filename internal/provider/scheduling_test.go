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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	commonv1alpha1 "github.com/openeverest/openeverest/v2/api/common/v1alpha1"
	corev1alpha1 "github.com/openeverest/openeverest/v2/api/core/v1alpha1"

	"github.com/openeverest/provider-altinity-clickhouse/internal/common"
)

func TestBuildCHIWithoutSchedulingPolicyPrefersSpreadingReplicas(t *testing.T) {
	c := newTestContext(t, newTestInstance("db", "ns", ""))

	chi, err := buildCHI(c, replicasLayout(2))
	require.NoError(t, err)

	template := chi.Spec.Templates.PodTemplates[0]
	assertDefaultAntiAffinity(t, template.Spec.Affinity, template.ObjectMeta.Labels)
	assert.Nil(t, template.Spec.TopologySpreadConstraints)
	assert.Nil(t, template.Spec.NodeSelector)
	assert.Nil(t, template.Spec.Tolerations)
	assert.Empty(t, template.Spec.SchedulerName)
}

func TestBuildCHIEmptyAffinityDisablesDefault(t *testing.T) {
	instance := newTestInstance("db", "ns", "")
	engine := instance.Spec.Components[common.ComponentEngine]
	engine.SchedulingPolicy = &commonv1alpha1.SchedulingPolicy{Affinity: &corev1.Affinity{}}
	instance.Spec.Components[common.ComponentEngine] = engine
	c := newTestContext(t, instance)

	chi, err := buildCHI(c, replicasLayout(2))
	require.NoError(t, err)

	assert.Equal(t, &corev1.Affinity{}, chi.Spec.Templates.PodTemplates[0].Spec.Affinity)
}

func TestBuildCHKWithoutSchedulingPolicyPrefersSpreadingKeeper(t *testing.T) {
	c := newTestContext(t, newTestInstance("db", "ns", ""))

	chk, err := buildCHK(c)
	require.NoError(t, err)
	spec := chk.Spec.Templates.PodTemplates[0].Spec

	assertDefaultAntiAffinity(t, spec.Affinity, map[string]string{common.LabelCHKName: "db-keeper"})
	assert.Nil(t, spec.NodeSelector)
	assert.Nil(t, spec.Tolerations)
	assert.Empty(t, spec.SchedulerName)
}

func TestBuildCHKFollowsEngineNodePlacement(t *testing.T) {
	nodeAffinity := &corev1.NodeAffinity{RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
		NodeSelectorTerms: []corev1.NodeSelectorTerm{{MatchExpressions: []corev1.NodeSelectorRequirement{
			{Key: "pool", Operator: corev1.NodeSelectorOpIn, Values: []string{"db"}},
		}}},
	}}
	tolerations := []corev1.Toleration{{Key: "dedicated", Operator: corev1.TolerationOpEqual, Value: "db", Effect: corev1.TaintEffectNoSchedule}}
	spread := []corev1.TopologySpreadConstraint{{MaxSkew: 1, TopologyKey: corev1.LabelHostname, WhenUnsatisfiable: corev1.DoNotSchedule}}

	instance := newTestInstance("db", "ns", "")
	engine := instance.Spec.Components[common.ComponentEngine]
	engine.SchedulingPolicy = &commonv1alpha1.SchedulingPolicy{
		SchedulerName: "custom-scheduler",
		NodeSelector:  map[string]string{"node-role": "db"},
		Affinity: &corev1.Affinity{
			NodeAffinity: nodeAffinity,
			// Engine pod anti-affinity selects engine pods; it must not carry over to Keeper.
			PodAntiAffinity: &corev1.PodAntiAffinity{RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{
				{TopologyKey: corev1.LabelHostname, LabelSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "engine"}}},
			}},
		},
		Tolerations:               tolerations,
		TopologySpreadConstraints: &spread,
	}
	instance.Spec.Components[common.ComponentEngine] = engine
	c := newTestContext(t, instance)

	chk, err := buildCHK(c)
	require.NoError(t, err)
	spec := chk.Spec.Templates.PodTemplates[0].Spec

	assert.Equal(t, "custom-scheduler", spec.SchedulerName)
	assert.Equal(t, map[string]string{"node-role": "db"}, spec.NodeSelector)
	assert.Equal(t, tolerations, spec.Tolerations)
	assert.Equal(t, nodeAffinity, spec.Affinity.NodeAffinity)
	assertDefaultAntiAffinity(t, &corev1.Affinity{PodAntiAffinity: spec.Affinity.PodAntiAffinity}, map[string]string{common.LabelCHKName: "db-keeper"})
	assert.Nil(t, spec.TopologySpreadConstraints)
}

func TestBuildCHKAppliesKeeperSchedulingPolicy(t *testing.T) {
	enginePolicy := &commonv1alpha1.SchedulingPolicy{
		NodeSelector: map[string]string{"node-role": "db"},
		Tolerations:  []corev1.Toleration{{Key: "dedicated", Effect: corev1.TaintEffectNoSchedule}},
	}
	spread := []corev1.TopologySpreadConstraint{{
		MaxSkew: 1, TopologyKey: corev1.LabelHostname, WhenUnsatisfiable: corev1.DoNotSchedule,
	}}

	instance := newTestInstance("db", "ns", "")
	engine := instance.Spec.Components[common.ComponentEngine]
	engine.SchedulingPolicy = enginePolicy
	instance.Spec.Components[common.ComponentEngine] = engine
	keeper := instance.Spec.Components[common.ComponentKeeper]
	keeper.SchedulingPolicy = &commonv1alpha1.SchedulingPolicy{TopologySpreadConstraints: &spread}
	instance.Spec.Components[common.ComponentKeeper] = keeper

	chk, err := buildCHK(newTestContext(t, instance))
	require.NoError(t, err)
	spec := chk.Spec.Templates.PodTemplates[0].Spec

	assert.Equal(t, enginePolicy.NodeSelector, spec.NodeSelector)
	assert.Equal(t, enginePolicy.Tolerations, spec.Tolerations)
	require.Len(t, spec.TopologySpreadConstraints, 1)
	assert.Equal(t, corev1.DoNotSchedule, spec.TopologySpreadConstraints[0].WhenUnsatisfiable)
	assert.Equal(t, map[string]string{common.LabelCHKName: "db-keeper"},
		spec.TopologySpreadConstraints[0].LabelSelector.MatchLabels)
}

func assertDefaultAntiAffinity(t *testing.T, affinity *corev1.Affinity, podLabels map[string]string) {
	t.Helper()
	require.NotNil(t, affinity)
	require.NotNil(t, affinity.PodAntiAffinity)
	assert.Nil(t, affinity.PodAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution)

	terms := affinity.PodAntiAffinity.PreferredDuringSchedulingIgnoredDuringExecution
	require.Len(t, terms, 2)
	assert.Equal(t, int32(common.AntiAffinityHostnameWeight), terms[0].Weight)
	assert.Equal(t, corev1.LabelHostname, terms[0].PodAffinityTerm.TopologyKey)
	assert.Equal(t, int32(common.AntiAffinityZoneWeight), terms[1].Weight)
	assert.Equal(t, corev1.LabelTopologyZone, terms[1].PodAffinityTerm.TopologyKey)
	for _, term := range terms {
		assert.Equal(t, podLabels, term.PodAffinityTerm.LabelSelector.MatchLabels)
	}
}

func TestBuildCHIAppliesSchedulingPolicy(t *testing.T) {
	affinity := &corev1.Affinity{PodAntiAffinity: &corev1.PodAntiAffinity{
		RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{{TopologyKey: corev1.LabelHostname}},
	}}
	tolerations := []corev1.Toleration{{Key: "dedicated", Operator: corev1.TolerationOpEqual, Value: "db", Effect: corev1.TaintEffectNoSchedule}}
	ownSelector := &metav1.LabelSelector{MatchLabels: map[string]string{"app": "other"}}
	spread := []corev1.TopologySpreadConstraint{
		{MaxSkew: 1, TopologyKey: corev1.LabelTopologyZone, WhenUnsatisfiable: corev1.ScheduleAnyway},
		{MaxSkew: 1, TopologyKey: corev1.LabelHostname, WhenUnsatisfiable: corev1.DoNotSchedule, LabelSelector: ownSelector},
	}

	instance := newTestInstance("db", "ns", "")
	engine := instance.Spec.Components[common.ComponentEngine]
	engine.SchedulingPolicy = &commonv1alpha1.SchedulingPolicy{
		SchedulerName:             "custom-scheduler",
		NodeSelector:              map[string]string{"node-role": "db"},
		Affinity:                  affinity,
		Tolerations:               tolerations,
		TopologySpreadConstraints: &spread,
	}
	instance.Spec.Components[common.ComponentEngine] = engine
	c := newTestContext(t, instance)

	chi, err := buildCHI(c, replicasLayout(2))
	require.NoError(t, err)

	template := chi.Spec.Templates.PodTemplates[0]
	assert.Equal(t, "custom-scheduler", template.Spec.SchedulerName)
	assert.Equal(t, map[string]string{"node-role": "db"}, template.Spec.NodeSelector)
	assert.Equal(t, affinity, template.Spec.Affinity)
	assert.Equal(t, tolerations, template.Spec.Tolerations)

	require.Len(t, template.Spec.TopologySpreadConstraints, 2)
	// A constraint without its own selector counts the engine pods.
	assert.Equal(t, template.ObjectMeta.Labels, template.Spec.TopologySpreadConstraints[0].LabelSelector.MatchLabels)
	assert.Equal(t, ownSelector, template.Spec.TopologySpreadConstraints[1].LabelSelector)
}

// Replicas of one shard must not count the pods of the other shards: evenly
// spread pods could still hold every replica of a shard on one node.
func TestBuildCHISpreadsReplicasWithinShards(t *testing.T) {
	spread := []corev1.TopologySpreadConstraint{
		{MaxSkew: 1, TopologyKey: corev1.LabelHostname, WhenUnsatisfiable: corev1.DoNotSchedule},
		{MaxSkew: 1, TopologyKey: corev1.LabelHostname, WhenUnsatisfiable: corev1.DoNotSchedule,
			LabelSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "other"}}},
	}
	own := &corev1.Affinity{PodAntiAffinity: &corev1.PodAntiAffinity{
		PreferredDuringSchedulingIgnoredDuringExecution: []corev1.WeightedPodAffinityTerm{{Weight: 1,
			PodAffinityTerm: corev1.PodAffinityTerm{TopologyKey: corev1.LabelHostname}}},
	}}
	perShard := []string{common.LabelCHIShard}

	for _, tc := range []struct {
		name             string
		shards           int
		replicas         int32
		affinity         *corev1.Affinity
		wantSpread       []string
		wantAntiAffinity []string
	}{
		{name: "several shards of replicas", shards: 2, replicas: 2, wantSpread: perShard, wantAntiAffinity: perShard},
		{name: "own affinity is kept", shards: 2, replicas: 2, affinity: own, wantSpread: perShard},
		{name: "one shard renders as before", shards: 1, replicas: 3},
		{name: "one replica per shard renders as before", shards: 3, replicas: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			instance := withEngine(shardedInstance(tc.shards, tc.replicas), func(e *corev1alpha1.ComponentSpec) {
				e.SchedulingPolicy = &commonv1alpha1.SchedulingPolicy{Affinity: tc.affinity, TopologySpreadConstraints: &spread}
			})
			c := newTestContext(t, instance)
			chi, err := buildCHI(c, layout(c))
			require.NoError(t, err)
			spec := chi.Spec.Templates.PodTemplates[0].Spec

			assert.Equal(t, tc.wantSpread, spec.TopologySpreadConstraints[0].MatchLabelKeys)
			assert.NotNil(t, spec.TopologySpreadConstraints[0].LabelSelector, "still limited to the Instance's pods")
			assert.Empty(t, spec.TopologySpreadConstraints[1].MatchLabelKeys, "a constraint with its own selector is kept")
			for _, term := range spec.Affinity.PodAntiAffinity.PreferredDuringSchedulingIgnoredDuringExecution {
				assert.Equal(t, tc.wantAntiAffinity, term.PodAffinityTerm.MatchLabelKeys)
			}
			assert.Empty(t, spread[0].MatchLabelKeys, "the Instance is not modified")
		})
	}
}
