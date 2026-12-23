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
	"maps"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	commonv1alpha1 "github.com/openeverest/openeverest/v2/api/common/v1alpha1"
	"github.com/openeverest/openeverest/v2/provider-runtime/controller"

	"github.com/openeverest/provider-altinity-clickhouse/internal/common"
)

// applySchedulingPolicy places a component's pods. The operator passes the pod
// template's scheduling fields through unchanged, merging only the affinity
// derived from podDistribution, which the provider does not set.
//
// When the policy carries no affinity, a preferred pod anti-affinity spreads
// the pods across nodes and zones; an explicit affinity, including an empty
// one, replaces that default.
func applySchedulingPolicy(spec *corev1.PodSpec, policy *commonv1alpha1.SchedulingPolicy, podLabels map[string]string) {
	spec.TopologySpreadConstraints = controller.TopologySpreadConstraints(policy, podLabels)
	spec.Affinity = defaultAffinity(podLabels)
	if policy == nil {
		return
	}
	spec.SchedulerName = policy.SchedulerName
	spec.NodeSelector = policy.NodeSelector
	spec.Tolerations = policy.Tolerations
	if policy.Affinity != nil {
		spec.Affinity = policy.Affinity
	}
}

// spreadWithinShards makes the placement of a cluster with several shards of
// several replicas count the pods of each shard on their own. Counting all
// ClickHouse pods together, as with a single shard, balances them but may
// still put every replica of one shard on the same node.
//
// It covers the default anti-affinity and the spread constraints without a
// selector of their own. Other layouts render as before, so upgrading the
// provider does not restart them.
func spreadWithinShards(spec *corev1.PodSpec, policy *commonv1alpha1.SchedulingPolicy, l clusterLayout) {
	if l.shards < 2 || l.replicas < 2 {
		return
	}
	perShard := []string{common.LabelCHIShard}
	if policy == nil || policy.Affinity == nil {
		terms := spec.Affinity.PodAntiAffinity.PreferredDuringSchedulingIgnoredDuringExecution
		for i := range terms {
			terms[i].PodAffinityTerm.MatchLabelKeys = perShard
		}
	}
	if policy == nil || policy.TopologySpreadConstraints == nil {
		return
	}
	for i, declared := range *policy.TopologySpreadConstraints {
		if declared.LabelSelector == nil && len(declared.MatchLabelKeys) == 0 {
			spec.TopologySpreadConstraints[i].MatchLabelKeys = perShard
		}
	}
}

// applyKeeperSchedulingPolicy places the Keeper pods. The Keeper component can
// add its own spread and affinity while retaining the engine's scheduler,
// node selector, tolerations and node affinity unless it overrides them.
func applyKeeperSchedulingPolicy(
	spec *corev1.PodSpec,
	enginePolicy, keeperPolicy *commonv1alpha1.SchedulingPolicy,
	podLabels map[string]string,
) {
	spec.Affinity = defaultAffinity(podLabels)
	if enginePolicy != nil {
		spec.SchedulerName = enginePolicy.SchedulerName
		spec.NodeSelector = enginePolicy.NodeSelector
		spec.Tolerations = enginePolicy.Tolerations
		if enginePolicy.Affinity != nil && enginePolicy.Affinity.NodeAffinity != nil {
			spec.Affinity.NodeAffinity = enginePolicy.Affinity.NodeAffinity.DeepCopy()
		}
	}
	if keeperPolicy == nil {
		return
	}
	spec.TopologySpreadConstraints = controller.TopologySpreadConstraints(keeperPolicy, podLabels)
	if keeperPolicy.SchedulerName != "" {
		spec.SchedulerName = keeperPolicy.SchedulerName
	}
	if keeperPolicy.NodeSelector != nil {
		spec.NodeSelector = keeperPolicy.NodeSelector
	}
	if keeperPolicy.Tolerations != nil {
		spec.Tolerations = keeperPolicy.Tolerations
	}
	if keeperPolicy.Affinity == nil {
		return
	}
	affinity := keeperPolicy.Affinity.DeepCopy()
	if affinity.NodeAffinity == nil && spec.Affinity != nil && spec.Affinity.NodeAffinity != nil {
		affinity.NodeAffinity = spec.Affinity.NodeAffinity.DeepCopy()
	}
	spec.Affinity = affinity
}

// defaultAffinity prefers placing pods matching podLabels on distinct nodes
// and, where nodes carry zone labels, in distinct zones. It is preferred rather
// than required so instances stay schedulable on clusters with fewer nodes
// than replicas.
func defaultAffinity(podLabels map[string]string) *corev1.Affinity {
	term := func(weight int32, topologyKey string) corev1.WeightedPodAffinityTerm {
		return corev1.WeightedPodAffinityTerm{
			Weight: weight,
			PodAffinityTerm: corev1.PodAffinityTerm{
				LabelSelector: &metav1.LabelSelector{MatchLabels: maps.Clone(podLabels)},
				TopologyKey:   topologyKey,
			},
		}
	}
	return &corev1.Affinity{PodAntiAffinity: &corev1.PodAntiAffinity{
		PreferredDuringSchedulingIgnoredDuringExecution: []corev1.WeightedPodAffinityTerm{
			term(common.AntiAffinityHostnameWeight, corev1.LabelHostname),
			term(common.AntiAffinityZoneWeight, corev1.LabelTopologyZone),
		},
	}}
}
