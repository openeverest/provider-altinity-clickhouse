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

	corev1 "k8s.io/api/core/v1"

	commonv1alpha1 "github.com/openeverest/openeverest/v2/api/common/v1alpha1"
	corev1alpha1 "github.com/openeverest/openeverest/v2/api/core/v1alpha1"

	"github.com/openeverest/provider-altinity-clickhouse/definition"
	"github.com/openeverest/provider-altinity-clickhouse/internal/common"
)

// productionReadinessWarnings describes choices outside the production
// profile without changing what the provider admits.
func productionReadinessWarnings(in *corev1alpha1.Instance) []string {
	var warnings []string
	engine := in.Spec.Components[common.ComponentEngine]

	if in.GetTopologyType() != common.TopologyReplicated {
		warnings = append(warnings,
			"spec.topology.type: standalone is valid but not production-recommended; it has no replica or Keeper quorum")
	} else {
		replicas := int32(common.DefaultReplicasCount)
		if engine.Replicas != nil {
			replicas = *engine.Replicas
		}
		if replicas < 2 {
			warnings = append(warnings,
				"spec.components[engine].replicas: one replica per shard is valid but outside the production profile; a host failure makes that shard unavailable")
		}
		if !requiresNodeSpread(engine.SchedulingPolicy) {
			warnings = append(warnings,
				"spec.components[engine].schedulingPolicy: replicas use only preferred/default placement; the production profile requires node spread")
		}

		keeper := in.Spec.Components[common.ComponentKeeper]
		if !requiresNodeSpread(keeper.SchedulingPolicy) {
			warnings = append(warnings,
				"spec.components[keeper].schedulingPolicy: Keeper nodes use only preferred/default placement; the production profile requires node spread")
		}
		// A destination can collect ClickHouse metrics today, but Keeper metrics
		// and the production dashboards/alerts are still incomplete.
		warnings = append(warnings,
			"spec.monitoring: Keeper metrics and production dashboards/alerts are not available yet")
	}

	tls, err := instanceTLS(in)
	if err == nil && tls.Mode != definition.TLSModeRequire {
		warnings = append(warnings, fmt.Sprintf(
			"spec.parameters.tls.mode: %s does not enforce TLS-only client connections; the production profile uses requireTLS",
			tls.Mode))
	}

	if !hasMonitoringDestination(in) {
		warnings = append(warnings,
			"spec.monitoring.destinations: no destination or always-on metrics source is configured; add monitoring after creating namespace-scoped dependencies")
	}
	backup := in.Spec.Backup
	if backup == nil || !backup.Enabled || len(backup.Storages) == 0 {
		warnings = append(warnings,
			"spec.backup: no S3 backup storage is configured; add a tested BackupStorage when the namespace exists")
	} else {
		warnings = append(warnings,
			"spec.backup: current recovery support is on-demand and same-Instance only; scheduled and replacement-Instance restore are not available yet")
	}

	return warnings
}

func requiresNodeSpread(policy *commonv1alpha1.SchedulingPolicy) bool {
	if policy == nil {
		return false
	}
	if spread := policy.TopologySpreadConstraints; spread != nil {
		for _, constraint := range *spread {
			if constraint.TopologyKey == corev1.LabelHostname &&
				constraint.WhenUnsatisfiable == corev1.DoNotSchedule {
				return true
			}
		}
	}
	if policy.Affinity == nil || policy.Affinity.PodAntiAffinity == nil {
		return false
	}
	for _, term := range policy.Affinity.PodAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution {
		if term.TopologyKey == corev1.LabelHostname {
			return true
		}
	}
	return false
}

func hasMonitoringDestination(in *corev1alpha1.Instance) bool {
	if in.Spec.Monitoring == nil {
		return false
	}
	if len(in.Spec.Monitoring.Destinations) > 0 {
		return true
	}
	metrics := in.Spec.Monitoring.Sources
	return metrics != nil && metrics.Metrics != nil &&
		metrics.Metrics.Policy == corev1alpha1.MonitoringSourcePolicyAlways
}
