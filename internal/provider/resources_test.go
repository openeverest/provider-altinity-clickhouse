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
	"k8s.io/apimachinery/pkg/api/resource"

	oecorev1 "github.com/openeverest/openeverest/api/v2/core/v1"

	"github.com/openeverest/provider-altinity-clickhouse/internal/common"
)

func list(cpu, memory string) corev1.ResourceList {
	l := corev1.ResourceList{}
	if cpu != "" {
		l[corev1.ResourceCPU] = resource.MustParse(cpu)
	}
	if memory != "" {
		l[corev1.ResourceMemory] = resource.MustParse(memory)
	}
	return l
}

func TestResolveResources(t *testing.T) {
	tests := []struct {
		name                      string
		declared                  *corev1.ResourceRequirements
		limitCPU, limitMemory     string
		requestCPU, requestMemory string
	}{
		{name: "unset: no requests or limits"},
		{name: "empty: no requests or limits", declared: &corev1.ResourceRequirements{}},
		{name: "limits only: requests follow", declared: &corev1.ResourceRequirements{Limits: list("2", "8Gi")},
			limitCPU: "2", limitMemory: "8Gi", requestCPU: "2", requestMemory: "8Gi"},
		{name: "requests only: no limits", declared: &corev1.ResourceRequirements{Requests: list("500m", "2G")},
			requestCPU: "500m", requestMemory: "2G"},
		{name: "a CPU limit alone bounds only CPU", declared: &corev1.ResourceRequirements{Limits: list("2", "")},
			limitCPU: "2", requestCPU: "2"},
		{name: "both", declared: &corev1.ResourceRequirements{Requests: list("1", "2Gi"), Limits: list("2", "4Gi")},
			limitCPU: "2", limitMemory: "4Gi", requestCPU: "1", requestMemory: "2Gi"},
		{name: "a zero value counts as unset", declared: &corev1.ResourceRequirements{Limits: list("0", "4Gi")},
			limitMemory: "4Gi", requestMemory: "4Gi"},
	}
	quantity := func(l corev1.ResourceList, name corev1.ResourceName) string {
		if q, ok := l[name]; ok {
			return q.String()
		}
		return ""
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for _, got := range []corev1.ResourceRequirements{
				resolveResources(oecorev1.ComponentSpec{Resources: tt.declared}),
				resolveKeeperResources(oecorev1.ComponentSpec{Resources: tt.declared}),
			} {
				assert.Equal(t, tt.limitCPU, quantity(got.Limits, corev1.ResourceCPU))
				assert.Equal(t, tt.limitMemory, quantity(got.Limits, corev1.ResourceMemory))
				assert.Equal(t, tt.requestCPU, quantity(got.Requests, corev1.ResourceCPU))
				assert.Equal(t, tt.requestMemory, quantity(got.Requests, corev1.ResourceMemory))
				if tt.limitCPU == "" && tt.limitMemory == "" {
					assert.Nil(t, got.Limits, "no empty limits list")
				}
			}
		})
	}
}

// The README example used to set requests, which were silently ignored.
func TestBuildCHIHonoursRequests(t *testing.T) {
	instance := newTestInstance("db", "ns", "")
	engine := instance.Spec.Components[common.ComponentEngine]
	engine.Resources = &corev1.ResourceRequirements{Requests: list("500m", "2G")}
	instance.Spec.Components[common.ComponentEngine] = engine

	chi, err := buildCHI(newTestContext(t, instance), replicasLayout(1))
	require.NoError(t, err)
	container := chi.Spec.Templates.PodTemplates[0].Spec.Containers[0]
	assert.Equal(t, "500m", container.Resources.Requests.Cpu().String())
	assert.Equal(t, "2G", container.Resources.Requests.Memory().String())
	assert.Empty(t, container.Resources.Limits, "the provider sets no limits of its own")
}

// An engine without resources runs without requests or limits.
func TestBuildCHIWithoutResources(t *testing.T) {
	instance := newTestInstance("db", "ns", "")
	engine := instance.Spec.Components[common.ComponentEngine]
	engine.Resources = nil
	instance.Spec.Components[common.ComponentEngine] = engine

	chi, err := buildCHI(newTestContext(t, instance), replicasLayout(1))
	require.NoError(t, err)
	assert.Equal(t, corev1.ResourceRequirements{}, chi.Spec.Templates.PodTemplates[0].Spec.Containers[0].Resources)
}
