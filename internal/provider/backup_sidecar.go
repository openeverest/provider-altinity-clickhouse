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
	"strconv"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/util/intstr"

	backupv1alpha1 "github.com/openeverest/openeverest/v2/api/backup/v1alpha1"
	corev1alpha1 "github.com/openeverest/openeverest/v2/api/core/v1alpha1"
	"github.com/openeverest/openeverest/v2/backupstorageclasses/s3"
	"github.com/openeverest/openeverest/v2/provider-runtime/controller"

	"github.com/openeverest/provider-altinity-clickhouse/definition/backupclasses"
	"github.com/openeverest/provider-altinity-clickhouse/internal/common"
)

const backupClassName = "clickhouse-backup"

func backupEnabled(c *controller.Context) bool {
	cfg := c.Instance().Spec.Backup
	return cfg != nil && cfg.Enabled
}

func buildBackupContainer(c *controller.Context) (*corev1.Container, error) {
	if !backupEnabled(c) {
		return nil, nil
	}

	spec, err := c.ProviderSpec()
	if err != nil {
		return nil, fmt.Errorf("get provider spec: %w", err)
	}
	credentials := credentialsSecretName(c.Name())
	container := &corev1.Container{
		Name:  common.ContainerBackup,
		Image: backupAgentImage(spec, c.Instance()),
		Args:  []string{"server"},
		Ports: []corev1.ContainerPort{{
			Name: "backup-api", ContainerPort: common.BackupAPIPort, Protocol: corev1.ProtocolTCP,
		}},
		Env: []corev1.EnvVar{
			{Name: "LOG_LEVEL", Value: "info"},
			{Name: "REMOTE_STORAGE", Value: "none"},
			{Name: "ALLOW_EMPTY_BACKUPS", Value: "false"},
			{Name: "CLICKHOUSE_HOST", Value: "localhost"},
			{Name: "CLICKHOUSE_PORT", Value: strconv.Itoa(common.TCPPort)},
			{Name: "CLICKHOUSE_USERNAME", ValueFrom: secretKeyRef(credentials, common.CredentialsKeyUsername)},
			{Name: "CLICKHOUSE_PASSWORD", ValueFrom: secretKeyRef(credentials, common.CredentialsKeyPassword)},
			{Name: "CLICKHOUSE_TIMEOUT", Value: "4h"},
			{Name: "CLICKHOUSE_SKIP_RESTORE_NON_SHARDED_REPLICATED_TABLES", Value: "true"},
			{Name: "CLICKHOUSE_SKIP_CHECK_NON_SHARDED_REPLICATED_TABLES_CLUSTER", Value: "{cluster}"},
			{Name: "API_LISTEN", Value: fmt.Sprintf("0.0.0.0:%d", common.BackupAPIPort)},
			{Name: "API_USERNAME", ValueFrom: secretKeyRef(credentials, common.CredentialsKeyUsername)},
			{Name: "API_PASSWORD", ValueFrom: secretKeyRef(credentials, common.CredentialsKeyPassword)},
			{Name: "API_BACKUP_ACTIONS_SKIP_COMMANDS", Value: "list"},
			{Name: "BACKUPS_TO_KEEP_LOCAL", Value: "0"},
			{Name: "BACKUPS_TO_KEEP_REMOTE", Value: "0"},
		},
		ReadinessProbe: &corev1.Probe{
			ProbeHandler: corev1.ProbeHandler{
				TCPSocket: &corev1.TCPSocketAction{Port: intstr.FromInt32(common.BackupAPIPort)},
			},
		},
		Resources: backupAgentResources(c.Instance().Spec.Components[common.ComponentBackupAgent].Resources),
		SecurityContext: &corev1.SecurityContext{
			RunAsUser:                pointerInt64(101),
			RunAsGroup:               pointerInt64(101),
			AllowPrivilegeEscalation: pointerBool(false),
		},
	}

	resolved, err := c.BackupStorages()
	if err != nil {
		return nil, fmt.Errorf("resolve backup storages: %w", err)
	}
	for _, storage := range resolved {
		if !storage.Apply() {
			continue
		}
		env, err := backupStorageEnv(c, storage.Storage, storage.Path)
		if err != nil {
			c.RejectBackupStorage(storage.Name(), err)
			continue
		}
		container.Env = mergeEnv(container.Env, env)
		break
	}

	return container, nil
}

func mergeEnv(base, overrides []corev1.EnvVar) []corev1.EnvVar {
	positions := make(map[string]int, len(base))
	for i := range base {
		positions[base[i].Name] = i
	}
	for _, env := range overrides {
		if i, ok := positions[env.Name]; ok {
			base[i] = env
			continue
		}
		positions[env.Name] = len(base)
		base = append(base, env)
	}
	return base
}

func backupAgentImage(spec *corev1alpha1.ProviderSpec, in *corev1alpha1.Instance) string {
	agent := in.Spec.Components[common.ComponentBackupAgent]
	version := agent.Version
	if version == "" {
		if bundle, err := controller.ResolveVersionBundle(spec, controller.EffectiveVersionBundleName(spec, in)); err == nil {
			version = bundle.Components[common.ComponentBackupAgent]
		}
	}
	if image := controller.GetImageForVersion(spec, common.ComponentBackupAgent, version); image != "" {
		return image
	}
	return controller.GetDefaultImageForComponent(spec, common.ComponentBackupAgent)
}

func backupAgentResources(resources *corev1.ResourceRequirements) corev1.ResourceRequirements {
	out := corev1.ResourceRequirements{
		Requests: corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("50m"),
			corev1.ResourceMemory: resource.MustParse("128Mi"),
		},
		Limits: corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("500m"),
			corev1.ResourceMemory: resource.MustParse("1Gi"),
		},
	}
	if resources != nil {
		if !resources.Requests.Cpu().IsZero() {
			out.Requests[corev1.ResourceCPU] = *resources.Requests.Cpu()
		}
		if !resources.Requests.Memory().IsZero() {
			out.Requests[corev1.ResourceMemory] = *resources.Requests.Memory()
		}
		if !resources.Limits.Cpu().IsZero() {
			out.Limits[corev1.ResourceCPU] = *resources.Limits.Cpu()
		}
		if !resources.Limits.Memory().IsZero() {
			out.Limits[corev1.ResourceMemory] = *resources.Limits.Memory()
		}
	}
	return out
}

func backupStorageEnv(c *controller.Context, storage *backupv1alpha1.BackupStorage, path string) ([]corev1.EnvVar, error) {
	params, _, err := c.BackupStorageS3(storage)
	if err != nil {
		return nil, err
	}
	tls, err := c.BackupStorageTLS(storage, backupclasses.TLSSupport(backupClassName, s3.ClassName))
	if err != nil {
		return nil, err
	}
	endpoint, err := params.Endpoint()
	if err != nil {
		return nil, err
	}
	ref := storage.Spec.Authentication.CredentialsSecretRef
	if ref == nil {
		return nil, fmt.Errorf("BackupStorage %q has no AccessKey credentials Secret", storage.Name)
	}
	return []corev1.EnvVar{
		{Name: "REMOTE_STORAGE", Value: "s3"},
		{Name: "S3_ENDPOINT", Value: params.EndpointURL},
		{Name: "S3_REGION", Value: params.Region},
		{Name: "S3_BUCKET", Value: storage.Spec.Location.ObjectStore.Bucket},
		{Name: "S3_PATH", Value: path},
		{Name: "S3_ACCESS_KEY", ValueFrom: secretKeyRef(ref.Name, s3.KeyAWSAccessKeyID)},
		{Name: "S3_SECRET_KEY", ValueFrom: secretKeyRef(ref.Name, s3.KeyAWSSecretAccessKey)},
		{Name: "S3_FORCE_PATH_STYLE", Value: strconv.FormatBool(params.ForcePathStyle)},
		{Name: "S3_DISABLE_SSL", Value: strconv.FormatBool(!endpoint.Secure)},
		{Name: "S3_DISABLE_CERT_VERIFICATION", Value: strconv.FormatBool(tls.InsecureSkipVerify)},
	}, nil
}

func secretKeyRef(secret, key string) *corev1.EnvVarSource {
	return &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{
		LocalObjectReference: corev1.LocalObjectReference{Name: secret},
		Key:                  key,
	}}
}

func pointerInt64(v int64) *int64 { return &v }
func pointerBool(v bool) *bool    { return &v }
