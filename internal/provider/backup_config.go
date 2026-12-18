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
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"path"
	"slices"
	"sort"
	"strings"

	chiv1 "github.com/altinity/clickhouse-operator/pkg/apis/clickhouse.altinity.com/v1"
	chtypes "github.com/altinity/clickhouse-operator/pkg/apis/common/types"
	chconfig "github.com/altinity/clickhouse-operator/pkg/model/chi/config"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"

	backupv1alpha1 "github.com/openeverest/openeverest/v2/api/backup/v1alpha1"
	s3class "github.com/openeverest/openeverest/v2/backupstorageclasses/s3"
	"github.com/openeverest/openeverest/v2/contract"
	"github.com/openeverest/openeverest/v2/provider-runtime/controller"

	"github.com/openeverest/provider-altinity-clickhouse/definition/backupclasses"
	"github.com/openeverest/provider-altinity-clickhouse/internal/common"
)

const (
	backupClassName       = "clickhouse-backup"
	backupConfigKey       = "config.yml"
	backupConfigLabel     = "backup.openeverest.io/config"
	backupStorageLabel    = "backup.openeverest.io/storage"
	backupPodTemplateName = "default"
)

type backupStorageConfig struct {
	SecretName string
	Storage    *backupv1alpha1.BackupStorage
	StorageRef string
	Path       string
	Restore    *backupv1alpha1.Restore
	Reason     string
	Message    string
}

// desiredBackupStorageConfig returns the storage path the CHI sidecars must
// currently read. A pending/running/failed restore temporarily moves the
// sidecars to the source Backup's path; a succeeded restore returns them to the
// Instance's normal path.
func desiredBackupStorageConfig(c *controller.Context) (*backupStorageConfig, error) {
	restore, source, err := activeBackupRestore(c)
	if err != nil {
		return nil, err
	}
	if restore != nil {
		storage, err := c.BackupStorage(source.Spec.StorageRef.Name)
		if err != nil {
			return nil, fmt.Errorf("get BackupStorage for Restore %q: %w", restore.Name, err)
		}
		location := c.BackupLocation(source, storage)
		if location == "" {
			return nil, fmt.Errorf("backup %q has no recorded storage path", source.Name)
		}
		return &backupStorageConfig{
			SecretName: backupStorageSecretName(c.Name()),
			Storage:    storage,
			StorageRef: storage.Name,
			Path:       location,
			Restore:    restore,
		}, nil
	}

	spec := c.Instance().Spec.Backup
	if spec == nil || !spec.Enabled {
		return nil, nil
	}
	storages, err := c.BackupStorages()
	if err != nil {
		return nil, err
	}
	if len(storages) != 1 {
		return nil, &controller.BackupConfigError{
			Reason:  "BackupStorageInvalid",
			Message: fmt.Sprintf("clickhouse-backup needs exactly one registered BackupStorage, got %d", len(storages)),
		}
	}
	resolved := storages[0]
	return &backupStorageConfig{
		SecretName: boundedBackupResourceName(c.Name()+"-backup-storage", 253),
		Storage:    resolved.Storage,
		StorageRef: resolved.Name(),
		Path:       resolved.Path,
		Reason:     resolved.Reason,
		Message:    resolved.Message,
	}, nil
}

func activeBackupRestore(c *controller.Context) (*backupv1alpha1.Restore, *backupv1alpha1.Backup, error) {
	restores, err := c.RestoresForInstance()
	if err != nil {
		return nil, nil, err
	}
	sort.SliceStable(restores, func(i, j int) bool {
		return restores[i].CreationTimestamp.Before(&restores[j].CreationTimestamp)
	})
	for i := range restores {
		restore := &restores[i]
		if !restore.DeletionTimestamp.IsZero() || restore.Status.State == backupv1alpha1.RestoreStateSucceeded ||
			((restore.Status.State == backupv1alpha1.RestoreStateFailed ||
				restore.Status.State == backupv1alpha1.RestoreStateError) &&
				restore.Status.OperatorRestoreRef == nil) {
			continue
		}
		ref := restore.Spec.DataSource.Backup
		if restore.Spec.DataSource.Type != backupv1alpha1.DataSourceTypeBackup || ref == nil {
			continue
		}
		source := &backupv1alpha1.Backup{}
		if err := c.Get(source, ref.BackupRef.Name); err != nil {
			if controller.IsNotFound(err) {
				continue
			}
			return nil, nil, fmt.Errorf("get source Backup %q for Restore %q: %w", ref.BackupRef.Name, restore.Name, err)
		}
		if source.Spec.Origin.External == nil && source.Status.Path == "" {
			continue
		}
		if source.Spec.Origin.InstanceRef == nil || source.Spec.Origin.InstanceRef.Name != c.Name() {
			continue
		}
		return restore, source, nil
	}
	return nil, nil, nil
}

func ensureBackupStorageSecret(c *controller.Context) error {
	desired, err := desiredBackupStorageConfig(c)
	if err != nil {
		return err
	}

	secrets := &corev1.SecretList{}
	if err := c.List(secrets); err != nil {
		return fmt.Errorf("list backup storage Secrets: %w", err)
	}
	keep := ""
	if desired != nil {
		keep = desired.SecretName
	}
	currentSecret := ""
	chi := &chiv1.ClickHouseInstallation{}
	if err := c.Get(chi, c.Name()); err == nil && chi.Spec.Backup != nil {
		currentSecret = chi.Spec.Backup.GetStorageConfigSecretName()
	} else if err != nil && !controller.IsNotFound(err) {
		return fmt.Errorf("get ClickHouseInstallation backup config: %w", err)
	}
	for i := range secrets.Items {
		secret := &secrets.Items[i]
		if secret.Labels[backupConfigLabel] != "true" ||
			secret.Labels[contract.ProviderLabel] != common.ProviderName ||
			!metav1.IsControlledBy(secret, c.Instance()) ||
			secret.Name == keep || secret.Name == currentSecret {
			continue
		}
		if err := c.Delete(secret); err != nil {
			return fmt.Errorf("delete stale backup storage Secret %q: %w", secret.Name, err)
		}
	}
	if desired == nil {
		return nil
	}

	data, err := renderBackupStorageConfig(c, desired)
	if err != nil {
		if desired.Reason == "" && desired.Restore == nil {
			c.RejectBackupStorage(desired.StorageRef, err)
		}
		existing := &corev1.Secret{}
		if found, findErr := getOptional(c, existing, desired.SecretName); findErr != nil {
			return findErr
		} else if found {
			return nil
		}
		return &controller.BackupConfigError{Reason: "BackupStorageInvalid", Message: err.Error()}
	}
	secret := &corev1.Secret{
		ObjectMeta: c.ObjectMeta(desired.SecretName),
		Type:       corev1.SecretTypeOpaque,
		Data:       map[string][]byte{backupConfigKey: data},
	}
	secret.Labels[backupConfigLabel] = "true"
	secret.Labels[backupStorageLabel] = desired.StorageRef
	if err := c.Apply(secret); err != nil {
		return fmt.Errorf("apply backup storage Secret %q: %w", desired.SecretName, err)
	}
	return nil
}

func renderBackupStorageConfig(c *controller.Context, desired *backupStorageConfig) ([]byte, error) {
	if desired.Reason != "" {
		return nil, fmt.Errorf("%s: %s", desired.Reason, desired.Message)
	}
	if desired.Storage == nil {
		return nil, fmt.Errorf("BackupStorage %q not found", desired.StorageRef)
	}
	params, credentials, err := c.BackupStorageS3(desired.Storage)
	if err != nil {
		return nil, err
	}
	tls, err := c.BackupStorageTLS(desired.Storage, backupclasses.TLSSupport(backupClassName, s3class.ClassName))
	if err != nil {
		return nil, err
	}
	if strings.Trim(desired.Path, "/") == "" {
		return nil, fmt.Errorf("backup storage path is empty")
	}
	config := struct {
		General map[string]any `json:"general"`
		S3      map[string]any `json:"s3"`
	}{
		General: map[string]any{"remote_storage": "s3"},
		S3: map[string]any{
			"endpoint":         params.EndpointURL,
			"region":           params.Region,
			"bucket":           desired.Storage.Spec.Location.ObjectStore.Bucket,
			"path":             path.Join(desired.Path, "{cluster}", "{shard}"),
			"object_disk_path": path.Join(desired.Path, "object_disks", "{cluster}", "{shard}"),
			"access_key":       credentials.AccessKeyID,
			"secret_key":       credentials.SecretAccessKey,
			"force_path_style": params.ForcePathStyle,
		},
	}
	if tls.InsecureSkipVerify {
		config.S3["disable_cert_verification"] = true
	}
	return yaml.Marshal(config)
}

func backupStorageConfigApplied(c *controller.Context, desired *backupStorageConfig) (bool, error) {
	secret := &corev1.Secret{}
	name := c.Name() + "-" + common.CHIClusterName + "-backup-config"
	if found, err := getOptional(c, secret, name); err != nil {
		return false, err
	} else if !found {
		return false, nil
	}
	var config struct {
		S3 struct {
			Endpoint  string `json:"endpoint"`
			Bucket    string `json:"bucket"`
			Path      string `json:"path"`
			AccessKey string `json:"access_key"`
		} `json:"s3"`
	}
	if err := yaml.Unmarshal(secret.Data[backupConfigKey], &config); err != nil {
		return false, fmt.Errorf("decode generated backup storage Secret %q: %w", name, err)
	}
	params, credentials, err := c.BackupStorageS3(desired.Storage)
	if err != nil {
		return false, err
	}
	return config.S3.Endpoint == params.EndpointURL &&
		config.S3.Bucket == desired.Storage.Spec.Location.ObjectStore.Bucket &&
		config.S3.Path == path.Join(desired.Path, "{cluster}", "{shard}") &&
		config.S3.AccessKey == credentials.AccessKeyID, nil
}

func ensureBackupOperatorCredentials(c *controller.Context) error {
	desired, err := desiredBackupStorageConfig(c)
	if err != nil || desired == nil {
		return err
	}
	generated := &corev1.Secret{}
	found, err := getOptional(c, generated, backupOperatorCredentialsSecretName(c.Name()))
	if err != nil || !found {
		return err
	}
	credentials := &corev1.Secret{}
	if err := c.Get(credentials, credentialsSecretName(c.Name())); err != nil {
		return fmt.Errorf("get ClickHouse credentials for backup sidecars: %w", err)
	}
	username := credentials.Data[common.CredentialsKeyUsername]
	password := credentials.Data[common.CredentialsKeyPassword]
	if len(username) == 0 || len(password) == 0 {
		return fmt.Errorf("ClickHouse credentials for backup sidecars are incomplete")
	}
	changed := !slices.Equal(generated.Data[chconfig.ClickHouseBackupSecretKeyClickHouseUsername], username) ||
		!slices.Equal(generated.Data[chconfig.ClickHouseBackupSecretKeyClickHousePassword], password)
	if !changed {
		return nil
	}
	patch := client.MergeFrom(generated.DeepCopy())
	if generated.Data == nil {
		generated.Data = map[string][]byte{}
	}
	generated.Data[chconfig.ClickHouseBackupSecretKeyClickHouseUsername] = slices.Clone(username)
	generated.Data[chconfig.ClickHouseBackupSecretKeyClickHousePassword] = slices.Clone(password)
	if err := c.Client().Patch(c.Context(), generated, patch); err != nil {
		return fmt.Errorf("update operator backup credentials: %w", err)
	}
	return nil
}

func applyBackupToCHI(c *controller.Context, spec *chiv1.ChiSpec) error {
	desired, err := desiredBackupStorageConfig(c)
	if err != nil || desired == nil {
		return err
	}
	spec.Backup = &chiv1.ClusterBackup{
		Enabled:       chtypes.NewStringBool(true),
		PodTemplate:   chtypes.NewString(backupPodTemplateName),
		StorageConfig: chiv1.NewStorageConfig(desired.SecretName, backupConfigKey),
	}
	image, err := backupAgentImage(c)
	if err != nil {
		return err
	}
	component := c.Instance().Spec.Components[common.ComponentBackupAgent]
	sidecar := corev1.Container{
		Name:  common.ContainerBackup,
		Image: image,
		Resources: corev1.ResourceRequirements{
			Requests: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("50m"),
				corev1.ResourceMemory: resource.MustParse("128Mi"),
			},
			Limits: corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("500m"),
				corev1.ResourceMemory: resource.MustParse("1Gi"),
			},
		},
	}
	applyBackupResources(&sidecar.Resources, component.Resources)
	for i := range spec.Templates.PodTemplates {
		if spec.Templates.PodTemplates[i].Name == backupPodTemplateName {
			spec.Templates.PodTemplates[i].Spec.Containers = append(
				spec.Templates.PodTemplates[i].Spec.Containers, sidecar)
			return nil
		}
	}
	return fmt.Errorf("ClickHouse pod template %q is missing", backupPodTemplateName)
}

func applyBackupResources(out *corev1.ResourceRequirements, declared *corev1.ResourceRequirements) {
	if declared == nil {
		return
	}
	for _, name := range []corev1.ResourceName{corev1.ResourceCPU, corev1.ResourceMemory} {
		if q, ok := declared.Requests[name]; ok && !q.IsZero() {
			out.Requests[name] = q
		}
		if q, ok := declared.Limits[name]; ok && !q.IsZero() {
			out.Limits[name] = q
		}
	}
}

func backupAgentImage(c *controller.Context) (string, error) {
	spec, err := c.ProviderSpec()
	if err != nil {
		return "", fmt.Errorf("get provider spec: %w", err)
	}
	component := c.Instance().Spec.Components[common.ComponentBackupAgent]
	version := component.Version
	if version == "" {
		if bundle, err := controller.ResolveVersionBundle(spec, controller.EffectiveVersionBundleName(spec, c.Instance())); err == nil {
			version = bundle.Components[common.ComponentBackupAgent]
		}
	}
	if version != "" {
		if image := controller.GetImageForVersion(spec, common.ComponentBackupAgent, version); image != "" {
			return image, nil
		}
	}
	if image := controller.GetDefaultImageForComponent(spec, common.ComponentBackupAgent); image != "" {
		return image, nil
	}
	return "", fmt.Errorf("no image found for the backupAgent component")
}

func boundedBackupResourceName(name string, max int) string {
	if len(name) <= max {
		return name
	}
	sum := sha256.Sum256([]byte(name))
	suffix := "-" + hex.EncodeToString(sum[:4])
	return strings.TrimRight(name[:max-len(suffix)], "-.") + suffix
}

func backupStorageSecretName(instance string) string {
	return boundedBackupResourceName(instance+"-backup-storage", 253)
}

func backupOperatorCredentialsSecretName(instance string) string {
	return instance + "-auto-backup-secret"
}

func backupCompletedAt(t *metav1.Time) *metav1.Time {
	if t == nil {
		return nil
	}
	return t.DeepCopy()
}
