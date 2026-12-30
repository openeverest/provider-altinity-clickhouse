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
	"encoding/json"
	"fmt"
	"path"
	"sort"
	"strings"
	"time"

	chiv1 "github.com/altinity/clickhouse-operator/pkg/apis/clickhouse.altinity.com/v1"
	chtypes "github.com/altinity/clickhouse-operator/pkg/apis/common/types"
	chconfig "github.com/altinity/clickhouse-operator/pkg/model/chi/config"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/yaml"

	backupv1 "github.com/openeverest/openeverest/api/v2/backup/v1"
	"github.com/openeverest/openeverest/api/v2/contract"
	s3class "github.com/openeverest/openeverest/backupstorageclasses/v2/s3"
	"github.com/openeverest/openeverest/provider-runtime/v2/controller"

	"github.com/openeverest/provider-altinity-clickhouse/definition/backupclasses"
	"github.com/openeverest/provider-altinity-clickhouse/internal/common"
	"github.com/openeverest/provider-altinity-clickhouse/internal/openeverestcompat"
)

const (
	backupClassName       = "clickhouse-backup"
	backupConfigKey       = "config.yml"
	backupPodTemplateName = "default"

	// backupUserPropagationDelay is how long the pods may take to see the
	// configuration of ClickHouse and of the sidecar, two volumes that the
	// kubelet updates separately.
	backupUserPropagationDelay = 2 * time.Minute
)

type backupStorageConfig struct {
	SecretName string
	Storage    *backupv1.BackupStorage
	StorageRef string
	Path       string
	Restore    *backupv1.Restore
	Reason     string
	Message    string
}

// desiredBackupStorageConfig returns the storage path the CHI sidecars must
// currently read. A pending/running/failed restore temporarily moves the
// sidecars to the source Backup's path, once no backup of the Instance can
// write there any more; a succeeded restore returns them to the Instance's
// normal path.
func desiredBackupStorageConfig(c *controller.Context) (*backupStorageConfig, error) {
	restore, source, err := activeBackupRestore(c)
	if err != nil {
		return nil, err
	}
	if restore == nil {
		return instanceBackupStorageConfig(c)
	}
	storage, err := c.BackupStorage(source.Spec.StorageRef.Name)
	if err != nil {
		return nil, fmt.Errorf("get BackupStorage for Restore %q: %w", restore.Name, err)
	}
	location := c.BackupLocation(source, storage)
	if location == "" {
		return nil, fmt.Errorf("backup %q has no recorded storage path", source.Name)
	}
	if restore.Status.OperatorRestoreRef == nil {
		own, err := instanceBackupStorageConfig(c)
		if err != nil && !isBackupConfigError(err) {
			return nil, err
		}
		if own != nil && own.Path != "" && (own.Path != location || own.StorageRef != storage.Name) {
			if busy, err := backupMayRun(c); err != nil {
				return nil, err
			} else if busy {
				return own, nil
			}
		}
	}
	return &backupStorageConfig{
		SecretName: backupStorageSecretName(c.Name()),
		Storage:    storage,
		StorageRef: storage.Name,
		Path:       location,
		Restore:    restore,
	}, nil
}

// instanceBackupStorageConfig returns the storage path of the Instance's own
// backups, nil when it takes none.
func instanceBackupStorageConfig(c *controller.Context) (*backupStorageConfig, error) {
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
		SecretName: backupStorageSecretName(c.Name()),
		Storage:    resolved.Storage,
		StorageRef: resolved.Name(),
		Path:       resolved.Path,
		Reason:     resolved.Reason,
		Message:    resolved.Message,
	}, nil
}

// activeBackupRestore returns the oldest Restore that needs the sidecars, with
// its source Backup.
func activeBackupRestore(c *controller.Context) (*backupv1.Restore, *backupv1.Backup, error) {
	restores, err := c.RestoresForInstance()
	if err != nil {
		return nil, nil, err
	}
	sort.SliceStable(restores, func(i, j int) bool {
		return restores[i].CreationTimestamp.Before(&restores[j].CreationTimestamp)
	})
	for i := range restores {
		restore := &restores[i]
		started := restore.Status.OperatorRestoreRef != nil
		// The operator may still be restoring for one that is being deleted.
		if restoreFinished(restore) || (!restore.DeletionTimestamp.IsZero() && !started) {
			continue
		}
		if !started && !layout(c).keeper {
			continue // SyncRestore refuses it.
		}
		ref := restore.Spec.DataSource.Backup
		if restore.Spec.DataSource.Type != backupv1.DataSourceTypeBackup || ref == nil {
			continue
		}
		source := &backupv1.Backup{}
		if err := c.Get(source, ref.BackupRef.Name); err != nil {
			if controller.IsNotFound(err) {
				continue
			}
			return nil, nil, fmt.Errorf("get source Backup %q for Restore %q: %w", ref.BackupRef.Name, restore.Name, err)
		}
		if source.Spec.Origin.InstanceRef == nil || source.Status.Path == "" {
			continue
		}
		if !started && source.Status.State != backupv1.BackupStateSucceeded {
			continue
		}
		return restore, source, nil
	}
	return nil, nil, nil
}

// restoreFinished reports whether nothing runs for the restore any more.
// Failed is final even when the operator started it; an Error after the start
// is not, as the operator may still be restoring.
func restoreFinished(restore *backupv1.Restore) bool {
	switch restore.Status.State {
	case backupv1.RestoreStateSucceeded, backupv1.RestoreStateFailed:
		return true
	case backupv1.RestoreStateError:
		return restore.Status.OperatorRestoreRef == nil
	default:
		return false
	}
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
	params, credentials, err := openeverestcompat.BackupStorageS3(c, desired.Storage)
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
	name := backupSidecarConfigSecretName(c.Name())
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
	params, credentials, err := openeverestcompat.BackupStorageS3(c, desired.Storage)
	if err != nil {
		return false, err
	}
	return config.S3.Endpoint == params.EndpointURL &&
		config.S3.Bucket == desired.Storage.Spec.Location.ObjectStore.Bucket &&
		config.S3.Path == path.Join(desired.Path, "{cluster}", "{shard}") &&
		config.S3.AccessKey == credentials.AccessKeyID, nil
}

// prepareBackupOperatorCredentials creates the Secret the operator would
// generate for the backup sidecars, with their ClickHouse user, before the
// operator creates any pod: clickhouse-backup reads its configuration once
// when it starts, and tries to log in with that for good. The operator adds
// the credentials of the sidecars' API to it.
func prepareBackupOperatorCredentials(c *controller.Context) error {
	desired, err := desiredBackupStorageConfig(c)
	if err != nil || desired == nil {
		return err
	}
	secret := &corev1.Secret{}
	found, err := getOptional(c, secret, backupOperatorCredentialsSecretName(c.Name()))
	if err != nil || found {
		return err
	}
	password, err := generatePassword(common.AppUserPasswordBytes)
	if err != nil {
		return fmt.Errorf("generate the password of the backup user: %w", err)
	}
	instance := c.Instance()
	secret = &corev1.Secret{
		ObjectMeta: c.ObjectMeta(backupOperatorCredentialsSecretName(c.Name())),
		Type:       corev1.SecretTypeOpaque,
		Data: map[string][]byte{
			chconfig.ClickHouseBackupSecretKeyClickHouseUsername: []byte(common.BackupUser),
			chconfig.ClickHouseBackupSecretKeyClickHousePassword: []byte(password),
		},
	}
	// Not as its controller, which is to be the CHI, see adoptBackupSecret.
	if err := controllerutil.SetOwnerReference(instance, secret, c.Client().Scheme()); err != nil {
		return fmt.Errorf("own the backup credentials: %w", err)
	}
	if err := c.Client().Create(c.Context(), secret); err != nil && !apierrors.IsAlreadyExists(err) {
		return fmt.Errorf("create the backup credentials: %w", err)
	}
	return nil
}

// adoptBackupSecret makes the CHI the controller of a Secret the provider
// created: the operator acts on changes and the deletion of its own only.
func adoptBackupSecret(c *controller.Context, secret *corev1.Secret) error {
	if metav1.GetControllerOf(secret) != nil {
		return nil
	}
	chi := &chiv1.ClickHouseInstallation{}
	if err := c.Get(chi, c.Name()); err != nil {
		return client.IgnoreNotFound(err)
	}
	patch := client.MergeFrom(secret.DeepCopy())
	if err := controllerutil.SetControllerReference(chi, secret, c.Client().Scheme()); err != nil {
		return fmt.Errorf("make the ClickHouseInstallation own the backup credentials: %w", err)
	}
	if err := c.Client().Patch(c.Context(), secret, patch); err != nil {
		return fmt.Errorf("make the ClickHouseInstallation own the backup credentials: %w", err)
	}
	return nil
}

// ensureBackupOperatorCredentials gives the backup sidecars a ClickHouse user
// of their own, through the Secret the operator generates for them. The
// operator creates the user and takes it over completely: it may log in from
// localhost only and loses its other rights. Releases before 0.5.1 named the
// administrative user here, which locked every client out of ClickHouse; the
// operator restores that user once the Secret names another one. It restarts
// ClickHouse for that, so an existing cluster moves only when replace is set:
// once the rollout gate let the provider's change through.
func ensureBackupOperatorCredentials(c *controller.Context, replace bool) error {
	desired, err := desiredBackupStorageConfig(c)
	if err != nil || desired == nil {
		return err
	}
	generated := &corev1.Secret{}
	found, err := getOptional(c, generated, backupOperatorCredentialsSecretName(c.Name()))
	if err != nil || !found {
		return err
	}
	username := string(generated.Data[chconfig.ClickHouseBackupSecretKeyClickHouseUsername])
	if username == common.BackupUser && len(generated.Data[chconfig.ClickHouseBackupSecretKeyClickHousePassword]) > 0 {
		return adoptBackupSecret(c, generated)
	}
	if username != "" {
		if !replace {
			return nil
		}
		// An operation that is running keeps the credentials it started
		// with, and would hang once ClickHouse no longer accepts them.
		busy, err := backupOperationRunning(c)
		if err != nil || busy {
			return err
		}
	}
	password, err := generatePassword(common.AppUserPasswordBytes)
	if err != nil {
		return fmt.Errorf("generate the password of the backup user: %w", err)
	}
	patch := client.MergeFrom(generated.DeepCopy())
	if generated.Data == nil {
		generated.Data = map[string][]byte{}
	}
	generated.Data[chconfig.ClickHouseBackupSecretKeyClickHouseUsername] = []byte(common.BackupUser)
	generated.Data[chconfig.ClickHouseBackupSecretKeyClickHousePassword] = []byte(password)
	delete(generated.Annotations, backupUserAppliedAnnotation)
	if err := c.Client().Patch(c.Context(), generated, patch); err != nil {
		return fmt.Errorf("update operator backup credentials: %w", err)
	}
	return nil
}

// backupOperationRunning reports whether the operator is backing up or
// restoring the Instance's cluster, or is about to.
func backupOperationRunning(c *controller.Context) (bool, error) {
	if running, err := operatorBackupRunning(c); err != nil || running {
		return running, err
	}
	schedules, err := instanceSchedules(c)
	if err != nil {
		return false, err
	}
	for _, schedule := range schedules {
		if len(schedule.Status.Active) > 0 {
			return true, nil
		}
	}
	restores := &chiv1.ClickHouseRestoreList{}
	if err := c.List(restores); err != nil {
		return false, fmt.Errorf("list ClickHouseRestores: %w", err)
	}
	for i := range restores.Items {
		if restores.Items[i].Spec.ClickHouseInstallation == c.Name() && !operationFinished(restores.Items[i].Status.Phase) {
			return true, nil
		}
	}
	return false, nil
}

func operationFinished(phase chiv1.OperationPhase) bool {
	switch phase {
	case chiv1.OperationPhaseCompleted, chiv1.OperationPhaseFailed, chiv1.OperationPhaseAborted:
		return true
	default:
		return false
	}
}

func operatorBackupRunning(c *controller.Context) (bool, error) {
	backups := &chiv1.ClickHouseBackupList{}
	if err := c.List(backups); err != nil {
		return false, fmt.Errorf("list ClickHouseBackups: %w", err)
	}
	for i := range backups.Items {
		if backups.Items[i].Spec.ClickHouseInstallation == c.Name() && !operationFinished(backups.Items[i].Status.Phase) {
			return true, nil
		}
	}
	return false, nil
}

// backupMayRun reports whether a backup of the Instance's cluster runs, or a
// schedule could still start one.
func backupMayRun(c *controller.Context) (bool, error) {
	if running, err := operatorBackupRunning(c); err != nil || running {
		return running, err
	}
	schedules, err := instanceSchedules(c)
	if err != nil {
		return false, err
	}
	for _, schedule := range schedules {
		if scheduleMayRun(schedule) {
			return true, nil
		}
	}
	return false, nil
}

// storagePathReady reports whether every sidecar uses the storage path of
// desired. The operator writes the path into the sidecars' configuration, and
// the pods see it within backupUserPropagationDelay.
func storagePathReady(c *controller.Context, desired *backupStorageConfig) (bool, error) {
	since, err := storagePathSince(c, desired)
	return err == nil && !since.IsZero() && time.Since(since) >= backupUserPropagationDelay, err
}

// storagePathSince returns when the sidecars' configuration was first seen with
// the storage of desired, zero when it names another one. The time is counted
// from the last change of what the sidecars have, whatever path that was.
func storagePathSince(c *controller.Context, desired *backupStorageConfig) (time.Time, error) {
	none := time.Time{}
	generated, sidecar := &corev1.Secret{}, &corev1.Secret{}
	if found, err := getOptional(c, generated, backupOperatorCredentialsSecretName(c.Name())); err != nil || !found {
		return none, err
	}
	if found, err := getOptional(c, sidecar, backupSidecarConfigSecretName(c.Name())); err != nil || !found {
		return none, err
	}
	hash, err := backupStorageHash(sidecar.Data[backupConfigKey])
	if err != nil {
		return none, fmt.Errorf("read generated backup Secret %q: %w", sidecar.Name, err)
	}
	seen, since, _ := strings.Cut(generated.Annotations[backupPathAppliedAnnotation], " ")
	applied, err := time.Parse(time.RFC3339, since)
	if seen != hash || err != nil {
		applied = time.Now().UTC()
		patch := client.MergeFrom(generated.DeepCopy())
		if generated.Annotations == nil {
			generated.Annotations = map[string]string{}
		}
		generated.Annotations[backupPathAppliedAnnotation] = hash + " " + applied.Format(time.RFC3339)
		if err := c.Client().Patch(c.Context(), generated, patch); err != nil {
			return none, fmt.Errorf("record when the backup storage path was applied: %w", err)
		}
	}
	if desired == nil || desired.Storage == nil || desired.Reason != "" {
		return none, nil
	}
	if used, err := backupStorageConfigApplied(c, desired); err != nil || !used {
		return none, err
	}
	return applied, nil
}

// backupStorageHash identifies the storage a sidecar configuration names.
func backupStorageHash(raw []byte) (string, error) {
	var config struct {
		S3 map[string]any `json:"s3"`
	}
	if err := yaml.Unmarshal(raw, &config); err != nil {
		return "", err
	}
	encoded, err := json.Marshal(config.S3)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(encoded)
	return hex.EncodeToString(sum[:8]), nil
}

// instancePathReady reports whether the sidecars use the storage path of the
// Instance's own backups, and not that of a restore from another Instance.
func instancePathReady(c *controller.Context) (bool, error) {
	own, err := instanceBackupStorageConfig(c)
	if isBackupConfigError(err) || (err == nil && own == nil) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	// The sidecars' configuration follows the provider's Secret late.
	secret := &corev1.Secret{}
	if found, err := getOptional(c, secret, own.SecretName); err != nil {
		return false, err
	} else if found {
		var config struct {
			S3 struct {
				Path string `json:"path"`
			} `json:"s3"`
		}
		if err := yaml.Unmarshal(secret.Data[backupConfigKey], &config); err != nil {
			return false, fmt.Errorf("decode backup storage Secret %q: %w", secret.Name, err)
		}
		if config.S3.Path != path.Join(own.Path, "{cluster}", "{shard}") {
			return false, nil
		}
	}
	return storagePathReady(c, own)
}

// backupUserReady reports whether ClickHouse and the backup sidecars agree on
// the user the sidecars connect as. A cluster still waiting to leave the
// administrative user of earlier releases goes on with that one. An operation started earlier would retry its connection until
// its deadline, a day later. The operator writes the user into the sidecars'
// configuration after ClickHouse's; the pods then see both within
// backupUserPropagationDelay.
func backupUserReady(c *controller.Context) (bool, error) {
	generated := &corev1.Secret{}
	found, err := getOptional(c, generated, backupOperatorCredentialsSecretName(c.Name()))
	if err != nil || !found {
		return false, err
	}
	switch string(generated.Data[chconfig.ClickHouseBackupSecretKeyClickHouseUsername]) {
	case "":
		return false, nil
	case common.BackupUser:
	default:
		return true, nil
	}
	sidecar := &corev1.Secret{}
	if found, err := getOptional(c, sidecar, backupSidecarConfigSecretName(c.Name())); err != nil || !found {
		return false, err
	}
	var config struct {
		ClickHouse struct {
			Username string `json:"username"`
			Password string `json:"password"`
		} `json:"clickhouse"`
	}
	if err := yaml.Unmarshal(sidecar.Data[backupConfigKey], &config); err != nil {
		return false, fmt.Errorf("decode generated backup Secret %q: %w", sidecar.Name, err)
	}
	if config.ClickHouse.Username != common.BackupUser ||
		config.ClickHouse.Password != string(generated.Data[chconfig.ClickHouseBackupSecretKeyClickHousePassword]) {
		return false, nil
	}
	now := time.Now().UTC()
	if applied, err := time.Parse(time.RFC3339, generated.Annotations[backupUserAppliedAnnotation]); err == nil {
		return now.Sub(applied) >= backupUserPropagationDelay, nil
	}
	patch := client.MergeFrom(generated.DeepCopy())
	if generated.Annotations == nil {
		generated.Annotations = map[string]string{}
	}
	generated.Annotations[backupUserAppliedAnnotation] = now.Format(time.RFC3339)
	if err := c.Client().Patch(c.Context(), generated, patch); err != nil {
		return false, fmt.Errorf("record when the backup user was applied: %w", err)
	}
	return false, nil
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

// backupSidecarConfigSecretName is the Secret the operator writes the
// sidecars' configuration file into.
func backupSidecarConfigSecretName(instance string) string {
	return instance + "-" + common.CHIClusterName + "-backup-config"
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
