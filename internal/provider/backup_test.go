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
	"time"

	chiv1 "github.com/altinity/clickhouse-operator/pkg/apis/clickhouse.altinity.com/v1"
	chconfig "github.com/altinity/clickhouse-operator/pkg/model/chi/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"

	backupv1alpha1 "github.com/openeverest/openeverest/v2/api/backup/v1alpha1"
	commonv1alpha1 "github.com/openeverest/openeverest/v2/api/common/v1alpha1"
	corev1alpha1 "github.com/openeverest/openeverest/v2/api/core/v1alpha1"
	"github.com/openeverest/openeverest/v2/provider-runtime/controller"

	"github.com/openeverest/provider-altinity-clickhouse/internal/common"
)

func TestNativeBackupConfig(t *testing.T) {
	instance, credentials := backupTestInstance()
	instance.UID = types.UID("instance-uid")
	storage, storageSecret := backupTestStorage()
	c := newTestContext(t, instance, credentials, backupAccepted(storage), storageSecret)

	require.NoError(t, ensureBackupStorageSecret(c))
	chi, err := buildCHI(c, layout(c))
	require.NoError(t, err)

	secret := &corev1.Secret{}
	require.NoError(t, c.Get(secret, backupStorageSecretName(instance.Name)))
	config := string(secret.Data[backupConfigKey])
	assert.Contains(t, config, "remote_storage: s3")
	assert.Contains(t, config, "bucket: backups")
	assert.Contains(t, config, "path: team/backups/ns/db/instance-uid/s3/{cluster}/{shard}")
	assert.Contains(t, config,
		"object_disk_path: team/backups/ns/db/instance-uid/s3/object_disks/{cluster}/{shard}")
	assert.Contains(t, config, "access_key: access")
	assert.Contains(t, config, "secret_key: secret")

	assert.Equal(t, secret.Name, chi.Spec.Backup.GetStorageConfigSecretName())
	require.Len(t, chi.Spec.Templates.PodTemplates, 1)
	require.Len(t, chi.Spec.Templates.PodTemplates[0].Spec.Containers, 2)
	assert.Equal(t, common.ContainerBackup, chi.Spec.Templates.PodTemplates[0].Spec.Containers[1].Name)
	assert.Equal(t, "altinity/clickhouse-backup:2.8.3", chi.Spec.Templates.PodTemplates[0].Spec.Containers[1].Image)
}

func TestBackupStorageSecretCleanupIsInstanceScoped(t *testing.T) {
	instance, credentials := backupTestInstance()
	instance.UID = types.UID("source-uid")
	storage, storageSecret := backupTestStorage()
	controllerFlag := true
	other := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name: "target-backup-storage", Namespace: instance.Namespace,
			Labels: map[string]string{
				backupConfigLabel:        "true",
				controller.ProviderLabel: common.ProviderName,
			},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: corev1alpha1.GroupVersion.String(), Kind: "Instance",
				Name: "target", UID: types.UID("target-uid"), Controller: &controllerFlag,
			}},
		},
	}
	c := newTestContext(t, instance, credentials, backupAccepted(storage), storageSecret, other)

	require.NoError(t, ensureBackupStorageSecret(c))
	assert.NoError(t, c.Get(&corev1.Secret{}, other.Name))
}

func TestBackupOperatorCredentialsPopulateGeneratedSecret(t *testing.T) {
	instance, credentials := backupTestInstance()
	storage, storageSecret := backupTestStorage()
	operatorSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: backupOperatorCredentialsSecretName(instance.Name), Namespace: instance.Namespace},
		Data: map[string][]byte{
			chconfig.ClickHouseBackupSecretKeyAPIUsername: []byte("generated-user"),
			chconfig.ClickHouseBackupSecretKeyAPIPassword: []byte("generated-password"),
		},
	}
	c := newTestContext(t, instance, credentials, backupAccepted(storage), storageSecret, operatorSecret)

	require.NoError(t, ensureBackupOperatorCredentials(c))
	got := &corev1.Secret{}
	require.NoError(t, c.Get(got, operatorSecret.Name))
	assert.Equal(t, "admin", string(got.Data[chconfig.ClickHouseBackupSecretKeyClickHouseUsername]))
	assert.Equal(t, "clickhouse-password", string(got.Data[chconfig.ClickHouseBackupSecretKeyClickHousePassword]))
	assert.Equal(t, "generated-user", string(got.Data[chconfig.ClickHouseBackupSecretKeyAPIUsername]))
}

func TestSyncBackupUsesNativeClickHouseBackup(t *testing.T) {
	instance, credentials := backupTestInstance()
	backup := backupTestBackup("nightly", instance.Name)
	backup.Status.Path = "team/backups/ns/db/instance-uid/s3"
	storage, storageSecret := backupTestStorage()
	c := newTestContext(t, instance, credentials, backup, backupAccepted(storage), storageSecret)

	status, err := New().SyncBackup(c, backup)
	require.NoError(t, err)
	assert.Equal(t, backupv1alpha1.BackupStatePending, status.State)
	assert.Equal(t, chiv1.ClickHouseBackupCRDResourceKind, status.OperatorBackupRef.Kind)

	operatorBackup := &chiv1.ClickHouseBackup{}
	require.NoError(t, c.Get(operatorBackup, backup.Name))
	assert.Equal(t, instance.Name, operatorBackup.Spec.ClickHouseInstallation)
	assert.Equal(t, engineBackupName(backup), operatorBackup.Spec.BackupName)
	assert.Equal(t, backup.UID, operatorBackup.OwnerReferences[0].UID)
}

func TestCrossInstanceRestoreTemporarilyUsesSourcePath(t *testing.T) {
	instance, credentials := backupTestInstance()
	source := backupTestBackup("source-backup", "source")
	source.Status.Path = "team/backups/ns/source/source-uid/s3"
	source.Status.State = backupv1alpha1.BackupStateSucceeded
	restore := &backupv1alpha1.Restore{
		ObjectMeta: metav1.ObjectMeta{
			Name: "restore-source", Namespace: instance.Namespace, UID: types.UID("restore-uid"),
			Annotations: map[string]string{
				"backup.openeverest.io/config-applied-at": time.Now().Add(-backupConfigPropagationDelay).Format(time.RFC3339Nano),
			},
		},
		Spec: backupv1alpha1.RestoreSpec{
			InstanceRef: commonv1alpha1.ObjectRef{Name: instance.Name},
			DataSource: backupv1alpha1.DataSource{
				Type: backupv1alpha1.DataSourceTypeBackup,
				Backup: &backupv1alpha1.DataSourceBackup{
					BackupRef: commonv1alpha1.ObjectRef{Name: source.Name},
				},
			},
		},
	}
	storage, storageSecret := backupTestStorage()
	c := newTestContext(t, instance, credentials, source, restore, backupAccepted(storage), storageSecret)

	desired, err := desiredBackupStorageConfig(c)
	require.NoError(t, err)
	assert.Equal(t, restore.Name, desired.Restore.Name)
	assert.Equal(t, source.Status.Path, desired.Path)
	require.NoError(t, ensureBackupStorageSecret(c))

	secret := &corev1.Secret{}
	require.NoError(t, c.Get(secret, desired.SecretName))
	assert.Contains(t, string(secret.Data[backupConfigKey]),
		"path: "+source.Status.Path+"/{cluster}/{shard}")

	chi, err := buildCHI(c, layout(c))
	require.NoError(t, err)
	chi.Status = &chiv1.Status{Status: chiv1.StatusCompleted}
	require.NoError(t, c.Client().Create(c.Context(), chi))
	generatedConfig, err := renderBackupStorageConfig(c, desired)
	require.NoError(t, err)
	require.NoError(t, c.Client().Create(c.Context(), &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name: instance.Name + "-" + common.CHIClusterName + "-backup-config", Namespace: instance.Namespace,
		},
		Data: map[string][]byte{backupConfigKey: generatedConfig},
	}))
	status, err := New().SyncRestore(c, restore)
	require.NoError(t, err)
	assert.Equal(t, backupv1alpha1.RestoreStatePending, status.State)
	operatorRestore := &chiv1.ClickHouseRestore{}
	require.NoError(t, c.Get(operatorRestore, restore.Name))
	assert.Equal(t, source.Spec.Origin.InstanceRef.Name, operatorRestore.Spec.SourceInstallation)
}

func TestRestoreEnablesSidecarOnInstanceWithoutBackupConfiguration(t *testing.T) {
	instance := newTestInstance("target", "ns", "")
	credentials := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name: credentialsSecretName(instance.Name), Namespace: instance.Namespace,
		},
		Data: map[string][]byte{
			common.CredentialsKeyUsername: []byte("admin"),
			common.CredentialsKeyPassword: []byte("clickhouse-password"),
		},
	}
	source := backupTestBackup("source-backup", "source")
	source.Status.Path = "team/backups/ns/source/source-uid/s3"
	source.Status.State = backupv1alpha1.BackupStateSucceeded
	restore := &backupv1alpha1.Restore{
		ObjectMeta: metav1.ObjectMeta{
			Name: "restore-source", Namespace: instance.Namespace, UID: types.UID("restore-uid"),
		},
		Spec: backupv1alpha1.RestoreSpec{
			InstanceRef: commonv1alpha1.ObjectRef{Name: instance.Name},
			DataSource: backupv1alpha1.DataSource{
				Type: backupv1alpha1.DataSourceTypeBackup,
				Backup: &backupv1alpha1.DataSourceBackup{
					BackupRef: commonv1alpha1.ObjectRef{Name: source.Name},
				},
			},
		},
	}
	storage, storageSecret := backupTestStorage()
	c := newTestContext(t, instance, credentials, source, restore, backupAccepted(storage), storageSecret)

	desired, err := desiredBackupStorageConfig(c)
	require.NoError(t, err)
	require.NotNil(t, desired)
	chi, err := buildCHI(c, layout(c))
	require.NoError(t, err)
	require.NotNil(t, chi.Spec.Backup)
	assert.Equal(t, desired.SecretName, chi.Spec.Backup.GetStorageConfigSecretName())
	require.Len(t, chi.Spec.Templates.PodTemplates[0].Spec.Containers, 2)
}

func TestCleanupBackupDeletesRemoteDataBeforeOperatorResource(t *testing.T) {
	instance, credentials := backupTestInstance()
	backup := backupTestBackup("nightly", instance.Name)
	backup.Status.Path = "team/backups/ns/db/instance-uid/s3"
	backup.Spec.DeletionPolicy = backupv1alpha1.BackupDeletionPolicyDelete
	operatorBackup := &chiv1.ClickHouseBackup{
		ObjectMeta: metav1.ObjectMeta{Name: backup.Name, Namespace: backup.Namespace},
	}
	storage, storageSecret := backupTestStorage()
	c := newTestContext(t, instance, credentials, backup, operatorBackup,
		backupAccepted(storage), storageSecret)
	p := New()
	deleteCalls := 0
	p.backupDataDeleter = func(*controller.Context, *backupv1alpha1.Backup) (bool, error) {
		deleteCalls++
		return deleteCalls > 1, nil
	}

	done, err := p.CleanupBackup(c, backup)
	require.NoError(t, err)
	assert.False(t, done)
	assert.Equal(t, 1, deleteCalls)
	require.NoError(t, c.Get(&chiv1.ClickHouseBackup{}, backup.Name))

	done, err = p.CleanupBackup(c, backup)
	require.NoError(t, err)
	assert.False(t, done)
	assert.Error(t, c.Get(&chiv1.ClickHouseBackup{}, backup.Name))

	done, err = p.CleanupBackup(c, backup)
	require.NoError(t, err)
	assert.True(t, done)
}

func backupTestInstance() (*corev1alpha1.Instance, *corev1.Secret) {
	instance := newTestInstance("db", "ns", "")
	instance.Spec.Backup = &corev1alpha1.InstanceBackupSpec{
		Enabled:  true,
		ClassRef: commonv1alpha1.ObjectRef{Name: backupClassName},
		Storages: []corev1alpha1.InstanceBackupStorage{{
			StorageRef: commonv1alpha1.ObjectRef{Name: "s3"},
		}},
	}
	return instance, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name: credentialsSecretName(instance.Name), Namespace: instance.Namespace,
		},
		Data: map[string][]byte{
			common.CredentialsKeyUsername: []byte("admin"),
			common.CredentialsKeyPassword: []byte("clickhouse-password"),
		},
	}
}

func backupTestStorage() (*backupv1alpha1.BackupStorage, *corev1.Secret) {
	return &backupv1alpha1.BackupStorage{
			ObjectMeta: metav1.ObjectMeta{
				Name: "s3", Namespace: "ns", UID: types.UID("storage-uid"), Generation: 1,
			},
			Spec: backupv1alpha1.BackupStorageSpec{
				BackupStorageClassRef: commonv1alpha1.ObjectRef{Name: "s3"},
				Location: backupv1alpha1.BackupStorageLocation{
					ObjectStore: &backupv1alpha1.ObjectStoreLocation{Bucket: "backups", Prefix: "team"},
				},
				Parameters: &runtime.RawExtension{Raw: []byte(
					`{"region":"us-east-1","endpointURL":"http://minio:9000","forcePathStyle":true,"implementation":"minio"}`,
				)},
				Authentication: commonv1alpha1.Authentication{
					Mode:                 "AccessKey",
					CredentialsSecretRef: &commonv1alpha1.SecretRef{Name: "s3-credentials"},
				},
			},
		}, &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: "s3-credentials", Namespace: "ns"},
			Data: map[string][]byte{
				"AWS_ACCESS_KEY_ID":     []byte("access"),
				"AWS_SECRET_ACCESS_KEY": []byte("secret"),
			},
		}
}

func backupAccepted(storage *backupv1alpha1.BackupStorage) *backupv1alpha1.BackupStorage {
	out := storage.DeepCopy()
	out.Status.Conditions = []metav1.Condition{{
		Type: backupv1alpha1.BackupStorageConditionAccepted, Status: metav1.ConditionTrue,
		ObservedGeneration: out.Generation,
	}}
	return out
}

func backupTestBackup(name, instance string) *backupv1alpha1.Backup {
	return &backupv1alpha1.Backup{
		ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: "ns", UID: types.UID("backup-uid-" + name),
		},
		Spec: backupv1alpha1.BackupSpec{
			Origin: backupv1alpha1.BackupOrigin{
				Type: backupv1alpha1.BackupOriginTypeInstance,
				InstanceRef: &commonv1alpha1.ObjectRef{
					Name: instance,
				},
			},
			ClassRef:   commonv1alpha1.ObjectRef{Name: backupClassName},
			StorageRef: commonv1alpha1.ObjectRef{Name: "s3"},
		},
	}
}
