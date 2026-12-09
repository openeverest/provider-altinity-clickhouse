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

func TestNativeBackupConfigAndSchedule(t *testing.T) {
	instance, credentials := backupTestInstance()
	instance.UID = types.UID("instance-uid")
	instance.Spec.Backup.Storages[0].Schedules = []corev1alpha1.InstanceBackupSchedule{{
		Name: "daily", Enabled: true, Cron: "0 2 * * *",
		Retention: &corev1alpha1.BackupScheduleRetention{
			Type: corev1alpha1.BackupScheduleRetentionTypeCount, Count: ptrInt32(7),
		},
	}}
	storage, storageSecret := backupTestStorage()
	c := newTestContext(t, instance, credentials, backupAccepted(storage), storageSecret)

	require.NoError(t, ensureBackupStorageSecret(c))
	chi, err := buildCHI(c, layout(c))
	require.NoError(t, err)
	chi.Status = &chiv1.Status{Status: chiv1.StatusCompleted}
	require.NoError(t, c.Client().Create(c.Context(), chi))
	require.True(t, controller.IsWaitError(syncBackupSchedules(c)))
	created := &chiv1.ClickHouseBackupSchedule{}
	require.NoError(t, c.Get(created, backupScheduleResourceName(instance.Name, "daily")))
	created.CreationTimestamp = metav1.NewTime(time.Now().Add(-backupScheduleNudgeDelay))
	require.NoError(t, c.Client().Update(c.Context(), created))
	require.NoError(t, syncBackupSchedules(c))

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

	schedule := &chiv1.ClickHouseBackupSchedule{}
	require.NoError(t, c.Get(schedule, backupScheduleResourceName(instance.Name, "daily")))
	assert.Equal(t, chiv1.BackupPeriodDaily, schedule.Spec.Schedules[0].Period)
	assert.Equal(t, "02:00", schedule.Spec.Time)
	assert.Equal(t, int32(7), schedule.Spec.Schedules[0].Keep)
	assert.False(t, schedule.Spec.Suspend.IsTrue())
	assert.True(t, schedule.Spec.TaskID.HasValue())

	assert.Equal(t, secret.Name, chi.Spec.Backup.GetStorageConfigSecretName())
	require.Len(t, chi.Spec.Templates.PodTemplates, 1)
	require.Len(t, chi.Spec.Templates.PodTemplates[0].Spec.Containers, 2)
	assert.Equal(t, common.ContainerBackup, chi.Spec.Templates.PodTemplates[0].Spec.Containers[1].Name)
	assert.Equal(t, "altinity/clickhouse-backup:2.8.3", chi.Spec.Templates.PodTemplates[0].Spec.Containers[1].Image)
}

func TestBackupScheduleWaitsForCompletedCHI(t *testing.T) {
	instance, credentials := backupTestInstance()
	instance.Spec.Backup.Storages[0].Schedules = []corev1alpha1.InstanceBackupSchedule{{
		Name: "minute", Enabled: true, Cron: "* * * * *",
	}}
	storage, storageSecret := backupTestStorage()
	c := newTestContext(t, instance, credentials, backupAccepted(storage), storageSecret)

	require.NoError(t, syncBackupSchedules(c))
	assert.Error(t, c.Get(&chiv1.ClickHouseBackupSchedule{},
		backupScheduleResourceName(instance.Name, "minute")))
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
	instance.Spec.Backup.Storages[0].Schedules = []corev1alpha1.InstanceBackupSchedule{{
		Name: "daily", Enabled: true, Cron: "0 2 * * *",
		Retention: &corev1alpha1.BackupScheduleRetention{
			Type: corev1alpha1.BackupScheduleRetentionTypeCount, Count: ptrInt32(7),
		},
	}}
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
	require.True(t, controller.IsWaitError(syncBackupSchedules(c)))
	schedule := &chiv1.ClickHouseBackupSchedule{}
	require.NoError(t, c.Get(schedule, backupScheduleResourceName(instance.Name, "daily")))
	assert.False(t, schedule.Spec.Suspend.IsTrue(),
		"the Altinity ClickHouseRestore coordinates schedules; the provider must not suspend them independently")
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

func TestTranslateBackupSchedule(t *testing.T) {
	for _, test := range []struct {
		cron   string
		period chiv1.BackupPeriod
		time   string
		day    *int32
	}{
		{cron: "* * * * *", period: chiv1.BackupPeriodMinute},
		{cron: "15 * * * *", period: chiv1.BackupPeriodHour, time: "00:15"},
		{cron: "30 */6 * * *", period: chiv1.BackupPeriod6Hours, time: "00:30"},
		{cron: "15 3 * * *", period: chiv1.BackupPeriodDaily, time: "03:15"},
		{cron: "15 3 * * 1", period: chiv1.BackupPeriodWeekly, time: "03:15", day: ptrInt32(1)},
		{cron: "15 3 10 * *", period: chiv1.BackupPeriodMonthly, time: "03:15", day: ptrInt32(10)},
	} {
		period, scheduleTime, day, err := translateBackupSchedule(test.cron)
		require.NoError(t, err, test.cron)
		assert.Equal(t, test.period, period, test.cron)
		assert.Equal(t, test.time, scheduleTime, test.cron)
		assert.Equal(t, test.day, day, test.cron)
	}

	_, _, _, err := translateBackupSchedule("0 0,12 * * *")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "one value")
}

func TestMirrorScheduledRun(t *testing.T) {
	instance, credentials := backupTestInstance()
	storage, storageSecret := backupTestStorage()
	c := newTestContext(t, instance, credentials, backupAccepted(storage), storageSecret)
	schedule := &chiv1.ClickHouseBackupSchedule{
		ObjectMeta: metav1.ObjectMeta{Name: "db-daily", Namespace: instance.Namespace},
		Status: chiv1.ClickHouseBackupScheduleStatus{
			Active: []chiv1.ScheduledRun{{
				BackupName: "ns-db-daily-20261208T020000",
				OperationClusterStatus: chiv1.OperationClusterStatus{
					Phase: chiv1.OperationPhaseRunning,
				},
			}},
		},
	}

	require.NoError(t, mirrorScheduledRuns(c, schedule, "s3", "daily"))
	mirrored := &backupv1alpha1.Backup{}
	require.NoError(t, c.Get(mirrored, schedule.Status.Active[0].BackupName))
	assert.Equal(t, "daily", mirrored.Spec.ScheduleName)
	assert.Equal(t, "db", mirrored.Spec.Origin.InstanceRef.Name)
	assert.Equal(t, backupv1alpha1.BackupDeletionPolicyRetain, mirrored.Spec.DeletionPolicy)
}

func TestDeletedScheduledBackupIsNotMirroredAgain(t *testing.T) {
	instance, credentials := backupTestInstance()
	storage, storageSecret := backupTestStorage()
	backup := backupTestBackup("ns-db-daily-20261208T020000", instance.Name)
	backup.Spec.ScheduleName = "daily"
	backup.Spec.DeletionPolicy = backupv1alpha1.BackupDeletionPolicyRetain
	schedule := &chiv1.ClickHouseBackupSchedule{
		ObjectMeta: metav1.ObjectMeta{
			Name: backupScheduleResourceName(instance.Name, "daily"), Namespace: instance.Namespace,
		},
		Status: chiv1.ClickHouseBackupScheduleStatus{
			RecentRuns: []chiv1.ScheduledRun{{
				BackupName: backup.Name,
			}},
		},
	}
	c := newTestContext(t, instance, credentials, backup, schedule, backupAccepted(storage), storageSecret)

	done, err := New().CleanupBackup(c, backup)
	require.NoError(t, err)
	assert.True(t, done)
	current := &chiv1.ClickHouseBackupSchedule{}
	require.NoError(t, c.Get(current, schedule.Name))
	assert.True(t, deletedScheduleBackups(current)[backup.Name])

	require.NoError(t, c.Client().Delete(c.Context(), backup))
	require.NoError(t, mirrorScheduledRuns(c, current, "s3", "daily"))
	assert.Error(t, c.Get(&backupv1alpha1.Backup{}, backup.Name))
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
