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
	"context"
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
	"sigs.k8s.io/controller-runtime/pkg/client"

	backupv1alpha1 "github.com/openeverest/openeverest/api/v2/backup/v1alpha1"
	commonv1alpha1 "github.com/openeverest/openeverest/api/v2/common/v1alpha1"
	"github.com/openeverest/openeverest/api/v2/contract"
	corev1alpha1 "github.com/openeverest/openeverest/api/v2/core/v1alpha1"
	"github.com/openeverest/openeverest/provider-runtime/v2/controller"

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
				backupConfigLabel:      "true",
				contract.ProviderLabel: common.ProviderName,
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

func TestBackupSidecarsGetTheirOwnUser(t *testing.T) {
	running := &chiv1.ClickHouseBackup{ObjectMeta: metav1.ObjectMeta{Name: "running", Namespace: "ns"}}
	running.Spec.ClickHouseInstallation = "db"
	finished := running.DeepCopy()
	finished.Status.Phase = chiv1.OperationPhaseCompleted
	elsewhere := running.DeepCopy()
	elsewhere.Spec.ClickHouseInstallation = "other"
	restoring := &chiv1.ClickHouseRestore{ObjectMeta: metav1.ObjectMeta{Name: "restoring", Namespace: "ns"}}
	restoring.Spec.ClickHouseInstallation = "db"

	for name, tc := range map[string]struct {
		username, password string
		held               bool
		objects            []client.Object
		wantUser           string
		wantKept           bool
	}{
		"new cluster":                       {wantUser: common.BackupUser},
		"admin from an earlier release":     {username: "admin", password: "clickhouse-password", wantUser: common.BackupUser},
		"new cluster, change held":          {held: true, wantUser: common.BackupUser},
		"admin, change held":                {username: "admin", password: "clickhouse-password", held: true, wantUser: "admin", wantKept: true},
		"admin, only finished or elsewhere": {username: "admin", password: "clickhouse-password", objects: []client.Object{finished}, wantUser: common.BackupUser},
		"admin, another cluster is busy":    {username: "admin", password: "clickhouse-password", objects: []client.Object{elsewhere}, wantUser: common.BackupUser},
		"admin while a backup runs":         {username: "admin", password: "clickhouse-password", objects: []client.Object{running}, wantUser: "admin", wantKept: true},
		"admin while a restore runs":        {username: "admin", password: "clickhouse-password", objects: []client.Object{restoring}, wantUser: "admin", wantKept: true},
		"already its own user":              {username: common.BackupUser, password: "kept", wantUser: common.BackupUser, wantKept: true},
	} {
		t.Run(name, func(t *testing.T) {
			instance, credentials := backupTestInstance()
			storage, storageSecret := backupTestStorage()
			generated, _ := backupTestSidecarSecrets(instance.Name)
			generated.Data[chconfig.ClickHouseBackupSecretKeyClickHouseUsername] = []byte(tc.username)
			generated.Data[chconfig.ClickHouseBackupSecretKeyClickHousePassword] = []byte(tc.password)
			objects := []client.Object{credentials, backupAccepted(storage), storageSecret, generated}
			c := newTestContext(t, instance, append(objects, tc.objects...)...)

			require.NoError(t, ensureBackupOperatorCredentials(c, !tc.held))
			got := &corev1.Secret{}
			require.NoError(t, c.Get(got, generated.Name))
			assert.Equal(t, tc.wantUser, string(got.Data[chconfig.ClickHouseBackupSecretKeyClickHouseUsername]))
			password := string(got.Data[chconfig.ClickHouseBackupSecretKeyClickHousePassword])
			if tc.wantKept {
				assert.Equal(t, tc.password, password)
			} else {
				assert.NotEmpty(t, password)
				assert.NotEqual(t, "clickhouse-password", password)
				assert.NotContains(t, got.Annotations, backupUserAppliedAnnotation)
			}
			assert.Equal(t, "generated-user", string(got.Data[chconfig.ClickHouseBackupSecretKeyAPIUsername]))
		})
	}
}

// A sidecar logs in with what its configuration holds when it starts, so the
// user must be there before the operator creates the pods.
func TestBackupUserIsThereBeforeTheCluster(t *testing.T) {
	instance, credentials := backupTestInstance()
	instance.UID = "instance-uid"
	credentials.OwnerReferences[0].UID = instance.UID
	storage, storageSecret := backupTestStorage()
	secretWhenApplied := &corev1.Secret{}
	var applied []*chiv1.ClickHouseInstallation
	funcs := captureCHIApply(t, &applied)
	capture := funcs.Apply
	funcs.Apply = func(ctx context.Context, w client.WithWatch, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
		if err := capture(ctx, w, obj, opts...); err != nil || len(applied) != 1 || applied[0].UID != "" {
			return err
		}
		key := client.ObjectKey{Namespace: "ns", Name: backupOperatorCredentialsSecretName("db")}
		require.NoError(t, w.Get(ctx, key, secretWhenApplied), "the CHI is applied without the backup user")
		applied[0].UID = "chi-uid"
		return w.Create(ctx, applied[0].DeepCopy())
	}
	c := newInterceptedTestContext(t, funcs, instance, credentials, backupAccepted(storage), storageSecret)

	if err := New().Sync(c); err != nil {
		require.True(t, controller.IsWaitError(err), err)
	}
	assert.Equal(t, common.BackupUser, string(secretWhenApplied.Data[chconfig.ClickHouseBackupSecretKeyClickHouseUsername]))
	password := secretWhenApplied.Data[chconfig.ClickHouseBackupSecretKeyClickHousePassword]
	assert.NotEmpty(t, password)

	// The operator only follows changes of Secrets its CHI controls.
	got := &corev1.Secret{}
	require.NoError(t, c.Get(got, backupOperatorCredentialsSecretName("db")))
	assert.Equal(t, password, got.Data[chconfig.ClickHouseBackupSecretKeyClickHousePassword])
	owner := metav1.GetControllerOf(got)
	require.NotNil(t, owner)
	assert.Equal(t, chiv1.ClickHouseInstallationCRDResourceKind, owner.Kind)
}

// The switch away from the administrative user restarts ClickHouse, so on an
// existing cluster it needs the same approval as any other provider change.
func TestBackupUserSwitchIsHeld(t *testing.T) {
	instance, _ := backupTestInstance()
	storage, storageSecret := backupTestStorage()
	generated, _ := backupTestSidecarSecrets(instance.Name)
	generated.Data[chconfig.ClickHouseBackupSecretKeyClickHouseUsername] = []byte("admin")
	_, c := syncStandalone(t, instance, completedCHI(), backupAccepted(storage), storageSecret)
	state := rolloutState(t, c)
	chi, err := buildCHI(c, layout(c))
	require.NoError(t, err)
	raw, err := runtime.DefaultUnstructuredConverter.ToUnstructured(chi)
	require.NoError(t, err)
	before, err := hashJSON(raw["spec"])
	require.NoError(t, err)
	state.Data["chi"+specSuffix] = []byte(before)
	delete(state.Data, targetKey)
	state.ResourceVersion = ""

	user := func(instance *corev1alpha1.Instance) (string, []string) {
		live := []client.Object{completedCHI(), backupAccepted(storage), storageSecret.DeepCopy(), generated.DeepCopy(), state.DeepCopy()}
		for _, obj := range live {
			obj.SetResourceVersion("")
		}
		_, c := syncStandalone(t, instance, live...)
		got := &corev1.Secret{}
		require.NoError(t, c.Get(got, generated.Name))
		var tokens []string
		for _, action := range c.GetPendingMaintenance() {
			tokens = append(tokens, action.ApprovalToken)
		}
		return string(got.Data[chconfig.ClickHouseBackupSecretKeyClickHouseUsername]), tokens
	}
	name, pending := user(instance.DeepCopy())
	assert.Equal(t, "admin", name)
	require.Len(t, pending, 1)

	approved := instance.DeepCopy()
	approved.Spec.Maintenance = &corev1alpha1.MaintenanceSpec{Approved: pending[0]}
	name, pending = user(approved)
	assert.Equal(t, common.BackupUser, name)
	assert.Empty(t, pending)
}

func TestFinishedRestoreStaysFinished(t *testing.T) {
	instance, credentials := backupTestInstance()
	storage, storageSecret := backupTestStorage()
	restore := &backupv1alpha1.Restore{ObjectMeta: metav1.ObjectMeta{Name: "r", Namespace: "ns"}}
	restore.Spec.InstanceRef.Name = instance.Name
	restore.Spec.DataSource = backupv1alpha1.DataSource{
		Type:   backupv1alpha1.DataSourceTypeBackup,
		Backup: &backupv1alpha1.DataSourceBackup{BackupRef: commonv1alpha1.ObjectRef{Name: "deleted-since"}},
	}
	restore.Status.State = backupv1alpha1.RestoreStateSucceeded
	restore.Status.OperatorRestoreRef = backupRef(chiv1.ClickHouseRestoreCRDResourceKind, "r")
	operatorRestore := &chiv1.ClickHouseRestore{ObjectMeta: metav1.ObjectMeta{Name: "r", Namespace: "ns"}}
	operatorRestore.Status.Phase = chiv1.OperationPhaseCompleted

	for name, live := range map[string][]client.Object{
		"operator object present": {operatorRestore},
		"operator object gone":    nil,
	} {
		t.Run(name, func(t *testing.T) {
			c := newTestContext(t, instance.DeepCopy(), append(live, credentials.DeepCopy(), backupAccepted(storage), storageSecret.DeepCopy(), restore.DeepCopy())...)
			status, err := New().SyncRestore(c, restore.DeepCopy())
			require.NoError(t, err)
			assert.Equal(t, backupv1alpha1.RestoreStateSucceeded, status.State)
		})
	}
}

func TestActiveBackupRestoreSkipsFinishedRestores(t *testing.T) {
	instance, credentials := backupTestInstance()
	source := backupTestBackup("source", instance.Name)
	source.Status.Path = "backups/source"
	newRestore := func(name string, age time.Duration) *backupv1alpha1.Restore {
		restore := &backupv1alpha1.Restore{ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: instance.Namespace, CreationTimestamp: metav1.NewTime(time.Now().Add(-age)),
		}}
		restore.Spec.InstanceRef.Name = instance.Name
		restore.Spec.DataSource = backupv1alpha1.DataSource{
			Type:   backupv1alpha1.DataSourceTypeBackup,
			Backup: &backupv1alpha1.DataSourceBackup{BackupRef: commonv1alpha1.ObjectRef{Name: source.Name}},
		}
		return restore
	}
	started := backupRef(chiv1.ClickHouseRestoreCRDResourceKind, "first")

	for name, tc := range map[string]struct {
		state  backupv1alpha1.RestoreState
		ref    *commonv1alpha1.TypedObjectRef
		active string
	}{
		"succeeded":              {backupv1alpha1.RestoreStateSucceeded, started, "second"},
		"failed before starting": {backupv1alpha1.RestoreStateFailed, nil, "second"},
		"failed in the operator": {backupv1alpha1.RestoreStateFailed, started, "second"},
		"error while running":    {backupv1alpha1.RestoreStateError, started, "first"},
		"running":                {backupv1alpha1.RestoreStateRunning, started, "first"},
	} {
		t.Run(name, func(t *testing.T) {
			first := newRestore("first", time.Hour)
			first.Status.State = tc.state
			first.Status.OperatorRestoreRef = tc.ref
			c := newTestContext(t, instance.DeepCopy(), credentials.DeepCopy(), source.DeepCopy(), first, newRestore("second", time.Minute))

			restore, _, err := activeBackupRestore(c)
			require.NoError(t, err)
			require.NotNil(t, restore)
			assert.Equal(t, tc.active, restore.Name)
		})
	}
}

func TestBackupWaitsForTheSidecarsUser(t *testing.T) {
	instance, credentials := backupTestInstance()
	storage, storageSecret := backupTestStorage()
	backup := backupTestBackup("nightly", instance.Name)
	backup.Status.Path = "team/backups/ns/db/instance-uid/s3"
	generated, sidecar := backupTestSidecarSecrets(instance.Name)
	delete(generated.Annotations, backupUserAppliedAnnotation)
	current := sidecar.Data[backupConfigKey]
	sidecar.Data[backupConfigKey] = []byte("clickhouse:\n  username: openeverest_backup\n  password: previous\n")
	c := newTestContext(t, instance, credentials, backup, backupAccepted(storage), storageSecret, generated, sidecar)
	started := func() bool {
		t.Helper()
		status, err := New().SyncBackup(c, backup)
		require.NoError(t, err)
		assert.Equal(t, backupv1alpha1.BackupStatePending, status.State)
		return c.Get(&chiv1.ClickHouseBackup{}, backup.Name) == nil
	}
	appliedAt := func() string {
		require.NoError(t, c.Get(generated, generated.Name))
		return generated.Annotations[backupUserAppliedAnnotation]
	}

	assert.False(t, started(), "the sidecars still have the previous password")
	assert.Empty(t, appliedAt())

	sidecar.Data[backupConfigKey] = current
	require.NoError(t, c.Client().Update(c.Context(), sidecar))
	assert.False(t, started(), "the pods may not have the configuration yet")
	assert.NotEmpty(t, appliedAt())
	assert.False(t, started())

	generated.Annotations[backupUserAppliedAnnotation] = time.Now().Add(-backupUserPropagationDelay).UTC().Format(time.RFC3339)
	require.NoError(t, c.Client().Update(c.Context(), generated))
	assert.True(t, started())
}

func TestSyncBackupUsesNativeClickHouseBackup(t *testing.T) {
	instance, credentials := backupTestInstance()
	backup := backupTestBackup("nightly", instance.Name)
	backup.Status.Path = "team/backups/ns/db/instance-uid/s3"
	storage, storageSecret := backupTestStorage()
	generated, sidecar := backupTestSidecarSecrets(instance.Name)
	c := newTestContext(t, instance, credentials, backup, backupAccepted(storage), storageSecret, generated, sidecar)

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

func TestCrossInstanceRestoreIsRejected(t *testing.T) {
	instance, credentials := backupTestInstance()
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

	status, err := New().SyncRestore(c, restore)
	require.NoError(t, err)
	assert.Equal(t, backupv1alpha1.RestoreStateFailed, status.State)
	assert.Contains(t, status.Message, "Cross-Instance")
	assert.Error(t, c.Get(&chiv1.ClickHouseRestore{}, restore.Name))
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
			OwnerReferences: []metav1.OwnerReference{instanceController(instance.Name)},
		},
		Data: map[string][]byte{
			common.CredentialsKeyUsername: []byte("admin"),
			common.CredentialsKeyPassword: []byte("clickhouse-password"),
		},
	}
}

// backupTestSidecarSecrets are the Secrets of the operator for a cluster whose
// sidecars have used the backup user for a while.
func backupTestSidecarSecrets(instance string) (generated, sidecar *corev1.Secret) {
	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name: backupOperatorCredentialsSecretName(instance), Namespace: "ns",
			Annotations: map[string]string{backupUserAppliedAnnotation: "2026-01-01T00:00:00Z"},
		},
		Data: map[string][]byte{
			chconfig.ClickHouseBackupSecretKeyAPIUsername:        []byte("generated-user"),
			chconfig.ClickHouseBackupSecretKeyAPIPassword:        []byte("generated-password"),
			chconfig.ClickHouseBackupSecretKeyClickHouseUsername: []byte(common.BackupUser),
			chconfig.ClickHouseBackupSecretKeyClickHousePassword: []byte("backup-password"),
		},
	}, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: backupSidecarConfigSecretName(instance), Namespace: "ns"},
		Data: map[string][]byte{
			backupConfigKey: []byte("clickhouse:\n  username: openeverest_backup\n  password: backup-password\n"),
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

func TestBackupSizeIsAQuantity(t *testing.T) {
	assert.Nil(t, backupSize(nil))
	assert.Nil(t, backupSize([]chiv1.StoredBackup{{Size: 0}}))

	size := backupSize([]chiv1.StoredBackup{{Size: 1024}, {Size: 512}})
	require.NotNil(t, size)
	assert.Equal(t, int64(1536), size.Value())
	assert.Equal(t, "1536", size.String())
}
