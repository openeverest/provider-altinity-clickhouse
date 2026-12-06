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
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	backupv1alpha1 "github.com/openeverest/openeverest/v2/api/backup/v1alpha1"
	commonv1alpha1 "github.com/openeverest/openeverest/v2/api/common/v1alpha1"
	corev1alpha1 "github.com/openeverest/openeverest/v2/api/core/v1alpha1"

	"github.com/openeverest/provider-altinity-clickhouse/internal/common"
)

func TestBackupSidecarUsesVersionCatalogAndS3(t *testing.T) {
	instance := newTestInstance("db", "ns", "")
	instance.Spec.Backup = &corev1alpha1.InstanceBackupSpec{
		Enabled:  true,
		ClassRef: commonv1alpha1.ObjectRef{Name: backupClassName},
		Storages: []corev1alpha1.InstanceBackupStorage{{
			StorageRef: commonv1alpha1.ObjectRef{Name: "s3"},
		}},
	}
	credentials := backupTestCredentials()
	storage, storageSecret := backupTestStorage()
	resolved := backupAccepted(storage)
	c := newTestContext(t, instance, credentials, storageSecret, resolved)

	chi, err := buildCHI(c, layout(c))
	require.NoError(t, err)
	containers := chi.Spec.Templates.PodTemplates[0].Spec.Containers
	require.Len(t, containers, 2)
	assert.Equal(t, common.ContainerBackup, containers[1].Name)
	assert.Equal(t, "altinity/clickhouse-backup:2.8.3", containers[1].Image)
	assert.Equal(t, "s3", envValue(containers[1].Env, "REMOTE_STORAGE"))
	assert.Equal(t, "backups", envValue(containers[1].Env, "S3_BUCKET"))
	assert.Contains(t, envValue(containers[1].Env, "S3_PATH"), "backups/ns/db/")
	assert.Equal(t, common.TCPPort, mustAtoi(t, envValue(containers[1].Env, "CLICKHOUSE_PORT")))
	assert.Equal(t, 1, countEnv(containers[1].Env, "REMOTE_STORAGE"))
}

func TestSyncBackupOrchestratesFirstReplicaPerShard(t *testing.T) {
	instance, credential := backupTestInstance()
	instance.Spec.Topology = &corev1alpha1.TopologySpec{
		Type:       common.TopologyReplicated,
		Parameters: &runtime.RawExtension{Raw: []byte(`{"numShards":2}`)},
	}
	backup := backupTestBackup("nightly", "db")
	backup.Status.Path = "team/backups/ns/db/id/s3"
	pod0 := backupTestPod("chi-db-0-0-0", "0", "0")
	pod0Replica := backupTestPod("chi-db-0-1-0", "0", "1")
	pod1 := backupTestPod("chi-db-1-0-0", "1", "0")
	storage, storageSecret := backupTestStorage()
	objects := []client.Object{credential, backupAccepted(storage), storageSecret, pod0, pod0Replica, pod1}
	c := newTestContext(t, instance, append(objects, backup)...)
	backup.UID = types.UID("backup-uid-nightly")
	backupName := engineBackupName(backup)
	api := newBackupAPIServer(t)
	provider := New()
	provider.backupClient = api.Client()
	provider.backupEndpoint = func(pod *corev1.Pod) string { return api.URL + "/" + pod.Name }
	first, err := provider.SyncBackup(c, backup)
	require.NoError(t, err)
	assert.Equal(t, backupv1alpha1.BackupStateRunning, first.State)
	assert.ElementsMatch(t, []string{
		`create_remote --delete-source --env=S3_PATH="team/backups/ns/db/id/s3/shards/0" ` + backupName,
		`create_remote --delete-source --env=S3_PATH="team/backups/ns/db/id/s3/shards/1" ` + backupName,
	}, api.commands())

	second, err := provider.SyncBackup(c, backup)
	require.NoError(t, err)
	assert.Equal(t, backupv1alpha1.BackupStateSucceeded, second.State)
	assert.NotNil(t, second.CompletedAt)
}

func TestSyncRestoreUsesSchemaThenDataPhases(t *testing.T) {
	instance, credential := backupTestInstance()
	source := backupTestBackup("nightly", "db")
	source.Status.Path = "team/backups/ns/db/id/s3"
	source.Status.State = backupv1alpha1.BackupStateSucceeded
	now := metav1.Now()
	sourceState := clickhouseBackupOperation{
		Kind: "backup", Phase: operationPhaseCreate, BackupName: engineBackupName(source),
		BasePath: source.Status.Path, StorageName: "s3", Shards: []string{"0"},
		Tasks: []clickhouseBackupTask{{State: taskSucceeded}}, StartedAt: &now, CompletedAt: &now,
	}
	sourceCM, err := operationConfigMap(source, &sourceState)
	require.NoError(t, err)
	storage, storageSecret := backupTestStorage()
	restore := &backupv1alpha1.Restore{
		ObjectMeta: metav1.ObjectMeta{Name: "restore-nightly", Namespace: "ns"},
		Spec: backupv1alpha1.RestoreSpec{
			InstanceRef: commonv1alpha1.ObjectRef{Name: instance.Name},
			DataSource: backupv1alpha1.DataSource{
				Type:   backupv1alpha1.DataSourceTypeBackup,
				Backup: &backupv1alpha1.DataSourceBackup{BackupRef: commonv1alpha1.ObjectRef{Name: source.Name}},
			},
		},
	}
	pod := backupTestPod("chi-db-0-0-0", "0", "0")
	c := newTestContext(t, instance, credential, backupAccepted(storage), storageSecret, source, sourceCM, restore, pod)
	source.UID = types.UID("backup-uid-nightly")
	backupName := engineBackupName(source)
	api := newBackupAPIServer(t)
	provider := New()
	provider.backupClient = api.Client()
	provider.backupEndpoint = func(pod *corev1.Pod) string { return api.URL + "/" + pod.Name }
	first, err := provider.SyncRestore(c, restore)
	require.NoError(t, err)
	assert.Equal(t, backupv1alpha1.RestoreStateRunning, first.State)
	assert.Contains(t, api.commands(), `restore_remote --rm --schema --env=S3_PATH="team/backups/ns/db/id/s3/shards/0" `+backupName)

	second, err := provider.SyncRestore(c, restore)
	require.NoError(t, err)
	assert.Equal(t, backupv1alpha1.RestoreStateRunning, second.State)
	third, err := provider.SyncRestore(c, restore)
	require.NoError(t, err)
	assert.Equal(t, backupv1alpha1.RestoreStateRunning, third.State)
	assert.Contains(t, api.commands(), `restore_remote --rm --env=S3_PATH="team/backups/ns/db/id/s3/shards/0" `+backupName)

	fourth, err := provider.SyncRestore(c, restore)
	require.NoError(t, err)
	assert.Equal(t, backupv1alpha1.RestoreStateSucceeded, fourth.State)
}

func TestCleanupBackupRetainPreservesData(t *testing.T) {
	instance, credential := backupTestInstance()
	backup := backupTestBackup("keep", "db")
	backup.Spec.DeletionPolicy = backupv1alpha1.BackupDeletionPolicyRetain
	state := clickhouseBackupOperation{Kind: "backup"}
	cm, err := operationConfigMap(backup, &state)
	require.NoError(t, err)
	c := newTestContext(t, instance, credential, backup, cm)

	done, err := New().CleanupBackup(c, backup)
	require.NoError(t, err)
	assert.True(t, done)
	err = c.Get(&corev1.ConfigMap{}, cm.Name)
	assert.Error(t, err)
}

func TestBackupRejectsReplicaLocalTables(t *testing.T) {
	instance, credential := backupTestInstance()
	instance.Spec.Topology = &corev1alpha1.TopologySpec{Type: common.TopologyReplicated}
	backup := backupTestBackup("local", "db")
	backup.Status.Path = "team/backups/ns/db/id/s3"
	leader := backupTestPod("chi-db-0-0-0", "0", "0")
	follower := backupTestPod("chi-db-0-1-0", "0", "1")
	storage, storageSecret := backupTestStorage()
	c := newTestContext(t, instance, credential, backupAccepted(storage), storageSecret, backup, leader, follower)
	api := newBackupAPIServer(t)
	api.tablesByPod[follower.Name] = []clickhouseBackupTable{{
		Database: "default", Name: "replica_only", Engine: "MergeTree",
	}}
	provider := New()
	provider.backupClient = api.Client()
	provider.backupEndpoint = func(pod *corev1.Pod) string { return api.URL + "/" + pod.Name }

	result, err := provider.SyncBackup(c, backup)
	require.NoError(t, err)
	assert.Equal(t, backupv1alpha1.BackupStateFailed, result.State)
	assert.Contains(t, result.Message, "default.replica_only")
	assert.Empty(t, api.commands())
}

func TestBackupNamesAndPathsSurviveRecreation(t *testing.T) {
	first := backupTestBackup("same-name", "db")
	second := backupTestBackup("same-name", "db")
	second.UID = "another-uid"
	assert.NotEqual(t, engineBackupName(first), engineBackupName(second))

	tasks := makeCreateTasks([]corev1.Pod{*backupTestPod("pod", "0", "0")}, "backup", "team/backups with spaces")
	require.Len(t, tasks, 1)
	assert.Contains(t, tasks[0].Command, `--env=S3_PATH="team/backups with spaces/shards/0"`)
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
	return instance, backupTestCredentials()
}

func backupTestCredentials() *corev1.Secret {
	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: credentialsSecretName("db"), Namespace: "ns"},
		Data: map[string][]byte{
			common.CredentialsKeyUsername: []byte("admin"),
			common.CredentialsKeyPassword: []byte("backup-api-password"),
		},
	}
}

func backupTestStorage() (*backupv1alpha1.BackupStorage, *corev1.Secret) {
	return &backupv1alpha1.BackupStorage{
			ObjectMeta: metav1.ObjectMeta{Name: "s3", Namespace: "ns", UID: "storage-uid"},
			Spec: backupv1alpha1.BackupStorageSpec{
				BackupStorageClassRef: commonv1alpha1.ObjectRef{Name: "s3"},
				Location: backupv1alpha1.BackupStorageLocation{ObjectStore: &backupv1alpha1.ObjectStoreLocation{
					Bucket: "backups", Prefix: "team",
				}},
				Parameters: &runtime.RawExtension{Raw: []byte(`{"region":"us-east-1","endpointURL":"http://minio:9000","forcePathStyle":true,"implementation":"minio"}`)},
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
	out := &backupv1alpha1.Backup{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "ns", UID: types.UID("backup-uid-" + name)},
		Spec: backupv1alpha1.BackupSpec{
			Origin: backupv1alpha1.BackupOrigin{
				Type:        backupv1alpha1.BackupOriginTypeInstance,
				InstanceRef: &commonv1alpha1.ObjectRef{Name: instance},
			},
			ClassRef:   commonv1alpha1.ObjectRef{Name: backupClassName},
			StorageRef: commonv1alpha1.ObjectRef{Name: "s3"},
		},
	}
	return out
}

func backupTestPod(name, shard, replica string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: "ns",
			Labels: map[string]string{
				common.LabelCHIName: "db", common.LabelCHIShard: shard, common.LabelCHIReplica: replica,
			},
		},
		Status: corev1.PodStatus{
			PodIP: "127.0.0.1",
			Conditions: []corev1.PodCondition{{
				Type: corev1.PodReady, Status: corev1.ConditionTrue,
			}},
			ContainerStatuses: []corev1.ContainerStatus{
				{Name: common.ContainerClickHouse, Ready: true},
				{Name: common.ContainerBackup, Ready: true},
			},
		},
	}
}

func operationConfigMap(owner client.Object, state *clickhouseBackupOperation) (*corev1.ConfigMap, error) {
	kind := "backup"
	if _, ok := owner.(*backupv1alpha1.Restore); ok {
		kind = "restore"
	}
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{
		Name: operationStateName(owner.GetName(), kind), Namespace: owner.GetNamespace(),
	}}
	if err := writeOperationState(cm, state); err != nil {
		return nil, err
	}
	return cm, nil
}

func envValue(env []corev1.EnvVar, name string) string {
	for _, e := range env {
		if e.Name == name {
			return e.Value
		}
	}
	return ""
}

func countEnv(env []corev1.EnvVar, name string) int {
	n := 0
	for _, e := range env {
		if e.Name == name {
			n++
		}
	}
	return n
}

func mustAtoi(t *testing.T, value string) int {
	t.Helper()
	var out int
	_, err := fmt.Sscanf(value, "%d", &out)
	require.NoError(t, err)
	return out
}

type backupAPIMock struct {
	*httptest.Server
	mu          sync.Mutex
	statuses    map[string]clickhouseBackupActionStatus
	tablesByPod map[string][]clickhouseBackupTable
}

func newBackupAPIServer(t *testing.T) *backupAPIMock {
	t.Helper()
	m := &backupAPIMock{
		statuses:    map[string]clickhouseBackupActionStatus{},
		tablesByPod: map[string][]clickhouseBackupTable{},
	}
	m.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		parts := strings.Split(strings.TrimPrefix(r.URL.Path, "/"), "/")
		pod := parts[0]
		switch {
		case r.Method == http.MethodPost && len(parts) == 3 && parts[1] == "backup" && parts[2] == "actions":
			var request struct {
				Command string `json:"command"`
			}
			require.NoError(t, json.NewDecoder(r.Body).Decode(&request))
			m.mu.Lock()
			m.statuses[pod] = clickhouseBackupActionStatus{
				Command: request.Command, Status: "success", Start: time.Now().UTC().String(),
			}
			m.mu.Unlock()
			_, _ = fmt.Fprintf(w, `{"status":"acknowledged","operation":%q}`+"\n", request.Command)
		case r.Method == http.MethodGet && len(parts) == 3 && parts[1] == "backup" && parts[2] == "status":
			m.mu.Lock()
			status, ok := m.statuses[pod]
			m.mu.Unlock()
			if ok {
				require.NoError(t, json.NewEncoder(w).Encode(status))
			}
		case r.Method == http.MethodGet && len(parts) == 3 && parts[1] == "backup" && parts[2] == "tables":
			m.mu.Lock()
			tables := append([]clickhouseBackupTable(nil), m.tablesByPod[pod]...)
			m.mu.Unlock()
			for _, table := range tables {
				require.NoError(t, json.NewEncoder(w).Encode(table))
			}
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(m.Close)
	return m
}

func (m *backupAPIMock) commands() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]string, 0, len(m.statuses))
	for _, status := range m.statuses {
		out = append(out, status.Command)
	}
	return out
}

func (m *backupAPIMock) Client() *http.Client {
	return m.Server.Client()
}
