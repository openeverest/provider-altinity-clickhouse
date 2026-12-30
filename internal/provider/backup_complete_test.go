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
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	chiv1 "github.com/altinity/clickhouse-operator/pkg/apis/clickhouse.altinity.com/v1"
	chconfig "github.com/altinity/clickhouse-operator/pkg/model/chi/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"

	backupv1 "github.com/openeverest/openeverest/api/v2/backup/v1"
	oecorev1 "github.com/openeverest/openeverest/api/v2/core/v1"
	"github.com/openeverest/openeverest/provider-runtime/v2/controller"
)

func TestSyncBackupRefusesIncompleteBackups(t *testing.T) {
	replicated := newReplicatedTestInstance("")
	for _, tc := range []struct {
		name       string
		instance   *oecorev1.Instance
		params     string
		tables     []string
		err        error
		wantState  backupv1.BackupState
		wantIn     []string
		wantBackup bool
		adminUser  bool
	}{
		{name: "only replicated tables", instance: replicated, wantState: backupv1.BackupStatePending, wantBackup: true},
		{name: "a local table", instance: replicated, tables: []string{"default.events"},
			wantState: backupv1.BackupStateFailed, wantIn: []string{"default.events", "allowNonReplicatedTables"}},
		{name: "many local tables", instance: replicated, tables: []string{"d.a", "d.b", "d.c", "d.d", "d.e", "d.f", "d.g"},
			wantState: backupv1.BackupStateFailed, wantIn: []string{"d.e and 2 more"}},
		{name: "a local table allowed", instance: replicated, params: `{"allowNonReplicatedTables":true}`,
			tables: []string{"default.events"}, wantState: backupv1.BackupStatePending, wantBackup: true},
		{name: "a single replica holds everything", instance: newTestInstance("db", "ns", ""),
			tables: []string{"default.events"}, wantState: backupv1.BackupStatePending, wantBackup: true},
		{name: "one replica per shard holds everything", instance: shardedInstance(2, 1),
			tables: []string{"default.events"}, wantState: backupv1.BackupStatePending, wantBackup: true},
		{name: "sidecars still use the administrative user", instance: replicated, adminUser: true,
			err: errors.New("authentication failed"), wantState: backupv1.BackupStatePending, wantBackup: true},
		{name: "ClickHouse does not answer", instance: replicated, err: errors.New("connection refused"),
			wantState: backupv1.BackupStatePending, wantIn: []string{"connection refused", "allowNonReplicatedTables"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			backup := &backupv1.Backup{ObjectMeta: metav1.ObjectMeta{Name: "b", Namespace: "ns", UID: "uid"}}
			backup.Status.Path = "ns/db"
			if tc.params != "" {
				backup.Spec.Parameters = &runtime.RawExtension{Raw: []byte(tc.params)}
			}
			generated, sidecar := backupTestSidecarSecrets("db")
			if tc.adminUser {
				generated.Data[chconfig.ClickHouseBackupSecretKeyClickHouseUsername] = []byte("admin")
			}
			instance := tc.instance.DeepCopy()
			withBackup, _ := backupTestInstance()
			instance.UID, instance.Spec.Backup = withBackup.UID, withBackup.Spec.Backup
			storage, storageSecret := backupTestStorage()
			c := newTestContext(t, instance, backup, generated, sidecar, backupAccepted(storage), storageSecret)
			p := New()
			p.unreplicatedTables = func(*controller.Context) ([]string, error) { return tc.tables, tc.err }

			status, err := p.SyncBackup(c, backup)
			require.NoError(t, err)
			assert.Equal(t, tc.wantState, status.State)
			for _, want := range tc.wantIn {
				assert.Contains(t, status.Message, want)
			}
			err = c.Get(&chiv1.ClickHouseBackup{}, "b")
			assert.Equal(t, tc.wantBackup, err == nil, "ClickHouseBackup created: %v", err)
			assert.True(t, err == nil || apierrors.IsNotFound(err), err)
		})
	}
}

// The runtime syncs a finished Backup again when the provider restarts: a
// refused one must not start then because the table is gone.
func TestSyncBackupKeepsRefusedBackupsFailed(t *testing.T) {
	backup := &backupv1.Backup{ObjectMeta: metav1.ObjectMeta{Name: "b", Namespace: "ns", UID: "uid"}}
	backup.Status.Path = "ns/db"
	backup.Status.State = backupv1.BackupStateFailed
	backup.Status.Message = "Not started: because"
	generated, sidecar := backupTestSidecarSecrets("db")
	c := newTestContext(t, newReplicatedTestInstance(""), backup, generated, sidecar)
	p := New()
	p.unreplicatedTables = func(*controller.Context) ([]string, error) { return nil, nil }

	status, err := p.SyncBackup(c, backup)
	require.NoError(t, err)
	assert.Equal(t, backupv1.BackupStateFailed, status.State)
	assert.Equal(t, "Not started: because", status.Message)
	assert.True(t, apierrors.IsNotFound(c.Get(&chiv1.ClickHouseBackup{}, "b")))
}

// A backup that has started is not judged again: a table created meanwhile
// must not turn it into a failed one.
func TestSyncBackupDoesNotRecheckStartedBackups(t *testing.T) {
	backup := &backupv1.Backup{ObjectMeta: metav1.ObjectMeta{Name: "b", Namespace: "ns", UID: "uid"}}
	backup.Status.Path = "ns/db"
	backup.Status.OperatorBackupRef = backupRef(chiv1.ClickHouseBackupCRDResourceKind, "b")
	started := &chiv1.ClickHouseBackup{ObjectMeta: metav1.ObjectMeta{Name: "b", Namespace: "ns"}}
	started.Status.Phase = chiv1.OperationPhaseRunning
	generated, sidecar := backupTestSidecarSecrets("db")
	c := newTestContext(t, newReplicatedTestInstance(""), backup, started, generated, sidecar)
	p := New()
	p.unreplicatedTables = func(*controller.Context) ([]string, error) { return []string{"default.late"}, nil }

	status, err := p.SyncBackup(c, backup)
	require.NoError(t, err)
	assert.Equal(t, backupv1.BackupStateRunning, status.State)
}

func TestQueryClickHouse(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		query, _ := io.ReadAll(r.Body)
		if r.Method != http.MethodPost || r.Header.Get("X-ClickHouse-User") != "admin" || r.Header.Get("X-ClickHouse-Key") != "pw" {
			http.Error(w, "Code: 516. Authentication failed", http.StatusForbidden)
			return
		}
		assert.Equal(t, "SELECT 1", string(query))
		_, _ = w.Write([]byte("d.a\nd.with space\n"))
	}))
	defer server.Close()
	c := newTestContext(t, newTestInstance("db", "ns", ""))

	lines, err := queryClickHouse(c, server.Client(), server.URL, "admin", "pw", "SELECT 1")
	require.NoError(t, err)
	assert.Equal(t, []string{"d.a", "d.with space"}, lines)

	_, err = queryClickHouse(c, server.Client(), server.URL, "admin", "wrong", "SELECT 1")
	assert.ErrorContains(t, err, "Authentication failed")
}
