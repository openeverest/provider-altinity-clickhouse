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
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	chiv1 "github.com/altinity/clickhouse-operator/pkg/apis/clickhouse.altinity.com/v1"
	chtypes "github.com/altinity/clickhouse-operator/pkg/apis/common/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	backupv1 "github.com/openeverest/openeverest/api/v2/backup/v1"
	commonv1 "github.com/openeverest/openeverest/api/v2/common/v1"
	oecorev1 "github.com/openeverest/openeverest/api/v2/core/v1"
	"github.com/openeverest/openeverest/provider-runtime/v2/controller"

	"github.com/openeverest/provider-altinity-clickhouse/internal/common"
)

var (
	nightlyObject = scheduleObjectName("db", "Nightly")
	nightlyPrefix = func() string {
		instance, _ := scheduledInstance()
		return backupNamePrefix(instance, "Nightly")
	}()
)

// scheduledInstance has a nightly schedule and runs on a storage its sidecars
// use.
func scheduledInstance() (*oecorev1.Instance, []client.Object) {
	instance, credentials := backupTestInstance()
	instance.Spec.Backup.Storages[0].Schedules = []oecorev1.InstanceBackupSchedule{{
		Name: "Nightly", Enabled: true, Cron: "30 2 * * *",
		Retention: &oecorev1.BackupScheduleRetention{
			Type: oecorev1.BackupScheduleRetentionTypeCount, Count: ptr.To[int32](7),
		},
	}}
	storage, storageSecret := backupTestStorage()
	generated, sidecar := backupTestSidecarSecrets(instance.Name)
	return instance, []client.Object{credentials, backupAccepted(storage), storageSecret, generated, sidecar}
}

// operatorSchedule is the object of the nightly schedule as the provider and
// the operator left it.
func operatorSchedule(t *testing.T, instance *oecorev1.Instance) *chiv1.ClickHouseBackupSchedule {
	t.Helper()
	c := newTestContext(t, instance.DeepCopy())
	schedules, errs := backupSchedules(instance)
	require.Empty(t, errs)
	require.Len(t, schedules, 1)
	out := buildBackupSchedule(c, schedules[0], nil, false)
	out.CreationTimestamp = metav1.NewTime(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	out.OwnerReferences = []metav1.OwnerReference{{
		APIVersion: oecorev1.GroupVersion.String(), Kind: "Instance", Name: instance.Name, UID: instance.UID, Controller: ptr.To(true),
	}}
	out.Status.Phase = chiv1.SchedulePhaseActive
	return out
}

func scheduledRun(slot string, phase chiv1.OperationPhase) chiv1.ScheduledRun {
	run := chiv1.ScheduledRun{BackupName: nightlyPrefix + "-" + slot}
	run.Name, run.Phase = common.CHIClusterName, phase
	return run
}

func getSchedule(t *testing.T, c *controller.Context) *chiv1.ClickHouseBackupSchedule {
	t.Helper()
	out := &chiv1.ClickHouseBackupSchedule{}
	require.NoError(t, c.Get(out, nightlyObject))
	return out
}

func restoreFrom(name, source string) *backupv1.Restore {
	restore := &backupv1.Restore{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "ns", UID: "restore-uid"}}
	restore.Spec.InstanceRef.Name = "db"
	restore.Spec.DataSource = backupv1.DataSource{
		Type:   backupv1.DataSourceTypeBackup,
		Backup: &backupv1.DataSourceBackup{BackupRef: commonv1.ObjectRef{Name: source}},
	}
	return restore
}

func TestScheduleObjectName(t *testing.T) {
	long := strings.Repeat("a", 60)
	names := map[string]bool{}
	for _, schedule := range []string{"nightly", "Nightly", "nightly!", long, long + "b", "..", ""} {
		name := scheduleObjectName("db-"+long[:20], schedule)
		assert.LessOrEqual(t, len(name), scheduleObjectNameMaxLength)
		assert.Regexp(t, `^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`, name)
		names[name] = true
	}
	assert.Len(t, names, 7)
}

func TestSchedulesAreHandedToTheOperator(t *testing.T) {
	instance, objects := scheduledInstance()
	c := newTestContext(t, instance, objects...)
	configErr, err := New().syncBackupSchedules(c)
	require.NoError(t, err)
	require.NoError(t, configErr)

	got := getSchedule(t, c)
	assert.Equal(t, "db", got.Spec.ClickHouseInstallation)
	assert.Equal(t, []chiv1.BackupScheduleEntry{{Period: chiv1.BackupPeriodDaily, Keep: 7}}, got.Spec.Schedules)
	assert.Equal(t, "02:30", got.Spec.Time)
	assert.Equal(t, nightlyPrefix, got.Spec.BackupNamePrefix)
	assert.Equal(t, chiv1.ReplicaSelectionFirstPerShard, got.Spec.ReplicaSelection)
	assert.False(t, got.Spec.IsSuspended())
	assert.True(t, metav1.IsControlledBy(got, instance))

	instance.Spec.Backup.Storages[0].Schedules = nil
	_, err = New().syncBackupSchedules(c)
	require.NoError(t, err)
	assert.Error(t, c.Get(got, nightlyObject), "the schedule was removed from the Instance")

	again, _ := scheduledInstance()
	instance.Spec.Backup, instance.Generation = again.Spec.Backup, instance.Generation+2
	for range 2 {
		_, err = New().syncBackupSchedules(c)
		require.NoError(t, err)
		added := getSchedule(t, c)
		assert.NotEqual(t, got.Spec.BackupNamePrefix, added.Spec.BackupNamePrefix, "it would expire the backups of the first")
		assert.Equal(t, nightlyObject, scheduleOf(&backupv1.Backup{
			ObjectMeta: metav1.ObjectMeta{Name: added.Spec.BackupNamePrefix + "-20260102023000"},
			Spec: backupv1.BackupSpec{ScheduleName: "Nightly", Origin: backupv1.BackupOrigin{
				InstanceRef: &commonv1.ObjectRef{Name: "db"},
			}},
		}))
		instance.Generation++ // The prefix stays for the next one.
	}
}

func TestUnsupportedScheduleDoesNotStopTheOthers(t *testing.T) {
	instance, objects := scheduledInstance()
	schedules := &instance.Spec.Backup.Storages[0].Schedules
	*schedules = append(*schedules, oecorev1.InstanceBackupSchedule{Name: "often", Enabled: true, Cron: "*/5 * * * *"})
	c := newTestContext(t, instance, objects...)
	configErr, err := New().syncBackupSchedules(c)
	require.NoError(t, err)
	require.ErrorContains(t, configErr, "spec.backup.storages[0].schedules[1].cron")
	assert.NotNil(t, controller.AsBackupConfigError(configErr))
	getSchedule(t, c)
}

func TestScheduleValidation(t *testing.T) {
	for name, tc := range map[string]struct {
		change func(*oecorev1.InstanceBackupSchedule)
		want   string
	}{
		"valid":     {func(*oecorev1.InstanceBackupSchedule) {}, ""},
		"cron":      {func(s *oecorev1.InstanceBackupSchedule) { s.Cron = "0 0 31 * *" }, "schedules[0].cron"},
		"retention": {func(s *oecorev1.InstanceBackupSchedule) { s.Retention.Count = nil }, "schedules[0].retention"},
		"unknown parameter": {func(s *oecorev1.InstanceBackupSchedule) {
			s.Parameters = &runtime.RawExtension{Raw: []byte(`{"allow":true}`)}
		}, "schedules[0].parameters"},
	} {
		t.Run(name, func(t *testing.T) {
			instance, _ := scheduledInstance()
			tc.change(&instance.Spec.Backup.Storages[0].Schedules[0])
			errs := New().Validate(controller.ValidationInput{Instance: instance, Provider: testProvider(t)}).Errors
			if tc.want == "" {
				assert.Empty(t, errs)
				return
			}
			require.Len(t, errs, 1)
			assert.Equal(t, "spec.backup.storages[0]."+tc.want, errs[0].Field)
		})
	}
}

func TestSchedulesAreSuspended(t *testing.T) {
	replicated := func(i *oecorev1.Instance) {
		r := newReplicatedTestInstance("")
		i.Spec.Topology, i.Spec.Components = r.Spec.Topology, r.Spec.Components
	}
	fromElsewhere := backupTestBackup("theirs", "other")
	fromElsewhere.Status.State, fromElsewhere.Status.Path = backupv1.BackupStateSucceeded, "team/other"

	for name, tc := range map[string]struct {
		change     func(*oecorev1.Instance)
		objects    []client.Object
		sidecars   string
		tables     []string
		tablesErr  error
		running    bool
		want       bool
		wantReason string
	}{
		"nothing in the way":              {},
		"disabled":                        {change: func(i *oecorev1.Instance) { i.Spec.Backup.Storages[0].Schedules[0].Enabled = false }, want: true},
		"a restore is pending":            {objects: []client.Object{restoreFrom("r", "theirs"), fromElsewhere}, want: true},
		"sidecars still on another path":  {sidecars: "team/other", want: true},
		"seeded":                          {change: func(i *oecorev1.Instance) { i.Spec.DataSource = &backupv1.DataSource{} }, want: true},
		"replicated tables only":          {change: replicated},
		"non-replicated tables":           {change: replicated, tables: []string{"d.local"}, running: true, want: true, wantReason: reasonNonReplicatedTables},
		"tables unknown, running already": {change: replicated, tablesErr: errors.New("down"), running: true},
		"tables unknown, new":             {change: replicated, tablesErr: errors.New("down"), want: true},
		"non-replicated tables allowed": {change: func(i *oecorev1.Instance) {
			replicated(i)
			i.Spec.Backup.Storages[0].Schedules[0].Parameters = &runtime.RawExtension{Raw: []byte(`{"allowNonReplicatedTables":true}`)}
		}, tables: []string{"d.local"}},
	} {
		t.Run(name, func(t *testing.T) {
			instance, objects := scheduledInstance()
			instance.Spec.Topology = &oecorev1.TopologySpec{Type: common.TopologyReplicated}
			if tc.sidecars != "" {
				backupTestSidecarsUse(objects[3].(*corev1.Secret), objects[4].(*corev1.Secret), tc.sidecars)
			}
			if tc.running {
				objects = append(objects, operatorSchedule(t, instance))
			}
			if tc.change != nil {
				tc.change(instance)
			}
			for _, o := range tc.objects {
				objects = append(objects, o.DeepCopyObject().(client.Object))
			}
			c := newTestContext(t, instance, objects...)
			p := New()
			p.unreplicatedTables = func(*controller.Context) ([]string, error) { return tc.tables, tc.tablesErr }
			configErr, err := p.syncBackupSchedules(c)
			require.NoError(t, err)
			assert.Equal(t, tc.want, getSchedule(t, c).Spec.IsSuspended())
			if tc.wantReason == "" {
				assert.NoError(t, configErr)
				return
			}
			require.NotNil(t, controller.AsBackupConfigError(configErr))
			assert.Equal(t, tc.wantReason, controller.AsBackupConfigError(configErr).Reason)
			assert.ErrorContains(t, configErr, "d.local")
		})
	}
}

// A schedule that accepts non-replicated tables runs next to one that does not.
func TestEachScheduleDecidesAboutNonReplicatedTables(t *testing.T) {
	instance, objects := scheduledInstance()
	replicated := newReplicatedTestInstance("")
	instance.Spec.Topology, instance.Spec.Components = replicated.Spec.Topology, replicated.Spec.Components
	schedules := &instance.Spec.Backup.Storages[0].Schedules
	*schedules = append(*schedules, oecorev1.InstanceBackupSchedule{
		Name: "any", Enabled: true, Cron: "0 5 * * *",
		Parameters: &runtime.RawExtension{Raw: []byte(`{"allowNonReplicatedTables":true}`)},
	})
	c := newTestContext(t, instance, objects...)
	p := New()
	p.unreplicatedTables = func(*controller.Context) ([]string, error) { return []string{"d.local"}, nil }
	configErr, err := p.syncBackupSchedules(c)
	require.NoError(t, err)
	assert.Error(t, configErr)
	assert.True(t, getSchedule(t, c).Spec.IsSuspended())
	other := &chiv1.ClickHouseBackupSchedule{}
	require.NoError(t, c.Get(other, scheduleObjectName("db", "any")))
	assert.False(t, other.Spec.IsSuspended())
}

// A new time leaves the backups taken at the old one alone; fewer backups to
// keep means deleting the older ones.
func TestRetentionOfAChangedSchedule(t *testing.T) {
	for name, tc := range map[string]struct {
		change func(*oecorev1.InstanceBackupSchedule)
		want   string
	}{
		"count": {func(s *oecorev1.InstanceBackupSchedule) { s.Retention.Count = ptr.To[int32](2) }, chiv1.RetentionPrune},
		"time":  {func(s *oecorev1.InstanceBackupSchedule) { s.Cron = "30 3 * * *" }, chiv1.RetentionHold},
		"both": {func(s *oecorev1.InstanceBackupSchedule) {
			s.Cron, s.Retention.Count = "30 2 * * 1", ptr.To[int32](2)
		}, chiv1.RetentionHold},
	} {
		t.Run(name, func(t *testing.T) {
			instance, objects := scheduledInstance()
			current := operatorSchedule(t, instance)
			current.Status.Retention = &chiv1.ScheduleRetentionStatus{
				AppliedSchedules: current.Spec.Schedules, AppliedTime: current.Spec.Time,
			}
			tc.change(&instance.Spec.Backup.Storages[0].Schedules[0])
			c := newTestContext(t, instance, append(objects, current)...)
			_, err := New().syncBackupSchedules(c)
			require.NoError(t, err)
			assert.Equal(t, tc.want, getSchedule(t, c).Spec.Retention.OnScheduleChange)
		})
	}
}

func TestScheduledBackupsGetABackup(t *testing.T) {
	instance, objects := scheduledInstance()
	schedule := operatorSchedule(t, instance)
	const older, done, running = "20251231023000", "20260102023000", "20260103023000"
	schedule.Status.Active = []chiv1.ScheduledRun{scheduledRun(running, chiv1.OperationPhaseRunning)}
	schedule.Status.RecentRuns = []chiv1.ScheduledRun{scheduledRun(done, chiv1.OperationPhaseCompleted)}
	schedule.Status.Backups = []chiv1.StoredBackup{
		{Name: nightlyPrefix + "-" + done}, {Name: nightlyPrefix + "-" + older}, {Name: "manual"},
	}
	c := newTestContext(t, instance, append(objects, schedule)...)
	names := func() []string {
		t.Helper()
		_, err := New().syncBackupSchedules(c)
		require.NoError(t, err)
		backups, err := c.BackupsForInstance()
		require.NoError(t, err)
		var out []string
		for _, b := range backups {
			out = append(out, strings.TrimPrefix(b.Name, nightlyPrefix+"-"))
		}
		return out
	}
	assert.ElementsMatch(t, []string{done, running}, names(), "neither a backup older than the schedule nor one of the user")

	backup := &backupv1.Backup{}
	require.NoError(t, c.Get(backup, nightlyPrefix+"-"+done))
	assert.Equal(t, "Nightly", backup.Spec.ScheduleName)
	assert.Equal(t, "s3", backup.Spec.StorageRef.Name)
	assert.Equal(t, backupClassName, backup.Spec.ClassRef.Name)
	assert.Equal(t, "db", backup.Spec.Origin.InstanceRef.Name)

	require.NoError(t, c.Delete(backup))
	assert.Equal(t, []string{running}, names(), "the user deleted it")
}

func TestExpiredBackupsAreRemoved(t *testing.T) {
	const name = "20260102023000"
	completed := metav1.NewTime(time.Date(2026, 1, 2, 2, 31, 0, 0, time.UTC))
	listed := metav1.NewTime(completed.Add(time.Hour))
	storageBack := completed.Add(10 * time.Minute)
	for title, tc := range map[string]struct {
		change func(*backupv1.Backup, *chiv1.ClickHouseBackupSchedule)
		want   bool
	}{
		"the operator deleted it": {want: true},
		"still in the storage": {change: func(b *backupv1.Backup, s *chiv1.ClickHouseBackupSchedule) {
			s.Status.Backups = []chiv1.StoredBackup{{Name: b.Name}}
		}},
		"not listed since": {change: func(_ *backupv1.Backup, s *chiv1.ClickHouseBackupSchedule) {
			s.Status.Clusters[0].BackupsListTime = &completed
		}},
		"in another storage": {change: func(b *backupv1.Backup, _ *chiv1.ClickHouseBackupSchedule) {
			b.Spec.StorageRef.Name = "previous"
		}},
		"the list is full": {change: func(_ *backupv1.Backup, s *chiv1.ClickHouseBackupSchedule) {
			for i := range chiv1.StoredBackupsMax {
				s.Status.Backups = append(s.Status.Backups, chiv1.StoredBackup{Name: fmt.Sprintf("%s-3%d", nightlyPrefix, i)})
			}
			s.Annotations[lastMirroredAnnotation] = nightlyPrefix + "-9"
		}},
		"of a schedule that was removed": {change: func(b *backupv1.Backup, _ *chiv1.ClickHouseBackupSchedule) {
			b.Name = nightlyObject + "-" + name
		}},
		"listed before the storage came back": {change: func(_ *backupv1.Backup, s *chiv1.ClickHouseBackupSchedule) {
			s.Status.Clusters[0].BackupsListTime = ptr.To(metav1.NewTime(storageBack.Add(time.Minute)))
		}},
		"running": {change: func(b *backupv1.Backup, _ *chiv1.ClickHouseBackupSchedule) {
			b.Status.State = backupv1.BackupStateRunning
		}},
		"of the user": {change: func(b *backupv1.Backup, _ *chiv1.ClickHouseBackupSchedule) { b.Spec.ScheduleName = "" }},
		"failed long ago": {want: true, change: func(b *backupv1.Backup, _ *chiv1.ClickHouseBackupSchedule) {
			b.Status.State = backupv1.BackupStateFailed
		}},
		"failed lately": {change: func(b *backupv1.Backup, s *chiv1.ClickHouseBackupSchedule) {
			b.Status.State = backupv1.BackupStateFailed
			s.Status.RecentRuns = []chiv1.ScheduledRun{scheduledRun(name, chiv1.OperationPhaseFailed)}
		}},
	} {
		t.Run(title, func(t *testing.T) {
			instance, objects := scheduledInstance()
			schedule := operatorSchedule(t, instance)
			schedule.Status.Clusters = []chiv1.ScheduleClusterStatus{{Name: common.CHIClusterName, BackupsListTime: &listed}}
			backup := backupTestBackup(nightlyPrefix+"-"+name, "db")
			backup.Spec.ScheduleName = "Nightly"
			backup.Spec.DeletionPolicy = backupv1.BackupDeletionPolicyDelete
			// Keeps the object, to see what its cleanup will find.
			backup.Finalizers = []string{"test/hold"}
			backup.Status = backupv1.BackupStatus{
				State: backupv1.BackupStateSucceeded, Path: backupTestPath, CompletedAt: &completed,
			}
			if tc.change != nil {
				tc.change(backup, schedule)
			}
			applied := objects[3].GetAnnotations()
			hash, _, _ := strings.Cut(applied[backupPathAppliedAnnotation], " ")
			applied[backupPathAppliedAnnotation] = hash + " " + storageBack.Format(time.RFC3339)
			c := newTestContext(t, instance, append(objects, schedule, backup)...)
			_, err := New().syncBackupSchedules(c)
			require.NoError(t, err)
			got := &backupv1.Backup{}
			require.NoError(t, c.Get(got, backup.Name))
			assert.Equal(t, tc.want, got.DeletionTimestamp != nil)
			if tc.want {
				assert.Equal(t, backupv1.BackupDeletionPolicyRetain, got.Spec.DeletionPolicy)
			}
		})
	}
}

func TestSyncScheduledBackup(t *testing.T) {
	const slot = "20260102023000"
	stored := chiv1.StoredBackup{Name: nightlyPrefix + "-" + slot, Size: 42, State: chiv1.StoredBackupComplete}
	broken := stored
	broken.State = chiv1.StoredBackupBroken
	for name, tc := range map[string]struct {
		before  backupv1.BackupState
		active  []chiv1.ScheduledRun
		recent  []chiv1.ScheduledRun
		backups []chiv1.StoredBackup
		gone    bool
		want    backupv1.BackupState
		size    string
	}{
		"running":              {active: []chiv1.ScheduledRun{scheduledRun(slot, chiv1.OperationPhaseRunning)}, want: backupv1.BackupStateRunning},
		"completed":            {recent: []chiv1.ScheduledRun{scheduledRun(slot, chiv1.OperationPhaseCompleted)}, want: backupv1.BackupStateSucceeded},
		"failed":               {recent: []chiv1.ScheduledRun{scheduledRun(slot, chiv1.OperationPhaseFailed)}, want: backupv1.BackupStateFailed},
		"only in the storage":  {backups: []chiv1.StoredBackup{stored}, want: backupv1.BackupStateSucceeded, size: "42"},
		"broken in storage":    {backups: []chiv1.StoredBackup{broken}, want: backupv1.BackupStateFailed, size: "42"},
		"lost":                 {want: backupv1.BackupStateFailed},
		"schedule removed":     {before: backupv1.BackupStateRunning, gone: true, want: backupv1.BackupStateFailed},
		"succeeded, run gone":  {before: backupv1.BackupStateSucceeded, want: backupv1.BackupStateSucceeded},
		"succeeded, all gone":  {before: backupv1.BackupStateSucceeded, gone: true, want: backupv1.BackupStateSucceeded},
		"succeeded, now sized": {before: backupv1.BackupStateSucceeded, backups: []chiv1.StoredBackup{stored}, want: backupv1.BackupStateSucceeded, size: "42"},
	} {
		t.Run(name, func(t *testing.T) {
			instance, objects := scheduledInstance()
			backup := backupTestBackup(nightlyPrefix+"-"+slot, "db")
			backup.Spec.ScheduleName = "Nightly"
			backup.Status.Path, backup.Status.State = backupTestPath, tc.before
			if !tc.gone {
				schedule := operatorSchedule(t, instance)
				schedule.Status.Active, schedule.Status.RecentRuns, schedule.Status.Backups = tc.active, tc.recent, tc.backups
				objects = append(objects, schedule)
			}
			c := newTestContext(t, instance, append(objects, backup)...)
			status, err := New().SyncBackup(c, backup)
			require.NoError(t, err)
			assert.Equal(t, tc.want, status.State)
			size := ""
			if status.Size != nil {
				size = status.Size.String()
			}
			assert.Equal(t, tc.size, size)
			assert.Error(t, c.Get(&chiv1.ClickHouseBackup{}, backup.Name), "the operator has taken this backup already")
		})
	}
}

func TestCleanupScheduledBackup(t *testing.T) {
	const slot = "20260102023000"
	for name, tc := range map[string]struct {
		running bool
		policy  backupv1.BackupDeletionPolicy
		done    bool
		deletes int
	}{
		"waits for the run": {running: true, policy: backupv1.BackupDeletionPolicyDelete},
		"deletes the data":  {policy: backupv1.BackupDeletionPolicyDelete, done: true, deletes: 1},
		"keeps the data":    {policy: backupv1.BackupDeletionPolicyRetain, done: true},
	} {
		t.Run(name, func(t *testing.T) {
			instance, objects := scheduledInstance()
			schedule := operatorSchedule(t, instance)
			if tc.running {
				schedule.Status.Active = []chiv1.ScheduledRun{scheduledRun(slot, chiv1.OperationPhaseRunning)}
			}
			backup := backupTestBackup(nightlyPrefix+"-"+slot, "db")
			backup.Spec.ScheduleName, backup.Spec.DeletionPolicy = "Nightly", tc.policy
			c := newTestContext(t, instance, append(objects, schedule, backup)...)
			p, deletes := New(), 0
			p.backupDataDeleter = func(*controller.Context, *backupv1.Backup) (bool, error) {
				deletes++
				return true, nil
			}
			done, err := p.CleanupBackup(c, backup)
			require.NoError(t, err)
			assert.Equal(t, tc.done, done)
			assert.Equal(t, tc.deletes, deletes)
		})
	}
}

// The time counts from the last change of the storage in the sidecars'
// configuration, whichever path was asked about in between.
func TestStoragePathReady(t *testing.T) {
	instance, objects := scheduledInstance()
	generated, sidecar := objects[3].(*corev1.Secret), objects[4].(*corev1.Secret)
	c := newTestContext(t, instance, objects...)
	ready := func() bool {
		t.Helper()
		ok, err := instancePathReady(c)
		require.NoError(t, err)
		return ok
	}
	assert.True(t, ready())

	update := func(change func()) {
		t.Helper()
		require.NoError(t, c.Get(generated, generated.Name))
		require.NoError(t, c.Get(sidecar, sidecar.Name))
		change()
		require.NoError(t, c.Client().Update(c.Context(), sidecar))
		require.NoError(t, c.Client().Update(c.Context(), generated))
	}
	own := sidecar.Data[backupConfigKey]
	update(func() { backupTestSidecarsUse(generated, sidecar, "team/other") })
	assert.False(t, ready(), "the path of another Instance")
	update(func() { sidecar.Data[backupConfigKey] = own })
	assert.False(t, ready(), "the pods may still have the other path")
	assert.False(t, ready())
	update(func() {
		hash, _, _ := strings.Cut(generated.Annotations[backupPathAppliedAnnotation], " ")
		generated.Annotations[backupPathAppliedAnnotation] = hash + " " +
			time.Now().Add(-backupUserPropagationDelay).UTC().Format(time.RFC3339)
	})
	assert.True(t, ready())
	update(func() {
		sidecar.Data[backupConfigKey] = []byte(strings.Replace(string(own), "access_key", "secret_key: rotated\n  access_key", 1))
	})
	assert.False(t, ready(), "a new secret key")
}

// The sidecars must not move to the path of another Instance while a backup of
// this one could write there.
func TestRestoreFromAnotherInstanceWaitsForBackups(t *testing.T) {
	source := backupTestBackup("theirs", "other")
	source.Status.State, source.Status.Path = backupv1.BackupStateSucceeded, "team/backups/ns/other/uid/s3"
	for name, tc := range map[string]struct {
		change func(*chiv1.ClickHouseBackupSchedule, *chiv1.ClickHouseBackup, *backupv1.Restore)
		want   string
	}{
		"idle": {nil, source.Status.Path},
		"a schedule is not suspended yet": {func(s *chiv1.ClickHouseBackupSchedule, _ *chiv1.ClickHouseBackup, _ *backupv1.Restore) {
			s.Spec.Suspend = chtypes.NewStringBool(false)
		}, backupTestPath},
		"the operator has not seen it": {func(s *chiv1.ClickHouseBackupSchedule, _ *chiv1.ClickHouseBackup, _ *backupv1.Restore) {
			s.Status.Phase = chiv1.SchedulePhaseActive
		}, backupTestPath},
		"a scheduled backup runs": {func(s *chiv1.ClickHouseBackupSchedule, _ *chiv1.ClickHouseBackup, _ *backupv1.Restore) {
			s.Status.Active = []chiv1.ScheduledRun{scheduledRun("20260102023000", chiv1.OperationPhaseRunning)}
		}, backupTestPath},
		"a backup runs": {func(_ *chiv1.ClickHouseBackupSchedule, b *chiv1.ClickHouseBackup, _ *backupv1.Restore) {
			b.Status.Phase = chiv1.OperationPhaseRunning
		}, backupTestPath},
		"the restore has started": {func(_ *chiv1.ClickHouseBackupSchedule, b *chiv1.ClickHouseBackup, r *backupv1.Restore) {
			b.Status.Phase = chiv1.OperationPhasePending
			r.Status.OperatorRestoreRef = backupRef(chiv1.ClickHouseRestoreCRDResourceKind, "r")
		}, source.Status.Path},
	} {
		t.Run(name, func(t *testing.T) {
			instance, objects := scheduledInstance()
			instance.Spec.Topology = &oecorev1.TopologySpec{Type: common.TopologyReplicated}
			schedule := operatorSchedule(t, instance)
			schedule.Spec.Suspend = chtypes.NewStringBool(true)
			schedule.Status.Phase = chiv1.SchedulePhaseSuspended
			backup := &chiv1.ClickHouseBackup{ObjectMeta: metav1.ObjectMeta{Name: "b", Namespace: "ns"}}
			backup.Spec.ClickHouseInstallation = "db"
			backup.Status.Phase = chiv1.OperationPhaseCompleted
			restore := restoreFrom("r", source.Name)
			if tc.change != nil {
				tc.change(schedule, backup, restore)
			}
			c := newTestContext(t, instance, append(objects, schedule, backup, restore, source.DeepCopy())...)
			desired, err := desiredBackupStorageConfig(c)
			require.NoError(t, err)
			assert.Equal(t, tc.want, desired.Path)
		})
	}
}

func TestSyncRestoreFromAnotherInstance(t *testing.T) {
	const sourcePath = "team/backups/ns/other/uid/s3"
	for name, tc := range map[string]struct {
		topology string
		shards   int
		s3       int
		state    backupv1.RestoreState
		started  bool
		message  string
	}{
		"same shards":     {shards: 1, s3: http.StatusOK, state: backupv1.RestoreStatePending, started: true},
		"more shards":     {shards: 2, s3: http.StatusOK, state: backupv1.RestoreStateFailed, message: "more shards than the 1"},
		"standalone":      {topology: common.TopologyStandalone, shards: 1, s3: http.StatusOK, state: backupv1.RestoreStateFailed, message: "needs Keeper"},
		"storage is down": {shards: 1, s3: http.StatusForbidden, state: backupv1.RestoreStatePending, message: "check the shards"},
	} {
		t.Run(name, func(t *testing.T) {
			source := backupTestBackup("theirs", "other")
			source.Status.State, source.Status.Path = backupv1.BackupStateSucceeded, sourcePath
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tc.s3)
				if tc.s3 != http.StatusOK {
					return
				}
				keys := ""
				for shard := range tc.shards {
					key := fmt.Sprintf("%s/%s/%d/%s/metadata.json", sourcePath, common.CHIClusterName, shard, engineBackupName(source))
					if strings.HasPrefix(key, r.URL.Query().Get("prefix")) {
						keys += "<Contents><Key>" + key + "</Key></Contents>"
					}
				}
				fmt.Fprintf(w, "<ListBucketResult>%s</ListBucketResult>", keys) //nolint:errcheck
			}))
			defer server.Close()

			instance, objects := scheduledInstance()
			instance.Spec.Topology = &oecorev1.TopologySpec{Type: common.TopologyReplicated}
			if tc.topology != "" {
				instance.Spec.Topology.Type = tc.topology
			}
			instance.Spec.Backup.Storages[0].Schedules = nil
			storage := objects[1].(*backupv1.BackupStorage)
			storage.Spec.Parameters.Raw = []byte(strings.ReplaceAll(string(storage.Spec.Parameters.Raw), "http://minio:9000", server.URL))
			generated, sidecar := objects[3].(*corev1.Secret), objects[4].(*corev1.Secret)
			backupTestSidecarsUse(generated, sidecar, sourcePath)
			sidecar.Data[backupConfigKey] = []byte(strings.ReplaceAll(string(sidecar.Data[backupConfigKey]), "http://minio:9000", server.URL))
			hash, err := backupStorageHash(sidecar.Data[backupConfigKey])
			require.NoError(t, err)
			generated.Annotations[backupPathAppliedAnnotation] = hash + " 2026-01-01T00:00:00Z"
			chi := completedCHI()
			chi.Spec.Backup = &chiv1.ClusterBackup{StorageConfig: chiv1.NewStorageConfig(backupStorageSecretName("db"), backupConfigKey)}
			restore := restoreFrom("r", source.Name)
			c := newTestContext(t, instance, append(objects, chi, source, restore)...)

			status, err := New().SyncRestore(c, restore)
			require.NoError(t, err)
			assert.Equal(t, tc.state, status.State, status.Message)
			assert.Contains(t, status.Message, tc.message)
			operatorRestore := &chiv1.ClickHouseRestore{}
			err = c.Get(operatorRestore, "r")
			assert.Equal(t, tc.started, err == nil, err)
			if tc.started {
				assert.Equal(t, engineBackupName(source), operatorRestore.Spec.BackupName)
				assert.Equal(t, "db", operatorRestore.Spec.ClickHouseInstallation)
			}
			if tc.state == backupv1.RestoreStateFailed {
				restore.Status.State, restore.Status.Message = status.State, status.Message
				again, err := New().SyncRestore(newTestContext(t, instance, append(objects, chi, source, restore)...), restore)
				require.NoError(t, err)
				assert.Equal(t, status, again, "a refused Restore stays refused")
			}
		})
	}
}

func TestEngineBackupNameOfAScheduledBackup(t *testing.T) {
	backup := backupTestBackup(nightlyPrefix+"-20260102023000", "db")
	backup.UID = "backup-uid"
	assert.NotEqual(t, backup.Name, engineBackupName(backup), "a Backup of the user")
	backup.Spec.ScheduleName = "Nightly"
	assert.Equal(t, backup.Name, engineBackupName(backup))
}

// A Restore whose source has not succeeded waits; it must not move the
// sidecars or keep the schedules suspended meanwhile.
func TestRestoreOfAnUnfinishedBackupIsNotActive(t *testing.T) {
	instance, objects := scheduledInstance()
	instance.Spec.Topology = &oecorev1.TopologySpec{Type: common.TopologyReplicated}
	source := backupTestBackup("theirs", "other")
	source.Status.State, source.Status.Path = backupv1.BackupStateRunning, "team/other"
	c := newTestContext(t, instance, append(objects, restoreFrom("r", source.Name), source)...)
	restore, _, err := activeBackupRestore(c)
	require.NoError(t, err)
	assert.Nil(t, restore)
}

func TestSeededInstanceIsNotAvailable(t *testing.T) {
	instance, objects := scheduledInstance()
	instance.Spec.DataSource = &backupv1.DataSource{Type: backupv1.DataSourceTypeBackup}
	c := newTestContext(t, instance, append(objects, completedCHI())...)
	status, err := New().Status(c)
	require.NoError(t, err)
	assert.False(t, status.Converged)
	assert.NotEmpty(t, status.Message)
	assert.Empty(t, status.Available)
	assert.True(t, status.ConnectionDetails.IsEmpty())

	c.SetDataSourceStatus(controller.DataSourceStatus{Done: true, State: controller.DataSourceStateSucceeded})
	status, err = New().Status(c)
	require.NoError(t, err)
	assert.False(t, status.ConnectionDetails.IsEmpty())
}

// Releases up to 0.6.3 ignored spec.dataSource: their Instances hold data that a
// restore would overwrite.
func TestOnlyNewInstancesAreSeeded(t *testing.T) {
	seeding := metav1.Condition{Type: oecorev1.ConditionDataSourceReady, Status: metav1.ConditionUnknown}
	for name, tc := range map[string]struct {
		live       []client.Object
		conditions []metav1.Condition
		seeded     bool
		waits      bool
	}{
		"new":                         {seeded: true, waits: true},
		"new, recorded":               {conditions: []metav1.Condition{seeding}, seeded: true},
		"seeding":                     {live: []client.Object{completedCHI()}, conditions: []metav1.Condition{seeding}, seeded: true},
		"created by an older release": {live: []client.Object{completedCHI()}},
	} {
		t.Run(name, func(t *testing.T) {
			instance, objects := scheduledInstance()
			instance.Status.Conditions = tc.conditions
			instance.Spec.DataSource = &backupv1.DataSource{
				Type:   backupv1.DataSourceTypeBackup,
				Backup: &backupv1.DataSourceBackup{BackupRef: commonv1.ObjectRef{Name: "missing"}},
			}
			c := newTestContext(t, instance, append(objects, tc.live...)...)
			err := seedInstance(c)
			if tc.waits {
				assert.True(t, controller.IsWaitError(err), err)
			} else {
				require.NoError(t, err)
			}
			assert.Equal(t, tc.seeded, seedingMessage(c) != "")
			assert.Equal(t, tc.seeded, c.GetDataSourceStatus().State != controller.DataSourceStateNone)
		})
	}
}

// The restore moves the sidecars to the path of its source, which their
// configuration shows late.
func TestBackupWaitsForARestore(t *testing.T) {
	instance, objects := scheduledInstance()
	instance.Spec.Topology = &oecorev1.TopologySpec{Type: common.TopologyReplicated}
	source := backupTestBackup("theirs", "other")
	source.Status.State, source.Status.Path = backupv1.BackupStateSucceeded, "team/other"
	backup := backupTestBackup("mine", "db")
	backup.Status.Path = backupTestPath
	backup.Spec.Parameters = &runtime.RawExtension{Raw: []byte(`{"allowNonReplicatedTables":true}`)}
	restore := restoreFrom("r", source.Name)
	c := newTestContext(t, instance, append(objects, restore, source, backup)...)
	sync := func() controller.BackupExecutionStatus {
		t.Helper()
		status, err := New().SyncBackup(c, backup)
		require.NoError(t, err)
		return status
	}
	status := sync()
	assert.Equal(t, backupv1.BackupStatePending, status.State)
	assert.Contains(t, status.Message, `Restore "r"`)
	assert.Error(t, c.Get(&chiv1.ClickHouseBackup{}, backup.Name))

	require.NoError(t, ensureBackupStorageSecret(c))
	require.NoError(t, c.Delete(restore))
	assert.Contains(t, sync().Message, "storage path of the Instance", "the Secret still has the path of the source")

	require.NoError(t, ensureBackupStorageSecret(c))
	sync()
	assert.NoError(t, c.Get(&chiv1.ClickHouseBackup{}, backup.Name))
}
