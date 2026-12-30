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
	"encoding/json"
	"strings"
	"testing"

	chkv1 "github.com/altinity/clickhouse-operator/pkg/apis/clickhouse-keeper.altinity.com/v1"
	chiv1 "github.com/altinity/clickhouse-operator/pkg/apis/clickhouse.altinity.com/v1"
	chtypes "github.com/altinity/clickhouse-operator/pkg/apis/common/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	backupv1 "github.com/openeverest/openeverest/api/v2/backup/v1"
	commonv1 "github.com/openeverest/openeverest/api/v2/common/v1"
	oecorev1 "github.com/openeverest/openeverest/api/v2/core/v1"
	"github.com/openeverest/openeverest/provider-runtime/v2/controller"

	"github.com/openeverest/provider-altinity-clickhouse/internal/common"
)

// withCredentials adds the Instance's credentials Secret to live objects
// unless they carry one: it persists across reconciles in a real cluster, and
// a regenerated password would look like the user rotating it.
func withCredentials(live []client.Object) []client.Object {
	for _, obj := range live {
		if obj.GetName() == credentialsSecretName("db") {
			return live
		}
	}
	creds := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name: credentialsSecretName("db"), Namespace: "ns",
			OwnerReferences: []metav1.OwnerReference{instanceController("db")},
		},
		Data: map[string][]byte{
			"username":             []byte("admin"),
			"password":             []byte("test-password-0123456789"),
			"default_password":     []byte("test-default-password"),
			"interserver_password": []byte("test-interserver-password"),
			"cluster_secret":       []byte("test-cluster-secret"),
		},
	}
	return append(append([]client.Object{}, live...), creds)
}

// completedCHI is a CHI the operator has finished reconciling.
func completedCHI() *chiv1.ClickHouseInstallation {
	chi := &chiv1.ClickHouseInstallation{ObjectMeta: controlledMeta("db")}
	chi.EnsureStatus().Status = chiv1.StatusCompleted
	return chi
}

// syncStandalone runs Sync for instance against live objects and returns the
// CHIs it applied and the context (for pending maintenance and state).
func syncStandalone(t *testing.T, instance *oecorev1.Instance, live ...client.Object) ([]*chiv1.ClickHouseInstallation, *controller.Context) {
	t.Helper()
	var applied []*chiv1.ClickHouseInstallation
	live = withCredentials(live)
	for _, obj := range live {
		if owner := metav1.GetControllerOfNoCopy(obj); owner != nil && owner.Kind == "Instance" {
			owner.UID = instance.UID
		}
	}
	c := newInterceptedTestContext(t, captureCHIApply(t, &applied), instance, live...)
	err := New().Sync(c)
	if err != nil {
		require.True(t, controller.IsWaitError(err), "unexpected error: %v", err)
	}
	return applied, c
}

// rolloutState reads back the recorded state Secret, if any.
func rolloutState(t *testing.T, c *controller.Context) *corev1.Secret {
	t.Helper()
	state := &corev1.Secret{}
	if err := c.Get(state, rolloutStateName("db")); err != nil {
		return nil
	}
	return state
}

// recordedState runs one Sync of instance on a Completed CHI and returns the
// state Secret it records, as the starting point of a later reconcile.
func recordedState(t *testing.T, instance *oecorev1.Instance) *corev1.Secret {
	t.Helper()
	_, c := syncStandalone(t, instance, completedCHI())
	state := rolloutState(t, c)
	require.NotNil(t, state)
	return &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name: state.Name, Namespace: state.Namespace, OwnerReferences: state.OwnerReferences,
		},
		Data: state.Data,
	}
}

// providerChanged returns state as if an earlier provider version had rendered
// a different CHI from the same Instance.
func providerChanged(state *corev1.Secret) *corev1.Secret {
	changed := state.DeepCopy()
	changed.Data["chi.spec"] = []byte("rendered-by-an-earlier-provider")
	// That rendering had its own token.
	changed.Data[targetKey] = []byte("provider-0.0.9-earlier")
	return changed
}

func TestRolloutAppliesNewCluster(t *testing.T) {
	applied, c := syncStandalone(t, newTestInstance("db", "ns", ""))

	assert.Len(t, applied, 1)
	assert.Empty(t, c.GetPendingMaintenance())
	require.NotNil(t, rolloutState(t, c))
}

func TestRolloutInputsChangeForActiveRestore(t *testing.T) {
	instance, credentials := backupTestInstance()
	instance.Spec.Topology = &oecorev1.TopologySpec{Type: common.TopologyReplicated}
	source := backupTestBackup("source", instance.Name)
	source.Status.State = backupv1.BackupStateSucceeded
	source.Status.Path = "backups/source"
	restore := &backupv1.Restore{
		ObjectMeta: metav1.ObjectMeta{Name: "restore", Namespace: instance.Namespace},
		Spec: backupv1.RestoreSpec{
			InstanceRef: commonv1.ObjectRef{Name: instance.Name},
			DataSource: backupv1.DataSource{
				Type: backupv1.DataSourceTypeBackup,
				Backup: &backupv1.DataSourceBackup{
					BackupRef: commonv1.ObjectRef{Name: source.Name},
				},
			},
		},
	}
	withoutRestore := newTestContext(t, instance, credentials, source)
	withRestore := newTestContext(t, instance, credentials, source, restore)

	before, err := inputsHash(withoutRestore)
	require.NoError(t, err)
	after, err := inputsHash(withRestore)
	require.NoError(t, err)
	assert.NotEqual(t, before, after)
}

func TestRolloutBaselinesClusterWithoutRecord(t *testing.T) {
	// Last applied by a provider predating the gate: applied and recorded.
	applied, c := syncStandalone(t, newTestInstance("db", "ns", ""), completedCHI())

	assert.Len(t, applied, 1)
	assert.Empty(t, c.GetPendingMaintenance())
	state := rolloutState(t, c)
	require.NotNil(t, state)
	assert.NotEmpty(t, state.Data["chi.spec"])
	assert.NotEmpty(t, state.Data["chi.inputs-v4"])
}

func TestRolloutAppliesUnchangedRendering(t *testing.T) {
	instance := newTestInstance("db", "ns", "")
	applied, c := syncStandalone(t, instance, completedCHI(), recordedState(t, instance))

	assert.Len(t, applied, 1)
	assert.Empty(t, c.GetPendingMaintenance())
}

func TestRolloutHoldsProviderInitiatedChange(t *testing.T) {
	instance := newTestInstance("db", "ns", "")
	state := providerChanged(recordedState(t, instance))

	applied, c := syncStandalone(t, instance, completedCHI(), state)

	assert.Empty(t, applied, "a provider-initiated change must wait for approval")
	pending := c.GetPendingMaintenance()
	require.Len(t, pending, 1)
	assert.Equal(t, controller.MaintenanceRollingRestart, pending[0].Severity)
	release := testProvider(t).Spec.Release
	require.NotNil(t, release)
	assert.True(t, strings.HasPrefix(pending[0].ApprovalToken, "provider-"+release.Version+"-"), pending[0].ApprovalToken)
	// Nothing was applied, so the record still describes the deployed CHI.
	assert.Equal(t, state.Data["chi.spec"], rolloutState(t, c).Data["chi.spec"])
}

func TestRolloutAppliesProviderChangeWithinTolerance(t *testing.T) {
	instance := newTestInstance("db", "ns", "")
	state := providerChanged(recordedState(t, instance))
	instance.Spec.Maintenance = &oecorev1.MaintenanceSpec{AutoApproveUpTo: controller.MaintenanceRollingRestart}

	applied, c := syncStandalone(t, instance, completedCHI(), state)

	assert.Len(t, applied, 1)
	assert.Empty(t, c.GetPendingMaintenance())
	assert.NotEqual(t, state.Data["chi.spec"], rolloutState(t, c).Data["chi.spec"])
}

func TestRolloutAppliesApprovedProviderChange(t *testing.T) {
	instance := newTestInstance("db", "ns", "")
	state := providerChanged(recordedState(t, instance))
	_, held := syncStandalone(t, instance, completedCHI(), state)
	require.Len(t, held.GetPendingMaintenance(), 1)

	instance.Spec.Maintenance = &oecorev1.MaintenanceSpec{Approved: held.GetPendingMaintenance()[0].ApprovalToken}
	applied, c := syncStandalone(t, instance, completedCHI(), state)

	assert.Len(t, applied, 1)
	assert.Empty(t, c.GetPendingMaintenance())
}

func TestRolloutAppliesUserChangeImmediately(t *testing.T) {
	instance := newTestInstance("db", "ns", "")
	state := providerChanged(recordedState(t, instance))

	// The user edits the Instance: the pending provider change rides along.
	edited := newTestInstance("db", "ns", `{"configuration":"max_concurrent_queries: 200"}`)
	applied, c := syncStandalone(t, edited, completedCHI(), state)

	assert.Len(t, applied, 1)
	assert.Empty(t, c.GetPendingMaintenance())
}

func TestRolloutIgnoresMaintenanceOnlyEdits(t *testing.T) {
	instance := newTestInstance("db", "ns", "")
	state := providerChanged(recordedState(t, instance))

	// Changing only the maintenance tolerance is not a change to the cluster.
	instance.Spec.Maintenance = &oecorev1.MaintenanceSpec{AutoApproveUpTo: controller.MaintenanceNonDisruptive}
	applied, c := syncStandalone(t, instance, completedCHI(), state)

	assert.Empty(t, applied)
	assert.Len(t, c.GetPendingMaintenance(), 1)
}

// captureAppliedKinds records the Kinds of applied ClickHouse and Keeper
// installations instead of forwarding them (the fake client cannot apply
// them); everything else is applied.
func captureAppliedKinds(t *testing.T, kinds *[]string) interceptor.Funcs {
	t.Helper()
	return interceptor.Funcs{
		Apply: func(ctx context.Context, c client.WithWatch, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
			data, err := json.Marshal(obj)
			require.NoError(t, err)
			var meta struct {
				Kind string `json:"kind"`
			}
			require.NoError(t, json.Unmarshal(data, &meta))
			if meta.Kind == "ClickHouseInstallation" || meta.Kind == "ClickHouseKeeperInstallation" {
				*kinds = append(*kinds, meta.Kind)
				return nil
			}
			return c.Apply(ctx, obj, opts...)
		},
	}
}

func completedCHK() *chkv1.ClickHouseKeeperInstallation {
	chk := &chkv1.ClickHouseKeeperInstallation{ObjectMeta: controlledMeta("db-keeper")}
	chk.EnsureStatus().Status = chkv1.StatusCompleted
	return chk
}

func syncReplicated(t *testing.T, instance *oecorev1.Instance, live ...client.Object) ([]string, *controller.Context) {
	t.Helper()
	var kinds []string
	c := newInterceptedTestContext(t, captureAppliedKinds(t, &kinds), instance, withCredentials(live)...)
	if err := New().Sync(c); err != nil {
		require.True(t, controller.IsWaitError(err), "unexpected error: %v", err)
	}
	return kinds, c
}

func TestRolloutReplicatedHeldAsOneAction(t *testing.T) {
	instance := newReplicatedTestInstance("")
	_, first := syncReplicated(t, instance, completedCHK(), completedCHI())
	recorded := rolloutState(t, first)
	require.NotNil(t, recorded)
	require.NotEmpty(t, recorded.Data["chk.spec"])

	state := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{
		Name: recorded.Name, Namespace: recorded.Namespace, OwnerReferences: recorded.OwnerReferences,
	}, Data: recorded.Data}
	state = providerChanged(state)
	state.Data["chk.spec"] = []byte("rendered-by-an-earlier-provider")

	kinds, c := syncReplicated(t, instance, completedCHK(), completedCHI(), state)
	assert.Empty(t, kinds, "neither Keeper nor ClickHouse may roll before approval")
	assert.Len(t, c.GetPendingMaintenance(), 1, "Keeper and ClickHouse are one held action")

	instance.Spec.Maintenance = &oecorev1.MaintenanceSpec{Approved: c.GetPendingMaintenance()[0].ApprovalToken}
	kinds, c = syncReplicated(t, instance, completedCHK(), completedCHI(), state)
	assert.Equal(t, []string{"ClickHouseKeeperInstallation", "ClickHouseInstallation"}, kinds)
	assert.Empty(t, c.GetPendingMaintenance())
}

// A change held for approval while the operator is busy: Sync does not
// wait, so the runtime publishes the hold; once approved, the change is
// applied and nothing is held any more.
func TestRolloutHoldWhileOperatorBusy(t *testing.T) {
	instance := newTestInstance("db", "ns", "")
	state := providerChanged(recordedState(t, instance))
	rolling := completedCHI()
	rolling.EnsureStatus().Status = chiv1.StatusInProgress

	var applied []*chiv1.ClickHouseInstallation
	c := newInterceptedTestContext(t, captureCHIApply(t, &applied), instance, withCredentials([]client.Object{rolling, state})...)
	require.NoError(t, New().Sync(c))
	assert.Empty(t, applied)
	require.Len(t, c.GetPendingMaintenance(), 1)

	instance.Spec.Maintenance = &oecorev1.MaintenanceSpec{Approved: c.GetPendingMaintenance()[0].ApprovalToken}
	c = newInterceptedTestContext(t, captureCHIApply(t, &applied), instance, withCredentials([]client.Object{rolling, state})...)
	require.NoError(t, New().Sync(c))
	assert.Len(t, applied, 1)
	assert.Empty(t, c.GetPendingMaintenance())
}

func TestCleanupRemovesRolloutState(t *testing.T) {
	state := &corev1.Secret{ObjectMeta: controlledMeta(rolloutStateName("db"))}
	c := newTestContext(t, newTestInstance("db", "ns", ""), state)

	require.NoError(t, New().Cleanup(c))
	assert.Nil(t, rolloutState(t, c))
}

// prepared returns the copy of stored the runtime hands Sync: component
// versions filled in from the version bundle.
func prepared(stored *oecorev1.Instance, engineVersion string) *oecorev1.Instance {
	return withEngine(stored, func(e *oecorev1.ComponentSpec) { e.Version = engineVersion })
}

// syncPrepared runs Sync on the prepared copy of stored, with stored in the
// API, and returns the CHIs applied and the context.
func syncPrepared(t *testing.T, stored, preparedIn *oecorev1.Instance, live ...client.Object) ([]*chiv1.ClickHouseInstallation, *controller.Context) {
	t.Helper()
	var applied []*chiv1.ClickHouseInstallation
	base := newInterceptedTestContext(t, captureCHIApply(t, &applied), stored, withCredentials(live)...)
	c := controller.NewContext(context.Background(), base.Client(), preparedIn, "altinity-clickhouse")
	if err := New().Sync(c); err != nil {
		require.True(t, controller.IsWaitError(err), "unexpected error: %v", err)
	}
	return applied, c
}

// A provider release that moves a version bundle to a new patch changes the
// versions the runtime fills in, not the Instance: it must be held.
func TestRolloutHoldsBundleMovedByProvider(t *testing.T) {
	stored := withEngine(newTestInstance("db", "ns", ""), image(""))

	_, first := syncPrepared(t, stored, prepared(stored, "26.3.56.2"), completedCHI())
	recorded := rolloutState(t, first)
	require.NotNil(t, recorded)
	state := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{
		Name: recorded.Name, Namespace: recorded.Namespace, OwnerReferences: recorded.OwnerReferences,
	}, Data: recorded.Data}

	applied, c := syncPrepared(t, stored, prepared(stored, "26.8.31.2"), completedCHI(), state)
	assert.Empty(t, applied)
	assert.Len(t, c.GetPendingMaintenance(), 1)
}

// Records of the earlier format fingerprinted the prepared Instance under
// <cr>.inputs: a changed rendering is held, and approving it records the
// current format (the stale key is ignored, and dropped by server-side apply).
func TestRolloutHoldsChangeOnLegacyRecord(t *testing.T) {
	instance := newTestInstance("db", "ns", "")
	legacy := &corev1.Secret{
		ObjectMeta: controlledMeta(rolloutStateName("db")),
		Data: map[string][]byte{
			"chi.spec":   []byte("rendered-by-an-earlier-provider"),
			"chi.inputs": []byte("fingerprint-of-the-prepared-instance"),
		},
	}

	applied, c := syncStandalone(t, instance, completedCHI(), legacy)
	assert.Empty(t, applied)
	require.Len(t, c.GetPendingMaintenance(), 1)

	instance.Spec.Maintenance = &oecorev1.MaintenanceSpec{Approved: c.GetPendingMaintenance()[0].ApprovalToken}
	applied, c = syncStandalone(t, instance, completedCHI(), legacy)
	assert.Len(t, applied, 1)
	state := rolloutState(t, c)
	assert.NotEmpty(t, state.Data["chi.inputs-v4"])
}

// A record of the previous format (<cr>.instance, before credentials were
// fingerprinted) holds a changed rendering instead of applying it.
func TestRolloutHoldsChangeOnPreviousFormatRecord(t *testing.T) {
	instance := newTestInstance("db", "ns", "")
	previous := &corev1.Secret{
		ObjectMeta: controlledMeta(rolloutStateName("db")),
		Data: map[string][]byte{
			"chi.spec":     []byte("rendered-by-an-earlier-provider"),
			"chi.instance": []byte("fingerprint-without-credentials"),
		},
	}

	applied, c := syncStandalone(t, instance, completedCHI(), previous)
	assert.Empty(t, applied)
	assert.Len(t, c.GetPendingMaintenance(), 1)
}

// The applied rendering carries a task ID derived from it; the same
// rendering keeps the ID, another one gets a new ID.
func TestRolloutStampsTaskID(t *testing.T) {
	applied, _ := syncStandalone(t, newTestInstance("db", "ns", ""))
	require.Len(t, applied, 1)
	first := applied[0].Spec.TaskID.Value()
	assert.True(t, strings.HasPrefix(first, taskIDPrefix), first)

	again, _ := syncStandalone(t, newTestInstance("db", "ns", ""))
	assert.Equal(t, first, again[0].Spec.TaskID.Value())

	changed, _ := syncStandalone(t, newTestInstance("db", "ns", `{"configuration":"max_concurrent_queries: 150"}`))
	assert.NotEqual(t, first, changed[0].Spec.TaskID.Value())
}

// A cluster applied before task IDs existed keeps none until its next
// change: the reconcile a new task ID triggers may restart ClickHouse, which
// the provider must not cause on its own.
func TestRolloutStampsTaskIDOnlyWithAChange(t *testing.T) {
	instance := newTestInstance("db", "ns", "")
	state := recordedState(t, instance)

	applied, c := syncStandalone(t, instance, completedCHI(), state)
	require.Len(t, applied, 1)
	assert.Empty(t, c.GetPendingMaintenance())
	assert.Nil(t, applied[0].Spec.TaskID, "unchanged: no task ID")

	edited := newTestInstance("db", "ns", `{"configuration":"max_concurrent_queries: 150"}`)
	applied, _ = syncStandalone(t, edited, completedCHI(), recordedState(t, instance))
	require.Len(t, applied, 1)
	assert.True(t, applied[0].Spec.TaskID.HasValue(), "a user change gets one")

	// Once it has one, reapplying the same rendering keeps it.
	stamped := completedCHI()
	id := chtypes.Id(taskIDPrefix + "previous")
	stamped.Spec.TaskID = &id
	applied, _ = syncStandalone(t, instance, stamped, state)
	require.Len(t, applied, 1)
	assert.Equal(t, id.Value(), applied[0].Spec.TaskID.Value())
}

// Going back to an earlier rendering is a change like any other: with the task
// ID it had the first time, it would read as rolled out right away.
func TestRolloutStampsNewTaskIDWhenGoingBack(t *testing.T) {
	first := newTestInstance("db", "ns", "")
	second := newTestInstance("db", "ns", `{"configuration":"max_concurrent_queries: 150"}`)
	live := completedCHI()
	apply := func(instance, previous *oecorev1.Instance) string {
		applied, _ := syncStandalone(t, instance, live, recordedState(t, previous))
		require.Len(t, applied, 1)
		live = completedCHI()
		live.Spec.TaskID = applied[0].Spec.TaskID
		return applied[0].Spec.TaskID.Value()
	}

	seen := []string{apply(first, second), apply(second, first)}
	assert.NotContains(t, seen, apply(first, second))
}

func TestStatusStaysConvergedWhileOperatorRechecks(t *testing.T) {
	for name, tc := range map[string]struct {
		done   string
		change func(*operatorState)
		want   bool
	}{
		"the task it rolled out":         {"task-2", func(*operatorState) {}, true},
		"not recorded by an old release": {"", func(*operatorState) {}, true},
		"the task it aborted, again":     {noTaskDone, func(*operatorState) {}, false},
		"after another task":             {"task-1", func(*operatorState) {}, false},
		"a new task":                     {"task-2", func(s *operatorState) { s.task = "task-3" }, false},
		"no task ID to tell":             {"", func(s *operatorState) { s.task = "" }, false},
		"a host it cannot reconcile":     {"task-2", func(s *operatorState) { s.failed = 1 }, false},
	} {
		t.Run(name, func(t *testing.T) {
			s := operatorState{state: chiv1.StatusInProgress, hosts: 2, task: "task-2", completed: "task-2", completedBefore: true,
				errs: []string{"Update Service: recreate the service"}}
			tc.change(&s)
			state := &corev1.Secret{ObjectMeta: controlledMeta(rolloutStateName("db"))}
			if tc.done != "" {
				state.Data = map[string][]byte{"chi" + doneSuffix: []byte(tc.done)}
			}
			st, err := New().Status(newTestContext(t, newTestInstance("db", "ns", ""), chiIn(s), state))
			require.NoError(t, err)
			assert.Equal(t, tc.want, st.Converged, st.Message)
		})
	}
}

func TestRolloutRecordsTheTaskRolledOut(t *testing.T) {
	instance := newTestInstance("db", "ns", "")
	done := func(c *controller.Context) string { return string(rolloutState(t, c).Data["chi"+doneSuffix]) }

	applied, c := syncStandalone(t, instance)
	require.Len(t, applied, 1)
	assert.Equal(t, noTaskDone, done(c))

	state := rolloutState(t, c)
	state.ResourceVersion = ""
	task := operatorState{state: chiv1.StatusAborted, task: applied[0].Spec.TaskID.Value(), completed: applied[0].Spec.TaskID.Value()}
	_, c = syncStandalone(t, instance, chiIn(task), state.DeepCopy())
	assert.Equal(t, noTaskDone, done(c), "aborted")

	task.state = chiv1.StatusCompleted
	_, c = syncStandalone(t, instance, chiIn(task), state.DeepCopy())
	assert.Equal(t, task.task, done(c))
}

func TestRolledOut(t *testing.T) {
	id := chtypes.Id(taskIDPrefix + "abc")
	assert.True(t, rolledOut(nil, nil), "applied before task IDs: Completed is enough")
	assert.False(t, rolledOut(&id, []string{"auto-1"}), "the operator has yet to pick the change up")
	assert.True(t, rolledOut(&id, []string{string(id), "auto-1"}))
}

// Right after a change is applied the CHI still reads Completed for the
// previous rendering: it has rolled out only once the operator finished the
// applied one.
func TestInstallationRolledOutWaitsForAppliedTask(t *testing.T) {
	id := chtypes.Id(taskIDPrefix + "abc")
	chi := chiIn(completed)
	chi.Spec.TaskID = &id
	assert.False(t, chiInstallation(chi).rolledOut())

	chi.Status.TaskIDsCompleted = append([]string{string(id)}, chi.Status.TaskIDsCompleted...)
	assert.True(t, chiInstallation(chi).rolledOut())
}

func TestStatusUpdatingUntilAppliedTaskCompletes(t *testing.T) {
	id := chtypes.Id(taskIDPrefix + "abc")
	chi := chiIn(completed)
	chi.Spec.TaskID = &id
	st, err := New().Status(newTestContext(t, newTestInstance("db", "ns", ""), chi))
	require.NoError(t, err)
	assert.False(t, st.Converged)
	assert.Equal(t, "Waiting for the operator to pick up the change to ClickHouse", st.Message)
}
