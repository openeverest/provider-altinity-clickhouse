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
	"errors"
	"fmt"
	"io"
	"net/http"
	"path"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	backupv1alpha1 "github.com/openeverest/openeverest/v2/api/backup/v1alpha1"
	commonv1alpha1 "github.com/openeverest/openeverest/v2/api/common/v1alpha1"
	corev1alpha1 "github.com/openeverest/openeverest/v2/api/core/v1alpha1"
	"github.com/openeverest/openeverest/v2/provider-runtime/controller"

	"github.com/openeverest/provider-altinity-clickhouse/internal/common"
)

const (
	operationStateKey = "operation.json"

	operationPhaseCreate = "create"
	operationPhaseSchema = "schema"
	operationPhaseData   = "data"

	taskPending   = "pending"
	taskRunning   = "running"
	taskSucceeded = "succeeded"
	taskFailed    = "failed"
)

var errBackupOperationLocked = errors.New("clickhouse-backup operation is busy")

type clickhouseBackupOperation struct {
	Kind        string                 `json:"kind"`
	Phase       string                 `json:"phase"`
	BackupName  string                 `json:"backupName"`
	BasePath    string                 `json:"basePath"`
	StorageName string                 `json:"storageName"`
	Shards      []string               `json:"shards"`
	Tasks       []clickhouseBackupTask `json:"tasks,omitempty"`
	StartedAt   *metav1.Time           `json:"startedAt,omitempty"`
	CompletedAt *metav1.Time           `json:"completedAt,omitempty"`
	Error       string                 `json:"error,omitempty"`
}

type clickhouseBackupTask struct {
	Pod         string       `json:"pod"`
	Shard       string       `json:"shard"`
	Replica     string       `json:"replica"`
	Command     string       `json:"command"`
	State       string       `json:"state"`
	StartedAt   *metav1.Time `json:"startedAt,omitempty"`
	CompletedAt *metav1.Time `json:"completedAt,omitempty"`
	Error       string       `json:"error,omitempty"`
}

type clickhouseBackupActionStatus struct {
	Command string `json:"command"`
	Status  string `json:"status"`
	Start   string `json:"start,omitempty"`
	Finish  string `json:"finish,omitempty"`
	Error   string `json:"error,omitempty"`
}

// +kubebuilder:rbac:groups=backup.openeverest.io,resources=backups,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=backup.openeverest.io,resources=backups/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=backup.openeverest.io,resources=backups/finalizers,verbs=update
// +kubebuilder:rbac:groups=backup.openeverest.io,resources=backupclasses;backupstorageclasses,verbs=get;list;watch
// +kubebuilder:rbac:groups=backup.openeverest.io,resources=backupclasses/status,verbs=patch
// +kubebuilder:rbac:groups=backup.openeverest.io,resources=backupstorages,verbs=get;list;watch
// +kubebuilder:rbac:groups=backup.openeverest.io,resources=restores,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=backup.openeverest.io,resources=restores/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=backup.openeverest.io,resources=restores/finalizers,verbs=update

var (
	_ controller.BackupProvider = (*Provider)(nil)
	_ controller.BackupWatcher  = (*Provider)(nil)
	_ controller.RestoreWatcher = (*Provider)(nil)
)

func (p *Provider) SyncBackup(c *controller.Context, backup *backupv1alpha1.Backup) (controller.BackupExecutionStatus, error) {
	cm, op, err := p.ensureOperationState(c, backup, "backup")
	if err != nil {
		return controller.BackupExecutionStatus{}, err
	}
	ref := configMapRef(cm.Name)
	if op.CompletedAt != nil {
		return finishedBackup(op, ref), nil
	}
	if err := validateRegisteredStorage(c.Instance(), backup.Spec.StorageRef.Name); err != nil {
		return controller.BackupExecutionStatus{OperatorBackupRef: ref, State: backupv1alpha1.BackupStatePending, Message: err.Error()}, nil
	}
	if pending, err := pendingBackupStorage(c, backup.Spec.StorageRef.Name); err != nil {
		return controller.BackupExecutionStatus{}, err
	} else if pending != "" {
		return controller.BackupExecutionStatus{
			OperatorBackupRef: ref, State: backupv1alpha1.BackupStatePending, Message: pending,
		}, nil
	}
	if backup.Status.Path == "" {
		return controller.BackupExecutionStatus{OperatorBackupRef: ref, State: backupv1alpha1.BackupStatePending, Message: "Waiting for the backup path"}, nil
	}
	pods, err := backupPods(c)
	if err != nil {
		return controller.BackupExecutionStatus{}, err
	}
	leaders, err := firstReplicaPerShard(pods, layout(c).shards)
	if err != nil {
		return controller.BackupExecutionStatus{OperatorBackupRef: ref, State: backupv1alpha1.BackupStatePending, Message: err.Error()}, nil
	}
	if len(op.Tasks) == 0 {
		if err := p.validateReplicaTables(c, pods, leaders); err != nil {
			now := metav1.Now()
			op.Error, op.CompletedAt = err.Error(), &now
			if err := saveOperationState(c, cm, op); err != nil {
				return controller.BackupExecutionStatus{}, err
			}
			return finishedBackup(op, ref), nil
		}
		op.BackupName = engineBackupName(backup)
		op.BasePath = backup.Status.Path
		op.StorageName = backup.Spec.StorageRef.Name
		op.Phase = operationPhaseCreate
		op.Shards = shardNames(leaders)
		now := metav1.Now()
		op.StartedAt = &now
		op.Tasks = makeCreateTasks(leaders, op.BackupName, backup.Status.Path)
	}
	if err := p.advanceOperation(c, cm, op, pods); err != nil {
		return controller.BackupExecutionStatus{}, err
	}
	return backupStatus(op, ref), nil
}

func (p *Provider) SyncRestore(c *controller.Context, restore *backupv1alpha1.Restore) (controller.RestoreExecutionStatus, error) {
	cm, op, err := p.ensureOperationState(c, restore, "restore")
	if err != nil {
		return controller.RestoreExecutionStatus{}, err
	}
	ref := configMapRef(cm.Name)
	if op.CompletedAt != nil {
		return finishedRestore(op, ref), nil
	}

	source, err := restoreSourceBackup(c, restore)
	if err != nil {
		return controller.RestoreExecutionStatus{}, err
	}
	if source == nil {
		return controller.RestoreExecutionStatus{OperatorRestoreRef: ref, State: backupv1alpha1.RestoreStatePending, Message: "Waiting for the source Backup"}, nil
	}
	if source.Status.State != backupv1alpha1.BackupStateSucceeded {
		return controller.RestoreExecutionStatus{OperatorRestoreRef: ref, State: backupv1alpha1.RestoreStatePending, Message: fmt.Sprintf("Waiting for Backup %q to succeed", source.Name)}, nil
	}
	if err := validateRegisteredStorage(c.Instance(), source.Spec.StorageRef.Name); err != nil {
		return controller.RestoreExecutionStatus{OperatorRestoreRef: ref, State: backupv1alpha1.RestoreStatePending, Message: err.Error()}, nil
	}
	if pending, err := pendingBackupStorage(c, source.Spec.StorageRef.Name); err != nil {
		return controller.RestoreExecutionStatus{}, err
	} else if pending != "" {
		return controller.RestoreExecutionStatus{
			OperatorRestoreRef: ref, State: backupv1alpha1.RestoreStatePending, Message: pending,
		}, nil
	}
	storage, err := c.BackupStorage(source.Spec.StorageRef.Name)
	if err != nil {
		return controller.RestoreExecutionStatus{}, err
	}
	sourceState, err := readBackupOperation(c, source)
	if err != nil {
		return controller.RestoreExecutionStatus{}, err
	}
	if sourceState == nil || sourceState.CompletedAt == nil || sourceState.Error != "" {
		return controller.RestoreExecutionStatus{OperatorRestoreRef: ref, State: backupv1alpha1.RestoreStatePending, Message: fmt.Sprintf("Waiting for Backup %q operation metadata", source.Name)}, nil
	}
	pods, err := backupPods(c)
	if err != nil {
		return controller.RestoreExecutionStatus{}, err
	}
	if len(pods) != layout(c).hosts() {
		return controller.RestoreExecutionStatus{
			OperatorRestoreRef: ref,
			State:              backupv1alpha1.RestoreStatePending,
			Message: fmt.Sprintf("Waiting for clickhouse-backup: %d of %d replicas are ready",
				len(pods), layout(c).hosts()),
		}, nil
	}
	leaders, err := firstReplicaPerShard(pods, layout(c).shards)
	if err != nil {
		return controller.RestoreExecutionStatus{OperatorRestoreRef: ref, State: backupv1alpha1.RestoreStatePending, Message: err.Error()}, nil
	}
	if len(sourceState.Shards) != layout(c).shards {
		return controller.RestoreExecutionStatus{
			OperatorRestoreRef: ref,
			State:              backupv1alpha1.RestoreStateFailed,
			Message: fmt.Sprintf("Backup has %d shards but target has %d; restore requires the same shard count",
				len(sourceState.Shards), layout(c).shards),
		}, nil
	}
	if len(op.Tasks) == 0 && op.Phase == "" {
		op.BackupName = sourceState.BackupName
		if op.BackupName == "" {
			op.BackupName = engineBackupName(source)
		}
		op.BasePath = c.BackupLocation(source, storage)
		op.StorageName = source.Spec.StorageRef.Name
		op.Phase = operationPhaseSchema
		op.Shards = slices.Clone(sourceState.Shards)
		now := metav1.Now()
		op.StartedAt = &now
		op.Tasks = makeSchemaRestoreTasks(pods, op.BackupName, op.BasePath)
	}
	for phaseDone(op) && op.Phase == operationPhaseSchema {
		op.Phase = operationPhaseData
		op.Tasks = makeDataRestoreTasks(leaders, op.BackupName, op.BasePath)
	}
	if err := p.advanceOperation(c, cm, op, pods); err != nil {
		return controller.RestoreExecutionStatus{}, err
	}
	return restoreStatus(op, ref), nil
}

func (p *Provider) CleanupBackup(c *controller.Context, backup *backupv1alpha1.Backup) (bool, error) {
	cm, op, err := loadOperationState(c, backup)
	if err != nil || cm == nil {
		return err == nil, err
	}
	if c.ShouldRetainBackupData(backup) {
		return deleteOperationState(c, cm)
	}
	if len(op.Tasks) == 0 || len(op.Shards) == 0 {
		return deleteOperationState(c, cm)
	}
	pods, err := backupPods(c)
	if err != nil {
		return false, err
	}
	leaders, err := firstReplicaPerShard(pods, len(op.Shards))
	if err != nil {
		return false, nil
	}
	for _, pod := range leaders {
		shard := pod.Labels[common.LabelCHIShard]
		command := fmt.Sprintf("delete --env=S3_PATH=%s remote %s",
			quoteCommandValue(path.Join(op.BasePath, "shards", shard)), op.BackupName)
		response, requestErr := p.postAction(c, pod, command)
		if errors.Is(requestErr, errBackupOperationLocked) {
			return false, nil
		}
		if requestErr != nil && strings.Contains(requestErr.Error(), "not found") {
			continue
		}
		if requestErr != nil {
			return false, fmt.Errorf("delete remote backup from pod %q: %w", pod.Name, requestErr)
		}
		if !slices.ContainsFunc(response, func(row clickhouseBackupActionResult) bool { return row.Status == "success" }) {
			return false, fmt.Errorf("delete remote backup from pod %q was not acknowledged", pod.Name)
		}
	}
	return deleteOperationState(c, cm)
}

func (p *Provider) CleanupRestore(c *controller.Context, restore *backupv1alpha1.Restore) (bool, error) {
	cm, _, err := loadOperationState(c, restore)
	if err != nil || cm == nil {
		return err == nil, err
	}
	return deleteOperationState(c, cm)
}

func (p *Provider) BackupWatches() []controller.WatchConfig {
	return []controller.WatchConfig{controller.WatchOwned(&corev1.ConfigMap{})}
}

func (p *Provider) RestoreWatches() []controller.WatchConfig {
	return []controller.WatchConfig{controller.WatchOwned(&corev1.ConfigMap{})}
}

func (p *Provider) ensureOperationState(c *controller.Context, owner client.Object, kind string) (*corev1.ConfigMap, *clickhouseBackupOperation, error) {
	cm, op, err := loadOperationState(c, owner)
	if err != nil || cm != nil {
		return cm, op, err
	}
	cm = &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{
		Name: operationStateName(owner.GetName(), kind), Namespace: owner.GetNamespace(),
	}}
	if err := controllerutil.SetControllerReference(owner, cm, c.Client().Scheme()); err != nil {
		return nil, nil, fmt.Errorf("set operation state owner: %w", err)
	}
	op = &clickhouseBackupOperation{Kind: kind}
	if err := writeOperationState(cm, op); err != nil {
		return nil, nil, err
	}
	if err := c.Client().Create(c.Context(), cm); err != nil {
		return nil, nil, fmt.Errorf("create operation state: %w", err)
	}
	return cm, op, nil
}

func loadOperationState(c *controller.Context, owner client.Object) (*corev1.ConfigMap, *clickhouseBackupOperation, error) {
	kind := strings.ToLower(owner.GetObjectKind().GroupVersionKind().Kind)
	if kind == "" {
		switch owner.(type) {
		case *backupv1alpha1.Backup:
			kind = "backup"
		case *backupv1alpha1.Restore:
			kind = "restore"
		}
	}
	cm := &corev1.ConfigMap{}
	if err := c.Get(cm, operationStateName(owner.GetName(), kind)); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil, nil
		}
		return nil, nil, fmt.Errorf("get operation state: %w", err)
	}
	op := &clickhouseBackupOperation{}
	if err := json.Unmarshal([]byte(cm.Data[operationStateKey]), op); err != nil {
		return nil, nil, fmt.Errorf("decode operation state %q: %w", cm.Name, err)
	}
	return cm, op, nil
}

func readBackupOperation(c *controller.Context, backup *backupv1alpha1.Backup) (*clickhouseBackupOperation, error) {
	_, op, err := loadOperationState(c, backup)
	return op, err
}

func saveOperationState(c *controller.Context, cm *corev1.ConfigMap, op *clickhouseBackupOperation) error {
	if err := writeOperationState(cm, op); err != nil {
		return err
	}
	if err := c.Client().Update(c.Context(), cm); err != nil {
		return fmt.Errorf("update operation state: %w", err)
	}
	return nil
}

func writeOperationState(cm *corev1.ConfigMap, op *clickhouseBackupOperation) error {
	data, err := json.Marshal(op)
	if err != nil {
		return fmt.Errorf("encode operation state: %w", err)
	}
	if cm.Data == nil {
		cm.Data = map[string]string{}
	}
	cm.Data[operationStateKey] = string(data)
	return nil
}

func deleteOperationState(c *controller.Context, cm *corev1.ConfigMap) (bool, error) {
	if err := c.Client().Delete(c.Context(), cm); client.IgnoreNotFound(err) != nil {
		return false, fmt.Errorf("delete operation state: %w", err)
	}
	return true, nil
}

func operationStateName(owner, kind string) string {
	suffix := "-" + kind + "-state"
	if len(owner)+len(suffix) <= 253 {
		return owner + suffix
	}
	sum := sha256.Sum256([]byte(owner))
	return owner[:253-len(suffix)-9] + "-" + hex.EncodeToString(sum[:4]) + suffix
}

func configMapRef(name string) *commonv1alpha1.TypedObjectRef {
	return &commonv1alpha1.TypedObjectRef{Kind: "ConfigMap", Name: name}
}

func validateRegisteredStorage(instance *corev1alpha1.Instance, name string) error {
	if instance.Spec.Backup == nil || !instance.Spec.Backup.Enabled {
		return fmt.Errorf("backups are not enabled on Instance %q", instance.Name)
	}
	for _, storage := range instance.Spec.Backup.Storages {
		if storage.StorageRef.Name == name {
			return nil
		}
	}
	return fmt.Errorf("BackupStorage %q is not registered on Instance %q", name, instance.Name)
}

func pendingBackupStorage(c *controller.Context, name string) (string, error) {
	storages, err := c.BackupStorages()
	if err != nil {
		return "", err
	}
	for _, storage := range storages {
		if storage.Name() != name {
			continue
		}
		if storage.Apply() {
			return "", nil
		}
		return fmt.Sprintf("BackupStorage %q is not ready: %s: %s", name, storage.Reason, storage.Message), nil
	}
	return fmt.Sprintf("BackupStorage %q is not registered", name), nil
}

func engineBackupName(backup *backupv1alpha1.Backup) string {
	if backup.UID == "" {
		return backup.Name
	}
	sum := sha256.Sum256([]byte(backup.UID))
	return backup.Name + "-" + hex.EncodeToString(sum[:5])
}

func restoreSourceBackup(c *controller.Context, restore *backupv1alpha1.Restore) (*backupv1alpha1.Backup, error) {
	if restore.Spec.DataSource.Type != backupv1alpha1.DataSourceTypeBackup ||
		restore.Spec.DataSource.Backup == nil {
		return nil, fmt.Errorf("only Backup data sources are supported")
	}
	backup := &backupv1alpha1.Backup{}
	err := c.Get(backup, restore.Spec.DataSource.Backup.BackupRef.Name)
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get source Backup: %w", err)
	}
	return backup, nil
}

func backupPods(c *controller.Context) ([]corev1.Pod, error) {
	pods := &corev1.PodList{}
	if err := c.List(pods, client.MatchingLabels{common.LabelCHIName: c.Name()}); err != nil {
		return nil, fmt.Errorf("list ClickHouse pods: %w", err)
	}
	out := slices.DeleteFunc(pods.Items, func(pod corev1.Pod) bool {
		return !podReady(pod) || !containerReady(pod, common.ContainerBackup)
	})
	slices.SortFunc(out, func(a, b corev1.Pod) int {
		if v := strings.Compare(a.Labels[common.LabelCHIShard], b.Labels[common.LabelCHIShard]); v != 0 {
			return v
		}
		return strings.Compare(a.Labels[common.LabelCHIReplica], b.Labels[common.LabelCHIReplica])
	})
	return out, nil
}

func containerReady(pod corev1.Pod, name string) bool {
	for _, status := range pod.Status.ContainerStatuses {
		if status.Name == name && status.Ready {
			return true
		}
	}
	return false
}

func firstReplicaPerShard(pods []corev1.Pod, want int) ([]corev1.Pod, error) {
	groups := map[string][]corev1.Pod{}
	for _, pod := range pods {
		shard := pod.Labels[common.LabelCHIShard]
		groups[shard] = append(groups[shard], pod)
	}
	leaders := make([]corev1.Pod, 0, want)
	for shard, group := range groups {
		slices.SortFunc(group, func(a, b corev1.Pod) int {
			return strings.Compare(a.Labels[common.LabelCHIReplica], b.Labels[common.LabelCHIReplica])
		})
		if shard == "" || len(group) == 0 {
			continue
		}
		leaders = append(leaders, group[0])
	}
	slices.SortFunc(leaders, func(a, b corev1.Pod) int {
		return strings.Compare(a.Labels[common.LabelCHIShard], b.Labels[common.LabelCHIShard])
	})
	if len(leaders) != want {
		return nil, fmt.Errorf("waiting for clickhouse-backup: have one ready replica on %d of %d shards", len(leaders), want)
	}
	return leaders, nil
}

func (p *Provider) validateReplicaTables(c *controller.Context, pods, leaders []corev1.Pod) error {
	leaderNames := make(map[string]bool, len(leaders))
	for _, pod := range leaders {
		leaderNames[pod.Name] = true
	}
	for _, pod := range pods {
		if leaderNames[pod.Name] {
			continue
		}
		tables, err := p.getTables(c, pod)
		if err != nil {
			return fmt.Errorf("inspect replica %q before backup: %w", pod.Name, err)
		}
		for _, table := range tables {
			if locallyStoredTable(table) {
				return fmt.Errorf("replica %q has local table %s.%s (%s); use a replicated table engine so every shard has a canonical replica",
					pod.Name, table.Database, table.Name, table.Engine)
			}
		}
	}
	return nil
}

type clickhouseBackupTable struct {
	Database string
	Name     string
	Engine   string
}

func locallyStoredTable(table clickhouseBackupTable) bool {
	engine := strings.ToLower(table.Engine)
	return (strings.HasSuffix(engine, "mergetree") && !strings.HasPrefix(engine, "replicated")) ||
		engine == "log" || engine == "tinylog" || engine == "stripelog" ||
		engine == "set" || engine == "join" || engine == "embeddedrocksdb" || engine == "keepermap"
}

func shardNames(pods []corev1.Pod) []string {
	out := make([]string, 0, len(pods))
	for _, pod := range pods {
		out = append(out, pod.Labels[common.LabelCHIShard])
	}
	return out
}

func makeCreateTasks(pods []corev1.Pod, backupName, basePath string) []clickhouseBackupTask {
	return makeTasks(pods, func(pod corev1.Pod) string {
		return fmt.Sprintf("create_remote --delete-source --env=S3_PATH=%s %s",
			quoteCommandValue(path.Join(basePath, "shards", pod.Labels[common.LabelCHIShard])), backupName)
	})
}

func makeSchemaRestoreTasks(pods []corev1.Pod, backupName, basePath string) []clickhouseBackupTask {
	return makeTasks(pods, func(pod corev1.Pod) string {
		return fmt.Sprintf("restore_remote --rm --schema --env=S3_PATH=%s %s",
			quoteCommandValue(path.Join(basePath, "shards", pod.Labels[common.LabelCHIShard])), backupName)
	})
}

func makeDataRestoreTasks(pods []corev1.Pod, backupName, basePath string) []clickhouseBackupTask {
	return makeTasks(pods, func(pod corev1.Pod) string {
		return fmt.Sprintf("restore_remote --rm --env=S3_PATH=%s %s",
			quoteCommandValue(path.Join(basePath, "shards", pod.Labels[common.LabelCHIShard])), backupName)
	})
}

func makeTasks(pods []corev1.Pod, command func(corev1.Pod) string) []clickhouseBackupTask {
	tasks := make([]clickhouseBackupTask, 0, len(pods))
	for _, pod := range pods {
		tasks = append(tasks, clickhouseBackupTask{
			Pod: pod.Name, Shard: pod.Labels[common.LabelCHIShard],
			Replica: pod.Labels[common.LabelCHIReplica], Command: command(pod), State: taskPending,
		})
	}
	return tasks
}

func (p *Provider) advanceOperation(c *controller.Context, cm *corev1.ConfigMap, op *clickhouseBackupOperation, pods []corev1.Pod) error {
	byName := make(map[string]corev1.Pod, len(pods))
	for _, pod := range pods {
		byName[pod.Name] = pod
	}
	for i := range op.Tasks {
		task := &op.Tasks[i]
		if task.State == taskSucceeded || task.State == taskFailed {
			continue
		}
		pod, ok := byName[task.Pod]
		if !ok {
			task.State = taskPending
			continue
		}
		statuses, err := p.getActionStatus(c, pod)
		if err != nil {
			return fmt.Errorf("read clickhouse-backup status from pod %q: %w", pod.Name, err)
		}
		current, found := statusForCommand(statuses, task.Command)
		switch {
		case found && current.Status == "success":
			now := metav1.Now()
			task.State, task.CompletedAt = taskSucceeded, &now
		case found && current.Status == "error":
			now := metav1.Now()
			task.State, task.CompletedAt, task.Error = taskFailed, &now, current.Error
		case found && current.Status == "cancel":
			now := metav1.Now()
			task.State, task.CompletedAt, task.Error = taskFailed, &now, "clickhouse-backup operation was canceled"
		case found:
			task.State = taskRunning
		default:
			response, err := p.postAction(c, pod, task.Command)
			if errors.Is(err, errBackupOperationLocked) {
				task.State = taskRunning
				continue
			}
			if err != nil {
				return fmt.Errorf("start clickhouse-backup operation on pod %q: %w", pod.Name, err)
			}
			if !slices.ContainsFunc(response, func(row clickhouseBackupActionResult) bool {
				return row.Status == "acknowledged" && row.Operation == task.Command
			}) {
				return fmt.Errorf("clickhouse-backup on pod %q did not acknowledge %q", pod.Name, task.Command)
			}
			now := metav1.Now()
			task.State, task.StartedAt = taskRunning, &now
		}
	}
	if (phaseDone(op) && (op.Phase == operationPhaseCreate || op.Phase == operationPhaseData)) || phaseFailed(op) {
		now := metav1.Now()
		op.CompletedAt = &now
	}
	return saveOperationState(c, cm, op)
}

func phaseDone(op *clickhouseBackupOperation) bool {
	return len(op.Tasks) > 0 && !slices.ContainsFunc(op.Tasks, func(task clickhouseBackupTask) bool {
		return task.State != taskSucceeded
	})
}

func phaseFailed(op *clickhouseBackupOperation) bool {
	return slices.ContainsFunc(op.Tasks, func(task clickhouseBackupTask) bool {
		return task.State == taskFailed
	})
}

func statusForCommand(statuses []clickhouseBackupActionStatus, command string) (clickhouseBackupActionStatus, bool) {
	for _, status := range statuses {
		if status.Command == command {
			return status, true
		}
	}
	return clickhouseBackupActionStatus{}, false
}

type clickhouseBackupActionResult struct {
	Status    string `json:"status"`
	Operation string `json:"operation"`
}

func (p *Provider) postAction(c *controller.Context, pod corev1.Pod, command string) ([]clickhouseBackupActionResult, error) {
	creds, err := operationCredentials(c)
	if err != nil {
		return nil, err
	}
	body, err := json.Marshal(clickhouseBackupActionRequest{Command: command})
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(c.Context(), http.MethodPost, p.endpoint(pod)+"/backup/actions", strings.NewReader(string(body)))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.SetBasicAuth(creds.username, creds.password)
	response, err := p.client().Do(req)
	if err != nil {
		return nil, err
	}
	return decodeActionResponse(response)
}

type clickhouseBackupActionRequest struct {
	Command string `json:"command"`
}

func (p *Provider) getTables(c *controller.Context, pod corev1.Pod) ([]clickhouseBackupTable, error) {
	creds, err := operationCredentials(c)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(c.Context(), http.MethodGet, p.endpoint(pod)+"/backup/tables", nil)
	if err != nil {
		return nil, err
	}
	req.SetBasicAuth(creds.username, creds.password)
	response, err := p.client().Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		data, _ := io.ReadAll(response.Body)
		return nil, fmt.Errorf("tables endpoint returned %s: %s", response.Status, strings.TrimSpace(string(data)))
	}
	decoder := json.NewDecoder(response.Body)
	var tables []clickhouseBackupTable
	for {
		var table clickhouseBackupTable
		if err := decoder.Decode(&table); err == io.EOF {
			break
		} else if err != nil {
			return nil, fmt.Errorf("decode tables response: %w", err)
		}
		tables = append(tables, table)
	}
	return tables, nil
}

func (p *Provider) getActionStatus(c *controller.Context, pod corev1.Pod) ([]clickhouseBackupActionStatus, error) {
	creds, err := operationCredentials(c)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(c.Context(), http.MethodGet, p.endpoint(pod)+"/backup/status", nil)
	if err != nil {
		return nil, err
	}
	req.SetBasicAuth(creds.username, creds.password)
	response, err := p.client().Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		data, _ := io.ReadAll(response.Body)
		return nil, fmt.Errorf("status endpoint returned %s: %s", response.Status, strings.TrimSpace(string(data)))
	}
	decoder := json.NewDecoder(response.Body)
	var statuses []clickhouseBackupActionStatus
	for {
		var status clickhouseBackupActionStatus
		if err := decoder.Decode(&status); err == io.EOF {
			break
		} else if err != nil {
			return nil, fmt.Errorf("decode status response: %w", err)
		}
		statuses = append(statuses, status)
	}
	return statuses, nil
}

func decodeActionResponse(response *http.Response) ([]clickhouseBackupActionResult, error) {
	defer func() { _ = response.Body.Close() }()
	data, err := io.ReadAll(response.Body)
	if err != nil {
		return nil, err
	}
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		message := strings.TrimSpace(string(data))
		if response.StatusCode == http.StatusLocked || strings.Contains(message, "another operation is currently running") {
			return nil, errBackupOperationLocked
		}
		return nil, fmt.Errorf("action endpoint returned %s: %s", response.Status, message)
	}
	decoder := json.NewDecoder(strings.NewReader(string(data)))
	var out []clickhouseBackupActionResult
	for {
		var row clickhouseBackupActionResult
		if err := decoder.Decode(&row); err == io.EOF {
			break
		} else if err != nil {
			return nil, fmt.Errorf("decode action response: %w", err)
		}
		out = append(out, row)
	}
	return out, nil
}

type backupCredentials struct{ username, password string }

func operationCredentials(c *controller.Context) (backupCredentials, error) {
	secret := &corev1.Secret{}
	if err := c.Get(secret, credentialsSecretName(c.Name())); err != nil {
		return backupCredentials{}, fmt.Errorf("get ClickHouse credentials: %w", err)
	}
	creds := backupCredentials{
		username: string(secret.Data[common.CredentialsKeyUsername]),
		password: string(secret.Data[common.CredentialsKeyPassword]),
	}
	if creds.username == "" || creds.password == "" {
		return backupCredentials{}, fmt.Errorf("ClickHouse credentials are incomplete")
	}
	return creds, nil
}

func (p *Provider) client() *http.Client {
	if p.backupClient != nil {
		return p.backupClient
	}
	return http.DefaultClient
}

func quoteCommandValue(value string) string {
	return `"` + strings.NewReplacer(`\`, `\\`, `"`, `\"`).Replace(value) + `"`
}

func (p *Provider) endpoint(pod corev1.Pod) string {
	if p.backupEndpoint != nil {
		return p.backupEndpoint(&pod)
	}
	return fmt.Sprintf("http://%s:%d", pod.Status.PodIP, common.BackupAPIPort)
}

func finishedBackup(op *clickhouseBackupOperation, ref *commonv1alpha1.TypedObjectRef) controller.BackupExecutionStatus {
	exec := controller.BackupExecutionStatus{OperatorBackupRef: ref, StartedAt: op.StartedAt, CompletedAt: op.CompletedAt}
	if op.Error != "" || phaseFailed(op) {
		exec.State, exec.Message = backupv1alpha1.BackupStateFailed, operationError(op)
	} else {
		exec.State = backupv1alpha1.BackupStateSucceeded
	}
	return exec
}

func backupStatus(op *clickhouseBackupOperation, ref *commonv1alpha1.TypedObjectRef) controller.BackupExecutionStatus {
	state := backupv1alpha1.BackupStateRunning
	if op.CompletedAt != nil {
		return finishedBackup(op, ref)
	}
	if op.StartedAt == nil {
		state = backupv1alpha1.BackupStatePending
	}
	return controller.BackupExecutionStatus{OperatorBackupRef: ref, State: state, StartedAt: op.StartedAt}
}

func finishedRestore(op *clickhouseBackupOperation, ref *commonv1alpha1.TypedObjectRef) controller.RestoreExecutionStatus {
	exec := controller.RestoreExecutionStatus{OperatorRestoreRef: ref, StartedAt: op.StartedAt, CompletedAt: op.CompletedAt}
	if op.Error != "" || phaseFailed(op) {
		exec.State, exec.Message = backupv1alpha1.RestoreStateFailed, operationError(op)
	} else {
		exec.State = backupv1alpha1.RestoreStateSucceeded
	}
	return exec
}

func restoreStatus(op *clickhouseBackupOperation, ref *commonv1alpha1.TypedObjectRef) controller.RestoreExecutionStatus {
	if op.CompletedAt != nil {
		return finishedRestore(op, ref)
	}
	return controller.RestoreExecutionStatus{
		OperatorRestoreRef: ref,
		State:              backupv1alpha1.RestoreStateRunning,
		StartedAt:          op.StartedAt,
		Message:            fmt.Sprintf("Restoring ClickHouse %s phase", op.Phase),
	}
}

func operationError(op *clickhouseBackupOperation) string {
	if op.Error != "" {
		return op.Error
	}
	for _, task := range op.Tasks {
		if task.Error != "" {
			return fmt.Sprintf("pod %s: %s", task.Pod, task.Error)
		}
	}
	return "clickhouse-backup operation failed"
}
