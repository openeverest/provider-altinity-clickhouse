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
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"fmt"
	"math"
	"net/http"
	"path"
	"slices"
	"strconv"
	"strings"
	"time"

	chiv1 "github.com/altinity/clickhouse-operator/pkg/apis/clickhouse.altinity.com/v1"
	chtypes "github.com/altinity/clickhouse-operator/pkg/apis/common/types"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	awss3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	backupv1alpha1 "github.com/openeverest/openeverest/v2/api/backup/v1alpha1"
	commonv1alpha1 "github.com/openeverest/openeverest/v2/api/common/v1alpha1"
	corev1alpha1 "github.com/openeverest/openeverest/v2/api/core/v1alpha1"
	s3class "github.com/openeverest/openeverest/v2/backupstorageclasses/s3"
	"github.com/openeverest/openeverest/v2/provider-runtime/controller"

	"github.com/openeverest/provider-altinity-clickhouse/definition/backupclasses"
	"github.com/openeverest/provider-altinity-clickhouse/internal/common"
)

const (
	backupScheduleHistoryLimit int32 = 100
	backupScheduleNudgeDelay         = 15 * time.Second
)

var (
	_ controller.BackupProvider = (*Provider)(nil)
	_ controller.BackupWatcher  = (*Provider)(nil)
	_ controller.RestoreWatcher = (*Provider)(nil)
)

// +kubebuilder:rbac:groups=backup.openeverest.io,resources=backups,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=backup.openeverest.io,resources=backups/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=backup.openeverest.io,resources=backups/finalizers,verbs=update
// +kubebuilder:rbac:groups=backup.openeverest.io,resources=backupclasses;backupstorageclasses,verbs=get;list;watch
// +kubebuilder:rbac:groups=backup.openeverest.io,resources=backupclasses/status,verbs=patch
// +kubebuilder:rbac:groups=backup.openeverest.io,resources=backupstorages,verbs=get;list;watch
// +kubebuilder:rbac:groups=backup.openeverest.io,resources=restores,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=backup.openeverest.io,resources=restores/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=backup.openeverest.io,resources=restores/finalizers,verbs=update
// +kubebuilder:rbac:groups=clickhouse.altinity.com,resources=clickhousebackups;clickhousebackupschedules;clickhouserestores,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=clickhouse.altinity.com,resources=clickhousebackups/status;clickhousebackupschedules/status;clickhouserestores/status,verbs=get
// +kubebuilder:rbac:groups=clickhouse.altinity.com,resources=clickhousebackups/finalizers;clickhousebackupschedules/finalizers;clickhouserestores/finalizers,verbs=update

func (p *Provider) SyncBackup(c *controller.Context, backup *backupv1alpha1.Backup) (controller.BackupExecutionStatus, error) {
	if backup.Spec.ScheduleName != "" {
		return p.syncScheduledBackup(c, backup)
	}
	if backup.Status.Path == "" {
		return controller.BackupExecutionStatus{State: backupv1alpha1.BackupStatePending, Message: "Waiting for the backup path"}, nil
	}
	operatorBackup := &chiv1.ClickHouseBackup{ObjectMeta: metav1.ObjectMeta{
		Name: backup.Name, Namespace: backup.Namespace,
	}}
	if _, err := controllerutil.CreateOrUpdate(c.Context(), c.Client(), operatorBackup, func() error {
		if operatorBackup.ResourceVersion == "" {
			operatorBackup.Spec.ClickHouseInstallation = c.Name()
			operatorBackup.Spec.BackupName = engineBackupName(backup)
			operatorBackup.Spec.ReplicaSelection = chiv1.ReplicaSelectionFirstPerShard
		}
		return controllerutil.SetControllerReference(backup, operatorBackup, c.Client().Scheme())
	}); err != nil {
		return controller.BackupExecutionStatus{}, fmt.Errorf("create or update ClickHouseBackup: %w", err)
	}

	out := mapBackupStatus(operatorBackup.Status.OperationStatus)
	out.OperatorBackupRef = backupRef(chiv1.ClickHouseBackupCRDResourceKind, operatorBackup.Name)
	out.Size = backupSize(operatorBackup.Status.Backups)
	return out, nil
}

func (p *Provider) syncScheduledBackup(c *controller.Context, backup *backupv1alpha1.Backup) (controller.BackupExecutionStatus, error) {
	schedule := &chiv1.ClickHouseBackupSchedule{}
	name := backupScheduleResourceName(c.Name(), backup.Spec.ScheduleName)
	if err := c.Get(schedule, name); err != nil {
		if apierrors.IsNotFound(err) {
			return controller.BackupExecutionStatus{
				State: backupv1alpha1.BackupStatePending, Message: fmt.Sprintf("Waiting for ClickHouseBackupSchedule %q", name),
			}, nil
		}
		return controller.BackupExecutionStatus{}, fmt.Errorf("get ClickHouseBackupSchedule %q: %w", name, err)
	}
	run, found := scheduledRun(schedule, backup.Name)
	out := controller.BackupExecutionStatus{
		OperatorBackupRef: backupRef(chiv1.ClickHouseBackupScheduleCRDResourceKind, schedule.Name),
	}
	if !found {
		out.State = backupv1alpha1.BackupStatePending
		out.Message = fmt.Sprintf("Waiting for schedule %q to report backup %q", name, backup.Name)
		return out, nil
	}
	out.StartedAt = backupCompletedAt(run.StartTime)
	out.CompletedAt = backupCompletedAt(run.CompletionTime)
	switch run.Phase {
	case chiv1.OperationPhaseCompleted:
		out.State = backupv1alpha1.BackupStateSucceeded
	case chiv1.OperationPhaseFailed, chiv1.OperationPhaseAborted:
		out.State = backupv1alpha1.BackupStateFailed
		out.Message = operationMessage(run.Reason, run.Message)
	case chiv1.OperationPhaseRunning:
		out.State = backupv1alpha1.BackupStateRunning
		out.Message = operationMessage(run.Reason, run.Message)
	default:
		out.State = backupv1alpha1.BackupStatePending
		out.Message = operationMessage(run.Reason, run.Message)
	}
	return out, nil
}

func (p *Provider) SyncRestore(c *controller.Context, restore *backupv1alpha1.Restore) (controller.RestoreExecutionStatus, error) {
	source, err := restoreSourceBackup(c, restore)
	if err != nil {
		return controller.RestoreExecutionStatus{}, err
	}
	if source == nil {
		return controller.RestoreExecutionStatus{
			State: backupv1alpha1.RestoreStatePending, Message: "Waiting for the source Backup",
		}, nil
	}
	switch source.Status.State {
	case backupv1alpha1.BackupStateFailed, backupv1alpha1.BackupStateError:
		return controller.RestoreExecutionStatus{
			State: backupv1alpha1.RestoreStateFailed, Message: fmt.Sprintf("Source Backup %q failed", source.Name),
		}, nil
	case backupv1alpha1.BackupStateSucceeded:
	default:
		return controller.RestoreExecutionStatus{
			State: backupv1alpha1.RestoreStatePending, Message: fmt.Sprintf("Waiting for Backup %q to succeed", source.Name),
		}, nil
	}

	desired, err := desiredBackupStorageConfig(c)
	if err != nil {
		return controller.RestoreExecutionStatus{}, err
	}
	if desired == nil || desired.Restore == nil || desired.Restore.Name != restore.Name {
		return controller.RestoreExecutionStatus{
			State: backupv1alpha1.RestoreStatePending, Message: "Waiting for the target backup storage path",
		}, nil
	}
	chi := &chiv1.ClickHouseInstallation{}
	if err := c.Get(chi, c.Name()); err != nil {
		if apierrors.IsNotFound(err) {
			return controller.RestoreExecutionStatus{
				State: backupv1alpha1.RestoreStatePending, Message: "Waiting for ClickHouseInstallation",
			}, nil
		}
		return controller.RestoreExecutionStatus{}, fmt.Errorf("get ClickHouseInstallation: %w", err)
	}
	if chi.Spec.Backup == nil || chi.Spec.Backup.GetStorageConfigSecretName() != desired.SecretName ||
		!chiInstallation(chi).rolledOut() {
		return controller.RestoreExecutionStatus{
			State: backupv1alpha1.RestoreStatePending, Message: "Waiting for the ClickHouse backup sidecars to use the source path",
		}, nil
	}
	applied, err := backupStorageConfigApplied(c, desired)
	if err != nil {
		return controller.RestoreExecutionStatus{}, err
	}
	if !applied {
		return controller.RestoreExecutionStatus{
			State: backupv1alpha1.RestoreStatePending, Message: "Waiting for the ClickHouse backup sidecars to load the source path",
		}, nil
	}

	backupName := source.Name
	if source.Spec.ScheduleName == "" {
		backupName = engineBackupName(source)
	}
	operatorRestore := &chiv1.ClickHouseRestore{ObjectMeta: metav1.ObjectMeta{
		Name: restore.Name, Namespace: restore.Namespace,
	}}
	if _, err := controllerutil.CreateOrUpdate(c.Context(), c.Client(), operatorRestore, func() error {
		if operatorRestore.ResourceVersion == "" {
			operatorRestore.Spec.ClickHouseInstallation = c.Name()
			operatorRestore.Spec.BackupName = backupName
			operatorRestore.Spec.Overwrite = chtypes.NewStringBool(true)
			operatorRestore.Spec.RBAC = chtypes.NewStringBool(true)
			if ref := source.Spec.Origin.InstanceRef; ref != nil && ref.Name != c.Name() {
				operatorRestore.Spec.SourceInstallation = ref.Name
			}
		}
		return controllerutil.SetControllerReference(restore, operatorRestore, c.Client().Scheme())
	}); err != nil {
		return controller.RestoreExecutionStatus{}, fmt.Errorf("create or update ClickHouseRestore: %w", err)
	}

	out := mapRestoreStatus(operatorRestore.Status.OperationStatus)
	out.OperatorRestoreRef = backupRef(chiv1.ClickHouseRestoreCRDResourceKind, operatorRestore.Name)
	return out, nil
}

func (p *Provider) CleanupBackup(c *controller.Context, backup *backupv1alpha1.Backup) (bool, error) {
	if backup.Spec.ScheduleName != "" {
		if err := markScheduledBackupDeleted(c, backup); err != nil {
			return false, err
		}
		if c.ShouldRetainBackupData(backup) {
			return true, nil
		}
		return p.deleteRemoteBackup(c, backup, backup.Name)
	}
	operatorBackup := &chiv1.ClickHouseBackup{}
	if err := c.Get(operatorBackup, backup.Name); err != nil {
		if apierrors.IsNotFound(err) {
			return true, nil
		}
		return false, fmt.Errorf("get ClickHouseBackup for cleanup: %w", err)
	}
	if c.ShouldRetainBackupData(backup) {
		return deleteOperatorObject(c, operatorBackup)
	}
	deleted, err := p.deleteRemoteBackup(c, backup, engineBackupName(backup))
	if err != nil || !deleted {
		return false, err
	}
	return deleteOperatorObject(c, operatorBackup)
}

func (p *Provider) CleanupRestore(c *controller.Context, restore *backupv1alpha1.Restore) (bool, error) {
	operatorRestore := &chiv1.ClickHouseRestore{}
	if err := c.Get(operatorRestore, restore.Name); err != nil {
		if apierrors.IsNotFound(err) {
			return true, nil
		}
		return false, fmt.Errorf("get ClickHouseRestore for cleanup: %w", err)
	}
	return deleteOperatorObject(c, operatorRestore)
}

func deleteOperatorObject(c *controller.Context, obj client.Object) (bool, error) {
	if obj.GetDeletionTimestamp().IsZero() {
		if err := c.Delete(obj); err != nil {
			return false, fmt.Errorf("delete %T %q: %w", obj, obj.GetName(), err)
		}
	}
	return false, nil
}

func syncBackupSchedules(c *controller.Context) error {
	spec := c.Instance().Spec.Backup
	if spec == nil || !spec.Enabled {
		return removeStaleBackupSchedules(c, nil)
	}
	chi := &chiv1.ClickHouseInstallation{}
	if err := c.Get(chi, c.Name()); err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
		return fmt.Errorf("get ClickHouseInstallation for backup schedules: %w", err)
	}
	if !chiInstallation(chi).rolledOut() {
		return nil
	}
	storages, err := c.BackupStorages()
	if err != nil {
		return err
	}
	if len(storages) != 1 {
		return &controller.BackupConfigError{
			Reason:  "BackupStorageInvalid",
			Message: fmt.Sprintf("clickhouse-backup needs exactly one registered BackupStorage, got %d", len(storages)),
		}
	}
	resolved := storages[0]
	if !resolved.Apply() {
		return nil
	}
	desired := make(map[string]bool)
	var pendingNudge bool
	for i := range resolved.Entry.Schedules {
		oeSchedule := &resolved.Entry.Schedules[i]
		name := backupScheduleResourceName(c.Name(), oeSchedule.Name)
		desired[name] = true
		period, scheduleTime, day, err := translateBackupSchedule(oeSchedule.Cron)
		if err != nil {
			return &controller.BackupConfigError{
				Reason:  "ScheduleUnsupported",
				Message: fmt.Sprintf("schedule %q: %v", oeSchedule.Name, err),
			}
		}
		keep, err := scheduleKeep(oeSchedule.Retention)
		if err != nil {
			return &controller.BackupConfigError{
				Reason:  "RetentionTypeUnsupported",
				Message: fmt.Sprintf("schedule %q: %v", oeSchedule.Name, err),
			}
		}
		operatorSchedule := &chiv1.ClickHouseBackupSchedule{ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: c.Namespace(),
		}}
		if _, err := controllerutil.CreateOrUpdate(c.Context(), c.Client(), operatorSchedule, func() error {
			existing := operatorSchedule.ResourceVersion != ""
			operatorSchedule.Labels = mergeStringMap(operatorSchedule.Labels, map[string]string{
				backupStorageLabel:  resolved.Name(),
				backupScheduleLabel: oeSchedule.Name,
			})
			operatorSchedule.Spec = chiv1.ClickHouseBackupScheduleSpec{
				ClickHouseInstallation:     c.Name(),
				Time:                       scheduleTime,
				TimeZone:                   "UTC",
				Suspend:                    chtypes.NewStringBool(!oeSchedule.Enabled),
				SuccessfulRunsHistoryLimit: ptrInt32(backupScheduleHistoryLimit),
				FailedRunsHistoryLimit:     ptrInt32(backupScheduleHistoryLimit),
				BackupNamePrefix:           scheduleBackupPrefix(c.Namespace(), c.Name(), oeSchedule.Name),
				BackupOptions: chiv1.BackupOptions{
					ReplicaSelection: chiv1.ReplicaSelectionFirstPerShard,
				},
				Schedules: []chiv1.BackupScheduleEntry{{
					Period: period, Day: day, Keep: keep,
				}},
			}
			if existing && !operatorSchedule.Spec.TaskID.HasValue() &&
				!operatorSchedule.CreationTimestamp.IsZero() &&
				time.Since(operatorSchedule.CreationTimestamp.Time) >= backupScheduleNudgeDelay {
				taskID := chtypes.Id("openeverest-" + boundedBackupResourceName(c.Name()+"-schedule-ready", 96))
				operatorSchedule.Spec.TaskID = &taskID
			}
			return controllerutil.SetControllerReference(c.Instance(), operatorSchedule, c.Client().Scheme())
		}); err != nil {
			return fmt.Errorf("create or update ClickHouseBackupSchedule %q: %w", name, err)
		}
		pendingNudge = pendingNudge || !operatorSchedule.Spec.TaskID.HasValue()
		if err := mirrorScheduledRuns(c, operatorSchedule, resolved.Name(), oeSchedule.Name); err != nil {
			return err
		}
	}
	if err := removeStaleBackupSchedules(c, desired); err != nil {
		return err
	}
	if pendingNudge {
		return controller.WaitForDuration("waiting to nudge new backup schedules after their initial reconcile",
			backupScheduleNudgeDelay)
	}
	return nil
}

func removeStaleBackupSchedules(c *controller.Context, desired map[string]bool) error {
	list := &chiv1.ClickHouseBackupScheduleList{}
	if err := c.List(list); err != nil {
		return fmt.Errorf("list ClickHouseBackupSchedules: %w", err)
	}
	for i := range list.Items {
		schedule := &list.Items[i]
		owned := slices.ContainsFunc(schedule.OwnerReferences, func(ref metav1.OwnerReference) bool {
			return ref.UID == c.Instance().UID && ref.Kind == "Instance"
		})
		if !owned || desired[schedule.Name] {
			continue
		}
		if err := c.Delete(schedule); err != nil {
			return fmt.Errorf("delete stale ClickHouseBackupSchedule %q: %w", schedule.Name, err)
		}
	}
	return nil
}

func mirrorScheduledRuns(
	c *controller.Context,
	schedule *chiv1.ClickHouseBackupSchedule,
	storageName, scheduleName string,
) error {
	runs := append(slices.Clone(schedule.Status.Active), schedule.Status.RecentRuns...)
	current := make(map[string]bool, len(runs))
	for i := range runs {
		current[runs[i].BackupName] = runs[i].BackupName != ""
	}
	deleted := deletedScheduleBackups(schedule)
	for name := range deleted {
		if !current[name] {
			delete(deleted, name)
		}
	}
	if err := setDeletedScheduleBackups(c, schedule, deleted); err != nil {
		return err
	}
	for i := range runs {
		run := &runs[i]
		if run.BackupName == "" || deleted[run.BackupName] {
			continue
		}
		backup := &backupv1alpha1.Backup{}
		err := c.Get(backup, run.BackupName)
		if err == nil {
			continue
		}
		if !apierrors.IsNotFound(err) {
			return fmt.Errorf("get mirrored Backup %q: %w", run.BackupName, err)
		}
		backup = &backupv1alpha1.Backup{
			ObjectMeta: metav1.ObjectMeta{
				Name: run.BackupName, Namespace: schedule.Namespace,
				Labels: map[string]string{backupScheduleLabel: scheduleName},
			},
			Spec: backupv1alpha1.BackupSpec{
				Origin: backupv1alpha1.BackupOrigin{
					Type: backupv1alpha1.BackupOriginTypeInstance,
					InstanceRef: &commonv1alpha1.ObjectRef{
						Name: c.Name(),
					},
				},
				ClassRef:       commonv1alpha1.ObjectRef{Name: c.Instance().Spec.Backup.ClassRef.Name},
				StorageRef:     commonv1alpha1.ObjectRef{Name: storageName},
				ScheduleName:   scheduleName,
				DeletionPolicy: backupv1alpha1.BackupDeletionPolicyRetain,
			},
		}
		if err := c.Client().Create(c.Context(), backup); err != nil && !apierrors.IsAlreadyExists(err) {
			return fmt.Errorf("create mirrored Backup %q: %w", backup.Name, err)
		}
	}
	return nil
}

func markScheduledBackupDeleted(c *controller.Context, backup *backupv1alpha1.Backup) error {
	schedule := &chiv1.ClickHouseBackupSchedule{}
	name := backupScheduleResourceName(c.Name(), backup.Spec.ScheduleName)
	if err := c.Get(schedule, name); err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
		return fmt.Errorf("get ClickHouseBackupSchedule %q for mirror deletion: %w", name, err)
	}
	deleted := deletedScheduleBackups(schedule)
	if deleted[backup.Name] {
		return nil
	}
	deleted[backup.Name] = true
	return setDeletedScheduleBackups(c, schedule, deleted)
}

func deletedScheduleBackups(schedule *chiv1.ClickHouseBackupSchedule) map[string]bool {
	out := make(map[string]bool)
	for _, name := range strings.Split(schedule.Annotations[backupDeletedMirrors], ",") {
		if name != "" {
			out[name] = true
		}
	}
	return out
}

func setDeletedScheduleBackups(
	c *controller.Context,
	schedule *chiv1.ClickHouseBackupSchedule,
	deleted map[string]bool,
) error {
	names := make([]string, 0, len(deleted))
	for name := range deleted {
		names = append(names, name)
	}
	slices.Sort(names)
	value := strings.Join(names, ",")
	if schedule.Annotations[backupDeletedMirrors] == value {
		return nil
	}
	patch := client.MergeFrom(schedule.DeepCopy())
	if schedule.Annotations == nil {
		schedule.Annotations = make(map[string]string)
	}
	if value == "" {
		delete(schedule.Annotations, backupDeletedMirrors)
	} else {
		schedule.Annotations[backupDeletedMirrors] = value
	}
	if err := c.Client().Patch(c.Context(), schedule, patch); err != nil {
		return fmt.Errorf("record deleted schedule backup mirror on %q: %w", schedule.Name, err)
	}
	return nil
}

func translateBackupSchedule(cron string) (chiv1.BackupPeriod, string, *int32, error) {
	fields := strings.Fields(cron)
	if len(fields) != 5 {
		return "", "", nil, fmt.Errorf("cron %q must have five fields and match a fixed Altinity period", cron)
	}
	minute, hour, dayOfMonth, month, dayOfWeek := fields[0], fields[1], fields[2], fields[3], fields[4]
	if month != "*" {
		return "", "", nil, fmt.Errorf("cron %q selects months, which the operator schedule cannot express", cron)
	}
	parse := func(field string, min, max int64) (int32, error) {
		value, err := strconv.ParseInt(field, 10, 32)
		if err != nil || value < min || value > max {
			return 0, fmt.Errorf("field %q must be one value from %d to %d", field, min, max)
		}
		return int32(value), nil
	}
	if minute == "*" && hour == "*" && dayOfMonth == "*" && dayOfWeek == "*" {
		return chiv1.BackupPeriodMinute, "", nil, nil
	}
	m, err := parse(minute, 0, 59)
	if err != nil {
		return "", "", nil, fmt.Errorf("cron %q: %w", cron, err)
	}
	timeValue := fmt.Sprintf("%02d:%02d", 0, m)
	if hour == "*" && dayOfMonth == "*" && dayOfWeek == "*" {
		return chiv1.BackupPeriodHour, timeValue, nil, nil
	}
	if hour == "*/6" && dayOfMonth == "*" && dayOfWeek == "*" {
		return chiv1.BackupPeriod6Hours, timeValue, nil, nil
	}
	h, err := parse(hour, 0, 23)
	if err != nil {
		return "", "", nil, fmt.Errorf("cron %q: %w", cron, err)
	}
	timeValue = fmt.Sprintf("%02d:%02d", h, m)
	switch {
	case dayOfMonth == "*" && dayOfWeek == "*":
		return chiv1.BackupPeriodDaily, timeValue, nil, nil
	case dayOfMonth == "*" && dayOfWeek != "*":
		day, err := parse(dayOfWeek, 0, 6)
		if err != nil {
			return "", "", nil, fmt.Errorf("cron %q: %w", cron, err)
		}
		return chiv1.BackupPeriodWeekly, timeValue, ptrInt32(day), nil
	case dayOfMonth != "*" && dayOfWeek == "*":
		day, err := parse(dayOfMonth, 1, 31)
		if err != nil {
			return "", "", nil, fmt.Errorf("cron %q: %w", cron, err)
		}
		return chiv1.BackupPeriodMonthly, timeValue, ptrInt32(day), nil
	default:
		return "", "", nil, fmt.Errorf("cron %q combines day-of-month and day-of-week, which the operator schedule cannot express", cron)
	}
}

func scheduleKeep(retention *corev1alpha1.BackupScheduleRetention) (int32, error) {
	if retention == nil {
		return math.MaxInt32, nil
	}
	if retention.Type != corev1alpha1.BackupScheduleRetentionTypeCount {
		return 0, fmt.Errorf("%s retention is not supported; use count", retention.Type)
	}
	if retention.Count == nil || *retention.Count < 1 {
		return 0, fmt.Errorf("count retention needs a positive count")
	}
	return *retention.Count, nil
}

func mapBackupStatus(status chiv1.OperationStatus) controller.BackupExecutionStatus {
	out := controller.BackupExecutionStatus{
		StartedAt: backupCompletedAt(status.StartTime), CompletedAt: backupCompletedAt(status.CompletionTime),
		Message: operationStatusMessage(status),
	}
	switch status.Phase {
	case chiv1.OperationPhaseCompleted:
		out.State = backupv1alpha1.BackupStateSucceeded
	case chiv1.OperationPhaseFailed, chiv1.OperationPhaseAborted:
		out.State = backupv1alpha1.BackupStateFailed
	case chiv1.OperationPhaseRunning:
		out.State = backupv1alpha1.BackupStateRunning
	default:
		out.State = backupv1alpha1.BackupStatePending
	}
	return out
}

func mapRestoreStatus(status chiv1.OperationStatus) controller.RestoreExecutionStatus {
	out := controller.RestoreExecutionStatus{
		StartedAt: backupCompletedAt(status.StartTime), CompletedAt: backupCompletedAt(status.CompletionTime),
		Message: operationStatusMessage(status),
	}
	switch status.Phase {
	case chiv1.OperationPhaseCompleted:
		out.State = backupv1alpha1.RestoreStateSucceeded
	case chiv1.OperationPhaseFailed, chiv1.OperationPhaseAborted:
		out.State = backupv1alpha1.RestoreStateFailed
	case chiv1.OperationPhaseRunning:
		out.State = backupv1alpha1.RestoreStateRunning
	default:
		out.State = backupv1alpha1.RestoreStatePending
	}
	return out
}

func operationStatusMessage(status chiv1.OperationStatus) string {
	for i := len(status.Clusters) - 1; i >= 0; i-- {
		if message := operationMessage(status.Clusters[i].Reason, status.Clusters[i].Message); message != "" {
			return message
		}
	}
	return ""
}

func operationMessage(reason, message string) string {
	switch {
	case message != "" && reason != "":
		return reason + ": " + message
	case message != "":
		return message
	default:
		return reason
	}
}

func backupSize(backups []chiv1.StoredBackup) *string {
	var size int64
	for _, backup := range backups {
		size += backup.Size
	}
	if size == 0 {
		return nil
	}
	value := fmt.Sprintf("%d", size)
	return &value
}

func backupRef(kind, name string) *commonv1alpha1.TypedObjectRef {
	return &commonv1alpha1.TypedObjectRef{
		Group: chiv1.SchemeGroupVersion.Group, Kind: kind, Name: name,
	}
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

func engineBackupName(backup *backupv1alpha1.Backup) string {
	if backup.UID == "" {
		return backup.Name
	}
	sum := sha256.Sum256([]byte(backup.UID))
	return boundedBackupResourceName(backup.Name+"-"+hex.EncodeToString(sum[:5]), chiv1.BackupNameMaxLength)
}

func backupScheduleResourceName(instance, schedule string) string {
	return boundedBackupResourceName(instance+"-"+schedule, 253)
}

func scheduleBackupPrefix(namespace, instance, schedule string) string {
	return boundedBackupResourceName(strings.Join([]string{namespace, instance, schedule}, "-"),
		chiv1.BackupNamePrefixMaxLength)
}

func scheduledRun(schedule *chiv1.ClickHouseBackupSchedule, backupName string) (*chiv1.ScheduledRun, bool) {
	for i := range schedule.Status.Active {
		if schedule.Status.Active[i].BackupName == backupName {
			return &schedule.Status.Active[i], true
		}
	}
	for i := range schedule.Status.RecentRuns {
		if schedule.Status.RecentRuns[i].BackupName == backupName {
			return &schedule.Status.RecentRuns[i], true
		}
	}
	return nil, false
}

func (p *Provider) BackupWatches() []controller.WatchConfig {
	return []controller.WatchConfig{
		controller.WatchOwned(&chiv1.ClickHouseBackup{}),
		controller.WatchExternal(&chiv1.ClickHouseBackupSchedule{},
			handler.EnqueueRequestsFromMapFunc(mapScheduledBackupRequests)),
	}
}

func (p *Provider) RestoreWatches() []controller.WatchConfig {
	return []controller.WatchConfig{controller.WatchOwned(&chiv1.ClickHouseRestore{})}
}

func mapScheduledBackupRequests(_ context.Context, obj client.Object) []reconcile.Request {
	schedule, ok := obj.(*chiv1.ClickHouseBackupSchedule)
	if !ok {
		return nil
	}
	names := make(map[string]bool)
	for _, run := range append(slices.Clone(schedule.Status.Active), schedule.Status.RecentRuns...) {
		if run.BackupName != "" {
			names[run.BackupName] = true
		}
	}
	requests := make([]reconcile.Request, 0, len(names))
	for name := range names {
		requests = append(requests, reconcile.Request{NamespacedName: types.NamespacedName{
			Namespace: schedule.Namespace, Name: name,
		}})
	}
	return requests
}

func enqueueRestoreInstance(_ context.Context, obj client.Object) []reconcile.Request {
	restore, ok := obj.(*backupv1alpha1.Restore)
	if !ok || restore.Spec.InstanceRef.Name == "" {
		return nil
	}
	return []reconcile.Request{{NamespacedName: types.NamespacedName{
		Namespace: restore.Namespace, Name: restore.Spec.InstanceRef.Name,
	}}}
}

func enqueueBackupOperatorCredentialsInstance(_ context.Context, obj client.Object) []reconcile.Request {
	secret, ok := obj.(*corev1.Secret)
	if !ok {
		return nil
	}
	const suffix = "-auto-backup-secret"
	instance := strings.TrimSuffix(secret.Name, suffix)
	if instance == secret.Name {
		return nil
	}
	return []reconcile.Request{{NamespacedName: types.NamespacedName{
		Namespace: secret.Namespace, Name: instance,
	}}}
}

func (p *Provider) deleteRemoteBackup(c *controller.Context, backup *backupv1alpha1.Backup, name string) (bool, error) {
	if p.backupDataDeleter != nil {
		return p.backupDataDeleter(c, backup)
	}
	storage, err := c.BackupStorage(backup.Spec.StorageRef.Name)
	if err != nil {
		return false, fmt.Errorf("get BackupStorage %q for cleanup: %w", backup.Spec.StorageRef.Name, err)
	}
	params, storageCredentials, err := c.BackupStorageS3(storage)
	if err != nil {
		return false, fmt.Errorf("decode BackupStorage %q for cleanup: %w", storage.Name, err)
	}
	storageTLS, err := c.BackupStorageTLS(storage,
		backupclasses.TLSSupport(backupClassName, s3class.ClassName))
	if err != nil {
		return false, fmt.Errorf("decode BackupStorage %q TLS for cleanup: %w", storage.Name, err)
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	// The user explicitly opts in through BackupStorage.spec.tls.
	transport.TLSClientConfig = &tls.Config{
		MinVersion: tls.VersionTLS12, InsecureSkipVerify: storageTLS.InsecureSkipVerify, //nolint:gosec
	}
	client := awss3.NewFromConfig(aws.Config{
		Region: params.Region,
		Credentials: aws.NewCredentialsCache(credentials.NewStaticCredentialsProvider(
			storageCredentials.AccessKeyID, storageCredentials.SecretAccessKey, "",
		)),
		HTTPClient: &http.Client{Transport: transport, Timeout: 5 * time.Minute},
	}, func(options *awss3.Options) {
		options.BaseEndpoint = aws.String(params.EndpointURL)
		options.UsePathStyle = params.ForcePathStyle
	})
	for shard := 0; shard < layout(c).shards; shard++ {
		prefixes := []string{
			path.Join(backup.Status.Path, common.CHIClusterName, strconv.Itoa(shard), name) + "/",
			path.Join(backup.Status.Path, "object_disks", common.CHIClusterName, strconv.Itoa(shard), name) + "/",
		}
		for _, prefix := range prefixes {
			list, err := client.ListObjectsV2(c.Context(), &awss3.ListObjectsV2Input{
				Bucket: aws.String(storage.Spec.Location.ObjectStore.Bucket),
				Prefix: aws.String(prefix), MaxKeys: aws.Int32(1000),
			})
			if err != nil {
				return false, fmt.Errorf("list backup objects under %q: %w", prefix, err)
			}
			if len(list.Contents) == 0 {
				continue
			}
			objects := make([]awss3types.ObjectIdentifier, 0, len(list.Contents))
			for _, object := range list.Contents {
				objects = append(objects, awss3types.ObjectIdentifier{Key: object.Key})
			}
			deleted, err := client.DeleteObjects(c.Context(), &awss3.DeleteObjectsInput{
				Bucket: aws.String(storage.Spec.Location.ObjectStore.Bucket),
				Delete: &awss3types.Delete{Objects: objects, Quiet: aws.Bool(true)},
			})
			if err != nil {
				return false, fmt.Errorf("delete backup objects under %q: %w", prefix, err)
			}
			if len(deleted.Errors) > 0 {
				failure := deleted.Errors[0]
				return false, fmt.Errorf("delete backup object %q: %s: %s",
					aws.ToString(failure.Key), aws.ToString(failure.Code), aws.ToString(failure.Message))
			}
			return false, nil
		}
	}
	return true, nil
}

func mergeStringMap(base, additions map[string]string) map[string]string {
	out := make(map[string]string, len(base)+len(additions))
	for key, value := range base {
		out[key] = value
	}
	for key, value := range additions {
		out[key] = value
	}
	return out
}

func ptrInt32(value int32) *int32 {
	return &value
}
