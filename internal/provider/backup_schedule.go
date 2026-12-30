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
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	chiv1 "github.com/altinity/clickhouse-operator/pkg/apis/clickhouse.altinity.com/v1"
	chtypes "github.com/altinity/clickhouse-operator/pkg/apis/common/types"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	backupv1 "github.com/openeverest/openeverest/api/v2/backup/v1"
	commonv1 "github.com/openeverest/openeverest/api/v2/common/v1"
	oecorev1 "github.com/openeverest/openeverest/api/v2/core/v1"
	"github.com/openeverest/openeverest/provider-runtime/v2/controller"

	clickhousebackup "github.com/openeverest/provider-altinity-clickhouse/definition/backupclasses/clickhouse-backup"
)

const (
	// scheduleObjectNameMaxLength leaves room for the time the operator
	// appends, so that the name of a Backup is a valid label value.
	scheduleObjectNameMaxLength = 48
	backupSlotLayout            = "20060102150405"

	// failedRunsKept is how many failed runs keep their Backup.
	failedRunsKept = 3

	// scheduleHoldInterval is how soon a schedule on hold is looked at again.
	scheduleHoldInterval = 30 * time.Second
	// unreplicatedInterval is how often a cluster with schedules is asked for
	// non-replicated tables, and unreplicatedTimeout bounds the query, which
	// runs in the reconcile loop.
	unreplicatedInterval = time.Minute
	unreplicatedTimeout  = 5 * time.Second

	reasonUnsupportedSchedule = "UnsupportedSchedule"
	reasonNonReplicatedTables = "NonReplicatedTables"
)

var (
	backupStoragesPath = field.NewPath("spec", "backup", "storages")
	notNameCharacters  = regexp.MustCompile(`[^a-z0-9]+`)
	// scheduledBackupName is a prefix of backupNamePrefix and a time.
	scheduledBackupName = regexp.MustCompile(`^(.+)-[0-9a-f]{8}-[0-9]+$`)
)

// backupSchedule is a schedule of the Instance, translated for the operator.
type backupSchedule struct {
	name       string
	storage    string
	enabled    bool
	entry      chiv1.BackupScheduleEntry
	at         string
	parameters clickhousebackup.ClickHouseBackupParameters
}

func newBackupSchedule(storage string, in *oecorev1.InstanceBackupSchedule, path *field.Path) (backupSchedule, *field.Error) {
	out := backupSchedule{name: in.Name, storage: storage, enabled: in.Enabled}
	var err error
	if out.entry, out.at, err = parseBackupCron(in.Cron); err != nil {
		return out, field.Invalid(path.Child("cron"), in.Cron, err.Error())
	}
	if out.entry.Keep, err = backupsToKeep(out.entry.Period, in.Retention); err != nil {
		return out, field.Invalid(path.Child("retention"), in.Retention, err.Error())
	}
	if raw := in.Parameters; raw != nil && len(raw.Raw) > 0 {
		decoder := json.NewDecoder(bytes.NewReader(raw.Raw))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&out.parameters); err != nil {
			return out, field.Invalid(path.Child("parameters"), string(raw.Raw), err.Error())
		}
	}
	return out, nil
}

// backupSchedules returns the schedules of the Instance the operator can run
// and the errors of the others.
func backupSchedules(instance *oecorev1.Instance) ([]backupSchedule, field.ErrorList) {
	spec := instance.Spec.Backup
	if spec == nil || !spec.Enabled {
		return nil, nil
	}
	var out []backupSchedule
	var errs field.ErrorList
	for i := range spec.Storages {
		storage := &spec.Storages[i]
		for j := range storage.Schedules {
			schedule, err := newBackupSchedule(storage.StorageRef.Name, &storage.Schedules[j],
				backupStoragesPath.Index(i).Child("schedules").Index(j))
			if err != nil {
				errs = append(errs, err)
				continue
			}
			out = append(out, schedule)
		}
	}
	return out, errs
}

// scheduleObjectName names the ClickHouseBackupSchedule of a schedule.
func scheduleObjectName(instance, schedule string) string {
	return readableScheduleName(instance, schedule) + shortHash(instance+"/"+schedule)
}

// backupNamePrefix starts the names of the backups of a schedule. The operator
// expires every backup in the storage with the prefix, so a schedule that was
// removed and added again gets another one: the backups it left are to stay.
// The generation of the Instance tells the two apart.
func backupNamePrefix(instance *oecorev1.Instance, schedule string) string {
	return readableScheduleName(instance.Name, schedule) +
		shortHash(fmt.Sprintf("%s/%s/%d", instance.Name, schedule, instance.Generation))
}

// readableScheduleName leaves room for a shortHash. Schedule names may hold
// any character.
func readableScheduleName(instance, schedule string) string {
	name := notNameCharacters.ReplaceAllString(strings.ToLower(instance+"-"+schedule), "-")
	return strings.Trim(name[:min(len(name), scheduleObjectNameMaxLength-len(shortHash("")))], "-")
}

func shortHash(of string) string {
	sum := sha256.Sum256([]byte(of))
	return "-" + hex.EncodeToString(sum[:4])
}

// scheduleOf returns the name of the ClickHouseBackupSchedule that took the
// backup, or "" for a Backup the user created.
func scheduleOf(backup *backupv1.Backup) string {
	if backup.Spec.ScheduleName == "" || backup.Spec.Origin.InstanceRef == nil {
		return ""
	}
	instance, schedule := backup.Spec.Origin.InstanceRef.Name, backup.Spec.ScheduleName
	parts := scheduledBackupName.FindStringSubmatch(backup.Name)
	if parts == nil || parts[1] != readableScheduleName(instance, schedule) {
		return ""
	}
	return scheduleObjectName(instance, schedule)
}

// syncBackupSchedules hands the schedules of the Instance to the operator and
// gives every backup they took a Backup. It runs before the storage of the
// sidecars changes, so that no run starts while they still use another path.
// The error it returns must not keep the rest of the Instance from syncing.
func (p *Provider) syncBackupSchedules(c *controller.Context) (configErr, err error) {
	desired, invalid := backupSchedules(c.Instance())
	existing, err := instanceSchedules(c)
	if err != nil {
		return nil, err
	}
	if len(desired) == 0 && len(invalid) == 0 && len(existing) == 0 {
		return nil, nil
	}
	if len(invalid) > 0 {
		configErr = &controller.BackupConfigError{
			Reason: reasonUnsupportedSchedule, Message: invalid.ToAggregate().Error(),
		}
	}

	var own *backupStorageConfig
	if len(existing) > 0 {
		if own, err = instanceBackupStorageConfig(c); err != nil && !isBackupConfigError(err) {
			return nil, err
		}
		if err := mirrorScheduledBackups(c, existing, own); err != nil {
			return nil, err
		}
	}

	declared := map[string]bool{}
	if spec := c.Instance().Spec.Backup; spec != nil && spec.Enabled {
		for i := range spec.Storages {
			for j := range spec.Storages[i].Schedules {
				declared[scheduleObjectName(c.Name(), spec.Storages[i].Schedules[j].Name)] = true
			}
		}
	}
	for name, schedule := range existing {
		if !declared[name] {
			if err := c.Delete(schedule); err != nil {
				return nil, fmt.Errorf("delete ClickHouseBackupSchedule %q: %w", name, err)
			}
		}
	}
	if len(desired) == 0 {
		return configErr, nil
	}

	hold, err := scheduleHold(c)
	if err != nil {
		return nil, err
	}
	unreplicated, known := "", true
	if !hold && slices.ContainsFunc(desired, func(s backupSchedule) bool {
		return s.enabled && !s.parameters.AllowNonReplicatedTables
	}) {
		unreplicated, known = p.unreplicated.check(c, p)
		if unreplicated != "" && configErr == nil {
			configErr = &controller.BackupConfigError{
				Reason: reasonNonReplicatedTables,
				Message: "Scheduled backups are suspended: " + incompleteBackupMessage(unreplicated,
					"parameters.allowNonReplicatedTables of the schedule"),
			}
		}
		p.lostTables.later(c, unreplicatedInterval)
	}
	if hold {
		p.lostTables.later(c, scheduleHoldInterval)
	}
	for _, schedule := range desired {
		name := scheduleObjectName(c.Name(), schedule.name)
		current := existing[name]
		suspend := !schedule.enabled || hold
		if !suspend && !schedule.parameters.AllowNonReplicatedTables {
			suspend = unreplicated != ""
			if !known {
				suspend = current == nil || current.Spec.IsSuspended()
			}
		}
		if err := c.Apply(buildBackupSchedule(c, schedule, current, suspend)); err != nil {
			return nil, fmt.Errorf("apply ClickHouseBackupSchedule %q: %w", name, err)
		}
	}
	return configErr, nil
}

func isBackupConfigError(err error) bool {
	_, ok := err.(*controller.BackupConfigError)
	return ok
}

// scheduleHold reports whether scheduled backups must not start now: while a
// restore runs or may move the sidecars to the path of another Instance, and
// until the sidecars use the path of this one.
func scheduleHold(c *controller.Context) (bool, error) {
	if seedingMessage(c) != "" {
		return true, nil
	}
	restore, _, err := activeBackupRestore(c)
	if err != nil || restore != nil {
		return true, err
	}
	userReady, err := backupUserReady(c)
	if err != nil {
		return true, err
	}
	pathReady, err := instancePathReady(c)
	return !userReady || !pathReady, err
}

func buildBackupSchedule(
	c *controller.Context, schedule backupSchedule, current *chiv1.ClickHouseBackupSchedule, suspend bool,
) *chiv1.ClickHouseBackupSchedule {
	name := scheduleObjectName(c.Name(), schedule.name)
	failed := int32(failedRunsKept)
	out := &chiv1.ClickHouseBackupSchedule{ObjectMeta: c.ObjectMeta(name)}
	out.Annotations = map[string]string{
		scheduleNameAnnotation:    schedule.name,
		scheduleStorageAnnotation: schedule.storage,
	}
	out.Spec.ClickHouseInstallation = c.Name()
	out.Spec.Schedules = []chiv1.BackupScheduleEntry{schedule.entry}
	out.Spec.Time = schedule.at
	out.Spec.Suspend = chtypes.NewStringBool(suspend)
	out.Spec.BackupNamePrefix = backupNamePrefix(c.Instance(), schedule.name)
	if current != nil {
		out.Spec.BackupNamePrefix = current.Spec.BackupNamePrefix
	}
	out.Spec.ReplicaSelection = chiv1.ReplicaSelectionFirstPerShard
	out.Spec.FailedRunsHistoryLimit = &failed
	// When a backup runs at another time, the operator no longer counts those
	// taken before. Hold keeps them for as long as the old schedule would
	// have; Prune would delete them all. A change of the number alone is to
	// apply to the backups there are.
	out.Spec.Retention = &chiv1.BackupRetention{OnScheduleChange: chiv1.RetentionHold}
	if current != nil && current.Status.Retention != nil && sameTiming(current.Status.Retention, schedule) {
		out.Spec.Retention.OnScheduleChange = chiv1.RetentionPrune
	}
	return out
}

func sameTiming(applied *chiv1.ScheduleRetentionStatus, schedule backupSchedule) bool {
	if len(applied.AppliedSchedules) != 1 || applied.AppliedTime != schedule.at {
		return false
	}
	entry := &applied.AppliedSchedules[0]
	return entry.Period == schedule.entry.Period && entry.GetDay() == schedule.entry.GetDay()
}

// instanceSchedules returns the ClickHouseBackupSchedules of the Instance.
func instanceSchedules(c *controller.Context) (map[string]*chiv1.ClickHouseBackupSchedule, error) {
	list := &chiv1.ClickHouseBackupScheduleList{}
	if err := c.List(list); err != nil {
		return nil, fmt.Errorf("list ClickHouseBackupSchedules: %w", err)
	}
	out := map[string]*chiv1.ClickHouseBackupSchedule{}
	for i := range list.Items {
		if metav1.IsControlledBy(&list.Items[i], c.Instance()) {
			out[list.Items[i].Name] = &list.Items[i]
		}
	}
	return out, nil
}

// deleteBackupSchedules removes the schedules of a deleted Instance before its
// cluster goes away.
func deleteBackupSchedules(c *controller.Context) error {
	schedules, err := instanceSchedules(c)
	if err != nil {
		return err
	}
	for name, schedule := range schedules {
		if err := c.Delete(schedule); err != nil {
			return fmt.Errorf("delete ClickHouseBackupSchedule %q: %w", name, err)
		}
	}
	return nil
}

// scheduleMayRun reports whether a run of the schedule is in progress or may
// start before the operator has seen that it is suspended.
func scheduleMayRun(schedule *chiv1.ClickHouseBackupSchedule) bool {
	return len(schedule.Status.Active) > 0 || !schedule.Spec.IsSuspended() ||
		schedule.Status.Phase != chiv1.SchedulePhaseSuspended
}

// mirrorScheduledBackups creates a Backup for every backup the schedules have
// started since the last one that got one, and removes those of the backups
// that the operator has deleted since.
func mirrorScheduledBackups(
	c *controller.Context, schedules map[string]*chiv1.ClickHouseBackupSchedule, own *backupStorageConfig,
) error {
	backups, err := c.BackupsForInstance()
	if err != nil {
		return err
	}
	ownSince, err := storagePathSince(c, own)
	if err != nil {
		return err
	}
	for _, name := range slices.Sorted(maps.Keys(schedules)) {
		schedule := schedules[name]
		if err := mirrorNewBackups(c, schedule); err != nil {
			return err
		}
		for i := range backups {
			backup := &backups[i]
			if scheduleOf(backup) != name || !backup.DeletionTimestamp.IsZero() || !backupExpired(schedule, backup, own, ownSince) {
				continue
			}
			// The data is gone already. Should it not be, it stays.
			if backup.Spec.DeletionPolicy != backupv1.BackupDeletionPolicyRetain {
				patch := client.MergeFrom(backup.DeepCopy())
				backup.Spec.DeletionPolicy = backupv1.BackupDeletionPolicyRetain
				if err := c.Client().Patch(c.Context(), backup, patch); err != nil {
					if apierrors.IsNotFound(err) {
						continue
					}
					return fmt.Errorf("release expired Backup %q: %w", backup.Name, err)
				}
			}
			if err := c.Delete(backup); err != nil {
				return fmt.Errorf("delete expired Backup %q: %w", backup.Name, err)
			}
		}
	}
	return nil
}

func mirrorNewBackups(c *controller.Context, schedule *chiv1.ClickHouseBackupSchedule) error {
	last := schedule.Annotations[lastMirroredAnnotation]
	if last == "" {
		// A run may be due in the second the schedule is created.
		last = schedule.Spec.BackupNamePrefix + "-" + schedule.CreationTimestamp.UTC().Add(-time.Second).Format(backupSlotLayout)
	}
	names := map[string]bool{}
	for _, run := range slices.Concat(schedule.Status.Active, schedule.Status.RecentRuns) {
		names[run.BackupName] = true
	}
	for _, stored := range schedule.Status.Backups {
		names[stored.Name] = true
	}
	newest := last
	for _, name := range slices.Sorted(maps.Keys(names)) {
		// The names differ in the time only, so they sort by it.
		if name <= last || !strings.HasPrefix(name, schedule.Spec.BackupNamePrefix+"-") {
			continue
		}
		backup := &backupv1.Backup{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: schedule.Namespace},
			Spec: backupv1.BackupSpec{
				Origin: backupv1.BackupOrigin{
					Type:        backupv1.BackupOriginTypeInstance,
					InstanceRef: &commonv1.ObjectRef{Name: c.Name()},
				},
				ClassRef:     commonv1.ObjectRef{Name: backupClassName},
				StorageRef:   commonv1.ObjectRef{Name: schedule.Annotations[scheduleStorageAnnotation]},
				ScheduleName: schedule.Annotations[scheduleNameAnnotation],
				Parameters:   scheduleParameters(c.Instance(), schedule.Annotations[scheduleNameAnnotation]),
			},
		}
		if err := c.Client().Create(c.Context(), backup); err != nil && !apierrors.IsAlreadyExists(err) {
			return fmt.Errorf("create Backup %q of schedule %q: %w", name, backup.Spec.ScheduleName, err)
		}
		log.FromContext(c.Context()).Info("Recorded a scheduled backup", "backup", name)
		newest = name
	}
	if newest == last {
		return nil
	}
	patch := client.MergeFrom(schedule.DeepCopy())
	if schedule.Annotations == nil {
		schedule.Annotations = map[string]string{}
	}
	schedule.Annotations[lastMirroredAnnotation] = newest
	if err := c.Client().Patch(c.Context(), schedule, patch); err != nil {
		return fmt.Errorf("record the last Backup of ClickHouseBackupSchedule %q: %w", schedule.Name, err)
	}
	return nil
}

func scheduleParameters(instance *oecorev1.Instance, name string) *runtime.RawExtension {
	if instance.Spec.Backup == nil {
		return nil
	}
	for _, storage := range instance.Spec.Backup.Storages {
		for _, schedule := range storage.Schedules {
			if schedule.Name == name {
				return schedule.Parameters.DeepCopy()
			}
		}
	}
	return nil
}

// backupExpired reports whether the operator has deleted the data of a
// scheduled backup, or no longer remembers its failed run. The operator lists
// the storage the sidecars use, after each successful run and up to a limit;
// they use that of the Instance since ownSince.
func backupExpired(
	schedule *chiv1.ClickHouseBackupSchedule, backup *backupv1.Backup, own *backupStorageConfig, ownSince time.Time,
) bool {
	if !strings.HasPrefix(backup.Name, schedule.Spec.BackupNamePrefix+"-") {
		return false // An earlier schedule of the same name left it.
	}
	switch backup.Status.State {
	case backupv1.BackupStateFailed:
		return findRun(schedule, backup.Name) == nil
	case backupv1.BackupStateSucceeded:
	default:
		return false
	}
	if own == nil || own.Path == "" || own.StorageRef != backup.Spec.StorageRef.Name || own.Path != backup.Status.Path {
		return false
	}
	if len(schedule.Status.Backups) >= chiv1.StoredBackupsMax || backup.Status.CompletedAt == nil || len(schedule.Status.Clusters) != 1 {
		return false
	}
	listed := schedule.Status.Clusters[0].BackupsListTime
	if ownSince.IsZero() || listed == nil || !listed.After(ownSince.Add(backupUserPropagationDelay)) {
		return false
	}
	return listed.After(backup.Status.CompletedAt.Time) && findStored(schedule, backup.Name) == nil
}

func findRun(schedule *chiv1.ClickHouseBackupSchedule, name string) *chiv1.ScheduledRun {
	for _, runs := range [][]chiv1.ScheduledRun{schedule.Status.Active, schedule.Status.RecentRuns} {
		for i := range runs {
			if runs[i].BackupName == name {
				return &runs[i]
			}
		}
	}
	return nil
}

func findStored(schedule *chiv1.ClickHouseBackupSchedule, name string) *chiv1.StoredBackup {
	for i := range schedule.Status.Backups {
		if schedule.Status.Backups[i].Name == name {
			return &schedule.Status.Backups[i]
		}
	}
	return nil
}

// syncScheduledBackup reports how the run of a schedule went, which only the
// ClickHouseBackupSchedule tells.
func syncScheduledBackup(c *controller.Context, backup *backupv1.Backup) (controller.BackupExecutionStatus, error) {
	name := scheduleOf(backup)
	schedule := &chiv1.ClickHouseBackupSchedule{}
	found, err := getOptional(c, schedule, name)
	if err != nil {
		return controller.BackupExecutionStatus{}, fmt.Errorf("get ClickHouseBackupSchedule: %w", err)
	}
	out := controller.BackupExecutionStatus{
		OperatorBackupRef: backupRef(chiv1.ClickHouseBackupScheduleCRDResourceKind, name),
	}
	var stored *chiv1.StoredBackup
	if found {
		if stored = findStored(schedule, backup.Name); stored != nil {
			out.Size = backupSize([]chiv1.StoredBackup{*stored})
		}
	}
	if state := backup.Status.State; state == backupv1.BackupStateSucceeded || state == backupv1.BackupStateFailed {
		out.State = state
		return out, nil
	}
	switch run := findRun(schedule, backup.Name); {
	case run != nil:
		size := out.Size
		ref := out.OperatorBackupRef
		out = mapBackupStatus(chiv1.OperationStatus{
			Phase: run.Phase, StartTime: run.StartTime, CompletionTime: run.CompletionTime,
			Clusters: []chiv1.OperationClusterStatus{run.OperationClusterStatus},
		})
		out.Size, out.OperatorBackupRef = size, ref
	case stored != nil && stored.State == chiv1.StoredBackupComplete:
		out.State = backupv1.BackupStateSucceeded
		out.StartedAt, out.CompletedAt = backupCompletedAt(stored.Created), backupCompletedAt(stored.Created)
	case !found:
		out.State, out.Message = backupv1.BackupStateFailed, "The schedule was removed before the backup finished"
	default:
		out.State, out.Message = backupv1.BackupStateFailed, "The operator no longer reports how the backup went"
	}
	return out, nil
}

// cleanupScheduledBackup deletes the data of a scheduled backup. The operator
// has no object for it.
func (p *Provider) cleanupScheduledBackup(c *controller.Context, backup *backupv1.Backup) (bool, error) {
	if c.ShouldRetainBackupData(backup) {
		return true, nil
	}
	schedule := &chiv1.ClickHouseBackupSchedule{}
	if _, err := getOptional(c, schedule, scheduleOf(backup)); err != nil {
		return false, fmt.Errorf("get ClickHouseBackupSchedule for cleanup: %w", err)
	}
	for i := range schedule.Status.Active {
		if schedule.Status.Active[i].BackupName == backup.Name {
			return false, nil
		}
	}
	return p.deleteRemoteBackup(c, backup, backup.Name)
}

// enqueueScheduledBackups maps a ClickHouseBackupSchedule to the Backups of
// the runs it reports.
func enqueueScheduledBackups(_ context.Context, obj client.Object) []reconcile.Request {
	schedule, ok := obj.(*chiv1.ClickHouseBackupSchedule)
	if !ok {
		return nil
	}
	var out []reconcile.Request
	for _, run := range slices.Concat(schedule.Status.Active, schedule.Status.RecentRuns) {
		out = append(out, reconcile.Request{NamespacedName: types.NamespacedName{
			Namespace: schedule.Namespace, Name: run.BackupName,
		}})
	}
	return out
}

// unreplicatedCheck remembers which clusters have non-replicated tables, so
// that they are not asked on every reconcile. Unlike a Backup the user
// creates, a scheduled one cannot be checked when it starts.
type unreplicatedCheck struct {
	mu   sync.Mutex
	seen map[types.UID]unreplicatedSeen
}

type unreplicatedSeen struct {
	asked  time.Time
	tables string
	known  bool
}

// check returns the non-replicated tables with rows of the Instance's cluster,
// and whether the cluster could be asked.
func (u *unreplicatedCheck) check(c *controller.Context, p *Provider) (string, bool) {
	uid := c.Instance().UID
	u.mu.Lock()
	seen, ok := u.seen[uid]
	u.mu.Unlock()
	if ok && time.Since(seen.asked) < unreplicatedInterval {
		return seen.tables, seen.known
	}
	tables, err := p.nonReplicatedTables(c, unreplicatedTimeout)
	if err != nil {
		log.FromContext(c.Context()).Info("Could not check for non-replicated tables", "error", err.Error())
	}
	seen = unreplicatedSeen{asked: time.Now(), tables: tables, known: err == nil}
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.seen == nil {
		u.seen = map[types.UID]unreplicatedSeen{}
	}
	u.seen[uid] = seen
	return seen.tables, seen.known
}

func (u *unreplicatedCheck) forget(c *controller.Context) {
	u.mu.Lock()
	defer u.mu.Unlock()
	delete(u.seen, c.Instance().UID)
}
