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
	"net/http"
	"path"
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
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	backupv1 "github.com/openeverest/openeverest/api/v2/backup/v1"
	commonv1 "github.com/openeverest/openeverest/api/v2/common/v1"
	s3class "github.com/openeverest/openeverest/backupstorageclasses/v2/s3"
	"github.com/openeverest/openeverest/provider-runtime/v2/controller"

	"github.com/openeverest/provider-altinity-clickhouse/definition/backupclasses"
	"github.com/openeverest/provider-altinity-clickhouse/internal/common"
	"github.com/openeverest/provider-altinity-clickhouse/internal/openeverestcompat"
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

func (p *Provider) SyncBackup(c *controller.Context, backup *backupv1.Backup) (controller.BackupExecutionStatus, error) {
	if backup.Status.Path == "" {
		return controller.BackupExecutionStatus{State: backupv1.BackupStatePending, Message: "Waiting for the backup path"}, nil
	}
	if scheduleOf(backup) != "" {
		return syncScheduledBackup(c, backup)
	}
	// Only a Backup that has not started is checked. One that was refused stays
	// so: the runtime syncs it again after a restart, when the table may be gone.
	if backup.Status.OperatorBackupRef == nil {
		if backup.Status.State == backupv1.BackupStateFailed {
			return controller.BackupExecutionStatus{
				State: backupv1.BackupStateFailed, Message: backup.Status.Message,
			}, nil
		}
		if ready, err := backupUserReady(c); err != nil {
			return controller.BackupExecutionStatus{}, err
		} else if !ready {
			return controller.BackupExecutionStatus{
				State: backupv1.BackupStatePending, Message: "Waiting for the ClickHouse user of the backup sidecars",
			}, nil
		}
		if ready, err := instancePathReady(c); err != nil {
			return controller.BackupExecutionStatus{}, err
		} else if !ready {
			return controller.BackupExecutionStatus{
				State:   backupv1.BackupStatePending,
				Message: "Waiting for the backup sidecars to use the storage path of the Instance",
			}, nil
		}
		incomplete, err := p.checkBackupComplete(c, backup)
		if err != nil {
			return controller.BackupExecutionStatus{
				State: backupv1.BackupStatePending,
				Message: fmt.Sprintf("Waiting to check ClickHouse for non-replicated tables, which "+
					"spec.parameters.allowNonReplicatedTables skips: %v", err),
			}, nil
		}
		if incomplete != "" {
			return controller.BackupExecutionStatus{
				State: backupv1.BackupStateFailed, Message: "Not started: " + incomplete,
			}, nil
		}
		// Last, as the checks above take a while. The sidecars' configuration
		// follows a restore late, so they may still seem to use the path of the
		// Instance.
		if restore, _, err := activeBackupRestore(c); err != nil {
			return controller.BackupExecutionStatus{}, err
		} else if restore != nil {
			return controller.BackupExecutionStatus{
				State:   backupv1.BackupStatePending,
				Message: fmt.Sprintf("Waiting for Restore %q to finish", restore.Name),
			}, nil
		}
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

// restoreNeedsKeeper is why a standalone Instance is refused: the operator
// restores the tables ON CLUSTER, which fails without Keeper.
const restoreNeedsKeeper = "needs Keeper, which the standalone topology does not have; use the replicated topology"

func (p *Provider) SyncRestore(c *controller.Context, restore *backupv1.Restore) (controller.RestoreExecutionStatus, error) {
	// Once started, a restore only follows the operator: when it is over, the
	// sidecars are back on the storage path of the Instance, and its source
	// may be gone.
	if restore.Status.OperatorRestoreRef != nil {
		started := &chiv1.ClickHouseRestore{}
		if found, err := getOptional(c, started, restore.Status.OperatorRestoreRef.Name); err != nil {
			return controller.RestoreExecutionStatus{}, fmt.Errorf("get ClickHouseRestore: %w", err)
		} else if found {
			return mapRestoreStatus(started.Status.OperationStatus), nil
		}
		if state := restore.Status.State; state == backupv1.RestoreStateSucceeded || state == backupv1.RestoreStateFailed {
			return controller.RestoreExecutionStatus{State: state}, nil
		}
	} else if restore.Status.State == backupv1.RestoreStateFailed {
		// Refused before the start. The sidecars no longer follow this Restore,
		// so trying again would make it Pending and move them back and forth.
		return controller.RestoreExecutionStatus{State: restore.Status.State, Message: restore.Status.Message}, nil
	}
	if !layout(c).keeper {
		return controller.RestoreExecutionStatus{
			State: backupv1.RestoreStateFailed, Message: "Restoring " + restoreNeedsKeeper,
		}, nil
	}
	source, err := restoreSourceBackup(c, restore)
	if err != nil {
		return controller.RestoreExecutionStatus{}, err
	}
	if source == nil {
		return controller.RestoreExecutionStatus{
			State: backupv1.RestoreStatePending, Message: "Waiting for the source Backup",
		}, nil
	}
	switch source.Status.State {
	case backupv1.BackupStateFailed, backupv1.BackupStateError:
		return controller.RestoreExecutionStatus{
			State: backupv1.RestoreStateFailed, Message: fmt.Sprintf("Source Backup %q failed", source.Name),
		}, nil
	case backupv1.BackupStateSucceeded:
	default:
		return controller.RestoreExecutionStatus{
			State: backupv1.RestoreStatePending, Message: fmt.Sprintf("Waiting for Backup %q to succeed", source.Name),
		}, nil
	}
	origin := source.Spec.Origin.InstanceRef
	if origin == nil {
		return controller.RestoreExecutionStatus{
			State:   backupv1.RestoreStateFailed,
			Message: "Restoring an imported Backup is not supported yet",
		}, nil
	}

	desired, err := desiredBackupStorageConfig(c)
	if err != nil {
		return controller.RestoreExecutionStatus{}, err
	}
	if desired == nil || desired.Restore == nil || desired.Restore.Name != restore.Name {
		return controller.RestoreExecutionStatus{
			State:   backupv1.RestoreStatePending,
			Message: "Waiting for running backups and earlier restores of the Instance to finish",
		}, nil
	}
	chi := &chiv1.ClickHouseInstallation{}
	if err := c.Get(chi, c.Name()); err != nil {
		if apierrors.IsNotFound(err) {
			return controller.RestoreExecutionStatus{
				State: backupv1.RestoreStatePending, Message: "Waiting for ClickHouseInstallation",
			}, nil
		}
		return controller.RestoreExecutionStatus{}, fmt.Errorf("get ClickHouseInstallation: %w", err)
	}
	if chi.Spec.Backup == nil || chi.Spec.Backup.GetStorageConfigSecretName() != desired.SecretName ||
		!chiInstallation(chi).rolledOut() {
		return controller.RestoreExecutionStatus{
			State: backupv1.RestoreStatePending, Message: "Waiting for the ClickHouse backup sidecars to use the source path",
		}, nil
	}
	// Both record when they first see the sidecars' configuration, so that the
	// two delays run at the same time.
	userReady, err := backupUserReady(c)
	if err != nil {
		return controller.RestoreExecutionStatus{}, err
	}
	pathReady, err := storagePathReady(c, desired)
	if err != nil {
		return controller.RestoreExecutionStatus{}, err
	}
	switch {
	case !pathReady:
		return controller.RestoreExecutionStatus{
			State: backupv1.RestoreStatePending, Message: "Waiting for the ClickHouse backup sidecars to load the source path",
		}, nil
	case !userReady:
		return controller.RestoreExecutionStatus{
			State: backupv1.RestoreStatePending, Message: "Waiting for the ClickHouse user of the backup sidecars",
		}, nil
	}

	backupName := engineBackupName(source)
	if origin.Name != c.Name() {
		more, err := hasMoreShards(c, source, backupName)
		if err != nil {
			return controller.RestoreExecutionStatus{
				State:   backupv1.RestoreStatePending,
				Message: fmt.Sprintf("Waiting to check the shards of Backup %q: %v", source.Name, err),
			}, nil
		}
		if more {
			return controller.RestoreExecutionStatus{
				State: backupv1.RestoreStateFailed,
				Message: fmt.Sprintf("Not started: Backup %q has more shards than the %d of this Instance",
					source.Name, layout(c).shards),
			}, nil
		}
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
		}
		return controllerutil.SetControllerReference(restore, operatorRestore, c.Client().Scheme())
	}); err != nil {
		return controller.RestoreExecutionStatus{}, fmt.Errorf("create or update ClickHouseRestore: %w", err)
	}

	out := mapRestoreStatus(operatorRestore.Status.OperationStatus)
	out.OperatorRestoreRef = backupRef(chiv1.ClickHouseRestoreCRDResourceKind, operatorRestore.Name)
	return out, nil
}

// hasMoreShards reports whether the storage has the backup of a shard that the
// Instance does not have: the operator would restore the others and succeed.
// It refuses a backup that lacks a shard itself.
func hasMoreShards(c *controller.Context, source *backupv1.Backup, name string) (bool, error) {
	store, err := openBackupStore(c, source.Spec.StorageRef.Name)
	if err != nil {
		return false, err
	}
	ctx, cancel := context.WithTimeout(c.Context(), backupStoreCheckTimeout)
	defer cancel()
	objects, err := store.list(ctx, path.Join(source.Status.Path, common.CHIClusterName,
		strconv.Itoa(layout(c).shards), name)+"/", 1)
	return len(objects) > 0, err
}

func (p *Provider) CleanupBackup(c *controller.Context, backup *backupv1.Backup) (bool, error) {
	if scheduleOf(backup) != "" {
		return p.cleanupScheduledBackup(c, backup)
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

func (p *Provider) CleanupRestore(c *controller.Context, restore *backupv1.Restore) (bool, error) {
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

func mapBackupStatus(status chiv1.OperationStatus) controller.BackupExecutionStatus {
	out := controller.BackupExecutionStatus{
		StartedAt: backupCompletedAt(status.StartTime), CompletedAt: backupCompletedAt(status.CompletionTime),
		Message: operationStatusMessage(status),
	}
	switch status.Phase {
	case chiv1.OperationPhaseCompleted:
		out.State = backupv1.BackupStateSucceeded
	case chiv1.OperationPhaseFailed, chiv1.OperationPhaseAborted:
		out.State = backupv1.BackupStateFailed
	case chiv1.OperationPhaseRunning:
		out.State = backupv1.BackupStateRunning
	default:
		out.State = backupv1.BackupStatePending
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
		out.State = backupv1.RestoreStateSucceeded
	case chiv1.OperationPhaseFailed, chiv1.OperationPhaseAborted:
		out.State = backupv1.RestoreStateFailed
	case chiv1.OperationPhaseRunning:
		out.State = backupv1.RestoreStateRunning
	default:
		out.State = backupv1.RestoreStatePending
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

func backupSize(backups []chiv1.StoredBackup) *resource.Quantity {
	var size int64
	for _, backup := range backups {
		size += backup.Size
	}
	if size == 0 {
		return nil
	}
	return resource.NewQuantity(size, resource.BinarySI)
}

func backupRef(kind, name string) *commonv1.TypedObjectRef {
	return &commonv1.TypedObjectRef{
		Group: chiv1.SchemeGroupVersion.Group, Kind: kind, Name: name,
	}
}

func restoreSourceBackup(c *controller.Context, restore *backupv1.Restore) (*backupv1.Backup, error) {
	if restore.Spec.DataSource.Type != backupv1.DataSourceTypeBackup ||
		restore.Spec.DataSource.Backup == nil {
		return nil, fmt.Errorf("only Backup data sources are supported")
	}
	backup := &backupv1.Backup{}
	err := c.Get(backup, restore.Spec.DataSource.Backup.BackupRef.Name)
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get source Backup: %w", err)
	}
	return backup, nil
}

// engineBackupName is the name of the backup in the storage. A schedule names
// its own, and the Backup is named after them.
func engineBackupName(backup *backupv1.Backup) string {
	if backup.UID == "" || scheduleOf(backup) != "" {
		return backup.Name
	}
	sum := sha256.Sum256([]byte(backup.UID))
	return boundedBackupResourceName(backup.Name+"-"+hex.EncodeToString(sum[:5]), chiv1.BackupNameMaxLength)
}

func (p *Provider) BackupWatches() []controller.WatchConfig {
	return []controller.WatchConfig{
		controller.WatchOwned(&chiv1.ClickHouseBackup{}),
		controller.WatchExternal(&chiv1.ClickHouseBackupSchedule{},
			handler.EnqueueRequestsFromMapFunc(enqueueScheduledBackups)),
	}
}

func (p *Provider) RestoreWatches() []controller.WatchConfig {
	return []controller.WatchConfig{controller.WatchOwned(&chiv1.ClickHouseRestore{})}
}

func enqueueRestoreInstance(_ context.Context, obj client.Object) []reconcile.Request {
	restore, ok := obj.(*backupv1.Restore)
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

func (p *Provider) deleteRemoteBackup(c *controller.Context, backup *backupv1.Backup, name string) (bool, error) {
	if p.backupDataDeleter != nil {
		return p.backupDataDeleter(c, backup)
	}
	store, err := openBackupStore(c, backup.Spec.StorageRef.Name)
	if err != nil {
		return false, err
	}
	for shard := 0; shard < layout(c).shards; shard++ {
		prefixes := []string{
			path.Join(backup.Status.Path, common.CHIClusterName, strconv.Itoa(shard), name) + "/",
			path.Join(backup.Status.Path, "object_disks", common.CHIClusterName, strconv.Itoa(shard), name) + "/",
		}
		for _, prefix := range prefixes {
			listed, err := store.list(c.Context(), prefix, 1000)
			if err != nil {
				return false, err
			}
			if len(listed) == 0 {
				continue
			}
			objects := make([]awss3types.ObjectIdentifier, 0, len(listed))
			for _, object := range listed {
				objects = append(objects, awss3types.ObjectIdentifier{Key: object.Key})
			}
			deleted, err := store.client.DeleteObjects(c.Context(), &awss3.DeleteObjectsInput{
				Bucket: aws.String(store.bucket),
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

// backupStoreCheckTimeout bounds a look into the storage before a restore.
const backupStoreCheckTimeout = 20 * time.Second

// backupStore reads and deletes the objects of a BackupStorage.
type backupStore struct {
	client *awss3.Client
	bucket string
}

func openBackupStore(c *controller.Context, name string) (*backupStore, error) {
	storage, err := c.BackupStorage(name)
	if err != nil {
		return nil, fmt.Errorf("get BackupStorage %q: %w", name, err)
	}
	params, storageCredentials, err := openeverestcompat.BackupStorageS3(c, storage)
	if err != nil {
		return nil, fmt.Errorf("decode BackupStorage %q: %w", storage.Name, err)
	}
	storageTLS, err := c.BackupStorageTLS(storage,
		backupclasses.TLSSupport(backupClassName, s3class.ClassName))
	if err != nil {
		return nil, fmt.Errorf("decode BackupStorage %q TLS: %w", storage.Name, err)
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	// The user explicitly opts in through BackupStorage.spec.tls.
	transport.TLSClientConfig = &tls.Config{
		MinVersion: tls.VersionTLS12, InsecureSkipVerify: storageTLS.InsecureSkipVerify, //nolint:gosec
	}
	s3Client := awss3.NewFromConfig(aws.Config{
		Region: params.Region,
		Credentials: aws.NewCredentialsCache(credentials.NewStaticCredentialsProvider(
			storageCredentials.AccessKeyID, storageCredentials.SecretAccessKey, "",
		)),
		HTTPClient: &http.Client{Transport: transport, Timeout: 5 * time.Minute},
	}, func(options *awss3.Options) {
		options.BaseEndpoint = aws.String(params.EndpointURL)
		options.UsePathStyle = params.ForcePathStyle
	})
	return &backupStore{client: s3Client, bucket: storage.Spec.Location.ObjectStore.Bucket}, nil
}

func (s *backupStore) list(ctx context.Context, prefix string, limit int32) ([]awss3types.Object, error) {
	list, err := s.client.ListObjectsV2(ctx, &awss3.ListObjectsV2Input{
		Bucket: aws.String(s.bucket), Prefix: aws.String(prefix), MaxKeys: aws.Int32(limit),
	})
	if err != nil {
		return nil, fmt.Errorf("list backup objects under %q: %w", prefix, err)
	}
	return list.Contents, nil
}
