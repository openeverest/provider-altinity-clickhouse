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
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	chkv1 "github.com/altinity/clickhouse-operator/pkg/apis/clickhouse-keeper.altinity.com/v1"
	chiv1 "github.com/altinity/clickhouse-operator/pkg/apis/clickhouse.altinity.com/v1"
	chtypes "github.com/altinity/clickhouse-operator/pkg/apis/common/types"
	cmapi "github.com/cert-manager/cert-manager/pkg/apis/certmanager/v1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	storagev1 "k8s.io/api/storage/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/yaml"

	backupv1 "github.com/openeverest/openeverest/api/v2/backup/v1"
	"github.com/openeverest/openeverest/api/v2/contract"
	oecorev1 "github.com/openeverest/openeverest/api/v2/core/v1"
	"github.com/openeverest/openeverest/provider-runtime/v2/controller"

	"github.com/openeverest/provider-altinity-clickhouse/definition"
	"github.com/openeverest/provider-altinity-clickhouse/definition/backupclasses"
	"github.com/openeverest/provider-altinity-clickhouse/definition/components"
	"github.com/openeverest/provider-altinity-clickhouse/internal/common"
)

// Compile-time check.
var _ controller.ProviderInterface = (*Provider)(nil)

// Provider implements controller.ProviderInterface for ClickHouse via the Altinity operator.
type Provider struct {
	controller.BaseProvider
	backupDataDeleter func(*controller.Context, *backupv1.Backup) (bool, error)
	// unreplicatedTables replaces the query of the running cluster in tests.
	unreplicatedTables func(*controller.Context) ([]string, error)
	lostTables         *lostTables
	unreplicated       unreplicatedCheck
}

// New creates a new Provider instance.
func New() *Provider {
	lost := &lostTables{}
	p := &Provider{
		lostTables: lost,
		BaseProvider: controller.BaseProvider{
			ProviderName: common.ProviderName,
			SchemeFuncs: []func(*runtime.Scheme) error{
				chiv1.AddToScheme,
				chkv1.AddToScheme,
				backupv1.AddToScheme,
				cmapi.AddToScheme,
				networkingv1.AddToScheme,
				storagev1.AddToScheme,
				// The StatefulSets of the ClickHouse hosts name the shards
				// the cluster has.
				appsv1.AddToScheme,
			},
			// Safe to watch: server-side apply of an unchanged CHI/CHK is a
			// no-op, so operator status/finalizer writes do not loop back.
			WatchConfigs: []controller.WatchConfig{
				controller.WatchOwned(&chiv1.ClickHouseInstallation{}),
				controller.WatchOwned(&chkv1.ClickHouseKeeperInstallation{}),
				// Its status is all that tells of a scheduled backup.
				controller.WatchOwned(&chiv1.ClickHouseBackupSchedule{}),
				// The credentials Secret, so editing a password rotates it. Only
				// this provider's Secrets: other providers' Instances own Secrets
				// too, and the runtime would reconcile those Instances here.
				controller.WatchOwned(&corev1.Secret{}, predicate.NewPredicateFuncs(func(o client.Object) bool {
					return o.GetLabels()[contract.ProviderLabel] == common.ProviderName
				})),
				controller.WatchExternal(&corev1.Secret{},
					handler.EnqueueRequestsFromMapFunc(enqueueBackupOperatorCredentialsInstance)),
				controller.WatchOwned(&networkingv1.NetworkPolicy{}),
				// A LoadBalancer address goes into the server certificate.
				controller.WatchExternal(&corev1.Service{},
					handler.EnqueueRequestsFromMapFunc(instanceForClientService),
					loadBalancerAddressChanged()),
				// Whether clients can connect follows the readiness of the
				// ClickHouse and Keeper pods and the operator's ready mark,
				// which the installations' status does not show.
				controller.WatchExternal(&corev1.Pod{},
					handler.EnqueueRequestsFromMapFunc(instanceForPod),
					podServingChanged()),
				// A volume that Kubernetes creates again for a replica, see
				// keepNewVolumes.
				controller.WatchExternal(&corev1.PersistentVolumeClaim{},
					lost.requeueWith(handler.EnqueueRequestsFromMapFunc(instanceForNewVolume)), created()),
				controller.WatchExternal(&backupv1.Restore{},
					handler.EnqueueRequestsFromMapFunc(enqueueRestoreInstance)),
			},
		},
	}
	p.SetShippedBackupClasses(backupclasses.Shipped())
	return p
}

// Sync applies the resources the selected topology needs.
//
// CHI/CHK are server-side applied on every reconcile, so spec changes on the
// Instance roll out while fields written by the Altinity operator are left
// alone. Sync does not wait for the operator to roll them out: Status reports
// what the operator is doing, which the runtime only asks for once Sync has
// returned without waiting, and the CHI and CHK watches bring the next
// reconcile once the operator is done. Sync waits only where it cannot go on
// by itself: for a certificate to be issued, for the operator to create an
// object, and between the steps of a Keeper TLS switch.
func (p *Provider) Sync(c *controller.Context) error {
	l := log.FromContext(c.Context())
	topology := c.Instance().GetTopologyType()
	l.Info("Syncing ClickHouse instance", "name", c.Name(), "topology", topology)

	if err := seedInstance(c); err != nil {
		return err
	}

	// Provision the application user credentials before creating the CHI so the
	// operator can resolve the referenced Secret on first apply.
	if _, err := ensureCredentials(c); err != nil {
		return fmt.Errorf("ensure credentials: %w", err)
	}

	// Provision TLS certificates before creating the CHI so the operator can
	// mount the server certificate secret. Returns a WaitError until issued.
	if tlsEnabled(c) {
		if err := ensureTLS(c); err != nil {
			return err
		}
	}
	scheduleErr, err := p.syncBackupSchedules(c)
	if err != nil {
		return fmt.Errorf("sync backup schedules: %w", err)
	}
	if err := ensureBackupStorageSecret(c); err != nil {
		return err
	}
	var syncErr error
	switch topology {
	case common.TopologyReplicated:
		syncErr = p.syncReplicated(c)
	default:
		// standalone (and any unknown topology falls through to standalone)
		syncErr = p.syncStandalone(c)
	}

	// Releases before the monitoring contract created a PodMonitor; remove it
	// even while the CHI is still provisioning (syncErr may be a WaitError).
	if err := deleteLegacyPodMonitor(c); err != nil {
		return err
	}
	if err := keepNewVolumes(c); err != nil {
		return err
	}
	if syncErr != nil {
		return syncErr
	}
	return scheduleErr
}

// seedInstance restores the backup of spec.dataSource into a new Instance. The
// Restore exists before the CHI, so that the backup sidecars start with the
// path they are to restore from.
//
// Releases up to 0.6.3 ignored the field, and restoring now would overwrite what
// their Instances hold since. Those have a CHI without the condition, which is
// why a new one gets no CHI before the condition is recorded.
func seedInstance(c *controller.Context) error {
	recorded := c.Instance().Spec.DataSource == nil ||
		meta.FindStatusCondition(c.Instance().Status.Conditions, oecorev1.ConditionDataSourceReady) != nil
	if !recorded {
		found, err := getOptional(c, &chiv1.ClickHouseInstallation{}, c.Name())
		if err != nil {
			return fmt.Errorf("get ClickHouseInstallation: %w", err)
		}
		if found {
			log.FromContext(c.Context()).Info("Ignoring spec.dataSource, as the release that created the Instance did")
			c.SetDataSourceStatus(controller.DataSourceStatus{Done: true, State: controller.DataSourceStateNone})
			return nil
		}
	}
	if _, err := c.ReconcileDataSource(); err != nil {
		return fmt.Errorf("reconcile data source: %w", err)
	}
	if !recorded {
		return controller.WaitForDuration("the data source to be recorded", time.Second)
	}
	return nil
}

// syncStandalone applies the CHI for a single-node deployment.
func (p *Provider) syncStandalone(c *controller.Context) error {
	chi, err := buildCHI(c, layout(c))
	if err != nil {
		return fmt.Errorf("build ClickHouseInstallation: %w", err)
	}
	gate, err := newRolloutGate(c, chi)
	if err != nil {
		return err
	}
	_, err = applyCHI(c, gate, chi)
	return err
}

// syncReplicated applies a CHK (Keeper) + CHI pair.
//
// Keeper TLS switches in steps (see keeperWiring): the CHK and CHI rendered
// here are the next step, and the approval covers the whole switch.
func (p *Provider) syncReplicated(c *controller.Context) error {
	step, target, err := planKeeperWiring(c)
	if err != nil {
		return err
	}
	desiredCHK, err := buildCHKWired(c, step)
	if err != nil {
		return fmt.Errorf("build ClickHouseKeeperInstallation: %w", err)
	}
	desiredCHI, err := buildCHIWired(c, layout(c), step)
	if err != nil {
		return fmt.Errorf("build ClickHouseInstallation: %w", err)
	}
	targetCHK, err := buildCHKWired(c, target)
	if err != nil {
		return fmt.Errorf("build ClickHouseKeeperInstallation: %w", err)
	}
	targetCHI, err := buildCHIWired(c, layout(c), target)
	if err != nil {
		return fmt.Errorf("build ClickHouseInstallation: %w", err)
	}
	gate, err := newRolloutGate(c, targetCHK, targetCHI)
	if err != nil {
		return err
	}

	if _, err := gate.apply(c, desiredCHK, "chk"); err != nil {
		return fmt.Errorf("apply ClickHouseKeeperInstallation: %w", err)
	}
	chk := &chkv1.ClickHouseKeeperInstallation{}
	if err := c.Get(chk, keeperCRName(c.Name())); err != nil {
		return controller.WaitForDuration("waiting for Keeper to initialize", 15*time.Second)
	}
	if err := gate.done(c, "chk", chkInstallation(chk)); err != nil {
		return err
	}

	// ClickHouse needs a Keeper quorum to start, so hold the CHI until Keeper
	// has rolled out.
	if !chkInstallation(chk).rolledOut() {
		log.FromContext(c.Context()).Info("Keeper still rolling out", "name", chk.Name, "status", chk.Status.GetStatus())
		return nil
	}

	rolled, err := applyCHI(c, gate, desiredCHI)
	if err != nil || !rolled {
		return err
	}
	if step != target {
		return controller.WaitForDuration("switching ClickHouse and Keeper to the new Keeper ports", 5*time.Second)
	}
	return nil
}

// applyCHI server-side applies the CHI, unless the rollout gate holds it, and
// reports whether the operator has rolled it out. What follows the rollout,
// removing the certificates of TLS turned off, waits until then.
func applyCHI(c *controller.Context, gate *rolloutGate, chi *chiv1.ClickHouseInstallation) (bool, error) {
	if err := prepareBackupOperatorCredentials(c); err != nil {
		return false, err
	}
	applied, err := gate.apply(c, chi, "chi")
	if err != nil {
		return false, fmt.Errorf("apply ClickHouseInstallation: %w", err)
	}
	if err := ensureBackupOperatorCredentials(c, applied); err != nil {
		return false, err
	}

	current := &chiv1.ClickHouseInstallation{}
	if err := c.Get(current, c.Name()); err != nil {
		return false, controller.WaitForDuration("waiting for Altinity operator to provision ClickHouseInstallation", 15*time.Second)
	}
	if err := gate.done(c, "chi", chiInstallation(current)); err != nil {
		return false, err
	}
	if err := reconcilePlaintextPolicy(c, current); err != nil {
		return false, err
	}
	if !chiInstallation(current).rolledOut() {
		log.FromContext(c.Context()).Info("ClickHouseInstallation still rolling out", "name", current.Name, "status", current.Status.GetStatus())
		return false, nil
	}
	if !tlsEnabled(c) {
		return true, cleanupTLS(c, current)
	}
	return true, nil
}

// Cleanup removes the CHI (and CHK for replicated) when the Instance is deleted.
//
// ClickHouse is torn down before Keeper, so replicas never lose their
// coordination service while shutting down. With the Delete storage reclaim
// policy the leftover PVCs are removed once both are gone (see deletePVCs).
func (p *Provider) Cleanup(c *controller.Context) error {
	l := log.FromContext(c.Context())
	l.Info("Cleaning up ClickHouse instance", "name", c.Name())

	if p.lostTables != nil {
		p.lostTables.forget(c)
	}
	p.unreplicated.forget(c)
	if err := deleteBackupSchedules(c); err != nil {
		return err
	}
	if err := syncReclaimPolicy(c); err != nil {
		return err
	}

	chi := &chiv1.ClickHouseInstallation{ObjectMeta: c.ObjectMeta(c.Name())}
	if err := c.Delete(chi); err != nil {
		return fmt.Errorf("delete ClickHouseInstallation: %w", err)
	}

	if err := deleteLegacyPodMonitor(c); err != nil {
		return err
	}

	credentials := &corev1.Secret{ObjectMeta: c.ObjectMeta(credentialsSecretName(c.Name()))}
	if err := c.Delete(credentials); err != nil {
		return fmt.Errorf("delete credentials secret: %w", err)
	}

	state := &corev1.Secret{ObjectMeta: c.ObjectMeta(rolloutStateName(c.Name()))}
	if err := c.Delete(state); err != nil {
		return fmt.Errorf("delete rollout state secret: %w", err)
	}

	// Also when TLS is off now: certificates of an earlier TLS setting may
	// still be around.
	if err := deleteTLSResources(c); err != nil {
		return err
	}

	if err := waitForDeletion(c, &chiv1.ClickHouseInstallation{}, c.Name()); err != nil {
		return err
	}

	if c.Instance().GetTopologyType() == common.TopologyReplicated {
		keeperName := keeperCRName(c.Name())
		chk := &chkv1.ClickHouseKeeperInstallation{ObjectMeta: c.ObjectMeta(keeperName)}
		if err := c.Delete(chk); err != nil {
			return fmt.Errorf("delete ClickHouseKeeperInstallation: %w", err)
		}
		if err := waitForDeletion(c, &chkv1.ClickHouseKeeperInstallation{}, keeperName); err != nil {
			return err
		}
	}

	if storageReclaimPolicy(c) == common.StorageReclaimPolicyDelete {
		if err := deletePVCs(c); err != nil {
			return err
		}
	}

	l.Info("ClickHouse instance cleaned up", "name", c.Name())
	return nil
}

// syncReclaimPolicy aligns the reclaim policy the operator acts on during
// deletion with the Instance spec. The operator reads it from the volume claim
// templates of the CR being deleted and from the reclaim label of each PVC,
// while the runtime no longer runs Sync once deletion has started: a policy
// change that has not reached the CRs yet — or a CR created before the policy
// existed, which the operator treats as Delete — would otherwise decide the
// fate of the data.
func syncReclaimPolicy(c *controller.Context) error {
	policy := chiv1.PVCReclaimPolicy(storageReclaimPolicy(c))

	chi := &chiv1.ClickHouseInstallation{}
	if err := patchVolumeClaimTemplates(c, chi, c.Name(), policy, func() *chiv1.Templates { return chi.Spec.Templates }); err != nil {
		return err
	}
	chk := &chkv1.ClickHouseKeeperInstallation{}
	if err := patchVolumeClaimTemplates(c, chk, keeperCRName(c.Name()), policy, func() *chiv1.Templates { return chk.Spec.Templates }); err != nil {
		return err
	}

	if err := labelPVCs(c, client.MatchingLabels{common.LabelCHIName: c.Name()}, common.LabelCHIReclaimPolicy, string(policy)); err != nil {
		return err
	}
	return labelPVCs(c, client.MatchingLabels{common.LabelCHKName: keeperCRName(c.Name())}, common.LabelCHKReclaimPolicy, string(policy))
}

// keepNewVolumes labels the PVCs without a reclaim policy as Retain. When a
// replica loses its volume, the StatefulSet controller creates a new PVC, which
// has no such label until the operator reconciles it. Finding it at the end of
// a reconcile that started without it, the operator would delete it: without a
// label the policy is Delete to it, whatever the Instance says.
//
// The policy of the Instance is left to the operator and to syncReclaimPolicy.
// A label that is there is never changed: it may be all that keeps the volume of
// a replica removed under another policy.
func keepNewVolumes(c *controller.Context) error {
	for _, v := range []struct {
		selector client.MatchingLabels
		key      string
	}{
		{client.MatchingLabels{common.LabelCHIName: c.Name()}, common.LabelCHIReclaimPolicy},
		{client.MatchingLabels{common.LabelCHKName: keeperCRName(c.Name())}, common.LabelCHKReclaimPolicy},
	} {
		pvcs := &corev1.PersistentVolumeClaimList{}
		if err := c.List(pvcs, v.selector); err != nil {
			return fmt.Errorf("list PVCs: %w", err)
		}
		for i := range pvcs.Items {
			pvc := &pvcs.Items[i]
			if pvc.Labels[v.key] != "" {
				continue
			}
			patch := client.MergeFrom(pvc.DeepCopy())
			pvc.Labels[v.key] = common.StorageReclaimPolicyRetain
			if err := c.Client().Patch(c.Context(), pvc, patch); client.IgnoreNotFound(err) != nil {
				return fmt.Errorf("label PVC %s: %w", pvc.Name, err)
			}
		}
	}
	return nil
}

// instanceForNewVolume maps a PVC without a reclaim policy to its Instance.
func instanceForNewVolume(_ context.Context, obj client.Object) []reconcile.Request {
	labels := obj.GetLabels()
	name := ""
	if chi := labels[common.LabelCHIName]; chi != "" && labels[common.LabelCHIReclaimPolicy] == "" {
		name = chi
	} else if chk := labels[common.LabelCHKName]; chk != "" && labels[common.LabelCHKReclaimPolicy] == "" {
		name = strings.TrimSuffix(chk, keeperCRName(""))
	}
	if name == "" {
		return nil
	}
	return []reconcile.Request{{NamespacedName: types.NamespacedName{Namespace: obj.GetNamespace(), Name: name}}}
}

// created passes only the events of new objects.
func created() predicate.Predicate {
	return predicate.Funcs{
		UpdateFunc:  func(event.UpdateEvent) bool { return false },
		DeleteFunc:  func(event.DeleteEvent) bool { return false },
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
}

// patchVolumeClaimTemplates sets the reclaim policy on every volume claim
// template of the named CR, if it exists. A JSON patch touches only those
// fields, so nothing else of the operator-owned spec is rewritten.
func patchVolumeClaimTemplates(c *controller.Context, obj client.Object, name string, policy chiv1.PVCReclaimPolicy, templates func() *chiv1.Templates) error {
	if err := c.Get(obj, name); err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
		return fmt.Errorf("get %T %s: %w", obj, name, err)
	}
	t := templates()
	if t == nil {
		return nil
	}

	var ops []map[string]any
	for i, vct := range t.VolumeClaimTemplates {
		if vct.PVCReclaimPolicy == policy {
			continue
		}
		path := fmt.Sprintf("/spec/templates/volumeClaimTemplates/%d", i)
		ops = append(ops,
			// Guard against the list having changed since it was read.
			map[string]any{"op": "test", "path": path + "/name", "value": vct.Name},
			map[string]any{"op": "add", "path": path + "/reclaimPolicy", "value": string(policy)},
		)
	}
	if len(ops) == 0 {
		return nil
	}
	data, err := json.Marshal(ops)
	if err != nil {
		return fmt.Errorf("marshal reclaim policy patch: %w", err)
	}
	if err := c.Client().Patch(c.Context(), obj, client.RawPatch(types.JSONPatchType, data)); err != nil {
		return fmt.Errorf("set reclaim policy on %T %s: %w", obj, name, err)
	}
	return nil
}

// labelPVCs sets the operator's reclaim label on the selected PVCs.
func labelPVCs(c *controller.Context, selector client.MatchingLabels, key, policy string) error {
	pvcs := &corev1.PersistentVolumeClaimList{}
	if err := c.List(pvcs, selector); err != nil {
		return fmt.Errorf("list PVCs: %w", err)
	}
	for i := range pvcs.Items {
		pvc := &pvcs.Items[i]
		if pvc.Labels[key] == policy {
			continue
		}
		patch := client.MergeFrom(pvc.DeepCopy())
		pvc.Labels[key] = policy
		if err := c.Client().Patch(c.Context(), pvc, patch); err != nil {
			return fmt.Errorf("label PVC %s: %w", pvc.Name, err)
		}
	}
	return nil
}

// waitForDeletion returns a WaitError while the named object still exists.
func waitForDeletion(c *controller.Context, obj client.Object, name string) error {
	exists, err := c.Exists(obj, name)
	if err != nil {
		return fmt.Errorf("check %T %s: %w", obj, name, err)
	}
	if exists {
		return controller.WaitForDuration(fmt.Sprintf("waiting for %T %s to be deleted", obj, name), 10*time.Second)
	}
	return nil
}

// deletePVCs removes the ClickHouse and Keeper PVCs of the Instance. The
// operator deletes ClickHouse PVCs itself under the Delete policy, but its
// Keeper controller fails to list namespaced objects when watching all
// namespaces (controller-runtime v0.18 multi-namespace cache) and never
// purges Keeper PVCs. Running after both CRs are gone, this also catches PVCs
// created by a reconcile that was still in flight when deletion started.
func deletePVCs(c *controller.Context) error {
	selectors := []client.MatchingLabels{
		{common.LabelCHIName: c.Name()},
		{common.LabelCHKName: keeperCRName(c.Name())},
	}
	for _, selector := range selectors {
		pvcs := &corev1.PersistentVolumeClaimList{}
		if err := c.List(pvcs, selector); err != nil {
			return fmt.Errorf("list PVCs: %w", err)
		}
		for i := range pvcs.Items {
			if err := c.Delete(&pvcs.Items[i]); err != nil {
				return fmt.Errorf("delete PVC %s: %w", pvcs.Items[i].Name, err)
			}
		}
	}
	return nil
}

// =============================================================================
// Builders
// =============================================================================

// buildCHI constructs a ClickHouseInstallation with the given layout, wired
// to Keeper as the current step of the Keeper TLS switch calls for.
func buildCHI(c *controller.Context, l clusterLayout) (*chiv1.ClickHouseInstallation, error) {
	step, _, err := planKeeperWiring(c)
	if err != nil {
		return nil, err
	}
	return buildCHIWired(c, l, step)
}

// buildCHIWired constructs a ClickHouseInstallation wired to Keeper as given.
func buildCHIWired(c *controller.Context, l clusterLayout, keeper keeperWiring) (*chiv1.ClickHouseInstallation, error) {
	engine := c.Instance().Spec.Components[common.ComponentEngine]
	image, err := resolveImage(c, common.ComponentEngine, engine)
	if err != nil {
		return nil, err
	}
	resources := resolveResources(engine)
	_, storageClass := resolveStorage(engine)
	storageSize, err := engineStorageSize(c, engine)
	if err != nil {
		return nil, err
	}

	settings, err := resolveEngineSettings(c, engine)
	if err != nil {
		return nil, err
	}

	container := corev1.Container{
		Name:  common.ContainerClickHouse,
		Image: image,
		// Named port of the native Prometheus endpoint, published as a monitoring source.
		Ports: []corev1.ContainerPort{
			{Name: common.MetricsPortName, ContainerPort: common.MetricsPort, Protocol: corev1.ProtocolTCP},
		},
		Resources: resources,
	}

	pvcSpec := corev1.PersistentVolumeClaimSpec{
		AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
		Resources:   corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: storageSize}},
	}
	if storageClass != nil {
		pvcSpec.StorageClassName = storageClass
	}

	cluster := &chiv1.Cluster{
		Name: common.CHIClusterName,
		// The operator copies the replicated and Distributed tables onto
		// added hosts, also those of added shards, and enables
		// internal_replication on shards with more than one replica.
		Layout: &chiv1.ChiClusterLayout{
			ShardsCount:   l.shards,
			ReplicasCount: l.replicas,
		},
		Templates: &chiv1.TemplatesList{
			PodTemplate:             common.PodTemplateName,
			DataVolumeClaimTemplate: common.DataVolumeClaimTemplateName,
		},
	}

	podLabels := c.PodLabels(common.ComponentEngine)
	secretName := credentialsSecretName(c.Name())
	username, podAnnotations, err := credentialsForCHI(c, secretName)
	if err != nil {
		return nil, err
	}
	applyInterserverAuth(settings, cluster, secretName)
	podSpec := corev1.PodSpec{Containers: []corev1.Container{container}}
	applySchedulingPolicy(&podSpec, engine.SchedulingPolicy, podLabels)
	spreadWithinShards(&podSpec, engine.SchedulingPolicy, l)

	spec := chiv1.ChiSpec{
		Configuration: &chiv1.Configuration{
			Clusters: []*chiv1.Cluster{cluster},
			Users:    buildUserSettings(secretName, username),
		},
		Templates: &chiv1.Templates{
			PodTemplates: []chiv1.PodTemplate{{
				Name: common.PodTemplateName,
				// The operator copies these onto the pod template only, never onto the
				// StatefulSet selector, so existing clusters roll once and keep their selectors.
				ObjectMeta: metav1.ObjectMeta{Labels: podLabels, Annotations: podAnnotations},
				Spec:       podSpec,
			}},
			VolumeClaimTemplates: []chiv1.VolumeClaimTemplate{{
				Name:              common.DataVolumeClaimTemplateName,
				StorageManagement: storageManagement(c),
				Spec:              pvcSpec,
			}},
		},
	}
	if err := applyBackupToCHI(c, &spec); err != nil {
		return nil, fmt.Errorf("configure operator backup: %w", err)
	}

	if settings != nil {
		spec.Configuration.Settings = settings
	}

	// Wire TLS: mount the server certificate, open the secure ports and run
	// distributed queries over them.
	mode := tlsMode(c)
	switch {
	case mode != definition.TLSModeDisabled:
		applyTLSToCHISpec(&spec, settings, cluster, tlsSecretName(c))
	case keeper.port == common.KeeperSecurePort:
		// TLS is being turned off: until ClickHouse is back on Keeper's
		// plaintext port, it still needs the CA to verify Keeper.
		spec.Configuration.Files = buildTLSFiles(tlsSecretName(c))
	}

	// Wire the root Service exposure (ClusterIP / LoadBalancer / NodePort).
	configureExpose(&spec, engine.Service, mode)

	// Wire Keeper for replicated topology (see keeperZookeeper).
	if l.keeper {
		spec.Configuration.Zookeeper = keeperZookeeper(c, keeper.port)
	}

	return &chiv1.ClickHouseInstallation{
		ObjectMeta: c.ObjectMeta(c.Name()),
		Spec:       spec,
	}, nil
}

// buildCHK constructs the 3-node (Raft quorum) ClickHouseKeeperInstallation
// from the keeper component, whose storage size Validate requires.
// Its ports follow the current step of the Keeper TLS switch.
func buildCHK(c *controller.Context) (*chkv1.ClickHouseKeeperInstallation, error) {
	step, _, err := planKeeperWiring(c)
	if err != nil {
		return nil, err
	}
	return buildCHKWired(c, step)
}

// buildCHKWired constructs the ClickHouseKeeperInstallation serving the
// client ports given. With TLS, Keeper serves the Instance's server
// certificate, also between its nodes.
func buildCHKWired(c *controller.Context, wiring keeperWiring) (*chkv1.ClickHouseKeeperInstallation, error) {
	keeper := c.Instance().Spec.Components[common.ComponentKeeper]
	image, err := resolveImage(c, common.ComponentKeeper, keeper)
	if err != nil {
		return nil, err
	}
	resources := resolveKeeperResources(keeper)
	storageSize, storageClass, err := resolveKeeperStorage(c, keeper)
	if err != nil {
		return nil, err
	}

	container := corev1.Container{
		Name:  common.ContainerKeeper,
		Image: image,
		Ports: []corev1.ContainerPort{
			{Name: common.MetricsPortName, ContainerPort: common.MetricsPort, Protocol: corev1.ProtocolTCP},
		},
		Resources: resources,
	}

	podSpec := corev1.PodSpec{Containers: []corev1.Container{container}}
	engine := c.Instance().Spec.Components[common.ComponentEngine]
	applyKeeperSchedulingPolicy(
		&podSpec,
		engine.SchedulingPolicy,
		keeper.SchedulingPolicy,
		map[string]string{common.LabelCHKName: keeperCRName(c.Name())},
	)

	pvcSpec := corev1.PersistentVolumeClaimSpec{
		AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
		Resources:   corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: storageSize}},
	}
	if storageClass != nil {
		pvcSpec.StorageClassName = storageClass
	}

	chk := &chkv1.ClickHouseKeeperInstallation{
		ObjectMeta: c.ObjectMeta(keeperCRName(c.Name())),
		Spec: chkv1.ChkSpec{
			Configuration: &chkv1.Configuration{
				Settings: metricsSettings(chiv1.NewSettings()),
				Clusters: []*chkv1.Cluster{
					{
						Name: common.CHKClusterName,
						Layout: &chkv1.ChkClusterLayout{
							ReplicasCount: common.KeeperReplicas,
						},
						Templates: &chiv1.TemplatesList{
							PodTemplate:             common.KeeperPodTemplateName,
							DataVolumeClaimTemplate: common.KeeperDataVolumeClaimTemplateName,
						},
					},
				},
			},
			Templates: &chiv1.Templates{
				PodTemplates: []chiv1.PodTemplate{
					{
						Name: common.KeeperPodTemplateName,
						// Counted into status.components; the operator copies these onto
						// the pod template only, never onto the StatefulSet selector.
						ObjectMeta: metav1.ObjectMeta{Labels: c.PodLabels(common.ComponentKeeper)},
						Spec:       podSpec,
					},
				},
				VolumeClaimTemplates: []chiv1.VolumeClaimTemplate{
					{
						Name:              common.KeeperDataVolumeClaimTemplateName,
						StorageManagement: storageManagement(c),
						Spec:              pvcSpec,
					},
				},
			},
		},
	}
	cluster := chk.Spec.Configuration.Clusters[0]
	if wiring.secure {
		cluster.Secure = chtypes.NewStringBool(true)
		chk.Spec.Configuration.Files = buildTLSFiles(tlsSecretName(c))
	}
	if !wiring.plaintext {
		cluster.Insecure = chtypes.NewStringBool(false)
	}
	return chk, nil
}

// =============================================================================
// Helpers
// =============================================================================

// keeperCRName returns the CHK resource name for a given instance.
func keeperCRName(instanceName string) string {
	return instanceName + "-keeper"
}

// configureExpose wires the root ClickHouse Service exposure onto the CHI spec
// based on the engine component's Service configuration. It adds a
// ServiceTemplate (referenced from spec.defaults) that overrides the Service
// type (ClusterIP, LoadBalancer, NodePort), annotations, and — for
// LoadBalancer — the allowed source ranges. When service is nil or the type is
// unset, the operator's default (headless ClusterIP) applies, and a template
// is added only to set the ports for TLS.
//
// tlsMode selects the ports: plaintext without TLS, plaintext and secure with
// preferTLS, and only the secure ones with requireTLS.
func configureExpose(spec *chiv1.ChiSpec, service *oecorev1.Service, tlsMode definition.TLSMode) {
	exposed := service != nil && service.Type != ""
	if !exposed && tlsMode == definition.TLSModeDisabled {
		return
	}

	var ports []corev1.ServicePort
	if tlsMode != definition.TLSModeRequire {
		ports = append(ports,
			corev1.ServicePort{
				Name:       chiv1.ChDefaultHTTPPortName,
				Protocol:   corev1.ProtocolTCP,
				Port:       chiv1.ChDefaultHTTPPortNumber,
				TargetPort: intstr.FromString(chiv1.ChDefaultHTTPPortName),
			},
			corev1.ServicePort{
				Name:       chiv1.ChDefaultTCPPortName,
				Protocol:   corev1.ProtocolTCP,
				Port:       chiv1.ChDefaultTCPPortNumber,
				TargetPort: intstr.FromString(chiv1.ChDefaultTCPPortName),
			},
		)
	}
	if tlsMode != definition.TLSModeDisabled {
		ports = append(ports,
			corev1.ServicePort{
				Name:       chiv1.ChDefaultHTTPSPortName,
				Protocol:   corev1.ProtocolTCP,
				Port:       chiv1.ChDefaultHTTPSPortNumber,
				TargetPort: intstr.FromString(chiv1.ChDefaultHTTPSPortName),
			},
			corev1.ServicePort{
				Name:       chiv1.ChDefaultTLSPortName,
				Protocol:   corev1.ProtocolTCP,
				Port:       chiv1.ChDefaultTLSPortNumber,
				TargetPort: intstr.FromString(chiv1.ChDefaultTLSPortName),
			},
		)
	}

	tmpl := chiv1.ServiceTemplate{
		Name: common.ServiceTemplateName,
		Spec: corev1.ServiceSpec{Ports: ports},
	}
	if exposed {
		tmpl.ObjectMeta.Annotations = service.Annotations
		tmpl.Spec.Type = service.Type
		if service.Type == corev1.ServiceTypeLoadBalancer {
			tmpl.Spec.LoadBalancerSourceRanges = service.LoadBalancerSourceRanges.NormalizedSourceRanges()
		}
	} else {
		// The operator's default Service is headless; clusterIP is immutable,
		// so keep it rather than have the Service recreated.
		tmpl.Spec.Type = corev1.ServiceTypeClusterIP
		tmpl.Spec.ClusterIP = corev1.ClusterIPNone
	}

	if spec.Templates == nil {
		spec.Templates = &chiv1.Templates{}
	}
	spec.Templates.ServiceTemplates = append(spec.Templates.ServiceTemplates, tmpl)

	if spec.Defaults == nil {
		spec.Defaults = &chiv1.Defaults{}
	}
	if spec.Defaults.Templates == nil {
		spec.Defaults.Templates = &chiv1.TemplatesList{}
	}
	spec.Defaults.Templates.ServiceTemplate = common.ServiceTemplateName
}

// resolveImage returns the container image for a component (see
// componentImage).
func resolveImage(c *controller.Context, name string, component oecorev1.ComponentSpec) (string, error) {
	if component.Image != "" {
		return component.Image, nil
	}
	spec, err := c.ProviderSpec()
	if err != nil {
		return "", fmt.Errorf("get provider spec: %w", err)
	}
	return componentImage(spec, c.Instance(), name, component)
}

// componentImage returns the container image for a component of instance: an
// explicit image, else the component's version, else the version the
// Instance's bundle pins for it (the runtime only fills in versions of
// components present in spec.components, and only after Validate), else the
// type's default.
func componentImage(
	spec *oecorev1.ProviderSpec,
	instance *oecorev1.Instance,
	name string,
	component oecorev1.ComponentSpec,
) (string, error) {
	if component.Image != "" {
		return component.Image, nil
	}
	version := component.Version
	if version == "" {
		if bundleName := controller.EffectiveVersionBundleName(spec, instance); bundleName != "" {
			if bundle, err := controller.ResolveVersionBundle(spec, bundleName); err == nil {
				version = bundle.Components[name]
			}
		}
	}
	if version != "" {
		if img := controller.GetImageForVersion(spec, name, version); img != "" {
			return img, nil
		}
	}
	if img := controller.GetDefaultImageForComponent(spec, name); img != "" {
		return img, nil
	}
	return "", fmt.Errorf("no image found for the %s component", name)
}

// resolveResources returns the engine's CPU and memory requirements (see
// resourceRequirements). The provider sets no capacity of its own: an
// engine without resources runs without requests or limits.
func resolveResources(engine oecorev1.ComponentSpec) corev1.ResourceRequirements {
	return resourceRequirements(engine.Resources)
}

// resolveStorage returns the engine's storage size, zero when the Instance
// sets none, and its optional storage class. Validate requires the size; see
// engineStorageSize for an Instance stored without one.
func resolveStorage(engine oecorev1.ComponentSpec) (size resource.Quantity, storageClass *string) {
	if engine.Storage == nil {
		return
	}
	size = engine.Storage.Size.DeepCopy()
	storageClass = engine.Storage.StorageClass
	return
}

// resolveKeeperResources returns the Keeper CPU and memory requirements (see
// resourceRequirements): none when the keeper component sets none.
func resolveKeeperResources(keeper oecorev1.ComponentSpec) corev1.ResourceRequirements {
	return resourceRequirements(keeper.Resources)
}

// resourceRequirements returns the CPU and memory requests and limits a
// component declares. An unset request equals the limit, so a component that
// sets only limits gets the Guaranteed QoS class. Nothing is filled in
// otherwise: a resource without a limit has none, and a zero value counts
// as unset.
func resourceRequirements(declared *corev1.ResourceRequirements) corev1.ResourceRequirements {
	var out corev1.ResourceRequirements
	if declared == nil {
		return out
	}
	set := func(list *corev1.ResourceList, name corev1.ResourceName, q resource.Quantity) {
		if *list == nil {
			*list = corev1.ResourceList{}
		}
		(*list)[name] = q.DeepCopy()
	}
	for _, name := range []corev1.ResourceName{corev1.ResourceCPU, corev1.ResourceMemory} {
		limit, hasLimit := declared.Limits[name]
		hasLimit = hasLimit && !limit.IsZero()
		request, hasRequest := declared.Requests[name]
		hasRequest = hasRequest && !request.IsZero()
		if hasLimit {
			set(&out.Limits, name, limit)
		}
		switch {
		case hasRequest:
			set(&out.Requests, name, request)
		case hasLimit:
			set(&out.Requests, name, limit)
		}
	}
	return out
}

// engineStorageSize returns the size of the engine's volumes: the Instance's.
// Validate requires it, but the runtime keeps applying a generation it synced
// before when Validate now rejects it, reporting a SpecOutdated notice
// (openeverest/openeverest#4099). An Instance stored without a size, before
// the size was required, keeps the size of its deployed volumes, so that
// nothing is resized.
//
// LEGACY: drop the fallback once no Instance can predate the required size.
func engineStorageSize(c *controller.Context, engine oecorev1.ComponentSpec) (resource.Quantity, error) {
	if size, _ := resolveStorage(engine); !size.IsZero() {
		return size, nil
	}
	current := &chiv1.ClickHouseInstallation{}
	found, err := getOptional(c, current, c.Name())
	if err != nil {
		return resource.Quantity{}, fmt.Errorf("read current ClickHouseInstallation: %w", err)
	}
	if found {
		if vct := dataVolumeClaimTemplate(current); vct != nil {
			if size, ok := vct.Spec.Resources.Requests[corev1.ResourceStorage]; ok && !size.IsZero() {
				logLegacyStorageSize(c, enginePath, size)
				return size.DeepCopy(), nil
			}
		}
	}
	return resource.Quantity{}, errors.New(storageSizeRequiredMessage(common.ComponentEngine))
}

// resolveKeeperStorage returns the Keeper volume size and StorageClass. The
// size is the keeper component's; one stored without a size keeps the size
// of the deployed Keeper's volumes, as for engineStorageSize. An unset class
// keeps the one the deployed Keeper uses (volumes cannot move to another
// class, and Keepers created before the keeper component existed always
// used the cluster default), and otherwise follows the engine's.
func resolveKeeperStorage(c *controller.Context, keeper oecorev1.ComponentSpec) (resource.Quantity, *string, error) {
	var size resource.Quantity
	if keeper.Storage != nil {
		size = keeper.Storage.Size.DeepCopy()
	}

	current := &chkv1.ClickHouseKeeperInstallation{}
	found, err := getOptional(c, current, keeperCRName(c.Name()))
	if err != nil {
		return size, nil, fmt.Errorf("read current ClickHouseKeeperInstallation: %w", err)
	}
	var vct *chiv1.VolumeClaimTemplate
	if found {
		vct = keeperVolumeClaimTemplate(current)
	}
	if size.IsZero() {
		// LEGACY: see engineStorageSize.
		deployed, ok := resource.Quantity{}, false
		if vct != nil {
			deployed, ok = vct.Spec.Resources.Requests[corev1.ResourceStorage]
		}
		if !ok || deployed.IsZero() {
			return size, nil, errors.New(storageSizeRequiredMessage(common.ComponentKeeper))
		}
		logLegacyStorageSize(c, keeperPath, deployed)
		size = deployed.DeepCopy()
	}
	if keeper.Storage != nil && keeper.Storage.StorageClass != nil {
		return size, keeper.Storage.StorageClass, nil
	}
	if vct != nil {
		return size, vct.Spec.StorageClassName, nil
	}
	_, engineClass := resolveStorage(c.Instance().Spec.Components[common.ComponentEngine])
	return size, engineClass, nil
}

// storageSizeRequiredMessage is Validate's error for a component without a
// storage size. On an Instance stored without one, the runtime reports it as
// the SpecOutdated notice, so it says what happens to such an Instance too.
func storageSizeRequiredMessage(component string) string {
	preset := "clickhouse-standalone or clickhouse-replicated"
	example := "25Gi"
	if component == common.ComponentKeeper {
		preset, example = "clickhouse-replicated", "10Gi"
	}
	return fmt.Sprintf("set the size of the %s volumes, for example %s: there is no default, since it depends on "+
		"your data. The default presets (%s) carry one. An Instance stored without it keeps the size its volumes "+
		"have, but a change to it is applied only once it sets the size", component, example, preset)
}

// logLegacyStorageSize logs the size an Instance stored without a storage
// size keeps, for its owner to write into the Instance.
func logLegacyStorageSize(c *controller.Context, path *field.Path, size resource.Quantity) {
	log.FromContext(c.Context()).Info("The Instance sets no storage size; keeping the size of the deployed volumes. "+
		"Set it in the Instance to change the Instance again.",
		"field", path.Child("storage", "size").String(), "size", size.String())
}

func keeperVolumeClaimTemplate(chk *chkv1.ClickHouseKeeperInstallation) *chiv1.VolumeClaimTemplate {
	if chk.Spec.Templates == nil {
		return nil
	}
	for i := range chk.Spec.Templates.VolumeClaimTemplates {
		if chk.Spec.Templates.VolumeClaimTemplates[i].Name == common.KeeperDataVolumeClaimTemplateName {
			return &chk.Spec.Templates.VolumeClaimTemplates[i]
		}
	}
	return nil
}

// storageReclaimPolicy returns the engine's storage reclaim policy. Retention is
// opt-in: unset means Delete. Parameters that cannot be read and unknown values
// keep the data.
func storageReclaimPolicy(c *controller.Context) string {
	engine := c.Instance().Spec.Components[common.ComponentEngine]
	var params components.ClickHouseParameters
	if engine.Parameters != nil && engine.Parameters.Raw != nil {
		if err := c.DecodeComponentParameters(engine, &params); err != nil {
			return common.StorageReclaimPolicyRetain
		}
	}
	if params.StorageReclaimPolicy == "" ||
		strings.EqualFold(params.StorageReclaimPolicy, common.StorageReclaimPolicyDelete) {
		return common.StorageReclaimPolicyDelete
	}
	return common.StorageReclaimPolicyRetain
}

// storageManagement sets the reclaim policy on a volume claim template. The
// operator sets no owner references on the PVCs; it deletes them on Instance
// deletion or replica removal only when the policy is Delete. The same policy
// applies to Keeper, because retained ClickHouse data whose replication
// metadata is gone from Keeper comes back read-only.
func storageManagement(c *controller.Context) chiv1.StorageManagement {
	return chiv1.StorageManagement{PVCReclaimPolicy: chiv1.PVCReclaimPolicy(storageReclaimPolicy(c))}
}

// metricsSettings turns the native Prometheus endpoint on in the settings of
// ClickHouse or Keeper.
func metricsSettings(settings *chiv1.Settings) *chiv1.Settings {
	settings.SetIfNotExists("prometheus/endpoint", chiv1.NewSettingScalar(common.MetricsPath))
	settings.SetIfNotExists("prometheus/port", chiv1.NewSettingScalar(strconv.Itoa(common.MetricsPort)))
	settings.SetIfNotExists("prometheus/metrics", chiv1.NewSettingScalar("true"))
	settings.SetIfNotExists("prometheus/events", chiv1.NewSettingScalar("true"))
	settings.SetIfNotExists("prometheus/asynchronous_metrics", chiv1.NewSettingScalar("true"))
	settings.SetIfNotExists("prometheus/status_info", chiv1.NewSettingScalar("true"))
	return settings
}

// resolveEngineSettings builds the ClickHouse server settings rendered into
// config.d. It always enables the native Prometheus endpoint and layers the
// user-supplied configuration on top (user values win on conflict).
func resolveEngineSettings(c *controller.Context, engine oecorev1.ComponentSpec) (*chiv1.Settings, error) {
	var params components.ClickHouseParameters
	_ = c.TryDecodeComponentParameters(engine, &params)

	settings := chiv1.NewSettings()
	if cfg := strings.TrimSpace(params.Configuration); cfg != "" {
		if err := yaml.Unmarshal([]byte(cfg), settings); err != nil {
			return nil, fmt.Errorf("parse engine configuration: %w", err)
		}
	}

	metricsSettings(settings)

	return settings, nil
}

// credentialsForCHI returns the administrative username and the pod
// annotations that roll ClickHouse when a credential changes. Before the
// credentials Secret exists the defaults apply.
func credentialsForCHI(c *controller.Context, secretName string) (string, map[string]string, error) {
	secret := &corev1.Secret{}
	found, err := getSecretUncached(c, secretName, secret)
	if err != nil || !found {
		return common.AppUserName, nil, err
	}
	username := common.AppUserName
	if v := string(secret.Data[common.CredentialsKeyUsername]); v != "" {
		username = v
	}
	return username, map[string]string{credentialsRevisionAnnotation: credentialsRevision(secret)}, nil
}

// readCredentials reads the generated application user credentials. On any error
// it falls back to the app username with an empty password so Status still
// reports connection details rather than failing the reconcile.
func readCredentials(c *controller.Context) (username, password string) {
	username = common.AppUserName
	secret := &corev1.Secret{}
	if err := c.Get(secret, credentialsSecretName(c.Name())); err != nil {
		return username, ""
	}
	if v, ok := secret.Data[common.CredentialsKeyUsername]; ok && len(v) > 0 {
		username = string(v)
	}
	return username, string(secret.Data[common.CredentialsKeyPassword])
}
