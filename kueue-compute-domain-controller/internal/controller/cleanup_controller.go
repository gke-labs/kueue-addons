/*
Copyright 2026 Google LLC

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package controller

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/selection"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	"k8s.io/utils/clock"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"
	nvv1beta1 "sigs.k8s.io/dra-driver-nvidia-gpu/api/nvidia.com/resource/v1beta1"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/internal/constants"
)

const (
	computeDomainWorkloadUIDIndex = "metadata.labels." + constants.WorkloadUIDLabel
	workloadUIDIndex              = "metadata.uid"
	activePodComputeDomainIndex   = "activePod." + constants.PodComputeDomainLabel

	eventReasonTeardownTimeout = "ComputeDomainTeardownTimeout"
	eventActionDeleteCD        = "DeleteComputeDomain"
)

// CleanupOption configures a CleanupReconciler.
type CleanupOption func(*CleanupReconciler)

// WithTeardownTimeout sets the teardown timeout for stale ComputeDomain objects.
func WithTeardownTimeout(d time.Duration) CleanupOption {
	return func(r *CleanupReconciler) {
		r.teardownTimeout = d
	}
}

// WithEventRecorder sets the event recorder for teardown timeout events.
func WithEventRecorder(rec events.EventRecorder) CleanupOption {
	return func(r *CleanupReconciler) {
		r.recorder = rec
	}
}

// CleanupReconciler reconciles managed ComputeDomain objects for teardown and orphan cleanup.
type CleanupReconciler struct {
	client          client.Client
	teardownTimeout time.Duration
	clock           clock.PassiveClock
	recorder        events.EventRecorder
}

var _ reconcile.Reconciler = (*CleanupReconciler)(nil)

// NewCleanupReconciler returns a new CleanupReconciler with the given options.
func NewCleanupReconciler(c client.Client, opts ...CleanupOption) *CleanupReconciler {
	r := &CleanupReconciler{
		client: c,
		clock:  clock.RealClock{},
	}
	for _, opt := range opts {
		opt(r)
	}
	return r
}

// CleanupCacheOptions returns label-filtered manager cache options for
// managed ComputeDomain objects and labeled Pod objects.
// If resyncPeriod is greater than 0, it sets SyncPeriod on ComputeDomain objects.
func CleanupCacheOptions(resyncPeriod time.Duration) (cache.Options, error) {
	cdReq, err := labels.NewRequirement(constants.WorkloadUIDLabel, selection.Exists, nil)
	if err != nil {
		return cache.Options{}, fmt.Errorf("building ComputeDomain label selector: %w", err)
	}
	podReq, err := labels.NewRequirement(constants.PodComputeDomainLabel, selection.Exists, nil)
	if err != nil {
		return cache.Options{}, fmt.Errorf("building Pod label selector: %w", err)
	}

	cdCache := cache.ByObject{
		Label: labels.NewSelector().Add(*cdReq),
	}
	if resyncPeriod > 0 {
		cdCache.SyncPeriod = &resyncPeriod
	}

	return cache.Options{
		ByObject: map[client.Object]cache.ByObject{
			&nvv1beta1.ComputeDomain{}: cdCache,
			&corev1.Pod{}: {
				Label:     labels.NewSelector().Add(*podReq),
				Transform: stripPodForCleanup,
			},
		},
	}, nil
}

// stripPodForCleanup removes Pod fields that cleanup does not use before cache storage.
// It keeps minimal metadata and Status.Phase.
func stripPodForCleanup(obj any) (any, error) {
	pod, ok := obj.(*corev1.Pod)
	if !ok {
		return obj, nil
	}
	pod.Spec = corev1.PodSpec{}
	pod.Status = corev1.PodStatus{
		Phase: pod.Status.Phase,
	}
	pod.Annotations = nil
	pod.ManagedFields = nil
	pod.OwnerReferences = nil
	pod.Finalizers = nil
	return pod, nil
}

// SetupCleanupIndexes registers the field indexes that CleanupReconciler uses.
func SetupCleanupIndexes(ctx context.Context, indexer client.FieldIndexer) error {
	if err := indexer.IndexField(ctx, &nvv1beta1.ComputeDomain{}, computeDomainWorkloadUIDIndex, indexComputeDomainByWorkloadUID); err != nil {
		return fmt.Errorf("indexing ComputeDomain by workload UID: %w", err)
	}
	if err := indexer.IndexField(ctx, &kueue.Workload{}, workloadUIDIndex, indexWorkloadByUID); err != nil {
		return fmt.Errorf("indexing Workload by UID: %w", err)
	}
	if err := indexer.IndexField(ctx, &corev1.Pod{}, activePodComputeDomainIndex, indexActivePodByComputeDomain); err != nil {
		return fmt.Errorf("indexing active Pod by ComputeDomain name: %w", err)
	}
	return nil
}

func indexComputeDomainByWorkloadUID(obj client.Object) []string {
	cd, ok := obj.(*nvv1beta1.ComputeDomain)
	if !ok {
		return nil
	}
	uid := cd.Labels[constants.WorkloadUIDLabel]
	if uid == "" {
		return nil
	}
	return []string{uid}
}

func indexWorkloadByUID(obj client.Object) []string {
	if obj.GetUID() == "" {
		return nil
	}
	return []string{string(obj.GetUID())}
}

func indexActivePodByComputeDomain(obj client.Object) []string {
	pod, ok := obj.(*corev1.Pod)
	if !ok || !isPodActive(pod) {
		return nil
	}
	name := pod.Labels[constants.PodComputeDomainLabel]
	if name == "" {
		return nil
	}
	return []string{name}
}

// Reconcile evaluates stale and teardown rules for a managed ComputeDomain.
func (r *CleanupReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	cd := &nvv1beta1.ComputeDomain{}
	if err := r.client.Get(ctx, req.NamespacedName, cd); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	workloadUID := cd.Labels[constants.WorkloadUIDLabel]
	if workloadUID == "" || !cd.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}

	log := ctrl.LoggerFrom(ctx)
	log.V(3).Info("Reconciling ComputeDomain", "workloadUID", workloadUID)

	wl, err := r.resolveOwnerWorkload(ctx, cd.Namespace, workloadUID)
	if err != nil {
		return ctrl.Result{}, err
	}

	var check *kueue.AdmissionCheckState
	if wl != nil {
		check, err = r.findManagedAdmissionCheck(ctx, wl, cd.Name)
		if err != nil {
			return ctrl.Result{}, err
		}
	} else {
		log.V(3).Info("Owner Workload not found, treating ComputeDomain as stale", "workloadUID", workloadUID)
	}

	if !isComputeDomainStale(cd, wl, check) {
		if _, ok := cd.Annotations[constants.TeardownStartedAtAnnotation]; !ok {
			return ctrl.Result{}, nil
		}
		cleared, err := r.clearTeardownStart(ctx, cd)
		if err != nil {
			return ctrl.Result{}, err
		}
		if cleared {
			log.V(3).Info("Cleared teardown start annotation for non-stale ComputeDomain")
		}
		return ctrl.Result{}, nil
	}

	if r.teardownTimeout <= 0 {
		_, err := r.deleteComputeDomain(ctx, cd)
		return ctrl.Result{}, err
	}

	var pods corev1.PodList
	if err := r.client.List(
		ctx,
		&pods,
		client.InNamespace(cd.Namespace),
		client.MatchingFields{activePodComputeDomainIndex: cd.Name},
		client.Limit(1),
	); err != nil {
		return ctrl.Result{}, fmt.Errorf("listing active Pods for ComputeDomain: %w", err)
	}

	if len(pods.Items) == 0 {
		_, err := r.deleteComputeDomain(ctx, cd)
		return ctrl.Result{}, err
	}

	now := r.clock.Now()
	remaining, started := teardownWaitRemaining(cd, now, r.teardownTimeout)
	if !started {
		recorded, err := r.recordTeardownStart(ctx, cd, now)
		if err != nil {
			return ctrl.Result{}, err
		}
		if !recorded {
			return ctrl.Result{}, nil
		}
		log.V(3).Info("Started teardown wait for stale ComputeDomain", "requeueAfter", remaining)
		return ctrl.Result{RequeueAfter: remaining}, nil
	}
	if remaining > 0 {
		log.V(4).Info("Waiting for active Pods to stop before deleting ComputeDomain", "requeueAfter", remaining)
		return ctrl.Result{RequeueAfter: remaining}, nil
	}

	deleted, err := r.deleteComputeDomain(ctx, cd)
	if err != nil {
		return ctrl.Result{}, err
	}
	if deleted && r.recorder != nil && wl != nil {
		r.recorder.Eventf(
			wl,
			cd,
			corev1.EventTypeWarning,
			eventReasonTeardownTimeout,
			eventActionDeleteCD,
			"Deleted stale ComputeDomain %s after teardown timeout %s with active Pods",
			cd.Name,
			r.teardownTimeout,
		)
	}
	return ctrl.Result{}, nil
}

// SetupWithManager registers the CleanupReconciler with the Manager.
func (r *CleanupReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		Named("computedomain-cleanup").
		WatchesRawSource(source.Kind(
			mgr.GetCache(),
			&nvv1beta1.ComputeDomain{},
			&handler.TypedEnqueueRequestForObject[*nvv1beta1.ComputeDomain]{},
			computeDomainPredicate(),
		)).
		WatchesRawSource(source.Kind(
			mgr.GetCache(),
			&kueue.Workload{},
			handler.TypedEnqueueRequestsFromMapFunc(r.mapWorkloadToComputeDomains),
			workloadCleanupPredicate(),
		)).
		WatchesRawSource(source.Kind(
			mgr.GetCache(),
			&corev1.Pod{},
			handler.TypedEnqueueRequestsFromMapFunc(r.mapPodToComputeDomain),
			podCleanupPredicate(),
		)).
		Complete(r)
}

// resolveOwnerWorkload returns the Workload that matches workloadUID in namespace.
// If no Workload matches, resolveOwnerWorkload returns nil and no error.
func (r *CleanupReconciler) resolveOwnerWorkload(ctx context.Context, namespace, workloadUID string) (*kueue.Workload, error) {
	var wlList kueue.WorkloadList
	if err := r.client.List(
		ctx,
		&wlList,
		client.InNamespace(namespace),
		client.MatchingFields{workloadUIDIndex: workloadUID},
	); err != nil {
		return nil, fmt.Errorf("listing Workload by UID: %w", err)
	}
	if len(wlList.Items) == 0 {
		return nil, nil
	}
	return &wlList.Items[0], nil
}

// findManagedAdmissionCheck returns the AdmissionCheckState on wl that this controller owns.
// If wl has multiple checks for this controller, a Ready check that names cdName wins.
// If no check matches, findManagedAdmissionCheck returns nil and no error.
func (r *CleanupReconciler) findManagedAdmissionCheck(
	ctx context.Context,
	wl *kueue.Workload,
	cdName string,
) (*kueue.AdmissionCheckState, error) {
	var matched *kueue.AdmissionCheckState
	for i := range wl.Status.AdmissionChecks {
		state := &wl.Status.AdmissionChecks[i]
		ac := &kueue.AdmissionCheck{}
		if err := r.client.Get(ctx, types.NamespacedName{Name: string(state.Name)}, ac); err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			return nil, fmt.Errorf("getting AdmissionCheck %q: %w", state.Name, err)
		}
		if ac.Spec.ControllerName != constants.ControllerName {
			continue
		}
		if state.State == kueue.CheckStateReady && slices.ContainsFunc(state.PodSetUpdates, func(psu kueue.PodSetUpdate) bool {
			return psu.Labels[constants.PodComputeDomainLabel] == cdName
		}) {
			return state, nil
		}
		if matched == nil {
			matched = state
		}
	}
	return matched, nil
}

// recordTeardownStart writes now as an RFC3339Nano UTC timestamp in TeardownStartedAtAnnotation on cd.
// If cd does not exist, recordTeardownStart returns false and nil.
// Otherwise, it returns true and nil on success.
func (r *CleanupReconciler) recordTeardownStart(ctx context.Context, cd *nvv1beta1.ComputeDomain, now time.Time) (bool, error) {
	patch := client.MergeFrom(cd.DeepCopy())
	if cd.Annotations == nil {
		cd.Annotations = make(map[string]string, 1)
	}
	cd.Annotations[constants.TeardownStartedAtAnnotation] = now.UTC().Format(time.RFC3339Nano)
	if err := r.client.Patch(ctx, cd, patch); err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		return false, fmt.Errorf("patching teardown start annotation: %w", err)
	}
	return true, nil
}

// clearTeardownStart removes TeardownStartedAtAnnotation from cd.
// If cd does not exist, clearTeardownStart returns false and nil.
// Otherwise, it returns true and nil on success.
func (r *CleanupReconciler) clearTeardownStart(ctx context.Context, cd *nvv1beta1.ComputeDomain) (bool, error) {
	patch := client.MergeFrom(cd.DeepCopy())
	delete(cd.Annotations, constants.TeardownStartedAtAnnotation)
	if err := r.client.Patch(ctx, cd, patch); err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		return false, fmt.Errorf("clearing teardown start annotation: %w", err)
	}
	return true, nil
}

// deleteComputeDomain deletes cd.
// If cd.UID is not empty, deleteComputeDomain sets a UID precondition on the delete request.
// If cd does not exist, deleteComputeDomain returns false and nil.
// Otherwise, it returns true and nil on success.
func (r *CleanupReconciler) deleteComputeDomain(ctx context.Context, cd *nvv1beta1.ComputeDomain) (bool, error) {
	var opts []client.DeleteOption
	if cd.UID != "" {
		opts = append(opts, client.Preconditions{UID: &cd.UID})
	}
	if err := r.client.Delete(ctx, cd, opts...); err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		return false, fmt.Errorf("deleting stale ComputeDomain: %w", err)
	}
	ctrl.LoggerFrom(ctx).V(3).Info("Deleted stale ComputeDomain")
	return true, nil
}

// mapWorkloadToComputeDomains enqueues all active managed ComputeDomain objects
// that reference wl in the same namespace.
func (r *CleanupReconciler) mapWorkloadToComputeDomains(ctx context.Context, wl *kueue.Workload) []reconcile.Request {
	if wl == nil || wl.UID == "" {
		return nil
	}
	var cdList nvv1beta1.ComputeDomainList
	if err := r.client.List(
		ctx,
		&cdList,
		client.InNamespace(wl.Namespace),
		client.MatchingFields{computeDomainWorkloadUIDIndex: string(wl.UID)},
	); err != nil {
		ctrl.LoggerFrom(ctx).Error(err, "Failed to list ComputeDomains for Workload", "workloadUID", wl.UID)
		return nil
	}
	reqs := make([]reconcile.Request, 0, len(cdList.Items))
	for i := range cdList.Items {
		cd := &cdList.Items[i]
		if !cd.DeletionTimestamp.IsZero() {
			continue
		}
		reqs = append(reqs, reconcile.Request{
			Namespace: cd.Namespace,
			Name:      cd.Name,
		})
	}
	return reqs
}

// mapPodToComputeDomain enqueues the ComputeDomain named by the Pod label.
func (r *CleanupReconciler) mapPodToComputeDomain(_ context.Context, pod *corev1.Pod) []reconcile.Request {
	if pod == nil {
		return nil
	}
	cdName := pod.Labels[constants.PodComputeDomainLabel]
	if cdName == "" {
		return nil
	}
	return []reconcile.Request{{
		Namespace: pod.Namespace,
		Name:      cdName,
	}}
}

// isComputeDomainStale reports whether cd is stale for wl and check.
// It evaluates the staleness rules in order.
// If any rule matches, isComputeDomainStale returns true.
func isComputeDomainStale(cd *nvv1beta1.ComputeDomain, wl *kueue.Workload, check *kueue.AdmissionCheckState) bool {
	// The Workload is missing, in deletion, finished, evicted, or has no quota reservation.
	if wl == nil ||
		!wl.DeletionTimestamp.IsZero() ||
		apimeta.IsStatusConditionTrue(wl.Status.Conditions, kueue.WorkloadFinished) ||
		apimeta.IsStatusConditionTrue(wl.Status.Conditions, kueue.WorkloadEvicted) ||
		!apimeta.IsStatusConditionTrue(wl.Status.Conditions, kueue.WorkloadQuotaReserved) {
		return true
	}

	// The Workload has no AdmissionCheck for this controller.
	if check == nil {
		return true
	}

	// The AdmissionCheck is Ready, and its PodSetUpdates do not name cd.
	if check.State == kueue.CheckStateReady {
		return !slices.ContainsFunc(check.PodSetUpdates, func(psu kueue.PodSetUpdate) bool {
			return psu.Labels[constants.PodComputeDomainLabel] == cd.Name
		})
	}

	// The AdmissionCheck is not Ready, and cd has the activated annotation.
	return cd.Annotations[constants.ActivatedAnnotation] == constants.ActivatedAnnotationValue
}

// isPodActive reports whether pod is active for ComputeDomain teardown.
// If pod is nil, isPodActive returns false.
// Otherwise, a Pod is active while its phase is not Succeeded or Failed.
func isPodActive(pod *corev1.Pod) bool {
	if pod == nil {
		return false
	}
	return pod.Status.Phase != corev1.PodSucceeded && pod.Status.Phase != corev1.PodFailed
}

// teardownWaitRemaining returns the remaining wait duration for cd and whether
// TeardownStartedAtAnnotation holds a valid start time.
// It parses RFC3339 timestamps with or without fractional seconds.
// If timeout is 0 or less, teardownWaitRemaining returns 0 and false.
// If the annotation is missing, invalid, or in the future relative to now, it returns timeout and false.
// If the timeout is over, it returns 0 and true.
func teardownWaitRemaining(
	cd *nvv1beta1.ComputeDomain,
	now time.Time,
	timeout time.Duration,
) (remaining time.Duration, started bool) {
	if timeout <= 0 {
		return 0, false
	}
	raw, ok := cd.Annotations[constants.TeardownStartedAtAnnotation]
	if !ok {
		return timeout, false
	}
	startedAt, err := time.Parse(time.RFC3339Nano, raw)
	if err != nil {
		return timeout, false
	}
	elapsed := now.Sub(startedAt)
	if elapsed < 0 {
		return timeout, false
	}
	if elapsed >= timeout {
		return 0, true
	}
	return timeout - elapsed, true
}

func computeDomainPredicate() predicate.TypedPredicate[*nvv1beta1.ComputeDomain] {
	return predicate.TypedFuncs[*nvv1beta1.ComputeDomain]{
		CreateFunc: func(e event.TypedCreateEvent[*nvv1beta1.ComputeDomain]) bool {
			return e.Object != nil &&
				e.Object.Labels[constants.WorkloadUIDLabel] != "" &&
				e.Object.DeletionTimestamp.IsZero()
		},
		UpdateFunc: func(e event.TypedUpdateEvent[*nvv1beta1.ComputeDomain]) bool {
			if e.ObjectOld == nil || e.ObjectNew == nil {
				return false
			}
			if e.ObjectNew.Labels[constants.WorkloadUIDLabel] == "" || !e.ObjectNew.DeletionTimestamp.IsZero() {
				return false
			}
			// Accept identical ResourceVersion so periodic resync triggers reconciliation.
			if e.ObjectOld.ResourceVersion == e.ObjectNew.ResourceVersion {
				return true
			}
			return !maps.Equal(e.ObjectOld.Labels, e.ObjectNew.Labels) ||
				!maps.Equal(e.ObjectOld.Annotations, e.ObjectNew.Annotations)
		},
		DeleteFunc: func(event.TypedDeleteEvent[*nvv1beta1.ComputeDomain]) bool {
			return false
		},
		GenericFunc: func(event.TypedGenericEvent[*nvv1beta1.ComputeDomain]) bool {
			return false
		},
	}
}

func workloadCleanupPredicate() predicate.TypedPredicate[*kueue.Workload] {
	return predicate.TypedFuncs[*kueue.Workload]{
		CreateFunc: func(event.TypedCreateEvent[*kueue.Workload]) bool {
			return false
		},
		UpdateFunc: func(e event.TypedUpdateEvent[*kueue.Workload]) bool {
			if e.ObjectOld == nil || e.ObjectNew == nil {
				return false
			}
			if e.ObjectOld.DeletionTimestamp.IsZero() && !e.ObjectNew.DeletionTimestamp.IsZero() {
				return true
			}
			if apimeta.IsStatusConditionTrue(e.ObjectOld.Status.Conditions, kueue.WorkloadFinished) !=
				apimeta.IsStatusConditionTrue(e.ObjectNew.Status.Conditions, kueue.WorkloadFinished) {
				return true
			}
			if apimeta.IsStatusConditionTrue(e.ObjectOld.Status.Conditions, kueue.WorkloadEvicted) !=
				apimeta.IsStatusConditionTrue(e.ObjectNew.Status.Conditions, kueue.WorkloadEvicted) {
				return true
			}
			if apimeta.IsStatusConditionTrue(e.ObjectOld.Status.Conditions, kueue.WorkloadQuotaReserved) !=
				apimeta.IsStatusConditionTrue(e.ObjectNew.Status.Conditions, kueue.WorkloadQuotaReserved) {
				return true
			}
			return !apiequality.Semantic.DeepEqual(e.ObjectOld.Status.AdmissionChecks, e.ObjectNew.Status.AdmissionChecks)
		},
		DeleteFunc: func(e event.TypedDeleteEvent[*kueue.Workload]) bool {
			return e.Object != nil
		},
		GenericFunc: func(event.TypedGenericEvent[*kueue.Workload]) bool {
			return false
		},
	}
}

func podCleanupPredicate() predicate.TypedPredicate[*corev1.Pod] {
	return predicate.TypedFuncs[*corev1.Pod]{
		CreateFunc: func(event.TypedCreateEvent[*corev1.Pod]) bool {
			return false
		},
		UpdateFunc: func(e event.TypedUpdateEvent[*corev1.Pod]) bool {
			if e.ObjectOld == nil || e.ObjectNew == nil {
				return false
			}
			return e.ObjectNew.Labels[constants.PodComputeDomainLabel] != "" &&
				isPodActive(e.ObjectOld) &&
				!isPodActive(e.ObjectNew)
		},
		DeleteFunc: func(e event.TypedDeleteEvent[*corev1.Pod]) bool {
			return e.Object != nil &&
				e.Object.Labels[constants.PodComputeDomainLabel] != "" &&
				isPodActive(e.Object)
		},
		GenericFunc: func(event.TypedGenericEvent[*corev1.Pod]) bool {
			return false
		},
	}
}
