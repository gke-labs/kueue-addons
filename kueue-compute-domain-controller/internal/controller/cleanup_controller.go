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
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/client-go/tools/events"
	"k8s.io/utils/clock"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"
	nvv1beta1 "sigs.k8s.io/dra-driver-nvidia-gpu/api/nvidia.com/resource/v1beta1"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	"sigs.k8s.io/kueue/pkg/util/roletracker"

	"github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/internal/constants"
	"github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/internal/metrics"
)

const (
	eventReasonTeardownTimeout = "ComputeDomainTeardownTimeout"
	eventActionDeleteCD        = "DeleteComputeDomain"
)

type staleDeleteReason int

const (
	staleDeleteNormal staleDeleteReason = iota
	staleDeleteTeardownTimeout
)

// CleanupOption configures a CleanupReconciler.
type CleanupOption func(*CleanupReconciler)

// WithTeardownTimeout sets the teardown timeout for stale ComputeDomain objects.
func WithTeardownTimeout(d time.Duration) CleanupOption {
	return func(r *CleanupReconciler) {
		r.teardownTimeout = d
	}
}

// CleanupReconcilerWithRoleTracker sets the role tracker that gives the replica_role label of the metrics.
func CleanupReconcilerWithRoleTracker(tracker *roletracker.RoleTracker) CleanupOption {
	return func(r *CleanupReconciler) {
		r.roleTracker = tracker
	}
}

// CleanupReconciler reconciles managed ComputeDomain objects for teardown and orphan cleanup.
type CleanupReconciler struct {
	client          client.Client
	teardownTimeout time.Duration
	clock           clock.PassiveClock
	recorder        events.EventRecorder
	roleTracker     *roletracker.RoleTracker
	conflicts       *conflictTracker
}

var _ reconcile.Reconciler = (*CleanupReconciler)(nil)

// NewCleanupReconciler returns a new CleanupReconciler with the given options.
func NewCleanupReconciler(c client.Client, recorder events.EventRecorder, opts ...CleanupOption) *CleanupReconciler {
	r := &CleanupReconciler{
		client:    c,
		clock:     clock.RealClock{},
		recorder:  recorder,
		conflicts: newConflictTracker(maxFastConflictRetries),
	}
	for _, opt := range opts {
		opt(r)
	}
	return r
}

// +kubebuilder:rbac:groups="",resources=pods,verbs=list;watch

// Reconcile evaluates stale and teardown rules for a managed ComputeDomain.
func (r *CleanupReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	before := r.conflicts.count(req.NamespacedName)
	res, err := r.reconcile(ctx, req)
	if r.conflicts.count(req.NamespacedName) == before {
		r.conflicts.reset(req.NamespacedName)
	}
	return res, err
}

func (r *CleanupReconciler) reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	cd := &nvv1beta1.ComputeDomain{}
	if err := r.client.Get(ctx, req.NamespacedName, cd); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	workloadUID := cd.Labels[constants.WorkloadUIDLabel]
	if workloadUID == "" || !cd.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}

	log := ctrl.LoggerFrom(ctx).WithValues("workloadUID", workloadUID)
	ctx = ctrl.LoggerInto(ctx, log)
	log.V(3).Info("Reconciling ComputeDomain")

	wl, err := r.resolveOwnerWorkload(ctx, cd.Namespace, workloadUID)
	if err != nil {
		return ctrl.Result{}, err
	}

	var check *kueue.AdmissionCheckState
	if wl != nil {
		log = log.WithValues("workload", wl.Name)
		ctx = ctrl.LoggerInto(ctx, log)
		check, err = r.findManagedAdmissionCheck(ctx, wl, cd.Name)
		if err != nil {
			return ctrl.Result{}, err
		}
	} else {
		log.V(3).Info("Owner Workload not found, treating ComputeDomain as stale")
	}

	if !isComputeDomainStale(cd, wl, check) {
		if _, ok := cd.Annotations[constants.TeardownStartedAtAnnotation]; !ok {
			return ctrl.Result{}, nil
		}
		cleared, err := r.clearTeardownStart(ctx, cd)
		if err != nil {
			if apierrors.IsConflict(err) {
				return r.conflicts.handle(ctx, req.NamespacedName, err, "Conflict clearing teardown start annotation, requeuing")
			}
			return ctrl.Result{}, err
		}
		if cleared {
			log.V(3).Info("Cleared teardown start annotation for non-stale ComputeDomain")
		}
		return ctrl.Result{}, nil
	}

	if r.teardownTimeout <= 0 {
		return r.deleteStaleComputeDomain(ctx, wl, cd, staleDeleteNormal)
	}

	var pods corev1.PodList
	if err := r.client.List(
		ctx,
		&pods,
		client.InNamespace(cd.Namespace),
		client.MatchingFields{activePodComputeDomainIndexKey: cd.Name},
		client.Limit(1),
	); err != nil {
		return ctrl.Result{}, fmt.Errorf("listing active Pods for ComputeDomain: %w", err)
	}

	if len(pods.Items) == 0 {
		return r.deleteStaleComputeDomain(ctx, wl, cd, staleDeleteNormal)
	}

	now := r.clock.Now()
	remaining, started := teardownWaitRemaining(cd, now, r.teardownTimeout)
	if !started {
		recorded, err := r.recordTeardownStart(ctx, cd, now)
		if err != nil {
			if apierrors.IsConflict(err) {
				return r.conflicts.handle(ctx, req.NamespacedName, err, "Conflict recording teardown start annotation, requeuing")
			}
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

	return r.deleteStaleComputeDomain(ctx, wl, cd, staleDeleteTeardownTimeout)
}

// SetupWithManager registers the CleanupReconciler with the Manager.
func (r *CleanupReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		Named("computedomain-cleanup").
		WatchesRawSource(source.Kind(
			mgr.GetCache(),
			&nvv1beta1.ComputeDomain{},
			&handler.TypedEnqueueRequestForObject[*nvv1beta1.ComputeDomain]{},
			cleanupComputeDomainPredicate(),
		)).
		WatchesRawSource(source.Kind(
			mgr.GetCache(),
			&kueue.Workload{},
			handler.TypedEnqueueRequestsFromMapFunc(r.mapWorkloadToComputeDomains),
			workloadCleanupPredicate(),
		)).
		WatchesRawSource(source.Kind(
			mgr.GetCache(),
			&kueue.AdmissionCheck{},
			handler.TypedEnqueueRequestsFromMapFunc(r.mapAdmissionCheckToComputeDomains),
			cleanupAdmissionCheckPredicate(),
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
		client.MatchingFields{workloadUIDIndexKey: workloadUID},
	); err != nil {
		return nil, fmt.Errorf("listing Workload by UID: %w", err)
	}
	if len(wlList.Items) == 0 {
		return nil, nil
	}
	return &wlList.Items[0], nil
}

// findManagedAdmissionCheck returns the AdmissionCheckState on wl that this controller owns.
// If wl has multiple checks for this controller, findManagedAdmissionCheck returns a Ready check that names cdName.
// If no check matches, findManagedAdmissionCheck returns nil and no error.
func (r *CleanupReconciler) findManagedAdmissionCheck(
	ctx context.Context,
	wl *kueue.Workload,
	cdName string,
) (*kueue.AdmissionCheckState, error) {
	ownedChecks, err := resolveOwnedChecks(ctx, r.client, wl)
	if err != nil {
		return nil, err
	}
	var matched *kueue.AdmissionCheckState
	for _, owned := range ownedChecks {
		state := &owned.state
		if isReadyCheckForComputeDomain(state, cdName) {
			return state, nil
		}
		if matched == nil {
			matched = state
		}
	}
	return matched, nil
}

func isReadyCheckForComputeDomain(check *kueue.AdmissionCheckState, cdName string) bool {
	return check.State == kueue.CheckStateReady && slices.ContainsFunc(check.PodSetUpdates, func(psu kueue.PodSetUpdate) bool {
		return psu.Labels[constants.PodComputeDomainLabel] == cdName
	})
}

// recordTeardownStart writes now as an RFC3339Nano UTC timestamp in TeardownStartedAtAnnotation on cd
// with optimistic locking.
// If cd does not exist, recordTeardownStart returns false and nil.
// Otherwise, it returns true and nil on success.
func (r *CleanupReconciler) recordTeardownStart(ctx context.Context, cd *nvv1beta1.ComputeDomain, now time.Time) (bool, error) {
	patch := client.MergeFromWithOptions(cd.DeepCopy(), client.MergeFromWithOptimisticLock{})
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

// clearTeardownStart removes TeardownStartedAtAnnotation from cd with optimistic locking.
// If cd does not exist, clearTeardownStart returns false and nil.
// Otherwise, it returns true and nil on success.
func (r *CleanupReconciler) clearTeardownStart(ctx context.Context, cd *nvv1beta1.ComputeDomain) (bool, error) {
	patch := client.MergeFromWithOptions(cd.DeepCopy(), client.MergeFromWithOptimisticLock{})
	delete(cd.Annotations, constants.TeardownStartedAtAnnotation)
	if err := r.client.Patch(ctx, cd, patch); err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		return false, fmt.Errorf("clearing teardown start annotation: %w", err)
	}
	return true, nil
}

// deleteStaleComputeDomain deletes a stale ComputeDomain with a UID precondition.
// On a UID precondition 409 Conflict, it requeues cleanly.
// Otherwise it records delete and orphan metrics, logs the deletion, and emits the deletion
// Event on wl (or on cd for teardown timeout when wl is nil).
func (r *CleanupReconciler) deleteStaleComputeDomain(
	ctx context.Context,
	wl *kueue.Workload,
	cd *nvv1beta1.ComputeDomain,
	reason staleDeleteReason,
) (ctrl.Result, error) {
	deleted, err := deleteComputeDomain(ctx, r.client, cd, r.roleTracker)
	if err != nil {
		if apierrors.IsConflict(err) {
			return r.conflicts.handle(
				ctx,
				client.ObjectKeyFromObject(cd),
				fmt.Errorf("deleting stale ComputeDomain: %w", err),
				"Conflict deleting stale ComputeDomain, requeuing",
			)
		}
		recordComputeDomainDeleteFailed(r.recorder, wl, cd, err)
		return ctrl.Result{}, fmt.Errorf("deleting stale ComputeDomain: %w", err)
	}
	if !deleted {
		return ctrl.Result{}, nil
	}
	orphan := wl == nil && !hasWorkloadOwnerReference(cd)
	ctrl.LoggerFrom(ctx).V(3).Info(
		"Deleted stale ComputeDomain",
		"orphan", orphan,
		"teardownTimedOut", reason == staleDeleteTeardownTimeout,
	)
	if orphan {
		metrics.ReportOrphanCleaned(metrics.OrphanTypeComputeDomain, r.roleTracker)
	}
	if reason == staleDeleteTeardownTimeout {
		if r.recorder != nil {
			var regarding, related client.Object = cd, nil
			if wl != nil {
				regarding, related = wl, cd
			}
			r.recorder.Eventf(
				regarding,
				related,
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
	recordComputeDomainDeleted(r.recorder, wl, cd)
	return ctrl.Result{}, nil
}

// hasWorkloadOwnerReference reports whether cd has an OwnerReference matching its Workload UID label.
func hasWorkloadOwnerReference(cd *nvv1beta1.ComputeDomain) bool {
	workloadUID := cd.Labels[constants.WorkloadUIDLabel]
	if workloadUID == "" {
		return false
	}
	return slices.ContainsFunc(cd.OwnerReferences, func(ref metav1.OwnerReference) bool {
		return string(ref.UID) == workloadUID
	})
}

// mapWorkloadToComputeDomains enqueues all active managed ComputeDomain objects
// that reference wl in the same namespace.
func (r *CleanupReconciler) mapWorkloadToComputeDomains(ctx context.Context, wl *kueue.Workload) []reconcile.Request {
	if wl == nil || wl.UID == "" {
		return nil
	}
	cds, err := listComputeDomainsByWorkloadUID(ctx, r.client, wl.Namespace, wl.UID)
	if err != nil {
		ctrl.LoggerFrom(ctx).Error(err, "Failed to list ComputeDomains for Workload", "workloadUID", wl.UID)
		return nil
	}
	reqs := make([]reconcile.Request, 0, len(cds))
	for i := range cds {
		cd := &cds[i]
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

// mapAdmissionCheckToComputeDomains enqueues active managed ComputeDomains for Workloads
// referencing the deleted AdmissionCheck.
func (r *CleanupReconciler) mapAdmissionCheckToComputeDomains(
	ctx context.Context,
	ac *kueue.AdmissionCheck,
) []reconcile.Request {
	if ac == nil || ac.Name == "" {
		return nil
	}
	var wlList kueue.WorkloadList
	if err := r.client.List(
		ctx,
		&wlList,
		client.MatchingFields{workloadAdmissionCheckIndexKey: ac.Name},
	); err != nil {
		ctrl.LoggerFrom(ctx).Error(err, "Failed to list Workloads for AdmissionCheck", "admissionCheck", ac.Name)
		return nil
	}
	seen := sets.New[reconcile.Request]()
	var reqs []reconcile.Request
	for i := range wlList.Items {
		for _, req := range r.mapWorkloadToComputeDomains(ctx, &wlList.Items[i]) {
			if !seen.Has(req) {
				seen.Insert(req)
				reqs = append(reqs, req)
			}
		}
	}
	return reqs
}

// isComputeDomainStale reports whether cd is stale for wl and check.
// It evaluates the staleness rules in order.
// If any rule matches, isComputeDomainStale returns true.
func isComputeDomainStale(cd *nvv1beta1.ComputeDomain, wl *kueue.Workload, check *kueue.AdmissionCheckState) bool {
	// The Workload is missing, in deletion, finished, evicted, or has no quota reservation.
	if wl == nil || !isEligibleWorkload(wl) {
		return true
	}

	// The Workload has no AdmissionCheck for this controller.
	if check == nil {
		return true
	}

	// The AdmissionCheck is Ready, and its PodSetUpdates do not name cd.
	if check.State == kueue.CheckStateReady {
		return !isReadyCheckForComputeDomain(check, cd.Name)
	}

	// The AdmissionCheck is not Ready. An activated cd is stale unless it was
	// activated for the current Workload resourceVersion, while the Ready update
	// is in progress.
	return isStaleActivatedComputeDomain(cd, wl.ResourceVersion)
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

func cleanupComputeDomainPredicate() predicate.TypedPredicate[*nvv1beta1.ComputeDomain] {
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
			oldTS := e.ObjectOld.Annotations[constants.TeardownStartedAtAnnotation]
			newTS := e.ObjectNew.Annotations[constants.TeardownStartedAtAnnotation]
			teardownChanged := oldTS != newTS && !isValidInitialTeardownTimestamp(oldTS, newTS)
			return e.ObjectOld.Labels[constants.WorkloadUIDLabel] != e.ObjectNew.Labels[constants.WorkloadUIDLabel] ||
				e.ObjectOld.Annotations[constants.ActivatedAnnotation] != e.ObjectNew.Annotations[constants.ActivatedAnnotation] ||
				teardownChanged
		},
		DeleteFunc: func(event.TypedDeleteEvent[*nvv1beta1.ComputeDomain]) bool {
			return false
		},
		GenericFunc: func(event.TypedGenericEvent[*nvv1beta1.ComputeDomain]) bool {
			return false
		},
	}
}

func isValidInitialTeardownTimestamp(oldTS, newTS string) bool {
	if oldTS != "" || newTS == "" {
		return false
	}
	_, err := time.Parse(time.RFC3339Nano, newTS)
	return err == nil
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

func cleanupAdmissionCheckPredicate() predicate.TypedPredicate[*kueue.AdmissionCheck] {
	return predicate.TypedFuncs[*kueue.AdmissionCheck]{
		CreateFunc: func(event.TypedCreateEvent[*kueue.AdmissionCheck]) bool {
			return false
		},
		// spec.controllerName is immutable in Kueue, so an update can never orphan ComputeDomains.
		UpdateFunc: func(event.TypedUpdateEvent[*kueue.AdmissionCheck]) bool {
			return false
		},
		DeleteFunc: func(e event.TypedDeleteEvent[*kueue.AdmissionCheck]) bool {
			return e.Object != nil && e.Object.Spec.ControllerName == constants.ControllerName
		},
		GenericFunc: func(event.TypedGenericEvent[*kueue.AdmissionCheck]) bool {
			return false
		},
	}
}
