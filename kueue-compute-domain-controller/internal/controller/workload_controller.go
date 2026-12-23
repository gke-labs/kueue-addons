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
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	resourcev1 "k8s.io/api/resource/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/rand"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/client-go/tools/events"
	"k8s.io/utils/clock"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"
	nvv1beta1 "sigs.k8s.io/dra-driver-nvidia-gpu/api/nvidia.com/resource/v1beta1"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	kueueac "sigs.k8s.io/kueue/client-go/applyconfiguration/kueue/v1beta2"
	"sigs.k8s.io/kueue/pkg/util/api"
	"sigs.k8s.io/kueue/pkg/util/roletracker"

	"github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/internal/config"
	"github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/internal/constants"
	"github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/internal/metrics"
)

const (
	defaultClaimTemplateTimeout       = 30 * time.Second
	retryBackoffBaseSeconds     int32 = 60
	retryBackoffMaxSeconds      int32 = 3600
	maxCreateAttempts                 = 5
	maxFieldManagerLen                = 128

	msgNoManagedResources       = "No PodSets request managed resources"
	msgDuplicateAdmissionChecks = "Workload has multiple AdmissionChecks managed by " + constants.ControllerName + "; at most one is supported"

	eventReasonDuplicateAdmissionChecks = "DuplicateAdmissionChecks"
	eventActionValidateChecks           = "ValidateAdmissionChecks"
	eventReasonClaimTemplateNotReady    = "ClaimTemplateNotReady"
	eventActionWaitForClaimTemplate     = "WaitForClaimTemplate"
	eventReasonPendingTimeout           = "AdmissionCheckPendingTimeout"
	eventActionRetryCheck               = "RetryAdmissionCheck"

	eventReasonComputeDomainCreated      = "ComputeDomainCreated"
	eventReasonComputeDomainCreateFailed = "ComputeDomainCreateFailed"
	eventActionCreateCD                  = "CreateComputeDomain"
)

var errComputeDomainNameCollision = errors.New("failed to allocate unique ComputeDomain name")

// WorkloadReconcilerOption configures optional dependencies on WorkloadReconciler.
type WorkloadReconcilerOption func(*WorkloadReconciler)

// WithClaimTemplateTimeout sets how long to wait for the driver's ResourceClaimTemplate
// after ComputeDomain creation before treating it as delayed (checking uncached for collisions,
// emitting a Warning Event, and requeuing periodically).
func WithClaimTemplateTimeout(d time.Duration) WorkloadReconcilerOption {
	return func(r *WorkloadReconciler) {
		if d > 0 {
			r.claimTemplateTimeout = d
		}
	}
}

// WithPendingTimeout sets how long a managed AdmissionCheck on a Workload with
// reserved quota may remain Pending before transitioning to Retry.
// A zero duration disables the timeout; negative values are ignored.
func WithPendingTimeout(d time.Duration) WorkloadReconcilerOption {
	return func(r *WorkloadReconciler) {
		if d >= 0 {
			r.pendingTimeout = d
		}
	}
}

// WithRoleTracker sets the role tracker that gives the replica_role label of the metrics.
func WithRoleTracker(tracker *roletracker.RoleTracker) WorkloadReconcilerOption {
	return func(r *WorkloadReconciler) {
		r.roleTracker = tracker
	}
}

func withClock(c clock.PassiveClock) WorkloadReconcilerOption {
	return func(r *WorkloadReconciler) {
		r.clock = c
	}
}

func withRandSuffix(fn func() string) WorkloadReconcilerOption {
	return func(r *WorkloadReconciler) {
		r.randSuffix = fn
	}
}

// WorkloadReconciler creates and activates one ComputeDomain per Kueue Workload
// quota reservation before marking the ComputeDomain AdmissionCheck Ready.
type WorkloadReconciler struct {
	client               client.Client
	apiReader            client.Reader
	recorder             events.EventRecorder
	managedResources     sets.Set[corev1.ResourceName]
	clock                clock.PassiveClock
	randSuffix           func() string
	claimTemplateTimeout time.Duration
	pendingTimeout       time.Duration
	roleTracker          *roletracker.RoleTracker
}

var _ reconcile.Reconciler = (*WorkloadReconciler)(nil)

// NewWorkloadReconciler returns a new WorkloadReconciler.
func NewWorkloadReconciler(
	c client.Client,
	apiReader client.Reader,
	recorder events.EventRecorder,
	managedResources sets.Set[corev1.ResourceName],
	opts ...WorkloadReconcilerOption,
) *WorkloadReconciler {
	r := &WorkloadReconciler{
		client:               c,
		apiReader:            apiReader,
		recorder:             recorder,
		managedResources:     managedResources.Clone(),
		clock:                clock.RealClock{},
		randSuffix:           func() string { return rand.String(computeDomainSuffixLen) },
		claimTemplateTimeout: defaultClaimTemplateTimeout,
		pendingTimeout:       config.DefaultPendingTimeout,
	}
	for _, opt := range opts {
		opt(r)
	}
	return r
}

// +kubebuilder:rbac:groups=kueue.x-k8s.io,resources=workloads,verbs=get;list;watch
// +kubebuilder:rbac:groups=kueue.x-k8s.io,resources=workloads/status,verbs=patch
// +kubebuilder:rbac:groups=resource.nvidia.com,resources=computedomains,verbs=get;list;watch;create;patch;delete
// +kubebuilder:rbac:groups=resource.k8s.io,resources=resourceclaimtemplates,verbs=get;list;watch
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch

// Reconcile ensures an eligible Workload with a Pending ComputeDomain AdmissionCheck
// has an activated ComputeDomain and corresponding ResourceClaimTemplate before marking
// the check Ready with PodSetUpdates.
func (r *WorkloadReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	wl := &kueue.Workload{}
	if err := r.client.Get(ctx, req.NamespacedName, wl); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !isEligibleWorkload(wl) || !hasPendingAdmissionCheck(wl) {
		return ctrl.Result{}, nil
	}

	ownedChecks, err := resolveOwnedChecks(ctx, r.client, wl)
	if err != nil {
		return ctrl.Result{}, err
	}
	if len(ownedChecks) == 0 {
		return ctrl.Result{}, nil
	}
	if len(ownedChecks) > 1 {
		return ctrl.Result{}, r.handleDuplicateChecks(ctx, wl, ownedChecks)
	}

	owned := ownedChecks[0]
	check := owned.state
	if check.State != kueue.CheckStatePending {
		return ctrl.Result{}, nil
	}

	if owned.parametersUnsupported {
		cds, err := listComputeDomainsByWorkloadUID(ctx, r.client, wl.Namespace, wl.UID)
		if err != nil {
			return ctrl.Result{}, err
		}
		if err := r.deleteActiveUnactivatedComputeDomains(ctx, wl, cds, "unsupported-parameters"); err != nil {
			return ctrl.Result{}, err
		}
		return r.waitPendingOrRetry(ctx, wl, check, nil, conditionMessageParametersNotSupported)
	}

	log := ctrl.LoggerFrom(ctx)
	log.V(3).Info("Reconciling Workload AdmissionCheck", "admissionCheck", check.Name)

	cds, err := listComputeDomainsByWorkloadUID(ctx, r.client, wl.Namespace, wl.UID)
	if err != nil {
		return ctrl.Result{}, err
	}

	if staleCD := findStaleActivatedComputeDomain(cds, ComputeActivationKey(wl, &check)); staleCD != nil {
		msg := fmt.Sprintf("Waiting for stale ComputeDomain %q teardown", staleCD.Name)
		return r.waitPendingOrRetry(ctx, wl, check, cds, msg)
	}

	activeCDs, deletingCD := partitionCurrentComputeDomains(cds)

	selectedPodSets := selectManagedPodSets(wl, r.managedResources)
	if len(selectedPodSets) == 0 {
		if err := deleteActiveComputeDomains(ctx, r.client, r.recorder, wl, activeCDs, "unneeded", r.roleTracker); err != nil {
			return ctrl.Result{}, err
		}
		applied, err := r.markCheckReady(ctx, wl, check, msgNoManagedResources, nil)
		if err != nil || !applied {
			return ctrl.Result{}, err
		}
		log.V(3).Info("Marked AdmissionCheck Ready without ComputeDomain because no PodSets request managed resources", "admissionCheck", check.Name)
		return ctrl.Result{}, nil
	}

	if len(activeCDs) > 0 {
		// activeCDs is sorted oldest-first by partitionCurrentComputeDomains;
		// keep activeCDs[0] and delete any extra duplicates.
		err := deleteActiveComputeDomains(ctx, r.client, r.recorder, wl, activeCDs[1:], "duplicate", r.roleTracker)
		if err != nil {
			return ctrl.Result{}, err
		}
		return r.reconcileClaimTemplate(ctx, wl, check, activeCDs[0], selectedPodSets)
	}
	if deletingCD != nil {
		msg := fmt.Sprintf("Waiting for deleting ComputeDomain %q to finish", deletingCD.Name)
		return r.waitPendingOrRetry(ctx, wl, check, cds, msg)
	}

	// The cache can miss a ComputeDomain that this reconciler just created.
	// This direct API read prevents a duplicate.
	uncachedCDs, err := listComputeDomainsByWorkloadUIDLabel(ctx, r.apiReader, wl.Namespace, wl.UID)
	if err != nil {
		return ctrl.Result{}, err
	}
	if len(uncachedCDs) > 0 {
		remaining, hasTimeout := r.pendingRemaining(wl, check)
		if hasTimeout && remaining <= 0 {
			msg := fmt.Sprintf("Waiting for ComputeDomain %q to appear in cache", uncachedCDs[0].Name)
			return r.retryPendingCheck(ctx, wl, check, uncachedCDs, msg)
		}
		log.V(3).Info("ComputeDomain already exists in API server before cache sync, deferring creation", "computeDomain", uncachedCDs[0].Name)
		// The watch event triggers the next reconcile. claimTemplateTimeout is a fallback.
		return ctrl.Result{RequeueAfter: capRequeueAfter(r.claimTemplateTimeout, remaining, hasTimeout)}, nil
	}

	remaining, hasTimeout := r.pendingRemaining(wl, check)
	if hasTimeout && remaining <= 0 {
		return r.retryPendingCheck(ctx, wl, check, nil, "Waiting to create ComputeDomain")
	}

	cd, err := r.createComputeDomain(ctx, wl)
	if err != nil {
		return ctrl.Result{}, err
	}
	if check.Message != "" {
		msg := fmt.Sprintf("Waiting for ResourceClaimTemplate %q", cd.Name)
		if _, err := r.updatePendingCheckMessage(ctx, wl, check, msg); err != nil {
			return ctrl.Result{}, err
		}
	}
	return ctrl.Result{RequeueAfter: capRequeueAfter(r.claimTemplateTimeout, remaining, hasTimeout)}, nil
}

func (r *WorkloadReconciler) deleteActiveUnactivatedComputeDomains(
	ctx context.Context,
	wl *kueue.Workload,
	cds []nvv1beta1.ComputeDomain,
	reason string,
) error {
	var unactivated []*nvv1beta1.ComputeDomain
	for i := range cds {
		cd := &cds[i]
		if cd.DeletionTimestamp.IsZero() && cd.Annotations[constants.ActivatedAnnotation] == "" {
			unactivated = append(unactivated, cd)
		}
	}
	return deleteActiveComputeDomains(ctx, r.client, r.recorder, wl, unactivated, reason, r.roleTracker)
}

// handleDuplicateChecks removes unactivated ComputeDomains for wl and transitions all
// Pending owned checks to Rejected with a diagnostic message and Warning event when a
// Workload references more than one managed AdmissionCheck.
func (r *WorkloadReconciler) handleDuplicateChecks(
	ctx context.Context,
	wl *kueue.Workload,
	ownedChecks []ownedAdmissionCheck,
) error {
	cds, err := listComputeDomainsByWorkloadUID(ctx, r.client, wl.Namespace, wl.UID)
	if err != nil {
		return err
	}
	if err := r.deleteActiveUnactivatedComputeDomains(ctx, wl, cds, "duplicate-checks"); err != nil {
		return err
	}

	now := metav1.NewTime(r.clock.Now())
	var appliedAny bool
	var applyErr error
	for i := range ownedChecks {
		check := ownedChecks[i].state
		if check.State != kueue.CheckStatePending {
			continue
		}
		checkApply := kueueac.AdmissionCheckState().
			WithName(check.Name).
			WithState(kueue.CheckStateRejected).
			WithLastTransitionTime(now).
			WithMessage(msgDuplicateAdmissionChecks)
		applied, err := r.applyCheckState(ctx, wl, checkApply)
		if err != nil {
			applyErr = err
			break
		}
		if !applied {
			break
		}
		appliedAny = true
	}
	if appliedAny {
		ctrl.LoggerFrom(ctx).V(3).Info(
			"Rejected duplicate AdmissionChecks",
			"admissionCheckCount", len(ownedChecks),
		)
		if r.recorder != nil {
			r.recorder.Eventf(
				wl,
				nil,
				corev1.EventTypeWarning,
				eventReasonDuplicateAdmissionChecks,
				eventActionValidateChecks,
				"Workload has %d AdmissionChecks managed by %s; at most one is supported",
				len(ownedChecks),
				constants.ControllerName,
			)
		}
	}
	return applyErr
}

// createComputeDomain creates a ComputeDomain for wl.
// It counts one success or one error in computedomains_created_total and emits an Event on wl.
// A candidate name that collides is retried and is not counted.
func (r *WorkloadReconciler) createComputeDomain(ctx context.Context, wl *kueue.Workload) (*nvv1beta1.ComputeDomain, error) {
	cd, err := r.createComputeDomainWithUniqueName(ctx, wl)
	if err != nil {
		metrics.ReportComputeDomainCreated(metrics.ResultError, r.roleTracker)
		if r.recorder != nil {
			r.recorder.Eventf(
				wl,
				nil,
				corev1.EventTypeWarning,
				eventReasonComputeDomainCreateFailed,
				eventActionCreateCD,
				"%s",
				api.TruncateEventMessage(fmt.Sprintf("Failed to create ComputeDomain: %v", err)),
			)
		}
		return nil, err
	}
	metrics.ReportComputeDomainCreated(metrics.ResultSuccess, r.roleTracker)
	if r.recorder != nil {
		r.recorder.Eventf(
			wl,
			cd,
			corev1.EventTypeNormal,
			eventReasonComputeDomainCreated,
			eventActionCreateCD,
			"Created ComputeDomain %s",
			cd.Name,
		)
	}
	return cd, nil
}

// createComputeDomainWithUniqueName creates a ComputeDomain for wl with a unique generated name.
// When a candidate name collides, it retries up to maxCreateAttempts times.
func (r *WorkloadReconciler) createComputeDomainWithUniqueName(
	ctx context.Context,
	wl *kueue.Workload,
) (*nvv1beta1.ComputeDomain, error) {
	log := ctrl.LoggerFrom(ctx)
	for range maxCreateAttempts {
		name := computeDomainName(wl.Name, r.randSuffix())

		existingRCT := &resourcev1.ResourceClaimTemplate{}
		err := r.apiReader.Get(ctx, types.NamespacedName{Namespace: wl.Namespace, Name: name}, existingRCT)
		if err == nil {
			log.V(4).Info("Candidate ResourceClaimTemplate name already exists, retrying", "claimTemplate", name)
			continue
		}
		if !apierrors.IsNotFound(err) {
			return nil, fmt.Errorf("checking existing ResourceClaimTemplate %q: %w", name, err)
		}

		cd := &nvv1beta1.ComputeDomain{
			Name:      name,
			Namespace: wl.Namespace,
			Labels: map[string]string{
				constants.WorkloadUIDLabel: string(wl.UID),
			},
			Spec: nvv1beta1.ComputeDomainSpec{
				NumNodes: 0,
				Channel: &nvv1beta1.ComputeDomainChannelSpec{
					ResourceClaimTemplate: nvv1beta1.ComputeDomainResourceClaimTemplate{
						Name: name,
					},
					AllocationMode: nvv1beta1.ComputeDomainChannelAllocationModeSingle,
				},
			},
		}
		if err := controllerutil.SetControllerReference(
			wl,
			cd,
			r.client.Scheme(),
			controllerutil.WithBlockOwnerDeletion(false),
		); err != nil {
			return nil, fmt.Errorf("setting controller reference on ComputeDomain %q: %w", name, err)
		}

		if err := r.client.Create(ctx, cd); err != nil {
			if apierrors.IsAlreadyExists(err) {
				log.V(4).Info("Candidate ComputeDomain name already exists, retrying", "computeDomain", name)
				continue
			}
			return nil, fmt.Errorf("creating ComputeDomain %q: %w", name, err)
		}
		log.V(3).Info("Created ComputeDomain", "computeDomain", cd.Name)
		return cd, nil
	}
	return nil, fmt.Errorf("%w after %d attempts", errComputeDomainNameCollision, maxCreateAttempts)
}

// reconcileClaimTemplate verifies the driver-created ResourceClaimTemplate for cd,
// deleting cd on name collision or template deletion (so a subsequent reconcile creates
// the replacement), or activating it and marking the check Ready once valid.
func (r *WorkloadReconciler) reconcileClaimTemplate(
	ctx context.Context,
	wl *kueue.Workload,
	check kueue.AdmissionCheckState,
	cd *nvv1beta1.ComputeDomain,
	selectedPodSets []selectedPodSet,
) (ctrl.Result, error) {
	log := ctrl.LoggerFrom(ctx)
	age := computeDomainAge(cd, r.clock.Now())
	allowUncachedFallback := age >= r.claimTemplateTimeout
	rct, err := r.getClaimTemplate(ctx, cd.Namespace, cd.Name, allowUncachedFallback)
	if err != nil {
		if !apierrors.IsNotFound(err) {
			return ctrl.Result{}, fmt.Errorf("getting ResourceClaimTemplate %q: %w", cd.Name, err)
		}
		remaining, hasTimeout := r.pendingRemaining(wl, check)
		if hasTimeout && remaining <= 0 {
			return r.retryPendingCheck(ctx, wl, check, []nvv1beta1.ComputeDomain{*cd}, claimTemplateNotReadyMessage(cd.Name))
		}
		if age < r.claimTemplateTimeout {
			return ctrl.Result{RequeueAfter: capRequeueAfter(r.claimTemplateTimeout-age, remaining, hasTimeout)}, nil
		}
		return r.handleMissingClaimTemplate(ctx, wl, check, cd, remaining, hasTimeout)
	}

	rctUID := rct.Labels[constants.DriverComputeDomainLabel]
	uidMismatch := rctUID == "" || rctUID != string(cd.UID)
	if uidMismatch || !rct.DeletionTimestamp.IsZero() {
		if uidMismatch {
			log.V(3).Info(
				"ResourceClaimTemplate UID does not match ComputeDomain, deleting unactivated ComputeDomain",
				"computeDomain", cd.Name,
				"expectedUID", cd.UID,
				"actualUID", rctUID,
			)
		} else {
			log.V(3).Info(
				"ResourceClaimTemplate is in deletion, deleting unactivated ComputeDomain",
				"computeDomain", cd.Name,
				"claimTemplate", rct.Name,
			)
		}
		targets := []*nvv1beta1.ComputeDomain{cd}
		if err := deleteActiveComputeDomains(ctx, r.client, r.recorder, wl, targets, "unactivated", r.roleTracker); err != nil {
			return ctrl.Result{}, err
		}
		// Let the subsequent reconcile (triggered by the ComputeDomain Update/Delete watch
		// event passing computeDomainPredicate) create the replacement once deletion clears the cache.
		return ctrl.Result{}, nil
	}

	if err := r.activateAndMarkReady(ctx, wl, check, cd, selectedPodSets); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{}, nil
}

func (r *WorkloadReconciler) getClaimTemplate(
	ctx context.Context,
	namespace, name string,
	allowUncachedFallback bool,
) (*resourcev1.ResourceClaimTemplate, error) {
	key := types.NamespacedName{Namespace: namespace, Name: name}
	rct := &resourcev1.ResourceClaimTemplate{}
	err := r.client.Get(ctx, key, rct)
	if err == nil || !apierrors.IsNotFound(err) || !allowUncachedFallback {
		return rct, err
	}
	// Fall back to an uncached Get once the grace window expires because the informer cache
	// only watches driver-labeled workload templates; this catches post-create collisions
	// with unlabeled user templates without adding an apiserver GET to the normal happy path.
	if err := r.apiReader.Get(ctx, key, rct); err != nil {
		return nil, err
	}
	return rct, nil
}

func claimTemplateNotReadyMessage(cdName string) string {
	return fmt.Sprintf("ResourceClaimTemplate %q for ComputeDomain %q has not been created yet", cdName, cdName)
}

// handleMissingClaimTemplate updates the Pending check message, emits a Warning event
// once per message change, and requeues after claimTemplateTimeout (capped by the
// remaining pending timeout when enabled).
// If the status write did not apply (Workload deleted or 409 Conflict), it keeps the
// fallback timer without emitting an event.
func (r *WorkloadReconciler) handleMissingClaimTemplate(
	ctx context.Context,
	wl *kueue.Workload,
	check kueue.AdmissionCheckState,
	cd *nvv1beta1.ComputeDomain,
	remaining time.Duration,
	hasTimeout bool,
) (ctrl.Result, error) {
	msg := claimTemplateNotReadyMessage(cd.Name)
	changed := check.Message != msg
	ok, err := r.updatePendingCheckMessage(ctx, wl, check, msg)
	if err != nil {
		return ctrl.Result{}, err
	}
	requeueAfter := capRequeueAfter(r.claimTemplateTimeout, remaining, hasTimeout)
	if !ok {
		return ctrl.Result{RequeueAfter: requeueAfter}, nil
	}
	if changed && r.recorder != nil {
		r.recorder.Eventf(
			wl,
			cd,
			corev1.EventTypeWarning,
			eventReasonClaimTemplateNotReady,
			eventActionWaitForClaimTemplate,
			"%s",
			msg,
		)
	}
	ctrl.LoggerFrom(ctx).V(3).Info("ResourceClaimTemplate still missing for ComputeDomain", "computeDomain", cd.Name)
	return ctrl.Result{RequeueAfter: requeueAfter}, nil
}

// activateAndMarkReady stamps the ComputeDomain with the current admission-attempt
// activation key, marks the AdmissionCheck Ready via SSA, and reports the wait time on
// confirmation. On Workload status 409 Conflict it returns the error without clearing or
// changing the key, so retries can resume Ready without recreating the ComputeDomain
// unless the Workload's admission attempt changes.
func (r *WorkloadReconciler) activateAndMarkReady(
	ctx context.Context,
	wl *kueue.Workload,
	check kueue.AdmissionCheckState,
	cd *nvv1beta1.ComputeDomain,
	selectedPodSets []selectedPodSet,
) error {
	activationKey := ComputeActivationKey(wl, &check)
	if cd.Annotations[constants.ActivatedAnnotation] != activationKey {
		cdBefore := cd.DeepCopy()
		if cd.Annotations == nil {
			cd.Annotations = make(map[string]string, 1)
		}
		// Record the admission-attempt activation key before marking Ready so cleanup can
		// distinguish an in-flight activation (even across unrelated Workload updates)
		// from a ComputeDomain belonging to a prior admission attempt.
		cd.Annotations[constants.ActivatedAnnotation] = activationKey
		if err := r.client.Patch(
			ctx,
			cd,
			client.MergeFromWithOptions(cdBefore, client.MergeFromWithOptimisticLock{}),
		); err != nil {
			if apierrors.IsNotFound(err) {
				return nil
			}
			return fmt.Errorf("activating ComputeDomain %q: %w", cd.Name, err)
		}
	}

	podSetUpdates := make([]*kueueac.PodSetUpdateApplyConfiguration, 0, len(selectedPodSets))
	for _, ps := range selectedPodSets {
		podSetUpdates = append(podSetUpdates, kueueac.PodSetUpdate().
			WithName(ps.name).
			WithLabels(map[string]string{
				constants.PodComputeDomainLabel: cd.Name,
			}).
			WithAnnotations(map[string]string{
				constants.PodContainersAnnotation: constants.FormatContainersAnnotation(ps.containers),
			}))
	}

	msg := fmt.Sprintf("ComputeDomain %q is ready", cd.Name)
	applied, err := r.markCheckReady(ctx, wl, check, msg, podSetUpdates)
	if err != nil || !applied {
		return err
	}
	ctrl.LoggerFrom(ctx).V(3).Info(
		"Activated ComputeDomain and marked AdmissionCheck Ready",
		"admissionCheck", check.Name,
		"computeDomain", cd.Name,
		"podSetCount", len(selectedPodSets),
	)
	r.reportAdmissionCheckWaitTime(wl, check)
	return nil
}

// pendingWaitStart returns the later of the QuotaReserved and check LastTransitionTime
// so elapsed time excludes queue time before quota reservation.
// It returns ok=false when the QuotaReserved condition has no transition time.
func pendingWaitStart(wl *kueue.Workload, check kueue.AdmissionCheckState) (metav1.Time, bool) {
	quotaReserved := apimeta.FindStatusCondition(wl.Status.Conditions, kueue.WorkloadQuotaReserved)
	if quotaReserved == nil || quotaReserved.LastTransitionTime.IsZero() {
		return metav1.Time{}, false
	}
	start := quotaReserved.LastTransitionTime
	if start.Before(&check.LastTransitionTime) {
		start = check.LastTransitionTime
	}
	return start, true
}

// pendingRemaining returns the remaining duration before check reaches pendingTimeout.
// It returns ok=false when the timeout is disabled or the start time is unknown.
// A non-positive duration with ok=true means the timeout has expired.
func (r *WorkloadReconciler) pendingRemaining(wl *kueue.Workload, check kueue.AdmissionCheckState) (time.Duration, bool) {
	if r.pendingTimeout <= 0 {
		return 0, false
	}
	start, ok := pendingWaitStart(wl, check)
	if !ok {
		return 0, false
	}
	elapsed := max(r.clock.Since(start.Time), 0)
	return r.pendingTimeout - elapsed, true
}

func capRequeueAfter(delay, remaining time.Duration, hasTimeout bool) time.Duration {
	if !hasTimeout {
		return delay
	}
	if delay <= 0 || remaining < delay {
		return remaining
	}
	return delay
}

// retryRequeueAfterSeconds returns a bounded exponential backoff (60s * 2^retryCount,
// capped at 3600s) for RequeueAfterSeconds on Retry transitions.
func retryRequeueAfterSeconds(retryCount *int32) int32 {
	count := max(ptr.Deref(retryCount, 0), 0)
	delay := retryBackoffBaseSeconds
	for range count {
		if delay >= retryBackoffMaxSeconds/2 {
			return retryBackoffMaxSeconds
		}
		delay *= 2
	}
	return delay
}

// waitPendingOrRetry keeps check Pending with msg and schedules a requeue at the pending
// deadline, or transitions check to Retry once pendingTimeout has elapsed.
func (r *WorkloadReconciler) waitPendingOrRetry(
	ctx context.Context,
	wl *kueue.Workload,
	check kueue.AdmissionCheckState,
	cds []nvv1beta1.ComputeDomain,
	msg string,
) (ctrl.Result, error) {
	remaining, hasTimeout := r.pendingRemaining(wl, check)
	if hasTimeout && remaining <= 0 {
		return r.retryPendingCheck(ctx, wl, check, cds, msg)
	}
	ok, err := r.updatePendingCheckMessage(ctx, wl, check, msg)
	if err != nil || !ok {
		return ctrl.Result{}, err
	}
	ctrl.LoggerFrom(ctx).V(3).Info(
		"Keeping AdmissionCheck Pending",
		"admissionCheck", check.Name,
		"reason", msg,
	)
	if hasTimeout {
		return ctrl.Result{RequeueAfter: remaining}, nil
	}
	return ctrl.Result{}, nil
}

// retryPendingCheck deletes any active unactivated ComputeDomains for wl and transitions
// check to Retry with bounded exponential backoff. Activated ComputeDomains remain for
// CleanupReconciler so active-pod teardown still runs.
func (r *WorkloadReconciler) retryPendingCheck(
	ctx context.Context,
	wl *kueue.Workload,
	check kueue.AdmissionCheckState,
	cds []nvv1beta1.ComputeDomain,
	reason string,
) (ctrl.Result, error) {
	if err := r.deleteActiveUnactivatedComputeDomains(ctx, wl, cds, "pending-timeout"); err != nil {
		return ctrl.Result{}, err
	}
	msg := fmt.Sprintf("Timed out after %s: %s", r.pendingTimeout, reason)
	requeueAfter := retryRequeueAfterSeconds(check.RetryCount)
	checkApply := kueueac.AdmissionCheckState().
		WithName(check.Name).
		WithState(kueue.CheckStateRetry).
		WithLastTransitionTime(metav1.NewTime(r.clock.Now())).
		WithMessage(msg).
		WithRequeueAfterSeconds(requeueAfter)
	applied, err := r.applyCheckState(ctx, wl, checkApply)
	if err != nil || !applied {
		return ctrl.Result{}, err
	}
	ctrl.LoggerFrom(ctx).V(3).Info(
		"Marked AdmissionCheck Retry after pending timeout",
		"admissionCheck", check.Name,
		"pendingTimeout", r.pendingTimeout,
		"requeueAfterSeconds", requeueAfter,
	)
	if r.recorder != nil {
		r.recorder.Eventf(
			wl,
			nil,
			corev1.EventTypeWarning,
			eventReasonPendingTimeout,
			eventActionRetryCheck,
			"%s",
			api.TruncateEventMessage(msg),
		)
	}
	return ctrl.Result{}, nil
}

// reportAdmissionCheckWaitTime reports how long check waited before it became Ready.
// The wait starts at the later of the QuotaReserved and check LastTransitionTime, so it excludes queue time.
// If the QuotaReserved condition has no LastTransitionTime, it reports nothing.
func (r *WorkloadReconciler) reportAdmissionCheckWaitTime(wl *kueue.Workload, check kueue.AdmissionCheckState) {
	start, ok := pendingWaitStart(wl, check)
	if !ok {
		return
	}
	metrics.ReportAdmissionCheckWaitTime(r.clock.Since(start.Time), r.roleTracker)
}

// updatePendingCheckMessage keeps check Pending with message via SSA when it has drifted.
// It returns false with nil error when the Workload was deleted or conflicted concurrently.
func (r *WorkloadReconciler) updatePendingCheckMessage(
	ctx context.Context,
	wl *kueue.Workload,
	check kueue.AdmissionCheckState,
	message string,
) (bool, error) {
	if check.State == kueue.CheckStatePending && check.Message == message {
		return true, nil
	}
	transitionTime := check.LastTransitionTime
	if transitionTime.IsZero() {
		transitionTime = metav1.NewTime(r.clock.Now())
	}
	checkApply := kueueac.AdmissionCheckState().
		WithName(check.Name).
		WithState(kueue.CheckStatePending).
		WithLastTransitionTime(transitionTime).
		WithMessage(message)
	applied, err := r.applyCheckState(ctx, wl, checkApply)
	if err != nil {
		if apierrors.IsConflict(err) {
			ctrl.LoggerFrom(ctx).V(4).Info("Conflict updating Pending AdmissionCheck message, skipping", "admissionCheck", check.Name)
			return false, nil
		}
		return false, err
	}
	return applied, nil
}

// markCheckReady sets check Ready with message and optional PodSetUpdates via SSA.
// It returns false with nil error if the Workload was deleted concurrently.
func (r *WorkloadReconciler) markCheckReady(
	ctx context.Context,
	wl *kueue.Workload,
	check kueue.AdmissionCheckState,
	message string,
	podSetUpdates []*kueueac.PodSetUpdateApplyConfiguration,
) (bool, error) {
	checkApply := kueueac.AdmissionCheckState().
		WithName(check.Name).
		WithState(kueue.CheckStateReady).
		WithLastTransitionTime(metav1.NewTime(r.clock.Now())).
		WithMessage(message)
	if len(podSetUpdates) > 0 {
		checkApply.WithPodSetUpdates(podSetUpdates...)
	}
	return r.applyCheckState(ctx, wl, checkApply)
}

// checkFieldOwner returns a deterministic SSA field manager scoped to a single AdmissionCheck
// within Kubernetes' 128-character limit, so omitting another check never strips its fields.
func checkFieldOwner(checkName kueue.AdmissionCheckReference) string {
	owner := constants.ControllerName + "/" + string(checkName)
	if len(owner) <= maxFieldManagerLen {
		return owner
	}
	sum := sha256.Sum256([]byte(checkName))
	suffix := "-" + hex.EncodeToString(sum[:4])
	return owner[:maxFieldManagerLen-len(suffix)] + suffix
}

// applyCheckState applies a single AdmissionCheckState update to wl via SSA using an
// optimistic lock on wl.ResourceVersion. It returns false with nil error when wl is
// no longer found, and otherwise refreshes wl.ResourceVersion from the server response.
func (r *WorkloadReconciler) applyCheckState(
	ctx context.Context,
	wl *kueue.Workload,
	check *kueueac.AdmissionCheckStateApplyConfiguration,
) (bool, error) {
	// Keep WithResourceVersion(wl.ResourceVersion) as an optimistic lock so a stale cache
	// read cannot commit status after a concurrent eviction, eligibility change, or check
	// removal. Benign concurrent updates fail with 409 Conflict and retry without
	// invalidating a ComputeDomain whose activation key still matches.
	wlApply := kueueac.Workload(wl.Name, wl.Namespace).
		WithResourceVersion(wl.ResourceVersion).
		WithStatus(kueueac.WorkloadStatus().
			WithAdmissionChecks(check))

	if err := r.client.Status().Apply(
		ctx,
		wlApply,
		client.FieldOwner(checkFieldOwner(*check.Name)),
		client.ForceOwnership,
	); err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		return false, fmt.Errorf("applying Workload admission check status: %w", err)
	}
	if wlApply.ObjectMetaApplyConfiguration != nil && wlApply.ResourceVersion != nil && *wlApply.ResourceVersion != "" {
		wl.ResourceVersion = *wlApply.ResourceVersion
	}
	return true, nil
}

// SetupWithManager registers watches for WorkloadReconciler.
func (r *WorkloadReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		Named("workload").
		WatchesRawSource(source.Kind(
			mgr.GetCache(),
			&kueue.Workload{},
			&handler.TypedEnqueueRequestForObject[*kueue.Workload]{},
			workloadPredicate(),
		)).
		WatchesRawSource(source.Kind(
			mgr.GetCache(),
			&kueue.AdmissionCheck{},
			handler.TypedEnqueueRequestsFromMapFunc(r.mapAdmissionCheckToWorkloads),
			workloadAdmissionCheckPredicate(),
		)).
		WatchesRawSource(source.Kind(
			mgr.GetCache(),
			&nvv1beta1.ComputeDomain{},
			handler.TypedEnqueueRequestsFromMapFunc(mapComputeDomainToWorkload),
			computeDomainPredicate(),
		)).
		WatchesRawSource(source.Kind(
			mgr.GetCache(),
			&resourcev1.ResourceClaimTemplate{},
			handler.TypedEnqueueRequestsFromMapFunc(r.mapResourceClaimTemplateToWorkload),
			resourceClaimTemplatePredicate(),
		)).
		Complete(r)
}

type selectedPodSet struct {
	name       kueue.PodSetReference
	containers []string
}

func selectManagedPodSets(wl *kueue.Workload, managedResources sets.Set[corev1.ResourceName]) []selectedPodSet {
	var assignments map[kueue.PodSetReference]*kueue.PodSetAssignment
	if wl.Status.Admission != nil {
		assignments = make(map[kueue.PodSetReference]*kueue.PodSetAssignment, len(wl.Status.Admission.PodSetAssignments))
		for i := range wl.Status.Admission.PodSetAssignments {
			psa := &wl.Status.Admission.PodSetAssignments[i]
			assignments[psa.Name] = psa
		}
	}

	var result []selectedPodSet
	for i := range wl.Spec.PodSets {
		ps := &wl.Spec.PodSets[i]
		effectiveCount := ps.Count
		if psa, ok := assignments[ps.Name]; ok {
			effectiveCount = ptr.Deref(psa.Count, ps.Count)
		}
		if effectiveCount <= 0 {
			continue
		}
		containers := managedContainerNames(&ps.Template.Spec, managedResources)
		if len(containers) == 0 {
			continue
		}
		result = append(result, selectedPodSet{
			name:       ps.Name,
			containers: containers,
		})
	}
	return result
}

func managedContainerNames(podSpec *corev1.PodSpec, managedResources sets.Set[corev1.ResourceName]) []string {
	var names []string
	seen := sets.New[string]()
	for _, containers := range [2][]corev1.Container{podSpec.InitContainers, podSpec.Containers} {
		for i := range containers {
			c := &containers[i]
			if containerUsesManagedResource(c, managedResources) && !seen.Has(c.Name) {
				seen.Insert(c.Name)
				names = append(names, c.Name)
			}
		}
	}
	return names
}

func containerUsesManagedResource(c *corev1.Container, managedResources sets.Set[corev1.ResourceName]) bool {
	for _, list := range [2]corev1.ResourceList{c.Resources.Requests, c.Resources.Limits} {
		for resName, qty := range list {
			if managedResources.Has(resName) && qty.Sign() > 0 {
				return true
			}
		}
	}
	return false
}

func hasPendingAdmissionCheck(wl *kueue.Workload) bool {
	return slices.ContainsFunc(wl.Status.AdmissionChecks, func(check kueue.AdmissionCheckState) bool {
		return check.State == kueue.CheckStatePending
	})
}

func workloadPredicate() predicate.TypedPredicate[*kueue.Workload] {
	return predicate.TypedFuncs[*kueue.Workload]{
		CreateFunc: func(e event.TypedCreateEvent[*kueue.Workload]) bool {
			return e.Object != nil && isEligibleWorkload(e.Object) && hasPendingAdmissionCheck(e.Object)
		},
		UpdateFunc: func(e event.TypedUpdateEvent[*kueue.Workload]) bool {
			return e.ObjectNew != nil && isEligibleWorkload(e.ObjectNew) && hasPendingAdmissionCheck(e.ObjectNew)
		},
		DeleteFunc: func(event.TypedDeleteEvent[*kueue.Workload]) bool {
			return false
		},
		GenericFunc: func(event.TypedGenericEvent[*kueue.Workload]) bool {
			return false
		},
	}
}

func computeDomainPredicate() predicate.TypedPredicate[*nvv1beta1.ComputeDomain] {
	return predicate.TypedFuncs[*nvv1beta1.ComputeDomain]{
		CreateFunc: func(e event.TypedCreateEvent[*nvv1beta1.ComputeDomain]) bool {
			return e.Object != nil && e.Object.Labels[constants.WorkloadUIDLabel] != ""
		},
		UpdateFunc: func(e event.TypedUpdateEvent[*nvv1beta1.ComputeDomain]) bool {
			oldCD, newCD := e.ObjectOld, e.ObjectNew
			if oldCD == nil || newCD == nil {
				return false
			}
			if oldCD.Labels[constants.WorkloadUIDLabel] == "" && newCD.Labels[constants.WorkloadUIDLabel] == "" {
				return false
			}
			// Ignore ComputeDomain.Status.Nodes churn from dra-driver-nvidia-gpu on large jobs
			// and our own activated="" -> "<key>" write (which otherwise self-triggers a cache-skew
			// reconcile before the Workload Ready status hits the informer cache).
			oldActivated := oldCD.Annotations[constants.ActivatedAnnotation]
			newActivated := newCD.Annotations[constants.ActivatedAnnotation]
			activatedChanged := oldActivated != "" && newActivated != oldActivated
			return oldCD.DeletionTimestamp.IsZero() != newCD.DeletionTimestamp.IsZero() ||
				activatedChanged ||
				oldCD.Labels[constants.WorkloadUIDLabel] != newCD.Labels[constants.WorkloadUIDLabel]
		},
		DeleteFunc: func(e event.TypedDeleteEvent[*nvv1beta1.ComputeDomain]) bool {
			return e.Object != nil && e.Object.Labels[constants.WorkloadUIDLabel] != ""
		},
		GenericFunc: func(event.TypedGenericEvent[*nvv1beta1.ComputeDomain]) bool {
			return false
		},
	}
}

func resourceClaimTemplatePredicate() predicate.TypedPredicate[*resourcev1.ResourceClaimTemplate] {
	isRelevant := func(rct *resourcev1.ResourceClaimTemplate) bool {
		return rct != nil &&
			rct.DeletionTimestamp.IsZero() &&
			rct.Labels[constants.DriverComputeDomainLabel] != "" &&
			rct.Labels[constants.DriverComputeDomainTargetLabel] == constants.DriverComputeDomainTargetWorkload
	}
	return predicate.TypedFuncs[*resourcev1.ResourceClaimTemplate]{
		CreateFunc: func(e event.TypedCreateEvent[*resourcev1.ResourceClaimTemplate]) bool {
			return isRelevant(e.Object)
		},
		UpdateFunc: func(e event.TypedUpdateEvent[*resourcev1.ResourceClaimTemplate]) bool {
			if e.ObjectOld == nil || e.ObjectNew == nil {
				return false
			}
			oldRelevant := isRelevant(e.ObjectOld)
			if !isRelevant(e.ObjectNew) {
				// Wake up immediately when an active relevant template enters deletion so
				// reconcileClaimTemplate can delete the ComputeDomain without waiting
				// for claimTemplateTimeout.
				return oldRelevant && !e.ObjectNew.DeletionTimestamp.IsZero()
			}
			return !oldRelevant ||
				e.ObjectOld.Labels[constants.DriverComputeDomainLabel] != e.ObjectNew.Labels[constants.DriverComputeDomainLabel]
		},
		DeleteFunc: func(event.TypedDeleteEvent[*resourcev1.ResourceClaimTemplate]) bool {
			return false
		},
		GenericFunc: func(event.TypedGenericEvent[*resourcev1.ResourceClaimTemplate]) bool {
			return false
		},
	}
}

func mapComputeDomainToWorkload(_ context.Context, cd *nvv1beta1.ComputeDomain) []reconcile.Request {
	wlName, ok := workloadOwnerName(cd)
	if !ok {
		return nil
	}
	return []reconcile.Request{{
		Namespace: cd.Namespace,
		Name:      wlName,
	}}
}

func workloadAdmissionCheckPredicate() predicate.TypedPredicate[*kueue.AdmissionCheck] {
	return predicate.TypedFuncs[*kueue.AdmissionCheck]{
		CreateFunc: func(e event.TypedCreateEvent[*kueue.AdmissionCheck]) bool {
			return e.Object != nil &&
				e.Object.Spec.ControllerName == constants.ControllerName &&
				e.Object.DeletionTimestamp.IsZero()
		},
		UpdateFunc: func(e event.TypedUpdateEvent[*kueue.AdmissionCheck]) bool {
			if e.ObjectOld == nil || e.ObjectNew == nil || !e.ObjectNew.DeletionTimestamp.IsZero() {
				return false
			}
			// spec.controllerName is immutable in Kueue, so only a change in whether
			// spec.parameters is set can change how owned Workloads are handled.
			return e.ObjectNew.Spec.ControllerName == constants.ControllerName &&
				(e.ObjectOld.Spec.Parameters != nil) != (e.ObjectNew.Spec.Parameters != nil)
		},
		DeleteFunc: func(e event.TypedDeleteEvent[*kueue.AdmissionCheck]) bool {
			return e.Object != nil && e.Object.Spec.ControllerName == constants.ControllerName
		},
		GenericFunc: func(event.TypedGenericEvent[*kueue.AdmissionCheck]) bool {
			return false
		},
	}
}

func (r *WorkloadReconciler) mapAdmissionCheckToWorkloads(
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
	var requests []reconcile.Request
	for i := range wlList.Items {
		wl := &wlList.Items[i]
		if !isEligibleWorkload(wl) || !hasPendingAdmissionCheck(wl) {
			continue
		}
		requests = append(requests, reconcile.Request{
			Namespace: wl.Namespace,
			Name:      wl.Name,
		})
	}
	return requests
}

func (r *WorkloadReconciler) mapResourceClaimTemplateToWorkload(
	ctx context.Context,
	rct *resourcev1.ResourceClaimTemplate,
) []reconcile.Request {
	cdUID := rct.Labels[constants.DriverComputeDomainLabel]
	if cdUID == "" {
		return nil
	}

	cdList := &nvv1beta1.ComputeDomainList{}
	if err := r.client.List(
		ctx,
		cdList,
		client.InNamespace(rct.Namespace),
		client.MatchingFields{computeDomainUIDIndexKey: cdUID},
	); err != nil {
		ctrl.LoggerFrom(ctx).Error(err, "Failed to list ComputeDomains for ResourceClaimTemplate", "claimTemplate", rct.Name, "computeDomainUID", cdUID)
		return nil
	}

	requests := make([]reconcile.Request, 0, len(cdList.Items))
	for i := range cdList.Items {
		if wlName, ok := workloadOwnerName(&cdList.Items[i]); ok {
			requests = append(requests, reconcile.Request{
				Namespace: rct.Namespace,
				Name:      wlName,
			})
		}
	}
	return requests
}

func workloadOwnerName(cd *nvv1beta1.ComputeDomain) (string, bool) {
	expectedGroupPrefix := kueue.SchemeGroupVersion.Group + "/"
	expectedUID := cd.Labels[constants.WorkloadUIDLabel]
	for i := range cd.OwnerReferences {
		ref := &cd.OwnerReferences[i]
		if ref.Kind != "Workload" || !strings.HasPrefix(ref.APIVersion, expectedGroupPrefix) || ref.Name == "" {
			continue
		}
		if expectedUID != "" && string(ref.UID) != expectedUID {
			continue
		}
		return ref.Name, true
	}
	return "", false
}
