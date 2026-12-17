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
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	nvv1beta1 "sigs.k8s.io/dra-driver-nvidia-gpu/api/nvidia.com/resource/v1beta1"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	"sigs.k8s.io/kueue/pkg/util/api"
	"sigs.k8s.io/kueue/pkg/util/roletracker"

	"github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/internal/constants"
	"github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/internal/metrics"
)

const (
	maxComputeDomainNameLen = 63
	computeDomainSuffixLen  = 5

	eventReasonComputeDomainDeleted      = "ComputeDomainDeleted"
	eventReasonComputeDomainDeleteFailed = "ComputeDomainDeleteFailed"
)

type ownedAdmissionCheck struct {
	state                 kueue.AdmissionCheckState
	parametersUnsupported bool
}

// resolveOwnedChecks returns the AdmissionCheckState entries on wl whose AdmissionCheck
// specifies this controller.
// If an AdmissionCheck does not exist, resolveOwnedChecks skips it.
func resolveOwnedChecks(ctx context.Context, c client.Client, wl *kueue.Workload) ([]ownedAdmissionCheck, error) {
	var owned []ownedAdmissionCheck
	for i := range wl.Status.AdmissionChecks {
		checkState := wl.Status.AdmissionChecks[i]
		ac := &kueue.AdmissionCheck{}
		if err := c.Get(ctx, types.NamespacedName{Name: string(checkState.Name)}, ac); err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			return nil, fmt.Errorf("getting AdmissionCheck %q: %w", checkState.Name, err)
		}
		if ac.Spec.ControllerName == constants.ControllerName {
			owned = append(owned, ownedAdmissionCheck{
				state:                 checkState,
				parametersUnsupported: ac.Spec.Parameters != nil,
			})
		}
	}
	return owned, nil
}

// isEligibleWorkload reports whether wl is non-deleting, holds a quota reservation,
// and is neither evicted nor finished.
func isEligibleWorkload(wl *kueue.Workload) bool {
	return wl.DeletionTimestamp.IsZero() &&
		apimeta.IsStatusConditionTrue(wl.Status.Conditions, kueue.WorkloadQuotaReserved) &&
		!apimeta.IsStatusConditionTrue(wl.Status.Conditions, kueue.WorkloadEvicted) &&
		!apimeta.IsStatusConditionTrue(wl.Status.Conditions, kueue.WorkloadFinished)
}

// listComputeDomainsByWorkloadUID returns all ComputeDomains in namespace that match uid.
func listComputeDomainsByWorkloadUID(
	ctx context.Context,
	c client.Client,
	namespace string,
	uid types.UID,
) ([]nvv1beta1.ComputeDomain, error) {
	var cdList nvv1beta1.ComputeDomainList
	if err := c.List(
		ctx,
		&cdList,
		client.InNamespace(namespace),
		client.MatchingFields{computeDomainWorkloadUIDIndexKey: string(uid)},
	); err != nil {
		return nil, fmt.Errorf("listing ComputeDomains for Workload: %w", err)
	}
	return cdList.Items, nil
}

// listComputeDomainsByWorkloadUIDLabel returns all ComputeDomains in namespace matching uid
// via a label selector (no field index required, so it works with an uncached API reader).
func listComputeDomainsByWorkloadUIDLabel(
	ctx context.Context,
	reader client.Reader,
	namespace string,
	uid types.UID,
) ([]nvv1beta1.ComputeDomain, error) {
	var cdList nvv1beta1.ComputeDomainList
	if err := reader.List(
		ctx,
		&cdList,
		client.InNamespace(namespace),
		client.MatchingLabels{constants.WorkloadUIDLabel: string(uid)},
	); err != nil {
		return nil, fmt.Errorf("listing ComputeDomains for Workload by label: %w", err)
	}
	return cdList.Items, nil
}

// deleteComputeDomain deletes cd, with a UID precondition if cd.UID is not empty and a
// ResourceVersion precondition if cd has no finalizers and cd.ResourceVersion is not empty.
// It returns true if the delete request was accepted, and false and nil if cd does not exist.
// It counts the result in computedomains_deleted_total, except NotFound and precondition conflicts.
func deleteComputeDomain(
	ctx context.Context,
	c client.Client,
	cd *nvv1beta1.ComputeDomain,
	tracker *roletracker.RoleTracker,
) (bool, error) {
	var preconditions client.Preconditions
	if cd.UID != "" {
		preconditions.UID = &cd.UID
	}
	// The apiserver removes a ComputeDomain without finalizers immediately, even if the DRA driver
	// adds its finalizer while the delete request is in progress (kubernetes/kubernetes#77988).
	// The driver then creates child objects for a ComputeDomain that no longer exists.
	// With the ResourceVersion precondition, such a delete fails with a conflict. The next
	// reconcile reads the finalizer, and its delete lets the driver remove the child objects first.
	// A ComputeDomain that already has a finalizer does not need the precondition. Omitting it
	// prevents delete conflicts caused by status updates from the driver. It also keeps these
	// deletes clear of kubernetes/kubernetes#142670.
	if len(cd.Finalizers) == 0 && cd.ResourceVersion != "" {
		preconditions.ResourceVersion = &cd.ResourceVersion
	}
	var opts []client.DeleteOption
	if preconditions.UID != nil || preconditions.ResourceVersion != nil {
		opts = append(opts, preconditions)
	}
	if err := c.Delete(ctx, cd, opts...); err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		if !apierrors.IsConflict(err) {
			metrics.ReportComputeDomainDeleted(metrics.ResultError, tracker)
		}
		return false, err
	}
	metrics.ReportComputeDomainDeleted(metrics.ResultSuccess, tracker)
	return true, nil
}

// recordComputeDomainDeleted emits a Normal Event on wl for the confirmed deletion of cd.
// If recorder or wl is nil, recordComputeDomainDeleted does nothing.
func recordComputeDomainDeleted(recorder events.EventRecorder, wl *kueue.Workload, cd *nvv1beta1.ComputeDomain) {
	if recorder == nil || wl == nil {
		return
	}
	recorder.Eventf(
		wl,
		cd,
		corev1.EventTypeNormal,
		eventReasonComputeDomainDeleted,
		eventActionDeleteCD,
		"Deleted ComputeDomain %s",
		cd.Name,
	)
}

// recordComputeDomainDeleteFailed emits a Warning Event on wl for the failed deletion of cd.
// If recorder or wl is nil, recordComputeDomainDeleteFailed does nothing.
// If err is a conflict (a failed UID or ResourceVersion precondition), it also does nothing.
func recordComputeDomainDeleteFailed(
	recorder events.EventRecorder,
	wl *kueue.Workload,
	cd *nvv1beta1.ComputeDomain,
	err error,
) {
	if recorder == nil || wl == nil || apierrors.IsConflict(err) {
		return
	}
	recorder.Eventf(
		wl,
		cd,
		corev1.EventTypeWarning,
		eventReasonComputeDomainDeleteFailed,
		eventActionDeleteCD,
		"%s",
		api.TruncateEventMessage(fmt.Sprintf("Failed to delete ComputeDomain %s: %v", cd.Name, err)),
	)
}

// deleteActiveComputeDomains deletes each ComputeDomain in cds that has no deletion timestamp.
// It logs each confirmed deletion at V(3) with reason.
// It emits an Event on wl for each confirmed and each failed deletion.
func deleteActiveComputeDomains(
	ctx context.Context,
	c client.Client,
	recorder events.EventRecorder,
	wl *kueue.Workload,
	cds []*nvv1beta1.ComputeDomain,
	reason string,
	tracker *roletracker.RoleTracker,
) error {
	log := ctrl.LoggerFrom(ctx)
	for _, cd := range cds {
		if !cd.DeletionTimestamp.IsZero() {
			continue
		}
		deleted, err := deleteComputeDomain(ctx, c, cd, tracker)
		if err != nil {
			recordComputeDomainDeleteFailed(recorder, wl, cd, err)
			return fmt.Errorf("deleting %s ComputeDomain %q: %w", reason, cd.Name, err)
		}
		if deleted {
			log.V(3).Info("Deleted ComputeDomain", "computeDomain", cd.Name, "reason", reason)
			recordComputeDomainDeleted(recorder, wl, cd)
		}
	}
	return nil
}

func computeDomainName(workloadName, suffix string) string {
	prefix := strings.ReplaceAll(workloadName, ".", "-")
	maxPrefixLen := maxComputeDomainNameLen - 1 - len(suffix)
	if len(prefix) > maxPrefixLen {
		prefix = prefix[:maxPrefixLen]
	}
	prefix = strings.Trim(prefix, "-")
	if prefix == "" {
		prefix = "cd"
	}
	return prefix + "-" + suffix
}

// computeDomainAge returns the elapsed time since cd creation at now.
// If cd has no creation timestamp or now is earlier, computeDomainAge returns 0.
func computeDomainAge(cd *nvv1beta1.ComputeDomain, now time.Time) time.Duration {
	if cd.CreationTimestamp.IsZero() {
		return 0
	}
	return max(now.Sub(cd.CreationTimestamp.Time), 0)
}

// partitionCurrentComputeDomains splits cds into non-deleting ComputeDomains sorted oldest-first
// and the oldest deleting ComputeDomain (if any).
func partitionCurrentComputeDomains(
	cds []nvv1beta1.ComputeDomain,
) ([]*nvv1beta1.ComputeDomain, *nvv1beta1.ComputeDomain) {
	var active []*nvv1beta1.ComputeDomain
	var oldestDeleting *nvv1beta1.ComputeDomain
	for i := range cds {
		cd := &cds[i]
		if cd.DeletionTimestamp.IsZero() {
			active = append(active, cd)
			continue
		}
		if oldestDeleting == nil || compareComputeDomainsByAge(cd, oldestDeleting) < 0 {
			oldestDeleting = cd
		}
	}
	slices.SortFunc(active, compareComputeDomainsByAge)
	return active, oldestDeleting
}

func compareComputeDomainsByAge(a, b *nvv1beta1.ComputeDomain) int {
	if a.CreationTimestamp.Before(&b.CreationTimestamp) {
		return -1
	}
	if b.CreationTimestamp.Before(&a.CreationTimestamp) {
		return 1
	}
	return cmp.Compare(a.Name, b.Name)
}

// computeWorkloadReservationKey returns the Workload-scoped portion of the activation key:
// eviction count, requeue count, QuotaReserved and Evicted condition transition metadata,
// and admitted ClusterQueue. It stays constant across unrelated Workload updates.
func computeWorkloadReservationKey(wl *kueue.Workload) string {
	if wl == nil {
		return ""
	}
	var evictions int64
	if wl.Status.SchedulingStats != nil {
		for i := range wl.Status.SchedulingStats.Evictions {
			evictions += int64(wl.Status.SchedulingStats.Evictions[i].Count)
		}
	}
	var requeues int32
	if wl.Status.RequeueState != nil && wl.Status.RequeueState.Count != nil {
		requeues = *wl.Status.RequeueState.Count
	}
	var quotaReserved string
	if c := apimeta.FindStatusCondition(wl.Status.Conditions, kueue.WorkloadQuotaReserved); c != nil && !c.LastTransitionTime.IsZero() {
		quotaReserved = c.LastTransitionTime.UTC().Format(time.RFC3339)
	}
	var evicted string
	if c := apimeta.FindStatusCondition(wl.Status.Conditions, kueue.WorkloadEvicted); c != nil {
		if !c.LastTransitionTime.IsZero() {
			evicted = string(c.Status) + "@" + c.LastTransitionTime.UTC().Format(time.RFC3339)
		} else {
			evicted = string(c.Status)
		}
	}
	var clusterQueue string
	if wl.Status.Admission != nil {
		clusterQueue = string(wl.Status.Admission.ClusterQueue)
	}
	return fmt.Sprintf(
		"e=%d;r=%d;q=%s;ev=%s;cq=%s",
		evictions,
		requeues,
		quotaReserved,
		evicted,
		clusterQueue,
	)
}

// ComputeActivationKey returns a deterministic identity for the current admission attempt
// of check on wl. It stays stable across unrelated Workload updates (such as another
// AdmissionCheck updating its own state, PodsReady updates, or metadata edits), and
// changes whenever wl is evicted, re-queued, re-reserved, or check resets or retries.
func ComputeActivationKey(wl *kueue.Workload, check *kueue.AdmissionCheckState) string {
	var checkName, checkTransition string
	var checkRetry int32
	if check != nil {
		checkName = string(check.Name)
		if !check.LastTransitionTime.IsZero() {
			checkTransition = check.LastTransitionTime.UTC().Format(time.RFC3339)
		}
		if check.RetryCount != nil {
			checkRetry = *check.RetryCount
		}
	}
	return fmt.Sprintf(
		"v1:%s;c=%s;ct=%s;cr=%d",
		computeWorkloadReservationKey(wl),
		checkName,
		checkTransition,
		checkRetry,
	)
}

// isStaleActivatedComputeDomain reports whether cd was activated for a different
// admission attempt than activationKey. An empty annotation means unactivated;
// an exact match means activation for this admission attempt is in progress and
// safe to resume because the AdmissionCheck has not yet transitioned to Ready.
func isStaleActivatedComputeDomain(cd *nvv1beta1.ComputeDomain, activationKey string) bool {
	activated := cd.Annotations[constants.ActivatedAnnotation]
	return activated != "" && activated != activationKey
}

func findStaleActivatedComputeDomain(cds []nvv1beta1.ComputeDomain, activationKey string) *nvv1beta1.ComputeDomain {
	var oldest *nvv1beta1.ComputeDomain
	for i := range cds {
		if !isStaleActivatedComputeDomain(&cds[i], activationKey) {
			continue
		}
		if oldest == nil || compareComputeDomainsByAge(&cds[i], oldest) < 0 {
			oldest = &cds[i]
		}
	}
	return oldest
}
