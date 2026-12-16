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
	"sync"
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

	// conflictRequeueDelay is the delay before retrying a reconcile after an
	// optimistic-lock or precondition 409 Conflict. It gives the informer cache
	// time to observe the concurrent write instead of spinning in tight error retries.
	conflictRequeueDelay = 100 * time.Millisecond

	// maxFastConflictRetries bounds consecutive fast requeues for a single reconcile key
	// after 409 Conflict before falling back to controller-runtime error backoff and metrics.
	maxFastConflictRetries = 5

	eventReasonComputeDomainDeleted      = "ComputeDomainDeleted"
	eventReasonComputeDomainDeleteFailed = "ComputeDomainDeleteFailed"
)

type ownedAdmissionCheck struct {
	state                 kueue.AdmissionCheckState
	parametersUnsupported bool
}

// conflictTracker bounds consecutive fast requeues after 409 Conflict per reconcile key.
// Once a key exceeds maxRetries consecutive conflicts, handle deletes the entry and
// returns the wrapped error so controller-runtime engages exponential backoff, ERROR
// logging, and reconcile error metrics.
type conflictTracker struct {
	mu         sync.Mutex
	maxRetries int
	counts     map[types.NamespacedName]int
}

func newConflictTracker(maxRetries int) *conflictTracker {
	return &conflictTracker{
		maxRetries: maxRetries,
		counts:     make(map[types.NamespacedName]int),
	}
}

func (t *conflictTracker) count(key types.NamespacedName) int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.counts[key]
}

func (t *conflictTracker) reset(key types.NamespacedName) {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.counts, key)
}

// handle records a 409 Conflict for key. While consecutive conflicts stay within
// maxRetries, it logs msg at V(4) (when non-empty) and returns a fast requeue.
// Once retries exceed maxRetries, it deletes key from the map and returns err.
func (t *conflictTracker) handle(
	ctx context.Context,
	key types.NamespacedName,
	err error,
	msg string,
	keysAndValues ...any,
) (ctrl.Result, error) {
	t.mu.Lock()
	if t.counts == nil {
		t.counts = make(map[types.NamespacedName]int)
	}
	attempt := t.counts[key] + 1
	if attempt > t.maxRetries {
		delete(t.counts, key)
		t.mu.Unlock()
		return ctrl.Result{}, err
	}
	t.counts[key] = attempt
	t.mu.Unlock()
	if msg != "" {
		kvs := make([]any, 0, len(keysAndValues)+2)
		kvs = append(kvs, keysAndValues...)
		kvs = append(kvs, "attempt", attempt)
		ctrl.LoggerFrom(ctx).V(4).Info(msg, kvs...)
	}
	return ctrl.Result{RequeueAfter: conflictRequeueDelay}, nil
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

// deleteComputeDomain deletes cd, with a UID precondition if cd.UID is not empty.
// It returns true if the delete request was accepted, and false and nil if cd does not exist.
// It counts the result in computedomains_deleted_total, except NotFound and a failed UID precondition.
func deleteComputeDomain(
	ctx context.Context,
	c client.Client,
	cd *nvv1beta1.ComputeDomain,
	tracker *roletracker.RoleTracker,
) (bool, error) {
	var opts []client.DeleteOption
	if cd.UID != "" {
		opts = append(opts, client.Preconditions{UID: &cd.UID})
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
// If err is a conflict (a failed UID precondition), it also does nothing.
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
// It logs each confirmed deletion with reason.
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
			if apierrors.IsConflict(err) {
				log.V(4).Info("Conflict deleting ComputeDomain", "computeDomain", cd.Name, "reason", reason)
			} else {
				recordComputeDomainDeleteFailed(recorder, wl, cd, err)
			}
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

// isStaleActivatedComputeDomain reports whether cd was activated for a different
// Workload ResourceVersion than workloadRV. An empty annotation means unactivated;
// an exact match means activation for this Workload version is in progress and
// safe to resume because the AdmissionCheck has not yet transitioned to Ready.
func isStaleActivatedComputeDomain(cd *nvv1beta1.ComputeDomain, workloadRV string) bool {
	activatedRV := cd.Annotations[constants.ActivatedAnnotation]
	return activatedRV != "" && activatedRV != workloadRV
}

func findStaleActivatedComputeDomain(cds []nvv1beta1.ComputeDomain, workloadRV string) *nvv1beta1.ComputeDomain {
	var oldest *nvv1beta1.ComputeDomain
	for i := range cds {
		if !isStaleActivatedComputeDomain(&cds[i], workloadRV) {
			continue
		}
		if oldest == nil || compareComputeDomainsByAge(&cds[i], oldest) < 0 {
			oldest = &cds[i]
		}
	}
	return oldest
}
