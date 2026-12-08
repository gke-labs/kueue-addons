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

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	nvv1beta1 "sigs.k8s.io/dra-driver-nvidia-gpu/api/nvidia.com/resource/v1beta1"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/internal/constants"
)

const (
	maxComputeDomainNameLen = 63
	computeDomainSuffixLen  = 5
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

// deleteComputeDomain deletes cd.
// If cd.UID is not empty, deleteComputeDomain sets a UID precondition on the delete request.
// If cd does not exist, deleteComputeDomain returns false and nil.
// Otherwise, it returns true and nil on success.
func deleteComputeDomain(ctx context.Context, c client.Client, cd *nvv1beta1.ComputeDomain) (bool, error) {
	var opts []client.DeleteOption
	if cd.UID != "" {
		opts = append(opts, client.Preconditions{UID: &cd.UID})
	}
	if err := c.Delete(ctx, cd, opts...); err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

// deleteActiveComputeDomains deletes each non-deleting ComputeDomain in cds.
// If a ComputeDomain already has a deletion timestamp, deleteActiveComputeDomains skips it.
// It logs each confirmed deletion at V(3) with reason.
func deleteActiveComputeDomains(
	ctx context.Context,
	c client.Client,
	cds []*nvv1beta1.ComputeDomain,
	reason string,
) error {
	log := ctrl.LoggerFrom(ctx)
	for _, cd := range cds {
		if !cd.DeletionTimestamp.IsZero() {
			continue
		}
		deleted, err := deleteComputeDomain(ctx, c, cd)
		if err != nil {
			return fmt.Errorf("deleting %s ComputeDomain %q: %w", reason, cd.Name, err)
		}
		if deleted {
			log.V(3).Info("Deleted ComputeDomain", "computeDomain", cd.Name, "reason", reason)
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
