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
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	nvv1beta1 "sigs.k8s.io/dra-driver-nvidia-gpu/api/nvidia.com/resource/v1beta1"

	"github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/internal/constants"
)

const (
	maxComputeDomainNameLen = 63
	computeDomainSuffixLen  = 5
)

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

// deleteUnactivatedComputeDomains deletes each non-deleting ComputeDomain in cds.
func deleteUnactivatedComputeDomains(ctx context.Context, c client.Client, cds []nvv1beta1.ComputeDomain) error {
	for i := range cds {
		cd := &cds[i]
		if !cd.DeletionTimestamp.IsZero() {
			continue
		}
		if _, err := deleteComputeDomain(ctx, c, cd); err != nil {
			return fmt.Errorf("deleting unneeded unactivated ComputeDomain %q: %w", cd.Name, err)
		}
	}
	return nil
}

// deleteDuplicateComputeDomains deletes each duplicate unactivated ComputeDomain in extras.
func deleteDuplicateComputeDomains(ctx context.Context, c client.Client, extras []*nvv1beta1.ComputeDomain) error {
	log := ctrl.LoggerFrom(ctx)
	for _, extra := range extras {
		deleted, err := deleteComputeDomain(ctx, c, extra)
		if err != nil {
			return fmt.Errorf("deleting duplicate unactivated ComputeDomain %q: %w", extra.Name, err)
		}
		if deleted {
			log.V(2).Info("Deleted duplicate unactivated ComputeDomain", "computeDomain", extra.Name)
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
