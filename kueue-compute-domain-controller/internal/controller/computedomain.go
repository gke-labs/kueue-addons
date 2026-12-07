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
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	resourcev1 "k8s.io/api/resource/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	nvv1beta1 "sigs.k8s.io/dra-driver-nvidia-gpu/api/nvidia.com/resource/v1beta1"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/internal/constants"
)

const (
	maxComputeDomainNameLen = 63
	computeDomainSuffixLen  = 5
	maxCreateAttempts       = 5
)

var errComputeDomainNameCollision = errors.New("failed to allocate unique ComputeDomain name")

func (r *WorkloadReconciler) createComputeDomain(ctx context.Context, wl *kueue.Workload) (*nvv1beta1.ComputeDomain, error) {
	log := ctrl.LoggerFrom(ctx)
	for range maxCreateAttempts {
		name := computeDomainName(wl.Name, r.randSuffix())

		existingRCT := &resourcev1.ResourceClaimTemplate{}
		err := r.apiReader.Get(ctx, types.NamespacedName{Namespace: wl.Namespace, Name: name}, existingRCT)
		if err == nil {
			log.V(2).Info("Candidate ResourceClaimTemplate name already exists, retrying", "claimTemplate", name)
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
				log.V(2).Info("Candidate ComputeDomain name already exists, retrying", "computeDomain", name)
				continue
			}
			return nil, fmt.Errorf("creating ComputeDomain %q: %w", name, err)
		}
		log.V(2).Info("Created ComputeDomain", "computeDomain", cd.Name)
		return cd, nil
	}
	return nil, fmt.Errorf("%w after %d attempts", errComputeDomainNameCollision, maxCreateAttempts)
}

func (r *WorkloadReconciler) deleteUnactivatedComputeDomains(ctx context.Context, cds []nvv1beta1.ComputeDomain) error {
	for i := range cds {
		cd := &cds[i]
		if !cd.DeletionTimestamp.IsZero() {
			continue
		}
		if err := r.client.Delete(ctx, cd); err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("deleting unneeded unactivated ComputeDomain %q: %w", cd.Name, err)
		}
	}
	return nil
}

func (r *WorkloadReconciler) deleteDuplicateComputeDomains(ctx context.Context, extras []*nvv1beta1.ComputeDomain) error {
	log := ctrl.LoggerFrom(ctx)
	for _, extra := range extras {
		if err := r.client.Delete(ctx, extra); err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("deleting duplicate unactivated ComputeDomain %q: %w", extra.Name, err)
		}
		log.V(2).Info("Deleted duplicate unactivated ComputeDomain", "computeDomain", extra.Name)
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

func (r *WorkloadReconciler) computeDomainAge(cd *nvv1beta1.ComputeDomain) time.Duration {
	if cd.CreationTimestamp.IsZero() {
		return 0
	}
	return max(r.clock.Since(cd.CreationTimestamp.Time), 0)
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
