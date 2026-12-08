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

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	nvv1beta1 "sigs.k8s.io/dra-driver-nvidia-gpu/api/nvidia.com/resource/v1beta1"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/internal/constants"
)

const (
	computeDomainWorkloadUIDIndexKey = "metadata.labels." + constants.WorkloadUIDLabel
	computeDomainUIDIndexKey         = "metadata.uid"
	workloadUIDIndexKey              = "metadata.uid"
	workloadAdmissionCheckIndexKey   = "status.admissionChecks.name"
	activePodComputeDomainIndexKey   = "activePod." + constants.PodComputeDomainLabel
)

// SetupIndexers registers the field indexes required by the controllers.
func SetupIndexers(ctx context.Context, indexer client.FieldIndexer) error {
	if err := indexer.IndexField(
		ctx,
		&nvv1beta1.ComputeDomain{},
		computeDomainWorkloadUIDIndexKey,
		indexComputeDomainByWorkloadUID,
	); err != nil {
		return fmt.Errorf("indexing ComputeDomain by workload UID: %w", err)
	}
	if err := indexer.IndexField(
		ctx,
		&nvv1beta1.ComputeDomain{},
		computeDomainUIDIndexKey,
		indexComputeDomainByUID,
	); err != nil {
		return fmt.Errorf("indexing ComputeDomain by UID: %w", err)
	}
	if err := indexer.IndexField(
		ctx,
		&kueue.Workload{},
		workloadUIDIndexKey,
		indexWorkloadByUID,
	); err != nil {
		return fmt.Errorf("indexing Workload by UID: %w", err)
	}
	if err := indexer.IndexField(
		ctx,
		&kueue.Workload{},
		workloadAdmissionCheckIndexKey,
		indexWorkloadByAdmissionCheck,
	); err != nil {
		return fmt.Errorf("indexing Workload by AdmissionCheck name: %w", err)
	}
	if err := indexer.IndexField(
		ctx,
		&corev1.Pod{},
		activePodComputeDomainIndexKey,
		indexActivePodByComputeDomain,
	); err != nil {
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

func indexComputeDomainByUID(obj client.Object) []string {
	cd, ok := obj.(*nvv1beta1.ComputeDomain)
	if !ok || cd.UID == "" {
		return nil
	}
	return []string{string(cd.UID)}
}

func indexWorkloadByUID(obj client.Object) []string {
	if obj.GetUID() == "" {
		return nil
	}
	return []string{string(obj.GetUID())}
}

func indexWorkloadByAdmissionCheck(obj client.Object) []string {
	wl, ok := obj.(*kueue.Workload)
	if !ok || len(wl.Status.AdmissionChecks) == 0 {
		return nil
	}
	names := make([]string, 0, len(wl.Status.AdmissionChecks))
	for i := range wl.Status.AdmissionChecks {
		if wl.Status.AdmissionChecks[i].Name != "" {
			names = append(names, string(wl.Status.AdmissionChecks[i].Name))
		}
	}
	return names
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
