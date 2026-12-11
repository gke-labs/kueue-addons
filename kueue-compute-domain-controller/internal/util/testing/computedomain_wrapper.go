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

package testing

import (
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	nvv1beta1 "sigs.k8s.io/dra-driver-nvidia-gpu/api/nvidia.com/resource/v1beta1"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/internal/constants"
)

// ComputeDomainWrapper wraps an nvv1beta1.ComputeDomain for constructing test fixtures.
type ComputeDomainWrapper struct {
	nvv1beta1.ComputeDomain
}

// MakeComputeDomain returns a new ComputeDomainWrapper with the given name and namespace.
func MakeComputeDomain(name, namespace string) *ComputeDomainWrapper {
	return &ComputeDomainWrapper{
		Name:      name,
		Namespace: namespace,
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
}

// Clone returns a deep copy of the wrapper so test cases can diverge from a shared base safely.
func (w *ComputeDomainWrapper) Clone() *ComputeDomainWrapper {
	return &ComputeDomainWrapper{
		ComputeDomain: *w.DeepCopy(),
	}
}

// Obj returns the underlying ComputeDomain object.
func (w *ComputeDomainWrapper) Obj() *nvv1beta1.ComputeDomain {
	return &w.ComputeDomain
}

// UID sets metadata.uid.
func (w *ComputeDomainWrapper) UID(uid types.UID) *ComputeDomainWrapper {
	w.ComputeDomain.UID = uid
	return w
}

// ResourceVersion sets metadata.resourceVersion.
func (w *ComputeDomainWrapper) ResourceVersion(rv string) *ComputeDomainWrapper {
	w.ComputeDomain.ResourceVersion = rv
	return w
}

// CreationTimestamp sets metadata.creationTimestamp.
func (w *ComputeDomainWrapper) CreationTimestamp(t time.Time) *ComputeDomainWrapper {
	w.ComputeDomain.CreationTimestamp = metav1.NewTime(t)
	return w
}

// DeletionTimestamp sets metadata.deletionTimestamp.
func (w *ComputeDomainWrapper) DeletionTimestamp(t time.Time) *ComputeDomainWrapper {
	ts := metav1.NewTime(t)
	w.ComputeDomain.DeletionTimestamp = &ts
	return w
}

// Finalizers sets metadata.finalizers.
func (w *ComputeDomainWrapper) Finalizers(finalizers ...string) *ComputeDomainWrapper {
	w.ComputeDomain.Finalizers = finalizers
	return w
}

// Label sets a metadata label on the ComputeDomain.
func (w *ComputeDomainWrapper) Label(key, value string) *ComputeDomainWrapper {
	if w.Labels == nil {
		w.Labels = make(map[string]string, 1)
	}
	w.Labels[key] = value
	return w
}

// WorkloadUID sets the managed workload-uid label.
func (w *ComputeDomainWrapper) WorkloadUID(uid types.UID) *ComputeDomainWrapper {
	return w.Label(constants.WorkloadUIDLabel, string(uid))
}

// Annotation sets a metadata annotation on the ComputeDomain.
func (w *ComputeDomainWrapper) Annotation(key, value string) *ComputeDomainWrapper {
	if w.Annotations == nil {
		w.Annotations = make(map[string]string, 1)
	}
	w.Annotations[key] = value
	return w
}

// Activated sets the activated annotation to the given Workload ResourceVersion.
func (w *ComputeDomainWrapper) Activated(workloadRV string) *ComputeDomainWrapper {
	return w.Annotation(constants.ActivatedAnnotation, workloadRV)
}

// OwnerWorkload sets a Workload controller OwnerReference (with BlockOwnerDeletion=false)
// and the matching workload-uid label.
func (w *ComputeDomainWrapper) OwnerWorkload(wl *kueue.Workload) *ComputeDomainWrapper {
	w.WorkloadUID(wl.UID)
	w.OwnerReferences = []metav1.OwnerReference{
		{
			APIVersion:         kueue.SchemeGroupVersion.String(),
			Kind:               "Workload",
			Name:               wl.Name,
			UID:                wl.UID,
			Controller:         new(true),
			BlockOwnerDeletion: new(false),
		},
	}
	return w
}
