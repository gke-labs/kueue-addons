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

	resourcev1 "k8s.io/api/resource/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/internal/constants"
)

const defaultComputeDomainDeviceClassName = "compute-domain-default-channel.nvidia.com"

// ResourceClaimTemplateWrapper wraps a resourcev1.ResourceClaimTemplate for constructing test fixtures.
type ResourceClaimTemplateWrapper struct {
	resourcev1.ResourceClaimTemplate
}

// MakeResourceClaimTemplate returns a new ResourceClaimTemplateWrapper with the given name and namespace.
func MakeResourceClaimTemplate(name, namespace string) *ResourceClaimTemplateWrapper {
	return &ResourceClaimTemplateWrapper{
		Name:      name,
		Namespace: namespace,
		Spec: resourcev1.ResourceClaimTemplateSpec{
			Spec: resourcev1.ResourceClaimSpec{
				Devices: resourcev1.DeviceClaim{
					Requests: []resourcev1.DeviceRequest{
						{
							Name: "channel",
							Exactly: &resourcev1.ExactDeviceRequest{
								DeviceClassName: defaultComputeDomainDeviceClassName,
							},
						},
					},
				},
			},
		},
	}
}

// Clone returns a deep copy of the wrapper so test cases can diverge from a shared base safely.
func (w *ResourceClaimTemplateWrapper) Clone() *ResourceClaimTemplateWrapper {
	return &ResourceClaimTemplateWrapper{
		ResourceClaimTemplate: *w.DeepCopy(),
	}
}

// Obj returns the underlying ResourceClaimTemplate object.
func (w *ResourceClaimTemplateWrapper) Obj() *resourcev1.ResourceClaimTemplate {
	return &w.ResourceClaimTemplate
}

// DeletionTimestamp sets metadata.deletionTimestamp.
func (w *ResourceClaimTemplateWrapper) DeletionTimestamp(t time.Time) *ResourceClaimTemplateWrapper {
	ts := metav1.NewTime(t)
	w.ResourceClaimTemplate.DeletionTimestamp = &ts
	return w
}

// Finalizers sets metadata.finalizers.
func (w *ResourceClaimTemplateWrapper) Finalizers(finalizers ...string) *ResourceClaimTemplateWrapper {
	w.ResourceClaimTemplate.Finalizers = finalizers
	return w
}

// ComputeDomainUID sets the NVIDIA driver computeDomain UID label.
func (w *ResourceClaimTemplateWrapper) ComputeDomainUID(uid types.UID) *ResourceClaimTemplateWrapper {
	if w.Labels == nil {
		w.Labels = make(map[string]string, 1)
	}
	w.Labels[constants.DriverComputeDomainLabel] = string(uid)
	return w
}

// WorkloadTarget sets the NVIDIA driver computeDomainTarget="Workload" label.
func (w *ResourceClaimTemplateWrapper) WorkloadTarget() *ResourceClaimTemplateWrapper {
	if w.Labels == nil {
		w.Labels = make(map[string]string, 1)
	}
	w.Labels[constants.DriverComputeDomainTargetLabel] = constants.DriverComputeDomainTargetWorkload
	return w
}
