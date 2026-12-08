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
	corev1 "k8s.io/api/core/v1"
)

// PodWrapper wraps a corev1.Pod for constructing test fixtures.
type PodWrapper struct {
	corev1.Pod
}

// MakePod returns a new PodWrapper with the given name and namespace.
// The Pod has no containers and no defaults, so a test sets every other field that it needs.
func MakePod(name, namespace string) *PodWrapper {
	return &PodWrapper{
		Name:      name,
		Namespace: namespace,
	}
}

// Clone returns a deep copy of the wrapper so test cases can diverge from a shared base safely.
func (w *PodWrapper) Clone() *PodWrapper {
	return &PodWrapper{
		Pod: *w.DeepCopy(),
	}
}

// Obj returns the underlying Pod object.
func (w *PodWrapper) Obj() *corev1.Pod {
	return &w.Pod
}

// GenerateName sets metadata.generateName.
func (w *PodWrapper) GenerateName(prefix string) *PodWrapper {
	w.Pod.GenerateName = prefix
	return w
}

// Label sets a label on the Pod.
func (w *PodWrapper) Label(key, value string) *PodWrapper {
	if w.Labels == nil {
		w.Labels = make(map[string]string, 1)
	}
	w.Labels[key] = value
	return w
}

// Annotation sets an annotation on the Pod.
func (w *PodWrapper) Annotation(key, value string) *PodWrapper {
	if w.Annotations == nil {
		w.Annotations = make(map[string]string, 1)
	}
	w.Annotations[key] = value
	return w
}

// PodResourceClaims appends the given entries to spec.resourceClaims.
func (w *PodWrapper) PodResourceClaims(claims ...corev1.PodResourceClaim) *PodWrapper {
	w.Spec.ResourceClaims = append(w.Spec.ResourceClaims, claims...)
	return w
}

// ResourceClaimTemplate appends an entry to spec.resourceClaims that has the given name and
// that references the given ResourceClaimTemplate. It adds no reference to a container.
func (w *PodWrapper) ResourceClaimTemplate(claimName, templateName string) *PodWrapper {
	return w.PodResourceClaims(corev1.PodResourceClaim{
		Name:                      claimName,
		ResourceClaimTemplateName: &templateName,
	})
}

// InitContainer appends an init container with the given name.
// The init container references the given claims in resources.claims.
func (w *PodWrapper) InitContainer(name string, claims ...corev1.ResourceClaim) *PodWrapper {
	w.Spec.InitContainers = append(w.Spec.InitContainers, corev1.Container{
		Name: name,
		Resources: corev1.ResourceRequirements{
			Claims: claims,
		},
	})
	return w
}

// Container appends a container with the given name.
// The container references the given claims in resources.claims.
func (w *PodWrapper) Container(name string, claims ...corev1.ResourceClaim) *PodWrapper {
	w.Spec.Containers = append(w.Spec.Containers, corev1.Container{
		Name: name,
		Resources: corev1.ResourceRequirements{
			Claims: claims,
		},
	})
	return w
}

// Image sets the image of every init container and container that the Pod already has.
// It does not apply to a container that is added later, so it goes after the containers in the chain.
func (w *PodWrapper) Image(image string) *PodWrapper {
	for _, containers := range [][]corev1.Container{w.Spec.InitContainers, w.Spec.Containers} {
		for i := range containers {
			containers[i].Image = image
		}
	}
	return w
}

// RestrictedSecurityContext sets security contexts that satisfy the "restricted" Pod Security Standard.
// On the Pod it sets runAsNonRoot=true and the RuntimeDefault seccomp profile. On every init container
// and container that the Pod already has it sets allowPrivilegeEscalation=false, drops ALL capabilities,
// and sets runAsUser=1000. It does not apply to a container that is added later, so it goes after the
// containers in the chain.
func (w *PodWrapper) RestrictedSecurityContext() *PodWrapper {
	w.Spec.SecurityContext = &corev1.PodSecurityContext{
		RunAsNonRoot: new(true),
		SeccompProfile: &corev1.SeccompProfile{
			Type: corev1.SeccompProfileTypeRuntimeDefault,
		},
	}
	for _, containers := range [][]corev1.Container{w.Spec.InitContainers, w.Spec.Containers} {
		for i := range containers {
			containers[i].SecurityContext = &corev1.SecurityContext{
				AllowPrivilegeEscalation: new(false),
				Capabilities: &corev1.Capabilities{
					Drop: []corev1.Capability{"ALL"},
				},
				RunAsUser: new(int64(1000)),
			}
		}
	}
	return w
}

// EphemeralContainers appends the given entries to spec.ephemeralContainers.
func (w *PodWrapper) EphemeralContainers(containers ...corev1.EphemeralContainer) *PodWrapper {
	w.Spec.EphemeralContainers = append(w.Spec.EphemeralContainers, containers...)
	return w
}

// Phase sets status.phase on the Pod.
func (w *PodWrapper) Phase(phase corev1.PodPhase) *PodWrapper {
	w.Status.Phase = phase
	return w
}
