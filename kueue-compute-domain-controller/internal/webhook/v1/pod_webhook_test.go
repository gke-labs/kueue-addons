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

package v1

import (
	"encoding/json"
	"errors"
	"net/http"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	admissionv1 "k8s.io/api/admission/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	"github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/internal/constants"
)

const (
	testNamespace       = "default"
	testCDName          = "train-x7k2p"
	testOtherCDName     = "other-cd"
	testUserClaim       = "user-claim"
	testUserTemplate    = "user-claim-tmpl"
	testContainerApp    = "app"
	testContainerTrain  = "trainer"
	testContainerWorker = "worker"
	testContainerInit   = "init-gpu"
	testContainerSide   = "sidecar"
)

func TestPodCustomDefaulterDefault(t *testing.T) {
	testCases := map[string]struct {
		pod            *corev1.Pod
		wantPod        *corev1.Pod
		wantReason     metav1.StatusReason
		wantCauses     []metav1.StatusCause
		wantErrMessage string
	}{
		"pod without label is a no-op": {
			pod: &corev1.Pod{
				Name:      "unlabeled-pod",
				Namespace: testNamespace,
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: testContainerApp}},
				},
			},
			wantPod: &corev1.Pod{
				Name:      "unlabeled-pod",
				Namespace: testNamespace,
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: testContainerApp}},
				},
			},
		},
		"pod without label and invalid annotation is still a no-op": {
			pod: &corev1.Pod{
				Name:      "unlabeled-with-bad-annotation",
				Namespace: testNamespace,
				Annotations: map[string]string{
					constants.PodContainersAnnotation: "missing,missing",
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: testContainerApp}},
				},
			},
			wantPod: &corev1.Pod{
				Name:      "unlabeled-with-bad-annotation",
				Namespace: testNamespace,
				Annotations: map[string]string{
					constants.PodContainersAnnotation: "missing,missing",
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: testContainerApp}},
				},
			},
		},
		"injects claim and container reference into single container": {
			pod: &corev1.Pod{
				Name:      "gpu-pod",
				Namespace: testNamespace,
				Labels: map[string]string{
					constants.PodComputeDomainLabel: testCDName,
				},
				Annotations: map[string]string{
					constants.PodContainersAnnotation: testContainerTrain,
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: testContainerTrain}},
				},
			},
			wantPod: &corev1.Pod{
				Name:      "gpu-pod",
				Namespace: testNamespace,
				Labels: map[string]string{
					constants.PodComputeDomainLabel: testCDName,
				},
				Annotations: map[string]string{
					constants.PodContainersAnnotation: testContainerTrain,
				},
				Spec: corev1.PodSpec{
					ResourceClaims: []corev1.PodResourceClaim{
						{
							Name:                      constants.PodResourceClaimName,
							ResourceClaimTemplateName: new(testCDName),
						},
					},
					Containers: []corev1.Container{
						{
							Name: testContainerTrain,
							Resources: corev1.ResourceRequirements{
								Claims: []corev1.ResourceClaim{
									{Name: constants.PodResourceClaimName},
								},
							},
						},
					},
				},
			},
		},
		"injects claim into listed init and regular containers and leaves unlisted containers untouched": {
			pod: &corev1.Pod{
				GenerateName: "job-pod-",
				Namespace:    testNamespace,
				Labels: map[string]string{
					constants.PodComputeDomainLabel: testCDName,
				},
				Annotations: map[string]string{
					constants.PodContainersAnnotation: "init-gpu,trainer",
				},
				Spec: corev1.PodSpec{
					InitContainers: []corev1.Container{
						{Name: "init-cpu"},
						{Name: testContainerInit},
					},
					Containers: []corev1.Container{
						{Name: testContainerTrain},
						{Name: testContainerSide},
					},
				},
			},
			wantPod: &corev1.Pod{
				GenerateName: "job-pod-",
				Namespace:    testNamespace,
				Labels: map[string]string{
					constants.PodComputeDomainLabel: testCDName,
				},
				Annotations: map[string]string{
					constants.PodContainersAnnotation: "init-gpu,trainer",
				},
				Spec: corev1.PodSpec{
					ResourceClaims: []corev1.PodResourceClaim{
						{
							Name:                      constants.PodResourceClaimName,
							ResourceClaimTemplateName: new(testCDName),
						},
					},
					InitContainers: []corev1.Container{
						{Name: "init-cpu"},
						{
							Name: testContainerInit,
							Resources: corev1.ResourceRequirements{
								Claims: []corev1.ResourceClaim{
									{Name: constants.PodResourceClaimName},
								},
							},
						},
					},
					Containers: []corev1.Container{
						{
							Name: testContainerTrain,
							Resources: corev1.ResourceRequirements{
								Claims: []corev1.ResourceClaim{
									{Name: constants.PodResourceClaimName},
								},
							},
						},
						{Name: testContainerSide},
					},
				},
			},
		},
		"preserves existing pod and container resource claims": {
			pod: &corev1.Pod{
				Name:      "pod-with-existing-claims",
				Namespace: testNamespace,
				Labels: map[string]string{
					constants.PodComputeDomainLabel: testCDName,
				},
				Annotations: map[string]string{
					constants.PodContainersAnnotation: testContainerTrain,
				},
				Spec: corev1.PodSpec{
					ResourceClaims: []corev1.PodResourceClaim{
						{
							Name:                      testUserClaim,
							ResourceClaimTemplateName: new(testUserTemplate),
						},
					},
					Containers: []corev1.Container{
						{
							Name: testContainerTrain,
							Resources: corev1.ResourceRequirements{
								Claims: []corev1.ResourceClaim{
									{Name: testUserClaim, Request: "gpu-req"},
								},
							},
						},
						{
							Name: testContainerSide,
							Resources: corev1.ResourceRequirements{
								Claims: []corev1.ResourceClaim{
									{Name: testUserClaim},
								},
							},
						},
					},
				},
			},
			wantPod: &corev1.Pod{
				Name:      "pod-with-existing-claims",
				Namespace: testNamespace,
				Labels: map[string]string{
					constants.PodComputeDomainLabel: testCDName,
				},
				Annotations: map[string]string{
					constants.PodContainersAnnotation: testContainerTrain,
				},
				Spec: corev1.PodSpec{
					ResourceClaims: []corev1.PodResourceClaim{
						{
							Name:                      testUserClaim,
							ResourceClaimTemplateName: new(testUserTemplate),
						},
						{
							Name:                      constants.PodResourceClaimName,
							ResourceClaimTemplateName: new(testCDName),
						},
					},
					Containers: []corev1.Container{
						{
							Name: testContainerTrain,
							Resources: corev1.ResourceRequirements{
								Claims: []corev1.ResourceClaim{
									{Name: testUserClaim, Request: "gpu-req"},
									{Name: constants.PodResourceClaimName},
								},
							},
						},
						{
							Name: testContainerSide,
							Resources: corev1.ResourceRequirements{
								Claims: []corev1.ResourceClaim{
									{Name: testUserClaim},
								},
							},
						},
					},
				},
			},
		},
		"idempotent when matching pod claim exists and adds missing container references": {
			pod: &corev1.Pod{
				Name:      "partially-injected-pod",
				Namespace: testNamespace,
				Labels: map[string]string{
					constants.PodComputeDomainLabel: testCDName,
				},
				Annotations: map[string]string{
					constants.PodContainersAnnotation: "init-gpu,trainer,worker",
				},
				Spec: corev1.PodSpec{
					ResourceClaims: []corev1.PodResourceClaim{
						{
							Name:                      constants.PodResourceClaimName,
							ResourceClaimTemplateName: new(testCDName),
						},
					},
					InitContainers: []corev1.Container{
						{Name: testContainerInit},
					},
					Containers: []corev1.Container{
						{
							Name: testContainerTrain,
							Resources: corev1.ResourceRequirements{
								Claims: []corev1.ResourceClaim{
									{Name: constants.PodResourceClaimName},
								},
							},
						},
						{Name: testContainerWorker},
					},
				},
			},
			wantPod: &corev1.Pod{
				Name:      "partially-injected-pod",
				Namespace: testNamespace,
				Labels: map[string]string{
					constants.PodComputeDomainLabel: testCDName,
				},
				Annotations: map[string]string{
					constants.PodContainersAnnotation: "init-gpu,trainer,worker",
				},
				Spec: corev1.PodSpec{
					ResourceClaims: []corev1.PodResourceClaim{
						{
							Name:                      constants.PodResourceClaimName,
							ResourceClaimTemplateName: new(testCDName),
						},
					},
					InitContainers: []corev1.Container{
						{
							Name: testContainerInit,
							Resources: corev1.ResourceRequirements{
								Claims: []corev1.ResourceClaim{
									{Name: constants.PodResourceClaimName},
								},
							},
						},
					},
					Containers: []corev1.Container{
						{
							Name: testContainerTrain,
							Resources: corev1.ResourceRequirements{
								Claims: []corev1.ResourceClaim{
									{Name: constants.PodResourceClaimName},
								},
							},
						},
						{
							Name: testContainerWorker,
							Resources: corev1.ResourceRequirements{
								Claims: []corev1.ResourceClaim{
									{Name: constants.PodResourceClaimName},
								},
							},
						},
					},
				},
			},
		},
		"idempotent no-op when matching pod claim and all container references already exist": {
			pod: &corev1.Pod{
				Name:      "already-injected-pod",
				Namespace: testNamespace,
				Labels: map[string]string{
					constants.PodComputeDomainLabel: testCDName,
				},
				Annotations: map[string]string{
					constants.PodContainersAnnotation: testContainerTrain,
				},
				Spec: corev1.PodSpec{
					ResourceClaims: []corev1.PodResourceClaim{
						{
							Name:                      constants.PodResourceClaimName,
							ResourceClaimTemplateName: new(testCDName),
						},
					},
					Containers: []corev1.Container{
						{
							Name: testContainerTrain,
							Resources: corev1.ResourceRequirements{
								Claims: []corev1.ResourceClaim{
									{Name: constants.PodResourceClaimName},
								},
							},
						},
					},
				},
			},
			wantPod: &corev1.Pod{
				Name:      "already-injected-pod",
				Namespace: testNamespace,
				Labels: map[string]string{
					constants.PodComputeDomainLabel: testCDName,
				},
				Annotations: map[string]string{
					constants.PodContainersAnnotation: testContainerTrain,
				},
				Spec: corev1.PodSpec{
					ResourceClaims: []corev1.PodResourceClaim{
						{
							Name:                      constants.PodResourceClaimName,
							ResourceClaimTemplateName: new(testCDName),
						},
					},
					Containers: []corev1.Container{
						{
							Name: testContainerTrain,
							Resources: corev1.ResourceRequirements{
								Claims: []corev1.ResourceClaim{
									{Name: constants.PodResourceClaimName},
								},
							},
						},
					},
				},
			},
		},
		"keeps existing container reference that sets Request and adds no second reference": {
			pod: &corev1.Pod{
				Name:      "container-ref-with-request",
				Namespace: testNamespace,
				Labels: map[string]string{
					constants.PodComputeDomainLabel: testCDName,
				},
				Annotations: map[string]string{
					constants.PodContainersAnnotation: testContainerTrain,
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{
						{
							Name: testContainerTrain,
							Resources: corev1.ResourceRequirements{
								Claims: []corev1.ResourceClaim{
									{Name: constants.PodResourceClaimName, Request: "channel-req"},
								},
							},
						},
					},
				},
			},
			wantPod: &corev1.Pod{
				Name:      "container-ref-with-request",
				Namespace: testNamespace,
				Labels: map[string]string{
					constants.PodComputeDomainLabel: testCDName,
				},
				Annotations: map[string]string{
					constants.PodContainersAnnotation: testContainerTrain,
				},
				Spec: corev1.PodSpec{
					ResourceClaims: []corev1.PodResourceClaim{
						{
							Name:                      constants.PodResourceClaimName,
							ResourceClaimTemplateName: new(testCDName),
						},
					},
					Containers: []corev1.Container{
						{
							Name: testContainerTrain,
							Resources: corev1.ResourceRequirements{
								Claims: []corev1.ResourceClaim{
									{Name: constants.PodResourceClaimName, Request: "channel-req"},
								},
							},
						},
					},
				},
			},
		},
		"accepts two matching pod claim entries and adds no third entry": {
			pod: &corev1.Pod{
				Name:      "duplicate-matching-pod-claims",
				Namespace: testNamespace,
				Labels: map[string]string{
					constants.PodComputeDomainLabel: testCDName,
				},
				Annotations: map[string]string{
					constants.PodContainersAnnotation: testContainerTrain,
				},
				Spec: corev1.PodSpec{
					ResourceClaims: []corev1.PodResourceClaim{
						{
							Name:                      constants.PodResourceClaimName,
							ResourceClaimTemplateName: new(testCDName),
						},
						{
							Name:                      constants.PodResourceClaimName,
							ResourceClaimTemplateName: new(testCDName),
						},
					},
					Containers: []corev1.Container{{Name: testContainerTrain}},
				},
			},
			wantPod: &corev1.Pod{
				Name:      "duplicate-matching-pod-claims",
				Namespace: testNamespace,
				Labels: map[string]string{
					constants.PodComputeDomainLabel: testCDName,
				},
				Annotations: map[string]string{
					constants.PodContainersAnnotation: testContainerTrain,
				},
				Spec: corev1.PodSpec{
					ResourceClaims: []corev1.PodResourceClaim{
						{
							Name:                      constants.PodResourceClaimName,
							ResourceClaimTemplateName: new(testCDName),
						},
						{
							Name:                      constants.PodResourceClaimName,
							ResourceClaimTemplateName: new(testCDName),
						},
					},
					Containers: []corev1.Container{
						{
							Name: testContainerTrain,
							Resources: corev1.ResourceRequirements{
								Claims: []corev1.ResourceClaim{
									{Name: constants.PodResourceClaimName},
								},
							},
						},
					},
				},
			},
		},
		"injects reference into init and regular containers that share a listed name": {
			pod: &corev1.Pod{
				Name:      "same-name-init-and-regular",
				Namespace: testNamespace,
				Labels: map[string]string{
					constants.PodComputeDomainLabel: testCDName,
				},
				Annotations: map[string]string{
					constants.PodContainersAnnotation: testContainerTrain,
				},
				Spec: corev1.PodSpec{
					InitContainers: []corev1.Container{{Name: testContainerTrain}},
					Containers:     []corev1.Container{{Name: testContainerTrain}},
				},
			},
			wantPod: &corev1.Pod{
				Name:      "same-name-init-and-regular",
				Namespace: testNamespace,
				Labels: map[string]string{
					constants.PodComputeDomainLabel: testCDName,
				},
				Annotations: map[string]string{
					constants.PodContainersAnnotation: testContainerTrain,
				},
				Spec: corev1.PodSpec{
					ResourceClaims: []corev1.PodResourceClaim{
						{
							Name:                      constants.PodResourceClaimName,
							ResourceClaimTemplateName: new(testCDName),
						},
					},
					InitContainers: []corev1.Container{
						{
							Name: testContainerTrain,
							Resources: corev1.ResourceRequirements{
								Claims: []corev1.ResourceClaim{
									{Name: constants.PodResourceClaimName},
								},
							},
						},
					},
					Containers: []corev1.Container{
						{
							Name: testContainerTrain,
							Resources: corev1.ResourceRequirements{
								Claims: []corev1.ResourceClaim{
									{Name: constants.PodResourceClaimName},
								},
							},
						},
					},
				},
			},
		},
		"rejects pod without name and reports generateName in the error message": {
			pod: &corev1.Pod{
				GenerateName: "generated-pod-",
				Namespace:    testNamespace,
				Labels: map[string]string{
					constants.PodComputeDomainLabel: testCDName,
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: testContainerTrain}},
				},
			},
			wantReason: metav1.StatusReasonInvalid,
			wantCauses: []metav1.StatusCause{
				{
					Type:  metav1.CauseTypeFieldValueRequired,
					Field: containersAnnotationPath.String(),
				},
			},
			wantErrMessage: `Pod "generated-pod-" is invalid: metadata.annotations[compute-domain.kueue-addons.gke.io/containers]: Required value: required when label "compute-domain.kueue-addons.gke.io/name" is set`,
		},
		"rejects empty label value": {
			pod: &corev1.Pod{
				Name:      "empty-label",
				Namespace: testNamespace,
				Labels: map[string]string{
					constants.PodComputeDomainLabel: "",
				},
				Annotations: map[string]string{
					constants.PodContainersAnnotation: testContainerTrain,
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: testContainerTrain}},
				},
			},
			wantReason: metav1.StatusReasonInvalid,
			wantCauses: []metav1.StatusCause{
				{
					Type:  metav1.CauseTypeFieldValueInvalid,
					Field: computeDomainLabelPath.String(),
				},
			},
		},
		"rejects whitespace-only label value": {
			pod: &corev1.Pod{
				Name:      "whitespace-label",
				Namespace: testNamespace,
				Labels: map[string]string{
					constants.PodComputeDomainLabel: "   ",
				},
				Annotations: map[string]string{
					constants.PodContainersAnnotation: testContainerTrain,
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: testContainerTrain}},
				},
			},
			wantReason: metav1.StatusReasonInvalid,
			wantCauses: []metav1.StatusCause{
				{
					Type:  metav1.CauseTypeFieldValueInvalid,
					Field: computeDomainLabelPath.String(),
				},
			},
		},
		"rejects label value containing whitespace": {
			pod: &corev1.Pod{
				Name:      "label-with-space",
				Namespace: testNamespace,
				Labels: map[string]string{
					constants.PodComputeDomainLabel: "train x7k2p",
				},
				Annotations: map[string]string{
					constants.PodContainersAnnotation: testContainerTrain,
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: testContainerTrain}},
				},
			},
			wantReason: metav1.StatusReasonInvalid,
			wantCauses: []metav1.StatusCause{
				{
					Type:  metav1.CauseTypeFieldValueInvalid,
					Field: computeDomainLabelPath.String(),
				},
			},
		},
		"rejects label value not matching DNS-1123 label (uppercase and underscore)": {
			pod: &corev1.Pod{
				Name:      "label-invalid-chars",
				Namespace: testNamespace,
				Labels: map[string]string{
					constants.PodComputeDomainLabel: "Train_X7k2p",
				},
				Annotations: map[string]string{
					constants.PodContainersAnnotation: testContainerTrain,
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: testContainerTrain}},
				},
			},
			wantReason: metav1.StatusReasonInvalid,
			wantCauses: []metav1.StatusCause{
				{
					Type:  metav1.CauseTypeFieldValueInvalid,
					Field: computeDomainLabelPath.String(),
				},
			},
		},
		"rejects label value containing dots": {
			pod: &corev1.Pod{
				Name:      "label-with-dot",
				Namespace: testNamespace,
				Labels: map[string]string{
					constants.PodComputeDomainLabel: "train.x7k2p",
				},
				Annotations: map[string]string{
					constants.PodContainersAnnotation: testContainerTrain,
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: testContainerTrain}},
				},
			},
			wantReason: metav1.StatusReasonInvalid,
			wantCauses: []metav1.StatusCause{
				{
					Type:  metav1.CauseTypeFieldValueInvalid,
					Field: computeDomainLabelPath.String(),
				},
			},
		},
		"rejects label value exceeding 63 characters": {
			pod: &corev1.Pod{
				Name:      "label-too-long",
				Namespace: testNamespace,
				Labels: map[string]string{
					constants.PodComputeDomainLabel: "a234567890123456789012345678901234567890123456789012345678901234",
				},
				Annotations: map[string]string{
					constants.PodContainersAnnotation: testContainerTrain,
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: testContainerTrain}},
				},
			},
			wantReason: metav1.StatusReasonInvalid,
			wantCauses: []metav1.StatusCause{
				{
					Type:  metav1.CauseTypeFieldValueInvalid,
					Field: computeDomainLabelPath.String(),
				},
			},
		},
		"rejects missing containers annotation": {
			pod: &corev1.Pod{
				Name:      "missing-annotation",
				Namespace: testNamespace,
				Labels: map[string]string{
					constants.PodComputeDomainLabel: testCDName,
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: testContainerTrain}},
				},
			},
			wantReason: metav1.StatusReasonInvalid,
			wantCauses: []metav1.StatusCause{
				{
					Type:  metav1.CauseTypeFieldValueRequired,
					Field: containersAnnotationPath.String(),
				},
			},
		},
		"rejects empty containers annotation": {
			pod: &corev1.Pod{
				Name:      "empty-annotation",
				Namespace: testNamespace,
				Labels: map[string]string{
					constants.PodComputeDomainLabel: testCDName,
				},
				Annotations: map[string]string{
					constants.PodContainersAnnotation: "",
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: testContainerTrain}},
				},
			},
			wantReason: metav1.StatusReasonInvalid,
			wantCauses: []metav1.StatusCause{
				{
					Type:  metav1.CauseTypeFieldValueInvalid,
					Field: containersAnnotationPath.String(),
				},
			},
		},
		"rejects containers annotation with whitespace": {
			pod: &corev1.Pod{
				Name:      "spaces-annotation",
				Namespace: testNamespace,
				Labels: map[string]string{
					constants.PodComputeDomainLabel: testCDName,
				},
				Annotations: map[string]string{
					constants.PodContainersAnnotation: "trainer, worker",
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: testContainerTrain}, {Name: testContainerWorker}},
				},
			},
			wantReason: metav1.StatusReasonInvalid,
			wantCauses: []metav1.StatusCause{
				{
					Type:  metav1.CauseTypeFieldValueInvalid,
					Field: containersAnnotationPath.String(),
				},
			},
		},
		"rejects containers annotation with empty segment": {
			pod: &corev1.Pod{
				Name:      "empty-segment-annotation",
				Namespace: testNamespace,
				Labels: map[string]string{
					constants.PodComputeDomainLabel: testCDName,
				},
				Annotations: map[string]string{
					constants.PodContainersAnnotation: "trainer,,worker",
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: testContainerTrain}, {Name: testContainerWorker}},
				},
			},
			wantReason: metav1.StatusReasonInvalid,
			wantCauses: []metav1.StatusCause{
				{
					Type:  metav1.CauseTypeFieldValueInvalid,
					Field: containersAnnotationPath.String(),
				},
			},
		},
		"rejects containers annotation with duplicate container name": {
			pod: &corev1.Pod{
				Name:      "duplicate-annotation",
				Namespace: testNamespace,
				Labels: map[string]string{
					constants.PodComputeDomainLabel: testCDName,
				},
				Annotations: map[string]string{
					constants.PodContainersAnnotation: "trainer,trainer",
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: testContainerTrain}},
				},
			},
			wantReason: metav1.StatusReasonInvalid,
			wantCauses: []metav1.StatusCause{
				{
					Type:  metav1.CauseTypeFieldValueInvalid,
					Field: containersAnnotationPath.String(),
				},
			},
		},
		"rejects unknown container name in annotation": {
			pod: &corev1.Pod{
				Name:      "unknown-container",
				Namespace: testNamespace,
				Labels: map[string]string{
					constants.PodComputeDomainLabel: testCDName,
				},
				Annotations: map[string]string{
					constants.PodContainersAnnotation: "trainer,nonexistent",
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: testContainerTrain}},
				},
			},
			wantReason: metav1.StatusReasonInvalid,
			wantCauses: []metav1.StatusCause{
				{
					Type:  metav1.CauseTypeFieldValueInvalid,
					Field: containersAnnotationPath.String(),
				},
			},
		},
		"rejects container that exists only as ephemeral container": {
			pod: &corev1.Pod{
				Name:      "ephemeral-only",
				Namespace: testNamespace,
				Labels: map[string]string{
					constants.PodComputeDomainLabel: testCDName,
				},
				Annotations: map[string]string{
					constants.PodContainersAnnotation: "debug-ephemeral",
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: testContainerTrain}},
					EphemeralContainers: []corev1.EphemeralContainer{
						{Name: "debug-ephemeral"},
					},
				},
			},
			wantReason: metav1.StatusReasonInvalid,
			wantCauses: []metav1.StatusCause{
				{
					Type:  metav1.CauseTypeFieldValueInvalid,
					Field: containersAnnotationPath.String(),
				},
			},
		},
		"rejects conflicting claim with different ResourceClaimTemplateName": {
			pod: &corev1.Pod{
				Name:      "different-template",
				Namespace: testNamespace,
				Labels: map[string]string{
					constants.PodComputeDomainLabel: testCDName,
				},
				Annotations: map[string]string{
					constants.PodContainersAnnotation: testContainerTrain,
				},
				Spec: corev1.PodSpec{
					ResourceClaims: []corev1.PodResourceClaim{
						{
							Name:                      constants.PodResourceClaimName,
							ResourceClaimTemplateName: new(testOtherCDName),
						},
					},
					Containers: []corev1.Container{{Name: testContainerTrain}},
				},
			},
			wantReason: metav1.StatusReasonInvalid,
			wantCauses: []metav1.StatusCause{
				{
					Type:  metav1.CauseTypeFieldValueInvalid,
					Field: resourceClaimsPath.Index(0).Child("name").String(),
				},
			},
			wantErrMessage: `Pod "different-template" is invalid: spec.resourceClaims[0].name: Invalid value: "kueue-addons-compute-domain-channel": is reserved for the ComputeDomain ResourceClaimTemplate "train-x7k2p" that this controller injects; remove or rename this entry`,
		},
		"rejects conflicting claim with ResourceClaimName set": {
			pod: &corev1.Pod{
				Name:      "claim-name-set",
				Namespace: testNamespace,
				Labels: map[string]string{
					constants.PodComputeDomainLabel: testCDName,
				},
				Annotations: map[string]string{
					constants.PodContainersAnnotation: testContainerTrain,
				},
				Spec: corev1.PodSpec{
					ResourceClaims: []corev1.PodResourceClaim{
						{
							Name:              constants.PodResourceClaimName,
							ResourceClaimName: new(testCDName),
						},
					},
					Containers: []corev1.Container{{Name: testContainerTrain}},
				},
			},
			wantReason: metav1.StatusReasonInvalid,
			wantCauses: []metav1.StatusCause{
				{
					Type:  metav1.CauseTypeFieldValueInvalid,
					Field: resourceClaimsPath.Index(0).Child("name").String(),
				},
			},
		},
		"rejects conflicting claim with both ResourceClaimName and matching ResourceClaimTemplateName set": {
			pod: &corev1.Pod{
				Name:      "both-sources-set",
				Namespace: testNamespace,
				Labels: map[string]string{
					constants.PodComputeDomainLabel: testCDName,
				},
				Annotations: map[string]string{
					constants.PodContainersAnnotation: testContainerTrain,
				},
				Spec: corev1.PodSpec{
					ResourceClaims: []corev1.PodResourceClaim{
						{
							Name:                      constants.PodResourceClaimName,
							ResourceClaimName:         new("existing-claim"),
							ResourceClaimTemplateName: new(testCDName),
						},
					},
					Containers: []corev1.Container{{Name: testContainerTrain}},
				},
			},
			wantReason: metav1.StatusReasonInvalid,
			wantCauses: []metav1.StatusCause{
				{
					Type:  metav1.CauseTypeFieldValueInvalid,
					Field: resourceClaimsPath.Index(0).Child("name").String(),
				},
			},
		},
		"rejects conflicting claim with nil source": {
			pod: &corev1.Pod{
				Name:      "nil-source-claim",
				Namespace: testNamespace,
				Labels: map[string]string{
					constants.PodComputeDomainLabel: testCDName,
				},
				Annotations: map[string]string{
					constants.PodContainersAnnotation: testContainerTrain,
				},
				Spec: corev1.PodSpec{
					ResourceClaims: []corev1.PodResourceClaim{
						{
							Name: constants.PodResourceClaimName,
						},
					},
					Containers: []corev1.Container{{Name: testContainerTrain}},
				},
			},
			wantReason: metav1.StatusReasonInvalid,
			wantCauses: []metav1.StatusCause{
				{
					Type:  metav1.CauseTypeFieldValueInvalid,
					Field: resourceClaimsPath.Index(0).Child("name").String(),
				},
			},
		},
		"rejects conflicting claim even after another matching claim entry": {
			pod: &corev1.Pod{
				Name:      "duplicate-pod-claims-second-conflicts",
				Namespace: testNamespace,
				Labels: map[string]string{
					constants.PodComputeDomainLabel: testCDName,
				},
				Annotations: map[string]string{
					constants.PodContainersAnnotation: testContainerTrain,
				},
				Spec: corev1.PodSpec{
					ResourceClaims: []corev1.PodResourceClaim{
						{
							Name:                      constants.PodResourceClaimName,
							ResourceClaimTemplateName: new(testCDName),
						},
						{
							Name:                      constants.PodResourceClaimName,
							ResourceClaimTemplateName: new(testOtherCDName),
						},
					},
					Containers: []corev1.Container{{Name: testContainerTrain}},
				},
			},
			wantReason: metav1.StatusReasonInvalid,
			wantCauses: []metav1.StatusCause{
				{
					Type:  metav1.CauseTypeFieldValueInvalid,
					Field: resourceClaimsPath.Index(1).Child("name").String(),
				},
			},
			wantErrMessage: `Pod "duplicate-pod-claims-second-conflicts" is invalid: spec.resourceClaims[1].name: Invalid value: "kueue-addons-compute-domain-channel": is reserved for the ComputeDomain ResourceClaimTemplate "train-x7k2p" that this controller injects; remove or rename this entry`,
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			defaulter := &podCustomDefaulter{}
			origPod := tc.pod.DeepCopy()

			gotErr := defaulter.Default(t.Context(), tc.pod)
			if tc.wantReason != "" {
				if gotErr == nil {
					t.Fatalf("expected error with reason %q, got nil", tc.wantReason)
				}
				if diff := cmp.Diff(tc.wantReason, apierrors.ReasonForError(gotErr)); diff != "" {
					t.Errorf("unexpected error reason (-want,+got):\n%s", diff)
				}
				if len(tc.wantCauses) > 0 {
					var statusErr *apierrors.StatusError
					if !errors.As(gotErr, &statusErr) {
						t.Fatalf("expected *apierrors.StatusError, got %T: %v", gotErr, gotErr)
					}
					var gotCauses []metav1.StatusCause
					if statusErr.ErrStatus.Details != nil {
						gotCauses = statusErr.ErrStatus.Details.Causes
					}
					if diff := cmp.Diff(
						tc.wantCauses,
						gotCauses,
						cmpopts.IgnoreFields(metav1.StatusCause{}, "Message"),
					); diff != "" {
						t.Errorf("unexpected status causes (-want,+got):\n%s", diff)
					}
				}
				if tc.wantErrMessage != "" {
					if diff := cmp.Diff(tc.wantErrMessage, gotErr.Error()); diff != "" {
						t.Errorf("unexpected error message (-want,+got):\n%s", diff)
					}
				}
				if diff := cmp.Diff(origPod, tc.pod); diff != "" {
					t.Errorf("rejected pod must not be mutated (-want,+got):\n%s", diff)
				}
				return
			}

			if diff := cmp.Diff(error(nil), gotErr, cmpopts.EquateErrors()); diff != "" {
				t.Fatalf("unexpected Default() error (-want,+got):\n%s", diff)
			}
			if diff := cmp.Diff(tc.wantPod, tc.pod); diff != "" {
				t.Errorf("unexpected mutated Pod (-want,+got):\n%s", diff)
			}

			// Calling Default a second time must be idempotent.
			if err := defaulter.Default(t.Context(), tc.pod); err != nil {
				t.Fatalf("unexpected error on second Default() call: %v", err)
			}
			if diff := cmp.Diff(tc.wantPod, tc.pod); diff != "" {
				t.Errorf("second Default() call was not idempotent (-want,+got):\n%s", diff)
			}
		})
	}
}

func TestPodWebhookAdmissionHandler(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatalf("failed to add corev1 scheme: %v", err)
	}
	webhook := admission.WithDefaulter(scheme, &podCustomDefaulter{})

	type patchOperation struct {
		Operation string
		Path      string
	}

	testCases := map[string]struct {
		pod           *corev1.Pod
		wantAllowed   bool
		wantPatches   []patchOperation
		wantCode      int32
		wantErrReason metav1.StatusReason
		wantMessage   string
	}{
		"allows and patches managed pod": {
			pod: &corev1.Pod{
				Name:      "managed-pod",
				Namespace: testNamespace,
				Labels: map[string]string{
					constants.PodComputeDomainLabel: testCDName,
				},
				Annotations: map[string]string{
					constants.PodContainersAnnotation: testContainerTrain,
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: testContainerTrain}},
				},
			},
			wantAllowed: true,
			wantPatches: []patchOperation{
				{Operation: "add", Path: "/spec/resourceClaims"},
				{Operation: "add", Path: "/spec/containers/0/resources/claims"},
			},
		},
		"allows unmanaged pod without patches": {
			pod: &corev1.Pod{
				Name:      "unmanaged-pod",
				Namespace: testNamespace,
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: testContainerApp}},
				},
			},
			wantAllowed: true,
		},
		"denies invalid managed pod with HTTP 422 Invalid": {
			pod: &corev1.Pod{
				Name:      "invalid-pod",
				Namespace: testNamespace,
				Labels: map[string]string{
					constants.PodComputeDomainLabel: testCDName,
				},
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{Name: testContainerTrain}},
				},
			},
			wantAllowed:   false,
			wantCode:      http.StatusUnprocessableEntity,
			wantErrReason: metav1.StatusReasonInvalid,
			wantMessage:   `Pod "invalid-pod" is invalid: metadata.annotations[compute-domain.kueue-addons.gke.io/containers]: Required value: required when label "compute-domain.kueue-addons.gke.io/name" is set`,
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			raw, err := json.Marshal(tc.pod)
			if err != nil {
				t.Fatalf("failed to marshal pod: %v", err)
			}

			resp := webhook.Handle(t.Context(), admission.Request{
				UID:       "test-uid",
				Operation: admissionv1.Create,
				Namespace: tc.pod.Namespace,
				Name:      tc.pod.Name,
				Object:    runtime.RawExtension{Raw: raw},
			})

			if resp.Allowed != tc.wantAllowed {
				t.Fatalf("Handle() allowed = %v, want %v (result: %+v)", resp.Allowed, tc.wantAllowed, resp.Result)
			}
			gotPatches := make([]patchOperation, 0, len(resp.Patches))
			for _, patch := range resp.Patches {
				gotPatches = append(gotPatches, patchOperation{Operation: patch.Operation, Path: patch.Path})
			}
			if diff := cmp.Diff(
				tc.wantPatches,
				gotPatches,
				cmpopts.SortSlices(func(a, b patchOperation) bool {
					if a.Path != b.Path {
						return a.Path < b.Path
					}
					return a.Operation < b.Operation
				}),
				cmpopts.EquateEmpty(),
			); diff != "" {
				t.Errorf("unexpected JSON patch operations (-want,+got):\n%s", diff)
			}
			if !tc.wantAllowed {
				if resp.Result == nil {
					t.Fatal("expected non-nil AdmissionResponse.Result on denial")
				}
				if diff := cmp.Diff(tc.wantCode, resp.Result.Code); diff != "" {
					t.Errorf("unexpected denial HTTP code (-want,+got):\n%s", diff)
				}
				if diff := cmp.Diff(tc.wantErrReason, resp.Result.Reason); diff != "" {
					t.Errorf("unexpected denial StatusReason (-want,+got):\n%s", diff)
				}
				if diff := cmp.Diff(tc.wantMessage, resp.Result.Message); diff != "" {
					t.Errorf("unexpected denial message (-want,+got):\n%s", diff)
				}
			}
		})
	}
}
