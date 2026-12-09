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
	utiltesting "github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/internal/util/testing"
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
			pod: utiltesting.MakePod("unlabeled-pod", testNamespace).
				Container(testContainerApp).
				Obj(),
			wantPod: utiltesting.MakePod("unlabeled-pod", testNamespace).
				Container(testContainerApp).
				Obj(),
		},
		"pod without label and invalid annotation is still a no-op": {
			pod: utiltesting.MakePod("unlabeled-with-bad-annotation", testNamespace).
				Annotation(constants.PodContainersAnnotation, "missing,missing").
				Container(testContainerApp).
				Obj(),
			wantPod: utiltesting.MakePod("unlabeled-with-bad-annotation", testNamespace).
				Annotation(constants.PodContainersAnnotation, "missing,missing").
				Container(testContainerApp).
				Obj(),
		},
		"injects claim and container reference into single container": {
			pod: utiltesting.MakePod("gpu-pod", testNamespace).
				Label(constants.PodComputeDomainLabel, testCDName).
				Annotation(constants.PodContainersAnnotation, testContainerTrain).
				Container(testContainerTrain).
				Obj(),
			wantPod: utiltesting.MakePod("gpu-pod", testNamespace).
				Label(constants.PodComputeDomainLabel, testCDName).
				Annotation(constants.PodContainersAnnotation, testContainerTrain).
				ResourceClaimTemplate(constants.PodResourceClaimName, testCDName).
				Container(testContainerTrain, corev1.ResourceClaim{Name: constants.PodResourceClaimName}).
				Obj(),
		},
		"injects claim into listed init and regular containers and leaves unlisted containers untouched": {
			pod: utiltesting.MakePod("", testNamespace).
				GenerateName("job-pod-").
				Label(constants.PodComputeDomainLabel, testCDName).
				Annotation(constants.PodContainersAnnotation, "init-gpu,trainer").
				InitContainer("init-cpu").
				InitContainer(testContainerInit).
				Container(testContainerTrain).
				Container(testContainerSide).
				Obj(),
			wantPod: utiltesting.MakePod("", testNamespace).
				GenerateName("job-pod-").
				Label(constants.PodComputeDomainLabel, testCDName).
				Annotation(constants.PodContainersAnnotation, "init-gpu,trainer").
				ResourceClaimTemplate(constants.PodResourceClaimName, testCDName).
				InitContainer("init-cpu").
				InitContainer(testContainerInit, corev1.ResourceClaim{Name: constants.PodResourceClaimName}).
				Container(testContainerTrain, corev1.ResourceClaim{Name: constants.PodResourceClaimName}).
				Container(testContainerSide).
				Obj(),
		},
		"preserves existing pod and container resource claims": {
			pod: utiltesting.MakePod("pod-with-existing-claims", testNamespace).
				Label(constants.PodComputeDomainLabel, testCDName).
				Annotation(constants.PodContainersAnnotation, testContainerTrain).
				ResourceClaimTemplate(testUserClaim, testUserTemplate).
				Container(testContainerTrain, corev1.ResourceClaim{Name: testUserClaim, Request: "gpu-req"}).
				Container(testContainerSide, corev1.ResourceClaim{Name: testUserClaim}).
				Obj(),
			wantPod: utiltesting.MakePod("pod-with-existing-claims", testNamespace).
				Label(constants.PodComputeDomainLabel, testCDName).
				Annotation(constants.PodContainersAnnotation, testContainerTrain).
				ResourceClaimTemplate(testUserClaim, testUserTemplate).
				ResourceClaimTemplate(constants.PodResourceClaimName, testCDName).
				Container(
					testContainerTrain,
					corev1.ResourceClaim{Name: testUserClaim, Request: "gpu-req"},
					corev1.ResourceClaim{Name: constants.PodResourceClaimName},
				).
				Container(testContainerSide, corev1.ResourceClaim{Name: testUserClaim}).
				Obj(),
		},
		"idempotent when matching pod claim exists and adds missing container references": {
			pod: utiltesting.MakePod("partially-injected-pod", testNamespace).
				Label(constants.PodComputeDomainLabel, testCDName).
				Annotation(constants.PodContainersAnnotation, "init-gpu,trainer,worker").
				ResourceClaimTemplate(constants.PodResourceClaimName, testCDName).
				InitContainer(testContainerInit).
				Container(testContainerTrain, corev1.ResourceClaim{Name: constants.PodResourceClaimName}).
				Container(testContainerWorker).
				Obj(),
			wantPod: utiltesting.MakePod("partially-injected-pod", testNamespace).
				Label(constants.PodComputeDomainLabel, testCDName).
				Annotation(constants.PodContainersAnnotation, "init-gpu,trainer,worker").
				ResourceClaimTemplate(constants.PodResourceClaimName, testCDName).
				InitContainer(testContainerInit, corev1.ResourceClaim{Name: constants.PodResourceClaimName}).
				Container(testContainerTrain, corev1.ResourceClaim{Name: constants.PodResourceClaimName}).
				Container(testContainerWorker, corev1.ResourceClaim{Name: constants.PodResourceClaimName}).
				Obj(),
		},
		"idempotent no-op when matching pod claim and all container references already exist": {
			pod: utiltesting.MakePod("already-injected-pod", testNamespace).
				Label(constants.PodComputeDomainLabel, testCDName).
				Annotation(constants.PodContainersAnnotation, testContainerTrain).
				ResourceClaimTemplate(constants.PodResourceClaimName, testCDName).
				Container(testContainerTrain, corev1.ResourceClaim{Name: constants.PodResourceClaimName}).
				Obj(),
			wantPod: utiltesting.MakePod("already-injected-pod", testNamespace).
				Label(constants.PodComputeDomainLabel, testCDName).
				Annotation(constants.PodContainersAnnotation, testContainerTrain).
				ResourceClaimTemplate(constants.PodResourceClaimName, testCDName).
				Container(testContainerTrain, corev1.ResourceClaim{Name: constants.PodResourceClaimName}).
				Obj(),
		},
		"keeps existing container reference that sets Request and adds no second reference": {
			pod: utiltesting.MakePod("container-ref-with-request", testNamespace).
				Label(constants.PodComputeDomainLabel, testCDName).
				Annotation(constants.PodContainersAnnotation, testContainerTrain).
				Container(testContainerTrain, corev1.ResourceClaim{Name: constants.PodResourceClaimName, Request: "channel-req"}).
				Obj(),
			wantPod: utiltesting.MakePod("container-ref-with-request", testNamespace).
				Label(constants.PodComputeDomainLabel, testCDName).
				Annotation(constants.PodContainersAnnotation, testContainerTrain).
				ResourceClaimTemplate(constants.PodResourceClaimName, testCDName).
				Container(testContainerTrain, corev1.ResourceClaim{Name: constants.PodResourceClaimName, Request: "channel-req"}).
				Obj(),
		},
		"accepts two matching pod claim entries and adds no third entry": {
			pod: utiltesting.MakePod("duplicate-matching-pod-claims", testNamespace).
				Label(constants.PodComputeDomainLabel, testCDName).
				Annotation(constants.PodContainersAnnotation, testContainerTrain).
				ResourceClaimTemplate(constants.PodResourceClaimName, testCDName).
				ResourceClaimTemplate(constants.PodResourceClaimName, testCDName).
				Container(testContainerTrain).
				Obj(),
			wantPod: utiltesting.MakePod("duplicate-matching-pod-claims", testNamespace).
				Label(constants.PodComputeDomainLabel, testCDName).
				Annotation(constants.PodContainersAnnotation, testContainerTrain).
				ResourceClaimTemplate(constants.PodResourceClaimName, testCDName).
				ResourceClaimTemplate(constants.PodResourceClaimName, testCDName).
				Container(testContainerTrain, corev1.ResourceClaim{Name: constants.PodResourceClaimName}).
				Obj(),
		},
		"injects reference into init and regular containers that share a listed name": {
			pod: utiltesting.MakePod("same-name-init-and-regular", testNamespace).
				Label(constants.PodComputeDomainLabel, testCDName).
				Annotation(constants.PodContainersAnnotation, testContainerTrain).
				InitContainer(testContainerTrain).
				Container(testContainerTrain).
				Obj(),
			wantPod: utiltesting.MakePod("same-name-init-and-regular", testNamespace).
				Label(constants.PodComputeDomainLabel, testCDName).
				Annotation(constants.PodContainersAnnotation, testContainerTrain).
				ResourceClaimTemplate(constants.PodResourceClaimName, testCDName).
				InitContainer(testContainerTrain, corev1.ResourceClaim{Name: constants.PodResourceClaimName}).
				Container(testContainerTrain, corev1.ResourceClaim{Name: constants.PodResourceClaimName}).
				Obj(),
		},
		"rejects pod without name and reports generateName in the error message": {
			pod: utiltesting.MakePod("", testNamespace).
				GenerateName("generated-pod-").
				Label(constants.PodComputeDomainLabel, testCDName).
				Container(testContainerTrain).
				Obj(),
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
			pod: utiltesting.MakePod("empty-label", testNamespace).
				Label(constants.PodComputeDomainLabel, "").
				Annotation(constants.PodContainersAnnotation, testContainerTrain).
				Container(testContainerTrain).
				Obj(),
			wantReason: metav1.StatusReasonInvalid,
			wantCauses: []metav1.StatusCause{
				{
					Type:  metav1.CauseTypeFieldValueInvalid,
					Field: computeDomainLabelPath.String(),
				},
			},
		},
		"rejects whitespace-only label value": {
			pod: utiltesting.MakePod("whitespace-label", testNamespace).
				Label(constants.PodComputeDomainLabel, "   ").
				Annotation(constants.PodContainersAnnotation, testContainerTrain).
				Container(testContainerTrain).
				Obj(),
			wantReason: metav1.StatusReasonInvalid,
			wantCauses: []metav1.StatusCause{
				{
					Type:  metav1.CauseTypeFieldValueInvalid,
					Field: computeDomainLabelPath.String(),
				},
			},
		},
		"rejects label value containing whitespace": {
			pod: utiltesting.MakePod("label-with-space", testNamespace).
				Label(constants.PodComputeDomainLabel, "train x7k2p").
				Annotation(constants.PodContainersAnnotation, testContainerTrain).
				Container(testContainerTrain).
				Obj(),
			wantReason: metav1.StatusReasonInvalid,
			wantCauses: []metav1.StatusCause{
				{
					Type:  metav1.CauseTypeFieldValueInvalid,
					Field: computeDomainLabelPath.String(),
				},
			},
		},
		"rejects label value not matching DNS-1123 label (uppercase and underscore)": {
			pod: utiltesting.MakePod("label-invalid-chars", testNamespace).
				Label(constants.PodComputeDomainLabel, "Train_X7k2p").
				Annotation(constants.PodContainersAnnotation, testContainerTrain).
				Container(testContainerTrain).
				Obj(),
			wantReason: metav1.StatusReasonInvalid,
			wantCauses: []metav1.StatusCause{
				{
					Type:  metav1.CauseTypeFieldValueInvalid,
					Field: computeDomainLabelPath.String(),
				},
			},
		},
		"rejects label value containing dots": {
			pod: utiltesting.MakePod("label-with-dot", testNamespace).
				Label(constants.PodComputeDomainLabel, "train.x7k2p").
				Annotation(constants.PodContainersAnnotation, testContainerTrain).
				Container(testContainerTrain).
				Obj(),
			wantReason: metav1.StatusReasonInvalid,
			wantCauses: []metav1.StatusCause{
				{
					Type:  metav1.CauseTypeFieldValueInvalid,
					Field: computeDomainLabelPath.String(),
				},
			},
		},
		"rejects label value exceeding 63 characters": {
			pod: utiltesting.MakePod("label-too-long", testNamespace).
				Label(constants.PodComputeDomainLabel, "a234567890123456789012345678901234567890123456789012345678901234").
				Annotation(constants.PodContainersAnnotation, testContainerTrain).
				Container(testContainerTrain).
				Obj(),
			wantReason: metav1.StatusReasonInvalid,
			wantCauses: []metav1.StatusCause{
				{
					Type:  metav1.CauseTypeFieldValueInvalid,
					Field: computeDomainLabelPath.String(),
				},
			},
		},
		"rejects missing containers annotation": {
			pod: utiltesting.MakePod("missing-annotation", testNamespace).
				Label(constants.PodComputeDomainLabel, testCDName).
				Container(testContainerTrain).
				Obj(),
			wantReason: metav1.StatusReasonInvalid,
			wantCauses: []metav1.StatusCause{
				{
					Type:  metav1.CauseTypeFieldValueRequired,
					Field: containersAnnotationPath.String(),
				},
			},
		},
		"rejects empty containers annotation": {
			pod: utiltesting.MakePod("empty-annotation", testNamespace).
				Label(constants.PodComputeDomainLabel, testCDName).
				Annotation(constants.PodContainersAnnotation, "").
				Container(testContainerTrain).
				Obj(),
			wantReason: metav1.StatusReasonInvalid,
			wantCauses: []metav1.StatusCause{
				{
					Type:  metav1.CauseTypeFieldValueInvalid,
					Field: containersAnnotationPath.String(),
				},
			},
		},
		"rejects containers annotation with whitespace": {
			pod: utiltesting.MakePod("spaces-annotation", testNamespace).
				Label(constants.PodComputeDomainLabel, testCDName).
				Annotation(constants.PodContainersAnnotation, "trainer, worker").
				Container(testContainerTrain).
				Container(testContainerWorker).
				Obj(),
			wantReason: metav1.StatusReasonInvalid,
			wantCauses: []metav1.StatusCause{
				{
					Type:  metav1.CauseTypeFieldValueInvalid,
					Field: containersAnnotationPath.String(),
				},
			},
		},
		"rejects containers annotation with empty segment": {
			pod: utiltesting.MakePod("empty-segment-annotation", testNamespace).
				Label(constants.PodComputeDomainLabel, testCDName).
				Annotation(constants.PodContainersAnnotation, "trainer,,worker").
				Container(testContainerTrain).
				Container(testContainerWorker).
				Obj(),
			wantReason: metav1.StatusReasonInvalid,
			wantCauses: []metav1.StatusCause{
				{
					Type:  metav1.CauseTypeFieldValueInvalid,
					Field: containersAnnotationPath.String(),
				},
			},
		},
		"rejects containers annotation with duplicate container name": {
			pod: utiltesting.MakePod("duplicate-annotation", testNamespace).
				Label(constants.PodComputeDomainLabel, testCDName).
				Annotation(constants.PodContainersAnnotation, "trainer,trainer").
				Container(testContainerTrain).
				Obj(),
			wantReason: metav1.StatusReasonInvalid,
			wantCauses: []metav1.StatusCause{
				{
					Type:  metav1.CauseTypeFieldValueInvalid,
					Field: containersAnnotationPath.String(),
				},
			},
		},
		"rejects unknown container name in annotation": {
			pod: utiltesting.MakePod("unknown-container", testNamespace).
				Label(constants.PodComputeDomainLabel, testCDName).
				Annotation(constants.PodContainersAnnotation, "trainer,nonexistent").
				Container(testContainerTrain).
				Obj(),
			wantReason: metav1.StatusReasonInvalid,
			wantCauses: []metav1.StatusCause{
				{
					Type:  metav1.CauseTypeFieldValueInvalid,
					Field: containersAnnotationPath.String(),
				},
			},
		},
		"rejects container that exists only as ephemeral container": {
			pod: utiltesting.MakePod("ephemeral-only", testNamespace).
				Label(constants.PodComputeDomainLabel, testCDName).
				Annotation(constants.PodContainersAnnotation, "debug-ephemeral").
				Container(testContainerTrain).
				EphemeralContainers(corev1.EphemeralContainer{Name: "debug-ephemeral"}).
				Obj(),
			wantReason: metav1.StatusReasonInvalid,
			wantCauses: []metav1.StatusCause{
				{
					Type:  metav1.CauseTypeFieldValueInvalid,
					Field: containersAnnotationPath.String(),
				},
			},
		},
		"rejects conflicting claim with different ResourceClaimTemplateName": {
			pod: utiltesting.MakePod("different-template", testNamespace).
				Label(constants.PodComputeDomainLabel, testCDName).
				Annotation(constants.PodContainersAnnotation, testContainerTrain).
				ResourceClaimTemplate(constants.PodResourceClaimName, testOtherCDName).
				Container(testContainerTrain).
				Obj(),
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
			pod: utiltesting.MakePod("claim-name-set", testNamespace).
				Label(constants.PodComputeDomainLabel, testCDName).
				Annotation(constants.PodContainersAnnotation, testContainerTrain).
				PodResourceClaims(corev1.PodResourceClaim{
					Name:              constants.PodResourceClaimName,
					ResourceClaimName: new(testCDName),
				}).
				Container(testContainerTrain).
				Obj(),
			wantReason: metav1.StatusReasonInvalid,
			wantCauses: []metav1.StatusCause{
				{
					Type:  metav1.CauseTypeFieldValueInvalid,
					Field: resourceClaimsPath.Index(0).Child("name").String(),
				},
			},
		},
		"rejects conflicting claim with both ResourceClaimName and matching ResourceClaimTemplateName set": {
			pod: utiltesting.MakePod("both-sources-set", testNamespace).
				Label(constants.PodComputeDomainLabel, testCDName).
				Annotation(constants.PodContainersAnnotation, testContainerTrain).
				PodResourceClaims(corev1.PodResourceClaim{
					Name:                      constants.PodResourceClaimName,
					ResourceClaimName:         new("existing-claim"),
					ResourceClaimTemplateName: new(testCDName),
				}).
				Container(testContainerTrain).
				Obj(),
			wantReason: metav1.StatusReasonInvalid,
			wantCauses: []metav1.StatusCause{
				{
					Type:  metav1.CauseTypeFieldValueInvalid,
					Field: resourceClaimsPath.Index(0).Child("name").String(),
				},
			},
		},
		"rejects conflicting claim with nil source": {
			pod: utiltesting.MakePod("nil-source-claim", testNamespace).
				Label(constants.PodComputeDomainLabel, testCDName).
				Annotation(constants.PodContainersAnnotation, testContainerTrain).
				PodResourceClaims(corev1.PodResourceClaim{Name: constants.PodResourceClaimName}).
				Container(testContainerTrain).
				Obj(),
			wantReason: metav1.StatusReasonInvalid,
			wantCauses: []metav1.StatusCause{
				{
					Type:  metav1.CauseTypeFieldValueInvalid,
					Field: resourceClaimsPath.Index(0).Child("name").String(),
				},
			},
		},
		"rejects conflicting claim even after another matching claim entry": {
			pod: utiltesting.MakePod("duplicate-pod-claims-second-conflicts", testNamespace).
				Label(constants.PodComputeDomainLabel, testCDName).
				Annotation(constants.PodContainersAnnotation, testContainerTrain).
				ResourceClaimTemplate(constants.PodResourceClaimName, testCDName).
				ResourceClaimTemplate(constants.PodResourceClaimName, testOtherCDName).
				Container(testContainerTrain).
				Obj(),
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
			pod: utiltesting.MakePod("managed-pod", testNamespace).
				Label(constants.PodComputeDomainLabel, testCDName).
				Annotation(constants.PodContainersAnnotation, testContainerTrain).
				Container(testContainerTrain).
				Obj(),
			wantAllowed: true,
			wantPatches: []patchOperation{
				{Operation: "add", Path: "/spec/resourceClaims"},
				{Operation: "add", Path: "/spec/containers/0/resources/claims"},
			},
		},
		"allows unmanaged pod without patches": {
			pod: utiltesting.MakePod("unmanaged-pod", testNamespace).
				Container(testContainerApp).
				Obj(),
			wantAllowed: true,
		},
		"denies invalid managed pod with HTTP 422 Invalid": {
			pod: utiltesting.MakePod("invalid-pod", testNamespace).
				Label(constants.PodComputeDomainLabel, testCDName).
				Container(testContainerTrain).
				Obj(),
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
