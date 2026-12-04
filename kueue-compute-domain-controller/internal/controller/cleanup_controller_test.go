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
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	clocktesting "k8s.io/utils/clock/testing"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	nvv1beta1 "sigs.k8s.io/dra-driver-nvidia-gpu/api/nvidia.com/resource/v1beta1"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/internal/constants"
	utiltesting "github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/internal/util/testing"
)

const (
	testCleanupNS         = "default"
	testCleanupCDName     = "train-abcde"
	testCleanupPodName    = "worker-0"
	testCleanupCheckName  = kueue.AdmissionCheckReference("compute-domain")
	testCleanupPodSetName = kueue.PodSetReference("workers")
)

func TestIsComputeDomainStale(t *testing.T) {
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

	baseCD := utiltesting.MakeComputeDomain(testCleanupCDName, testCleanupNS)
	baseWL := utiltesting.MakeWorkload("train", testCleanupNS).
		ReserveQuotaAt(utiltesting.MakeAdmission("cq").Obj(), now)
	readyCheckForCD := utiltesting.MakeAdmissionCheckState(testCleanupCheckName).
		State(kueue.CheckStateReady).
		PodSetUpdates(kueue.PodSetUpdate{
			Name: testCleanupPodSetName,
			Labels: map[string]string{
				constants.PodComputeDomainLabel: testCleanupCDName,
			},
		})
	pendingCheck := utiltesting.MakeAdmissionCheckState(testCleanupCheckName)

	testCases := map[string]struct {
		cd    *nvv1beta1.ComputeDomain
		wl    *kueue.Workload
		check *kueue.AdmissionCheckState
		want  bool
	}{
		"active workload with Ready check naming CD is not stale": {
			cd:    baseCD.Clone().Activated().Obj(),
			wl:    baseWL.Clone().Obj(),
			check: new(readyCheckForCD.Clone().Obj()),
			want:  false,
		},
		"active workload with Ready check naming CD in later PodSetUpdate is not stale": {
			cd: baseCD.Clone().Activated().Obj(),
			wl: baseWL.Clone().Obj(),
			check: new(utiltesting.MakeAdmissionCheckState(testCleanupCheckName).
				State(kueue.CheckStateReady).
				PodSetUpdates(
					kueue.PodSetUpdate{Name: "driver"},
					kueue.PodSetUpdate{
						Name: testCleanupPodSetName,
						Labels: map[string]string{
							constants.PodComputeDomainLabel: testCleanupCDName,
						},
					},
				).Obj()),
			want: false,
		},
		"active workload with Pending check and unactivated CD is not stale": {
			cd:    baseCD.Clone().Obj(),
			wl:    baseWL.Clone().Obj(),
			check: new(pendingCheck.Clone().Obj()),
			want:  false,
		},
		"active workload with Pending check and activated=false annotation is not stale": {
			cd:    baseCD.Clone().Annotation(constants.ActivatedAnnotation, "false").Obj(),
			wl:    baseWL.Clone().Obj(),
			check: new(pendingCheck.Clone().Obj()),
			want:  false,
		},
		"active workload with Retry check and unactivated CD is not stale": {
			cd:    baseCD.Clone().Obj(),
			wl:    baseWL.Clone().Obj(),
			check: new(pendingCheck.Clone().State(kueue.CheckStateRetry).Obj()),
			want:  false,
		},
		"missing workload is stale": {
			cd:    baseCD.Clone().Obj(),
			wl:    nil,
			check: nil,
			want:  true,
		},
		"deleting workload with Ready check naming CD is stale": {
			cd:    baseCD.Clone().Activated().Obj(),
			wl:    baseWL.Clone().DeletionTimestamp(now).Obj(),
			check: new(readyCheckForCD.Clone().Obj()),
			want:  true,
		},
		"finished workload with QuotaReserved and Ready check naming CD is stale": {
			cd:    baseCD.Clone().Activated().Obj(),
			wl:    baseWL.Clone().FinishedAt(now).Obj(),
			check: new(readyCheckForCD.Clone().Obj()),
			want:  true,
		},
		"evicted workload with QuotaReserved and Ready check naming CD is stale": {
			cd:    baseCD.Clone().Activated().Obj(),
			wl:    baseWL.Clone().EvictedAt(now).Obj(),
			check: new(readyCheckForCD.Clone().Obj()),
			want:  true,
		},
		"workload without QuotaReserved condition is stale": {
			cd:    baseCD.Clone().Activated().Obj(),
			wl:    baseWL.Clone().RemoveCondition(kueue.WorkloadQuotaReserved).Obj(),
			check: new(readyCheckForCD.Clone().Obj()),
			want:  true,
		},
		"workload with QuotaReserved=False is stale": {
			cd: baseCD.Clone().Activated().Obj(),
			wl: baseWL.Clone().Condition(metav1.Condition{
				Type:   kueue.WorkloadQuotaReserved,
				Status: metav1.ConditionFalse,
				Reason: kueue.WorkloadQuotaReservedReasonWaitingForQuota,
			}).Obj(),
			check: new(readyCheckForCD.Clone().Obj()),
			want:  true,
		},
		"active workload with missing check is stale": {
			cd:    baseCD.Clone().Obj(),
			wl:    baseWL.Clone().Obj(),
			check: nil,
			want:  true,
		},
		"Ready check naming a different CD is stale": {
			cd: baseCD.Clone().Activated().Obj(),
			wl: baseWL.Clone().Obj(),
			check: new(utiltesting.MakeAdmissionCheckState(testCleanupCheckName).
				State(kueue.CheckStateReady).
				PodSetUpdates(kueue.PodSetUpdate{
					Name: testCleanupPodSetName,
					Labels: map[string]string{
						constants.PodComputeDomainLabel: "train-other",
					},
				}).Obj()),
			want: true,
		},
		"Ready check with empty PodSetUpdates is stale": {
			cd:    baseCD.Clone().Activated().Obj(),
			wl:    baseWL.Clone().Obj(),
			check: new(utiltesting.MakeAdmissionCheckState(testCleanupCheckName).State(kueue.CheckStateReady).Obj()),
			want:  true,
		},
		"Pending check with activated CD is stale": {
			cd:    baseCD.Clone().Activated().Obj(),
			wl:    baseWL.Clone().Obj(),
			check: new(pendingCheck.Clone().Obj()),
			want:  true,
		},
		"Retry check with activated CD is stale": {
			cd:    baseCD.Clone().Activated().Obj(),
			wl:    baseWL.Clone().Obj(),
			check: new(pendingCheck.Clone().State(kueue.CheckStateRetry).Obj()),
			want:  true,
		},
		"Rejected check with activated CD is stale": {
			cd:    baseCD.Clone().Activated().Obj(),
			wl:    baseWL.Clone().Obj(),
			check: new(pendingCheck.Clone().State(kueue.CheckStateRejected).Obj()),
			want:  true,
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			got := isComputeDomainStale(tc.cd, tc.wl, tc.check)
			if got != tc.want {
				t.Errorf("isComputeDomainStale() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestIsPodActive(t *testing.T) {
	now := metav1.NewTime(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC))

	testCases := map[string]struct {
		pod  *corev1.Pod
		want bool
	}{
		"nil pod is inactive": {
			pod:  nil,
			want: false,
		},
		"succeeded pod is inactive": {
			pod:  &corev1.Pod{Status: corev1.PodStatus{Phase: corev1.PodSucceeded}},
			want: false,
		},
		"failed pod is inactive": {
			pod:  &corev1.Pod{Status: corev1.PodStatus{Phase: corev1.PodFailed}},
			want: false,
		},
		"pending pod is active": {
			pod:  &corev1.Pod{Status: corev1.PodStatus{Phase: corev1.PodPending}},
			want: true,
		},
		"running pod is active": {
			pod:  &corev1.Pod{Status: corev1.PodStatus{Phase: corev1.PodRunning}},
			want: true,
		},
		"terminating running pod is active": {
			pod: &corev1.Pod{
				DeletionTimestamp: &now,
				Status:            corev1.PodStatus{Phase: corev1.PodRunning},
			},
			want: true,
		},
		"unknown phase pod is active": {
			pod:  &corev1.Pod{Status: corev1.PodStatus{Phase: corev1.PodUnknown}},
			want: true,
		},
		"empty phase pod is active": {
			pod:  &corev1.Pod{},
			want: true,
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			got := isPodActive(tc.pod)
			if got != tc.want {
				t.Errorf("isPodActive() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestTeardownWaitRemaining(t *testing.T) {
	const timeout = 5 * time.Minute
	now := time.Date(2026, 1, 2, 3, 10, 0, 0, time.UTC)
	baseCD := utiltesting.MakeComputeDomain(testCleanupCDName, testCleanupNS)

	testCases := map[string]struct {
		cd            *nvv1beta1.ComputeDomain
		timeout       time.Duration
		wantRemaining time.Duration
		wantStarted   bool
	}{
		"zero timeout skips wait": {
			cd:            baseCD.Clone().Obj(),
			timeout:       0,
			wantRemaining: 0,
			wantStarted:   false,
		},
		"missing annotation starts wait": {
			cd:            baseCD.Clone().Obj(),
			timeout:       timeout,
			wantRemaining: timeout,
			wantStarted:   false,
		},
		"invalid timestamp restarts wait": {
			cd:            baseCD.Clone().Annotation(constants.TeardownStartedAtAnnotation, "not-a-timestamp").Obj(),
			timeout:       timeout,
			wantRemaining: timeout,
			wantStarted:   false,
		},
		"in-progress wait returns remaining duration": {
			cd: baseCD.Clone().Annotation(
				constants.TeardownStartedAtAnnotation,
				now.Add(-2*time.Minute).Format(time.RFC3339),
			).Obj(),
			timeout:       timeout,
			wantRemaining: 3 * time.Minute,
			wantStarted:   true,
		},
		"fractional-second timestamp preserves sub-second remaining duration": {
			cd: baseCD.Clone().Annotation(
				constants.TeardownStartedAtAnnotation,
				now.Add(-2*time.Minute-250*time.Millisecond).Format(time.RFC3339Nano),
			).Obj(),
			timeout:       timeout,
			wantRemaining: 3*time.Minute - 250*time.Millisecond,
			wantStarted:   true,
		},
		"exact timeout boundary returns zero": {
			cd: baseCD.Clone().Annotation(
				constants.TeardownStartedAtAnnotation,
				now.Add(-timeout).Format(time.RFC3339),
			).Obj(),
			timeout:       timeout,
			wantRemaining: 0,
			wantStarted:   true,
		},
		"expired wait returns zero": {
			cd: baseCD.Clone().Annotation(
				constants.TeardownStartedAtAnnotation,
				now.Add(-10*time.Minute).Format(time.RFC3339),
			).Obj(),
			timeout:       timeout,
			wantRemaining: 0,
			wantStarted:   true,
		},
		"future timestamp is treated as invalid and restarts wait": {
			cd: baseCD.Clone().Annotation(
				constants.TeardownStartedAtAnnotation,
				now.Add(1*time.Minute).Format(time.RFC3339Nano),
			).Obj(),
			timeout:       timeout,
			wantRemaining: timeout,
			wantStarted:   false,
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			gotRemaining, gotStarted := teardownWaitRemaining(tc.cd, now, tc.timeout)
			if diff := cmp.Diff(tc.wantRemaining, gotRemaining); diff != "" {
				t.Errorf("teardownWaitRemaining() remaining mismatch (-want,+got):\n%s", diff)
			}
			if gotStarted != tc.wantStarted {
				t.Errorf("teardownWaitRemaining() started = %v, want %v", gotStarted, tc.wantStarted)
			}
		})
	}
}

func TestCleanupReconciler(t *testing.T) {
	const (
		testWLName      = "train"
		testWLUID       = types.UID("wl-uid-1")
		testCDUID       = types.UID("cd-uid-1")
		testOtherCheck  = kueue.AdmissionCheckReference("other-check")
		teardownTimeout = 5 * time.Minute
	)
	now := time.Date(2026, 1, 2, 3, 10, 0, 500_000_000, time.UTC)
	errDeleteFailed := errors.New("delete failed")
	errPatchFailed := errors.New("patch failed")
	errCDNotFound := apierrors.NewNotFound(
		schema.GroupResource{Group: nvv1beta1.GroupName, Resource: "computedomains"},
		testCleanupCDName,
	)

	managedAC := utiltesting.MakeAdmissionCheck(string(testCleanupCheckName)).
		ControllerName(constants.ControllerName)
	otherAC := utiltesting.MakeAdmissionCheck(string(testOtherCheck)).
		ControllerName("example.io/other")

	readyCheckForCD := utiltesting.MakeAdmissionCheckState(testCleanupCheckName).
		State(kueue.CheckStateReady).
		PodSetUpdates(kueue.PodSetUpdate{
			Name: testCleanupPodSetName,
			Labels: map[string]string{
				constants.PodComputeDomainLabel: testCleanupCDName,
			},
		})

	baseCD := utiltesting.MakeComputeDomain(testCleanupCDName, testCleanupNS).
		UID(testCDUID).
		WorkloadUID(testWLUID).
		Activated()
	baseWL := utiltesting.MakeWorkload(testWLName, testCleanupNS).
		UID(testWLUID).
		ReserveQuotaAt(utiltesting.MakeAdmission("cq").Obj(), now).
		AdmissionChecks(readyCheckForCD.Clone().Obj())

	runningPod := &corev1.Pod{
		Name:      testCleanupPodName,
		Namespace: testCleanupNS,
		Labels:    map[string]string{constants.PodComputeDomainLabel: testCleanupCDName},
		Status:    corev1.PodStatus{Phase: corev1.PodRunning},
	}
	succeededPod := &corev1.Pod{
		Name:      testCleanupPodName,
		Namespace: testCleanupNS,
		Labels:    map[string]string{constants.PodComputeDomainLabel: testCleanupCDName},
		Status:    corev1.PodStatus{Phase: corev1.PodSucceeded},
	}

	testCases := map[string]struct {
		objects                  []client.Object
		timeout                  time.Duration
		patchErr                 error
		deleteErr                error
		wantResult               ctrl.Result
		wantErr                  error
		wantDeleted              bool
		wantPatchCalls           int
		wantAnnotations          map[string]string
		wantTeardownStartedAt    string
		wantEventReasonSubstring string
	}{
		"missing ComputeDomain returns without error": {
			timeout:     teardownTimeout,
			wantDeleted: true,
		},
		"unmanaged ComputeDomain is ignored": {
			objects: []client.Object{
				utiltesting.MakeComputeDomain(testCleanupCDName, testCleanupNS).UID(testCDUID).Obj(),
			},
			timeout: teardownTimeout,
		},
		"deleting ComputeDomain is ignored": {
			objects: []client.Object{
				baseCD.Clone().Finalizers("test/finalizer").DeletionTimestamp(now).Obj(),
			},
			timeout: teardownTimeout,
		},
		"non-stale ComputeDomain with active Workload and Ready check is kept": {
			objects: []client.Object{
				managedAC.Clone().Obj(),
				otherAC.Clone().Obj(),
				baseWL.Clone().AdmissionChecks(
					utiltesting.MakeAdmissionCheckState(testOtherCheck).Obj(),
					readyCheckForCD.Clone().Obj(),
				).Obj(),
				baseCD.Clone().Obj(),
			},
			timeout:        teardownTimeout,
			wantPatchCalls: 0,
		},
		"non-stale ComputeDomain with teardown-started-at clears annotation and keeps other annotations": {
			objects: []client.Object{
				managedAC.Clone().Obj(),
				baseWL.Clone().Obj(),
				baseCD.Clone().
					Annotation("example.io/keep", "yes").
					Annotation(
						constants.TeardownStartedAtAnnotation,
						now.Add(-1*time.Minute).Format(time.RFC3339Nano),
					).
					Obj(),
				runningPod.DeepCopy(),
			},
			timeout:        teardownTimeout,
			wantPatchCalls: 1,
			wantAnnotations: map[string]string{
				constants.ActivatedAnnotation: constants.ActivatedAnnotationValue,
				"example.io/keep":             "yes",
			},
		},
		"NotFound on patch clearing teardown-started-at returns without error or requeue": {
			objects: []client.Object{
				managedAC.Clone().Obj(),
				baseWL.Clone().Obj(),
				baseCD.Clone().Annotation(
					constants.TeardownStartedAtAnnotation,
					now.Add(-1*time.Minute).Format(time.RFC3339Nano),
				).Obj(),
			},
			timeout:               teardownTimeout,
			patchErr:              errCDNotFound,
			wantPatchCalls:        1,
			wantTeardownStartedAt: now.Add(-1 * time.Minute).Format(time.RFC3339Nano),
		},
		"transient patch error clearing teardown-started-at is returned": {
			objects: []client.Object{
				managedAC.Clone().Obj(),
				baseWL.Clone().Obj(),
				baseCD.Clone().Annotation(
					constants.TeardownStartedAtAnnotation,
					now.Add(-1*time.Minute).Format(time.RFC3339Nano),
				).Obj(),
			},
			timeout:               teardownTimeout,
			patchErr:              errPatchFailed,
			wantErr:               errPatchFailed,
			wantPatchCalls:        1,
			wantTeardownStartedAt: now.Add(-1 * time.Minute).Format(time.RFC3339Nano),
		},
		"stale ComputeDomain with zero timeout deletes immediately even with active Pod": {
			objects: []client.Object{
				baseCD.Clone().Obj(),
				runningPod.DeepCopy(),
			},
			timeout:     0,
			wantDeleted: true,
		},
		"stale ComputeDomain with only succeeded Pod deletes immediately": {
			objects: []client.Object{
				managedAC.Clone().Obj(),
				baseWL.Clone().FinishedAt(now).Obj(),
				baseCD.Clone().Obj(),
				succeededPod.DeepCopy(),
			},
			timeout:     teardownTimeout,
			wantDeleted: true,
		},
		"stale ComputeDomain with active Pod records teardown start and requeues": {
			objects: []client.Object{
				managedAC.Clone().Obj(),
				baseWL.Clone().EvictedAt(now).Obj(),
				baseCD.Clone().Obj(),
				runningPod.DeepCopy(),
			},
			timeout:               teardownTimeout,
			wantResult:            ctrl.Result{RequeueAfter: teardownTimeout},
			wantPatchCalls:        1,
			wantTeardownStartedAt: now.Format(time.RFC3339Nano),
		},
		"stale ComputeDomain with mixed active and succeeded Pods waits": {
			objects: []client.Object{
				managedAC.Clone().Obj(),
				baseWL.Clone().EvictedAt(now).Obj(),
				baseCD.Clone().Obj(),
				succeededPod.DeepCopy(),
				&corev1.Pod{
					Name:      "worker-1",
					Namespace: testCleanupNS,
					Labels:    map[string]string{constants.PodComputeDomainLabel: testCleanupCDName},
					Status:    corev1.PodStatus{Phase: corev1.PodRunning},
				},
			},
			timeout:               teardownTimeout,
			wantResult:            ctrl.Result{RequeueAfter: teardownTimeout},
			wantPatchCalls:        1,
			wantTeardownStartedAt: now.Format(time.RFC3339Nano),
		},
		"stale ComputeDomain during teardown wait requeues for remaining duration": {
			objects: []client.Object{
				managedAC.Clone().Obj(),
				baseWL.Clone().EvictedAt(now).Obj(),
				baseCD.Clone().Annotation(
					constants.TeardownStartedAtAnnotation,
					now.Add(-2*time.Minute).Format(time.RFC3339Nano),
				).Obj(),
				runningPod.DeepCopy(),
			},
			timeout:               teardownTimeout,
			wantResult:            ctrl.Result{RequeueAfter: 3 * time.Minute},
			wantTeardownStartedAt: now.Add(-2 * time.Minute).Format(time.RFC3339Nano),
		},
		"stale ComputeDomain with future teardown-started-at resets start time and requeues": {
			objects: []client.Object{
				managedAC.Clone().Obj(),
				baseWL.Clone().EvictedAt(now).Obj(),
				baseCD.Clone().Annotation(
					constants.TeardownStartedAtAnnotation,
					now.Add(1*time.Minute).Format(time.RFC3339Nano),
				).Obj(),
				runningPod.DeepCopy(),
			},
			timeout:               teardownTimeout,
			wantResult:            ctrl.Result{RequeueAfter: teardownTimeout},
			wantPatchCalls:        1,
			wantTeardownStartedAt: now.Format(time.RFC3339Nano),
		},
		"stale ComputeDomain after teardown timeout emits event and deletes": {
			objects: []client.Object{
				managedAC.Clone().Obj(),
				baseWL.Clone().EvictedAt(now).Obj(),
				baseCD.Clone().Annotation(
					constants.TeardownStartedAtAnnotation,
					now.Add(-teardownTimeout).Format(time.RFC3339Nano),
				).Obj(),
				runningPod.DeepCopy(),
			},
			timeout:                  teardownTimeout,
			wantDeleted:              true,
			wantEventReasonSubstring: eventReasonTeardownTimeout,
		},
		"NotFound on delete after teardown timeout emits no event": {
			objects: []client.Object{
				managedAC.Clone().Obj(),
				baseWL.Clone().EvictedAt(now).Obj(),
				baseCD.Clone().Annotation(
					constants.TeardownStartedAtAnnotation,
					now.Add(-teardownTimeout).Format(time.RFC3339Nano),
				).Obj(),
				runningPod.DeepCopy(),
			},
			timeout:               teardownTimeout,
			deleteErr:             errCDNotFound,
			wantTeardownStartedAt: now.Add(-teardownTimeout).Format(time.RFC3339Nano),
		},
		"stale orphan ComputeDomain without Workload deletes after teardown timeout": {
			objects: []client.Object{
				baseCD.Clone().Annotation(
					constants.TeardownStartedAtAnnotation,
					now.Add(-teardownTimeout).Format(time.RFC3339Nano),
				).Obj(),
				runningPod.DeepCopy(),
			},
			timeout:     teardownTimeout,
			wantDeleted: true,
		},
		"NotFound on patch returns without requeue": {
			objects: []client.Object{
				managedAC.Clone().Obj(),
				baseWL.Clone().EvictedAt(now).Obj(),
				baseCD.Clone().Obj(),
				runningPod.DeepCopy(),
			},
			timeout:        teardownTimeout,
			patchErr:       errCDNotFound,
			wantPatchCalls: 1,
		},
		"transient patch error is returned": {
			objects: []client.Object{
				baseCD.Clone().Obj(),
				runningPod.DeepCopy(),
			},
			timeout:        teardownTimeout,
			patchErr:       errPatchFailed,
			wantErr:        errPatchFailed,
			wantPatchCalls: 1,
		},
		"transient delete error is returned": {
			objects: []client.Object{
				baseCD.Clone().Obj(),
			},
			timeout:   teardownTimeout,
			deleteErr: errDeleteFailed,
			wantErr:   errDeleteFailed,
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			scheme := runtime.NewScheme()
			if err := corev1.AddToScheme(scheme); err != nil {
				t.Fatalf("failed to add corev1 scheme: %v", err)
			}
			if err := kueue.AddToScheme(scheme); err != nil {
				t.Fatalf("failed to add kueue scheme: %v", err)
			}
			if err := nvv1beta1.AddToScheme(scheme); err != nil {
				t.Fatalf("failed to add nvv1beta1 scheme: %v", err)
			}

			patchCalls := 0
			fakeClient := fake.NewClientBuilder().
				WithScheme(scheme).
				WithObjects(tc.objects...).
				WithIndex(&nvv1beta1.ComputeDomain{}, computeDomainWorkloadUIDIndex, indexComputeDomainByWorkloadUID).
				WithIndex(&kueue.Workload{}, workloadUIDIndex, indexWorkloadByUID).
				WithIndex(&corev1.Pod{}, activePodComputeDomainIndex, indexActivePodByComputeDomain).
				WithInterceptorFuncs(interceptor.Funcs{
					List: func(
						ctx context.Context,
						c client.WithWatch,
						list client.ObjectList,
						opts ...client.ListOption,
					) error {
						if _, ok := list.(*corev1.PodList); ok {
							var listOpts client.ListOptions
							listOpts.ApplyOptions(opts)
							if listOpts.Limit != 1 {
								t.Errorf("List(PodList) limit = %d, want 1", listOpts.Limit)
							}
						}
						return c.List(ctx, list, opts...)
					},
					Patch: func(
						ctx context.Context,
						c client.WithWatch,
						obj client.Object,
						patch client.Patch,
						opts ...client.PatchOption,
					) error {
						patchCalls++
						if tc.patchErr != nil {
							return tc.patchErr
						}
						return c.Patch(ctx, obj, patch, opts...)
					},
					Delete: func(
						ctx context.Context,
						c client.WithWatch,
						obj client.Object,
						opts ...client.DeleteOption,
					) error {
						var deleteOpts client.DeleteOptions
						deleteOpts.ApplyOptions(opts)
						if obj.GetUID() != "" {
							if deleteOpts.Preconditions == nil ||
								deleteOpts.Preconditions.UID == nil ||
								*deleteOpts.Preconditions.UID != obj.GetUID() {
								t.Errorf("Delete() preconditions = %+v, want UID %q", deleteOpts.Preconditions, obj.GetUID())
							}
						}
						if tc.deleteErr != nil {
							return tc.deleteErr
						}
						return c.Delete(ctx, obj, opts...)
					},
				}).
				Build()

			recorder := events.NewFakeRecorder(4)
			reconciler := NewCleanupReconciler(
				fakeClient,
				WithTeardownTimeout(tc.timeout),
				WithEventRecorder(recorder),
			)
			reconciler.clock = clocktesting.NewFakePassiveClock(now)

			gotResult, gotErr := reconciler.Reconcile(t.Context(), ctrl.Request{
				Name:      testCleanupCDName,
				Namespace: testCleanupNS,
			})

			if diff := cmp.Diff(tc.wantErr, gotErr, cmpopts.EquateErrors()); diff != "" {
				t.Fatalf("unexpected Reconcile() error (-want,+got):\n%s", diff)
			}
			if diff := cmp.Diff(tc.wantResult, gotResult); diff != "" {
				t.Errorf("unexpected Reconcile() result (-want,+got):\n%s", diff)
			}
			if patchCalls != tc.wantPatchCalls {
				t.Errorf("Patch() calls = %d, want %d", patchCalls, tc.wantPatchCalls)
			}

			gotCD := &nvv1beta1.ComputeDomain{}
			getErr := fakeClient.Get(t.Context(), types.NamespacedName{Name: testCleanupCDName, Namespace: testCleanupNS}, gotCD)
			if tc.wantDeleted {
				if !apierrors.IsNotFound(getErr) {
					t.Errorf("fakeClient.Get() err = %v, want NotFound", getErr)
				}
			} else {
				if getErr != nil {
					t.Fatalf("fakeClient.Get() unexpected error: %v", getErr)
				}
				gotStartedAt := gotCD.Annotations[constants.TeardownStartedAtAnnotation]
				if diff := cmp.Diff(tc.wantTeardownStartedAt, gotStartedAt); diff != "" {
					t.Errorf("unexpected teardown-started-at annotation (-want,+got):\n%s", diff)
				}
				if tc.wantAnnotations != nil {
					if diff := cmp.Diff(tc.wantAnnotations, gotCD.Annotations); diff != "" {
						t.Errorf("unexpected ComputeDomain annotations (-want,+got):\n%s", diff)
					}
				}
			}

			close(recorder.Events)
			var gotEvents []string
			for ev := range recorder.Events {
				gotEvents = append(gotEvents, ev)
			}
			if tc.wantEventReasonSubstring == "" {
				if len(gotEvents) != 0 {
					t.Errorf("recorder events = %v, want none", gotEvents)
				}
			} else {
				matched := slices.ContainsFunc(gotEvents, func(ev string) bool {
					return strings.Contains(ev, tc.wantEventReasonSubstring)
				})
				if !matched {
					t.Errorf("recorder events = %v, want event containing %q", gotEvents, tc.wantEventReasonSubstring)
				}
			}
		})
	}
}

func TestMapWorkloadToComputeDomains(t *testing.T) {
	const (
		otherNS   = "other"
		testWLUID = types.UID("wl-uid-1")
	)
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

	testCases := map[string]struct {
		objects []client.Object
		wl      *kueue.Workload
		want    []reconcile.Request
	}{
		"nil workload returns nil": {
			wl:   nil,
			want: nil,
		},
		"workload without UID returns nil": {
			wl:   utiltesting.MakeWorkload("train", testCleanupNS).Obj(),
			want: nil,
		},
		"enqueues matching non-deleting ComputeDomains in same namespace only": {
			objects: []client.Object{
				utiltesting.MakeComputeDomain("cd-a", testCleanupNS).WorkloadUID(testWLUID).Obj(),
				utiltesting.MakeComputeDomain("cd-b", testCleanupNS).WorkloadUID(testWLUID).Obj(),
				utiltesting.MakeComputeDomain("cd-deleting", testCleanupNS).
					WorkloadUID(testWLUID).
					Finalizers("test/finalizer").
					DeletionTimestamp(now).
					Obj(),
				utiltesting.MakeComputeDomain("cd-other-uid", testCleanupNS).WorkloadUID("wl-uid-2").Obj(),
				utiltesting.MakeComputeDomain("cd-other-ns", otherNS).WorkloadUID(testWLUID).Obj(),
			},
			wl: utiltesting.MakeWorkload("train", testCleanupNS).UID(testWLUID).Obj(),
			want: []reconcile.Request{
				{Namespace: testCleanupNS, Name: "cd-a"},
				{Namespace: testCleanupNS, Name: "cd-b"},
			},
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			scheme := runtime.NewScheme()
			if err := nvv1beta1.AddToScheme(scheme); err != nil {
				t.Fatalf("failed to add nvv1beta1 scheme: %v", err)
			}
			fakeClient := fake.NewClientBuilder().
				WithScheme(scheme).
				WithObjects(tc.objects...).
				WithIndex(&nvv1beta1.ComputeDomain{}, computeDomainWorkloadUIDIndex, indexComputeDomainByWorkloadUID).
				Build()

			reconciler := NewCleanupReconciler(fakeClient)
			got := reconciler.mapWorkloadToComputeDomains(t.Context(), tc.wl)
			if diff := cmp.Diff(tc.want, got, cmpopts.SortSlices(func(a, b reconcile.Request) bool {
				return a.String() < b.String()
			})); diff != "" {
				t.Errorf("mapWorkloadToComputeDomains() mismatch (-want,+got):\n%s", diff)
			}
		})
	}
}

func TestMapPodToComputeDomain(t *testing.T) {
	testCases := map[string]struct {
		pod  *corev1.Pod
		want []reconcile.Request
	}{
		"nil pod returns nil": {
			pod:  nil,
			want: nil,
		},
		"unlabeled pod returns nil": {
			pod:  &corev1.Pod{Name: testCleanupPodName, Namespace: testCleanupNS},
			want: nil,
		},
		"labeled pod enqueues its ComputeDomain": {
			pod: &corev1.Pod{
				Name:      testCleanupPodName,
				Namespace: "team-a",
				Labels:    map[string]string{constants.PodComputeDomainLabel: testCleanupCDName},
			},
			want: []reconcile.Request{{Namespace: "team-a", Name: testCleanupCDName}},
		},
	}

	reconciler := NewCleanupReconciler(nil)
	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			got := reconciler.mapPodToComputeDomain(t.Context(), tc.pod)
			if diff := cmp.Diff(tc.want, got); diff != "" {
				t.Errorf("mapPodToComputeDomain() mismatch (-want,+got):\n%s", diff)
			}
		})
	}
}

func TestComputeDomainPredicate(t *testing.T) {
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	managed := utiltesting.MakeComputeDomain("cd-managed", testCleanupNS).
		WorkloadUID("wl-1").
		ResourceVersion("1")
	unmanaged := utiltesting.MakeComputeDomain("cd-unmanaged", testCleanupNS).ResourceVersion("1")
	deleting := managed.Clone().
		Finalizers("test/finalizer").
		DeletionTimestamp(now).
		ResourceVersion("2")

	statusOnly := managed.Clone().ResourceVersion("2").Obj()
	statusOnly.Status = nvv1beta1.ComputeDomainStatus{
		Status: nvv1beta1.ComputeDomainStatusReady,
		Nodes:  []*nvv1beta1.ComputeDomainNode{{Name: "node-0"}},
	}

	specOnly := managed.Clone().ResourceVersion("2").Obj()
	specOnly.Spec.NumNodes = 4

	pred := computeDomainPredicate()

	testCases := map[string]struct {
		eventKind predicateEventKind
		objOld    *nvv1beta1.ComputeDomain
		objNew    *nvv1beta1.ComputeDomain
		want      bool
	}{
		"create managed": {
			eventKind: predicateEventCreate,
			objNew:    managed.Clone().Obj(),
			want:      true,
		},
		"create unmanaged": {
			eventKind: predicateEventCreate,
			objNew:    unmanaged.Clone().Obj(),
			want:      false,
		},
		"create deleting": {
			eventKind: predicateEventCreate,
			objNew:    deleting.Clone().Obj(),
			want:      false,
		},
		"update resync with identical ResourceVersion": {
			eventKind: predicateEventUpdate,
			objOld:    managed.Clone().Obj(),
			objNew:    managed.Clone().Obj(),
			want:      true,
		},
		"update label change": {
			eventKind: predicateEventUpdate,
			objOld:    managed.Clone().Obj(),
			objNew:    managed.Clone().WorkloadUID("wl-2").ResourceVersion("2").Obj(),
			want:      true,
		},
		"update annotation change": {
			eventKind: predicateEventUpdate,
			objOld:    managed.Clone().Obj(),
			objNew:    managed.Clone().Activated().ResourceVersion("2").Obj(),
			want:      true,
		},
		"update status only is ignored": {
			eventKind: predicateEventUpdate,
			objOld:    managed.Clone().Obj(),
			objNew:    statusOnly,
			want:      false,
		},
		"update spec only is ignored": {
			eventKind: predicateEventUpdate,
			objOld:    managed.Clone().Obj(),
			objNew:    specOnly,
			want:      false,
		},
		"update unmanaged": {
			eventKind: predicateEventUpdate,
			objOld:    unmanaged.Clone().Obj(),
			objNew:    unmanaged.Clone().Obj(),
			want:      false,
		},
		"update deleting": {
			eventKind: predicateEventUpdate,
			objOld:    managed.Clone().Obj(),
			objNew:    deleting.Clone().Obj(),
			want:      false,
		},
		"update nil old object is ignored": {
			eventKind: predicateEventUpdate,
			objOld:    nil,
			objNew:    managed.Clone().Obj(),
			want:      false,
		},
		"delete managed": {
			eventKind: predicateEventDelete,
			objNew:    managed.Clone().Obj(),
			want:      false,
		},
		"generic managed": {
			eventKind: predicateEventGeneric,
			objNew:    managed.Clone().Obj(),
			want:      false,
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			var got bool
			switch tc.eventKind {
			case predicateEventCreate:
				got = pred.Create(event.TypedCreateEvent[*nvv1beta1.ComputeDomain]{Object: tc.objNew})
			case predicateEventUpdate:
				got = pred.Update(event.TypedUpdateEvent[*nvv1beta1.ComputeDomain]{ObjectOld: tc.objOld, ObjectNew: tc.objNew})
			case predicateEventDelete:
				got = pred.Delete(event.TypedDeleteEvent[*nvv1beta1.ComputeDomain]{Object: tc.objNew})
			case predicateEventGeneric:
				got = pred.Generic(event.TypedGenericEvent[*nvv1beta1.ComputeDomain]{Object: tc.objNew})
			default:
				t.Fatalf("unknown eventKind %d", tc.eventKind)
			}
			if got != tc.want {
				t.Errorf("computeDomainPredicate() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestWorkloadCleanupPredicate(t *testing.T) {
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	baseWL := utiltesting.MakeWorkload("train", testCleanupNS).
		UID("wl-1").
		ReserveQuotaAt(utiltesting.MakeAdmission("cq").Obj(), now).
		AdmissionChecks(utiltesting.MakeAdmissionCheckState(testCleanupCheckName).Obj())

	pred := workloadCleanupPredicate()

	testCases := map[string]struct {
		eventKind predicateEventKind
		objOld    *kueue.Workload
		objNew    *kueue.Workload
		want      bool
	}{
		"create is ignored": {
			eventKind: predicateEventCreate,
			objNew:    baseWL.Clone().Obj(),
			want:      false,
		},
		"delete triggers cleanup": {
			eventKind: predicateEventDelete,
			objNew:    baseWL.Clone().Obj(),
			want:      true,
		},
		"generic is ignored": {
			eventKind: predicateEventGeneric,
			objNew:    baseWL.Clone().Obj(),
			want:      false,
		},
		"unrelated update is ignored": {
			eventKind: predicateEventUpdate,
			objOld:    baseWL.Clone().Obj(),
			objNew:    baseWL.Clone().ResourceVersion("2").Obj(),
			want:      false,
		},
		"deletionTimestamp set triggers cleanup": {
			eventKind: predicateEventUpdate,
			objOld:    baseWL.Clone().Obj(),
			objNew:    baseWL.Clone().DeletionTimestamp(now).Obj(),
			want:      true,
		},
		"Finished transition triggers cleanup": {
			eventKind: predicateEventUpdate,
			objOld:    baseWL.Clone().Obj(),
			objNew:    baseWL.Clone().FinishedAt(now).Obj(),
			want:      true,
		},
		"Evicted transition triggers cleanup": {
			eventKind: predicateEventUpdate,
			objOld:    baseWL.Clone().Obj(),
			objNew:    baseWL.Clone().EvictedAt(now).Obj(),
			want:      true,
		},
		"QuotaReserved removed triggers cleanup": {
			eventKind: predicateEventUpdate,
			objOld:    baseWL.Clone().Obj(),
			objNew:    baseWL.Clone().RemoveCondition(kueue.WorkloadQuotaReserved).Obj(),
			want:      true,
		},
		"AdmissionChecks change triggers cleanup": {
			eventKind: predicateEventUpdate,
			objOld:    baseWL.Clone().Obj(),
			objNew: baseWL.Clone().AdmissionChecks(
				utiltesting.MakeAdmissionCheckState(testCleanupCheckName).State(kueue.CheckStateReady).Obj(),
			).Obj(),
			want: true,
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			var got bool
			switch tc.eventKind {
			case predicateEventCreate:
				got = pred.Create(event.TypedCreateEvent[*kueue.Workload]{Object: tc.objNew})
			case predicateEventUpdate:
				got = pred.Update(event.TypedUpdateEvent[*kueue.Workload]{ObjectOld: tc.objOld, ObjectNew: tc.objNew})
			case predicateEventDelete:
				got = pred.Delete(event.TypedDeleteEvent[*kueue.Workload]{Object: tc.objNew})
			case predicateEventGeneric:
				got = pred.Generic(event.TypedGenericEvent[*kueue.Workload]{Object: tc.objNew})
			default:
				t.Fatalf("unknown eventKind %d", tc.eventKind)
			}
			if got != tc.want {
				t.Errorf("workloadCleanupPredicate() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestPodCleanupPredicate(t *testing.T) {
	runningLabeled := &corev1.Pod{
		Name:      testCleanupPodName,
		Namespace: testCleanupNS,
		Labels:    map[string]string{constants.PodComputeDomainLabel: testCleanupCDName},
		Status:    corev1.PodStatus{Phase: corev1.PodRunning},
	}
	succeededLabeled := &corev1.Pod{
		Name:      testCleanupPodName,
		Namespace: testCleanupNS,
		Labels:    map[string]string{constants.PodComputeDomainLabel: testCleanupCDName},
		Status:    corev1.PodStatus{Phase: corev1.PodSucceeded},
	}
	failedLabeled := &corev1.Pod{
		Name:      testCleanupPodName,
		Namespace: testCleanupNS,
		Labels:    map[string]string{constants.PodComputeDomainLabel: testCleanupCDName},
		Status:    corev1.PodStatus{Phase: corev1.PodFailed},
	}
	runningUnlabeled := &corev1.Pod{
		Name:      testCleanupPodName,
		Namespace: testCleanupNS,
		Status:    corev1.PodStatus{Phase: corev1.PodRunning},
	}
	succeededUnlabeled := &corev1.Pod{
		Name:      testCleanupPodName,
		Namespace: testCleanupNS,
		Status:    corev1.PodStatus{Phase: corev1.PodSucceeded},
	}

	pred := podCleanupPredicate()

	testCases := map[string]struct {
		eventKind predicateEventKind
		objOld    *corev1.Pod
		objNew    *corev1.Pod
		want      bool
	}{
		"create is ignored": {
			eventKind: predicateEventCreate,
			objNew:    runningLabeled,
			want:      false,
		},
		"generic is ignored": {
			eventKind: predicateEventGeneric,
			objNew:    runningLabeled,
			want:      false,
		},
		"update active to Succeeded triggers cleanup": {
			eventKind: predicateEventUpdate,
			objOld:    runningLabeled,
			objNew:    succeededLabeled,
			want:      true,
		},
		"update active to Failed triggers cleanup": {
			eventKind: predicateEventUpdate,
			objOld:    runningLabeled,
			objNew:    failedLabeled,
			want:      true,
		},
		"update active to active is ignored": {
			eventKind: predicateEventUpdate,
			objOld:    runningLabeled,
			objNew:    runningLabeled,
			want:      false,
		},
		"update already Succeeded is ignored": {
			eventKind: predicateEventUpdate,
			objOld:    succeededLabeled,
			objNew:    succeededLabeled,
			want:      false,
		},
		"update unlabeled pod is ignored": {
			eventKind: predicateEventUpdate,
			objOld:    runningUnlabeled,
			objNew:    succeededUnlabeled,
			want:      false,
		},
		"delete active labeled pod triggers cleanup": {
			eventKind: predicateEventDelete,
			objNew:    runningLabeled,
			want:      true,
		},
		"delete already Succeeded labeled pod is ignored": {
			eventKind: predicateEventDelete,
			objNew:    succeededLabeled,
			want:      false,
		},
		"delete unlabeled active pod is ignored": {
			eventKind: predicateEventDelete,
			objNew:    runningUnlabeled,
			want:      false,
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			var got bool
			switch tc.eventKind {
			case predicateEventCreate:
				got = pred.Create(event.TypedCreateEvent[*corev1.Pod]{Object: tc.objNew})
			case predicateEventUpdate:
				got = pred.Update(event.TypedUpdateEvent[*corev1.Pod]{ObjectOld: tc.objOld, ObjectNew: tc.objNew})
			case predicateEventDelete:
				got = pred.Delete(event.TypedDeleteEvent[*corev1.Pod]{Object: tc.objNew})
			case predicateEventGeneric:
				got = pred.Generic(event.TypedGenericEvent[*corev1.Pod]{Object: tc.objNew})
			default:
				t.Fatalf("unknown eventKind %d", tc.eventKind)
			}
			if got != tc.want {
				t.Errorf("podCleanupPredicate() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestStripPodForCleanup(t *testing.T) {
	now := metav1.NewTime(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC))

	t.Run("strips spec, annotations, managedFields, and non-phase status", func(t *testing.T) {
		in := &corev1.Pod{
			Name:              testCleanupPodName,
			Namespace:         testCleanupNS,
			UID:               types.UID("pod-uid-1"),
			ResourceVersion:   "42",
			DeletionTimestamp: &now,
			Labels:            map[string]string{constants.PodComputeDomainLabel: testCleanupCDName},
			Annotations:       map[string]string{"heavy": "value"},
			ManagedFields:     []metav1.ManagedFieldsEntry{{Manager: "kubelet"}},
			OwnerReferences:   []metav1.OwnerReference{{Kind: "Job", Name: "train"}},
			Finalizers:        []string{"test/finalizer"},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{{Name: "trainer", Image: "example/trainer:v1"}},
			},
			Status: corev1.PodStatus{
				Phase:  corev1.PodRunning,
				HostIP: "10.0.0.1",
				Conditions: []corev1.PodCondition{
					{Type: corev1.PodReady, Status: corev1.ConditionTrue},
				},
			},
		}

		want := &corev1.Pod{
			Name:              testCleanupPodName,
			Namespace:         testCleanupNS,
			UID:               types.UID("pod-uid-1"),
			ResourceVersion:   "42",
			DeletionTimestamp: &now,
			Labels:            map[string]string{constants.PodComputeDomainLabel: testCleanupCDName},
			Status:            corev1.PodStatus{Phase: corev1.PodRunning},
		}

		gotObj, err := stripPodForCleanup(in)
		if err != nil {
			t.Fatalf("stripPodForCleanup() unexpected error: %v", err)
		}
		gotPod, ok := gotObj.(*corev1.Pod)
		if !ok {
			t.Fatalf("stripPodForCleanup() returned %T, want *corev1.Pod", gotObj)
		}
		if diff := cmp.Diff(want, gotPod); diff != "" {
			t.Errorf("stripPodForCleanup() mismatch (-want,+got):\n%s", diff)
		}

		// Verify idempotency when called a second time.
		gotAgain, err := stripPodForCleanup(gotPod)
		if err != nil {
			t.Fatalf("second stripPodForCleanup() unexpected error: %v", err)
		}
		if diff := cmp.Diff(want, gotAgain); diff != "" {
			t.Errorf("second stripPodForCleanup() mismatch (-want,+got):\n%s", diff)
		}
	})

	t.Run("passes non-Pod values through unchanged", func(t *testing.T) {
		sentinel := "not-a-pod"
		got, err := stripPodForCleanup(sentinel)
		if err != nil {
			t.Fatalf("stripPodForCleanup() unexpected error: %v", err)
		}
		if diff := cmp.Diff(sentinel, got); diff != "" {
			t.Errorf("stripPodForCleanup() mismatch (-want,+got):\n%s", diff)
		}
	})
}

func TestCleanupCacheOptions(t *testing.T) {
	testCases := map[string]struct {
		resyncPeriod   time.Duration
		wantSyncPeriod *time.Duration
	}{
		"positive resync period sets ComputeDomain SyncPeriod": {
			resyncPeriod:   10 * time.Minute,
			wantSyncPeriod: new(10 * time.Minute),
		},
		"zero resync period leaves SyncPeriod nil": {
			resyncPeriod:   0,
			wantSyncPeriod: nil,
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			opts, err := CleanupCacheOptions(tc.resyncPeriod)
			if err != nil {
				t.Fatalf("CleanupCacheOptions() unexpected error: %v", err)
			}

			var (
				cdOpts  cache.ByObject
				podOpts cache.ByObject
				hasCD   bool
				hasPod  bool
			)
			for obj, cfg := range opts.ByObject {
				switch obj.(type) {
				case *nvv1beta1.ComputeDomain:
					cdOpts = cfg
					hasCD = true
				case *corev1.Pod:
					podOpts = cfg
					hasPod = true
				}
			}
			if !hasCD || !hasPod {
				t.Fatalf("ByObject hasCD = %v, hasPod = %v, want both true", hasCD, hasPod)
			}

			if !cdOpts.Label.Matches(labels.Set{constants.WorkloadUIDLabel: "wl-1"}) {
				t.Errorf("expected ComputeDomain selector to match managed label")
			}
			if cdOpts.Label.Matches(labels.Set{}) {
				t.Errorf("expected ComputeDomain selector to reject unlabeled objects")
			}
			if diff := cmp.Diff(tc.wantSyncPeriod, cdOpts.SyncPeriod); diff != "" {
				t.Errorf("unexpected ComputeDomain SyncPeriod (-want,+got):\n%s", diff)
			}

			if !podOpts.Label.Matches(labels.Set{constants.PodComputeDomainLabel: testCleanupCDName}) {
				t.Errorf("expected Pod selector to match managed label")
			}
			if podOpts.Label.Matches(labels.Set{}) {
				t.Errorf("expected Pod selector to reject unlabeled Pods")
			}
			if podOpts.Transform == nil {
				t.Errorf("expected Pod cache Transform to be configured")
			}
		})
	}
}

func TestIndexActivePodByComputeDomain(t *testing.T) {
	now := metav1.NewTime(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC))

	testCases := map[string]struct {
		obj  client.Object
		want []string
	}{
		"running labeled pod is indexed": {
			obj: &corev1.Pod{
				Name:      testCleanupPodName,
				Namespace: testCleanupNS,
				Labels:    map[string]string{constants.PodComputeDomainLabel: testCleanupCDName},
				Status:    corev1.PodStatus{Phase: corev1.PodRunning},
			},
			want: []string{testCleanupCDName},
		},
		"pending labeled pod is indexed": {
			obj: &corev1.Pod{
				Name:      testCleanupPodName,
				Namespace: testCleanupNS,
				Labels:    map[string]string{constants.PodComputeDomainLabel: testCleanupCDName},
				Status:    corev1.PodStatus{Phase: corev1.PodPending},
			},
			want: []string{testCleanupCDName},
		},
		"terminating running labeled pod is indexed": {
			obj: &corev1.Pod{
				Name:              testCleanupPodName,
				Namespace:         testCleanupNS,
				DeletionTimestamp: &now,
				Labels:            map[string]string{constants.PodComputeDomainLabel: testCleanupCDName},
				Status:            corev1.PodStatus{Phase: corev1.PodRunning},
			},
			want: []string{testCleanupCDName},
		},
		"unknown phase labeled pod is indexed": {
			obj: &corev1.Pod{
				Name:      testCleanupPodName,
				Namespace: testCleanupNS,
				Labels:    map[string]string{constants.PodComputeDomainLabel: testCleanupCDName},
				Status:    corev1.PodStatus{Phase: corev1.PodUnknown},
			},
			want: []string{testCleanupCDName},
		},
		"empty phase labeled pod is indexed": {
			obj: &corev1.Pod{
				Name:      testCleanupPodName,
				Namespace: testCleanupNS,
				Labels:    map[string]string{constants.PodComputeDomainLabel: testCleanupCDName},
			},
			want: []string{testCleanupCDName},
		},
		"succeeded labeled pod is excluded": {
			obj: &corev1.Pod{
				Name:      testCleanupPodName,
				Namespace: testCleanupNS,
				Labels:    map[string]string{constants.PodComputeDomainLabel: testCleanupCDName},
				Status:    corev1.PodStatus{Phase: corev1.PodSucceeded},
			},
			want: nil,
		},
		"failed labeled pod is excluded": {
			obj: &corev1.Pod{
				Name:      testCleanupPodName,
				Namespace: testCleanupNS,
				Labels:    map[string]string{constants.PodComputeDomainLabel: testCleanupCDName},
				Status:    corev1.PodStatus{Phase: corev1.PodFailed},
			},
			want: nil,
		},
		"unlabeled running pod is excluded": {
			obj: &corev1.Pod{
				Name:      testCleanupPodName,
				Namespace: testCleanupNS,
				Status:    corev1.PodStatus{Phase: corev1.PodRunning},
			},
			want: nil,
		},
		"empty label value running pod is excluded": {
			obj: &corev1.Pod{
				Name:      testCleanupPodName,
				Namespace: testCleanupNS,
				Labels:    map[string]string{constants.PodComputeDomainLabel: ""},
				Status:    corev1.PodStatus{Phase: corev1.PodRunning},
			},
			want: nil,
		},
		"non-Pod object returns nil": {
			obj:  utiltesting.MakeComputeDomain(testCleanupCDName, testCleanupNS).Obj(),
			want: nil,
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			got := indexActivePodByComputeDomain(tc.obj)
			if diff := cmp.Diff(tc.want, got); diff != "" {
				t.Errorf("indexActivePodByComputeDomain() mismatch (-want,+got):\n%s", diff)
			}
		})
	}
}
