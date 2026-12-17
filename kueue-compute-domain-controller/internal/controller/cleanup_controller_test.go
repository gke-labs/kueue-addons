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
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	"github.com/prometheus/client_golang/prometheus/testutil"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	clocktesting "k8s.io/utils/clock/testing"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	nvv1beta1 "sigs.k8s.io/dra-driver-nvidia-gpu/api/nvidia.com/resource/v1beta1"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	"sigs.k8s.io/kueue/pkg/util/roletracker"

	"github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/internal/constants"
	"github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/internal/metrics"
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
	const (
		currentWLRV = "10"
		otherCheck  = kueue.AdmissionCheckReference("other-check")
	)
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

	baseCD := utiltesting.MakeComputeDomain(testCleanupCDName, testCleanupNS)
	pendingCheck := utiltesting.MakeAdmissionCheckState(testCleanupCheckName).LastTransitionTime(now)
	baseWL := utiltesting.MakeWorkload("train", testCleanupNS).
		ResourceVersion(currentWLRV).
		ReserveQuotaAt(utiltesting.MakeAdmission("cq").Obj(), now).
		AdmissionChecks(pendingCheck.Clone().Obj())
	currentKey := ComputeActivationKey(baseWL.Clone().Obj(), new(pendingCheck.Clone().Obj()))
	staleKey := ComputeActivationKey(
		baseWL.Clone().SchedulingStatsEviction(kueue.WorkloadEvictedByPreemption, "", 1).Obj(),
		new(pendingCheck.Clone().Obj()),
	)
	readyCheckForCD := utiltesting.MakeAdmissionCheckState(testCleanupCheckName).
		State(kueue.CheckStateReady).
		PodSetUpdates(kueue.PodSetUpdate{
			Name: testCleanupPodSetName,
			Labels: map[string]string{
				constants.PodComputeDomainLabel: testCleanupCDName,
			},
		})

	testCases := map[string]struct {
		cd    *nvv1beta1.ComputeDomain
		wl    *kueue.Workload
		check *kueue.AdmissionCheckState
		want  bool
	}{
		"active workload with Ready check naming CD is not stale": {
			cd:    baseCD.Clone().Activated(staleKey).Obj(),
			wl:    baseWL.Clone().Obj(),
			check: new(readyCheckForCD.Clone().Obj()),
			want:  false,
		},
		"active workload with Ready check naming CD in later PodSetUpdate is not stale": {
			cd: baseCD.Clone().Activated(staleKey).Obj(),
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
		"Pending check with CD activated for current admission attempt is not stale": {
			cd:    baseCD.Clone().Activated(currentKey).Obj(),
			wl:    baseWL.Clone().Obj(),
			check: new(pendingCheck.Clone().Obj()),
			want:  false,
		},
		"Pending check with CD activated remains non-stale across Workload RV bump, PodsReady, and other check updates": {
			cd: baseCD.Clone().Activated(currentKey).Obj(),
			wl: baseWL.Clone().
				ResourceVersion("25").
				Condition(metav1.Condition{
					Type:               kueue.WorkloadPodsReady,
					Status:             metav1.ConditionTrue,
					Reason:             kueue.WorkloadPodsReady,
					LastTransitionTime: metav1.NewTime(now.Add(time.Second)),
				}).
				AdmissionChecks(
					pendingCheck.Clone().Obj(),
					utiltesting.MakeAdmissionCheckState(otherCheck).State(kueue.CheckStateReady).Obj(),
				).
				Obj(),
			check: new(pendingCheck.Clone().Obj()),
			want:  false,
		},
		"Pending check with CD activated for prior admission attempt is stale": {
			cd:    baseCD.Clone().Activated(staleKey).Obj(),
			wl:    baseWL.Clone().Obj(),
			check: new(pendingCheck.Clone().Obj()),
			want:  true,
		},
		"Pending check with CD activated becomes stale on same-second eviction": {
			cd:    baseCD.Clone().Activated(currentKey).Obj(),
			wl:    baseWL.Clone().SchedulingStatsEviction(kueue.WorkloadEvictedByPreemption, "", 1).Obj(),
			check: new(pendingCheck.Clone().Obj()),
			want:  true,
		},
		"Pending check treats legacy numeric RV annotation as stale": {
			cd:    baseCD.Clone().Activated("100").Obj(),
			wl:    baseWL.Clone().Obj(),
			check: new(pendingCheck.Clone().Obj()),
			want:  true,
		},
		"Pending check with non-matching activated annotation value is stale": {
			cd:    baseCD.Clone().Annotation(constants.ActivatedAnnotation, "false").Obj(),
			wl:    baseWL.Clone().Obj(),
			check: new(pendingCheck.Clone().Obj()),
			want:  true,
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
			cd:    baseCD.Clone().Activated(staleKey).Obj(),
			wl:    baseWL.Clone().DeletionTimestamp(now).Obj(),
			check: new(readyCheckForCD.Clone().Obj()),
			want:  true,
		},
		"finished workload with QuotaReserved and Ready check naming CD is stale": {
			cd:    baseCD.Clone().Activated(staleKey).Obj(),
			wl:    baseWL.Clone().FinishedAt(now).Obj(),
			check: new(readyCheckForCD.Clone().Obj()),
			want:  true,
		},
		"evicted workload with QuotaReserved and Ready check naming CD is stale": {
			cd:    baseCD.Clone().Activated(staleKey).Obj(),
			wl:    baseWL.Clone().EvictedAt(now).Obj(),
			check: new(readyCheckForCD.Clone().Obj()),
			want:  true,
		},
		"workload without QuotaReserved condition is stale": {
			cd:    baseCD.Clone().Activated(staleKey).Obj(),
			wl:    baseWL.Clone().RemoveCondition(kueue.WorkloadQuotaReserved).Obj(),
			check: new(readyCheckForCD.Clone().Obj()),
			want:  true,
		},
		"workload with QuotaReserved=False is stale": {
			cd: baseCD.Clone().Activated(staleKey).Obj(),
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
			cd: baseCD.Clone().Activated(staleKey).Obj(),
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
			cd:    baseCD.Clone().Activated(staleKey).Obj(),
			wl:    baseWL.Clone().Obj(),
			check: new(utiltesting.MakeAdmissionCheckState(testCleanupCheckName).State(kueue.CheckStateReady).Obj()),
			want:  true,
		},
		"Retry check with activated CD for current key is stale": {
			cd:    baseCD.Clone().Activated(currentKey).Obj(),
			wl:    baseWL.Clone().Obj(),
			check: new(pendingCheck.Clone().State(kueue.CheckStateRetry).Obj()),
			want:  true,
		},
		"Rejected check with activated CD for current key is stale": {
			cd:    baseCD.Clone().Activated(currentKey).Obj(),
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
		testCDRV        = "42"
		testActivatedRV = "10"
		testSecondCheck = kueue.AdmissionCheckReference("compute-domain-2")
		testOtherCheck  = kueue.AdmissionCheckReference("other-check")
		teardownTimeout = 5 * time.Minute
	)
	now := time.Date(2026, 1, 2, 3, 10, 0, 500_000_000, time.UTC)
	errGetACFailed := errors.New("get admission check failed")
	errDeleteFailed := errors.New("delete failed")
	errPatchFailed := errors.New("patch failed")
	cdGroupResource := schema.GroupResource{Group: nvv1beta1.GroupName, Resource: "computedomains"}
	errCDNotFound := apierrors.NewNotFound(cdGroupResource, testCleanupCDName)
	errCDConflict := apierrors.NewConflict(cdGroupResource, testCleanupCDName, errors.New("resourceVersion conflict"))
	wantTimeoutEvent := "Warning " + eventReasonTeardownTimeout +
		" Deleted stale ComputeDomain " + testCleanupCDName +
		" after teardown timeout " + teardownTimeout.String() + " with active Pods"
	wantDeletedEvent := "Normal " + eventReasonComputeDomainDeleted + " Deleted ComputeDomain " + testCleanupCDName
	wantDeleteFailedEvent := "Warning " + eventReasonComputeDomainDeleteFailed +
		" Failed to delete ComputeDomain " + testCleanupCDName + ": " + errDeleteFailed.Error()

	managedAC := utiltesting.MakeAdmissionCheck(string(testCleanupCheckName)).
		ControllerName(constants.ControllerName)
	managedAC2 := utiltesting.MakeAdmissionCheck(string(testSecondCheck)).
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

	pendingCheck := utiltesting.MakeAdmissionCheckState(testCleanupCheckName).Obj()
	baseWL := utiltesting.MakeWorkload(testWLName, testCleanupNS).
		UID(testWLUID).
		ResourceVersion(testActivatedRV).
		ReserveQuotaAt(utiltesting.MakeAdmission("cq").Obj(), now).
		AdmissionChecks(readyCheckForCD.Clone().Obj())
	currentPendingKey := ComputeActivationKey(baseWL.Clone().AdmissionChecks(pendingCheck).Obj(), &pendingCheck)
	baseCD := utiltesting.MakeComputeDomain(testCleanupCDName, testCleanupNS).
		UID(testCDUID).
		ResourceVersion(testCDRV).
		WorkloadUID(testWLUID).
		Activated(currentPendingKey)

	runningPod := utiltesting.MakePod(testCleanupPodName, testCleanupNS).
		Label(constants.PodComputeDomainLabel, testCleanupCDName).
		Phase(corev1.PodRunning)
	succeededPod := utiltesting.MakePod(testCleanupPodName, testCleanupNS).
		Label(constants.PodComputeDomainLabel, testCleanupCDName).
		Phase(corev1.PodSucceeded)

	testCases := map[string]struct {
		objects               []client.Object
		timeout               time.Duration
		nilRecorder           bool
		getACErr              error
		patchErr              error
		deleteErr             error
		wantResult            ctrl.Result
		wantErr               error
		wantDeleted           bool
		wantDeleting          bool
		wantPatchCalls        int
		wantPatchHasRV        bool
		wantAnnotations       map[string]string
		wantTeardownStartedAt string
		wantEvents            []string
		wantCounters          computeDomainCounters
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
			timeout:      teardownTimeout,
			wantDeleting: true,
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
		"error getting AdmissionCheck is returned": {
			objects: []client.Object{
				baseWL.Clone().Obj(),
				baseCD.Clone().Obj(),
			},
			timeout:  teardownTimeout,
			getACErr: errGetACFailed,
			wantErr:  errGetACFailed,
		},
		"Workload referencing missing AdmissionCheck deletes ComputeDomain": {
			objects: []client.Object{
				baseWL.Clone().Obj(),
				baseCD.Clone().Obj(),
			},
			timeout:      teardownTimeout,
			wantDeleted:  true,
			wantEvents:   []string{wantDeletedEvent},
			wantCounters: computeDomainCounters{DeletedSuccess: 1},
		},
		"Workload with only foreign AdmissionChecks deletes ComputeDomain": {
			objects: []client.Object{
				otherAC.Clone().Obj(),
				baseWL.Clone().AdmissionChecks(
					utiltesting.MakeAdmissionCheckState(testOtherCheck).State(kueue.CheckStateReady).Obj(),
				).Obj(),
				baseCD.Clone().Obj(),
			},
			timeout:      teardownTimeout,
			wantDeleted:  true,
			wantEvents:   []string{wantDeletedEvent},
			wantCounters: computeDomainCounters{DeletedSuccess: 1},
		},
		"Workload with two owned checks keeps ComputeDomain when Ready check names it": {
			objects: []client.Object{
				managedAC.Clone().Obj(),
				managedAC2.Clone().Obj(),
				baseWL.Clone().AdmissionChecks(
					utiltesting.MakeAdmissionCheckState(testSecondCheck).Obj(),
					readyCheckForCD.Clone().Obj(),
				).Obj(),
				baseCD.Clone().Obj(),
			},
			timeout:        teardownTimeout,
			wantPatchCalls: 0,
		},
		"Ready check naming another ComputeDomain deletes stale ComputeDomain": {
			objects: []client.Object{
				managedAC.Clone().Obj(),
				baseWL.Clone().AdmissionChecks(
					utiltesting.MakeAdmissionCheckState(testCleanupCheckName).
						State(kueue.CheckStateReady).
						PodSetUpdates(kueue.PodSetUpdate{
							Name: testCleanupPodSetName,
							Labels: map[string]string{
								constants.PodComputeDomainLabel: "other-cd",
							},
						}).
						Obj(),
				).Obj(),
				baseCD.Clone().Obj(),
			},
			timeout:      teardownTimeout,
			wantDeleted:  true,
			wantEvents:   []string{wantDeletedEvent},
			wantCounters: computeDomainCounters{DeletedSuccess: 1},
		},
		"Pending check with ComputeDomain activated for current admission attempt is kept across benign updates": {
			objects: []client.Object{
				managedAC.Clone().Obj(),
				otherAC.Clone().Obj(),
				baseWL.Clone().
					ResourceVersion("11").
					AdmissionChecks(
						pendingCheck,
						utiltesting.MakeAdmissionCheckState(testOtherCheck).State(kueue.CheckStateReady).Obj(),
					).
					Obj(),
				baseCD.Clone().Obj(),
			},
			timeout:        teardownTimeout,
			wantPatchCalls: 0,
		},
		"Pending check with ComputeDomain activated for prior admission attempt deletes ComputeDomain": {
			objects: []client.Object{
				managedAC.Clone().Obj(),
				baseWL.Clone().
					SchedulingStatsEviction(kueue.WorkloadEvictedByPreemption, "", 1).
					AdmissionChecks(pendingCheck).
					Obj(),
				baseCD.Clone().Obj(),
			},
			timeout:      teardownTimeout,
			wantDeleted:  true,
			wantEvents:   []string{wantDeletedEvent},
			wantCounters: computeDomainCounters{DeletedSuccess: 1},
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
				runningPod.Clone().Obj(),
			},
			timeout:        teardownTimeout,
			wantPatchCalls: 1,
			wantPatchHasRV: true,
			wantAnnotations: map[string]string{
				constants.ActivatedAnnotation: currentPendingKey,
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
			wantPatchHasRV:        true,
			wantTeardownStartedAt: now.Add(-1 * time.Minute).Format(time.RFC3339Nano),
		},
		"conflict clearing teardown-started-at is returned": {
			objects: []client.Object{
				managedAC.Clone().Obj(),
				baseWL.Clone().Obj(),
				baseCD.Clone().Annotation(
					constants.TeardownStartedAtAnnotation,
					now.Add(-1*time.Minute).Format(time.RFC3339Nano),
				).Obj(),
			},
			timeout:               teardownTimeout,
			patchErr:              errCDConflict,
			wantErr:               errCDConflict,
			wantPatchCalls:        1,
			wantPatchHasRV:        true,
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
			wantPatchHasRV:        true,
			wantTeardownStartedAt: now.Add(-1 * time.Minute).Format(time.RFC3339Nano),
		},
		"stale orphan ComputeDomain with zero timeout deletes immediately even with active Pod": {
			objects: []client.Object{
				baseCD.Clone().Obj(),
				runningPod.Clone().Obj(),
			},
			timeout:      0,
			wantDeleted:  true,
			wantCounters: computeDomainCounters{DeletedSuccess: 1, OrphansCleaned: 1},
		},
		"stale ComputeDomain of existing Workload with zero timeout deletes immediately and is not an orphan": {
			objects: []client.Object{
				managedAC.Clone().Obj(),
				baseWL.Clone().EvictedAt(now).Obj(),
				baseCD.Clone().Obj(),
				runningPod.Clone().Obj(),
			},
			timeout:      0,
			wantDeleted:  true,
			wantEvents:   []string{wantDeletedEvent},
			wantCounters: computeDomainCounters{DeletedSuccess: 1},
		},
		"stale ComputeDomain with only succeeded Pod deletes immediately": {
			objects: []client.Object{
				managedAC.Clone().Obj(),
				baseWL.Clone().FinishedAt(now).Obj(),
				baseCD.Clone().Obj(),
				succeededPod.Clone().Obj(),
			},
			timeout:      teardownTimeout,
			wantDeleted:  true,
			wantEvents:   []string{wantDeletedEvent},
			wantCounters: computeDomainCounters{DeletedSuccess: 1},
		},
		"stale ComputeDomain with active Pod records teardown start and requeues": {
			objects: []client.Object{
				managedAC.Clone().Obj(),
				baseWL.Clone().EvictedAt(now).Obj(),
				baseCD.Clone().Obj(),
				runningPod.Clone().Obj(),
			},
			timeout:               teardownTimeout,
			wantResult:            ctrl.Result{RequeueAfter: teardownTimeout},
			wantPatchCalls:        1,
			wantPatchHasRV:        true,
			wantTeardownStartedAt: now.Format(time.RFC3339Nano),
		},
		"stale ComputeDomain with mixed active and succeeded Pods waits": {
			objects: []client.Object{
				managedAC.Clone().Obj(),
				baseWL.Clone().EvictedAt(now).Obj(),
				baseCD.Clone().Obj(),
				succeededPod.Clone().Obj(),
				utiltesting.MakePod("worker-1", testCleanupNS).
					Label(constants.PodComputeDomainLabel, testCleanupCDName).
					Phase(corev1.PodRunning).
					Obj(),
			},
			timeout:               teardownTimeout,
			wantResult:            ctrl.Result{RequeueAfter: teardownTimeout},
			wantPatchCalls:        1,
			wantPatchHasRV:        true,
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
				runningPod.Clone().Obj(),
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
				runningPod.Clone().Obj(),
			},
			timeout:               teardownTimeout,
			wantResult:            ctrl.Result{RequeueAfter: teardownTimeout},
			wantPatchCalls:        1,
			wantPatchHasRV:        true,
			wantTeardownStartedAt: now.Format(time.RFC3339Nano),
		},
		"stale ComputeDomain after teardown timeout deletes and emits only the timeout event": {
			objects: []client.Object{
				managedAC.Clone().Obj(),
				baseWL.Clone().EvictedAt(now).Obj(),
				baseCD.Clone().Annotation(
					constants.TeardownStartedAtAnnotation,
					now.Add(-teardownTimeout).Format(time.RFC3339Nano),
				).Obj(),
				runningPod.Clone().Obj(),
			},
			timeout:      teardownTimeout,
			wantDeleted:  true,
			wantEvents:   []string{wantTimeoutEvent},
			wantCounters: computeDomainCounters{DeletedSuccess: 1},
		},
		"stale ComputeDomain after teardown timeout with nil recorder deletes without panicking": {
			objects: []client.Object{
				managedAC.Clone().Obj(),
				baseWL.Clone().EvictedAt(now).Obj(),
				baseCD.Clone().Annotation(
					constants.TeardownStartedAtAnnotation,
					now.Add(-teardownTimeout).Format(time.RFC3339Nano),
				).Obj(),
				runningPod.Clone().Obj(),
			},
			timeout:      teardownTimeout,
			nilRecorder:  true,
			wantDeleted:  true,
			wantCounters: computeDomainCounters{DeletedSuccess: 1},
		},
		"delete error after teardown timeout returns error and emits only the failure event": {
			objects: []client.Object{
				managedAC.Clone().Obj(),
				baseWL.Clone().EvictedAt(now).Obj(),
				baseCD.Clone().Annotation(
					constants.TeardownStartedAtAnnotation,
					now.Add(-teardownTimeout).Format(time.RFC3339Nano),
				).Obj(),
				runningPod.Clone().Obj(),
			},
			timeout:               teardownTimeout,
			deleteErr:             errDeleteFailed,
			wantErr:               errDeleteFailed,
			wantTeardownStartedAt: now.Add(-teardownTimeout).Format(time.RFC3339Nano),
			wantEvents:            []string{wantDeleteFailedEvent},
			wantCounters:          computeDomainCounters{DeletedError: 1},
		},
		"UID precondition conflict on delete returns error without count or event": {
			objects: []client.Object{
				managedAC.Clone().Obj(),
				baseWL.Clone().FinishedAt(now).Obj(),
				baseCD.Clone().Obj(),
			},
			timeout:   teardownTimeout,
			deleteErr: errCDConflict,
			wantErr:   errCDConflict,
		},
		"NotFound on delete after teardown timeout emits no event and counts nothing": {
			objects: []client.Object{
				managedAC.Clone().Obj(),
				baseWL.Clone().EvictedAt(now).Obj(),
				baseCD.Clone().Annotation(
					constants.TeardownStartedAtAnnotation,
					now.Add(-teardownTimeout).Format(time.RFC3339Nano),
				).Obj(),
				runningPod.Clone().Obj(),
			},
			timeout:               teardownTimeout,
			deleteErr:             errCDNotFound,
			wantTeardownStartedAt: now.Add(-teardownTimeout).Format(time.RFC3339Nano),
		},
		"stale orphan ComputeDomain without Workload deletes after teardown timeout and emits event": {
			objects: []client.Object{
				baseCD.Clone().Annotation(
					constants.TeardownStartedAtAnnotation,
					now.Add(-teardownTimeout).Format(time.RFC3339Nano),
				).Obj(),
				runningPod.Clone().Obj(),
			},
			timeout:      teardownTimeout,
			wantDeleted:  true,
			wantEvents:   []string{wantTimeoutEvent},
			wantCounters: computeDomainCounters{DeletedSuccess: 1, OrphansCleaned: 1},
		},
		"stale orphan ComputeDomain without Pods deletes immediately without event": {
			objects: []client.Object{
				baseCD.Clone().Obj(),
			},
			timeout:      teardownTimeout,
			wantDeleted:  true,
			wantCounters: computeDomainCounters{DeletedSuccess: 1, OrphansCleaned: 1},
		},
		"stale orphan ComputeDomain with a finalizer deletes without ResourceVersion precondition": {
			objects: []client.Object{
				baseCD.Clone().Finalizers("test/finalizer").Obj(),
			},
			timeout:      teardownTimeout,
			wantDeleting: true,
			wantCounters: computeDomainCounters{DeletedSuccess: 1, OrphansCleaned: 1},
		},
		"missing Workload with matching OwnerReference deletes ComputeDomain without counting an orphan": {
			objects: []client.Object{
				baseCD.Clone().OwnerWorkload(baseWL.Clone().Obj()).Obj(),
			},
			timeout:      teardownTimeout,
			wantDeleted:  true,
			wantCounters: computeDomainCounters{DeletedSuccess: 1},
		},
		"missing Workload with non-matching OwnerReference UID deletes ComputeDomain and counts an orphan": {
			objects: []client.Object{
				baseCD.Clone().
					OwnerWorkload(utiltesting.MakeWorkload("other-wl", testCleanupNS).UID("other-uid").Obj()).
					WorkloadUID(testWLUID).
					Obj(),
			},
			timeout:      teardownTimeout,
			wantDeleted:  true,
			wantCounters: computeDomainCounters{DeletedSuccess: 1, OrphansCleaned: 1},
		},
		"NotFound on delete of orphan ComputeDomain counts nothing": {
			objects: []client.Object{
				baseCD.Clone().Obj(),
			},
			timeout:   teardownTimeout,
			deleteErr: errCDNotFound,
		},
		"NotFound on patch returns without requeue": {
			objects: []client.Object{
				managedAC.Clone().Obj(),
				baseWL.Clone().EvictedAt(now).Obj(),
				baseCD.Clone().Obj(),
				runningPod.Clone().Obj(),
			},
			timeout:        teardownTimeout,
			patchErr:       errCDNotFound,
			wantPatchCalls: 1,
			wantPatchHasRV: true,
		},
		"transient patch error is returned": {
			objects: []client.Object{
				baseCD.Clone().Obj(),
				runningPod.Clone().Obj(),
			},
			timeout:        teardownTimeout,
			patchErr:       errPatchFailed,
			wantErr:        errPatchFailed,
			wantPatchCalls: 1,
			wantPatchHasRV: true,
		},
		"transient delete error of orphan ComputeDomain is returned without event or orphan count": {
			objects: []client.Object{
				baseCD.Clone().Obj(),
			},
			timeout:      teardownTimeout,
			deleteErr:    errDeleteFailed,
			wantErr:      errDeleteFailed,
			wantCounters: computeDomainCounters{DeletedError: 1},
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

			var (
				patchMu    sync.Mutex
				patchCalls int
				patchHasRV bool
			)
			fakeClient := fake.NewClientBuilder().
				WithScheme(scheme).
				WithObjects(tc.objects...).
				WithIndex(&nvv1beta1.ComputeDomain{}, computeDomainWorkloadUIDIndexKey, indexComputeDomainByWorkloadUID).
				WithIndex(&kueue.Workload{}, workloadUIDIndexKey, indexByUID).
				WithIndex(&corev1.Pod{}, activePodComputeDomainIndexKey, indexActivePodByComputeDomain).
				WithInterceptorFuncs(interceptor.Funcs{
					Get: func(
						ctx context.Context,
						c client.WithWatch,
						key client.ObjectKey,
						obj client.Object,
						opts ...client.GetOption,
					) error {
						if _, ok := obj.(*kueue.AdmissionCheck); ok && tc.getACErr != nil {
							return tc.getACErr
						}
						return c.Get(ctx, key, obj, opts...)
					},
					List: func(
						ctx context.Context,
						c client.WithWatch,
						list client.ObjectList,
						opts ...client.ListOption,
					) error {
						if _, ok := list.(*corev1.PodList); ok {
							var listOpts client.ListOptions
							listOpts.ApplyOptions(opts)
							if diff := cmp.Diff(int64(1), listOpts.Limit); diff != "" {
								t.Errorf("unexpected List(PodList) limit (-want,+got):\n%s", diff)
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
						data, err := patch.Data(obj)
						patchMu.Lock()
						patchCalls++
						if err == nil {
							patchHasRV = strings.Contains(string(data), `"resourceVersion":"`+testCDRV+`"`)
						}
						patchMu.Unlock()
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
						assertComputeDomainDeletePreconditions(t, obj, opts...)
						if tc.deleteErr != nil {
							return tc.deleteErr
						}
						return c.Delete(ctx, obj, opts...)
					},
				}).
				Build()

			var (
				recorder         *events.FakeRecorder
				reconcilerEvents events.EventRecorder
			)
			if !tc.nilRecorder {
				recorder = events.NewFakeRecorder(4)
				reconcilerEvents = recorder
			}
			reconciler := NewCleanupReconciler(
				fakeClient,
				reconcilerEvents,
				WithTeardownTimeout(tc.timeout),
				// A role that is not the default shows that the role tracker reaches the metrics.
				CleanupReconcilerWithRoleTracker(roletracker.NewFakeRoleTracker(roletracker.RoleLeader)),
			)
			reconciler.clock = clocktesting.NewFakePassiveClock(now)
			metrics.ComputeDomainsCreatedTotal.Reset()
			metrics.ComputeDomainsDeletedTotal.Reset()
			metrics.OrphansCleanedTotal.Reset()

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
			patchMu.Lock()
			gotPatchCalls := patchCalls
			gotPatchHasRV := patchHasRV
			patchMu.Unlock()
			if diff := cmp.Diff(tc.wantPatchCalls, gotPatchCalls); diff != "" {
				t.Errorf("unexpected Patch() call count (-want,+got):\n%s", diff)
			}
			if gotPatchHasRV != tc.wantPatchHasRV {
				t.Errorf("Patch() carried resourceVersion = %v, want %v", gotPatchHasRV, tc.wantPatchHasRV)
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
				if gotDeleting := !gotCD.DeletionTimestamp.IsZero(); gotDeleting != tc.wantDeleting {
					t.Errorf("ComputeDomain has DeletionTimestamp = %v, want %v", gotDeleting, tc.wantDeleting)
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

			var gotEvents []string
			if recorder != nil {
				close(recorder.Events)
				for ev := range recorder.Events {
					gotEvents = append(gotEvents, ev)
				}
			}
			if diff := cmp.Diff(tc.wantEvents, gotEvents, cmpopts.EquateEmpty()); diff != "" {
				t.Errorf("unexpected recorded events (-want,+got):\n%s", diff)
			}
			created := metrics.ComputeDomainsCreatedTotal
			deleted := metrics.ComputeDomainsDeletedTotal
			orphans := metrics.OrphansCleanedTotal
			gotCounters := computeDomainCounters{
				CreatedSuccess: testutil.ToFloat64(created.WithLabelValues(string(metrics.ResultSuccess), roletracker.RoleLeader)),
				CreatedError:   testutil.ToFloat64(created.WithLabelValues(string(metrics.ResultError), roletracker.RoleLeader)),
				DeletedSuccess: testutil.ToFloat64(deleted.WithLabelValues(string(metrics.ResultSuccess), roletracker.RoleLeader)),
				DeletedError:   testutil.ToFloat64(deleted.WithLabelValues(string(metrics.ResultError), roletracker.RoleLeader)),
				OrphansCleaned: testutil.ToFloat64(orphans.WithLabelValues(string(metrics.OrphanTypeComputeDomain), roletracker.RoleLeader)),
			}
			if diff := cmp.Diff(tc.wantCounters, gotCounters); diff != "" {
				t.Errorf("unexpected ComputeDomain lifecycle counters (-want,+got):\n%s", diff)
			}
		})
	}
}

// assertComputeDomainDeletePreconditions checks that the Delete options for obj carry the preconditions
// that deleteComputeDomain sets: the UID of obj, and its ResourceVersion only if obj has no finalizers.
// If obj has no UID, assertComputeDomainDeletePreconditions checks nothing.
func assertComputeDomainDeletePreconditions(t *testing.T, obj client.Object, opts ...client.DeleteOption) {
	t.Helper()
	if obj.GetUID() == "" {
		return
	}
	var deleteOpts client.DeleteOptions
	deleteOpts.ApplyOptions(opts)
	uid := obj.GetUID()
	want := &metav1.Preconditions{UID: &uid}
	if len(obj.GetFinalizers()) == 0 && obj.GetResourceVersion() != "" {
		rv := obj.GetResourceVersion()
		want.ResourceVersion = &rv
	}
	if diff := cmp.Diff(want, deleteOpts.Preconditions); diff != "" {
		t.Errorf("unexpected ComputeDomain Delete() preconditions (-want,+got):\n%s", diff)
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
				WithIndex(&nvv1beta1.ComputeDomain{}, computeDomainWorkloadUIDIndexKey, indexComputeDomainByWorkloadUID).
				Build()

			reconciler := NewCleanupReconciler(fakeClient, nil)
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

	reconciler := NewCleanupReconciler(nil, nil)
	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			got := reconciler.mapPodToComputeDomain(t.Context(), tc.pod)
			if diff := cmp.Diff(tc.want, got); diff != "" {
				t.Errorf("mapPodToComputeDomain() mismatch (-want,+got):\n%s", diff)
			}
		})
	}
}

func TestCleanupComputeDomainPredicate(t *testing.T) {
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

	pred := cleanupComputeDomainPredicate()

	testCases := map[string]struct {
		eventKind predicateEventKind
		objOld    *nvv1beta1.ComputeDomain
		objNew    *nvv1beta1.ComputeDomain
		want      bool
	}{
		"create managed ComputeDomain": {
			eventKind: predicateEventCreate,
			objNew:    managed.Clone().Obj(),
			want:      true,
		},
		"create unmanaged ComputeDomain": {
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
			objNew:    managed.Clone().Activated("10").ResourceVersion("2").Obj(),
			want:      true,
		},
		"update valid initial teardown-started-at is ignored": {
			eventKind: predicateEventUpdate,
			objOld:    managed.Clone().Obj(),
			objNew: managed.Clone().
				Annotation(constants.TeardownStartedAtAnnotation, now.Format(time.RFC3339Nano)).
				ResourceVersion("2").
				Obj(),
			want: false,
		},
		"update invalid teardown-started-at triggers": {
			eventKind: predicateEventUpdate,
			objOld:    managed.Clone().Obj(),
			objNew: managed.Clone().
				Annotation(constants.TeardownStartedAtAnnotation, "not-a-timestamp").
				ResourceVersion("2").
				Obj(),
			want: true,
		},
		"update removed teardown-started-at triggers": {
			eventKind: predicateEventUpdate,
			objOld: managed.Clone().
				Annotation(constants.TeardownStartedAtAnnotation, now.Format(time.RFC3339Nano)).
				Obj(),
			objNew: managed.Clone().ResourceVersion("2").Obj(),
			want:   true,
		},
		"update modified teardown-started-at triggers": {
			eventKind: predicateEventUpdate,
			objOld: managed.Clone().
				Annotation(constants.TeardownStartedAtAnnotation, now.Format(time.RFC3339Nano)).
				Obj(),
			objNew: managed.Clone().
				Annotation(constants.TeardownStartedAtAnnotation, now.Add(time.Minute).Format(time.RFC3339Nano)).
				ResourceVersion("2").
				Obj(),
			want: true,
		},
		"update unrelated annotation is ignored": {
			eventKind: predicateEventUpdate,
			objOld:    managed.Clone().Obj(),
			objNew:    managed.Clone().Annotation("example.io/unrelated", "1").ResourceVersion("2").Obj(),
			want:      false,
		},
		"update unrelated label is ignored": {
			eventKind: predicateEventUpdate,
			objOld:    managed.Clone().Obj(),
			objNew:    managed.Clone().Label("example.io/unrelated", "1").ResourceVersion("2").Obj(),
			want:      false,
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
		"generic managed ComputeDomain": {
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
				t.Errorf("cleanupComputeDomainPredicate() = %v, want %v", got, tc.want)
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
		"SchedulingStats.Evictions increment triggers cleanup": {
			eventKind: predicateEventUpdate,
			objOld:    baseWL.Clone().Obj(),
			objNew:    baseWL.Clone().SchedulingStatsEviction(kueue.WorkloadEvictedByPreemption, "", 1).Obj(),
			want:      true,
		},
		"QuotaReserved LastTransitionTime change triggers cleanup": {
			eventKind: predicateEventUpdate,
			objOld:    baseWL.Clone().Obj(),
			objNew: baseWL.Clone().
				RemoveCondition(kueue.WorkloadQuotaReserved).
				ReserveQuotaAt(utiltesting.MakeAdmission("cq").Obj(), now.Add(time.Second)).
				Obj(),
			want: true,
		},
		"RequeueState.Count increment while unreserved is ignored": {
			eventKind: predicateEventUpdate,
			objOld:    baseWL.Clone().RemoveCondition(kueue.WorkloadQuotaReserved).Obj(),
			objNew:    baseWL.Clone().RemoveCondition(kueue.WorkloadQuotaReserved).RequeueState(1, &now).Obj(),
			want:      false,
		},
		"PodsReady condition update is ignored": {
			eventKind: predicateEventUpdate,
			objOld:    baseWL.Clone().Obj(),
			objNew: baseWL.Clone().Condition(metav1.Condition{
				Type:               kueue.WorkloadPodsReady,
				Status:             metav1.ConditionTrue,
				Reason:             kueue.WorkloadPodsReady,
				LastTransitionTime: metav1.NewTime(now),
			}).Obj(),
			want: false,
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

func TestIndexWorkloadByAdmissionCheck(t *testing.T) {
	testCases := map[string]struct {
		obj  client.Object
		want []string
	}{
		"indexes all non-empty AdmissionCheck names": {
			obj: utiltesting.MakeWorkload("wl-1", testCleanupNS).
				AdmissionChecks(
					utiltesting.MakeAdmissionCheckState("ac-1").Obj(),
					utiltesting.MakeAdmissionCheckState("").Obj(),
					utiltesting.MakeAdmissionCheckState("ac-2").Obj(),
				).
				Obj(),
			want: []string{"ac-1", "ac-2"},
		},
		"returns nil when Workload has no AdmissionChecks": {
			obj:  utiltesting.MakeWorkload("wl-empty", testCleanupNS).Obj(),
			want: nil,
		},
		"non-Workload object returns nil": {
			obj:  utiltesting.MakeComputeDomain(testCleanupCDName, testCleanupNS).Obj(),
			want: nil,
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			got := indexWorkloadByAdmissionCheck(tc.obj)
			if diff := cmp.Diff(tc.want, got); diff != "" {
				t.Errorf("indexWorkloadByAdmissionCheck() mismatch (-want,+got):\n%s", diff)
			}
		})
	}
}

func TestCleanupAdmissionCheckPredicate(t *testing.T) {
	managed := utiltesting.MakeAdmissionCheck(string(testCleanupCheckName)).
		ControllerName(constants.ControllerName)
	foreign := utiltesting.MakeAdmissionCheck(string(testCleanupCheckName)).
		ControllerName("example.io/other")

	pred := cleanupAdmissionCheckPredicate()

	testCases := map[string]struct {
		eventKind predicateEventKind
		objOld    *kueue.AdmissionCheck
		objNew    *kueue.AdmissionCheck
		want      bool
	}{
		"create AdmissionCheck is ignored": {
			eventKind: predicateEventCreate,
			objNew:    managed.Clone().Obj(),
			want:      false,
		},
		"update changing controllerName is ignored": {
			eventKind: predicateEventUpdate,
			objOld:    managed.Clone().Obj(),
			objNew:    foreign.Clone().Obj(),
			want:      false,
		},
		"update staying owned is ignored": {
			eventKind: predicateEventUpdate,
			objOld:    managed.Clone().Obj(),
			objNew:    managed.Clone().Generation(2).Obj(),
			want:      false,
		},
		"delete managed triggers": {
			eventKind: predicateEventDelete,
			objNew:    managed.Clone().Obj(),
			want:      true,
		},
		"delete foreign is ignored": {
			eventKind: predicateEventDelete,
			objNew:    foreign.Clone().Obj(),
			want:      false,
		},
		"generic AdmissionCheck event is ignored": {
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
				got = pred.Create(event.TypedCreateEvent[*kueue.AdmissionCheck]{Object: tc.objNew})
			case predicateEventUpdate:
				got = pred.Update(event.TypedUpdateEvent[*kueue.AdmissionCheck]{ObjectOld: tc.objOld, ObjectNew: tc.objNew})
			case predicateEventDelete:
				got = pred.Delete(event.TypedDeleteEvent[*kueue.AdmissionCheck]{Object: tc.objNew})
			case predicateEventGeneric:
				got = pred.Generic(event.TypedGenericEvent[*kueue.AdmissionCheck]{Object: tc.objNew})
			default:
				t.Fatalf("unknown eventKind %d", tc.eventKind)
			}
			if got != tc.want {
				t.Errorf("cleanupAdmissionCheckPredicate() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestMapAdmissionCheckToComputeDomains(t *testing.T) {
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	wl1 := utiltesting.MakeWorkload("wl-1", testCleanupNS).
		UID("wl-uid-1").
		AdmissionChecks(utiltesting.MakeAdmissionCheckState(testCleanupCheckName).Obj()).
		Obj()
	wl2 := utiltesting.MakeWorkload("wl-2", "other").
		UID("wl-uid-2").
		AdmissionChecks(utiltesting.MakeAdmissionCheckState("other-ac").Obj()).
		Obj()

	scheme := runtime.NewScheme()
	if err := kueue.AddToScheme(scheme); err != nil {
		t.Fatalf("failed to add kueue scheme: %v", err)
	}
	if err := nvv1beta1.AddToScheme(scheme); err != nil {
		t.Fatalf("failed to add nvv1beta1 scheme: %v", err)
	}

	fakeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithIndex(&kueue.Workload{}, workloadAdmissionCheckIndexKey, indexWorkloadByAdmissionCheck).
		WithIndex(&nvv1beta1.ComputeDomain{}, computeDomainWorkloadUIDIndexKey, indexComputeDomainByWorkloadUID).
		WithObjects(
			wl1,
			wl2,
			utiltesting.MakeComputeDomain("cd-1", testCleanupNS).WorkloadUID("wl-uid-1").Obj(),
			utiltesting.MakeComputeDomain("cd-1-deleting", testCleanupNS).
				WorkloadUID("wl-uid-1").
				Finalizers("test/finalizer").
				DeletionTimestamp(now).
				Obj(),
			utiltesting.MakeComputeDomain("cd-2", "other").WorkloadUID("wl-uid-2").Obj(),
		).
		Build()

	r := NewCleanupReconciler(fakeClient, nil)
	got := r.mapAdmissionCheckToComputeDomains(t.Context(), utiltesting.MakeAdmissionCheck(string(testCleanupCheckName)).Obj())
	want := []reconcile.Request{{Namespace: testCleanupNS, Name: "cd-1"}}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("mapAdmissionCheckToComputeDomains() mismatch (-want,+got):\n%s", diff)
	}
	if diff := cmp.Diff([]reconcile.Request(nil), r.mapAdmissionCheckToComputeDomains(t.Context(), nil)); diff != "" {
		t.Errorf("mapAdmissionCheckToComputeDomains(nil) mismatch (-want,+got):\n%s", diff)
	}
}
