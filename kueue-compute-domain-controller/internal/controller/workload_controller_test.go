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
	"math"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	corev1 "k8s.io/api/core/v1"
	resourcev1 "k8s.io/api/resource/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/tools/events"
	"k8s.io/component-base/metrics/testutil"
	testingclock "k8s.io/utils/clock/testing"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	nvv1beta1 "sigs.k8s.io/dra-driver-nvidia-gpu/api/nvidia.com/resource/v1beta1"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	kueueac "sigs.k8s.io/kueue/client-go/applyconfiguration/kueue/v1beta2"
	"sigs.k8s.io/kueue/pkg/util/roletracker"

	"github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/internal/config"
	"github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/internal/constants"
	"github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/internal/metrics"
	utiltesting "github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/internal/util/testing"
)

const (
	testWorkloadNamespace     = "team-a"
	testWorkloadName          = "train"
	testWorkloadUID           = types.UID("wl-uid-1")
	testWorkersPodSet         = kueue.PodSetReference("workers")
	testComputeDomainSuffix   = "x7k2p"
	testComputeDomainName     = testWorkloadName + "-" + testComputeDomainSuffix
	testWriteOpPatchCD        = "patch-cd"
	testWriteOpApplyStatus    = "apply-workload-status"
	testGPUResourceName       = corev1.ResourceName("nvidia.com/gpu")
	testACName                = kueue.AdmissionCheckReference("compute-domain")
	testACName2               = kueue.AdmissionCheckReference("compute-domain-2")
	otherACName               = kueue.AdmissionCheckReference("other-check")
	migResourceName           = corev1.ResourceName("nvidia.com/mig-1g.24gb")
	cdUID1                    = types.UID("cd-uid-1")
	cdUID2                    = types.UID("cd-uid-2")
	collidingSuffix           = "s1111"
	testTrainerContainer      = "trainer"
	staleWaitingMessage       = "stale waiting message"
	wantDuplicateWarningEvent = "Warning DuplicateAdmissionChecks Workload has 2 AdmissionChecks managed by kueue-addons.gke.io/compute-domain; at most one is supported"
)

type workloadReconcilerTestCase struct {
	workload                    *kueue.Workload
	requestKey                  types.NamespacedName
	admissionChecks             []*kueue.AdmissionCheck
	computeDomains              []*nvv1beta1.ComputeDomain
	apiReaderOnlyComputeDomains []*nvv1beta1.ComputeDomain
	claimTemplates              []*resourcev1.ResourceClaimTemplate
	apiReaderOnlyTemplates      []*resourcev1.ResourceClaimTemplate
	managedResources            sets.Set[corev1.ResourceName]
	pendingTimeout              *time.Duration
	suffixes                    []string
	cdCreateErr                 error
	cdDeleteErr                 error
	cdPatchErr                  error
	statusApplyErr              error
	statusApplyErrs             []error
	apiReaderListErr            error
	wantResult                  ctrl.Result
	wantErr                     error
	wantChecks                  []kueue.AdmissionCheckState
	wantComputeDomains          []*nvv1beta1.ComputeDomain
	wantEvents                  []string
	wantWriteOrder              []string
	wantDeletedCDNames          []string
	wantStatusApplyCount        int
	wantAPIReaderGetCount       *int
	wantAPIReaderListCount      *int
	wantCDPatchHasRV            bool
	wantAppliedCheckNames       []kueue.AdmissionCheckReference
	wantFieldOwners             []string
	wantCounters                computeDomainCounters
	// wantWaitTimeCount and wantWaitTimeSum are the number and the sum, in seconds,
	// of the samples that the case adds to the AdmissionCheck wait time histogram.
	wantWaitTimeCount uint64
	wantWaitTimeSum   float64
}

func TestWorkloadReconciler(t *testing.T) {
	now := time.Date(2026, 2, 3, 4, 5, 6, 0, time.UTC)
	earlier := now.Add(-10 * time.Second)
	expired := now.Add(-45 * time.Second)
	pendingTimedOut := now.Add(-config.DefaultPendingTimeout)
	pendingNearExpiry := now.Add(-config.DefaultPendingTimeout + 5*time.Second)
	defaultPendingRemaining := config.DefaultPendingTimeout - 10*time.Second
	transitionTime := metav1.NewTime(earlier)

	errCreateFailed := errors.New("computedomain create failed")
	errDeleteFailed := errors.New("computedomain delete failed")
	errPatchFailed := errors.New("computedomain patch failed")
	errCDListFailed := errors.New("apireader computedomain list failed")
	errApplyConflict := apierrors.NewConflict(
		schema.GroupResource{Group: kueue.SchemeGroupVersion.Group, Resource: "workloads"},
		testWorkloadName,
		errors.New("resourceVersion mismatch"),
	)
	errWorkloadNotFound := apierrors.NewNotFound(
		schema.GroupResource{Group: kueue.SchemeGroupVersion.Group, Resource: "workloads"},
		testWorkloadName,
	)
	errCDNotFound := apierrors.NewNotFound(
		schema.GroupResource{Group: nvv1beta1.GroupName, Resource: "computedomains"},
		testComputeDomainName,
	)

	managedAC := utiltesting.MakeAdmissionCheck(string(testACName)).
		ControllerName(constants.ControllerName).
		Obj()
	managedAC2 := utiltesting.MakeAdmissionCheck(string(testACName2)).
		ControllerName(constants.ControllerName).
		Obj()
	otherAC := utiltesting.MakeAdmissionCheck(string(otherACName)).
		ControllerName("example.io/other").
		Obj()

	gpuOne := corev1.ResourceList{testGPUResourceName: resource.MustParse("1")}
	gpuZero := corev1.ResourceList{testGPUResourceName: resource.MustParse("0")}
	cpuOne := corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")}
	migOne := corev1.ResourceList{migResourceName: resource.MustParse("1")}

	gpuPodSet := utiltesting.MakePodSet(testWorkersPodSet, 2).
		Container("trainer", gpuOne, gpuOne).
		Obj()

	quotaReservedFalse := metav1.Condition{
		Type:               kueue.WorkloadQuotaReserved,
		Status:             metav1.ConditionFalse,
		Reason:             "Pending",
		LastTransitionTime: transitionTime,
	}
	evictedTrue := metav1.Condition{
		Type:               kueue.WorkloadEvicted,
		Status:             metav1.ConditionTrue,
		Reason:             "Preempted",
		LastTransitionTime: transitionTime,
	}
	finishedTrue := metav1.Condition{
		Type:               kueue.WorkloadFinished,
		Status:             metav1.ConditionTrue,
		Reason:             "Succeeded",
		LastTransitionTime: transitionTime,
	}

	pendingCheck := utiltesting.MakeAdmissionCheckState(testACName).
		LastTransitionTime(earlier).
		Obj()
	pendingCheck2 := utiltesting.MakeAdmissionCheckState(testACName2).
		LastTransitionTime(earlier).
		Obj()
	otherCheck := utiltesting.MakeAdmissionCheckState(otherACName).
		LastTransitionTime(earlier).
		Message("other controller pending").
		Obj()
	readyCheck := utiltesting.MakeAdmissionCheckState(testACName).
		State(kueue.CheckStateReady).
		LastTransitionTime(now).
		Message(`ComputeDomain "` + testComputeDomainName + `" is ready`).
		PodSetUpdates(kueue.PodSetUpdate{
			Name:        testWorkersPodSet,
			Labels:      map[string]string{constants.PodComputeDomainLabel: testComputeDomainName},
			Annotations: map[string]string{constants.PodContainersAnnotation: testTrainerContainer},
		}).
		Obj()

	baseWL := utiltesting.MakeWorkload(testWorkloadName, testWorkloadNamespace).
		UID(testWorkloadUID).
		ResourceVersion("100").
		PodSets(gpuPodSet).
		ReserveQuotaAt(utiltesting.MakeAdmission("cq").PodSet(testWorkersPodSet, 2).Obj(), earlier).
		AdmissionChecks(pendingCheck)

	baseCD := utiltesting.MakeComputeDomain(testComputeDomainName, testWorkloadNamespace).
		UID(cdUID1).
		ResourceVersion("42").
		CreationTimestamp(earlier).
		OwnerWorkload(baseWL.Obj())

	baseRCT := utiltesting.MakeResourceClaimTemplate(testComputeDomainName, testWorkloadNamespace).
		ComputeDomainUID(cdUID1).
		WorkloadTarget()

	// The Workload wrapper always sets a transition time, so clear it on the built object.
	wlWithoutQuotaReservedTime := baseWL.Clone().Obj()
	for i := range wlWithoutQuotaReservedTime.Status.Conditions {
		wlWithoutQuotaReservedTime.Status.Conditions[i].LastTransitionTime = metav1.Time{}
	}

	baseActivationKey := ComputeActivationKey(baseWL.Clone().Obj(), &pendingCheck)
	expiredCheckWL := baseWL.Clone().
		AdmissionChecks(utiltesting.MakeAdmissionCheckState(testACName).LastTransitionTime(expired).Obj()).
		Obj()
	expiredActivationKey := ComputeActivationKey(expiredCheckWL, &expiredCheckWL.Status.AdmissionChecks[0])
	laterCheckWL := baseWL.Clone().
		AdmissionChecks(utiltesting.MakeAdmissionCheckState(testACName).LastTransitionTime(now.Add(-4 * time.Second)).Obj()).
		Obj()
	laterActivationKey := ComputeActivationKey(laterCheckWL, &laterCheckWL.Status.AdmissionChecks[0])
	noQuotaTimeActivationKey := ComputeActivationKey(
		wlWithoutQuotaReservedTime,
		&wlWithoutQuotaReservedTime.Status.AdmissionChecks[0],
	)

	testCases := map[string]workloadReconcilerTestCase{
		"workload not found is ignored": {
			requestKey:           types.NamespacedName{Namespace: testWorkloadNamespace, Name: "missing"},
			wantStatusApplyCount: 0,
		},
		"workload with QuotaReserved=False is ignored": {
			workload: baseWL.Clone().
				Condition(quotaReservedFalse).
				Obj(),
			admissionChecks:      []*kueue.AdmissionCheck{managedAC},
			wantChecks:           []kueue.AdmissionCheckState{pendingCheck},
			wantStatusApplyCount: 0,
		},
		"evicted workload is ignored": {
			workload: baseWL.Clone().
				Condition(evictedTrue).
				Obj(),
			admissionChecks:      []*kueue.AdmissionCheck{managedAC},
			wantChecks:           []kueue.AdmissionCheckState{pendingCheck},
			wantStatusApplyCount: 0,
		},
		"finished workload is ignored": {
			workload: baseWL.Clone().
				Condition(finishedTrue).
				Obj(),
			admissionChecks:      []*kueue.AdmissionCheck{managedAC},
			wantChecks:           []kueue.AdmissionCheckState{pendingCheck},
			wantStatusApplyCount: 0,
		},
		"deleting workload is ignored": {
			workload: baseWL.Clone().
				Finalizers("kueue.x-k8s.io/resource-in-use").
				DeletionTimestamp(earlier).
				Obj(),
			admissionChecks:      []*kueue.AdmissionCheck{managedAC},
			wantChecks:           []kueue.AdmissionCheckState{pendingCheck},
			wantStatusApplyCount: 0,
		},
		"workload with only unrelated admission check is ignored": {
			workload: baseWL.Clone().
				AdmissionChecks(otherCheck).
				Obj(),
			admissionChecks:      []*kueue.AdmissionCheck{otherAC},
			wantChecks:           []kueue.AdmissionCheckState{otherCheck},
			wantStatusApplyCount: 0,
		},
		"workload referencing missing admission check object is ignored": {
			workload:             baseWL.Clone().Obj(),
			wantChecks:           []kueue.AdmissionCheckState{pendingCheck},
			wantStatusApplyCount: 0,
		},
		"workload with check already Ready is ignored": {
			workload: baseWL.Clone().
				AdmissionChecks(kueue.AdmissionCheckState{
					Name:               testACName,
					State:              kueue.CheckStateReady,
					LastTransitionTime: transitionTime,
					Message:            "already ready",
				}).
				Obj(),
			admissionChecks: []*kueue.AdmissionCheck{managedAC},
			wantChecks: []kueue.AdmissionCheckState{
				{
					Name:               testACName,
					State:              kueue.CheckStateReady,
					LastTransitionTime: transitionTime,
					Message:            "already ready",
				},
			},
			wantStatusApplyCount: 0,
		},
		"duplicate managed admission checks reject Pending checks with message and emit Warning event": {
			workload: baseWL.Clone().
				AdmissionChecks(pendingCheck, pendingCheck2, otherCheck).
				Obj(),
			admissionChecks: []*kueue.AdmissionCheck{managedAC, managedAC2, otherAC},
			// fake.Client lacks CRD OpenAPI listType=map metadata so SSA replaces the slice with
			// the last single-check apply entry; multi-check SSA merging is verified in envtest integration tests.
			wantChecks: []kueue.AdmissionCheckState{
				{
					Name:               testACName2,
					State:              kueue.CheckStateRejected,
					LastTransitionTime: metav1.NewTime(now),
					Message:            msgDuplicateAdmissionChecks,
				},
			},
			wantEvents: []string{
				wantDuplicateWarningEvent,
			},
			wantStatusApplyCount:  2,
			wantAppliedCheckNames: []kueue.AdmissionCheckReference{testACName, testACName2},
			wantFieldOwners:       []string{checkFieldOwner(testACName), checkFieldOwner(testACName2)},
		},
		"duplicate managed admission checks delete unactivated ComputeDomain and preserve activated ComputeDomain": {
			workload: baseWL.Clone().
				AdmissionChecks(pendingCheck, pendingCheck2).
				Obj(),
			admissionChecks: []*kueue.AdmissionCheck{managedAC, managedAC2},
			computeDomains: []*nvv1beta1.ComputeDomain{
				baseCD.Clone().Obj(),
				utiltesting.MakeComputeDomain("train-stale-cd", testWorkloadNamespace).
					UID(cdUID2).
					Activated("99").
					OwnerWorkload(baseWL.Obj()).
					Obj(),
			},
			wantChecks: []kueue.AdmissionCheckState{
				{
					Name:               testACName2,
					State:              kueue.CheckStateRejected,
					LastTransitionTime: metav1.NewTime(now),
					Message:            msgDuplicateAdmissionChecks,
				},
			},
			wantComputeDomains: []*nvv1beta1.ComputeDomain{
				utiltesting.MakeComputeDomain("train-stale-cd", testWorkloadNamespace).
					UID(cdUID2).
					Activated("99").
					OwnerWorkload(baseWL.Obj()).
					Obj(),
			},
			wantEvents: []string{
				"Normal ComputeDomainDeleted Deleted ComputeDomain " + testComputeDomainName,
				wantDuplicateWarningEvent,
			},
			wantStatusApplyCount:  2,
			wantAppliedCheckNames: []kueue.AdmissionCheckReference{testACName, testACName2},
			wantFieldOwners:       []string{checkFieldOwner(testACName), checkFieldOwner(testACName2)},
			wantCounters:          computeDomainCounters{DeletedSuccess: 1},
		},
		"duplicate managed admission checks with one already Rejected rejects only remaining Pending check": {
			workload: baseWL.Clone().
				AdmissionChecks(
					pendingCheck,
					utiltesting.MakeAdmissionCheckState(testACName2).
						State(kueue.CheckStateRejected).
						LastTransitionTime(earlier).
						Message(msgDuplicateAdmissionChecks).
						Obj(),
				).
				Obj(),
			admissionChecks: []*kueue.AdmissionCheck{managedAC, managedAC2},
			wantChecks: []kueue.AdmissionCheckState{
				{
					Name:               testACName,
					State:              kueue.CheckStateRejected,
					LastTransitionTime: metav1.NewTime(now),
					Message:            msgDuplicateAdmissionChecks,
				},
			},
			wantEvents: []string{
				wantDuplicateWarningEvent,
			},
			wantStatusApplyCount:  1,
			wantAppliedCheckNames: []kueue.AdmissionCheckReference{testACName},
			wantFieldOwners:       []string{checkFieldOwner(testACName)},
		},
		"duplicate managed admission checks already Rejected perform zero writes": {
			workload: baseWL.Clone().
				AdmissionChecks(
					utiltesting.MakeAdmissionCheckState(testACName).
						State(kueue.CheckStateRejected).
						LastTransitionTime(earlier).
						Message(msgDuplicateAdmissionChecks).
						Obj(),
					utiltesting.MakeAdmissionCheckState(testACName2).
						State(kueue.CheckStateRejected).
						LastTransitionTime(earlier).
						Message(msgDuplicateAdmissionChecks).
						Obj(),
					otherCheck,
				).
				Obj(),
			admissionChecks: []*kueue.AdmissionCheck{managedAC, managedAC2, otherAC},
			wantChecks: []kueue.AdmissionCheckState{
				{
					Name:               testACName,
					State:              kueue.CheckStateRejected,
					LastTransitionTime: transitionTime,
					Message:            msgDuplicateAdmissionChecks,
				},
				{
					Name:               testACName2,
					State:              kueue.CheckStateRejected,
					LastTransitionTime: transitionTime,
					Message:            msgDuplicateAdmissionChecks,
				},
				otherCheck,
			},
			wantStatusApplyCount: 0,
		},
		"duplicate managed admission checks stop after the Workload is deleted concurrently": {
			workload: baseWL.Clone().
				AdmissionChecks(pendingCheck, pendingCheck2, otherCheck).
				Obj(),
			admissionChecks:       []*kueue.AdmissionCheck{managedAC, managedAC2, otherAC},
			statusApplyErr:        errWorkloadNotFound,
			wantChecks:            []kueue.AdmissionCheckState{pendingCheck, pendingCheck2, otherCheck},
			wantStatusApplyCount:  1,
			wantAppliedCheckNames: []kueue.AdmissionCheckReference{testACName},
			wantFieldOwners:       []string{checkFieldOwner(testACName)},
		},
		"duplicate managed admission checks emit Warning and return conflict when second apply fails": {
			workload: baseWL.Clone().
				AdmissionChecks(pendingCheck, pendingCheck2, otherCheck).
				Obj(),
			admissionChecks: []*kueue.AdmissionCheck{managedAC, managedAC2, otherAC},
			statusApplyErrs: []error{nil, errApplyConflict},
			wantErr:         errApplyConflict,
			wantChecks: []kueue.AdmissionCheckState{
				{
					Name:               testACName,
					State:              kueue.CheckStateRejected,
					LastTransitionTime: metav1.NewTime(now),
					Message:            msgDuplicateAdmissionChecks,
				},
			},
			wantEvents: []string{
				wantDuplicateWarningEvent,
			},
			wantStatusApplyCount:  2,
			wantAppliedCheckNames: []kueue.AdmissionCheckReference{testACName, testACName2},
			wantFieldOwners:       []string{checkFieldOwner(testACName), checkFieldOwner(testACName2)},
		},
		"no matching podsets deletes unactivated ComputeDomain and marks Ready": {
			workload: baseWL.Clone().
				PodSets(
					utiltesting.MakePodSet("cpu-only", 2).
						Container("app", cpuOne, cpuOne).
						Obj(),
					utiltesting.MakePodSet("zero-gpu-qty", 2).
						Container("zero-req", gpuZero, gpuZero).
						InitContainer("zero-init", gpuZero, nil).
						Obj(),
					utiltesting.MakePodSet("zero-spec-count", 0).
						Container("trainer", gpuOne, gpuOne).
						Obj(),
					utiltesting.MakePodSet("zero-assigned-count", 3).
						Container("trainer", gpuOne, gpuOne).
						Obj(),
				).
				Admission(&kueue.Admission{
					ClusterQueue: "cq",
					PodSetAssignments: []kueue.PodSetAssignment{
						{Name: "cpu-only", Count: new(int32(2))},
						{Name: "zero-gpu-qty", Count: new(int32(2))},
						{Name: "zero-spec-count"},
						{Name: "zero-assigned-count", Count: new(int32(0))},
					},
				}).
				Obj(),
			admissionChecks: []*kueue.AdmissionCheck{managedAC},
			computeDomains:  []*nvv1beta1.ComputeDomain{baseCD.Clone().Obj()},
			wantChecks: []kueue.AdmissionCheckState{
				{
					Name:               testACName,
					State:              kueue.CheckStateReady,
					LastTransitionTime: metav1.NewTime(now),
					Message:            msgNoManagedResources,
				},
			},
			wantEvents: []string{
				"Normal ComputeDomainDeleted Deleted ComputeDomain " + testComputeDomainName,
			},
			wantStatusApplyCount: 1,
			wantCounters:         computeDomainCounters{DeletedSuccess: 1},
		},
		"no matching podsets marks Ready without ComputeDomain and reports no wait time": {
			workload: baseWL.Clone().
				PodSets(
					utiltesting.MakePodSet("cpu-only", 2).
						Container("app", cpuOne, cpuOne).
						Obj(),
				).
				Obj(),
			admissionChecks: []*kueue.AdmissionCheck{managedAC},
			wantChecks: []kueue.AdmissionCheckState{
				{
					Name:               testACName,
					State:              kueue.CheckStateReady,
					LastTransitionTime: metav1.NewTime(now),
					Message:            msgNoManagedResources,
				},
			},
			wantStatusApplyCount: 1,
		},
		"stale activated ComputeDomain blocks new creation and keeps check Pending": {
			workload:        baseWL.Clone().Obj(),
			admissionChecks: []*kueue.AdmissionCheck{managedAC},
			computeDomains: []*nvv1beta1.ComputeDomain{
				baseCD.Clone().Activated("99").Obj(),
			},
			wantResult: ctrl.Result{RequeueAfter: defaultPendingRemaining},
			wantChecks: []kueue.AdmissionCheckState{
				{
					Name:               testACName,
					State:              kueue.CheckStatePending,
					LastTransitionTime: transitionTime,
					Message:            `Waiting for stale ComputeDomain "` + testComputeDomainName + `" teardown`,
				},
			},
			wantComputeDomains: []*nvv1beta1.ComputeDomain{
				baseCD.Clone().Activated("99").Obj(),
			},
			wantStatusApplyCount: 1,
		},
		"stale activated ComputeDomain message conflict returns without error or requeue": {
			workload:        baseWL.Clone().Obj(),
			admissionChecks: []*kueue.AdmissionCheck{managedAC},
			computeDomains: []*nvv1beta1.ComputeDomain{
				baseCD.Clone().Activated("99").Obj(),
			},
			statusApplyErr:       errApplyConflict,
			wantResult:           ctrl.Result{},
			wantChecks:           []kueue.AdmissionCheckState{pendingCheck},
			wantComputeDomains:   []*nvv1beta1.ComputeDomain{baseCD.Clone().Activated("99").Obj()},
			wantStatusApplyCount: 1,
		},
		"deleting ComputeDomain activated for current admission attempt blocks new creation and keeps check Pending": {
			workload:        baseWL.Clone().Obj(),
			admissionChecks: []*kueue.AdmissionCheck{managedAC},
			computeDomains: []*nvv1beta1.ComputeDomain{
				baseCD.Clone().Activated(baseActivationKey).Finalizers(constants.DriverComputeDomainLabel).DeletionTimestamp(earlier).Obj(),
			},
			wantResult: ctrl.Result{RequeueAfter: defaultPendingRemaining},
			wantChecks: []kueue.AdmissionCheckState{
				{
					Name:               testACName,
					State:              kueue.CheckStatePending,
					LastTransitionTime: transitionTime,
					Message:            `Waiting for deleting ComputeDomain "` + testComputeDomainName + `" to finish`,
				},
			},
			wantComputeDomains: []*nvv1beta1.ComputeDomain{
				baseCD.Clone().Activated(baseActivationKey).Finalizers(constants.DriverComputeDomainLabel).DeletionTimestamp(earlier).Obj(),
			},
			wantStatusApplyCount: 1,
		},
		"deleting unactivated ComputeDomain blocks new creation and keeps check Pending": {
			workload:        baseWL.Clone().Obj(),
			admissionChecks: []*kueue.AdmissionCheck{managedAC},
			computeDomains: []*nvv1beta1.ComputeDomain{
				baseCD.Clone().Finalizers(constants.DriverComputeDomainLabel).DeletionTimestamp(earlier).Obj(),
			},
			wantResult: ctrl.Result{RequeueAfter: defaultPendingRemaining},
			wantChecks: []kueue.AdmissionCheckState{
				{
					Name:               testACName,
					State:              kueue.CheckStatePending,
					LastTransitionTime: transitionTime,
					Message:            `Waiting for deleting ComputeDomain "` + testComputeDomainName + `" to finish`,
				},
			},
			wantComputeDomains: []*nvv1beta1.ComputeDomain{
				baseCD.Clone().Finalizers(constants.DriverComputeDomainLabel).DeletionTimestamp(earlier).Obj(),
			},
			wantStatusApplyCount: 1,
		},
		"creates ComputeDomain without extra Workload status write during normal grace window": {
			workload:        baseWL.Clone().Obj(),
			admissionChecks: []*kueue.AdmissionCheck{managedAC},
			suffixes:        []string{testComputeDomainSuffix},
			wantResult:      ctrl.Result{RequeueAfter: defaultClaimTemplateTimeout},
			wantChecks:      []kueue.AdmissionCheckState{pendingCheck},
			wantComputeDomains: []*nvv1beta1.ComputeDomain{
				utiltesting.MakeComputeDomain(testComputeDomainName, testWorkloadNamespace).
					OwnerWorkload(baseWL.Obj()).
					Obj(),
			},
			wantEvents: []string{
				"Normal ComputeDomainCreated Created ComputeDomain " + testComputeDomainName,
			},
			wantStatusApplyCount:   0,
			wantAPIReaderGetCount:  new(1),
			wantAPIReaderListCount: new(1),
			wantCounters:           computeDomainCounters{CreatedSuccess: 1},
		},
		"ComputeDomain create error is returned with Warning event and error count": {
			workload:        baseWL.Clone().Obj(),
			admissionChecks: []*kueue.AdmissionCheck{managedAC},
			suffixes:        []string{testComputeDomainSuffix},
			cdCreateErr:     errCreateFailed,
			wantErr:         errCreateFailed,
			wantChecks:      []kueue.AdmissionCheckState{pendingCheck},
			wantEvents: []string{
				`Warning ComputeDomainCreateFailed Failed to create ComputeDomain: creating ComputeDomain "` +
					testComputeDomainName + `": computedomain create failed`,
			},
			wantStatusApplyCount:   0,
			wantAPIReaderGetCount:  new(1),
			wantAPIReaderListCount: new(1),
			wantCounters:           computeDomainCounters{CreatedError: 1},
		},
		"creates ComputeDomain and replaces a stale message": {
			workload: baseWL.Clone().
				AdmissionChecks(kueue.AdmissionCheckState{
					Name:               testACName,
					State:              kueue.CheckStatePending,
					LastTransitionTime: transitionTime,
					Message:            staleWaitingMessage,
				}).
				Obj(),
			admissionChecks: []*kueue.AdmissionCheck{managedAC},
			suffixes:        []string{"new99"},
			wantResult:      ctrl.Result{RequeueAfter: defaultClaimTemplateTimeout},
			wantChecks: []kueue.AdmissionCheckState{
				{
					Name:               testACName,
					State:              kueue.CheckStatePending,
					LastTransitionTime: transitionTime,
					Message:            `Waiting for ResourceClaimTemplate "train-new99"`,
				},
			},
			wantComputeDomains: []*nvv1beta1.ComputeDomain{
				utiltesting.MakeComputeDomain("train-new99", testWorkloadNamespace).OwnerWorkload(baseWL.Obj()).Obj(),
			},
			wantEvents: []string{
				"Normal ComputeDomainCreated Created ComputeDomain train-new99",
			},
			wantStatusApplyCount:   1,
			wantAPIReaderListCount: new(1),
			wantCounters:           computeDomainCounters{CreatedSuccess: 1},
		},
		"ComputeDomain that the cache does not show yet blocks a second creation": {
			workload:                    baseWL.Clone().Obj(),
			admissionChecks:             []*kueue.AdmissionCheck{managedAC},
			apiReaderOnlyComputeDomains: []*nvv1beta1.ComputeDomain{baseCD.Clone().Obj()},
			wantResult:                  ctrl.Result{RequeueAfter: defaultClaimTemplateTimeout},
			wantChecks:                  []kueue.AdmissionCheckState{pendingCheck},
			wantStatusApplyCount:        0,
			wantAPIReaderGetCount:       new(0),
			wantAPIReaderListCount:      new(1),
		},
		"uncached ComputeDomain list error is returned": {
			workload:               baseWL.Clone().Obj(),
			admissionChecks:        []*kueue.AdmissionCheck{managedAC},
			apiReaderListErr:       errCDListFailed,
			wantErr:                errCDListFailed,
			wantChecks:             []kueue.AdmissionCheckState{pendingCheck},
			wantStatusApplyCount:   0,
			wantAPIReaderGetCount:  new(0),
			wantAPIReaderListCount: new(1),
		},
		"retries candidate suffixes on uncached ResourceClaimTemplate and ComputeDomain collisions": {
			workload:        baseWL.Clone().Obj(),
			admissionChecks: []*kueue.AdmissionCheck{managedAC},
			apiReaderOnlyTemplates: []*resourcev1.ResourceClaimTemplate{
				utiltesting.MakeResourceClaimTemplate("train-aaaa1", testWorkloadNamespace).Obj(),
			},
			computeDomains: []*nvv1beta1.ComputeDomain{
				utiltesting.MakeComputeDomain("train-bbbb2", testWorkloadNamespace).WorkloadUID("other-wl-uid").Obj(),
			},
			suffixes:   []string{"aaaa1", "bbbb2", "cccc3"},
			wantResult: ctrl.Result{RequeueAfter: defaultClaimTemplateTimeout},
			wantChecks: []kueue.AdmissionCheckState{pendingCheck},
			wantComputeDomains: []*nvv1beta1.ComputeDomain{
				utiltesting.MakeComputeDomain("train-bbbb2", testWorkloadNamespace).WorkloadUID("other-wl-uid").Obj(),
				utiltesting.MakeComputeDomain("train-cccc3", testWorkloadNamespace).OwnerWorkload(baseWL.Obj()).Obj(),
			},
			wantEvents: []string{
				"Normal ComputeDomainCreated Created ComputeDomain train-cccc3",
			},
			wantStatusApplyCount:  0,
			wantAPIReaderGetCount: new(3),
			wantCounters:          computeDomainCounters{CreatedSuccess: 1},
		},
		"exhausting all candidate suffixes returns collision error": {
			workload:        baseWL.Clone().Obj(),
			admissionChecks: []*kueue.AdmissionCheck{managedAC},
			apiReaderOnlyTemplates: []*resourcev1.ResourceClaimTemplate{
				utiltesting.MakeResourceClaimTemplate(testWorkloadName+"-"+collidingSuffix, testWorkloadNamespace).Obj(),
			},
			suffixes:   []string{collidingSuffix, collidingSuffix, collidingSuffix, collidingSuffix, collidingSuffix},
			wantErr:    errComputeDomainNameCollision,
			wantChecks: []kueue.AdmissionCheckState{pendingCheck},
			wantEvents: []string{
				"Warning ComputeDomainCreateFailed Failed to create ComputeDomain: " +
					"failed to allocate unique ComputeDomain name after 5 attempts",
			},
			wantStatusApplyCount:  0,
			wantAPIReaderGetCount: new(maxCreateAttempts),
			wantCounters:          computeDomainCounters{CreatedError: 1},
		},
		"existing unactivated ComputeDomain before claim template timeout skips status write and uncached APIReader get": {
			workload:               baseWL.Clone().Obj(),
			admissionChecks:        []*kueue.AdmissionCheck{managedAC},
			computeDomains:         []*nvv1beta1.ComputeDomain{baseCD.Clone().Obj()},
			wantResult:             ctrl.Result{RequeueAfter: 20 * time.Second},
			wantChecks:             []kueue.AdmissionCheckState{pendingCheck},
			wantComputeDomains:     []*nvv1beta1.ComputeDomain{baseCD.Clone().Obj()},
			wantStatusApplyCount:   0,
			wantAPIReaderGetCount:  new(0),
			wantAPIReaderListCount: new(0),
		},
		"missing ResourceClaimTemplate after claim template timeout keeps the fallback timer on status conflict": {
			workload:        baseWL.Clone().Obj(),
			admissionChecks: []*kueue.AdmissionCheck{managedAC},
			computeDomains: []*nvv1beta1.ComputeDomain{
				baseCD.Clone().CreationTimestamp(expired).Obj(),
			},
			statusApplyErr:        errApplyConflict,
			wantResult:            ctrl.Result{RequeueAfter: defaultClaimTemplateTimeout},
			wantChecks:            []kueue.AdmissionCheckState{pendingCheck},
			wantComputeDomains:    []*nvv1beta1.ComputeDomain{baseCD.Clone().CreationTimestamp(expired).Obj()},
			wantStatusApplyCount:  1,
			wantAPIReaderGetCount: new(1),
		},
		"missing ResourceClaimTemplate after claim template timeout sets timeout message and emits Warning event": {
			workload:        baseWL.Clone().Obj(),
			admissionChecks: []*kueue.AdmissionCheck{managedAC},
			computeDomains: []*nvv1beta1.ComputeDomain{
				baseCD.Clone().CreationTimestamp(expired).Obj(),
			},
			wantResult: ctrl.Result{RequeueAfter: defaultClaimTemplateTimeout},
			wantChecks: []kueue.AdmissionCheckState{
				{
					Name:               testACName,
					State:              kueue.CheckStatePending,
					LastTransitionTime: transitionTime,
					Message:            `ResourceClaimTemplate "` + testComputeDomainName + `" for ComputeDomain "` + testComputeDomainName + `" has not been created yet`,
				},
			},
			wantComputeDomains: []*nvv1beta1.ComputeDomain{
				baseCD.Clone().CreationTimestamp(expired).Obj(),
			},
			wantEvents: []string{
				`Warning ClaimTemplateNotReady ResourceClaimTemplate "` + testComputeDomainName + `" for ComputeDomain "` + testComputeDomainName + `" has not been created yet`,
			},
			wantStatusApplyCount:  1,
			wantAPIReaderGetCount: new(1),
		},
		"missing ResourceClaimTemplate after claim template timeout with message already set performs zero writes and events": {
			workload: baseWL.Clone().
				AdmissionChecks(kueue.AdmissionCheckState{
					Name:               testACName,
					State:              kueue.CheckStatePending,
					LastTransitionTime: transitionTime,
					Message:            `ResourceClaimTemplate "` + testComputeDomainName + `" for ComputeDomain "` + testComputeDomainName + `" has not been created yet`,
				}).
				Obj(),
			admissionChecks: []*kueue.AdmissionCheck{managedAC},
			computeDomains: []*nvv1beta1.ComputeDomain{
				baseCD.Clone().CreationTimestamp(expired).Obj(),
			},
			wantResult: ctrl.Result{RequeueAfter: defaultClaimTemplateTimeout},
			wantChecks: []kueue.AdmissionCheckState{
				{
					Name:               testACName,
					State:              kueue.CheckStatePending,
					LastTransitionTime: transitionTime,
					Message:            `ResourceClaimTemplate "` + testComputeDomainName + `" for ComputeDomain "` + testComputeDomainName + `" has not been created yet`,
				},
			},
			wantComputeDomains: []*nvv1beta1.ComputeDomain{
				baseCD.Clone().CreationTimestamp(expired).Obj(),
			},
			wantStatusApplyCount:  0,
			wantAPIReaderGetCount: new(1),
		},
		"missing ResourceClaimTemplate after claim template timeout skips the event when the Workload is deleted concurrently": {
			workload:        baseWL.Clone().Obj(),
			admissionChecks: []*kueue.AdmissionCheck{managedAC},
			computeDomains: []*nvv1beta1.ComputeDomain{
				baseCD.Clone().CreationTimestamp(expired).Obj(),
			},
			statusApplyErr: errWorkloadNotFound,
			wantResult:     ctrl.Result{RequeueAfter: defaultClaimTemplateTimeout},
			wantChecks:     []kueue.AdmissionCheckState{pendingCheck},
			wantComputeDomains: []*nvv1beta1.ComputeDomain{
				baseCD.Clone().CreationTimestamp(expired).Obj(),
			},
			wantStatusApplyCount:  1,
			wantAPIReaderGetCount: new(1),
		},
		"cache-lag duplicate unactivated ComputeDomains keeps oldest and deletes extras": {
			workload:        baseWL.Clone().Obj(),
			admissionChecks: []*kueue.AdmissionCheck{managedAC},
			computeDomains: []*nvv1beta1.ComputeDomain{
				utiltesting.MakeComputeDomain("train-newer", testWorkloadNamespace).
					UID(cdUID2).
					CreationTimestamp(earlier.Add(2 * time.Second)).
					OwnerWorkload(baseWL.Obj()).
					Obj(),
				baseCD.Clone().Obj(),
			},
			claimTemplates: []*resourcev1.ResourceClaimTemplate{baseRCT.Clone().Obj()},
			wantChecks:     []kueue.AdmissionCheckState{readyCheck},
			wantComputeDomains: []*nvv1beta1.ComputeDomain{
				baseCD.Clone().Activated(baseActivationKey).Obj(),
			},
			wantEvents: []string{
				"Normal ComputeDomainDeleted Deleted ComputeDomain train-newer",
			},
			wantStatusApplyCount:  1,
			wantAPIReaderGetCount: new(0),
			wantCDPatchHasRV:      true,
			wantCounters:          computeDomainCounters{DeletedSuccess: 1},
			wantWaitTimeCount:     1,
			wantWaitTimeSum:       10,
		},
		"duplicate ComputeDomain delete error is returned with Warning event and error count": {
			workload:        baseWL.Clone().Obj(),
			admissionChecks: []*kueue.AdmissionCheck{managedAC},
			computeDomains: []*nvv1beta1.ComputeDomain{
				utiltesting.MakeComputeDomain("train-newer", testWorkloadNamespace).
					UID(cdUID2).
					CreationTimestamp(earlier.Add(2 * time.Second)).
					OwnerWorkload(baseWL.Obj()).
					Obj(),
				baseCD.Clone().Obj(),
			},
			claimTemplates: []*resourcev1.ResourceClaimTemplate{baseRCT.Clone().Obj()},
			cdDeleteErr:    errDeleteFailed,
			wantErr:        errDeleteFailed,
			wantChecks:     []kueue.AdmissionCheckState{pendingCheck},
			wantComputeDomains: []*nvv1beta1.ComputeDomain{
				utiltesting.MakeComputeDomain("train-newer", testWorkloadNamespace).
					UID(cdUID2).
					CreationTimestamp(earlier.Add(2 * time.Second)).
					OwnerWorkload(baseWL.Obj()).
					Obj(),
				baseCD.Clone().Obj(),
			},
			wantEvents: []string{
				"Warning ComputeDomainDeleteFailed Failed to delete ComputeDomain train-newer: computedomain delete failed",
			},
			wantStatusApplyCount: 0,
			wantCounters:         computeDomainCounters{DeletedError: 1},
		},
		"duplicate ComputeDomain deleted concurrently counts nothing and emits no event": {
			workload:        baseWL.Clone().Obj(),
			admissionChecks: []*kueue.AdmissionCheck{managedAC},
			computeDomains: []*nvv1beta1.ComputeDomain{
				utiltesting.MakeComputeDomain("train-newer", testWorkloadNamespace).
					UID(cdUID2).
					CreationTimestamp(earlier.Add(2 * time.Second)).
					OwnerWorkload(baseWL.Obj()).
					Obj(),
				baseCD.Clone().Obj(),
			},
			cdDeleteErr: errCDNotFound,
			wantResult:  ctrl.Result{RequeueAfter: 20 * time.Second},
			wantChecks:  []kueue.AdmissionCheckState{pendingCheck},
			wantComputeDomains: []*nvv1beta1.ComputeDomain{
				utiltesting.MakeComputeDomain("train-newer", testWorkloadNamespace).
					UID(cdUID2).
					CreationTimestamp(earlier.Add(2 * time.Second)).
					OwnerWorkload(baseWL.Obj()).
					Obj(),
				baseCD.Clone().Obj(),
			},
			wantStatusApplyCount: 0,
		},
		"post-create ResourceClaimTemplate with different ComputeDomain UID deletes unactivated ComputeDomain": {
			workload:        baseWL.Clone().Obj(),
			admissionChecks: []*kueue.AdmissionCheck{managedAC},
			computeDomains:  []*nvv1beta1.ComputeDomain{baseCD.Clone().Obj()},
			claimTemplates: []*resourcev1.ResourceClaimTemplate{
				utiltesting.MakeResourceClaimTemplate(testComputeDomainName, testWorkloadNamespace).
					ComputeDomainUID("some-other-cd-uid").
					WorkloadTarget().
					Obj(),
			},
			wantResult:         ctrl.Result{},
			wantChecks:         []kueue.AdmissionCheckState{pendingCheck},
			wantComputeDomains: nil,
			wantEvents: []string{
				"Normal ComputeDomainDeleted Deleted ComputeDomain " + testComputeDomainName,
			},
			wantStatusApplyCount:   0,
			wantAPIReaderListCount: new(0),
			wantCounters:           computeDomainCounters{DeletedSuccess: 1},
		},
		"post-create unlabeled user ResourceClaimTemplate after grace window deletes unactivated ComputeDomain": {
			workload: baseWL.Clone().
				AdmissionChecks(kueue.AdmissionCheckState{
					Name:               testACName,
					State:              kueue.CheckStatePending,
					LastTransitionTime: transitionTime,
					Message:            `ResourceClaimTemplate "` + testComputeDomainName + `" for ComputeDomain "` + testComputeDomainName + `" has not been created yet`,
				}).
				Obj(),
			admissionChecks: []*kueue.AdmissionCheck{managedAC},
			computeDomains:  []*nvv1beta1.ComputeDomain{baseCD.Clone().CreationTimestamp(expired).Obj()},
			apiReaderOnlyTemplates: []*resourcev1.ResourceClaimTemplate{
				utiltesting.MakeResourceClaimTemplate(testComputeDomainName, testWorkloadNamespace).Obj(),
			},
			wantResult: ctrl.Result{},
			wantChecks: []kueue.AdmissionCheckState{
				{
					Name:               testACName,
					State:              kueue.CheckStatePending,
					LastTransitionTime: transitionTime,
					Message:            `ResourceClaimTemplate "` + testComputeDomainName + `" for ComputeDomain "` + testComputeDomainName + `" has not been created yet`,
				},
			},
			wantComputeDomains: nil,
			wantEvents: []string{
				"Normal ComputeDomainDeleted Deleted ComputeDomain " + testComputeDomainName,
			},
			wantStatusApplyCount:   0,
			wantAPIReaderListCount: new(0),
			wantCounters:           computeDomainCounters{DeletedSuccess: 1},
		},
		"deleting ResourceClaimTemplate with matching UID deletes unactivated ComputeDomain": {
			workload: baseWL.Clone().
				AdmissionChecks(kueue.AdmissionCheckState{
					Name:               testACName,
					State:              kueue.CheckStatePending,
					LastTransitionTime: transitionTime,
					Message:            staleWaitingMessage,
				}).
				Obj(),
			admissionChecks: []*kueue.AdmissionCheck{managedAC},
			computeDomains:  []*nvv1beta1.ComputeDomain{baseCD.Clone().Obj()},
			claimTemplates: []*resourcev1.ResourceClaimTemplate{
				baseRCT.Clone().Finalizers(constants.DriverComputeDomainLabel).DeletionTimestamp(earlier).Obj(),
			},
			wantResult: ctrl.Result{},
			wantChecks: []kueue.AdmissionCheckState{
				{
					Name:               testACName,
					State:              kueue.CheckStatePending,
					LastTransitionTime: transitionTime,
					Message:            staleWaitingMessage,
				},
			},
			wantComputeDomains: nil,
			wantEvents: []string{
				"Normal ComputeDomainDeleted Deleted ComputeDomain " + testComputeDomainName,
			},
			wantStatusApplyCount:   0,
			wantAPIReaderListCount: new(0),
			wantCounters:           computeDomainCounters{DeletedSuccess: 1},
		},
		"managed admission check with parameters keeps check Pending and deletes unactivated ComputeDomain": {
			workload: baseWL.Clone().Obj(),
			admissionChecks: []*kueue.AdmissionCheck{
				utiltesting.MakeAdmissionCheck(string(testACName)).
					ControllerName(constants.ControllerName).
					Parameters("example.io", "Config", "unsupported").
					Obj(),
			},
			computeDomains: []*nvv1beta1.ComputeDomain{baseCD.Clone().Obj()},
			wantResult:     ctrl.Result{RequeueAfter: defaultPendingRemaining},
			wantChecks: []kueue.AdmissionCheckState{
				{
					Name:               testACName,
					State:              kueue.CheckStatePending,
					LastTransitionTime: transitionTime,
					Message:            conditionMessageParametersNotSupported,
				},
			},
			wantEvents: []string{
				"Normal ComputeDomainDeleted Deleted ComputeDomain " + testComputeDomainName,
			},
			wantStatusApplyCount: 1,
			wantCounters:         computeDomainCounters{DeletedSuccess: 1},
		},
		"activates ComputeDomain with optimistic lock before marking check Ready": {
			workload: baseWL.Clone().
				PodSets(
					utiltesting.MakePodSet(testWorkersPodSet, 2).
						InitContainer("gpu-init", nil, gpuOne).
						InitContainer("cpu-init", cpuOne, cpuOne).
						Container("trainer", gpuOne, nil).
						Container("zero-gpu", gpuZero, gpuZero).
						Container("sidecar", cpuOne, nil).
						Obj(),
					utiltesting.MakePodSet("coordinator", 1).
						Container("coord", cpuOne, cpuOne).
						Obj(),
					utiltesting.MakePodSet("mig-workers", 0).
						Container("mig-runner", migOne, nil).
						Obj(),
					utiltesting.MakePodSet("scaled-down", 2).
						Container("unused", gpuOne, gpuOne).
						Obj(),
				).
				Admission(&kueue.Admission{
					ClusterQueue: "cq",
					PodSetAssignments: []kueue.PodSetAssignment{
						{Name: testWorkersPodSet},
						{Name: "coordinator", Count: new(int32(1))},
						{Name: "mig-workers", Count: new(int32(2))},
						{Name: "scaled-down", Count: new(int32(0))},
					},
				}).
				AdmissionChecks(pendingCheck, otherCheck).
				Obj(),
			admissionChecks:  []*kueue.AdmissionCheck{managedAC, otherAC},
			computeDomains:   []*nvv1beta1.ComputeDomain{baseCD.Clone().Obj()},
			claimTemplates:   []*resourcev1.ResourceClaimTemplate{baseRCT.Clone().Obj()},
			managedResources: sets.New(testGPUResourceName, migResourceName),
			wantChecks: []kueue.AdmissionCheckState{
				{
					Name:               testACName,
					State:              kueue.CheckStateReady,
					LastTransitionTime: metav1.NewTime(now),
					Message:            `ComputeDomain "` + testComputeDomainName + `" is ready`,
					PodSetUpdates: []kueue.PodSetUpdate{
						{
							Name:        testWorkersPodSet,
							Labels:      map[string]string{constants.PodComputeDomainLabel: testComputeDomainName},
							Annotations: map[string]string{constants.PodContainersAnnotation: "gpu-init,trainer"},
						},
						{
							Name:        "mig-workers",
							Labels:      map[string]string{constants.PodComputeDomainLabel: testComputeDomainName},
							Annotations: map[string]string{constants.PodContainersAnnotation: "mig-runner"},
						},
					},
				},
			},
			wantComputeDomains: []*nvv1beta1.ComputeDomain{
				baseCD.Clone().Activated(baseActivationKey).Obj(),
			},
			wantWriteOrder:         []string{testWriteOpPatchCD, testWriteOpApplyStatus},
			wantStatusApplyCount:   1,
			wantAPIReaderGetCount:  new(0),
			wantAPIReaderListCount: new(0),
			wantCDPatchHasRV:       true,
			wantAppliedCheckNames:  []kueue.AdmissionCheckReference{testACName},
			wantWaitTimeCount:      1,
			wantWaitTimeSum:        10,
		},
		"ComputeDomain already activated for current admission attempt resumes markCheckReady without re-patching": {
			workload:        baseWL.Clone().Obj(),
			admissionChecks: []*kueue.AdmissionCheck{managedAC},
			computeDomains: []*nvv1beta1.ComputeDomain{
				baseCD.Clone().Activated(baseActivationKey).Obj(),
			},
			claimTemplates: []*resourcev1.ResourceClaimTemplate{baseRCT.Clone().Obj()},
			wantChecks:     []kueue.AdmissionCheckState{readyCheck},
			wantComputeDomains: []*nvv1beta1.ComputeDomain{
				baseCD.Clone().Activated(baseActivationKey).Obj(),
			},
			wantWriteOrder:        []string{testWriteOpApplyStatus},
			wantStatusApplyCount:  1,
			wantAPIReaderGetCount: new(0),
			wantAppliedCheckNames: []kueue.AdmissionCheckReference{testACName},
			wantWaitTimeCount:     1,
			wantWaitTimeSum:       10,
		},
		"ComputeDomain already activated resumes markCheckReady after benign Workload RV bump and other check update": {
			workload: baseWL.Clone().
				ResourceVersion("105").
				Condition(metav1.Condition{
					Type:               kueue.WorkloadPodsReady,
					Status:             metav1.ConditionTrue,
					Reason:             kueue.WorkloadPodsReady,
					LastTransitionTime: metav1.NewTime(now),
				}).
				AdmissionChecks(
					pendingCheck,
					utiltesting.MakeAdmissionCheckState(otherACName).
						State(kueue.CheckStateReady).
						LastTransitionTime(now).
						Message("other ready").
						Obj(),
				).
				Obj(),
			admissionChecks: []*kueue.AdmissionCheck{managedAC, otherAC},
			computeDomains: []*nvv1beta1.ComputeDomain{
				baseCD.Clone().Activated(baseActivationKey).Obj(),
			},
			claimTemplates: []*resourcev1.ResourceClaimTemplate{baseRCT.Clone().Obj()},
			wantChecks:     []kueue.AdmissionCheckState{readyCheck},
			wantComputeDomains: []*nvv1beta1.ComputeDomain{
				baseCD.Clone().Activated(baseActivationKey).Obj(),
			},
			wantWriteOrder:        []string{testWriteOpApplyStatus},
			wantStatusApplyCount:  1,
			wantAPIReaderGetCount: new(0),
			wantAppliedCheckNames: []kueue.AdmissionCheckReference{testACName},
			wantWaitTimeCount:     1,
			wantWaitTimeSum:       10,
		},
		"same-second eviction and re-admission marks ComputeDomain stale and blocks creation": {
			workload: baseWL.Clone().
				SchedulingStatsEviction(kueue.WorkloadEvictedByPreemption, "", 1).
				Obj(),
			admissionChecks: []*kueue.AdmissionCheck{managedAC},
			computeDomains: []*nvv1beta1.ComputeDomain{
				baseCD.Clone().Activated(baseActivationKey).Obj(),
			},
			wantResult: ctrl.Result{RequeueAfter: defaultPendingRemaining},
			wantChecks: []kueue.AdmissionCheckState{
				{
					Name:               testACName,
					State:              kueue.CheckStatePending,
					LastTransitionTime: transitionTime,
					Message:            `Waiting for stale ComputeDomain "` + testComputeDomainName + `" teardown`,
				},
			},
			wantComputeDomains: []*nvv1beta1.ComputeDomain{
				baseCD.Clone().Activated(baseActivationKey).Obj(),
			},
			wantStatusApplyCount: 1,
		},
		"wait time starts at quota reservation when the check became Pending earlier": {
			workload:        expiredCheckWL,
			admissionChecks: []*kueue.AdmissionCheck{managedAC},
			computeDomains:  []*nvv1beta1.ComputeDomain{baseCD.Clone().Obj()},
			claimTemplates:  []*resourcev1.ResourceClaimTemplate{baseRCT.Clone().Obj()},
			wantChecks:      []kueue.AdmissionCheckState{readyCheck},
			wantComputeDomains: []*nvv1beta1.ComputeDomain{
				baseCD.Clone().Activated(expiredActivationKey).Obj(),
			},
			wantStatusApplyCount: 1,
			wantWaitTimeCount:    1,
			wantWaitTimeSum:      10,
		},
		"wait time starts at the check transition when the check became Pending after quota reservation": {
			workload:        laterCheckWL,
			admissionChecks: []*kueue.AdmissionCheck{managedAC},
			computeDomains:  []*nvv1beta1.ComputeDomain{baseCD.Clone().Obj()},
			claimTemplates:  []*resourcev1.ResourceClaimTemplate{baseRCT.Clone().Obj()},
			wantChecks:      []kueue.AdmissionCheckState{readyCheck},
			wantComputeDomains: []*nvv1beta1.ComputeDomain{
				baseCD.Clone().Activated(laterActivationKey).Obj(),
			},
			wantStatusApplyCount: 1,
			wantWaitTimeCount:    1,
			wantWaitTimeSum:      4,
		},
		"wait time is not reported when the QuotaReserved condition has no transition time": {
			workload:        wlWithoutQuotaReservedTime,
			admissionChecks: []*kueue.AdmissionCheck{managedAC},
			computeDomains:  []*nvv1beta1.ComputeDomain{baseCD.Clone().Obj()},
			claimTemplates:  []*resourcev1.ResourceClaimTemplate{baseRCT.Clone().Obj()},
			wantChecks:      []kueue.AdmissionCheckState{readyCheck},
			wantComputeDomains: []*nvv1beta1.ComputeDomain{
				baseCD.Clone().Activated(noQuotaTimeActivationKey).Obj(),
			},
			wantStatusApplyCount: 1,
		},
		"ComputeDomain activation patch error skips Workload status apply": {
			workload:             baseWL.Clone().Obj(),
			admissionChecks:      []*kueue.AdmissionCheck{managedAC},
			computeDomains:       []*nvv1beta1.ComputeDomain{baseCD.Clone().Obj()},
			claimTemplates:       []*resourcev1.ResourceClaimTemplate{baseRCT.Clone().Obj()},
			cdPatchErr:           errPatchFailed,
			wantErr:              errPatchFailed,
			wantChecks:           []kueue.AdmissionCheckState{pendingCheck},
			wantComputeDomains:   []*nvv1beta1.ComputeDomain{baseCD.Clone().Obj()},
			wantWriteOrder:       []string{testWriteOpPatchCD},
			wantStatusApplyCount: 0,
			wantCDPatchHasRV:     true,
		},
		"ComputeDomain deleted concurrently during activation skips Workload status apply without error": {
			workload:             baseWL.Clone().Obj(),
			admissionChecks:      []*kueue.AdmissionCheck{managedAC},
			computeDomains:       []*nvv1beta1.ComputeDomain{baseCD.Clone().Obj()},
			claimTemplates:       []*resourcev1.ResourceClaimTemplate{baseRCT.Clone().Obj()},
			cdPatchErr:           errCDNotFound,
			wantChecks:           []kueue.AdmissionCheckState{pendingCheck},
			wantComputeDomains:   []*nvv1beta1.ComputeDomain{baseCD.Clone().Obj()},
			wantWriteOrder:       []string{testWriteOpPatchCD},
			wantStatusApplyCount: 0,
			wantCDPatchHasRV:     true,
		},
		"Workload status apply conflict is returned on crash resume without re-stamping": {
			workload:        baseWL.Clone().Obj(),
			admissionChecks: []*kueue.AdmissionCheck{managedAC},
			computeDomains: []*nvv1beta1.ComputeDomain{
				baseCD.Clone().Activated(baseActivationKey).Obj(),
			},
			claimTemplates: []*resourcev1.ResourceClaimTemplate{baseRCT.Clone().Obj()},
			statusApplyErr: errApplyConflict,
			wantErr:        errApplyConflict,
			wantChecks:     []kueue.AdmissionCheckState{pendingCheck},
			wantComputeDomains: []*nvv1beta1.ComputeDomain{
				baseCD.Clone().Activated(baseActivationKey).Obj(),
			},
			wantWriteOrder:        []string{testWriteOpApplyStatus},
			wantStatusApplyCount:  1,
			wantAPIReaderGetCount: new(0),
		},
		"Workload status apply conflict is returned after activation": {
			workload:        baseWL.Clone().Obj(),
			admissionChecks: []*kueue.AdmissionCheck{managedAC},
			computeDomains:  []*nvv1beta1.ComputeDomain{baseCD.Clone().Obj()},
			claimTemplates:  []*resourcev1.ResourceClaimTemplate{baseRCT.Clone().Obj()},
			statusApplyErr:  errApplyConflict,
			wantErr:         errApplyConflict,
			wantChecks:      []kueue.AdmissionCheckState{pendingCheck},
			wantComputeDomains: []*nvv1beta1.ComputeDomain{
				baseCD.Clone().Activated(baseActivationKey).Obj(),
			},
			wantWriteOrder:         []string{testWriteOpPatchCD, testWriteOpApplyStatus},
			wantStatusApplyCount:   1,
			wantAPIReaderListCount: new(0),
			wantCDPatchHasRV:       true,
		},
		"Workload deleted concurrently during status apply is ignored": {
			workload:        baseWL.Clone().Obj(),
			admissionChecks: []*kueue.AdmissionCheck{managedAC},
			computeDomains:  []*nvv1beta1.ComputeDomain{baseCD.Clone().Obj()},
			claimTemplates:  []*resourcev1.ResourceClaimTemplate{baseRCT.Clone().Obj()},
			statusApplyErr:  errWorkloadNotFound,
			wantChecks:      []kueue.AdmissionCheckState{pendingCheck},
			wantComputeDomains: []*nvv1beta1.ComputeDomain{
				baseCD.Clone().Activated(baseActivationKey).Obj(),
			},
			wantWriteOrder:         []string{testWriteOpPatchCD, testWriteOpApplyStatus},
			wantStatusApplyCount:   1,
			wantAPIReaderListCount: new(0),
			wantCDPatchHasRV:       true,
		},
		"missing ResourceClaimTemplate after pending timeout deletes unactivated ComputeDomain and marks Retry": {
			workload: baseWL.Clone().
				RemoveCondition(kueue.WorkloadQuotaReserved).
				ReserveQuotaAt(utiltesting.MakeAdmission("cq").PodSet(testWorkersPodSet, 2).Obj(), pendingTimedOut).
				AdmissionChecks(utiltesting.MakeAdmissionCheckState(testACName).LastTransitionTime(pendingTimedOut).Obj()).
				Obj(),
			admissionChecks: []*kueue.AdmissionCheck{managedAC},
			computeDomains:  []*nvv1beta1.ComputeDomain{baseCD.Clone().CreationTimestamp(expired).Obj()},
			wantChecks: []kueue.AdmissionCheckState{
				{
					Name:                testACName,
					State:               kueue.CheckStateRetry,
					LastTransitionTime:  metav1.NewTime(now),
					Message:             "Timed out after 10m0s: " + claimTemplateNotReadyMessage(testComputeDomainName),
					RequeueAfterSeconds: new(retryBackoffBaseSeconds),
				},
			},
			wantEvents: []string{
				"Normal ComputeDomainDeleted Deleted ComputeDomain " + testComputeDomainName,
				"Warning AdmissionCheckPendingTimeout Timed out after 10m0s: " + claimTemplateNotReadyMessage(testComputeDomainName),
			},
			wantStatusApplyCount:  1,
			wantAPIReaderGetCount: new(1),
			wantCounters:          computeDomainCounters{DeletedSuccess: 1},
		},
		"missing ResourceClaimTemplate before claim template timeout still retries when pending timeout elapsed": {
			workload: baseWL.Clone().
				RemoveCondition(kueue.WorkloadQuotaReserved).
				ReserveQuotaAt(utiltesting.MakeAdmission("cq").PodSet(testWorkersPodSet, 2).Obj(), pendingTimedOut).
				AdmissionChecks(utiltesting.MakeAdmissionCheckState(testACName).LastTransitionTime(pendingTimedOut).Obj()).
				Obj(),
			admissionChecks: []*kueue.AdmissionCheck{managedAC},
			computeDomains:  []*nvv1beta1.ComputeDomain{baseCD.Clone().Obj()},
			wantChecks: []kueue.AdmissionCheckState{
				{
					Name:                testACName,
					State:               kueue.CheckStateRetry,
					LastTransitionTime:  metav1.NewTime(now),
					Message:             "Timed out after 10m0s: " + claimTemplateNotReadyMessage(testComputeDomainName),
					RequeueAfterSeconds: new(retryBackoffBaseSeconds),
				},
			},
			wantEvents: []string{
				"Normal ComputeDomainDeleted Deleted ComputeDomain " + testComputeDomainName,
				"Warning AdmissionCheckPendingTimeout Timed out after 10m0s: " + claimTemplateNotReadyMessage(testComputeDomainName),
			},
			wantStatusApplyCount:  1,
			wantAPIReaderGetCount: new(0),
			wantCounters:          computeDomainCounters{DeletedSuccess: 1},
		},
		"missing ResourceClaimTemplate clamps requeue to remaining pending timeout": {
			workload: baseWL.Clone().
				RemoveCondition(kueue.WorkloadQuotaReserved).
				ReserveQuotaAt(utiltesting.MakeAdmission("cq").PodSet(testWorkersPodSet, 2).Obj(), pendingNearExpiry).
				AdmissionChecks(utiltesting.MakeAdmissionCheckState(testACName).LastTransitionTime(pendingNearExpiry).Obj()).
				Obj(),
			admissionChecks: []*kueue.AdmissionCheck{managedAC},
			computeDomains:  []*nvv1beta1.ComputeDomain{baseCD.Clone().CreationTimestamp(expired).Obj()},
			wantResult:      ctrl.Result{RequeueAfter: 5 * time.Second},
			wantChecks: []kueue.AdmissionCheckState{
				{
					Name:               testACName,
					State:              kueue.CheckStatePending,
					LastTransitionTime: metav1.NewTime(pendingNearExpiry),
					Message:            claimTemplateNotReadyMessage(testComputeDomainName),
				},
			},
			wantComputeDomains: []*nvv1beta1.ComputeDomain{baseCD.Clone().CreationTimestamp(expired).Obj()},
			wantEvents: []string{
				"Warning ClaimTemplateNotReady " + claimTemplateNotReadyMessage(testComputeDomainName),
			},
			wantStatusApplyCount:  1,
			wantAPIReaderGetCount: new(1),
		},
		"missing ResourceClaimTemplate delete error on pending timeout keeps check Pending": {
			workload: baseWL.Clone().
				RemoveCondition(kueue.WorkloadQuotaReserved).
				ReserveQuotaAt(utiltesting.MakeAdmission("cq").PodSet(testWorkersPodSet, 2).Obj(), pendingTimedOut).
				AdmissionChecks(utiltesting.MakeAdmissionCheckState(testACName).LastTransitionTime(pendingTimedOut).Obj()).
				Obj(),
			admissionChecks: []*kueue.AdmissionCheck{managedAC},
			computeDomains:  []*nvv1beta1.ComputeDomain{baseCD.Clone().CreationTimestamp(expired).Obj()},
			cdDeleteErr:     errDeleteFailed,
			wantErr:         errDeleteFailed,
			wantChecks: []kueue.AdmissionCheckState{
				{
					Name:               testACName,
					State:              kueue.CheckStatePending,
					LastTransitionTime: metav1.NewTime(pendingTimedOut),
				},
			},
			wantComputeDomains: []*nvv1beta1.ComputeDomain{baseCD.Clone().CreationTimestamp(expired).Obj()},
			wantEvents: []string{
				"Warning ComputeDomainDeleteFailed Failed to delete ComputeDomain " + testComputeDomainName + ": " + errDeleteFailed.Error(),
			},
			wantStatusApplyCount:  0,
			wantAPIReaderGetCount: new(1),
			wantCounters:          computeDomainCounters{DeletedError: 1},
		},
		"stale activated ComputeDomain after pending timeout preserves ComputeDomain and marks Retry with backoff": {
			workload: baseWL.Clone().
				RemoveCondition(kueue.WorkloadQuotaReserved).
				ReserveQuotaAt(utiltesting.MakeAdmission("cq").PodSet(testWorkersPodSet, 2).Obj(), pendingTimedOut).
				AdmissionChecks(utiltesting.MakeAdmissionCheckState(testACName).LastTransitionTime(pendingTimedOut).RetryCount(1).Obj()).
				Obj(),
			admissionChecks: []*kueue.AdmissionCheck{managedAC},
			computeDomains:  []*nvv1beta1.ComputeDomain{baseCD.Clone().Activated("99").Obj()},
			wantChecks: []kueue.AdmissionCheckState{
				{
					Name:                testACName,
					State:               kueue.CheckStateRetry,
					LastTransitionTime:  metav1.NewTime(now),
					Message:             `Timed out after 10m0s: Waiting for stale ComputeDomain "` + testComputeDomainName + `" teardown`,
					RequeueAfterSeconds: new(int32(120)),
				},
			},
			wantComputeDomains: []*nvv1beta1.ComputeDomain{baseCD.Clone().Activated("99").Obj()},
			wantEvents: []string{
				`Warning AdmissionCheckPendingTimeout Timed out after 10m0s: Waiting for stale ComputeDomain "` + testComputeDomainName + `" teardown`,
			},
			wantStatusApplyCount: 1,
		},
		"deleting ComputeDomain after pending timeout preserves ComputeDomain and marks Retry": {
			workload: baseWL.Clone().
				RemoveCondition(kueue.WorkloadQuotaReserved).
				ReserveQuotaAt(utiltesting.MakeAdmission("cq").PodSet(testWorkersPodSet, 2).Obj(), pendingTimedOut).
				AdmissionChecks(utiltesting.MakeAdmissionCheckState(testACName).LastTransitionTime(pendingTimedOut).Obj()).
				Obj(),
			admissionChecks: []*kueue.AdmissionCheck{managedAC},
			computeDomains: []*nvv1beta1.ComputeDomain{
				baseCD.Clone().Finalizers(constants.DriverComputeDomainLabel).DeletionTimestamp(earlier).Obj(),
			},
			wantChecks: []kueue.AdmissionCheckState{
				{
					Name:                testACName,
					State:               kueue.CheckStateRetry,
					LastTransitionTime:  metav1.NewTime(now),
					Message:             `Timed out after 10m0s: Waiting for deleting ComputeDomain "` + testComputeDomainName + `" to finish`,
					RequeueAfterSeconds: new(retryBackoffBaseSeconds),
				},
			},
			wantComputeDomains: []*nvv1beta1.ComputeDomain{
				baseCD.Clone().Finalizers(constants.DriverComputeDomainLabel).DeletionTimestamp(earlier).Obj(),
			},
			wantEvents: []string{
				`Warning AdmissionCheckPendingTimeout Timed out after 10m0s: Waiting for deleting ComputeDomain "` + testComputeDomainName + `" to finish`,
			},
			wantStatusApplyCount: 1,
		},
		"unsupported parameters after pending timeout marks Retry": {
			workload: baseWL.Clone().
				RemoveCondition(kueue.WorkloadQuotaReserved).
				ReserveQuotaAt(utiltesting.MakeAdmission("cq").PodSet(testWorkersPodSet, 2).Obj(), pendingTimedOut).
				AdmissionChecks(utiltesting.MakeAdmissionCheckState(testACName).LastTransitionTime(pendingTimedOut).Obj()).
				Obj(),
			admissionChecks: []*kueue.AdmissionCheck{
				utiltesting.MakeAdmissionCheck(string(testACName)).
					ControllerName(constants.ControllerName).
					Parameters("example.io", "Config", "unsupported").
					Obj(),
			},
			computeDomains: []*nvv1beta1.ComputeDomain{baseCD.Clone().Obj()},
			wantChecks: []kueue.AdmissionCheckState{
				{
					Name:                testACName,
					State:               kueue.CheckStateRetry,
					LastTransitionTime:  metav1.NewTime(now),
					Message:             "Timed out after 10m0s: " + conditionMessageParametersNotSupported,
					RequeueAfterSeconds: new(retryBackoffBaseSeconds),
				},
			},
			wantEvents: []string{
				"Normal ComputeDomainDeleted Deleted ComputeDomain " + testComputeDomainName,
				"Warning AdmissionCheckPendingTimeout Timed out after 10m0s: " + conditionMessageParametersNotSupported,
			},
			wantStatusApplyCount: 1,
			wantCounters:         computeDomainCounters{DeletedSuccess: 1},
		},
		"pending timeout elapsed before ComputeDomain creation skips creation and marks Retry": {
			workload: baseWL.Clone().
				RemoveCondition(kueue.WorkloadQuotaReserved).
				ReserveQuotaAt(utiltesting.MakeAdmission("cq").PodSet(testWorkersPodSet, 2).Obj(), pendingTimedOut).
				AdmissionChecks(utiltesting.MakeAdmissionCheckState(testACName).LastTransitionTime(pendingTimedOut).Obj()).
				Obj(),
			admissionChecks: []*kueue.AdmissionCheck{managedAC},
			wantChecks: []kueue.AdmissionCheckState{
				{
					Name:                testACName,
					State:               kueue.CheckStateRetry,
					LastTransitionTime:  metav1.NewTime(now),
					Message:             "Timed out after 10m0s: Waiting to create ComputeDomain",
					RequeueAfterSeconds: new(retryBackoffBaseSeconds),
				},
			},
			wantEvents: []string{
				"Warning AdmissionCheckPendingTimeout Timed out after 10m0s: Waiting to create ComputeDomain",
			},
			wantStatusApplyCount: 1,
		},
		"pending timeout uses later of QuotaReserved and check LastTransitionTime": {
			workload: baseWL.Clone().
				RemoveCondition(kueue.WorkloadQuotaReserved).
				ReserveQuotaAt(utiltesting.MakeAdmission("cq").PodSet(testWorkersPodSet, 2).Obj(), pendingTimedOut).
				AdmissionChecks(pendingCheck).
				Obj(),
			admissionChecks: []*kueue.AdmissionCheck{managedAC},
			computeDomains:  []*nvv1beta1.ComputeDomain{baseCD.Clone().Activated("99").Obj()},
			wantResult:      ctrl.Result{RequeueAfter: defaultPendingRemaining},
			wantChecks: []kueue.AdmissionCheckState{
				{
					Name:               testACName,
					State:              kueue.CheckStatePending,
					LastTransitionTime: transitionTime,
					Message:            `Waiting for stale ComputeDomain "` + testComputeDomainName + `" teardown`,
				},
			},
			wantComputeDomains:   []*nvv1beta1.ComputeDomain{baseCD.Clone().Activated("99").Obj()},
			wantStatusApplyCount: 1,
		},
		"pending timeout elapsed when ResourceClaimTemplate is ready still marks Ready": {
			workload: baseWL.Clone().
				RemoveCondition(kueue.WorkloadQuotaReserved).
				ReserveQuotaAt(utiltesting.MakeAdmission("cq").PodSet(testWorkersPodSet, 2).Obj(), pendingTimedOut).
				AdmissionChecks(utiltesting.MakeAdmissionCheckState(testACName).LastTransitionTime(pendingTimedOut).Obj()).
				Obj(),
			admissionChecks: []*kueue.AdmissionCheck{managedAC},
			computeDomains:  []*nvv1beta1.ComputeDomain{baseCD.Clone().Obj()},
			claimTemplates:  []*resourcev1.ResourceClaimTemplate{baseRCT.Clone().Obj()},
			wantChecks:      []kueue.AdmissionCheckState{readyCheck},
			wantComputeDomains: []*nvv1beta1.ComputeDomain{
				baseCD.Clone().Activated(ComputeActivationKey(
					baseWL.Clone().
						RemoveCondition(kueue.WorkloadQuotaReserved).
						ReserveQuotaAt(utiltesting.MakeAdmission("cq").PodSet(testWorkersPodSet, 2).Obj(), pendingTimedOut).
						AdmissionChecks(utiltesting.MakeAdmissionCheckState(testACName).LastTransitionTime(pendingTimedOut).Obj()).
						Obj(),
					&kueue.AdmissionCheckState{
						Name:               testACName,
						State:              kueue.CheckStatePending,
						LastTransitionTime: metav1.NewTime(pendingTimedOut),
					},
				)).Obj(),
			},
			wantStatusApplyCount: 1,
			wantWaitTimeCount:    1,
			wantWaitTimeSum:      config.DefaultPendingTimeout.Seconds(),
		},
		"missing ResourceClaimTemplate after pending timeout keeps activated ComputeDomain": {
			workload: baseWL.Clone().
				RemoveCondition(kueue.WorkloadQuotaReserved).
				ReserveQuotaAt(utiltesting.MakeAdmission("cq").PodSet(testWorkersPodSet, 2).Obj(), pendingTimedOut).
				AdmissionChecks(utiltesting.MakeAdmissionCheckState(testACName).LastTransitionTime(pendingTimedOut).Obj()).
				Obj(),
			admissionChecks: []*kueue.AdmissionCheck{managedAC},
			computeDomains: []*nvv1beta1.ComputeDomain{
				baseCD.Clone().CreationTimestamp(expired).Activated(ComputeActivationKey(
					baseWL.Clone().
						RemoveCondition(kueue.WorkloadQuotaReserved).
						ReserveQuotaAt(utiltesting.MakeAdmission("cq").PodSet(testWorkersPodSet, 2).Obj(), pendingTimedOut).
						AdmissionChecks(utiltesting.MakeAdmissionCheckState(testACName).LastTransitionTime(pendingTimedOut).Obj()).
						Obj(),
					&kueue.AdmissionCheckState{
						Name:               testACName,
						State:              kueue.CheckStatePending,
						LastTransitionTime: metav1.NewTime(pendingTimedOut),
					},
				)).Obj(),
			},
			wantChecks: []kueue.AdmissionCheckState{
				{
					Name:                testACName,
					State:               kueue.CheckStateRetry,
					LastTransitionTime:  metav1.NewTime(now),
					Message:             "Timed out after 10m0s: " + claimTemplateNotReadyMessage(testComputeDomainName),
					RequeueAfterSeconds: new(retryBackoffBaseSeconds),
				},
			},
			wantComputeDomains: []*nvv1beta1.ComputeDomain{
				baseCD.Clone().CreationTimestamp(expired).Activated(ComputeActivationKey(
					baseWL.Clone().
						RemoveCondition(kueue.WorkloadQuotaReserved).
						ReserveQuotaAt(utiltesting.MakeAdmission("cq").PodSet(testWorkersPodSet, 2).Obj(), pendingTimedOut).
						AdmissionChecks(utiltesting.MakeAdmissionCheckState(testACName).LastTransitionTime(pendingTimedOut).Obj()).
						Obj(),
					&kueue.AdmissionCheckState{
						Name:               testACName,
						State:              kueue.CheckStatePending,
						LastTransitionTime: metav1.NewTime(pendingTimedOut),
					},
				)).Obj(),
			},
			wantEvents: []string{
				"Warning AdmissionCheckPendingTimeout Timed out after 10m0s: " + claimTemplateNotReadyMessage(testComputeDomainName),
			},
			wantStatusApplyCount:  1,
			wantAPIReaderGetCount: new(1),
		},
		"uncached ComputeDomain after pending timeout marks Retry": {
			workload: baseWL.Clone().
				RemoveCondition(kueue.WorkloadQuotaReserved).
				ReserveQuotaAt(utiltesting.MakeAdmission("cq").PodSet(testWorkersPodSet, 2).Obj(), pendingTimedOut).
				AdmissionChecks(utiltesting.MakeAdmissionCheckState(testACName).LastTransitionTime(pendingTimedOut).Obj()).
				Obj(),
			admissionChecks:             []*kueue.AdmissionCheck{managedAC},
			apiReaderOnlyComputeDomains: []*nvv1beta1.ComputeDomain{baseCD.Clone().Obj()},
			wantChecks: []kueue.AdmissionCheckState{
				{
					Name:                testACName,
					State:               kueue.CheckStateRetry,
					LastTransitionTime:  metav1.NewTime(now),
					Message:             `Timed out after 10m0s: Waiting for ComputeDomain "` + testComputeDomainName + `" to appear in cache`,
					RequeueAfterSeconds: new(retryBackoffBaseSeconds),
				},
			},
			wantEvents: []string{
				`Warning AdmissionCheckPendingTimeout Timed out after 10m0s: Waiting for ComputeDomain "` + testComputeDomainName + `" to appear in cache`,
			},
			wantDeletedCDNames:     []string{testComputeDomainName},
			wantStatusApplyCount:   1,
			wantAPIReaderListCount: new(1),
		},
		"pending timeout disabled keeps stale ComputeDomain Pending without requeue": {
			workload: baseWL.Clone().
				RemoveCondition(kueue.WorkloadQuotaReserved).
				ReserveQuotaAt(utiltesting.MakeAdmission("cq").PodSet(testWorkersPodSet, 2).Obj(), pendingTimedOut).
				AdmissionChecks(utiltesting.MakeAdmissionCheckState(testACName).LastTransitionTime(pendingTimedOut).Obj()).
				Obj(),
			admissionChecks: []*kueue.AdmissionCheck{managedAC},
			computeDomains:  []*nvv1beta1.ComputeDomain{baseCD.Clone().Activated("99").Obj()},
			pendingTimeout:  new(time.Duration(0)),
			wantResult:      ctrl.Result{},
			wantChecks: []kueue.AdmissionCheckState{
				{
					Name:               testACName,
					State:              kueue.CheckStatePending,
					LastTransitionTime: metav1.NewTime(pendingTimedOut),
					Message:            `Waiting for stale ComputeDomain "` + testComputeDomainName + `" teardown`,
				},
			},
			wantComputeDomains:   []*nvv1beta1.ComputeDomain{baseCD.Clone().Activated("99").Obj()},
			wantStatusApplyCount: 1,
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			runWorkloadReconcilerTestCase(t, now, tc)
		})
	}
}

type reconcileWriteTracker struct {
	mu                 sync.Mutex
	statusApply        utiltesting.StatusApplyRecorder[*kueueac.WorkloadApplyConfiguration]
	cdCreateErr        error
	cdDeleteErr        error
	cdPatchErr         error
	statusApplyErrs    []error
	statusApplyCall    int
	writeOrder         []string
	deletedCDNames     []string
	apiReaderGetCount  int
	apiReaderListCount int
	cdPatchHasRV       bool
	cdPatchMissingRV   bool
}

func (tr *reconcileWriteTracker) interceptorFuncs(t *testing.T) interceptor.Funcs {
	tr.statusApply.OnApply = func(*kueueac.WorkloadApplyConfiguration) {
		tr.mu.Lock()
		tr.writeOrder = append(tr.writeOrder, testWriteOpApplyStatus)
		tr.mu.Unlock()
	}
	funcs := tr.statusApply.InterceptorFuncs()
	if len(tr.statusApplyErrs) > 0 {
		baseApply := funcs.SubResourceApply
		funcs.SubResourceApply = func(
			ctx context.Context,
			c client.Client,
			subResourceName string,
			obj runtime.ApplyConfiguration,
			opts ...client.SubResourceApplyOption,
		) error {
			tr.mu.Lock()
			idx := tr.statusApplyCall
			tr.statusApplyCall++
			var nextErr error
			if idx < len(tr.statusApplyErrs) {
				nextErr = tr.statusApplyErrs[idx]
			}
			tr.statusApply.ApplyErr = nextErr
			tr.mu.Unlock()
			return baseApply(ctx, c, subResourceName, obj, opts...)
		}
	}
	funcs.Create = func(
		ctx context.Context,
		c client.WithWatch,
		obj client.Object,
		opts ...client.CreateOption,
	) error {
		if _, ok := obj.(*nvv1beta1.ComputeDomain); ok && tr.cdCreateErr != nil {
			return tr.cdCreateErr
		}
		return c.Create(ctx, obj, opts...)
	}
	funcs.Patch = func(
		ctx context.Context,
		c client.WithWatch,
		obj client.Object,
		patch client.Patch,
		opts ...client.PatchOption,
	) error {
		if _, ok := obj.(*nvv1beta1.ComputeDomain); ok {
			data, err := patch.Data(obj)
			tr.mu.Lock()
			tr.writeOrder = append(tr.writeOrder, testWriteOpPatchCD)
			if err == nil {
				hasRV := strings.Contains(string(data), `"resourceVersion":"`)
				if hasRV {
					tr.cdPatchHasRV = true
				} else {
					tr.cdPatchMissingRV = true
				}
			}
			tr.mu.Unlock()
			if tr.cdPatchErr != nil {
				return tr.cdPatchErr
			}
		}
		return c.Patch(ctx, obj, patch, opts...)
	}
	funcs.Delete = func(
		ctx context.Context,
		c client.WithWatch,
		obj client.Object,
		opts ...client.DeleteOption,
	) error {
		if cd, ok := obj.(*nvv1beta1.ComputeDomain); ok {
			assertComputeDomainDeletePreconditions(t, obj, opts...)
			tr.mu.Lock()
			tr.deletedCDNames = append(tr.deletedCDNames, cd.Name)
			tr.mu.Unlock()
			if tr.cdDeleteErr != nil {
				return tr.cdDeleteErr
			}
		}
		return c.Delete(ctx, obj, opts...)
	}
	return funcs
}

func (tr *reconcileWriteTracker) buildClients(t *testing.T, tc workloadReconcilerTestCase) (client.Client, client.Reader) {
	t.Helper()

	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{
		corev1.AddToScheme,
		resourcev1.AddToScheme,
		kueue.AddToScheme,
		nvv1beta1.AddToScheme,
	} {
		if err := add(scheme); err != nil {
			t.Fatalf("failed to register scheme: %v", err)
		}
	}

	cachedBuilder := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&kueue.Workload{}, &nvv1beta1.ComputeDomain{}).
		WithIndex(&nvv1beta1.ComputeDomain{}, computeDomainWorkloadUIDIndexKey, indexComputeDomainByWorkloadUID).
		WithIndex(&nvv1beta1.ComputeDomain{}, computeDomainUIDIndexKey, indexByUID).
		WithInterceptorFuncs(tr.interceptorFuncs(t))
	apiReaderBuilder := fake.NewClientBuilder().
		WithScheme(scheme).
		WithInterceptorFuncs(interceptor.Funcs{
			Get: func(
				ctx context.Context,
				c client.WithWatch,
				key client.ObjectKey,
				obj client.Object,
				opts ...client.GetOption,
			) error {
				tr.mu.Lock()
				tr.apiReaderGetCount++
				tr.mu.Unlock()
				return c.Get(ctx, key, obj, opts...)
			},
			List: func(
				ctx context.Context,
				c client.WithWatch,
				list client.ObjectList,
				opts ...client.ListOption,
			) error {
				tr.mu.Lock()
				tr.apiReaderListCount++
				tr.mu.Unlock()
				if tc.apiReaderListErr != nil {
					return tc.apiReaderListErr
				}
				return c.List(ctx, list, opts...)
			},
		})

	var cachedObjs []client.Object
	var readerObjs []client.Object
	if tc.workload != nil {
		cachedObjs = append(cachedObjs, tc.workload)
		readerObjs = append(readerObjs, tc.workload)
	}
	for _, ac := range tc.admissionChecks {
		cachedObjs = append(cachedObjs, ac)
		readerObjs = append(readerObjs, ac)
	}
	for _, cd := range tc.computeDomains {
		cachedObjs = append(cachedObjs, cd)
		readerObjs = append(readerObjs, cd)
	}
	for _, rct := range tc.claimTemplates {
		cachedObjs = append(cachedObjs, rct)
		readerObjs = append(readerObjs, rct)
	}
	for _, obj := range cachedObjs {
		cachedBuilder = cachedBuilder.WithObjects(obj.DeepCopyObject().(client.Object))
	}
	for _, obj := range readerObjs {
		apiReaderBuilder = apiReaderBuilder.WithObjects(obj.DeepCopyObject().(client.Object))
	}
	for _, rct := range tc.apiReaderOnlyTemplates {
		apiReaderBuilder = apiReaderBuilder.WithObjects(rct.DeepCopyObject().(client.Object))
	}
	for _, cd := range tc.apiReaderOnlyComputeDomains {
		apiReaderBuilder = apiReaderBuilder.WithObjects(cd.DeepCopyObject().(client.Object))
	}

	return cachedBuilder.Build(), apiReaderBuilder.Build()
}

func (tr *reconcileWriteTracker) assertStatusApply(t *testing.T, tc workloadReconcilerTestCase) {
	t.Helper()

	if diff := cmp.Diff("", tr.statusApply.UnexpectedWriteOp); diff != "" {
		t.Errorf("unexpected write verb (-want,+got):\n%s", diff)
	}
	if diff := cmp.Diff(tc.wantStatusApplyCount, tr.statusApply.ApplyCount); diff != "" {
		t.Errorf("unexpected Workload status apply count (-want,+got):\n%s", diff)
	}
	if tc.wantStatusApplyCount == 0 {
		return
	}
	if tc.wantFieldOwners != nil {
		if diff := cmp.Diff(tc.wantFieldOwners, tr.statusApply.FieldOwners); diff != "" {
			t.Errorf("unexpected SSA field managers (-want,+got):\n%s", diff)
		}
	} else {
		wantOwner := checkFieldOwner(testACName)
		for _, gotOwner := range tr.statusApply.FieldOwners {
			if diff := cmp.Diff(wantOwner, gotOwner); diff != "" {
				t.Errorf("unexpected SSA field manager (-want,+got):\n%s", diff)
			}
		}
	}
	wantForces := make([]bool, len(tr.statusApply.Applied))
	for i := range wantForces {
		wantForces[i] = true
	}
	if diff := cmp.Diff(wantForces, tr.statusApply.Forces); diff != "" {
		t.Errorf("unexpected ForceOwnership values (-want,+got):\n%s", diff)
	}
	var prevRV string
	for i, applied := range tr.statusApply.Applied {
		if applied == nil {
			t.Fatalf("expected non-nil WorkloadApplyConfiguration payload at index %d", i)
		}
		if applied.Spec != nil {
			t.Errorf("status apply %d: expected SSA status apply payload to omit spec", i)
		}
		var gotRV string
		if applied.ObjectMetaApplyConfiguration != nil && applied.ResourceVersion != nil {
			gotRV = *applied.ResourceVersion
		}
		if gotRV == "" {
			t.Errorf("status apply %d: expected non-empty SSA resourceVersion", i)
		}
		if i == 0 && tc.workload != nil {
			if diff := cmp.Diff(tc.workload.ResourceVersion, gotRV); diff != "" {
				t.Errorf("status apply %d: unexpected SSA resourceVersion (-want,+got):\n%s", i, diff)
			}
		}
		if i > 0 && gotRV == prevRV {
			t.Errorf("status apply %d: resourceVersion %q was not refreshed after the previous apply", i, gotRV)
		}
		prevRV = gotRV
	}
	if tc.wantAppliedCheckNames != nil {
		var gotCheckNames []kueue.AdmissionCheckReference
		for _, applied := range tr.statusApply.Applied {
			if applied.Status != nil {
				for _, acCfg := range applied.Status.AdmissionChecks {
					if acCfg.Name != nil {
						gotCheckNames = append(gotCheckNames, *acCfg.Name)
					}
				}
			}
		}
		if diff := cmp.Diff(tc.wantAppliedCheckNames, gotCheckNames); diff != "" {
			t.Errorf("unexpected SSA applied AdmissionCheck names (-want,+got):\n%s", diff)
		}
	}
}

func (tr *reconcileWriteTracker) assertWrites(t *testing.T, tc workloadReconcilerTestCase) {
	t.Helper()

	if tc.wantAPIReaderGetCount != nil {
		if diff := cmp.Diff(*tc.wantAPIReaderGetCount, tr.apiReaderGetCount); diff != "" {
			t.Errorf("unexpected uncached APIReader Get count (-want,+got):\n%s", diff)
		}
	}
	if tc.wantAPIReaderListCount != nil {
		if diff := cmp.Diff(*tc.wantAPIReaderListCount, tr.apiReaderListCount); diff != "" {
			t.Errorf("unexpected uncached APIReader List count (-want,+got):\n%s", diff)
		}
	}
	if tc.wantCDPatchHasRV && (!tr.cdPatchHasRV || tr.cdPatchMissingRV) {
		t.Errorf("expected every ComputeDomain activation patch to include optimistic lock resourceVersion")
	}
	if tc.wantWriteOrder != nil {
		if diff := cmp.Diff(tc.wantWriteOrder, tr.writeOrder); diff != "" {
			t.Errorf("unexpected write order (-want,+got):\n%s", diff)
		}
	}
	if tc.wantDeletedCDNames != nil {
		if diff := cmp.Diff(tc.wantDeletedCDNames, tr.deletedCDNames); diff != "" {
			t.Errorf("unexpected deleted ComputeDomain names (-want,+got):\n%s", diff)
		}
	}
}

func runWorkloadReconcilerTestCase(t *testing.T, now time.Time, tc workloadReconcilerTestCase) {
	t.Helper()

	tracker := &reconcileWriteTracker{
		cdCreateErr:     tc.cdCreateErr,
		cdDeleteErr:     tc.cdDeleteErr,
		cdPatchErr:      tc.cdPatchErr,
		statusApplyErrs: tc.statusApplyErrs,
		statusApply: utiltesting.StatusApplyRecorder[*kueueac.WorkloadApplyConfiguration]{
			ApplyErr: tc.statusApplyErr,
		},
	}
	fakeClient, fakeAPIReader := tracker.buildClients(t, tc)
	fakeRecorder := events.NewFakeRecorder(10)

	managedResources := tc.managedResources
	if managedResources == nil {
		managedResources = sets.New(testGPUResourceName)
	}

	suffixIdx := 0
	opts := []WorkloadReconcilerOption{
		withClock(testingclock.NewFakePassiveClock(now)),
		// A role that is not the default shows that the role tracker reaches the metrics.
		WithRoleTracker(roletracker.NewFakeRoleTracker(roletracker.RoleLeader)),
	}
	if tc.pendingTimeout != nil {
		opts = append(opts, WithPendingTimeout(*tc.pendingTimeout))
	}
	if len(tc.suffixes) > 0 {
		opts = append(opts, withRandSuffix(func() string {
			if suffixIdx >= len(tc.suffixes) {
				t.Fatalf("unexpected randSuffix() call #%d (only %d suffixes provided)", suffixIdx+1, len(tc.suffixes))
			}
			s := tc.suffixes[suffixIdx]
			suffixIdx++
			return s
		}))
	}

	reconciler := NewWorkloadReconciler(
		fakeClient,
		fakeAPIReader,
		fakeRecorder,
		managedResources,
		opts...,
	)

	reqKey := tc.requestKey
	if reqKey.Name == "" {
		reqKey = types.NamespacedName{Namespace: testWorkloadNamespace, Name: testWorkloadName}
	}

	metrics.ComputeDomainsCreatedTotal.Reset()
	metrics.ComputeDomainsDeletedTotal.Reset()
	metrics.OrphansCleanedTotal.Reset()
	metrics.AdmissionCheckWaitTime.Reset()

	gotResult, gotErr := reconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: reqKey})

	if diff := cmp.Diff(tc.wantErr, gotErr, cmpopts.EquateErrors()); diff != "" {
		t.Fatalf("unexpected Reconcile() error (-want,+got):\n%s", diff)
	}
	if diff := cmp.Diff(tc.wantResult, gotResult); diff != "" {
		t.Errorf("unexpected Reconcile() result (-want,+got):\n%s", diff)
	}
	tracker.assertStatusApply(t, tc)
	tracker.assertWrites(t, tc)

	var gotEvents []string
	for len(fakeRecorder.Events) > 0 {
		gotEvents = append(gotEvents, <-fakeRecorder.Events)
	}
	if diff := cmp.Diff(tc.wantEvents, gotEvents, cmpopts.EquateEmpty()); diff != "" {
		t.Errorf("unexpected recorded events (-want,+got):\n%s", diff)
	}

	created := metrics.ComputeDomainsCreatedTotal
	deleted := metrics.ComputeDomainsDeletedTotal
	orphans := metrics.OrphansCleanedTotal
	gotCounters := computeDomainCounters{
		CreatedSuccess: promtestutil.ToFloat64(created.WithLabelValues(string(metrics.ResultSuccess), roletracker.RoleLeader)),
		CreatedError:   promtestutil.ToFloat64(created.WithLabelValues(string(metrics.ResultError), roletracker.RoleLeader)),
		DeletedSuccess: promtestutil.ToFloat64(deleted.WithLabelValues(string(metrics.ResultSuccess), roletracker.RoleLeader)),
		DeletedError:   promtestutil.ToFloat64(deleted.WithLabelValues(string(metrics.ResultError), roletracker.RoleLeader)),
		OrphansCleaned: promtestutil.ToFloat64(orphans.WithLabelValues(string(metrics.OrphanTypeComputeDomain), roletracker.RoleLeader)),
	}
	if diff := cmp.Diff(tc.wantCounters, gotCounters); diff != "" {
		t.Errorf("unexpected ComputeDomain lifecycle counters (-want,+got):\n%s", diff)
	}
	waitTime := metrics.AdmissionCheckWaitTime.WithLabelValues(roletracker.RoleLeader)
	gotWaitTimeCount, err := testutil.GetHistogramMetricCount(waitTime)
	if err != nil {
		t.Fatalf("failed to read AdmissionCheck wait time sample count: %v", err)
	}
	if diff := cmp.Diff(tc.wantWaitTimeCount, gotWaitTimeCount); diff != "" {
		t.Errorf("unexpected AdmissionCheck wait time sample count (-want,+got):\n%s", diff)
	}
	gotWaitTimeSum, err := testutil.GetHistogramMetricValue(waitTime)
	if err != nil {
		t.Fatalf("failed to read AdmissionCheck wait time sample sum: %v", err)
	}
	if diff := cmp.Diff(tc.wantWaitTimeSum, gotWaitTimeSum, cmpopts.EquateApprox(0, 1e-9)); diff != "" {
		t.Errorf("unexpected AdmissionCheck wait time sample sum in seconds (-want,+got):\n%s", diff)
	}

	if tc.workload != nil {
		gotWL := &kueue.Workload{}
		if err := fakeClient.Get(t.Context(), reqKey, gotWL); err != nil {
			t.Fatalf("failed to fetch Workload: %v", err)
		}
		if diff := cmp.Diff(tc.wantChecks, gotWL.Status.AdmissionChecks, cmpopts.EquateEmpty()); diff != "" {
			t.Errorf("unexpected Workload AdmissionChecks (-want,+got):\n%s", diff)
		}
	}

	gotCDList := &nvv1beta1.ComputeDomainList{}
	if err := fakeClient.List(t.Context(), gotCDList, client.InNamespace(testWorkloadNamespace)); err != nil {
		t.Fatalf("failed to list ComputeDomains: %v", err)
	}
	gotCDs := make([]*nvv1beta1.ComputeDomain, 0, len(gotCDList.Items))
	for i := range gotCDList.Items {
		gotCDs = append(gotCDs, &gotCDList.Items[i])
	}
	if diff := cmp.Diff(
		tc.wantComputeDomains,
		gotCDs,
		cmpopts.EquateEmpty(),
		cmpopts.SortSlices(func(a, b *nvv1beta1.ComputeDomain) bool {
			return a.Name < b.Name
		}),
		cmpopts.IgnoreFields(metav1.ObjectMeta{}, "ResourceVersion", "ManagedFields"),
	); diff != "" {
		t.Errorf("unexpected ComputeDomains (-want,+got):\n%s", diff)
	}
}

func TestComputeDomainName(t *testing.T) {
	testCases := map[string]struct {
		workloadName string
		suffix       string
		want         string
	}{
		"simple workload name": {
			workloadName: testWorkloadName,
			suffix:       testComputeDomainSuffix,
			want:         testComputeDomainName,
		},
		"dots are replaced with hyphens": {
			workloadName: "jobset.team-a.train",
			suffix:       "ab12c",
			want:         "jobset-team-a-train-ab12c",
		},
		"long name is truncated to 63 characters total": {
			workloadName: strings.Repeat("a", 80),
			suffix:       testComputeDomainSuffix,
			want:         strings.Repeat("a", 57) + "-" + testComputeDomainSuffix,
		},
		"multiple trailing dots and hyphens after truncation are trimmed": {
			workloadName: strings.Repeat("a", 54) + "...tail",
			suffix:       testComputeDomainSuffix,
			want:         strings.Repeat("a", 54) + "-" + testComputeDomainSuffix,
		},
		"only punctuation falls back to cd prefix": {
			workloadName: "...",
			suffix:       testComputeDomainSuffix,
			want:         "cd-" + testComputeDomainSuffix,
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			got := computeDomainName(tc.workloadName, tc.suffix)
			if diff := cmp.Diff(tc.want, got); diff != "" {
				t.Errorf("unexpected computeDomainName() (-want,+got):\n%s", diff)
			}
			if errs := validation.IsDNS1123Label(got); len(errs) > 0 {
				t.Errorf("computeDomainName(%q, %q) = %q is not a valid DNS-1123 label: %v", tc.workloadName, tc.suffix, got, errs)
			}
		})
	}
}

func TestWorkloadPredicate(t *testing.T) {
	now := time.Date(2026, 2, 3, 4, 5, 6, 0, time.UTC)
	quotaReserved := metav1.Condition{Type: kueue.WorkloadQuotaReserved, Status: metav1.ConditionTrue}
	evicted := metav1.Condition{Type: kueue.WorkloadEvicted, Status: metav1.ConditionTrue}
	finished := metav1.Condition{Type: kueue.WorkloadFinished, Status: metav1.ConditionTrue}

	eligible := utiltesting.MakeWorkload("wl", "ns").
		Condition(quotaReserved).
		AdmissionChecks(kueue.AdmissionCheckState{Name: "cd", State: kueue.CheckStatePending})

	pred := workloadPredicate()

	testCases := map[string]struct {
		eventKind predicateEventKind
		obj       *kueue.Workload
		want      bool
	}{
		"create nil workload is ignored": {
			eventKind: predicateEventCreate,
			obj:       nil,
			want:      false,
		},
		"create eligible pending workload": {
			eventKind: predicateEventCreate,
			obj:       eligible.Clone().Obj(),
			want:      true,
		},
		"create workload without quota reservation": {
			eventKind: predicateEventCreate,
			obj: utiltesting.MakeWorkload("wl", "ns").
				AdmissionChecks(kueue.AdmissionCheckState{Name: "cd", State: kueue.CheckStatePending}).
				Obj(),
			want: false,
		},
		"create evicted workload": {
			eventKind: predicateEventCreate,
			obj: utiltesting.MakeWorkload("wl", "ns").
				Condition(quotaReserved).
				Condition(evicted).
				AdmissionChecks(kueue.AdmissionCheckState{Name: "cd", State: kueue.CheckStatePending}).
				Obj(),
			want: false,
		},
		"create finished workload": {
			eventKind: predicateEventCreate,
			obj: utiltesting.MakeWorkload("wl", "ns").
				Condition(quotaReserved).
				Condition(finished).
				AdmissionChecks(kueue.AdmissionCheckState{Name: "cd", State: kueue.CheckStatePending}).
				Obj(),
			want: false,
		},
		"create deleting workload": {
			eventKind: predicateEventCreate,
			obj: utiltesting.MakeWorkload("wl", "ns").
				Condition(quotaReserved).
				Finalizers("kueue.x-k8s.io/resource-in-use").
				DeletionTimestamp(now).
				AdmissionChecks(kueue.AdmissionCheckState{Name: "cd", State: kueue.CheckStatePending}).
				Obj(),
			want: false,
		},
		"create workload with no Pending checks": {
			eventKind: predicateEventCreate,
			obj: utiltesting.MakeWorkload("wl", "ns").
				Condition(quotaReserved).
				AdmissionChecks(kueue.AdmissionCheckState{Name: "cd", State: kueue.CheckStateReady}).
				Obj(),
			want: false,
		},
		"update nil workload is ignored": {
			eventKind: predicateEventUpdate,
			obj:       nil,
			want:      false,
		},
		"update eligible pending workload": {
			eventKind: predicateEventUpdate,
			obj:       eligible.Clone().Obj(),
			want:      true,
		},
		"update workload without quota reservation is ignored": {
			eventKind: predicateEventUpdate,
			obj:       eligible.Clone().RemoveCondition(kueue.WorkloadQuotaReserved).Obj(),
			want:      false,
		},
		"update evicted workload is ignored": {
			eventKind: predicateEventUpdate,
			obj:       eligible.Clone().Condition(evicted).Obj(),
			want:      false,
		},
		"update finished workload is ignored": {
			eventKind: predicateEventUpdate,
			obj:       eligible.Clone().Condition(finished).Obj(),
			want:      false,
		},
		"update deleting workload is ignored": {
			eventKind: predicateEventUpdate,
			obj:       eligible.Clone().Finalizers("kueue.x-k8s.io/resource-in-use").DeletionTimestamp(now).Obj(),
			want:      false,
		},
		"update workload with all checks Ready is ignored": {
			eventKind: predicateEventUpdate,
			obj: eligible.Clone().AdmissionChecks(
				kueue.AdmissionCheckState{Name: "cd", State: kueue.CheckStateReady},
			).Obj(),
			want: false,
		},
		"delete eligible workload": {
			eventKind: predicateEventDelete,
			obj:       eligible.Clone().Obj(),
			want:      false,
		},
		"generic eligible workload": {
			eventKind: predicateEventGeneric,
			obj:       eligible.Clone().Obj(),
			want:      false,
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			var got bool
			switch tc.eventKind {
			case predicateEventCreate:
				got = pred.Create(event.TypedCreateEvent[*kueue.Workload]{Object: tc.obj})
			case predicateEventUpdate:
				got = pred.Update(event.TypedUpdateEvent[*kueue.Workload]{ObjectNew: tc.obj})
			case predicateEventDelete:
				got = pred.Delete(event.TypedDeleteEvent[*kueue.Workload]{Object: tc.obj})
			case predicateEventGeneric:
				got = pred.Generic(event.TypedGenericEvent[*kueue.Workload]{Object: tc.obj})
			default:
				t.Fatalf("unknown eventKind %d", tc.eventKind)
			}
			if got != tc.want {
				t.Errorf("workload predicate event %d = %v, want %v", tc.eventKind, got, tc.want)
			}
		})
	}
}

func TestComputeDomainPredicate(t *testing.T) {
	now := time.Date(2026, 2, 3, 4, 5, 6, 0, time.UTC)
	managed := utiltesting.MakeComputeDomain("cd-managed", "ns").WorkloadUID("wl-uid")
	unmanaged := utiltesting.MakeComputeDomain("cd-unmanaged", "ns").Obj()
	statusUpdated := managed.Clone().Obj()
	statusUpdated.Status.Status = nvv1beta1.ComputeDomainStatusReady
	statusUpdated.Status.Nodes = []*nvv1beta1.ComputeDomainNode{{Name: "node-1", Status: nvv1beta1.ComputeDomainStatusReady}}
	pred := computeDomainPredicate()

	testCases := map[string]struct {
		eventKind predicateEventKind
		oldObj    *nvv1beta1.ComputeDomain
		obj       *nvv1beta1.ComputeDomain
		want      bool
	}{
		"create nil is ignored": {
			eventKind: predicateEventCreate,
			obj:       nil,
			want:      false,
		},
		"create managed": {
			eventKind: predicateEventCreate,
			obj:       managed.Clone().Obj(),
			want:      true,
		},
		"create unmanaged": {
			eventKind: predicateEventCreate,
			obj:       unmanaged,
			want:      false,
		},
		"update nil old is ignored": {
			eventKind: predicateEventUpdate,
			oldObj:    nil,
			obj:       managed.Clone().Obj(),
			want:      false,
		},
		"update nil new is ignored": {
			eventKind: predicateEventUpdate,
			oldObj:    managed.Clone().Obj(),
			obj:       nil,
			want:      false,
		},
		"update status-only on managed is ignored": {
			eventKind: predicateEventUpdate,
			oldObj:    managed.Clone().Obj(),
			obj:       statusUpdated,
			want:      false,
		},
		"update adding activated annotation is ignored": {
			eventKind: predicateEventUpdate,
			oldObj:    managed.Clone().Obj(),
			obj:       managed.Clone().Activated("100").Obj(),
			want:      false,
		},
		"update removing activated annotation triggers": {
			eventKind: predicateEventUpdate,
			oldObj:    managed.Clone().Activated("100").Obj(),
			obj:       managed.Clone().Obj(),
			want:      true,
		},
		"update changing activated annotation value triggers": {
			eventKind: predicateEventUpdate,
			oldObj:    managed.Clone().Activated("100").Obj(),
			obj:       managed.Clone().Activated("101").Obj(),
			want:      true,
		},
		"update setting DeletionTimestamp triggers": {
			eventKind: predicateEventUpdate,
			oldObj:    managed.Clone().Obj(),
			obj:       managed.Clone().Finalizers(constants.DriverComputeDomainLabel).DeletionTimestamp(now).Obj(),
			want:      true,
		},
		"update adding workload-uid label triggers": {
			eventKind: predicateEventUpdate,
			oldObj:    unmanaged,
			obj:       managed.Clone().Obj(),
			want:      true,
		},
		"update on unmanaged is ignored": {
			eventKind: predicateEventUpdate,
			oldObj:    unmanaged,
			obj:       unmanaged,
			want:      false,
		},
		"delete nil is ignored": {
			eventKind: predicateEventDelete,
			obj:       nil,
			want:      false,
		},
		"delete managed wakes waiting workload": {
			eventKind: predicateEventDelete,
			obj:       managed.Clone().Obj(),
			want:      true,
		},
		"delete unmanaged": {
			eventKind: predicateEventDelete,
			obj:       unmanaged,
			want:      false,
		},
		"generic managed": {
			eventKind: predicateEventGeneric,
			obj:       managed.Clone().Obj(),
			want:      false,
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			var got bool
			switch tc.eventKind {
			case predicateEventCreate:
				got = pred.Create(event.TypedCreateEvent[*nvv1beta1.ComputeDomain]{Object: tc.obj})
			case predicateEventUpdate:
				got = pred.Update(event.TypedUpdateEvent[*nvv1beta1.ComputeDomain]{ObjectOld: tc.oldObj, ObjectNew: tc.obj})
			case predicateEventDelete:
				got = pred.Delete(event.TypedDeleteEvent[*nvv1beta1.ComputeDomain]{Object: tc.obj})
			case predicateEventGeneric:
				got = pred.Generic(event.TypedGenericEvent[*nvv1beta1.ComputeDomain]{Object: tc.obj})
			default:
				t.Fatalf("unknown eventKind %d", tc.eventKind)
			}
			if got != tc.want {
				t.Errorf("ComputeDomain predicate event %d = %v, want %v", tc.eventKind, got, tc.want)
			}
		})
	}
}

func TestResourceClaimTemplatePredicate(t *testing.T) {
	now := time.Date(2026, 2, 3, 4, 5, 6, 0, time.UTC)
	valid := utiltesting.MakeResourceClaimTemplate("rct", "ns").
		ComputeDomainUID("cd-uid").
		WorkloadTarget()
	pred := resourceClaimTemplatePredicate()

	testCases := map[string]struct {
		eventKind predicateEventKind
		oldObj    *resourcev1.ResourceClaimTemplate
		obj       *resourcev1.ResourceClaimTemplate
		want      bool
	}{
		"create nil template is ignored": {
			eventKind: predicateEventCreate,
			obj:       nil,
			want:      false,
		},
		"create workload claim template": {
			eventKind: predicateEventCreate,
			obj:       valid.Clone().Obj(),
			want:      true,
		},
		"update nil old template is ignored": {
			eventKind: predicateEventUpdate,
			oldObj:    nil,
			obj:       valid.Clone().Obj(),
			want:      false,
		},
		"update nil new template is ignored": {
			eventKind: predicateEventUpdate,
			oldObj:    valid.Clone().Obj(),
			obj:       nil,
			want:      false,
		},
		"update metadata-only on already relevant template is ignored": {
			eventKind: predicateEventUpdate,
			oldObj:    valid.Clone().Obj(),
			obj:       valid.Clone().Finalizers(constants.DriverComputeDomainLabel).Obj(),
			want:      false,
		},
		"update transitioning into relevant workload claim template triggers": {
			eventKind: predicateEventUpdate,
			oldObj:    utiltesting.MakeResourceClaimTemplate("rct", "ns").Obj(),
			obj:       valid.Clone().Obj(),
			want:      true,
		},
		"update changing computeDomain UID triggers": {
			eventKind: predicateEventUpdate,
			oldObj:    valid.Clone().Obj(),
			obj:       valid.Clone().ComputeDomainUID("cd-uid-new").Obj(),
			want:      true,
		},
		"update starting deletion of relevant template triggers": {
			eventKind: predicateEventUpdate,
			oldObj:    valid.Clone().Obj(),
			obj: valid.Clone().
				Finalizers(constants.DriverComputeDomainLabel).
				DeletionTimestamp(now).
				Obj(),
			want: true,
		},
		"update of already deleting template is ignored": {
			eventKind: predicateEventUpdate,
			oldObj: valid.Clone().
				Finalizers(constants.DriverComputeDomainLabel).
				DeletionTimestamp(now).
				Obj(),
			obj: valid.Clone().
				Finalizers(constants.DriverComputeDomainLabel, "other-finalizer").
				DeletionTimestamp(now).
				Obj(),
			want: false,
		},
		"update starting deletion of unlabeled template is ignored": {
			eventKind: predicateEventUpdate,
			oldObj:    utiltesting.MakeResourceClaimTemplate("rct", "ns").Obj(),
			obj: utiltesting.MakeResourceClaimTemplate("rct", "ns").
				Finalizers(constants.DriverComputeDomainLabel).
				DeletionTimestamp(now).
				Obj(),
			want: false,
		},
		"create daemon claim template is ignored": {
			eventKind: predicateEventCreate,
			obj: utiltesting.MakeResourceClaimTemplate("rct", "ns").
				ComputeDomainUID("cd-uid").
				Obj(),
			want: false,
		},
		"create template without computeDomain label is ignored": {
			eventKind: predicateEventCreate,
			obj: utiltesting.MakeResourceClaimTemplate("rct", "ns").
				WorkloadTarget().
				Obj(),
			want: false,
		},
		"create deleting template is ignored": {
			eventKind: predicateEventCreate,
			obj: valid.Clone().
				Finalizers(constants.DriverComputeDomainLabel).
				DeletionTimestamp(now).
				Obj(),
			want: false,
		},
		"delete workload claim template is ignored": {
			eventKind: predicateEventDelete,
			obj:       valid.Clone().Obj(),
			want:      false,
		},
		"generic workload claim template is ignored": {
			eventKind: predicateEventGeneric,
			obj:       valid.Clone().Obj(),
			want:      false,
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			var got bool
			switch tc.eventKind {
			case predicateEventCreate:
				got = pred.Create(event.TypedCreateEvent[*resourcev1.ResourceClaimTemplate]{Object: tc.obj})
			case predicateEventUpdate:
				got = pred.Update(event.TypedUpdateEvent[*resourcev1.ResourceClaimTemplate]{ObjectOld: tc.oldObj, ObjectNew: tc.obj})
			case predicateEventDelete:
				got = pred.Delete(event.TypedDeleteEvent[*resourcev1.ResourceClaimTemplate]{Object: tc.obj})
			case predicateEventGeneric:
				got = pred.Generic(event.TypedGenericEvent[*resourcev1.ResourceClaimTemplate]{Object: tc.obj})
			default:
				t.Fatalf("unknown eventKind %d", tc.eventKind)
			}
			if got != tc.want {
				t.Errorf("ResourceClaimTemplate predicate event %d = %v, want %v", tc.eventKind, got, tc.want)
			}
		})
	}
}

func TestEventMappers(t *testing.T) {
	wl := utiltesting.MakeWorkload(testWorkloadName, testWorkloadNamespace).UID(testWorkloadUID).Obj()
	cd := utiltesting.MakeComputeDomain(testComputeDomainName, testWorkloadNamespace).
		UID("cd-uid-1").
		OwnerWorkload(wl).
		Obj()
	unownedCD := utiltesting.MakeComputeDomain("unowned", testWorkloadNamespace).
		UID("cd-uid-2").
		WorkloadUID("wl-uid-2").
		Obj()
	mismatchedOwnerCD := utiltesting.MakeComputeDomain("mismatched", testWorkloadNamespace).
		UID("cd-uid-3").
		OwnerWorkload(wl).
		WorkloadUID("different-wl-uid").
		Obj()

	scheme := runtime.NewScheme()
	if err := nvv1beta1.AddToScheme(scheme); err != nil {
		t.Fatalf("failed to add nvidia scheme: %v", err)
	}
	fakeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithIndex(&nvv1beta1.ComputeDomain{}, computeDomainUIDIndexKey, indexByUID).
		WithObjects(cd, unownedCD, mismatchedOwnerCD).
		Build()

	r := NewWorkloadReconciler(fakeClient, fakeClient, nil, sets.New(testGPUResourceName))

	t.Run("mapComputeDomainToWorkload", func(t *testing.T) {
		testCases := map[string]struct {
			cd   *nvv1beta1.ComputeDomain
			want []reconcile.Request
		}{
			"owned by Workload": {
				cd: cd,
				want: []reconcile.Request{{
					Namespace: testWorkloadNamespace,
					Name:      testWorkloadName,
				}},
			},
			"without Workload ownerReference": {
				cd:   unownedCD,
				want: nil,
			},
			"ownerReference UID mismatch with workload-uid label": {
				cd:   mismatchedOwnerCD,
				want: nil,
			},
		}
		for name, tc := range testCases {
			t.Run(name, func(t *testing.T) {
				got := mapComputeDomainToWorkload(t.Context(), tc.cd)
				if diff := cmp.Diff(tc.want, got); diff != "" {
					t.Errorf("unexpected mapped requests (-want,+got):\n%s", diff)
				}
			})
		}
	})

	t.Run("mapResourceClaimTemplateToWorkload", func(t *testing.T) {
		testCases := map[string]struct {
			rct  *resourcev1.ResourceClaimTemplate
			want []reconcile.Request
		}{
			"matching ComputeDomain UID maps to owner Workload": {
				rct: utiltesting.MakeResourceClaimTemplate(testComputeDomainName, testWorkloadNamespace).
					ComputeDomainUID("cd-uid-1").
					WorkloadTarget().
					Obj(),
				want: []reconcile.Request{{
					Namespace: testWorkloadNamespace,
					Name:      testWorkloadName,
				}},
			},
			"unknown ComputeDomain UID returns empty": {
				rct: utiltesting.MakeResourceClaimTemplate("other", testWorkloadNamespace).
					ComputeDomainUID("cd-uid-unknown").
					WorkloadTarget().
					Obj(),
				want: []reconcile.Request{},
			},
			"missing label returns nil": {
				rct:  utiltesting.MakeResourceClaimTemplate("unlabeled", testWorkloadNamespace).Obj(),
				want: nil,
			},
		}
		for name, tc := range testCases {
			t.Run(name, func(t *testing.T) {
				got := r.mapResourceClaimTemplateToWorkload(t.Context(), tc.rct)
				if diff := cmp.Diff(tc.want, got, cmpopts.EquateEmpty()); diff != "" {
					t.Errorf("unexpected mapped requests (-want,+got):\n%s", diff)
				}
			})
		}
	})
}

func TestCheckFieldOwner(t *testing.T) {
	const prefixLen = len(constants.ControllerName) + 1
	exactName := kueue.AdmissionCheckReference(strings.Repeat("a", maxFieldManagerLen-prefixLen))
	longNameA := kueue.AdmissionCheckReference(strings.Repeat("b", maxFieldManagerLen))
	longNameB := kueue.AdmissionCheckReference(strings.Repeat("b", maxFieldManagerLen-1) + "c")

	testCases := map[string]struct {
		checkName kueue.AdmissionCheckReference
		want      string
		wantExact bool
	}{
		"short check name uses literal suffix": {
			checkName: testACName,
			want:      constants.ControllerName + "/" + string(testACName),
			wantExact: true,
		},
		"exact 128-char boundary is preserved without hashing": {
			checkName: exactName,
			want:      constants.ControllerName + "/" + string(exactName),
			wantExact: true,
		},
		"over-limit name is deterministically truncated with hash suffix": {
			checkName: longNameA,
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			got := checkFieldOwner(tc.checkName)
			if len(got) > maxFieldManagerLen {
				t.Errorf("len(checkFieldOwner(%q)) = %d, want <= %d", tc.checkName, len(got), maxFieldManagerLen)
			}
			if tc.wantExact {
				if diff := cmp.Diff(tc.want, got); diff != "" {
					t.Errorf("checkFieldOwner() mismatch (-want,+got):\n%s", diff)
				}
				return
			}
			if len(got) != maxFieldManagerLen {
				t.Errorf("truncated len(checkFieldOwner()) = %d, want %d", len(got), maxFieldManagerLen)
			}
			if got != checkFieldOwner(tc.checkName) {
				t.Errorf("checkFieldOwner() is not deterministic for %q", tc.checkName)
			}
			if got == checkFieldOwner(longNameB) {
				t.Errorf("distinct long names produced identical field owners: %q", got)
			}
		})
	}
}

func TestWorkloadAdmissionCheckPredicate(t *testing.T) {
	now := time.Date(2026, 2, 3, 4, 5, 6, 0, time.UTC)
	managed := utiltesting.MakeAdmissionCheck(string(testACName)).ControllerName(constants.ControllerName)
	foreign := utiltesting.MakeAdmissionCheck(string(testACName)).ControllerName("example.io/other")
	pred := workloadAdmissionCheckPredicate()

	testCases := map[string]struct {
		eventKind predicateEventKind
		oldObj    *kueue.AdmissionCheck
		obj       *kueue.AdmissionCheck
		want      bool
	}{
		"create owned active check triggers": {
			eventKind: predicateEventCreate,
			obj:       managed.Clone().Obj(),
			want:      true,
		},
		"create foreign check is ignored": {
			eventKind: predicateEventCreate,
			obj:       foreign.Clone().Obj(),
			want:      false,
		},
		"create deleting check is ignored": {
			eventKind: predicateEventCreate,
			obj:       managed.Clone().Finalizers("test/fin").DeletionTimestamp(now).Obj(),
			want:      false,
		},
		"update adding parameters triggers": {
			eventKind: predicateEventUpdate,
			oldObj:    managed.Clone().Obj(),
			obj:       managed.Clone().Parameters("example.io", "Config", "cfg").Obj(),
			want:      true,
		},
		"update removing parameters triggers": {
			eventKind: predicateEventUpdate,
			oldObj:    managed.Clone().Parameters("example.io", "Config", "cfg").Obj(),
			obj:       managed.Clone().Obj(),
			want:      true,
		},
		"update status only is ignored": {
			eventKind: predicateEventUpdate,
			oldObj:    managed.Clone().Obj(),
			obj:       managed.Clone().Condition(metav1.Condition{Type: kueue.AdmissionCheckActive, Status: metav1.ConditionTrue}).Obj(),
			want:      false,
		},
		"update becoming foreign is ignored": {
			eventKind: predicateEventUpdate,
			oldObj:    managed.Clone().Obj(),
			obj:       foreign.Clone().Obj(),
			want:      false,
		},
		"delete owned AdmissionCheck triggers": {
			eventKind: predicateEventDelete,
			obj:       managed.Clone().Obj(),
			want:      true,
		},
		"delete foreign AdmissionCheck is ignored": {
			eventKind: predicateEventDelete,
			obj:       foreign.Clone().Obj(),
			want:      false,
		},
		"generic AdmissionCheck event is ignored": {
			eventKind: predicateEventGeneric,
			obj:       managed.Clone().Obj(),
			want:      false,
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			var got bool
			switch tc.eventKind {
			case predicateEventCreate:
				got = pred.Create(event.TypedCreateEvent[*kueue.AdmissionCheck]{Object: tc.obj})
			case predicateEventUpdate:
				got = pred.Update(event.TypedUpdateEvent[*kueue.AdmissionCheck]{ObjectOld: tc.oldObj, ObjectNew: tc.obj})
			case predicateEventDelete:
				got = pred.Delete(event.TypedDeleteEvent[*kueue.AdmissionCheck]{Object: tc.obj})
			case predicateEventGeneric:
				got = pred.Generic(event.TypedGenericEvent[*kueue.AdmissionCheck]{Object: tc.obj})
			default:
				t.Fatalf("unknown eventKind %d", tc.eventKind)
			}
			if got != tc.want {
				t.Errorf("workloadAdmissionCheckPredicate() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestMapAdmissionCheckToWorkloads(t *testing.T) {
	now := time.Date(2026, 2, 3, 4, 5, 6, 0, time.UTC)
	scheme := runtime.NewScheme()
	if err := kueue.AddToScheme(scheme); err != nil {
		t.Fatalf("failed to add kueue scheme: %v", err)
	}

	eligiblePending := utiltesting.MakeWorkload("wl-eligible", testWorkloadNamespace).
		ReserveQuotaAt(utiltesting.MakeAdmission("cq").Obj(), now).
		AdmissionChecks(utiltesting.MakeAdmissionCheckState(testACName).Obj()).
		Obj()
	ineligible := utiltesting.MakeWorkload("wl-no-quota", testWorkloadNamespace).
		AdmissionChecks(utiltesting.MakeAdmissionCheckState(testACName).Obj()).
		Obj()
	ready := utiltesting.MakeWorkload("wl-ready", testWorkloadNamespace).
		ReserveQuotaAt(utiltesting.MakeAdmission("cq").Obj(), now).
		AdmissionChecks(utiltesting.MakeAdmissionCheckState(testACName).State(kueue.CheckStateReady).Obj()).
		Obj()
	unrelated := utiltesting.MakeWorkload("wl-other", testWorkloadNamespace).
		ReserveQuotaAt(utiltesting.MakeAdmission("cq").Obj(), now).
		AdmissionChecks(utiltesting.MakeAdmissionCheckState(otherACName).Obj()).
		Obj()

	fakeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithIndex(&kueue.Workload{}, workloadAdmissionCheckIndexKey, indexWorkloadByAdmissionCheck).
		WithObjects(eligiblePending, ineligible, ready, unrelated).
		Build()

	r := NewWorkloadReconciler(fakeClient, fakeClient, nil, sets.New(testGPUResourceName))
	got := r.mapAdmissionCheckToWorkloads(t.Context(), utiltesting.MakeAdmissionCheck(string(testACName)).Obj())
	want := []reconcile.Request{{Namespace: testWorkloadNamespace, Name: "wl-eligible"}}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("mapAdmissionCheckToWorkloads() mismatch (-want,+got):\n%s", diff)
	}
	if diff := cmp.Diff([]reconcile.Request(nil), r.mapAdmissionCheckToWorkloads(t.Context(), nil)); diff != "" {
		t.Errorf("mapAdmissionCheckToWorkloads(nil) mismatch (-want,+got):\n%s", diff)
	}
}

func TestRetryRequeueAfterSeconds(t *testing.T) {
	testCases := map[string]struct {
		retryCount *int32
		want       int32
	}{
		"nil":      {retryCount: nil, want: 60},
		"negative": {retryCount: new(int32(-1)), want: 60},
		"zero":     {retryCount: new(int32(0)), want: 60},
		"one":      {retryCount: new(int32(1)), want: 120},
		"two":      {retryCount: new(int32(2)), want: 240},
		"five":     {retryCount: new(int32(5)), want: 1920},
		"six":      {retryCount: new(int32(6)), want: 3600},
		"maxInt32": {retryCount: new(int32(math.MaxInt32)), want: 3600},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			if diff := cmp.Diff(tc.want, retryRequeueAfterSeconds(tc.retryCount)); diff != "" {
				t.Errorf("retryRequeueAfterSeconds() mismatch (-want,+got):\n%s", diff)
			}
		})
	}
}
