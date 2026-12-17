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
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	"github.com/prometheus/client_golang/prometheus/testutil"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	nvv1beta1 "sigs.k8s.io/dra-driver-nvidia-gpu/api/nvidia.com/resource/v1beta1"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	"sigs.k8s.io/kueue/pkg/util/roletracker"

	"github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/internal/metrics"
	utiltesting "github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/internal/util/testing"
)

// computeDomainCounters holds the values of the ComputeDomain lifecycle counters,
// for the leader replica role, that a test case expects after the call under test.
type computeDomainCounters struct {
	CreatedSuccess float64
	CreatedError   float64
	DeletedSuccess float64
	DeletedError   float64
	OrphansCleaned float64
}

func TestListComputeDomainsByWorkloadUID(t *testing.T) {
	const (
		nsA    = "ns-a"
		nsB    = "ns-b"
		wlUID1 = types.UID("wl-uid-1")
		wlUID2 = types.UID("wl-uid-2")
	)
	errListFailed := errors.New("list failed")

	allObjects := []client.Object{
		utiltesting.MakeComputeDomain("cd-a1", nsA).WorkloadUID(wlUID1).Obj(),
		utiltesting.MakeComputeDomain("cd-a2", nsA).WorkloadUID(wlUID1).Obj(),
		utiltesting.MakeComputeDomain("cd-a-other-wl", nsA).WorkloadUID(wlUID2).Obj(),
		utiltesting.MakeComputeDomain("cd-b1", nsB).WorkloadUID(wlUID1).Obj(),
		utiltesting.MakeComputeDomain("cd-a-unmanaged", nsA).Obj(),
	}

	testCases := map[string]struct {
		namespace string
		uid       types.UID
		listErr   error
		wantNames []string
		wantErr   error
	}{
		"filters ComputeDomains by namespace and workload UID": {
			namespace: nsA,
			uid:       wlUID1,
			wantNames: []string{"cd-a1", "cd-a2"},
		},
		"returns matching ComputeDomain in another namespace": {
			namespace: nsB,
			uid:       wlUID1,
			wantNames: []string{"cd-b1"},
		},
		"returns empty slice when no ComputeDomain matches": {
			namespace: nsB,
			uid:       wlUID2,
		},
		"wraps list error": {
			namespace: nsA,
			uid:       wlUID1,
			listErr:   errListFailed,
			wantErr:   errListFailed,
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
				WithObjects(allObjects...).
				WithIndex(&nvv1beta1.ComputeDomain{}, computeDomainWorkloadUIDIndexKey, indexComputeDomainByWorkloadUID).
				WithInterceptorFuncs(interceptor.Funcs{
					List: func(
						ctx context.Context,
						c client.WithWatch,
						list client.ObjectList,
						opts ...client.ListOption,
					) error {
						if tc.listErr != nil {
							return tc.listErr
						}
						return c.List(ctx, list, opts...)
					},
				}).
				Build()

			gotCDs, gotErr := listComputeDomainsByWorkloadUID(t.Context(), fakeClient, tc.namespace, tc.uid)
			if diff := cmp.Diff(tc.wantErr, gotErr, cmpopts.EquateErrors()); diff != "" {
				t.Fatalf("unexpected listComputeDomainsByWorkloadUID() error (-want,+got):\n%s", diff)
			}
			gotNames := make([]string, 0, len(gotCDs))
			for i := range gotCDs {
				gotNames = append(gotNames, gotCDs[i].Name)
			}
			if diff := cmp.Diff(
				tc.wantNames,
				gotNames,
				cmpopts.EquateEmpty(),
				cmpopts.SortSlices(func(a, b string) bool { return a < b }),
			); diff != "" {
				t.Errorf("unexpected ComputeDomain names (-want,+got):\n%s", diff)
			}
		})
	}
}

func TestListComputeDomainsByWorkloadUIDLabel(t *testing.T) {
	const (
		nsA    = "ns-a"
		nsB    = "ns-b"
		wlUID1 = types.UID("wl-uid-1")
		wlUID2 = types.UID("wl-uid-2")
	)
	errListFailed := errors.New("list failed")

	allObjects := []client.Object{
		utiltesting.MakeComputeDomain("cd-a1", nsA).WorkloadUID(wlUID1).Obj(),
		utiltesting.MakeComputeDomain("cd-a2", nsA).WorkloadUID(wlUID1).Obj(),
		utiltesting.MakeComputeDomain("cd-a-other-wl", nsA).WorkloadUID(wlUID2).Obj(),
		utiltesting.MakeComputeDomain("cd-b1", nsB).WorkloadUID(wlUID1).Obj(),
		utiltesting.MakeComputeDomain("cd-a-unmanaged", nsA).Obj(),
	}

	testCases := map[string]struct {
		namespace string
		uid       types.UID
		listErr   error
		wantNames []string
		wantErr   error
	}{
		"filters ComputeDomains by namespace and workload UID": {
			namespace: nsA,
			uid:       wlUID1,
			wantNames: []string{"cd-a1", "cd-a2"},
		},
		"returns matching ComputeDomain in another namespace": {
			namespace: nsB,
			uid:       wlUID1,
			wantNames: []string{"cd-b1"},
		},
		"returns empty slice when no ComputeDomain matches": {
			namespace: nsB,
			uid:       wlUID2,
		},
		"wraps list error": {
			namespace: nsA,
			uid:       wlUID1,
			listErr:   errListFailed,
			wantErr:   errListFailed,
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			scheme := runtime.NewScheme()
			if err := nvv1beta1.AddToScheme(scheme); err != nil {
				t.Fatalf("failed to add nvv1beta1 scheme: %v", err)
			}

			// Deliberately omit WithIndex to verify the uncached label-selector path.
			fakeReader := fake.NewClientBuilder().
				WithScheme(scheme).
				WithObjects(allObjects...).
				WithInterceptorFuncs(interceptor.Funcs{
					List: func(
						ctx context.Context,
						c client.WithWatch,
						list client.ObjectList,
						opts ...client.ListOption,
					) error {
						if tc.listErr != nil {
							return tc.listErr
						}
						return c.List(ctx, list, opts...)
					},
				}).
				Build()

			gotCDs, gotErr := listComputeDomainsByWorkloadUIDLabel(t.Context(), fakeReader, tc.namespace, tc.uid)
			if diff := cmp.Diff(tc.wantErr, gotErr, cmpopts.EquateErrors()); diff != "" {
				t.Fatalf("unexpected listComputeDomainsByWorkloadUIDLabel() error (-want,+got):\n%s", diff)
			}
			gotNames := make([]string, 0, len(gotCDs))
			for i := range gotCDs {
				gotNames = append(gotNames, gotCDs[i].Name)
			}
			if diff := cmp.Diff(
				tc.wantNames,
				gotNames,
				cmpopts.EquateEmpty(),
				cmpopts.SortSlices(func(a, b string) bool { return a < b }),
			); diff != "" {
				t.Errorf("unexpected ComputeDomain names (-want,+got):\n%s", diff)
			}
		})
	}
}

func TestDeleteActiveComputeDomains(t *testing.T) {
	const (
		ns      = "default"
		cdName1 = "active-cd-1"
		cdName2 = "active-cd-2"
		cdDel   = "deleting-cd"
		uid1    = types.UID("active-uid-1")
		uid2    = types.UID("active-uid-2")
		uidDel  = types.UID("deleting-uid-3")
	)
	now := time.Date(2026, 1, 2, 3, 10, 0, 0, time.UTC)
	errDeleteFailed := errors.New("delete failed")
	errUIDConflict := apierrors.NewConflict(
		nvv1beta1.Resource("computedomains"),
		cdName1,
		errors.New("UID precondition failed"),
	)

	wl := utiltesting.MakeWorkload("train", ns).Obj()
	active1 := utiltesting.MakeComputeDomain(cdName1, ns).UID(uid1)
	active2 := utiltesting.MakeComputeDomain(cdName2, ns).UID(uid2)
	noUID := utiltesting.MakeComputeDomain("active-cd-no-uid", ns)
	deleting := utiltesting.MakeComputeDomain(cdDel, ns).
		UID(uidDel).
		Finalizers("test/finalizer").
		DeletionTimestamp(now)

	testCases := map[string]struct {
		objects        []client.Object
		targets        []*nvv1beta1.ComputeDomain
		nilRecorder    bool
		deleteErr      error
		wantErr        error
		wantRemaining  []string
		wantDeletedUID []types.UID
		wantDeletedRV  []string
		wantEvents     []string
		wantCounters   computeDomainCounters
	}{
		"deletes active ComputeDomains and skips deleting ones": {
			objects: []client.Object{
				active1.Clone().Obj(),
				deleting.Clone().Obj(),
				active2.Clone().Obj(),
			},
			targets: []*nvv1beta1.ComputeDomain{
				active1.Clone().Obj(),
				deleting.Clone().Obj(),
				active2.Clone().Obj(),
			},
			wantRemaining:  []string{cdDel},
			wantDeletedUID: []types.UID{uid1, uid2},
			wantEvents: []string{
				"Normal ComputeDomainDeleted Deleted ComputeDomain " + cdName1,
				"Normal ComputeDomainDeleted Deleted ComputeDomain " + cdName2,
			},
			wantCounters: computeDomainCounters{DeletedSuccess: 2},
		},
		"deletes ComputeDomain without UID precondition when UID is empty": {
			objects: []client.Object{
				noUID.Clone().Obj(),
			},
			targets: []*nvv1beta1.ComputeDomain{
				noUID.Clone().Obj(),
			},
			wantEvents: []string{
				"Normal ComputeDomainDeleted Deleted ComputeDomain active-cd-no-uid",
			},
			wantCounters: computeDomainCounters{DeletedSuccess: 1},
		},
		"deletes ComputeDomain with nil recorder without panicking": {
			objects: []client.Object{
				active1.Clone().Obj(),
			},
			targets: []*nvv1beta1.ComputeDomain{
				active1.Clone().Obj(),
			},
			nilRecorder:    true,
			wantDeletedUID: []types.UID{uid1},
			wantCounters:   computeDomainCounters{DeletedSuccess: 1},
		},
		"ignores NotFound and deletes remaining active ComputeDomains": {
			objects: []client.Object{
				active2.Clone().Obj(),
			},
			targets: []*nvv1beta1.ComputeDomain{
				active1.Clone().Obj(),
				active2.Clone().Obj(),
			},
			wantDeletedUID: []types.UID{uid1, uid2},
			wantEvents: []string{
				"Normal ComputeDomainDeleted Deleted ComputeDomain " + cdName2,
			},
			wantCounters: computeDomainCounters{DeletedSuccess: 1},
		},
		"returns wrapped error when delete fails": {
			objects: []client.Object{
				active1.Clone().Obj(),
				active2.Clone().Obj(),
			},
			targets: []*nvv1beta1.ComputeDomain{
				active1.Clone().Obj(),
				active2.Clone().Obj(),
			},
			deleteErr:      errDeleteFailed,
			wantErr:        errDeleteFailed,
			wantRemaining:  []string{cdName1, cdName2},
			wantDeletedUID: []types.UID{uid1},
			wantEvents: []string{
				"Warning ComputeDomainDeleteFailed Failed to delete ComputeDomain " + cdName1 + ": delete failed",
			},
			wantCounters: computeDomainCounters{DeletedError: 1},
		},
		"returns UID precondition conflict without counting or emitting an Event": {
			objects: []client.Object{
				active1.Clone().Obj(),
			},
			targets: []*nvv1beta1.ComputeDomain{
				active1.Clone().Obj(),
			},
			deleteErr:      errUIDConflict,
			wantErr:        errUIDConflict,
			wantRemaining:  []string{cdName1},
			wantDeletedUID: []types.UID{uid1},
		},
		"sets ResourceVersion precondition for ComputeDomain without finalizers": {
			objects: []client.Object{
				active1.Clone().ResourceVersion("10").Obj(),
			},
			targets: []*nvv1beta1.ComputeDomain{
				active1.Clone().ResourceVersion("10").Obj(),
			},
			wantDeletedUID: []types.UID{uid1},
			wantDeletedRV:  []string{"10"},
			wantEvents: []string{
				"Normal ComputeDomainDeleted Deleted ComputeDomain " + cdName1,
			},
			wantCounters: computeDomainCounters{DeletedSuccess: 1},
		},
		"omits ResourceVersion precondition for ComputeDomain with finalizers": {
			objects: []client.Object{
				active1.Clone().ResourceVersion("10").Finalizers("test/finalizer").Obj(),
			},
			targets: []*nvv1beta1.ComputeDomain{
				active1.Clone().ResourceVersion("10").Finalizers("test/finalizer").Obj(),
			},
			wantRemaining:  []string{cdName1},
			wantDeletedUID: []types.UID{uid1},
			wantEvents: []string{
				"Normal ComputeDomainDeleted Deleted ComputeDomain " + cdName1,
			},
			wantCounters: computeDomainCounters{DeletedSuccess: 1},
		},
		"returns ResourceVersion precondition conflict without counting or emitting an Event when a finalizer was added after the read": {
			objects: []client.Object{
				active1.Clone().ResourceVersion("11").Finalizers("test/finalizer").Obj(),
			},
			targets: []*nvv1beta1.ComputeDomain{
				active1.Clone().ResourceVersion("10").Obj(),
			},
			// Non-conflict errors increment DeletedError and emit a Warning Event, so empty
			// wantCounters and wantEvents verify the fake apiserver returned a Conflict error.
			wantErr:        cmpopts.AnyError,
			wantRemaining:  []string{cdName1},
			wantDeletedUID: []types.UID{uid1},
			wantDeletedRV:  []string{"10"},
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			scheme := runtime.NewScheme()
			if err := nvv1beta1.AddToScheme(scheme); err != nil {
				t.Fatalf("failed to add nvv1beta1 scheme: %v", err)
			}

			var (
				gotDeletedUIDs []types.UID
				gotDeletedRVs  []string
			)
			fakeClient := fake.NewClientBuilder().
				WithScheme(scheme).
				WithObjects(tc.objects...).
				WithInterceptorFuncs(interceptor.Funcs{
					Delete: func(
						ctx context.Context,
						c client.WithWatch,
						obj client.Object,
						opts ...client.DeleteOption,
					) error {
						var deleteOpts client.DeleteOptions
						deleteOpts.ApplyOptions(opts)
						if deleteOpts.Preconditions != nil {
							if deleteOpts.Preconditions.UID != nil {
								gotDeletedUIDs = append(gotDeletedUIDs, *deleteOpts.Preconditions.UID)
							}
							if deleteOpts.Preconditions.ResourceVersion != nil {
								gotDeletedRVs = append(gotDeletedRVs, *deleteOpts.Preconditions.ResourceVersion)
							}
						}
						if tc.deleteErr != nil {
							return tc.deleteErr
						}
						return c.Delete(ctx, obj, opts...)
					},
				}).
				Build()

			var (
				fakeRecorder *events.FakeRecorder
				recorder     events.EventRecorder
			)
			if !tc.nilRecorder {
				fakeRecorder = events.NewFakeRecorder(len(tc.targets))
				recorder = fakeRecorder
			}
			metrics.ComputeDomainsCreatedTotal.Reset()
			metrics.ComputeDomainsDeletedTotal.Reset()
			metrics.OrphansCleanedTotal.Reset()

			// A role that is not the default shows that the role tracker reaches the metrics.
			roleTracker := roletracker.NewFakeRoleTracker(roletracker.RoleLeader)

			gotErr := deleteActiveComputeDomains(t.Context(), fakeClient, recorder, wl, tc.targets, "unneeded", roleTracker)
			if diff := cmp.Diff(tc.wantErr, gotErr, cmpopts.EquateErrors()); diff != "" {
				t.Fatalf("unexpected deleteActiveComputeDomains() error (-want,+got):\n%s", diff)
			}

			var gotEvents []string
			if fakeRecorder != nil {
				close(fakeRecorder.Events)
				for ev := range fakeRecorder.Events {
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
			if diff := cmp.Diff(tc.wantDeletedUID, gotDeletedUIDs, cmpopts.EquateEmpty()); diff != "" {
				t.Errorf("unexpected deleted ComputeDomain UID preconditions (-want,+got):\n%s", diff)
			}
			if diff := cmp.Diff(tc.wantDeletedRV, gotDeletedRVs, cmpopts.EquateEmpty()); diff != "" {
				t.Errorf("unexpected deleted ComputeDomain ResourceVersion preconditions (-want,+got):\n%s", diff)
			}

			gotList := &nvv1beta1.ComputeDomainList{}
			if err := fakeClient.List(t.Context(), gotList, client.InNamespace(ns)); err != nil {
				t.Fatalf("failed to list ComputeDomains: %v", err)
			}
			gotNames := make([]string, 0, len(gotList.Items))
			for i := range gotList.Items {
				gotNames = append(gotNames, gotList.Items[i].Name)
			}
			if diff := cmp.Diff(
				tc.wantRemaining,
				gotNames,
				cmpopts.EquateEmpty(),
				cmpopts.SortSlices(func(a, b string) bool { return a < b }),
			); diff != "" {
				t.Errorf("unexpected remaining ComputeDomains (-want,+got):\n%s", diff)
			}
		})
	}
}

func TestComputeDomainAge(t *testing.T) {
	now := time.Date(2026, 1, 2, 3, 10, 0, 0, time.UTC)
	baseCD := utiltesting.MakeComputeDomain("cd-age", "default")

	testCases := map[string]struct {
		cd   *nvv1beta1.ComputeDomain
		want time.Duration
	}{
		"returns zero when creation timestamp is zero": {
			cd:   baseCD.Clone().Obj(),
			want: 0,
		},
		"returns zero when creation timestamp is in the future": {
			cd:   baseCD.Clone().CreationTimestamp(now.Add(15 * time.Second)).Obj(),
			want: 0,
		},
		"returns elapsed duration since creation timestamp": {
			cd:   baseCD.Clone().CreationTimestamp(now.Add(-12 * time.Second)).Obj(),
			want: 12 * time.Second,
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			got := computeDomainAge(tc.cd, now)
			if diff := cmp.Diff(tc.want, got); diff != "" {
				t.Errorf("unexpected computeDomainAge() duration (-want,+got):\n%s", diff)
			}
		})
	}
}

func TestComputeActivationKey(t *testing.T) {
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	nowSubSec := now.Add(500 * time.Millisecond)
	later := now.Add(time.Second)
	checkName := kueue.AdmissionCheckReference("compute-domain")
	otherCheckName := kueue.AdmissionCheckReference("other-check")

	baseCheck := utiltesting.MakeAdmissionCheckState(checkName).
		LastTransitionTime(now).
		Obj()
	baseWL := utiltesting.MakeWorkload("wl-activation", "default").
		ResourceVersion("100").
		ReserveQuotaAt(utiltesting.MakeAdmission("cq-a").Obj(), now).
		AdmissionChecks(baseCheck).
		Obj()

	withLabels := utiltesting.FromWorkload(baseWL).Obj()
	withLabels.Labels = map[string]string{"app": "gpu-job"}
	withLabels.Annotations = map[string]string{"note": "updated"}

	wlRequeueNow := utiltesting.FromWorkload(baseWL).RequeueState(2, &now).Obj()
	wlRequeueLater := utiltesting.FromWorkload(baseWL).RequeueState(2, &later).Obj()

	testCases := map[string]struct {
		wlA      *kueue.Workload
		checkA   *kueue.AdmissionCheckState
		wlB      *kueue.Workload
		checkB   *kueue.AdmissionCheckState
		wantSame bool
	}{
		"unchanged on ResourceVersion bump": {
			wlA:      baseWL,
			checkA:   &baseCheck,
			wlB:      utiltesting.FromWorkload(baseWL).ResourceVersion("101").Obj(),
			checkB:   &baseCheck,
			wantSame: true,
		},
		"unchanged on label and annotation edits": {
			wlA:      baseWL,
			checkA:   &baseCheck,
			wlB:      withLabels,
			checkB:   &baseCheck,
			wantSame: true,
		},
		"unchanged on PodsReady condition update": {
			wlA:    baseWL,
			checkA: &baseCheck,
			wlB: utiltesting.FromWorkload(baseWL).Condition(metav1.Condition{
				Type:               kueue.WorkloadPodsReady,
				Status:             metav1.ConditionTrue,
				Reason:             kueue.WorkloadPodsReady,
				LastTransitionTime: metav1.NewTime(later),
			}).Obj(),
			checkB:   &baseCheck,
			wantSame: true,
		},
		"unchanged when another AdmissionCheck is added or updated": {
			wlA:    baseWL,
			checkA: &baseCheck,
			wlB: utiltesting.FromWorkload(baseWL).AdmissionChecks(
				baseCheck,
				utiltesting.MakeAdmissionCheckState(otherCheckName).
					State(kueue.CheckStateReady).
					LastTransitionTime(later).
					Obj(),
			).Obj(),
			checkB:   &baseCheck,
			wantSame: true,
		},
		"unchanged when only check Message changes": {
			wlA:    baseWL,
			checkA: &baseCheck,
			wlB:    baseWL,
			checkB: new(utiltesting.MakeAdmissionCheckState(checkName).
				LastTransitionTime(now).
				Message("waiting").
				Obj()),
			wantSame: true,
		},
		"unchanged when RequeueState.RequeueAt changes with same Count": {
			wlA:      wlRequeueNow,
			checkA:   &baseCheck,
			wlB:      wlRequeueLater,
			checkB:   &baseCheck,
			wantSame: true,
		},
		"unchanged when QuotaReserved timestamp differs only in nanoseconds": {
			wlA:    baseWL,
			checkA: &baseCheck,
			wlB: utiltesting.FromWorkload(baseWL).
				RemoveCondition(kueue.WorkloadQuotaReserved).
				ReserveQuotaAt(utiltesting.MakeAdmission("cq-a").Obj(), nowSubSec).
				Obj(),
			checkB:   &baseCheck,
			wantSame: true,
		},
		"changed when SchedulingStats.Evictions total increases with identical timestamps": {
			wlA:      baseWL,
			checkA:   &baseCheck,
			wlB:      utiltesting.FromWorkload(baseWL).SchedulingStatsEviction(kueue.WorkloadEvictedByPreemption, "", 1).Obj(),
			checkB:   &baseCheck,
			wantSame: false,
		},
		"changed when RequeueState.Count increases": {
			wlA:      wlRequeueNow,
			checkA:   &baseCheck,
			wlB:      utiltesting.FromWorkload(baseWL).RequeueState(3, &now).Obj(),
			checkB:   &baseCheck,
			wantSame: false,
		},
		"changed when QuotaReserved.LastTransitionTime changes": {
			wlA:    baseWL,
			checkA: &baseCheck,
			wlB: utiltesting.FromWorkload(baseWL).
				RemoveCondition(kueue.WorkloadQuotaReserved).
				ReserveQuotaAt(utiltesting.MakeAdmission("cq-a").Obj(), later).
				Obj(),
			checkB:   &baseCheck,
			wantSame: false,
		},
		"changed when Evicted condition transitions from absent to False at identical timestamp": {
			wlA:      baseWL,
			checkA:   &baseCheck,
			wlB:      utiltesting.FromWorkload(baseWL).EvictedFalseAt(now).Obj(),
			checkB:   &baseCheck,
			wantSame: false,
		},
		"changed when Evicted.LastTransitionTime changes": {
			wlA:      utiltesting.FromWorkload(baseWL).EvictedFalseAt(now).Obj(),
			checkA:   &baseCheck,
			wlB:      utiltesting.FromWorkload(baseWL).EvictedFalseAt(later).Obj(),
			checkB:   &baseCheck,
			wantSame: false,
		},
		"changed when check.Name changes": {
			wlA:      baseWL,
			checkA:   &baseCheck,
			wlB:      baseWL,
			checkB:   new(utiltesting.MakeAdmissionCheckState(otherCheckName).LastTransitionTime(now).Obj()),
			wantSame: false,
		},
		"changed when check.LastTransitionTime changes": {
			wlA:      baseWL,
			checkA:   &baseCheck,
			wlB:      baseWL,
			checkB:   new(utiltesting.MakeAdmissionCheckState(checkName).LastTransitionTime(later).Obj()),
			wantSame: false,
		},
		"changed when check.RetryCount increases": {
			wlA:      baseWL,
			checkA:   &baseCheck,
			wlB:      baseWL,
			checkB:   new(utiltesting.MakeAdmissionCheckState(checkName).LastTransitionTime(now).RetryCount(1).Obj()),
			wantSame: false,
		},
		"changed when Admission.ClusterQueue changes": {
			wlA:    baseWL,
			checkA: &baseCheck,
			wlB: utiltesting.FromWorkload(baseWL).
				ReserveQuotaAt(utiltesting.MakeAdmission("cq-b").Obj(), now).
				Obj(),
			checkB:   &baseCheck,
			wantSame: false,
		},
	}

	baseKey := ComputeActivationKey(baseWL, &baseCheck)
	if !strings.HasPrefix(baseKey, "v1:") {
		t.Fatalf("ComputeActivationKey() = %q, want prefix %q", baseKey, "v1:")
	}
	if baseKey == baseWL.ResourceVersion {
		t.Fatalf("ComputeActivationKey() = %q, must differ from raw ResourceVersion", baseKey)
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			keyA := ComputeActivationKey(tc.wlA, tc.checkA)
			keyB := ComputeActivationKey(tc.wlB, tc.checkB)
			if !strings.HasPrefix(keyA, "v1:") || !strings.HasPrefix(keyB, "v1:") {
				t.Fatalf("keys must carry v1 prefix: keyA=%q keyB=%q", keyA, keyB)
			}
			gotSame := keyA == keyB
			if gotSame != tc.wantSame {
				t.Errorf("ComputeActivationKey() equality = %v, want %v (keyA=%q keyB=%q)", gotSame, tc.wantSame, keyA, keyB)
			}
		})
	}
}
