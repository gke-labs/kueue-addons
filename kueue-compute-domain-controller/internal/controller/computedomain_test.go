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
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	"github.com/prometheus/client_golang/prometheus/testutil"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	nvv1beta1 "sigs.k8s.io/dra-driver-nvidia-gpu/api/nvidia.com/resource/v1beta1"
	"sigs.k8s.io/kueue/pkg/util/roletracker"

	"github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/internal/metrics"
	utiltesting "github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/internal/util/testing"
)

var testCDGroupResource = schema.GroupResource{Group: nvv1beta1.GroupName, Resource: "computedomains"}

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
		testCDGroupResource,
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
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			scheme := runtime.NewScheme()
			if err := nvv1beta1.AddToScheme(scheme); err != nil {
				t.Fatalf("failed to add nvv1beta1 scheme: %v", err)
			}

			var gotDeletedUIDs []types.UID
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
						if deleteOpts.Preconditions != nil && deleteOpts.Preconditions.UID != nil {
							gotDeletedUIDs = append(gotDeletedUIDs, *deleteOpts.Preconditions.UID)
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

func TestConflictTracker(t *testing.T) {
	keyA := types.NamespacedName{Namespace: "default", Name: "obj-a"}
	keyB := types.NamespacedName{Namespace: "default", Name: "obj-b"}
	errConflict := apierrors.NewConflict(
		testCDGroupResource,
		keyA.Name,
		errors.New("resourceVersion mismatch"),
	)

	type step struct {
		key        types.NamespacedName
		isReset    bool
		wantResult ctrl.Result
		wantErr    error
	}

	testCases := map[string]struct {
		maxRetries int
		steps      []step
		wantCounts map[types.NamespacedName]int
	}{
		"fast requeues up to maxRetries then returns error and clears entry": {
			maxRetries: 2,
			steps: []step{
				{key: keyA, wantResult: ctrl.Result{RequeueAfter: conflictRequeueDelay}},
				{key: keyA, wantResult: ctrl.Result{RequeueAfter: conflictRequeueDelay}},
				{key: keyA, wantErr: errConflict},
				// After clearing on overflow, a new conflict cycle starts fresh.
				{key: keyA, wantResult: ctrl.Result{RequeueAfter: conflictRequeueDelay}},
			},
			wantCounts: map[types.NamespacedName]int{keyA: 1},
		},
		"reset after a clean reconcile clears tracked count and prevents overflow": {
			maxRetries: 2,
			steps: []step{
				{key: keyA, wantResult: ctrl.Result{RequeueAfter: conflictRequeueDelay}},
				{key: keyA, wantResult: ctrl.Result{RequeueAfter: conflictRequeueDelay}},
				{key: keyA, isReset: true},
				{key: keyA, wantResult: ctrl.Result{RequeueAfter: conflictRequeueDelay}},
				{key: keyA, isReset: true},
			},
			wantCounts: map[types.NamespacedName]int{},
		},
		"tracks consecutive conflicts independently per key": {
			maxRetries: 1,
			steps: []step{
				{key: keyA, wantResult: ctrl.Result{RequeueAfter: conflictRequeueDelay}},
				{key: keyB, wantResult: ctrl.Result{RequeueAfter: conflictRequeueDelay}},
				{key: keyA, wantErr: errConflict},
				{key: keyB, isReset: true},
			},
			wantCounts: map[types.NamespacedName]int{},
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			tracker := newConflictTracker(tc.maxRetries)
			for i, s := range tc.steps {
				if s.isReset {
					tracker.reset(s.key)
					continue
				}
				gotResult, gotErr := tracker.handle(t.Context(), s.key, errConflict, "conflict")
				if diff := cmp.Diff(s.wantErr, gotErr, cmpopts.EquateErrors()); diff != "" {
					t.Fatalf("step %d: unexpected error (-want,+got):\n%s", i, diff)
				}
				if diff := cmp.Diff(s.wantResult, gotResult); diff != "" {
					t.Errorf("step %d: unexpected result (-want,+got):\n%s", i, diff)
				}
			}
			if diff := cmp.Diff(tc.wantCounts, tracker.counts); diff != "" {
				t.Errorf("unexpected remaining conflict counts (-want,+got):\n%s", diff)
			}
		})
	}
}
