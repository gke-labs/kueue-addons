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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	nvv1beta1 "sigs.k8s.io/dra-driver-nvidia-gpu/api/nvidia.com/resource/v1beta1"

	utiltesting "github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/internal/util/testing"
)

func TestDeleteComputeDomain(t *testing.T) {
	const (
		ns     = "default"
		cdName = "helper-cd-1"
		cdUID  = types.UID("helper-cd-uid-1")
	)
	errDeleteFailed := errors.New("delete failed")
	baseCD := utiltesting.MakeComputeDomain(cdName, ns).UID(cdUID)
	wantUID := cdUID

	testCases := map[string]struct {
		objects           []client.Object
		target            *nvv1beta1.ComputeDomain
		deleteErr         error
		wantDeleted       bool
		wantErr           error
		wantPreconditions *metav1.Preconditions
		wantRemaining     []string
	}{
		"deletes ComputeDomain with UID precondition when UID is set": {
			objects:           []client.Object{baseCD.Clone().Obj()},
			target:            baseCD.Clone().Obj(),
			wantDeleted:       true,
			wantPreconditions: &metav1.Preconditions{UID: &wantUID},
		},
		"deletes ComputeDomain without UID precondition when UID is empty": {
			objects:     []client.Object{utiltesting.MakeComputeDomain("cd-no-uid", ns).Obj()},
			target:      utiltesting.MakeComputeDomain("cd-no-uid", ns).Obj(),
			wantDeleted: true,
		},
		"returns false and nil when ComputeDomain is NotFound": {
			target:            baseCD.Clone().Obj(),
			wantDeleted:       false,
			wantPreconditions: &metav1.Preconditions{UID: &wantUID},
		},
		"returns error when delete fails": {
			objects:           []client.Object{baseCD.Clone().Obj()},
			target:            baseCD.Clone().Obj(),
			deleteErr:         errDeleteFailed,
			wantDeleted:       false,
			wantErr:           errDeleteFailed,
			wantPreconditions: &metav1.Preconditions{UID: &wantUID},
			wantRemaining:     []string{cdName},
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			scheme := runtime.NewScheme()
			if err := nvv1beta1.AddToScheme(scheme); err != nil {
				t.Fatalf("failed to add nvv1beta1 scheme: %v", err)
			}

			var gotPreconditions *metav1.Preconditions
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
						gotPreconditions = deleteOpts.Preconditions
						if tc.deleteErr != nil {
							return tc.deleteErr
						}
						return c.Delete(ctx, obj, opts...)
					},
				}).
				Build()

			gotDeleted, gotErr := deleteComputeDomain(t.Context(), fakeClient, tc.target)
			if diff := cmp.Diff(tc.wantErr, gotErr, cmpopts.EquateErrors()); diff != "" {
				t.Fatalf("unexpected deleteComputeDomain() error (-want,+got):\n%s", diff)
			}
			if gotDeleted != tc.wantDeleted {
				t.Errorf("deleteComputeDomain() deleted = %v, want %v", gotDeleted, tc.wantDeleted)
			}
			if diff := cmp.Diff(tc.wantPreconditions, gotPreconditions); diff != "" {
				t.Errorf("unexpected Delete() preconditions (-want,+got):\n%s", diff)
			}

			gotList := &nvv1beta1.ComputeDomainList{}
			if err := fakeClient.List(t.Context(), gotList, client.InNamespace(ns)); err != nil {
				t.Fatalf("failed to list ComputeDomains: %v", err)
			}
			gotNames := make([]string, 0, len(gotList.Items))
			for i := range gotList.Items {
				gotNames = append(gotNames, gotList.Items[i].Name)
			}
			if diff := cmp.Diff(tc.wantRemaining, gotNames, cmpopts.EquateEmpty()); diff != "" {
				t.Errorf("unexpected remaining ComputeDomains (-want,+got):\n%s", diff)
			}
		})
	}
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

	active1 := utiltesting.MakeComputeDomain(cdName1, ns).UID(uid1)
	active2 := utiltesting.MakeComputeDomain(cdName2, ns).UID(uid2)
	deleting := utiltesting.MakeComputeDomain(cdDel, ns).
		UID(uidDel).
		Finalizers("test/finalizer").
		DeletionTimestamp(now)

	testCases := map[string]struct {
		objects        []client.Object
		targets        []*nvv1beta1.ComputeDomain
		deleteErr      error
		wantErr        error
		wantRemaining  []string
		wantDeletedUID []types.UID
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
		},
		"returns wrapped error when delete fails": {
			objects: []client.Object{
				active1.Clone().Obj(),
			},
			targets: []*nvv1beta1.ComputeDomain{
				active1.Clone().Obj(),
			},
			deleteErr:      errDeleteFailed,
			wantErr:        errDeleteFailed,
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

			gotErr := deleteActiveComputeDomains(t.Context(), fakeClient, tc.targets, "unneeded")
			if diff := cmp.Diff(tc.wantErr, gotErr, cmpopts.EquateErrors()); diff != "" {
				t.Fatalf("unexpected deleteActiveComputeDomains() error (-want,+got):\n%s", diff)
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
