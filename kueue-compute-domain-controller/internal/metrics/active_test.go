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

package metrics

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
	nvv1beta1 "sigs.k8s.io/dra-driver-nvidia-gpu/api/nvidia.com/resource/v1beta1"
	"sigs.k8s.io/kueue/pkg/util/roletracker"

	utiltesting "github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/internal/util/testing"
)

func TestActiveCollector(t *testing.T) {
	now := time.Now()

	testCases := map[string]struct {
		objects []client.Object
		tracker *roletracker.RoleTracker
		listErr error
		// listBlocks makes List wait until its context is done, as a cache that is not synced does.
		listBlocks bool
		// wantSamples holds the value of each sample that one scrape returns, by replica_role.
		wantSamples map[string]float64
	}{
		"no ComputeDomain": {
			wantSamples: map[string]float64{roletracker.RoleStandalone: 0},
		},
		"managed ComputeDomains in different namespaces": {
			objects: []client.Object{
				utiltesting.MakeComputeDomain("cd-a", "ns-1").WorkloadUID("wl-a").Obj(),
				utiltesting.MakeComputeDomain("cd-b", "ns-1").WorkloadUID("wl-b").Obj(),
				utiltesting.MakeComputeDomain("cd-c", "ns-2").WorkloadUID("wl-c").Obj(),
			},
			wantSamples: map[string]float64{roletracker.RoleStandalone: 3},
		},
		"leader reports the leader role": {
			objects: []client.Object{
				utiltesting.MakeComputeDomain("cd-a", "ns-1").WorkloadUID("wl-a").Obj(),
			},
			tracker:     roletracker.NewFakeRoleTracker(roletracker.RoleLeader),
			wantSamples: map[string]float64{roletracker.RoleLeader: 1},
		},
		"follower reports the follower role": {
			objects: []client.Object{
				utiltesting.MakeComputeDomain("cd-a", "ns-1").WorkloadUID("wl-a").Obj(),
			},
			tracker:     roletracker.NewFakeRoleTracker(roletracker.RoleFollower),
			wantSamples: map[string]float64{roletracker.RoleFollower: 1},
		},
		"ComputeDomain without the workload-uid label is not counted": {
			objects: []client.Object{
				utiltesting.MakeComputeDomain("managed", "ns-1").WorkloadUID("wl-a").Obj(),
				utiltesting.MakeComputeDomain("unmanaged", "ns-1").Obj(),
			},
			wantSamples: map[string]float64{roletracker.RoleStandalone: 1},
		},
		"ComputeDomain with an empty workload-uid label is not counted": {
			objects: []client.Object{
				utiltesting.MakeComputeDomain("managed", "ns-1").WorkloadUID("wl-a").Obj(),
				utiltesting.MakeComputeDomain("empty-uid", "ns-1").WorkloadUID("").Obj(),
			},
			wantSamples: map[string]float64{roletracker.RoleStandalone: 1},
		},
		"ComputeDomain that is being deleted is not counted": {
			objects: []client.Object{
				utiltesting.MakeComputeDomain("active", "ns-1").WorkloadUID("wl-a").Obj(),
				utiltesting.MakeComputeDomain("terminating", "ns-1").
					WorkloadUID("wl-b").
					Finalizers("test/finalizer").
					DeletionTimestamp(now).
					Obj(),
			},
			wantSamples: map[string]float64{roletracker.RoleStandalone: 1},
		},
		"List error gives no sample": {
			objects: []client.Object{
				utiltesting.MakeComputeDomain("cd-a", "ns-1").WorkloadUID("wl-a").Obj(),
			},
			listErr: errors.New("list failed"),
		},
		"List that blocks gives no sample after the timeout": {
			objects: []client.Object{
				utiltesting.MakeComputeDomain("cd-a", "ns-1").WorkloadUID("wl-a").Obj(),
			},
			listBlocks: true,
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
				WithInterceptorFuncs(interceptor.Funcs{
					List: func(
						ctx context.Context,
						c client.WithWatch,
						list client.ObjectList,
						opts ...client.ListOption,
					) error {
						if tc.listBlocks {
							<-ctx.Done()
							return ctx.Err()
						}
						if tc.listErr != nil {
							return tc.listErr
						}
						return c.List(ctx, list, opts...)
					},
				}).
				Build()

			collector := newActiveCollector(fakeClient, tc.tracker)
			if tc.listBlocks {
				collector.timeout = 10 * time.Millisecond
			}
			registry := prometheus.NewPedanticRegistry()
			registry.MustRegister(collector)

			families, err := registry.Gather()
			if err != nil {
				t.Fatalf("unexpected Gather() error: %v", err)
			}

			gotSamples := make(map[string]float64)
			for _, mf := range families {
				for _, m := range mf.GetMetric() {
					gotSamples[m.GetLabel()[0].GetValue()] = m.GetGauge().GetValue()
				}
			}
			if diff := cmp.Diff(tc.wantSamples, gotSamples, cmpopts.EquateEmpty()); diff != "" {
				t.Errorf("unexpected samples of the active gauge by replica_role (-want,+got):\n%s", diff)
			}
		})
	}
}

func TestActiveCollectorReadsRoleOnEachScrape(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := nvv1beta1.AddToScheme(scheme); err != nil {
		t.Fatalf("failed to add nvv1beta1 scheme: %v", err)
	}
	fakeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(utiltesting.MakeComputeDomain("cd-a", "ns-1").WorkloadUID("wl-a").Obj()).
		Build()
	elected := make(chan struct{})
	tracker := roletracker.NewRoleTracker(elected)
	registry := prometheus.NewPedanticRegistry()
	registry.MustRegister(newActiveCollector(fakeClient, tracker))

	wantFollower := `
# HELP computedomain_controller_active_computedomains The number of managed ComputeDomains that exist and are not being deleted.
# TYPE computedomain_controller_active_computedomains gauge
computedomain_controller_active_computedomains{replica_role="follower"} 1
`
	if err := testutil.GatherAndCompare(registry, strings.NewReader(wantFollower)); err != nil {
		t.Errorf("unexpected active gauge before the election: %v", err)
	}

	// Start returns at once, because the channel is closed.
	close(elected)
	tracker.Start(t.Context(), log)

	wantLeader := `
# HELP computedomain_controller_active_computedomains The number of managed ComputeDomains that exist and are not being deleted.
# TYPE computedomain_controller_active_computedomains gauge
computedomain_controller_active_computedomains{replica_role="leader"} 1
`
	if err := testutil.GatherAndCompare(registry, strings.NewReader(wantLeader)); err != nil {
		t.Errorf("unexpected active gauge after the election: %v", err)
	}
}

func TestRegisterActiveCollector(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := nvv1beta1.AddToScheme(scheme); err != nil {
		t.Fatalf("failed to add nvv1beta1 scheme: %v", err)
	}
	fakeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(utiltesting.MakeComputeDomain("cd-a", "ns-1").WorkloadUID("wl-a").Obj()).
		Build()

	RegisterActiveCollector(fakeClient, roletracker.NewFakeRoleTracker(roletracker.RoleLeader))
	// Unregister identifies a collector by its descriptors, so a new collector removes the registered one.
	t.Cleanup(func() { metrics.Registry.Unregister(newActiveCollector(fakeClient, nil)) })

	want := `
# HELP computedomain_controller_active_computedomains The number of managed ComputeDomains that exist and are not being deleted.
# TYPE computedomain_controller_active_computedomains gauge
computedomain_controller_active_computedomains{replica_role="leader"} 1
`
	if err := testutil.GatherAndCompare(
		metrics.Registry,
		strings.NewReader(want),
		"computedomain_controller_active_computedomains",
	); err != nil {
		t.Errorf("unexpected active gauge in the controller-runtime registry: %v", err)
	}
}
