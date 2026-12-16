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
	"math"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
	"sigs.k8s.io/kueue/pkg/util/roletracker"
)

func TestReportComputeDomainCreated(t *testing.T) {
	testCases := map[string]struct {
		results []Result
		tracker *roletracker.RoleTracker
		// wantRole is the replica_role value of the series that hold the reports.
		wantRole string
		want     map[Result]float64
	}{
		"one success without tracker": {
			results:  []Result{ResultSuccess},
			wantRole: roletracker.RoleStandalone,
			want:     map[Result]float64{ResultSuccess: 1, ResultError: 0},
		},
		"one error as leader": {
			results:  []Result{ResultError},
			tracker:  roletracker.NewFakeRoleTracker(roletracker.RoleLeader),
			wantRole: roletracker.RoleLeader,
			want:     map[Result]float64{ResultSuccess: 0, ResultError: 1},
		},
		"each result has its own counter": {
			results:  []Result{ResultSuccess, ResultError, ResultSuccess},
			tracker:  roletracker.NewFakeRoleTracker(roletracker.RoleFollower),
			wantRole: roletracker.RoleFollower,
			want:     map[Result]float64{ResultSuccess: 2, ResultError: 1},
		},
	}
	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			ComputeDomainsCreatedTotal.Reset()
			t.Cleanup(ComputeDomainsCreatedTotal.Reset)

			for _, result := range tc.results {
				ReportComputeDomainCreated(result, tc.tracker)
			}

			got := map[Result]float64{
				ResultSuccess: testutil.ToFloat64(
					ComputeDomainsCreatedTotal.WithLabelValues(string(ResultSuccess), tc.wantRole),
				),
				ResultError: testutil.ToFloat64(
					ComputeDomainsCreatedTotal.WithLabelValues(string(ResultError), tc.wantRole),
				),
			}
			if diff := cmp.Diff(tc.want, got); diff != "" {
				t.Errorf("unexpected computedomains_created_total values by result (-want,+got):\n%s", diff)
			}
			// The two series above are the only ones, so no report has a different role.
			if diff := cmp.Diff(2, testutil.CollectAndCount(ComputeDomainsCreatedTotal)); diff != "" {
				t.Errorf("unexpected number of computedomains_created_total series (-want,+got):\n%s", diff)
			}
		})
	}
}

func TestReportComputeDomainDeleted(t *testing.T) {
	testCases := map[string]struct {
		results []Result
		tracker *roletracker.RoleTracker
		// wantRole is the replica_role value of the series that hold the reports.
		wantRole string
		want     map[Result]float64
	}{
		"one success without tracker": {
			results:  []Result{ResultSuccess},
			wantRole: roletracker.RoleStandalone,
			want:     map[Result]float64{ResultSuccess: 1, ResultError: 0},
		},
		"one error as leader": {
			results:  []Result{ResultError},
			tracker:  roletracker.NewFakeRoleTracker(roletracker.RoleLeader),
			wantRole: roletracker.RoleLeader,
			want:     map[Result]float64{ResultSuccess: 0, ResultError: 1},
		},
		"each result has its own counter": {
			results:  []Result{ResultError, ResultSuccess, ResultError},
			tracker:  roletracker.NewFakeRoleTracker(roletracker.RoleFollower),
			wantRole: roletracker.RoleFollower,
			want:     map[Result]float64{ResultSuccess: 1, ResultError: 2},
		},
	}
	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			ComputeDomainsDeletedTotal.Reset()
			t.Cleanup(ComputeDomainsDeletedTotal.Reset)

			for _, result := range tc.results {
				ReportComputeDomainDeleted(result, tc.tracker)
			}

			got := map[Result]float64{
				ResultSuccess: testutil.ToFloat64(
					ComputeDomainsDeletedTotal.WithLabelValues(string(ResultSuccess), tc.wantRole),
				),
				ResultError: testutil.ToFloat64(
					ComputeDomainsDeletedTotal.WithLabelValues(string(ResultError), tc.wantRole),
				),
			}
			if diff := cmp.Diff(tc.want, got); diff != "" {
				t.Errorf("unexpected computedomains_deleted_total values by result (-want,+got):\n%s", diff)
			}
			// The two series above are the only ones, so no report has a different role.
			if diff := cmp.Diff(2, testutil.CollectAndCount(ComputeDomainsDeletedTotal)); diff != "" {
				t.Errorf("unexpected number of computedomains_deleted_total series (-want,+got):\n%s", diff)
			}
		})
	}
}

func TestReportOrphanCleaned(t *testing.T) {
	testCases := map[string]struct {
		orphanTypes []OrphanType
		tracker     *roletracker.RoleTracker
		// wantRole is the replica_role value of the series that holds the reports.
		wantRole string
		want     map[OrphanType]float64
	}{
		"one ComputeDomain without tracker": {
			orphanTypes: []OrphanType{OrphanTypeComputeDomain},
			wantRole:    roletracker.RoleStandalone,
			want:        map[OrphanType]float64{OrphanTypeComputeDomain: 1},
		},
		"two ComputeDomains as leader": {
			orphanTypes: []OrphanType{OrphanTypeComputeDomain, OrphanTypeComputeDomain},
			tracker:     roletracker.NewFakeRoleTracker(roletracker.RoleLeader),
			wantRole:    roletracker.RoleLeader,
			want:        map[OrphanType]float64{OrphanTypeComputeDomain: 2},
		},
	}
	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			OrphansCleanedTotal.Reset()
			t.Cleanup(OrphansCleanedTotal.Reset)

			for _, orphanType := range tc.orphanTypes {
				ReportOrphanCleaned(orphanType, tc.tracker)
			}

			got := map[OrphanType]float64{
				OrphanTypeComputeDomain: testutil.ToFloat64(
					OrphansCleanedTotal.WithLabelValues(string(OrphanTypeComputeDomain), tc.wantRole),
				),
			}
			if diff := cmp.Diff(tc.want, got); diff != "" {
				t.Errorf("unexpected orphans_cleaned_total values by type (-want,+got):\n%s", diff)
			}
			// The series above is the only one, so no report has a different role.
			if diff := cmp.Diff(1, testutil.CollectAndCount(OrphansCleanedTotal)); diff != "" {
				t.Errorf("unexpected number of orphans_cleaned_total series (-want,+got):\n%s", diff)
			}
		})
	}
}

func TestReportAdmissionCheckWaitTime(t *testing.T) {
	type observation struct {
		Name  string
		Role  string
		Count uint64
		Sum   float64
		// Bucket is the upper bound, in seconds, of the smallest bucket that counts the sample.
		Bucket float64
	}
	const metricName = "computedomain_controller_admission_check_wait_time_seconds"

	testCases := map[string]struct {
		waitTime time.Duration
		tracker  *roletracker.RoleTracker
		want     observation
	}{
		"negative wait time is recorded as zero": {
			waitTime: -5 * time.Second,
			want:     observation{Name: metricName, Role: roletracker.RoleStandalone, Count: 1, Sum: 0, Bucket: 1},
		},
		"less than a second without tracker": {
			waitTime: 300 * time.Millisecond,
			want:     observation{Name: metricName, Role: roletracker.RoleStandalone, Count: 1, Sum: 0.3, Bucket: 1},
		},
		"equal to a bucket bound as leader": {
			waitTime: 2500 * time.Millisecond,
			tracker:  roletracker.NewFakeRoleTracker(roletracker.RoleLeader),
			want:     observation{Name: metricName, Role: roletracker.RoleLeader, Count: 1, Sum: 2.5, Bucket: 2.5},
		},
		"tens of seconds as follower": {
			waitTime: 45 * time.Second,
			tracker:  roletracker.NewFakeRoleTracker(roletracker.RoleFollower),
			want:     observation{Name: metricName, Role: roletracker.RoleFollower, Count: 1, Sum: 45, Bucket: 80},
		},
		"minutes": {
			waitTime: 4 * time.Minute,
			want:     observation{Name: metricName, Role: roletracker.RoleStandalone, Count: 1, Sum: 240, Bucket: 320},
		},
		"more than the last bucket bound": {
			waitTime: 3 * time.Hour,
			want:     observation{Name: metricName, Role: roletracker.RoleStandalone, Count: 1, Sum: 10800, Bucket: math.Inf(1)},
		},
	}
	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			AdmissionCheckWaitTime.Reset()
			t.Cleanup(AdmissionCheckWaitTime.Reset)
			registry := prometheus.NewPedanticRegistry()
			registry.MustRegister(AdmissionCheckWaitTime)

			ReportAdmissionCheckWaitTime(tc.waitTime, tc.tracker)

			families, err := registry.Gather()
			if err != nil {
				t.Fatalf("unexpected Gather() error: %v", err)
			}
			if len(families) != 1 || len(families[0].GetMetric()) != 1 {
				t.Fatalf("want one histogram series, got families: %v", families)
			}
			metric := families[0].GetMetric()[0]
			got := observation{
				Name:   families[0].GetName(),
				Role:   metric.GetLabel()[0].GetValue(),
				Count:  metric.GetHistogram().GetSampleCount(),
				Sum:    metric.GetHistogram().GetSampleSum(),
				Bucket: math.Inf(1),
			}
			for _, bucket := range metric.GetHistogram().GetBucket() {
				if bucket.GetCumulativeCount() > 0 {
					got.Bucket = bucket.GetUpperBound()
					break
				}
			}
			if diff := cmp.Diff(tc.want, got); diff != "" {
				t.Errorf("unexpected observation (-want,+got):\n%s", diff)
			}
		})
	}
}

func TestGenerateExponentialBuckets(t *testing.T) {
	want := []float64{1, 2.5, 5, 10, 20, 40, 80, 160, 320, 640, 1280, 2560, 5120, 10240}
	if diff := cmp.Diff(want, generateExponentialBuckets(14)); diff != "" {
		t.Errorf("unexpected buckets (-want,+got):\n%s", diff)
	}
}

func TestRegister(t *testing.T) {
	ComputeDomainsCreatedTotal.Reset()
	t.Cleanup(ComputeDomainsCreatedTotal.Reset)
	ComputeDomainsDeletedTotal.Reset()
	t.Cleanup(ComputeDomainsDeletedTotal.Reset)
	OrphansCleanedTotal.Reset()
	t.Cleanup(OrphansCleanedTotal.Reset)
	AdmissionCheckWaitTime.Reset()
	t.Cleanup(AdmissionCheckWaitTime.Reset)

	Register()
	t.Cleanup(func() {
		metrics.Registry.Unregister(ComputeDomainsCreatedTotal)
		metrics.Registry.Unregister(ComputeDomainsDeletedTotal)
		metrics.Registry.Unregister(AdmissionCheckWaitTime)
		metrics.Registry.Unregister(OrphansCleanedTotal)
	})

	// A metric with labels has no series before the first report.
	tracker := roletracker.NewFakeRoleTracker(roletracker.RoleLeader)
	ReportComputeDomainCreated(ResultSuccess, tracker)
	ReportComputeDomainDeleted(ResultError, tracker)
	ReportOrphanCleaned(OrphanTypeComputeDomain, tracker)
	ReportAdmissionCheckWaitTime(time.Second, tracker)

	wantCounters := `
# HELP computedomain_controller_computedomains_created_total The total number of attempts to create a ComputeDomain.\nThe label 'result' can have the following values:\n- 'success' means that the ComputeDomain was created.\n- 'error' means that the attempt failed.
# TYPE computedomain_controller_computedomains_created_total counter
computedomain_controller_computedomains_created_total{replica_role="leader",result="success"} 1
# HELP computedomain_controller_computedomains_deleted_total The total number of controller-initiated attempts to delete a ComputeDomain (including orphan cleanups, excluding OwnerReference garbage collection cascades, NotFound, and failed preconditions).\nThe label 'result' can have the following values:\n- 'success' means that the delete request was accepted.\n- 'error' means that the delete request failed.
# TYPE computedomain_controller_computedomains_deleted_total counter
computedomain_controller_computedomains_deleted_total{replica_role="leader",result="error"} 1
# HELP computedomain_controller_orphans_cleaned_total The total number of orphaned resources removed by the controller, per 'type'.\nThe label 'type' can have the following values:\n- 'computedomain' means a managed ComputeDomain whose Workload no longer exists and that has no matching OwnerReference (a subset of computedomain_controller_computedomains_deleted_total with result='success').
# TYPE computedomain_controller_orphans_cleaned_total counter
computedomain_controller_orphans_cleaned_total{replica_role="leader",type="computedomain"} 1
`
	if err := testutil.GatherAndCompare(
		metrics.Registry,
		strings.NewReader(wantCounters),
		"computedomain_controller_computedomains_created_total",
		"computedomain_controller_computedomains_deleted_total",
		"computedomain_controller_orphans_cleaned_total",
	); err != nil {
		t.Errorf("unexpected counters in the controller-runtime registry: %v", err)
	}

	gotHistograms, err := testutil.GatherAndCount(
		metrics.Registry,
		"computedomain_controller_admission_check_wait_time_seconds",
	)
	if err != nil {
		t.Fatalf("failed to gather from the controller-runtime registry: %v", err)
	}
	if diff := cmp.Diff(1, gotHistograms); diff != "" {
		t.Errorf("unexpected number of admission_check_wait_time_seconds histograms (-want,+got):\n%s", diff)
	}
}
