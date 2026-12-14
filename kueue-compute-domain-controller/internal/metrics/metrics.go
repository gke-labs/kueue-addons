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

// Package metrics defines the Prometheus metrics of the ComputeDomain lifecycle controller.
package metrics

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
	"sigs.k8s.io/kueue/pkg/util/roletracker"
)

const (
	subsystem = "computedomain_controller"

	// replicaRoleLabel is the last label of each metric, as in Kueue.
	replicaRoleLabel = "replica_role"
)

// Result is the value of the "result" label.
type Result string

const (
	ResultSuccess Result = "success"
	ResultError   Result = "error"
)

// OrphanType is the value of the "type" label of OrphansCleanedTotal.
type OrphanType string

const (
	// OrphanTypeComputeDomain marks a managed ComputeDomain whose Workload no longer exists
	// and that has no matching OwnerReference (for example after a --cascade=orphan delete).
	OrphanTypeComputeDomain OrphanType = "computedomain"
)

var (
	// ComputeDomainsCreatedTotal counts the attempts to create a ComputeDomain.
	ComputeDomainsCreatedTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Subsystem: subsystem,
			Name:      "computedomains_created_total",
			Help: `The total number of attempts to create a ComputeDomain.
The label 'result' can have the following values:
- 'success' means that the ComputeDomain was created.
- 'error' means that the attempt failed.`,
		}, []string{"result", replicaRoleLabel},
	)

	// ComputeDomainsDeletedTotal counts the controller-initiated attempts to delete a ComputeDomain.
	ComputeDomainsDeletedTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Subsystem: subsystem,
			Name:      "computedomains_deleted_total",
			Help: `The total number of controller-initiated attempts to delete a ComputeDomain (including orphan cleanups, excluding OwnerReference garbage collection cascades, NotFound, and failed preconditions).
The label 'result' can have the following values:
- 'success' means that the delete request was accepted.
- 'error' means that the delete request failed.`,
		}, []string{"result", replicaRoleLabel},
	)

	// AdmissionCheckWaitTime observes how long the AdmissionCheck of a Workload
	// with reserved quota is Pending before the controller sets it to Ready.
	AdmissionCheckWaitTime = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Subsystem: subsystem,
			Name:      "admission_check_wait_time_seconds",
			Help: `The time from when a workload got the quota reservation and its admission check became Pending until the admission check was set to Ready.
Entries are only recorded for workloads that get a ComputeDomain.`,
			Buckets: generateExponentialBuckets(14),
		}, []string{replicaRoleLabel},
	)

	// OrphansCleanedTotal counts the orphaned resources that the controller removed.
	OrphansCleanedTotal = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Subsystem: subsystem,
			Name:      "orphans_cleaned_total",
			Help: `The total number of orphaned resources removed by the controller, per 'type'.
The label 'type' can have the following values:
- 'computedomain' means a managed ComputeDomain whose Workload no longer exists and that has no matching OwnerReference (a subset of computedomain_controller_computedomains_deleted_total with result='success').`,
		}, []string{"type", replicaRoleLabel},
	)
)

// generateExponentialBuckets is a copy of the Kueue helper, so that the buckets
// match kueue_admission_checks_wait_time_seconds: 1s, then 2.5s doubled count-2 times.
func generateExponentialBuckets(count int) []float64 {
	return append([]float64{1}, prometheus.ExponentialBuckets(2.5, 2, count-1)...)
}

// ReportComputeDomainCreated records one attempt to create a ComputeDomain.
func ReportComputeDomainCreated(result Result, tracker *roletracker.RoleTracker) {
	ComputeDomainsCreatedTotal.WithLabelValues(string(result), roletracker.GetRole(tracker)).Inc()
}

// ReportComputeDomainDeleted records one attempt to delete a ComputeDomain.
func ReportComputeDomainDeleted(result Result, tracker *roletracker.RoleTracker) {
	ComputeDomainsDeletedTotal.WithLabelValues(string(result), roletracker.GetRole(tracker)).Inc()
}

// ReportAdmissionCheckWaitTime records that the AdmissionCheck of one Workload
// with reserved quota was Pending for waitTime before the controller set it to Ready.
// It records a negative waitTime, which a clock difference can cause, as zero.
func ReportAdmissionCheckWaitTime(waitTime time.Duration, tracker *roletracker.RoleTracker) {
	AdmissionCheckWaitTime.WithLabelValues(roletracker.GetRole(tracker)).Observe(max(0, waitTime.Seconds()))
}

// ReportOrphanCleaned records the removal of one orphaned resource of type t.
func ReportOrphanCleaned(t OrphanType, tracker *roletracker.RoleTracker) {
	OrphansCleanedTotal.WithLabelValues(string(t), roletracker.GetRole(tracker)).Inc()
}

// Register registers the metrics with the controller-runtime registry. Call it one time.
func Register() {
	metrics.Registry.MustRegister(
		ComputeDomainsCreatedTotal,
		ComputeDomainsDeletedTotal,
		AdmissionCheckWaitTime,
		OrphansCleanedTotal,
	)
}
