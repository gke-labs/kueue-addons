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
	"time"

	"github.com/prometheus/client_golang/prometheus"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
	nvv1beta1 "sigs.k8s.io/dra-driver-nvidia-gpu/api/nvidia.com/resource/v1beta1"
	"sigs.k8s.io/kueue/pkg/util/roletracker"

	"github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/internal/constants"
)

// activeListTimeout limits the List call of one scrape. Only a cache that is not synced
// makes List wait. The limit is much shorter than the default Prometheus scrape
// timeout (10s), so the scrape still returns the other metrics in time.
const activeListTimeout = time.Second

var log = ctrl.Log.WithName("metrics")

// activeCollector reports the number of managed ComputeDomains that exist and are not being deleted.
// It counts the objects and reads the replica role on each scrape and keeps no state,
// so the value is correct after a controller restart or a leader change.
type activeCollector struct {
	reader  client.Reader
	tracker *roletracker.RoleTracker
	timeout time.Duration
	desc    *prometheus.Desc
}

var _ prometheus.Collector = (*activeCollector)(nil)

func newActiveCollector(reader client.Reader, tracker *roletracker.RoleTracker) *activeCollector {
	return &activeCollector{
		reader:  reader,
		tracker: tracker,
		timeout: activeListTimeout,
		desc: prometheus.NewDesc(
			prometheus.BuildFQName("", subsystem, "active_computedomains"),
			"The number of managed ComputeDomains that exist and are not being deleted.",
			[]string{replicaRoleLabel}, nil,
		),
	}
}

// Describe implements prometheus.Collector.
func (c *activeCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.desc
}

// Collect implements prometheus.Collector.
// If the List call fails or does not finish in time, Collect sends no sample:
// a missing sample is correct, while 0 is not.
func (c *activeCollector) Collect(ch chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), c.timeout)
	defer cancel()

	var cds nvv1beta1.ComputeDomainList
	if err := c.reader.List(ctx, &cds, client.HasLabels{constants.WorkloadUIDLabel}); err != nil {
		log.Error(err, "Failed to list ComputeDomains for the active gauge")
		return
	}
	active := 0
	for i := range cds.Items {
		if cds.Items[i].Labels[constants.WorkloadUIDLabel] != "" && cds.Items[i].DeletionTimestamp.IsZero() {
			active++
		}
	}
	ch <- prometheus.MustNewConstMetric(c.desc, prometheus.GaugeValue, float64(active), roletracker.GetRole(c.tracker))
}

// RegisterActiveCollector registers the computedomain_controller_active_computedomains gauge with the
// controller-runtime registry. Call it one time. The gauge lists ComputeDomains from
// reader on each scrape, so reader must be the cache of the manager and not a live client.
func RegisterActiveCollector(reader client.Reader, tracker *roletracker.RoleTracker) {
	metrics.Registry.MustRegister(newActiveCollector(reader, tracker))
}
