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

package testing

import (
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
)

// ResourceFlavorWrapper wraps a kueue.ResourceFlavor for constructing test fixtures.
type ResourceFlavorWrapper struct {
	kueue.ResourceFlavor
}

// MakeResourceFlavor returns a new ResourceFlavorWrapper with the given name.
func MakeResourceFlavor(name string) *ResourceFlavorWrapper {
	return &ResourceFlavorWrapper{
		Name: name,
	}
}

// Clone returns a deep copy of the wrapper so test cases can diverge from a shared base safely.
func (w *ResourceFlavorWrapper) Clone() *ResourceFlavorWrapper {
	return &ResourceFlavorWrapper{
		ResourceFlavor: *w.DeepCopy(),
	}
}

// Obj returns the underlying ResourceFlavor object.
func (w *ResourceFlavorWrapper) Obj() *kueue.ResourceFlavor {
	return &w.ResourceFlavor
}

// NodeLabel sets a node label selector entry on spec.nodeLabels.
func (w *ResourceFlavorWrapper) NodeLabel(key, value string) *ResourceFlavorWrapper {
	if w.Spec.NodeLabels == nil {
		w.Spec.NodeLabels = make(map[string]string, 1)
	}
	w.Spec.NodeLabels[key] = value
	return w
}

// TopologyName sets spec.topologyName for Topology-Aware Scheduling.
func (w *ResourceFlavorWrapper) TopologyName(name kueue.TopologyReference) *ResourceFlavorWrapper {
	w.Spec.TopologyName = &name
	return w
}

// TopologyWrapper wraps a kueue.Topology for constructing TAS test fixtures.
type TopologyWrapper struct {
	kueue.Topology
}

// MakeTopology returns a new TopologyWrapper with the given name.
func MakeTopology(name string) *TopologyWrapper {
	return &TopologyWrapper{
		Name: name,
	}
}

// Clone returns a deep copy of the wrapper so test cases can diverge from a shared base safely.
func (w *TopologyWrapper) Clone() *TopologyWrapper {
	return &TopologyWrapper{
		Topology: *w.DeepCopy(),
	}
}

// Obj returns the underlying Topology object.
func (w *TopologyWrapper) Obj() *kueue.Topology {
	return &w.Topology
}

// Levels sets spec.levels from the given node label keys in order from coarsest to finest.
func (w *TopologyWrapper) Levels(nodeLabels ...string) *TopologyWrapper {
	levels := make([]kueue.TopologyLevel, 0, len(nodeLabels))
	for _, label := range nodeLabels {
		levels = append(levels, kueue.TopologyLevel{NodeLabel: label})
	}
	w.Spec.Levels = levels
	return w
}

// FlavorQuotasWrapper wraps a kueue.FlavorQuotas for constructing ClusterQueue resource groups.
type FlavorQuotasWrapper struct {
	kueue.FlavorQuotas
}

// MakeFlavorQuotas returns a new FlavorQuotasWrapper for the given flavor name.
func MakeFlavorQuotas(name kueue.ResourceFlavorReference) *FlavorQuotasWrapper {
	return &FlavorQuotasWrapper{
		Name: name,
	}
}

// Clone returns a deep copy of the wrapper so test cases can diverge from a shared base safely.
func (w *FlavorQuotasWrapper) Clone() *FlavorQuotasWrapper {
	return &FlavorQuotasWrapper{
		FlavorQuotas: *w.DeepCopy(),
	}
}

// Obj returns the underlying FlavorQuotas value.
func (w *FlavorQuotasWrapper) Obj() kueue.FlavorQuotas {
	return w.FlavorQuotas
}

// Resource appends a resource nominal quota entry.
func (w *FlavorQuotasWrapper) Resource(name corev1.ResourceName, nominalQuota string) *FlavorQuotasWrapper {
	w.Resources = append(w.Resources, kueue.ResourceQuota{
		Name:         name,
		NominalQuota: resource.MustParse(nominalQuota),
	})
	return w
}

// ClusterQueueWrapper wraps a kueue.ClusterQueue for constructing test fixtures.
type ClusterQueueWrapper struct {
	kueue.ClusterQueue
}

// MakeClusterQueue returns a new ClusterQueueWrapper matching all namespaces by default.
func MakeClusterQueue(name string) *ClusterQueueWrapper {
	return &ClusterQueueWrapper{
		Name: name,
		Spec: kueue.ClusterQueueSpec{
			NamespaceSelector: &metav1.LabelSelector{},
		},
	}
}

// Clone returns a deep copy of the wrapper so test cases can diverge from a shared base safely.
func (w *ClusterQueueWrapper) Clone() *ClusterQueueWrapper {
	return &ClusterQueueWrapper{
		ClusterQueue: *w.DeepCopy(),
	}
}

// Obj returns the underlying ClusterQueue object.
func (w *ClusterQueueWrapper) Obj() *kueue.ClusterQueue {
	return &w.ClusterQueue
}

// ResourceGroup appends a ResourceGroup covering the resources declared on the first FlavorQuotas entry.
func (w *ClusterQueueWrapper) ResourceGroup(flavors ...kueue.FlavorQuotas) *ClusterQueueWrapper {
	var covered []corev1.ResourceName
	if len(flavors) > 0 {
		covered = make([]corev1.ResourceName, 0, len(flavors[0].Resources))
		for _, r := range flavors[0].Resources {
			covered = append(covered, r.Name)
		}
	}
	w.Spec.ResourceGroups = append(w.Spec.ResourceGroups, kueue.ResourceGroup{
		CoveredResources: covered,
		Flavors:          flavors,
	})
	return w
}

// AdmissionCheckStrategy sets spec.admissionChecksStrategy with the given rules.
func (w *ClusterQueueWrapper) AdmissionCheckStrategy(
	rules ...kueue.AdmissionCheckStrategyRule,
) *ClusterQueueWrapper {
	w.Spec.AdmissionChecksStrategy = &kueue.AdmissionChecksStrategy{
		AdmissionChecks: rules,
	}
	return w
}

// Preemption sets spec.preemption on the ClusterQueue.
func (w *ClusterQueueWrapper) Preemption(p kueue.ClusterQueuePreemption) *ClusterQueueWrapper {
	w.Spec.Preemption = p.DeepCopy()
	return w
}

// LocalQueueWrapper wraps a kueue.LocalQueue for constructing test fixtures.
type LocalQueueWrapper struct {
	kueue.LocalQueue
}

// MakeLocalQueue returns a new LocalQueueWrapper with the given name and namespace.
func MakeLocalQueue(name, namespace string) *LocalQueueWrapper {
	return &LocalQueueWrapper{
		Name:      name,
		Namespace: namespace,
	}
}

// Clone returns a deep copy of the wrapper so test cases can diverge from a shared base safely.
func (w *LocalQueueWrapper) Clone() *LocalQueueWrapper {
	return &LocalQueueWrapper{
		LocalQueue: *w.DeepCopy(),
	}
}

// Obj returns the underlying LocalQueue object.
func (w *LocalQueueWrapper) Obj() *kueue.LocalQueue {
	return &w.LocalQueue
}

// ClusterQueue sets spec.clusterQueue.
func (w *LocalQueueWrapper) ClusterQueue(cq kueue.ClusterQueueReference) *LocalQueueWrapper {
	w.Spec.ClusterQueue = cq
	return w
}
