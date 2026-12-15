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
	"time"

	corev1 "k8s.io/api/core/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
)

const defaultContainerImage = "registry.k8s.io/pause:3.10"

// WorkloadWrapper wraps a kueue.Workload for constructing test fixtures.
type WorkloadWrapper struct {
	kueue.Workload
}

// MakeWorkload returns a new WorkloadWrapper with the given name and namespace.
func MakeWorkload(name, namespace string) *WorkloadWrapper {
	return &WorkloadWrapper{
		Name:      name,
		Namespace: namespace,
		Spec: kueue.WorkloadSpec{
			QueueName: "default-queue",
		},
	}
}

// FromWorkload deep-copies an existing Workload into a WorkloadWrapper so callers
// can chain status or metadata updates before passing Obj() to a client call.
func FromWorkload(wl *kueue.Workload) *WorkloadWrapper {
	return &WorkloadWrapper{
		Workload: *wl.DeepCopy(),
	}
}

// Clone returns a deep copy of the wrapper so test cases can diverge from a shared base safely.
func (w *WorkloadWrapper) Clone() *WorkloadWrapper {
	return &WorkloadWrapper{
		Workload: *w.DeepCopy(),
	}
}

// Obj returns the underlying Workload object.
func (w *WorkloadWrapper) Obj() *kueue.Workload {
	return &w.Workload
}

// UID sets metadata.uid.
func (w *WorkloadWrapper) UID(uid types.UID) *WorkloadWrapper {
	w.Workload.UID = uid
	return w
}

// ResourceVersion sets metadata.resourceVersion.
func (w *WorkloadWrapper) ResourceVersion(rv string) *WorkloadWrapper {
	w.Workload.ResourceVersion = rv
	return w
}

// DeletionTimestamp sets metadata.deletionTimestamp.
func (w *WorkloadWrapper) DeletionTimestamp(t time.Time) *WorkloadWrapper {
	ts := metav1.NewTime(t)
	w.Workload.DeletionTimestamp = &ts
	return w
}

// Finalizers sets metadata.finalizers.
func (w *WorkloadWrapper) Finalizers(finalizers ...string) *WorkloadWrapper {
	w.Workload.Finalizers = finalizers
	return w
}

// PodSets sets spec.podSets.
func (w *WorkloadWrapper) PodSets(podSets ...kueue.PodSet) *WorkloadWrapper {
	w.Spec.PodSets = podSets
	return w
}

// Condition sets or updates a status condition on the Workload.
func (w *WorkloadWrapper) Condition(cond metav1.Condition) *WorkloadWrapper {
	apimeta.SetStatusCondition(&w.Status.Conditions, cond)
	return w
}

// RemoveCondition removes the status condition of the given type from the Workload.
func (w *WorkloadWrapper) RemoveCondition(condType string) *WorkloadWrapper {
	apimeta.RemoveStatusCondition(&w.Status.Conditions, condType)
	return w
}

// ReserveQuotaAt sets status.admission and marks the Workload QuotaReserved=True at t.
func (w *WorkloadWrapper) ReserveQuotaAt(admission *kueue.Admission, t time.Time) *WorkloadWrapper {
	w.Status.Admission = admission
	apimeta.SetStatusCondition(&w.Status.Conditions, metav1.Condition{
		Type:               kueue.WorkloadQuotaReserved,
		Status:             metav1.ConditionTrue,
		Reason:             "QuotaReserved",
		Message:            "Quota reserved",
		LastTransitionTime: metav1.NewTime(t),
	})
	return w
}

// EvictedAt marks the Workload Evicted=True at t.
func (w *WorkloadWrapper) EvictedAt(t time.Time) *WorkloadWrapper {
	apimeta.SetStatusCondition(&w.Status.Conditions, metav1.Condition{
		Type:               kueue.WorkloadEvicted,
		Status:             metav1.ConditionTrue,
		Reason:             "Preempted",
		Message:            "Evicted",
		LastTransitionTime: metav1.NewTime(t),
	})
	return w
}

// EvictedFalseAt marks the Workload Evicted=False at t (as Kueue does on quota re-reservation).
func (w *WorkloadWrapper) EvictedFalseAt(t time.Time) *WorkloadWrapper {
	apimeta.SetStatusCondition(&w.Status.Conditions, metav1.Condition{
		Type:               kueue.WorkloadEvicted,
		Status:             metav1.ConditionFalse,
		Reason:             "QuotaReserved",
		Message:            "Previously evicted",
		LastTransitionTime: metav1.NewTime(t),
	})
	return w
}

// SchedulingStatsEviction sets an eviction entry on status.schedulingStats.evictions.
func (w *WorkloadWrapper) SchedulingStatsEviction(
	reason string,
	underlyingCause kueue.EvictionUnderlyingCause,
	count int32,
) *WorkloadWrapper {
	if w.Status.SchedulingStats == nil {
		w.Status.SchedulingStats = &kueue.SchedulingStats{}
	}
	for i := range w.Status.SchedulingStats.Evictions {
		ev := &w.Status.SchedulingStats.Evictions[i]
		if ev.Reason == reason && ev.UnderlyingCause == underlyingCause {
			ev.Count = count
			return w
		}
	}
	w.Status.SchedulingStats.Evictions = append(
		w.Status.SchedulingStats.Evictions,
		kueue.WorkloadSchedulingStatsEviction{
			Reason:          reason,
			UnderlyingCause: underlyingCause,
			Count:           count,
		},
	)
	return w
}

// RequeueState sets status.requeueState with count and optional requeueAt.
func (w *WorkloadWrapper) RequeueState(count int32, requeueAt *time.Time) *WorkloadWrapper {
	var at *metav1.Time
	if requeueAt != nil {
		t := metav1.NewTime(*requeueAt)
		at = &t
	}
	w.Status.RequeueState = &kueue.RequeueState{
		Count:     new(count),
		RequeueAt: at,
	}
	return w
}

// FinishedAt marks the Workload Finished=True at t.
func (w *WorkloadWrapper) FinishedAt(t time.Time) *WorkloadWrapper {
	apimeta.SetStatusCondition(&w.Status.Conditions, metav1.Condition{
		Type:               kueue.WorkloadFinished,
		Status:             metav1.ConditionTrue,
		Reason:             "Succeeded",
		Message:            "Finished",
		LastTransitionTime: metav1.NewTime(t),
	})
	return w
}

// Admission sets status.admission.
func (w *WorkloadWrapper) Admission(admission *kueue.Admission) *WorkloadWrapper {
	w.Status.Admission = admission
	return w
}

// AdmissionChecks sets status.admissionChecks.
func (w *WorkloadWrapper) AdmissionChecks(checks ...kueue.AdmissionCheckState) *WorkloadWrapper {
	w.Status.AdmissionChecks = checks
	return w
}

// AdmissionWrapper wraps a kueue.Admission for constructing test fixtures.
type AdmissionWrapper struct {
	kueue.Admission
}

// MakeAdmission returns a new AdmissionWrapper for the given ClusterQueue.
func MakeAdmission(cq kueue.ClusterQueueReference) *AdmissionWrapper {
	return &AdmissionWrapper{
		ClusterQueue: cq,
	}
}

// Clone returns a deep copy of the wrapper so test cases can diverge from a shared base safely.
func (w *AdmissionWrapper) Clone() *AdmissionWrapper {
	return &AdmissionWrapper{
		Admission: *w.DeepCopy(),
	}
}

// Obj returns the underlying Admission object.
func (w *AdmissionWrapper) Obj() *kueue.Admission {
	return &w.Admission
}

// PodSet appends a PodSetAssignment with the given name and admitted pod count.
func (w *AdmissionWrapper) PodSet(name kueue.PodSetReference, count int32) *AdmissionWrapper {
	w.PodSetAssignments = append(w.PodSetAssignments, kueue.PodSetAssignment{
		Name:  name,
		Count: new(count),
	})
	return w
}

// AdmissionCheckStateWrapper wraps a kueue.AdmissionCheckState for constructing test fixtures.
type AdmissionCheckStateWrapper struct {
	kueue.AdmissionCheckState
}

// MakeAdmissionCheckState returns a new AdmissionCheckStateWrapper with Pending state by default.
func MakeAdmissionCheckState(name kueue.AdmissionCheckReference) *AdmissionCheckStateWrapper {
	return &AdmissionCheckStateWrapper{
		AdmissionCheckState: kueue.AdmissionCheckState{
			Name:  name,
			State: kueue.CheckStatePending,
		},
	}
}

// Clone returns a deep copy of the wrapper so test cases can diverge from a shared base safely.
func (w *AdmissionCheckStateWrapper) Clone() *AdmissionCheckStateWrapper {
	return &AdmissionCheckStateWrapper{
		AdmissionCheckState: *w.DeepCopy(),
	}
}

// Obj returns the underlying AdmissionCheckState value.
func (w *AdmissionCheckStateWrapper) Obj() kueue.AdmissionCheckState {
	return w.AdmissionCheckState
}

// State sets the AdmissionCheckState state.
func (w *AdmissionCheckStateWrapper) State(state kueue.CheckState) *AdmissionCheckStateWrapper {
	w.AdmissionCheckState.State = state
	return w
}

// PodSetUpdates sets the AdmissionCheckState podSetUpdates.
func (w *AdmissionCheckStateWrapper) PodSetUpdates(updates ...kueue.PodSetUpdate) *AdmissionCheckStateWrapper {
	w.AdmissionCheckState.PodSetUpdates = updates
	return w
}

// Message sets the AdmissionCheckState message.
func (w *AdmissionCheckStateWrapper) Message(msg string) *AdmissionCheckStateWrapper {
	w.AdmissionCheckState.Message = msg
	return w
}

// LastTransitionTime sets the AdmissionCheckState lastTransitionTime.
func (w *AdmissionCheckStateWrapper) LastTransitionTime(t time.Time) *AdmissionCheckStateWrapper {
	w.AdmissionCheckState.LastTransitionTime = metav1.NewTime(t)
	return w
}

// RetryCount sets the AdmissionCheckState retryCount.
func (w *AdmissionCheckStateWrapper) RetryCount(count int32) *AdmissionCheckStateWrapper {
	w.AdmissionCheckState.RetryCount = new(count)
	return w
}

// PodSetWrapper wraps a kueue.PodSet for constructing test fixtures.
type PodSetWrapper struct {
	kueue.PodSet
}

// MakePodSet returns a new PodSetWrapper with the given name and count.
func MakePodSet(name kueue.PodSetReference, count int32) *PodSetWrapper {
	return &PodSetWrapper{
		Name:  name,
		Count: count,
	}
}

// Clone returns a deep copy of the wrapper so test cases can diverge from a shared base safely.
func (w *PodSetWrapper) Clone() *PodSetWrapper {
	return &PodSetWrapper{
		PodSet: *w.DeepCopy(),
	}
}

// Obj returns the underlying PodSet value.
func (w *PodSetWrapper) Obj() kueue.PodSet {
	return w.PodSet
}

// Container appends a regular container with the given resource requests and limits.
func (w *PodSetWrapper) Container(name string, requests, limits corev1.ResourceList) *PodSetWrapper {
	w.Template.Spec.Containers = append(w.Template.Spec.Containers, corev1.Container{
		Name:  name,
		Image: defaultContainerImage,
		Resources: corev1.ResourceRequirements{
			Requests: requests,
			Limits:   limits,
		},
	})
	return w
}

// InitContainer appends an init container with the given resource requests and limits.
func (w *PodSetWrapper) InitContainer(name string, requests, limits corev1.ResourceList) *PodSetWrapper {
	w.Template.Spec.InitContainers = append(w.Template.Spec.InitContainers, corev1.Container{
		Name:  name,
		Image: defaultContainerImage,
		Resources: corev1.ResourceRequirements{
			Requests: requests,
			Limits:   limits,
		},
	})
	return w
}
