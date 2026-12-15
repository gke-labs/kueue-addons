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
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	resourcev1 "k8s.io/api/resource/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/selection"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	nvv1beta1 "sigs.k8s.io/dra-driver-nvidia-gpu/api/nvidia.com/resource/v1beta1"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/internal/constants"
)

// CacheOptions returns label-filtered and stripped informer cache options for Workload,
// managed ComputeDomain, NVIDIA workload ResourceClaimTemplate, and labeled Pod objects.
// If cleanupResyncPeriod is greater than 0, CacheOptions sets SyncPeriod on ComputeDomain objects.
func CacheOptions(cleanupResyncPeriod time.Duration) (cache.Options, error) {
	managedCDReq, err := labels.NewRequirement(constants.WorkloadUIDLabel, selection.Exists, nil)
	if err != nil {
		return cache.Options{}, fmt.Errorf("building ComputeDomain label requirement: %w", err)
	}
	rctDomainReq, err := labels.NewRequirement(constants.DriverComputeDomainLabel, selection.Exists, nil)
	if err != nil {
		return cache.Options{}, fmt.Errorf("building ResourceClaimTemplate ComputeDomain label requirement: %w", err)
	}
	rctTargetReq, err := labels.NewRequirement(
		constants.DriverComputeDomainTargetLabel,
		selection.Equals,
		[]string{constants.DriverComputeDomainTargetWorkload},
	)
	if err != nil {
		return cache.Options{}, fmt.Errorf("building ResourceClaimTemplate target label requirement: %w", err)
	}
	podReq, err := labels.NewRequirement(constants.PodComputeDomainLabel, selection.Exists, nil)
	if err != nil {
		return cache.Options{}, fmt.Errorf("building Pod label requirement: %w", err)
	}

	cdCache := cache.ByObject{
		Label:     labels.NewSelector().Add(*managedCDReq),
		Transform: stripComputeDomain,
	}
	if cleanupResyncPeriod > 0 {
		cdCache.SyncPeriod = &cleanupResyncPeriod
	}

	return cache.Options{
		ByObject: map[client.Object]cache.ByObject{
			&kueue.Workload{}: {
				Transform: stripWorkload,
			},
			&nvv1beta1.ComputeDomain{}: cdCache,
			&resourcev1.ResourceClaimTemplate{}: {
				Label:     labels.NewSelector().Add(*rctDomainReq, *rctTargetReq),
				Transform: stripResourceClaimTemplate,
			},
			&corev1.Pod{}: {
				Label:     labels.NewSelector().Add(*podReq),
				Transform: stripPodForCleanup,
			},
		},
	}, nil
}

// stripWorkload removes Workload fields that neither reconciler reads before cache storage.
// It keeps minimal metadata, PodSet names/counts with container resource requirements,
// and status Conditions, Admission, RequeueState, AdmissionChecks, and SchedulingStats.
func stripWorkload(obj any) (any, error) {
	wl, ok := obj.(*kueue.Workload)
	if !ok {
		return obj, nil
	}
	var strippedPodSets []kueue.PodSet
	if len(wl.Spec.PodSets) > 0 {
		strippedPodSets = make([]kueue.PodSet, 0, len(wl.Spec.PodSets))
		for i := range wl.Spec.PodSets {
			ps := &wl.Spec.PodSets[i]
			strippedPodSets = append(strippedPodSets, kueue.PodSet{
				Name:  ps.Name,
				Count: ps.Count,
				Template: corev1.PodTemplateSpec{
					Spec: corev1.PodSpec{
						InitContainers: stripContainersForResources(ps.Template.Spec.InitContainers),
						Containers:     stripContainersForResources(ps.Template.Spec.Containers),
					},
				},
			})
		}
	}
	wl.Spec = kueue.WorkloadSpec{
		PodSets: strippedPodSets,
	}
	wl.Status = kueue.WorkloadStatus{
		Conditions:      wl.Status.Conditions,
		Admission:       wl.Status.Admission,
		RequeueState:    wl.Status.RequeueState,
		AdmissionChecks: wl.Status.AdmissionChecks,
		SchedulingStats: wl.Status.SchedulingStats,
	}
	wl.Labels = nil
	wl.Annotations = nil
	wl.ManagedFields = nil
	wl.OwnerReferences = nil
	wl.Finalizers = nil
	return wl, nil
}

func stripContainersForResources(containers []corev1.Container) []corev1.Container {
	if len(containers) == 0 {
		return nil
	}
	out := make([]corev1.Container, 0, len(containers))
	for i := range containers {
		out = append(out, corev1.Container{
			Name: containers[i].Name,
			Resources: corev1.ResourceRequirements{
				Limits:   containers[i].Resources.Limits,
				Requests: containers[i].Resources.Requests,
			},
		})
	}
	return out
}

// stripComputeDomain removes ComputeDomain status (such as high-churn Status.Nodes)
// and ManagedFields before cache storage.
func stripComputeDomain(obj any) (any, error) {
	cd, ok := obj.(*nvv1beta1.ComputeDomain)
	if !ok {
		return obj, nil
	}
	cd.Status = nvv1beta1.ComputeDomainStatus{}
	cd.ManagedFields = nil
	return cd, nil
}

// stripResourceClaimTemplate removes Spec, Annotations, ManagedFields, OwnerReferences,
// and Finalizers from ResourceClaimTemplate objects before cache storage.
func stripResourceClaimTemplate(obj any) (any, error) {
	rct, ok := obj.(*resourcev1.ResourceClaimTemplate)
	if !ok {
		return obj, nil
	}
	rct.Spec = resourcev1.ResourceClaimTemplateSpec{}
	rct.Annotations = nil
	rct.ManagedFields = nil
	rct.OwnerReferences = nil
	rct.Finalizers = nil
	return rct, nil
}

// stripPodForCleanup removes Pod fields that cleanup does not use before cache storage.
// It keeps minimal metadata and Status.Phase.
func stripPodForCleanup(obj any) (any, error) {
	pod, ok := obj.(*corev1.Pod)
	if !ok {
		return obj, nil
	}
	pod.Spec = corev1.PodSpec{}
	pod.Status = corev1.PodStatus{
		Phase: pod.Status.Phase,
	}
	pod.Annotations = nil
	pod.ManagedFields = nil
	pod.OwnerReferences = nil
	pod.Finalizers = nil
	return pod, nil
}
