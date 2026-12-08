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

	"github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/internal/constants"
)

// CacheOptions returns label-filtered informer cache options for managed ComputeDomain,
// NVIDIA workload ResourceClaimTemplate, and labeled Pod objects.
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
		Label: labels.NewSelector().Add(*managedCDReq),
	}
	if cleanupResyncPeriod > 0 {
		cdCache.SyncPeriod = &cleanupResyncPeriod
	}

	return cache.Options{
		ByObject: map[client.Object]cache.ByObject{
			&nvv1beta1.ComputeDomain{}: cdCache,
			&resourcev1.ResourceClaimTemplate{}: {
				Label: labels.NewSelector().Add(*rctDomainReq, *rctTargetReq),
			},
			&corev1.Pod{}: {
				Label:     labels.NewSelector().Add(*podReq),
				Transform: stripPodForCleanup,
			},
		},
	}, nil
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
