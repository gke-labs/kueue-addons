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

	resourcev1 "k8s.io/api/resource/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/selection"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	nvv1beta1 "sigs.k8s.io/dra-driver-nvidia-gpu/api/nvidia.com/resource/v1beta1"

	"github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/internal/constants"
)

// CacheOptions returns label-filtered informer cache options for managed ComputeDomains
// and NVIDIA workload ResourceClaimTemplates.
func CacheOptions() (cache.Options, error) {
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

	return cache.Options{
		ByObject: map[client.Object]cache.ByObject{
			&nvv1beta1.ComputeDomain{}: {
				Label: labels.NewSelector().Add(*managedCDReq),
			},
			&resourcev1.ResourceClaimTemplate{}: {
				Label: labels.NewSelector().Add(*rctDomainReq, *rctTargetReq),
			},
		},
	}, nil
}
