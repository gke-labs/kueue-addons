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

package constants

const (
	// ControllerName identifies this AdmissionCheck controller in AdmissionCheck.spec.controllerName,
	// is used as the SSA field manager for AdmissionCheck status writes, and serves as the prefix for
	// per-check SSA field managers on Workload status updates.
	ControllerName = "kueue-addons.gke.io/compute-domain"

	keyPrefix = "compute-domain.kueue-addons.gke.io"

	// PodComputeDomainLabel is set on Pod templates and Pods (via PodSetUpdates)
	// to the name of the ComputeDomain and its ResourceClaimTemplate.
	PodComputeDomainLabel = keyPrefix + "/name"

	// PodContainersAnnotation is set on Pod templates and Pods (via PodSetUpdates)
	// to the comma-separated names of containers and init containers that receive the claim.
	PodContainersAnnotation = keyPrefix + "/containers"

	// WorkloadUIDLabel is set on each managed ComputeDomain to the UID of its owner Workload.
	WorkloadUIDLabel = keyPrefix + "/workload-uid"

	// ActivatedAnnotation is set on a ComputeDomain to the Workload's ResourceVersion
	// once its ResourceClaimTemplate exists and before the AdmissionCheck is marked Ready.
	// A non-empty value different from the current Workload ResourceVersion marks the
	// ComputeDomain as stale from a prior admission attempt or conflicted activation.
	ActivatedAnnotation = keyPrefix + "/activated"

	// TeardownStartedAtAnnotation records the start time of the teardown wait on a stale ComputeDomain.
	TeardownStartedAtAnnotation = keyPrefix + "/teardown-started-at"

	// PodResourceClaimName is the name of the ResourceClaim injected into managed Pods.
	PodResourceClaimName = "kueue-addons-compute-domain-channel"

	// DriverComputeDomainLabel is set by dra-driver-nvidia-gpu on ResourceClaimTemplate objects
	// to the UID of the ComputeDomain that owns them.
	// Defined locally because dra-driver-nvidia-gpu v0.5.1 keeps these keys unexported in package main.
	DriverComputeDomainLabel = "resource.nvidia.com/computeDomain"

	// DriverComputeDomainTargetLabel is set by dra-driver-nvidia-gpu on ResourceClaimTemplate objects
	// to distinguish workload claim templates from daemon claim templates.
	DriverComputeDomainTargetLabel = "resource.nvidia.com/computeDomainTarget"

	// DriverComputeDomainTargetWorkload is the value of DriverComputeDomainTargetLabel for workload claim templates.
	DriverComputeDomainTargetWorkload = "Workload"
)
