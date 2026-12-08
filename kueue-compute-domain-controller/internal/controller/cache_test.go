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
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	corev1 "k8s.io/api/core/v1"
	resourcev1 "k8s.io/api/resource/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	nvv1beta1 "sigs.k8s.io/dra-driver-nvidia-gpu/api/nvidia.com/resource/v1beta1"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/internal/constants"
)

const (
	testCacheNS         = "cache-ns"
	testCacheCDName     = "cache-cd"
	testCachePodSetName = kueue.PodSetReference("cache-workers")
)

func TestStripWorkload(t *testing.T) {
	now := metav1.NewTime(time.Date(2026, 2, 3, 4, 5, 6, 0, time.UTC))
	gpuQty := corev1.ResourceList{
		corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("1"),
	}
	cond := metav1.Condition{
		Type:               kueue.WorkloadQuotaReserved,
		Status:             metav1.ConditionTrue,
		LastTransitionTime: now,
	}
	admission := &kueue.Admission{
		ClusterQueue: "cq",
		PodSetAssignments: []kueue.PodSetAssignment{
			{Name: testCachePodSetName, Count: new(int32(2))},
		},
	}
	checks := []kueue.AdmissionCheckState{
		{Name: "cd", State: kueue.CheckStatePending, LastTransitionTime: now},
	}

	in := &kueue.Workload{
		Name:              "wl",
		Namespace:         testCacheNS,
		UID:               types.UID("wl-uid"),
		ResourceVersion:   "7",
		DeletionTimestamp: &now,
		Labels:            map[string]string{"app": "train"},
		Annotations:       map[string]string{"strip-wl-ann": "annotation"},
		ManagedFields:     []metav1.ManagedFieldsEntry{{Manager: "kueue"}},
		OwnerReferences:   []metav1.OwnerReference{{Kind: "Job", Name: "job"}},
		Finalizers:        []string{"kueue.x-k8s.io/resource-in-use"},
		Spec: kueue.WorkloadSpec{
			QueueName: "lq",
			PodSets: []kueue.PodSet{
				{
					Name:  testCachePodSetName,
					Count: 2,
					Template: corev1.PodTemplateSpec{
						Labels: map[string]string{"pod": "label"},
						Spec: corev1.PodSpec{
							ServiceAccountName: "trainer-sa",
							InitContainers: []corev1.Container{
								{
									Name:  "init",
									Image: "example/init:v1",
									Args:  []string{"--heavy"},
									Env:   []corev1.EnvVar{{Name: "FOO", Value: "BAR"}},
									Resources: corev1.ResourceRequirements{
										Limits: gpuQty,
									},
								},
							},
							Containers: []corev1.Container{
								{
									Name:  "main",
									Image: "example/main:v1",
									Resources: corev1.ResourceRequirements{
										Requests: gpuQty,
										Limits:   gpuQty,
									},
								},
							},
						},
					},
				},
			},
		},
		Status: kueue.WorkloadStatus{
			Conditions:      []metav1.Condition{cond},
			Admission:       admission,
			AdmissionChecks: checks,
			RequeueState:    &kueue.RequeueState{Count: new(int32(3))},
		},
	}

	want := &kueue.Workload{
		Name:              "wl",
		Namespace:         testCacheNS,
		UID:               types.UID("wl-uid"),
		ResourceVersion:   "7",
		DeletionTimestamp: &now,
		Spec: kueue.WorkloadSpec{
			PodSets: []kueue.PodSet{
				{
					Name:  testCachePodSetName,
					Count: 2,
					Template: corev1.PodTemplateSpec{
						Spec: corev1.PodSpec{
							InitContainers: []corev1.Container{
								{
									Name: "init",
									Resources: corev1.ResourceRequirements{
										Limits: gpuQty,
									},
								},
							},
							Containers: []corev1.Container{
								{
									Name: "main",
									Resources: corev1.ResourceRequirements{
										Requests: gpuQty,
										Limits:   gpuQty,
									},
								},
							},
						},
					},
				},
			},
		},
		Status: kueue.WorkloadStatus{
			Conditions:      []metav1.Condition{cond},
			Admission:       admission,
			AdmissionChecks: checks,
		},
	}

	gotObj, err := stripWorkload(in)
	if err != nil {
		t.Fatalf("stripWorkload() unexpected error: %v", err)
	}
	if diff := cmp.Diff(want, gotObj); diff != "" {
		t.Errorf("stripWorkload() mismatch (-want,+got):\n%s", diff)
	}

	gotAgain, err := stripWorkload(gotObj)
	if err != nil {
		t.Fatalf("second stripWorkload() unexpected error: %v", err)
	}
	if diff := cmp.Diff(want, gotAgain); diff != "" {
		t.Errorf("second stripWorkload() mismatch (-want,+got):\n%s", diff)
	}

	nonWL := "not-a-workload"
	gotPass, err := stripWorkload(nonWL)
	if err != nil {
		t.Fatalf("stripWorkload(nonWL) unexpected error: %v", err)
	}
	if diff := cmp.Diff(nonWL, gotPass); diff != "" {
		t.Errorf("stripWorkload(nonWL) mismatch (-want,+got):\n%s", diff)
	}
}

func TestStripComputeDomain(t *testing.T) {
	now := metav1.NewTime(time.Date(2026, 2, 3, 4, 5, 6, 0, time.UTC))
	in := &nvv1beta1.ComputeDomain{
		Name:              testCacheCDName,
		Namespace:         testCacheNS,
		UID:               types.UID("cd-uid"),
		ResourceVersion:   "5",
		CreationTimestamp: now,
		Labels:            map[string]string{constants.WorkloadUIDLabel: "wl-uid"},
		Annotations:       map[string]string{constants.ActivatedAnnotation: "7"},
		ManagedFields:     []metav1.ManagedFieldsEntry{{Manager: "cd-controller"}},
		OwnerReferences:   []metav1.OwnerReference{{Kind: "Workload", Name: "wl"}},
		Spec:              nvv1beta1.ComputeDomainSpec{NumNodes: 2},
		Status: nvv1beta1.ComputeDomainStatus{
			Status: nvv1beta1.ComputeDomainStatusReady,
			Nodes:  []*nvv1beta1.ComputeDomainNode{{Name: "node-1"}},
		},
	}
	want := &nvv1beta1.ComputeDomain{
		Name:              testCacheCDName,
		Namespace:         testCacheNS,
		UID:               types.UID("cd-uid"),
		ResourceVersion:   "5",
		CreationTimestamp: now,
		Labels:            map[string]string{constants.WorkloadUIDLabel: "wl-uid"},
		Annotations:       map[string]string{constants.ActivatedAnnotation: "7"},
		OwnerReferences:   []metav1.OwnerReference{{Kind: "Workload", Name: "wl"}},
		Spec:              nvv1beta1.ComputeDomainSpec{NumNodes: 2},
	}

	gotObj, err := stripComputeDomain(in)
	if err != nil {
		t.Fatalf("stripComputeDomain() unexpected error: %v", err)
	}
	if diff := cmp.Diff(want, gotObj); diff != "" {
		t.Errorf("stripComputeDomain() mismatch (-want,+got):\n%s", diff)
	}

	gotAgain, err := stripComputeDomain(gotObj)
	if err != nil {
		t.Fatalf("second stripComputeDomain() unexpected error: %v", err)
	}
	if diff := cmp.Diff(want, gotAgain); diff != "" {
		t.Errorf("second stripComputeDomain() mismatch (-want,+got):\n%s", diff)
	}

	nonCD := "not-a-cd"
	gotPass, err := stripComputeDomain(nonCD)
	if err != nil {
		t.Fatalf("stripComputeDomain(nonCD) unexpected error: %v", err)
	}
	if diff := cmp.Diff(nonCD, gotPass); diff != "" {
		t.Errorf("stripComputeDomain(nonCD) mismatch (-want,+got):\n%s", diff)
	}
}

func TestStripResourceClaimTemplate(t *testing.T) {
	now := metav1.NewTime(time.Date(2026, 2, 3, 4, 5, 6, 0, time.UTC))
	in := &resourcev1.ResourceClaimTemplate{
		Name:              "rct-1",
		Namespace:         testCacheNS,
		UID:               types.UID("rct-uid"),
		ResourceVersion:   "9",
		DeletionTimestamp: &now,
		Labels: map[string]string{
			constants.DriverComputeDomainLabel:       "cd-uid",
			constants.DriverComputeDomainTargetLabel: constants.DriverComputeDomainTargetWorkload,
		},
		Annotations:     map[string]string{"strip-rct-ann": "value"},
		ManagedFields:   []metav1.ManagedFieldsEntry{{Manager: "dra"}},
		OwnerReferences: []metav1.OwnerReference{{Kind: "ComputeDomain", Name: testCacheCDName}},
		Finalizers:      []string{"resource.nvidia.com/computeDomain"},
		Spec: resourcev1.ResourceClaimTemplateSpec{
			Spec: resourcev1.ResourceClaimSpec{
				Devices: resourcev1.DeviceClaim{
					Requests: []resourcev1.DeviceRequest{{Name: "channel"}},
				},
			},
		},
	}
	want := &resourcev1.ResourceClaimTemplate{
		Name:              "rct-1",
		Namespace:         testCacheNS,
		UID:               types.UID("rct-uid"),
		ResourceVersion:   "9",
		DeletionTimestamp: &now,
		Labels: map[string]string{
			constants.DriverComputeDomainLabel:       "cd-uid",
			constants.DriverComputeDomainTargetLabel: constants.DriverComputeDomainTargetWorkload,
		},
	}

	gotObj, err := stripResourceClaimTemplate(in)
	if err != nil {
		t.Fatalf("stripResourceClaimTemplate() unexpected error: %v", err)
	}
	if diff := cmp.Diff(want, gotObj); diff != "" {
		t.Errorf("stripResourceClaimTemplate() mismatch (-want,+got):\n%s", diff)
	}

	gotAgain, err := stripResourceClaimTemplate(gotObj)
	if err != nil {
		t.Fatalf("second stripResourceClaimTemplate() unexpected error: %v", err)
	}
	if diff := cmp.Diff(want, gotAgain); diff != "" {
		t.Errorf("second stripResourceClaimTemplate() mismatch (-want,+got):\n%s", diff)
	}

	nonRCT := "not-an-rct"
	gotPass, err := stripResourceClaimTemplate(nonRCT)
	if err != nil {
		t.Fatalf("stripResourceClaimTemplate(nonRCT) unexpected error: %v", err)
	}
	if diff := cmp.Diff(nonRCT, gotPass); diff != "" {
		t.Errorf("stripResourceClaimTemplate(nonRCT) mismatch (-want,+got):\n%s", diff)
	}
}
