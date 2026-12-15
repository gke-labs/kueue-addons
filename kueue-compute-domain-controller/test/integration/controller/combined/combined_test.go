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

package combined_test

import (
	"slices"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	eventsv1 "k8s.io/api/events/v1"
	resourcev1 "k8s.io/api/resource/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	"sigs.k8s.io/controller-runtime/pkg/client"
	nvv1beta1 "sigs.k8s.io/dra-driver-nvidia-gpu/api/nvidia.com/resource/v1beta1"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/internal/constants"
	"github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/internal/controller"
	utiltesting "github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/internal/util/testing"
)

const (
	combinedClusterQueue             = kueue.ClusterQueueReference("gb200-cq")
	combinedWorkersPodSet            = kueue.PodSetReference("workers")
	combinedContainerName            = "trainer"
	combinedPauseImage               = "registry.k8s.io/pause:3.10"
	combinedGPUResource              = corev1.ResourceName("nvidia.com/gpu")
	combinedTeardownTimeoutEventName = "ComputeDomainTeardownTimeout"
)

var _ = ginkgo.Describe("Combined Reconcilers", func() {
	var (
		ns     *corev1.Namespace
		acName kueue.AdmissionCheckReference
		gpuOne = corev1.ResourceList{combinedGPUResource: resource.MustParse("1")}
	)

	ginkgo.BeforeEach(func(ctx ginkgo.SpecContext) {
		ns = &corev1.Namespace{GenerateName: "cd-combined-"}
		gomega.Expect(k8sClient.Create(ctx, ns)).To(gomega.Succeed())
		ginkgo.DeferCleanup(func(ctx ginkgo.SpecContext) {
			inNS := client.InNamespace(ns.Name)
			gomega.Expect(k8sClient.DeleteAllOf(ctx, &kueue.Workload{}, inNS)).To(gomega.Succeed())
			gomega.Expect(k8sClient.DeleteAllOf(ctx, &nvv1beta1.ComputeDomain{}, inNS)).To(gomega.Succeed())
			gomega.Expect(k8sClient.DeleteAllOf(ctx, &resourcev1.ResourceClaimTemplate{}, inNS)).To(gomega.Succeed())
			gomega.Expect(
				k8sClient.DeleteAllOf(ctx, &corev1.Pod{}, inNS, client.GracePeriodSeconds(0)),
			).To(gomega.Succeed())
			gomega.Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, ns))).To(gomega.Succeed())
		})

		acName = kueue.AdmissionCheckReference("ac-" + ns.Name)
		ac := utiltesting.MakeAdmissionCheck(string(acName)).
			ControllerName(constants.ControllerName).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, ac)).To(gomega.Succeed())
		ginkgo.DeferCleanup(func(ctx ginkgo.SpecContext) {
			gomega.Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, ac))).To(gomega.Succeed())
		})

		gomega.Eventually(func(g gomega.Gomega) {
			got := &kueue.AdmissionCheck{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(ac), got)).To(gomega.Succeed())
			g.Expect(apimeta.IsStatusConditionTrue(got.Status.Conditions, kueue.AdmissionCheckActive)).To(gomega.BeTrue())

			cached := &kueue.AdmissionCheck{}
			g.Expect(mgrClient.Get(ctx, client.ObjectKeyFromObject(ac), cached)).To(gomega.Succeed())
			g.Expect(cached.Spec.ControllerName).To(gomega.Equal(constants.ControllerName))
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())
	})

	ginkgo.It("activates a ComputeDomain and keeps it alive with CleanupReconciler running", func(ctx ginkgo.SpecContext) {
		now := time.Now().UTC()

		ginkgo.By("creating a GPU Workload with QuotaReserved and a Pending AdmissionCheck")
		wl := utiltesting.MakeWorkload("wl-normal-activation", ns.Name).
			PodSets(utiltesting.MakePodSet(combinedWorkersPodSet, 1).Container(combinedContainerName, gpuOne, gpuOne).Obj()).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, wl)).To(gomega.Succeed())

		wlUpdate := utiltesting.FromWorkload(wl).
			ReserveQuotaAt(utiltesting.MakeAdmission(combinedClusterQueue).PodSet(combinedWorkersPodSet, 1).Obj(), now).
			AdmissionChecks(utiltesting.MakeAdmissionCheckState(acName).LastTransitionTime(now).Obj()).
			Obj()
		gomega.Expect(k8sClient.Status().Update(ctx, wlUpdate)).To(gomega.Succeed())

		ginkgo.By("waiting for WorkloadReconciler to create an unactivated ComputeDomain")
		var createdCD nvv1beta1.ComputeDomain
		gomega.Eventually(func(g gomega.Gomega) {
			cdList := &nvv1beta1.ComputeDomainList{}
			g.Expect(k8sClient.List(ctx, cdList, client.InNamespace(ns.Name))).To(gomega.Succeed())
			g.Expect(cdList.Items).To(gomega.HaveLen(1))
			createdCD = cdList.Items[0]
			g.Expect(createdCD.Labels).To(gomega.HaveKeyWithValue(constants.WorkloadUIDLabel, string(wl.UID)))
			g.Expect(createdCD.Annotations).NotTo(gomega.HaveKey(constants.ActivatedAnnotation))
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		ginkgo.By("creating the matching ResourceClaimTemplate and verifying activation key and Ready status")
		wlBeforeActivation := &kueue.Workload{}
		gomega.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(wl), wlBeforeActivation)).To(gomega.Succeed())
		wantActivationKey := controller.ComputeActivationKey(
			wlBeforeActivation,
			&wlBeforeActivation.Status.AdmissionChecks[0],
		)

		rct := utiltesting.MakeResourceClaimTemplate(createdCD.Name, ns.Name).
			ComputeDomainUID(createdCD.UID).
			WorkloadTarget().
			Obj()
		gomega.Expect(k8sClient.Create(ctx, rct)).To(gomega.Succeed())

		gomega.Eventually(func(g gomega.Gomega) {
			gotCD := &nvv1beta1.ComputeDomain{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(&createdCD), gotCD)).To(gomega.Succeed())
			g.Expect(gotCD.Annotations).To(
				gomega.HaveKeyWithValue(constants.ActivatedAnnotation, wantActivationKey),
			)

			gotWL := &kueue.Workload{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(wl), gotWL)).To(gomega.Succeed())
			g.Expect(gotWL.Status.AdmissionChecks).To(gomega.HaveLen(1))
			g.Expect(gotWL.Status.AdmissionChecks[0].State).To(gomega.Equal(kueue.CheckStateReady))
			g.Expect(gotWL.Status.AdmissionChecks[0].PodSetUpdates).To(gomega.HaveLen(1))
			g.Expect(gotWL.Status.AdmissionChecks[0].PodSetUpdates[0].Labels).To(
				gomega.HaveKeyWithValue(constants.PodComputeDomainLabel, createdCD.Name),
			)
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		ginkgo.By("verifying CleanupReconciler keeps the activated ComputeDomain alive")
		gomega.Consistently(func(g gomega.Gomega) {
			gotCD := &nvv1beta1.ComputeDomain{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(&createdCD), gotCD)).To(gomega.Succeed())
			g.Expect(gotCD.DeletionTimestamp.IsZero()).To(gomega.BeTrue())
		}, consistentlyDuration, pollInterval).Should(gomega.Succeed())
	})

	ginkgo.It("keeps activated CD across benign bumps and recovers after eviction", func(ctx ginkgo.SpecContext) {
		now := time.Now().UTC()

		const otherControllerName = "example.com/other-controller"
		otherACName := kueue.AdmissionCheckReference("other-" + ns.Name)
		otherAC := utiltesting.MakeAdmissionCheck(string(otherACName)).
			ControllerName(otherControllerName).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, otherAC)).To(gomega.Succeed())
		ginkgo.DeferCleanup(func(ctx ginkgo.SpecContext) {
			gomega.Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, otherAC))).To(gomega.Succeed())
		})
		gomega.Eventually(func(g gomega.Gomega) {
			cached := &kueue.AdmissionCheck{}
			g.Expect(mgrClient.Get(ctx, client.ObjectKeyFromObject(otherAC), cached)).To(gomega.Succeed())
			g.Expect(cached.Spec.ControllerName).To(gomega.Equal(otherControllerName))
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		ginkgo.By("creating a GPU Workload with QuotaReserved and waiting for unactivated cd1")
		wl := utiltesting.MakeWorkload("wl-post-conflict", ns.Name).
			PodSets(utiltesting.MakePodSet(combinedWorkersPodSet, 1).Container(combinedContainerName, gpuOne, gpuOne).Obj()).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, wl)).To(gomega.Succeed())

		wlUpdate := utiltesting.FromWorkload(wl).
			ReserveQuotaAt(utiltesting.MakeAdmission(combinedClusterQueue).PodSet(combinedWorkersPodSet, 1).Obj(), now).
			AdmissionChecks(utiltesting.MakeAdmissionCheckState(acName).LastTransitionTime(now).Obj()).
			Obj()
		gomega.Expect(k8sClient.Status().Update(ctx, wlUpdate)).To(gomega.Succeed())

		var cd1 nvv1beta1.ComputeDomain
		gomega.Eventually(func(g gomega.Gomega) {
			cdList := &nvv1beta1.ComputeDomainList{}
			g.Expect(k8sClient.List(ctx, cdList, client.InNamespace(ns.Name))).To(gomega.Succeed())
			g.Expect(cdList.Items).To(gomega.HaveLen(1))
			cd1 = cdList.Items[0]
			g.Expect(cd1.Annotations).NotTo(gomega.HaveKey(constants.ActivatedAnnotation))
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		ginkgo.By("stamping cd1 with the current activation key and verifying Cleanup keeps it across benign updates")
		currentWL := &kueue.Workload{}
		gomega.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(wl), currentWL)).To(gomega.Succeed())
		matchedRV := currentWL.ResourceVersion
		activationKey := controller.ComputeActivationKey(currentWL, &currentWL.Status.AdmissionChecks[0])

		gomega.Eventually(func(g gomega.Gomega) {
			cachedWL := &kueue.Workload{}
			g.Expect(mgrClient.Get(ctx, client.ObjectKeyFromObject(wl), cachedWL)).To(gomega.Succeed())
			g.Expect(cachedWL.ResourceVersion).To(gomega.Equal(matchedRV))
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		gomega.Eventually(func(g gomega.Gomega) {
			gotCD := &nvv1beta1.ComputeDomain{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(&cd1), gotCD)).To(gomega.Succeed())
			patch := client.MergeFrom(gotCD.DeepCopy())
			if gotCD.Annotations == nil {
				gotCD.Annotations = make(map[string]string, 1)
			}
			gotCD.Annotations[constants.ActivatedAnnotation] = activationKey
			g.Expect(k8sClient.Patch(ctx, gotCD, patch)).To(gomega.Succeed())
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		gomega.Eventually(func(g gomega.Gomega) {
			latestWL := &kueue.Workload{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(wl), latestWL)).To(gomega.Succeed())
			patch := client.MergeFrom(latestWL.DeepCopy())
			if latestWL.Annotations == nil {
				latestWL.Annotations = make(map[string]string, 1)
			}
			latestWL.Annotations["test.kueue-addons.gke.io/rv-bump"] = "1"
			g.Expect(k8sClient.Patch(ctx, latestWL, patch)).To(gomega.Succeed())
			g.Expect(latestWL.ResourceVersion).NotTo(gomega.Equal(matchedRV))
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		var bumpedRV string
		gomega.Eventually(func(g gomega.Gomega) {
			latestWL := &kueue.Workload{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(wl), latestWL)).To(gomega.Succeed())
			otherCheck := utiltesting.MakeAdmissionCheckState(otherACName).
				State(kueue.CheckStateReady).
				LastTransitionTime(now).
				Obj()
			updated := utiltesting.FromWorkload(latestWL).
				AdmissionChecks(latestWL.Status.AdmissionChecks[0], otherCheck).
				Obj()
			g.Expect(k8sClient.Status().Update(ctx, updated)).To(gomega.Succeed())
			bumpedRV = updated.ResourceVersion
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		gomega.Eventually(func(g gomega.Gomega) {
			cachedWL := &kueue.Workload{}
			g.Expect(mgrClient.Get(ctx, client.ObjectKeyFromObject(wl), cachedWL)).To(gomega.Succeed())
			g.Expect(cachedWL.ResourceVersion).To(gomega.Equal(bumpedRV))
			g.Expect(cachedWL.Status.AdmissionChecks).To(gomega.HaveLen(2))
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		gomega.Consistently(func(g gomega.Gomega) {
			gotCD := &nvv1beta1.ComputeDomain{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(&cd1), gotCD)).To(gomega.Succeed())
			g.Expect(gotCD.DeletionTimestamp.IsZero()).To(gomega.BeTrue())
			g.Expect(gotCD.Annotations).To(gomega.HaveKeyWithValue(constants.ActivatedAnnotation, activationKey))
		}, consistentlyDuration, pollInterval).Should(gomega.Succeed())

		ginkgo.By("advancing the Workload admission cycle with an eviction stat to trigger recovery")
		gomega.Eventually(func(g gomega.Gomega) {
			latestWL := &kueue.Workload{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(wl), latestWL)).To(gomega.Succeed())
			advanced := utiltesting.FromWorkload(latestWL).
				SchedulingStatsEviction(kueue.WorkloadEvictedByPreemption, "", 1).
				Obj()
			g.Expect(k8sClient.Status().Update(ctx, advanced)).To(gomega.Succeed())
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		ginkgo.By("verifying Cleanup deletes cd1 and WorkloadReconciler creates fresh cd2")
		var cd2 nvv1beta1.ComputeDomain
		gomega.Eventually(func(g gomega.Gomega) {
			err := k8sClient.Get(ctx, client.ObjectKeyFromObject(&cd1), &nvv1beta1.ComputeDomain{})
			g.Expect(apierrors.IsNotFound(err)).To(gomega.BeTrue())

			cdList := &nvv1beta1.ComputeDomainList{}
			g.Expect(k8sClient.List(ctx, cdList, client.InNamespace(ns.Name))).To(gomega.Succeed())
			g.Expect(cdList.Items).To(gomega.HaveLen(1))
			g.Expect(cdList.Items[0].Name).NotTo(gomega.Equal(cd1.Name))
			cd2 = cdList.Items[0]
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		ginkgo.By("creating the matching ResourceClaimTemplate for cd2 and verifying Ready and persistence")
		rct2 := utiltesting.MakeResourceClaimTemplate(cd2.Name, ns.Name).
			ComputeDomainUID(cd2.UID).
			WorkloadTarget().
			Obj()
		gomega.Expect(k8sClient.Create(ctx, rct2)).To(gomega.Succeed())

		gomega.Eventually(func(g gomega.Gomega) {
			gotWL := &kueue.Workload{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(wl), gotWL)).To(gomega.Succeed())
			g.Expect(gotWL.Status.AdmissionChecks).To(gomega.HaveLen(2))
			idx := slices.IndexFunc(gotWL.Status.AdmissionChecks, func(c kueue.AdmissionCheckState) bool {
				return c.Name == acName
			})
			g.Expect(idx).NotTo(gomega.Equal(-1))
			g.Expect(gotWL.Status.AdmissionChecks[idx].State).To(gomega.Equal(kueue.CheckStateReady))
			g.Expect(gotWL.Status.AdmissionChecks[idx].PodSetUpdates).To(gomega.HaveLen(1))
			g.Expect(gotWL.Status.AdmissionChecks[idx].PodSetUpdates[0].Labels).To(
				gomega.HaveKeyWithValue(constants.PodComputeDomainLabel, cd2.Name),
			)
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		gomega.Consistently(func(g gomega.Gomega) {
			gotCD := &nvv1beta1.ComputeDomain{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(&cd2), gotCD)).To(gomega.Succeed())
			g.Expect(gotCD.DeletionTimestamp.IsZero()).To(gomega.BeTrue())
		}, consistentlyDuration, pollInterval).Should(gomega.Succeed())
	})

	ginkgo.It("drains active Pods on eviction before re-admitting with a fresh CD", func(ctx ginkgo.SpecContext) {
		now := time.Now().UTC()

		ginkgo.By("admitting a GPU Workload with cd1 and its ResourceClaimTemplate")
		wl := utiltesting.MakeWorkload("wl-evict-handoff", ns.Name).
			PodSets(utiltesting.MakePodSet(combinedWorkersPodSet, 1).Container(combinedContainerName, gpuOne, gpuOne).Obj()).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, wl)).To(gomega.Succeed())

		wlUpdate := utiltesting.FromWorkload(wl).
			ReserveQuotaAt(utiltesting.MakeAdmission(combinedClusterQueue).PodSet(combinedWorkersPodSet, 1).Obj(), now).
			AdmissionChecks(utiltesting.MakeAdmissionCheckState(acName).LastTransitionTime(now).Obj()).
			Obj()
		gomega.Expect(k8sClient.Status().Update(ctx, wlUpdate)).To(gomega.Succeed())

		var cd1 nvv1beta1.ComputeDomain
		gomega.Eventually(func(g gomega.Gomega) {
			cdList := &nvv1beta1.ComputeDomainList{}
			g.Expect(k8sClient.List(ctx, cdList, client.InNamespace(ns.Name))).To(gomega.Succeed())
			g.Expect(cdList.Items).To(gomega.HaveLen(1))
			cd1 = cdList.Items[0]
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		rct1 := utiltesting.MakeResourceClaimTemplate(cd1.Name, ns.Name).
			ComputeDomainUID(cd1.UID).
			WorkloadTarget().
			Obj()
		gomega.Expect(k8sClient.Create(ctx, rct1)).To(gomega.Succeed())

		gomega.Eventually(func(g gomega.Gomega) {
			gotWL := &kueue.Workload{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(wl), gotWL)).To(gomega.Succeed())
			g.Expect(gotWL.Status.AdmissionChecks).To(gomega.HaveLen(1))
			g.Expect(gotWL.Status.AdmissionChecks[0].State).To(gomega.Equal(kueue.CheckStateReady))
			g.Expect(gotWL.Status.AdmissionChecks[0].PodSetUpdates).To(gomega.HaveLen(1))
			g.Expect(gotWL.Status.AdmissionChecks[0].PodSetUpdates[0].Labels).To(
				gomega.HaveKeyWithValue(constants.PodComputeDomainLabel, cd1.Name),
			)
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		ginkgo.By("creating a Running labeled Pod for cd1 and waiting for the manager cache to sync")
		pod := utiltesting.MakePod("worker-handoff", ns.Name).
			Label(constants.PodComputeDomainLabel, cd1.Name).
			Container(combinedContainerName).
			Image(combinedPauseImage).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, pod)).To(gomega.Succeed())
		pod.Status.Phase = corev1.PodRunning
		gomega.Expect(k8sClient.Status().Update(ctx, pod)).To(gomega.Succeed())

		gomega.Eventually(func(g gomega.Gomega) {
			cachedPod := &corev1.Pod{}
			g.Expect(mgrClient.Get(ctx, client.ObjectKeyFromObject(pod), cachedPod)).To(gomega.Succeed())
			g.Expect(cachedPod.Status.Phase).To(gomega.Equal(corev1.PodRunning))
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		ginkgo.By("evicting the Workload and verifying teardown-started-at is recorded on cd1")
		gomega.Eventually(func(g gomega.Gomega) {
			current := &kueue.Workload{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(wl), current)).To(gomega.Succeed())
			evicted := utiltesting.FromWorkload(current).
				EvictedAt(now).
				SchedulingStatsEviction(kueue.WorkloadEvictedByPreemption, "", 1).
				Obj()
			g.Expect(k8sClient.Status().Update(ctx, evicted)).To(gomega.Succeed())
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		gomega.Eventually(func(g gomega.Gomega) {
			gotCD := &nvv1beta1.ComputeDomain{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(&cd1), gotCD)).To(gomega.Succeed())
			g.Expect(gotCD.Annotations).To(gomega.HaveKey(constants.TeardownStartedAtAnnotation))
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		ginkgo.By("clearing Evicted and resetting the check to Pending within the same second while the Pod is Running")
		gomega.Eventually(func(g gomega.Gomega) {
			current := &kueue.Workload{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(wl), current)).To(gomega.Succeed())
			reAdmit := utiltesting.FromWorkload(current).
				EvictedFalseAt(now).
				AdmissionChecks(utiltesting.MakeAdmissionCheckState(acName).LastTransitionTime(now).Obj()).
				Obj()
			g.Expect(k8sClient.Status().Update(ctx, reAdmit)).To(gomega.Succeed())
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		ginkgo.By("verifying WorkloadReconciler waits on stale cd1 and creates no second ComputeDomain")
		gomega.Eventually(func(g gomega.Gomega) {
			gotWL := &kueue.Workload{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(wl), gotWL)).To(gomega.Succeed())
			g.Expect(gotWL.Status.AdmissionChecks).To(gomega.HaveLen(1))
			g.Expect(gotWL.Status.AdmissionChecks[0].State).To(gomega.Equal(kueue.CheckStatePending))
			g.Expect(gotWL.Status.AdmissionChecks[0].Message).To(gomega.ContainSubstring(cd1.Name))
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		gomega.Consistently(func(g gomega.Gomega) {
			cdList := &nvv1beta1.ComputeDomainList{}
			g.Expect(k8sClient.List(ctx, cdList, client.InNamespace(ns.Name))).To(gomega.Succeed())
			g.Expect(cdList.Items).To(gomega.HaveLen(1))
			g.Expect(cdList.Items[0].Name).To(gomega.Equal(cd1.Name))
		}, consistentlyDuration, pollInterval).Should(gomega.Succeed())

		ginkgo.By("transitioning the Pod to Succeeded and verifying handoff from cd1 to fresh cd2")
		gomega.Eventually(func(g gomega.Gomega) {
			current := &corev1.Pod{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(pod), current)).To(gomega.Succeed())
			current.Status.Phase = corev1.PodSucceeded
			g.Expect(k8sClient.Status().Update(ctx, current)).To(gomega.Succeed())
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		var cd2 nvv1beta1.ComputeDomain
		gomega.Eventually(func(g gomega.Gomega) {
			err := k8sClient.Get(ctx, client.ObjectKeyFromObject(&cd1), &nvv1beta1.ComputeDomain{})
			g.Expect(apierrors.IsNotFound(err)).To(gomega.BeTrue())

			cdList := &nvv1beta1.ComputeDomainList{}
			g.Expect(k8sClient.List(ctx, cdList, client.InNamespace(ns.Name))).To(gomega.Succeed())
			g.Expect(cdList.Items).To(gomega.HaveLen(1))
			g.Expect(cdList.Items[0].Name).NotTo(gomega.Equal(cd1.Name))
			cd2 = cdList.Items[0]
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		ginkgo.By("creating the matching ResourceClaimTemplate for cd2 and verifying check becomes Ready")
		rct2 := utiltesting.MakeResourceClaimTemplate(cd2.Name, ns.Name).
			ComputeDomainUID(cd2.UID).
			WorkloadTarget().
			Obj()
		gomega.Expect(k8sClient.Create(ctx, rct2)).To(gomega.Succeed())

		gomega.Eventually(func(g gomega.Gomega) {
			gotWL := &kueue.Workload{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(wl), gotWL)).To(gomega.Succeed())
			g.Expect(gotWL.Status.AdmissionChecks).To(gomega.HaveLen(1))
			g.Expect(gotWL.Status.AdmissionChecks[0].State).To(gomega.Equal(kueue.CheckStateReady))
			g.Expect(gotWL.Status.AdmissionChecks[0].PodSetUpdates).To(gomega.HaveLen(1))
			g.Expect(gotWL.Status.AdmissionChecks[0].PodSetUpdates[0].Labels).To(
				gomega.HaveKeyWithValue(constants.PodComputeDomainLabel, cd2.Name),
			)
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		ginkgo.By("verifying no teardown timeout Event was emitted for the Workload")
		gomega.Consistently(func(g gomega.Gomega) {
			eventList := &eventsv1.EventList{}
			g.Expect(k8sClient.List(ctx, eventList, client.InNamespace(ns.Name))).To(gomega.Succeed())
			hasTimeoutEvent := slices.ContainsFunc(eventList.Items, func(ev eventsv1.Event) bool {
				return ev.Reason == combinedTeardownTimeoutEventName && ev.Regarding.UID == wl.UID
			})
			g.Expect(hasTimeoutEvent).To(gomega.BeFalse())
		}, consistentlyDuration, pollInterval).Should(gomega.Succeed())
	})

	ginkgo.It("immediately cleans up ComputeDomain when managed AdmissionCheck is deleted", func(ctx ginkgo.SpecContext) {
		now := time.Now().UTC()

		wl := utiltesting.MakeWorkload("wl-ac-deleted", ns.Name).
			PodSets(utiltesting.MakePodSet(combinedWorkersPodSet, 1).Container(combinedContainerName, gpuOne, gpuOne).Obj()).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, wl)).To(gomega.Succeed())

		wlUpdate := utiltesting.FromWorkload(wl).
			ReserveQuotaAt(utiltesting.MakeAdmission(combinedClusterQueue).PodSet(combinedWorkersPodSet, 1).Obj(), now).
			AdmissionChecks(utiltesting.MakeAdmissionCheckState(acName).LastTransitionTime(now).Obj()).
			Obj()
		gomega.Expect(k8sClient.Status().Update(ctx, wlUpdate)).To(gomega.Succeed())

		var cd nvv1beta1.ComputeDomain
		gomega.Eventually(func(g gomega.Gomega) {
			cdList := &nvv1beta1.ComputeDomainList{}
			g.Expect(k8sClient.List(ctx, cdList, client.InNamespace(ns.Name))).To(gomega.Succeed())
			g.Expect(cdList.Items).To(gomega.HaveLen(1))
			cd = cdList.Items[0]
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		rct := utiltesting.MakeResourceClaimTemplate(cd.Name, ns.Name).
			ComputeDomainUID(cd.UID).
			WorkloadTarget().
			Obj()
		gomega.Expect(k8sClient.Create(ctx, rct)).To(gomega.Succeed())

		gomega.Eventually(func(g gomega.Gomega) {
			gotWL := &kueue.Workload{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(wl), gotWL)).To(gomega.Succeed())
			g.Expect(gotWL.Status.AdmissionChecks[0].State).To(gomega.Equal(kueue.CheckStateReady))
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		ginkgo.By("deleting the AdmissionCheck triggers CleanupReconciler immediately via watch")
		ac := &kueue.AdmissionCheck{}
		gomega.Expect(k8sClient.Get(ctx, client.ObjectKey{Name: string(acName)}, ac)).To(gomega.Succeed())
		gomega.Expect(k8sClient.Delete(ctx, ac)).To(gomega.Succeed())

		gomega.Eventually(func(g gomega.Gomega) {
			err := k8sClient.Get(ctx, client.ObjectKeyFromObject(&cd), &nvv1beta1.ComputeDomain{})
			g.Expect(apierrors.IsNotFound(err)).To(gomega.BeTrue())
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())
	})
})
