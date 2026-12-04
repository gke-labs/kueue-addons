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

package cleanup_test

import (
	"context"
	"slices"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	eventsv1 "k8s.io/api/events/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlconfig "sigs.k8s.io/controller-runtime/pkg/config"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	nvv1beta1 "sigs.k8s.io/dra-driver-nvidia-gpu/api/nvidia.com/resource/v1beta1"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/internal/constants"
	"github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/internal/controller"
	utiltesting "github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/internal/util/testing"
)

const (
	cleanupPodSetName          = kueue.PodSetReference("workers")
	cleanupContainerName       = "trainer"
	cleanupPauseImage          = "registry.k8s.io/pause:3.10"
	teardownTimeoutEventReason = "ComputeDomainTeardownTimeout"
	cleanupControllerName      = "computedomain-cleanup"
	reconcileTotalMetricName   = "controller_runtime_reconcile_total"
	integrationResyncPeriod    = 1200 * time.Millisecond
)

var _ = ginkgo.Describe("CleanupReconciler", func() {
	var (
		ns     *corev1.Namespace
		acName kueue.AdmissionCheckReference
	)

	ginkgo.BeforeEach(func(ctx ginkgo.SpecContext) {
		ns = &corev1.Namespace{GenerateName: "cleanup-test-"}
		gomega.Expect(k8sClient.Create(ctx, ns)).To(gomega.Succeed())
		ginkgo.DeferCleanup(func(ctx ginkgo.SpecContext) {
			inNS := client.InNamespace(ns.Name)
			gomega.Expect(k8sClient.DeleteAllOf(ctx, &nvv1beta1.ComputeDomain{}, inNS)).To(gomega.Succeed())
			gomega.Expect(k8sClient.DeleteAllOf(ctx, &kueue.Workload{}, inNS)).To(gomega.Succeed())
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
			cachedAC := &kueue.AdmissionCheck{}
			g.Expect(mgrClient.Get(ctx, client.ObjectKeyFromObject(ac), cachedAC)).To(gomega.Succeed())
			g.Expect(cachedAC.Spec.ControllerName).To(gomega.Equal(constants.ControllerName))
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())
	})

	ginkgo.It("deletes an orphan managed ComputeDomain and ignores unmanaged ones", func(ctx ginkgo.SpecContext) {
		ginkgo.By("creating an unmanaged ComputeDomain and an orphan managed ComputeDomain")
		unmanagedCD := utiltesting.MakeComputeDomain("cd-unmanaged", ns.Name).Obj()
		gomega.Expect(k8sClient.Create(ctx, unmanagedCD)).To(gomega.Succeed())

		orphanCD := utiltesting.MakeComputeDomain("cd-orphan", ns.Name).
			WorkloadUID(types.UID("missing-workload-uid")).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, orphanCD)).To(gomega.Succeed())

		ginkgo.By("verifying the orphan managed ComputeDomain is deleted")
		gomega.Eventually(func(g gomega.Gomega) {
			err := k8sClient.Get(ctx, client.ObjectKeyFromObject(orphanCD), &nvv1beta1.ComputeDomain{})
			g.Expect(apierrors.IsNotFound(err)).To(gomega.BeTrue())
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		ginkgo.By("verifying the unmanaged ComputeDomain remains untouched")
		gomega.Consistently(func(g gomega.Gomega) {
			got := &nvv1beta1.ComputeDomain{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(unmanagedCD), got)).To(gomega.Succeed())
		}, consistentlyDuration, pollInterval).Should(gomega.Succeed())
	})

	ginkgo.It("keeps an active ComputeDomain and deletes it after Workload eviction", func(ctx ginkgo.SpecContext) {
		const cdName = "cd-active"
		now := time.Now().UTC()

		ginkgo.By("creating an active Workload with QuotaReserved and a Ready AdmissionCheck")
		wl := utiltesting.MakeWorkload("wl-active", ns.Name).
			PodSets(utiltesting.MakePodSet(cleanupPodSetName, 1).Container(cleanupContainerName, nil, nil).Obj()).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, wl)).To(gomega.Succeed())

		wlUpdate := utiltesting.FromWorkload(wl).
			ReserveQuotaAt(utiltesting.MakeAdmission("cq").PodSet(cleanupPodSetName, 1).Obj(), now).
			AdmissionChecks(
				utiltesting.MakeAdmissionCheckState(acName).
					State(kueue.CheckStateReady).
					LastTransitionTime(now).
					PodSetUpdates(kueue.PodSetUpdate{
						Name: cleanupPodSetName,
						Labels: map[string]string{
							constants.PodComputeDomainLabel: cdName,
						},
					}).
					Obj(),
			).
			Obj()
		gomega.Expect(k8sClient.Status().Update(ctx, wlUpdate)).To(gomega.Succeed())

		ginkgo.By("waiting for the manager cache to observe the Workload status")
		gomega.Eventually(func(g gomega.Gomega) {
			cachedWL := &kueue.Workload{}
			g.Expect(mgrClient.Get(ctx, client.ObjectKeyFromObject(wl), cachedWL)).To(gomega.Succeed())
			g.Expect(apimeta.IsStatusConditionTrue(cachedWL.Status.Conditions, kueue.WorkloadQuotaReserved)).To(gomega.BeTrue())
			g.Expect(cachedWL.Status.AdmissionChecks).To(gomega.BeComparableTo(wlUpdate.Status.AdmissionChecks))
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		ginkgo.By("creating the active ComputeDomain and verifying it is kept")
		cd := utiltesting.MakeComputeDomain(cdName, ns.Name).
			WorkloadUID(wl.UID).
			Activated(wlUpdate.ResourceVersion).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, cd)).To(gomega.Succeed())

		gomega.Consistently(func(g gomega.Gomega) {
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(cd), &nvv1beta1.ComputeDomain{})).To(gomega.Succeed())
		}, consistentlyDuration, pollInterval).Should(gomega.Succeed())

		ginkgo.By("evicting the Workload while QuotaReserved is still True")
		gomega.Eventually(func(g gomega.Gomega) {
			current := &kueue.Workload{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(wl), current)).To(gomega.Succeed())
			evicted := utiltesting.FromWorkload(current).EvictedAt(now).Obj()
			g.Expect(k8sClient.Status().Update(ctx, evicted)).To(gomega.Succeed())
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		ginkgo.By("verifying the ComputeDomain is deleted after eviction")
		gomega.Eventually(func(g gomega.Gomega) {
			err := k8sClient.Get(ctx, client.ObjectKeyFromObject(cd), &nvv1beta1.ComputeDomain{})
			g.Expect(apierrors.IsNotFound(err)).To(gomega.BeTrue())
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())
	})

	ginkgo.It("waits for active Pods to finish before deleting a stale ComputeDomain", func(ctx ginkgo.SpecContext) {
		const cdName = "cd-drain"
		now := time.Now().UTC()

		ginkgo.By("creating an active Workload and Running labeled Pod")
		wl := utiltesting.MakeWorkload("wl-drain", ns.Name).
			PodSets(utiltesting.MakePodSet(cleanupPodSetName, 1).Container(cleanupContainerName, nil, nil).Obj()).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, wl)).To(gomega.Succeed())

		wlUpdate := utiltesting.FromWorkload(wl).
			ReserveQuotaAt(utiltesting.MakeAdmission("cq").PodSet(cleanupPodSetName, 1).Obj(), now).
			AdmissionChecks(
				utiltesting.MakeAdmissionCheckState(acName).
					State(kueue.CheckStateReady).
					LastTransitionTime(now).
					PodSetUpdates(kueue.PodSetUpdate{
						Name: cleanupPodSetName,
						Labels: map[string]string{
							constants.PodComputeDomainLabel: cdName,
						},
					}).
					Obj(),
			).
			Obj()
		gomega.Expect(k8sClient.Status().Update(ctx, wlUpdate)).To(gomega.Succeed())

		pod := &corev1.Pod{
			Name:      "worker-0",
			Namespace: ns.Name,
			Labels:    map[string]string{constants.PodComputeDomainLabel: cdName},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{{Name: cleanupContainerName, Image: cleanupPauseImage}},
			},
		}
		gomega.Expect(k8sClient.Create(ctx, pod)).To(gomega.Succeed())
		pod.Status.Phase = corev1.PodRunning
		gomega.Expect(k8sClient.Status().Update(ctx, pod)).To(gomega.Succeed())

		ginkgo.By("waiting for the manager cache to observe the Workload status and Running Pod")
		gomega.Eventually(func(g gomega.Gomega) {
			cachedWL := &kueue.Workload{}
			g.Expect(mgrClient.Get(ctx, client.ObjectKeyFromObject(wl), cachedWL)).To(gomega.Succeed())
			g.Expect(apimeta.IsStatusConditionTrue(cachedWL.Status.Conditions, kueue.WorkloadQuotaReserved)).To(gomega.BeTrue())
			g.Expect(cachedWL.Status.AdmissionChecks).To(gomega.BeComparableTo(wlUpdate.Status.AdmissionChecks))

			cachedPod := &corev1.Pod{}
			g.Expect(mgrClient.Get(ctx, client.ObjectKeyFromObject(pod), cachedPod)).To(gomega.Succeed())
			g.Expect(cachedPod.Status.Phase).To(gomega.Equal(corev1.PodRunning))
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		ginkgo.By("creating the ComputeDomain and marking the Workload Finished while the Pod is still Running")
		cd := utiltesting.MakeComputeDomain(cdName, ns.Name).
			WorkloadUID(wl.UID).
			Activated(wlUpdate.ResourceVersion).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, cd)).To(gomega.Succeed())

		gomega.Eventually(func(g gomega.Gomega) {
			current := &kueue.Workload{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(wl), current)).To(gomega.Succeed())
			finished := utiltesting.FromWorkload(current).FinishedAt(now).Obj()
			g.Expect(k8sClient.Status().Update(ctx, finished)).To(gomega.Succeed())
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		ginkgo.By("verifying teardown-started-at is recorded and the ComputeDomain waits while the Pod runs")
		gomega.Eventually(func(g gomega.Gomega) {
			got := &nvv1beta1.ComputeDomain{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(cd), got)).To(gomega.Succeed())
			g.Expect(got.Annotations).To(gomega.HaveKey(constants.TeardownStartedAtAnnotation))
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		gomega.Consistently(func(g gomega.Gomega) {
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(cd), &nvv1beta1.ComputeDomain{})).To(gomega.Succeed())
		}, consistentlyDuration, pollInterval).Should(gomega.Succeed())

		ginkgo.By("transitioning the Pod to Succeeded and verifying the ComputeDomain is deleted")
		gomega.Eventually(func(g gomega.Gomega) {
			current := &corev1.Pod{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(pod), current)).To(gomega.Succeed())
			current.Status.Phase = corev1.PodSucceeded
			g.Expect(k8sClient.Status().Update(ctx, current)).To(gomega.Succeed())
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		gomega.Eventually(func(g gomega.Gomega) {
			err := k8sClient.Get(ctx, client.ObjectKeyFromObject(cd), &nvv1beta1.ComputeDomain{})
			g.Expect(apierrors.IsNotFound(err)).To(gomega.BeTrue())
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		ginkgo.By("verifying no teardown timeout Event was emitted for the Workload")
		gomega.Consistently(func(g gomega.Gomega) {
			eventList := &eventsv1.EventList{}
			g.Expect(k8sClient.List(ctx, eventList, client.InNamespace(ns.Name))).To(gomega.Succeed())
			hasTimeoutEvent := slices.ContainsFunc(eventList.Items, func(ev eventsv1.Event) bool {
				return ev.Reason == teardownTimeoutEventReason && ev.Regarding.UID == wl.UID
			})
			g.Expect(hasTimeoutEvent).To(gomega.BeFalse())
		}, consistentlyDuration, pollInterval).Should(gomega.Succeed())
	})

	ginkgo.It("deletes a stale ComputeDomain after teardown timeout with an active Pod", func(ctx ginkgo.SpecContext) {
		const cdName = "cd-timeout"
		now := time.Now().UTC()

		ginkgo.By("creating an active Workload and Running labeled Pod")
		wl := utiltesting.MakeWorkload("wl-timeout", ns.Name).
			PodSets(utiltesting.MakePodSet(cleanupPodSetName, 1).Container(cleanupContainerName, nil, nil).Obj()).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, wl)).To(gomega.Succeed())

		wlUpdate := utiltesting.FromWorkload(wl).
			ReserveQuotaAt(utiltesting.MakeAdmission("cq").PodSet(cleanupPodSetName, 1).Obj(), now).
			AdmissionChecks(
				utiltesting.MakeAdmissionCheckState(acName).
					State(kueue.CheckStateReady).
					LastTransitionTime(now).
					PodSetUpdates(kueue.PodSetUpdate{
						Name: cleanupPodSetName,
						Labels: map[string]string{
							constants.PodComputeDomainLabel: cdName,
						},
					}).
					Obj(),
			).
			Obj()
		gomega.Expect(k8sClient.Status().Update(ctx, wlUpdate)).To(gomega.Succeed())

		pod := &corev1.Pod{
			Name:      "worker-stuck",
			Namespace: ns.Name,
			Labels:    map[string]string{constants.PodComputeDomainLabel: cdName},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{{Name: cleanupContainerName, Image: cleanupPauseImage}},
			},
		}
		gomega.Expect(k8sClient.Create(ctx, pod)).To(gomega.Succeed())
		pod.Status.Phase = corev1.PodRunning
		gomega.Expect(k8sClient.Status().Update(ctx, pod)).To(gomega.Succeed())

		ginkgo.By("waiting for the manager cache to observe the Workload status and Running Pod")
		gomega.Eventually(func(g gomega.Gomega) {
			cachedWL := &kueue.Workload{}
			g.Expect(mgrClient.Get(ctx, client.ObjectKeyFromObject(wl), cachedWL)).To(gomega.Succeed())
			g.Expect(apimeta.IsStatusConditionTrue(cachedWL.Status.Conditions, kueue.WorkloadQuotaReserved)).To(gomega.BeTrue())
			g.Expect(cachedWL.Status.AdmissionChecks).To(gomega.BeComparableTo(wlUpdate.Status.AdmissionChecks))

			cachedPod := &corev1.Pod{}
			g.Expect(mgrClient.Get(ctx, client.ObjectKeyFromObject(pod), cachedPod)).To(gomega.Succeed())
			g.Expect(cachedPod.Status.Phase).To(gomega.Equal(corev1.PodRunning))
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		ginkgo.By("creating the ComputeDomain and evicting the Workload while the Pod stays Running")
		cd := utiltesting.MakeComputeDomain(cdName, ns.Name).
			WorkloadUID(wl.UID).
			Activated(wlUpdate.ResourceVersion).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, cd)).To(gomega.Succeed())

		gomega.Eventually(func(g gomega.Gomega) {
			current := &kueue.Workload{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(wl), current)).To(gomega.Succeed())
			evicted := utiltesting.FromWorkload(current).EvictedAt(now).Obj()
			g.Expect(k8sClient.Status().Update(ctx, evicted)).To(gomega.Succeed())
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		ginkgo.By("verifying teardown-started-at is set and the ComputeDomain waits before the timeout")
		gomega.Eventually(func(g gomega.Gomega) {
			got := &nvv1beta1.ComputeDomain{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(cd), got)).To(gomega.Succeed())
			g.Expect(got.Annotations).To(gomega.HaveKey(constants.TeardownStartedAtAnnotation))
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		gomega.Consistently(func(g gomega.Gomega) {
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(cd), &nvv1beta1.ComputeDomain{})).To(gomega.Succeed())
		}, consistentlyDuration, pollInterval).Should(gomega.Succeed())

		ginkgo.By("verifying the ComputeDomain is deleted and a Warning Event is emitted after timeout")
		gomega.Eventually(func(g gomega.Gomega) {
			err := k8sClient.Get(ctx, client.ObjectKeyFromObject(cd), &nvv1beta1.ComputeDomain{})
			g.Expect(apierrors.IsNotFound(err)).To(gomega.BeTrue())
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		gomega.Eventually(func(g gomega.Gomega) {
			eventList := &eventsv1.EventList{}
			g.Expect(k8sClient.List(ctx, eventList, client.InNamespace(ns.Name))).To(gomega.Succeed())
			matched := slices.ContainsFunc(eventList.Items, func(ev eventsv1.Event) bool {
				return ev.Type == corev1.EventTypeWarning &&
					ev.Reason == teardownTimeoutEventReason &&
					ev.Regarding.Kind == "Workload" &&
					ev.Regarding.Namespace == wl.Namespace &&
					ev.Regarding.Name == wl.Name &&
					ev.Regarding.UID == wl.UID
			})
			g.Expect(matched).To(gomega.BeTrue())
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())
	})

	ginkgo.It("deletes stale CDs on Ready mismatch and activated Pending checks", func(ctx ginkgo.SpecContext) {
		const currentCDName = "cd-current"
		now := time.Now().UTC()

		ginkgo.By("creating an active Workload with Ready check naming cd-current")
		wl := utiltesting.MakeWorkload("wl-switch", ns.Name).
			PodSets(utiltesting.MakePodSet(cleanupPodSetName, 1).Container(cleanupContainerName, nil, nil).Obj()).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, wl)).To(gomega.Succeed())

		wlUpdate := utiltesting.FromWorkload(wl).
			ReserveQuotaAt(utiltesting.MakeAdmission("cq").PodSet(cleanupPodSetName, 1).Obj(), now).
			AdmissionChecks(
				utiltesting.MakeAdmissionCheckState(acName).
					State(kueue.CheckStateReady).
					LastTransitionTime(now).
					PodSetUpdates(kueue.PodSetUpdate{
						Name: cleanupPodSetName,
						Labels: map[string]string{
							constants.PodComputeDomainLabel: currentCDName,
						},
					}).
					Obj(),
			).
			Obj()
		gomega.Expect(k8sClient.Status().Update(ctx, wlUpdate)).To(gomega.Succeed())
		activatedRV := wlUpdate.ResourceVersion

		ginkgo.By("waiting for the manager cache to observe the Workload status")
		gomega.Eventually(func(g gomega.Gomega) {
			cachedWL := &kueue.Workload{}
			g.Expect(mgrClient.Get(ctx, client.ObjectKeyFromObject(wl), cachedWL)).To(gomega.Succeed())
			g.Expect(apimeta.IsStatusConditionTrue(cachedWL.Status.Conditions, kueue.WorkloadQuotaReserved)).To(gomega.BeTrue())
			g.Expect(cachedWL.Status.AdmissionChecks).To(gomega.BeComparableTo(wlUpdate.Status.AdmissionChecks))
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		ginkgo.By("creating cd-current and cd-old and verifying cd-old is deleted while cd-current is kept")
		currentCD := utiltesting.MakeComputeDomain(currentCDName, ns.Name).
			WorkloadUID(wl.UID).
			Activated(activatedRV).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, currentCD)).To(gomega.Succeed())

		oldCD := utiltesting.MakeComputeDomain("cd-old", ns.Name).
			WorkloadUID(wl.UID).
			Activated("stale-rv").
			Obj()
		gomega.Expect(k8sClient.Create(ctx, oldCD)).To(gomega.Succeed())

		gomega.Eventually(func(g gomega.Gomega) {
			err := k8sClient.Get(ctx, client.ObjectKeyFromObject(oldCD), &nvv1beta1.ComputeDomain{})
			g.Expect(apierrors.IsNotFound(err)).To(gomega.BeTrue())
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		gomega.Consistently(func(g gomega.Gomega) {
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(currentCD), &nvv1beta1.ComputeDomain{})).To(gomega.Succeed())
		}, consistentlyDuration, pollInterval).Should(gomega.Succeed())

		ginkgo.By("resetting the AdmissionCheck to Pending (advancing Workload RV) and verifying cd-current is deleted")
		gomega.Eventually(func(g gomega.Gomega) {
			current := &kueue.Workload{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(wl), current)).To(gomega.Succeed())
			pending := utiltesting.FromWorkload(current).
				AdmissionChecks(utiltesting.MakeAdmissionCheckState(acName).LastTransitionTime(now).Obj()).
				Obj()
			g.Expect(k8sClient.Status().Update(ctx, pending)).To(gomega.Succeed())
			g.Expect(pending.ResourceVersion).NotTo(gomega.Equal(activatedRV))
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		gomega.Eventually(func(g gomega.Gomega) {
			err := k8sClient.Get(ctx, client.ObjectKeyFromObject(currentCD), &nvv1beta1.ComputeDomain{})
			g.Expect(apierrors.IsNotFound(err)).To(gomega.BeTrue())
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())
	})

	ginkgo.It("deletes a stale ComputeDomain when its active Pod is deleted", func(ctx ginkgo.SpecContext) {
		const cdName = "cd-pod-delete"
		now := time.Now().UTC()

		ginkgo.By("creating an active Workload and Running labeled Pod")
		wl := utiltesting.MakeWorkload("wl-pod-delete", ns.Name).
			PodSets(utiltesting.MakePodSet(cleanupPodSetName, 1).Container(cleanupContainerName, nil, nil).Obj()).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, wl)).To(gomega.Succeed())

		wlUpdate := utiltesting.FromWorkload(wl).
			ReserveQuotaAt(utiltesting.MakeAdmission("cq").PodSet(cleanupPodSetName, 1).Obj(), now).
			AdmissionChecks(
				utiltesting.MakeAdmissionCheckState(acName).
					State(kueue.CheckStateReady).
					LastTransitionTime(now).
					PodSetUpdates(kueue.PodSetUpdate{
						Name: cleanupPodSetName,
						Labels: map[string]string{
							constants.PodComputeDomainLabel: cdName,
						},
					}).
					Obj(),
			).
			Obj()
		gomega.Expect(k8sClient.Status().Update(ctx, wlUpdate)).To(gomega.Succeed())

		pod := &corev1.Pod{
			Name:      "worker-deleted",
			Namespace: ns.Name,
			Labels:    map[string]string{constants.PodComputeDomainLabel: cdName},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{{Name: cleanupContainerName, Image: cleanupPauseImage}},
			},
		}
		gomega.Expect(k8sClient.Create(ctx, pod)).To(gomega.Succeed())
		pod.Status.Phase = corev1.PodRunning
		gomega.Expect(k8sClient.Status().Update(ctx, pod)).To(gomega.Succeed())

		ginkgo.By("waiting for the manager cache to observe the Workload status and Running Pod")
		gomega.Eventually(func(g gomega.Gomega) {
			cachedWL := &kueue.Workload{}
			g.Expect(mgrClient.Get(ctx, client.ObjectKeyFromObject(wl), cachedWL)).To(gomega.Succeed())
			g.Expect(apimeta.IsStatusConditionTrue(cachedWL.Status.Conditions, kueue.WorkloadQuotaReserved)).To(gomega.BeTrue())
			g.Expect(cachedWL.Status.AdmissionChecks).To(gomega.BeComparableTo(wlUpdate.Status.AdmissionChecks))

			cachedPod := &corev1.Pod{}
			g.Expect(mgrClient.Get(ctx, client.ObjectKeyFromObject(pod), cachedPod)).To(gomega.Succeed())
			g.Expect(cachedPod.Status.Phase).To(gomega.Equal(corev1.PodRunning))
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		ginkgo.By("creating the ComputeDomain and marking the Workload Finished while the Pod runs")
		cd := utiltesting.MakeComputeDomain(cdName, ns.Name).
			WorkloadUID(wl.UID).
			Activated(wlUpdate.ResourceVersion).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, cd)).To(gomega.Succeed())

		gomega.Eventually(func(g gomega.Gomega) {
			current := &kueue.Workload{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(wl), current)).To(gomega.Succeed())
			finished := utiltesting.FromWorkload(current).FinishedAt(now).Obj()
			g.Expect(k8sClient.Status().Update(ctx, finished)).To(gomega.Succeed())
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		ginkgo.By("verifying teardown-started-at is recorded and the ComputeDomain waits while the Pod exists")
		var startedAt time.Time
		gomega.Eventually(func(g gomega.Gomega) {
			got := &nvv1beta1.ComputeDomain{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(cd), got)).To(gomega.Succeed())
			g.Expect(got.Annotations).To(gomega.HaveKey(constants.TeardownStartedAtAnnotation))
			var parseErr error
			startedAt, parseErr = time.Parse(time.RFC3339Nano, got.Annotations[constants.TeardownStartedAtAnnotation])
			g.Expect(parseErr).NotTo(gomega.HaveOccurred())
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		gomega.Consistently(func(g gomega.Gomega) {
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(cd), &nvv1beta1.ComputeDomain{})).To(gomega.Succeed())
		}, consistentlyDuration, pollInterval).Should(gomega.Succeed())

		ginkgo.By("deleting the Running Pod immediately and verifying the ComputeDomain is deleted before timeout")
		// envtest has no kubelet to finalize terminating Pods, so force immediate removal with grace period 0.
		gomega.Expect(k8sClient.Delete(ctx, pod, client.GracePeriodSeconds(0))).To(gomega.Succeed())

		gomega.Eventually(func(g gomega.Gomega) {
			err := k8sClient.Get(ctx, client.ObjectKeyFromObject(pod), &corev1.Pod{})
			g.Expect(apierrors.IsNotFound(err)).To(gomega.BeTrue())
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		gomega.Eventually(func(g gomega.Gomega) {
			err := k8sClient.Get(ctx, client.ObjectKeyFromObject(cd), &nvv1beta1.ComputeDomain{})
			g.Expect(apierrors.IsNotFound(err)).To(gomega.BeTrue())
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())
		gomega.Expect(time.Now().UTC()).To(gomega.BeTemporally("<", startedAt.Add(integrationTeardownTimeout)))

		ginkgo.By("verifying no teardown timeout Event was emitted for the Workload")
		gomega.Consistently(func(g gomega.Gomega) {
			eventList := &eventsv1.EventList{}
			g.Expect(k8sClient.List(ctx, eventList, client.InNamespace(ns.Name))).To(gomega.Succeed())
			hasTimeoutEvent := slices.ContainsFunc(eventList.Items, func(ev eventsv1.Event) bool {
				return ev.Reason == teardownTimeoutEventReason && ev.Regarding.UID == wl.UID
			})
			g.Expect(hasTimeoutEvent).To(gomega.BeFalse())
		}, consistentlyDuration, pollInterval).Should(gomega.Succeed())
	})

	ginkgo.It("deletes a ComputeDomain after its owner Workload is deleted", func(ctx ginkgo.SpecContext) {
		const cdName = "cd-wl-delete"
		now := time.Now().UTC()

		ginkgo.By("creating an active Workload with QuotaReserved and a Ready AdmissionCheck")
		wl := utiltesting.MakeWorkload("wl-delete", ns.Name).
			PodSets(utiltesting.MakePodSet(cleanupPodSetName, 1).Container(cleanupContainerName, nil, nil).Obj()).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, wl)).To(gomega.Succeed())

		wlUpdate := utiltesting.FromWorkload(wl).
			ReserveQuotaAt(utiltesting.MakeAdmission("cq").PodSet(cleanupPodSetName, 1).Obj(), now).
			AdmissionChecks(
				utiltesting.MakeAdmissionCheckState(acName).
					State(kueue.CheckStateReady).
					LastTransitionTime(now).
					PodSetUpdates(kueue.PodSetUpdate{
						Name: cleanupPodSetName,
						Labels: map[string]string{
							constants.PodComputeDomainLabel: cdName,
						},
					}).
					Obj(),
			).
			Obj()
		gomega.Expect(k8sClient.Status().Update(ctx, wlUpdate)).To(gomega.Succeed())

		ginkgo.By("waiting for the manager cache to observe the Workload status")
		gomega.Eventually(func(g gomega.Gomega) {
			cachedWL := &kueue.Workload{}
			g.Expect(mgrClient.Get(ctx, client.ObjectKeyFromObject(wl), cachedWL)).To(gomega.Succeed())
			g.Expect(apimeta.IsStatusConditionTrue(cachedWL.Status.Conditions, kueue.WorkloadQuotaReserved)).To(gomega.BeTrue())
			g.Expect(cachedWL.Status.AdmissionChecks).To(gomega.BeComparableTo(wlUpdate.Status.AdmissionChecks))
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		ginkgo.By("creating the active ComputeDomain and verifying it is kept")
		cd := utiltesting.MakeComputeDomain(cdName, ns.Name).
			WorkloadUID(wl.UID).
			Activated(wlUpdate.ResourceVersion).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, cd)).To(gomega.Succeed())

		gomega.Consistently(func(g gomega.Gomega) {
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(cd), &nvv1beta1.ComputeDomain{})).To(gomega.Succeed())
		}, consistentlyDuration, pollInterval).Should(gomega.Succeed())

		ginkgo.By("deleting the owner Workload and verifying the ComputeDomain is deleted")
		gomega.Expect(k8sClient.Delete(ctx, wl)).To(gomega.Succeed())

		gomega.Eventually(func(g gomega.Gomega) {
			err := k8sClient.Get(ctx, client.ObjectKeyFromObject(wl), &kueue.Workload{})
			g.Expect(apierrors.IsNotFound(err)).To(gomega.BeTrue())
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		gomega.Eventually(func(g gomega.Gomega) {
			err := k8sClient.Get(ctx, client.ObjectKeyFromObject(cd), &nvv1beta1.ComputeDomain{})
			g.Expect(apierrors.IsNotFound(err)).To(gomega.BeTrue())
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())
	})

	ginkgo.It("reconciles a kept ComputeDomain on periodic resync", func(ctx ginkgo.SpecContext) {
		const cdName = "cd-resync"
		now := time.Now().UTC()

		ginkgo.By("waiting for the shared manager cache to contain no leftover managed ComputeDomains")
		gomega.Eventually(func(g gomega.Gomega) {
			cdList := &nvv1beta1.ComputeDomainList{}
			g.Expect(mgrClient.List(ctx, cdList)).To(gomega.Succeed())
			g.Expect(cdList.Items).To(gomega.BeEmpty())
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		ginkgo.By("starting a namespace-scoped manager with a periodic ComputeDomain resync")
		resyncCacheOpts, err := controller.CacheOptions(integrationResyncPeriod)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		resyncCacheOpts.DefaultNamespaces = map[string]cache.Config{ns.Name: {}}

		resyncMgr, err := ctrl.NewManager(restCfg, ctrl.Options{
			Scheme:  testScheme,
			Cache:   resyncCacheOpts,
			Metrics: metricsserver.Options{BindAddress: "0"},
			Controller: ctrlconfig.Controller{
				SkipNameValidation: new(true),
			},
		})
		gomega.Expect(err).NotTo(gomega.HaveOccurred())

		resyncCtx, cancelResyncMgr := context.WithCancel(context.Background())
		gomega.Expect(controller.SetupIndexers(resyncCtx, resyncMgr.GetFieldIndexer())).To(gomega.Succeed())
		gomega.Expect(controller.NewCleanupReconciler(
			resyncMgr.GetClient(),
			nil,
			controller.WithTeardownTimeout(integrationTeardownTimeout),
		).SetupWithManager(resyncMgr)).To(gomega.Succeed())

		resyncMgrDone := make(chan struct{})
		go func() {
			defer ginkgo.GinkgoRecover()
			defer close(resyncMgrDone)
			gomega.Expect(resyncMgr.Start(resyncCtx)).To(gomega.Succeed())
		}()
		ginkgo.DeferCleanup(func() {
			cancelResyncMgr()
			<-resyncMgrDone
		})
		gomega.Expect(resyncMgr.GetCache().WaitForCacheSync(ctx)).To(gomega.BeTrue())

		ginkgo.By("creating an active Workload and waiting for both manager caches to sync")
		wl := utiltesting.MakeWorkload("wl-resync", ns.Name).
			PodSets(utiltesting.MakePodSet(cleanupPodSetName, 1).Container(cleanupContainerName, nil, nil).Obj()).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, wl)).To(gomega.Succeed())

		wlUpdate := utiltesting.FromWorkload(wl).
			ReserveQuotaAt(utiltesting.MakeAdmission("cq").PodSet(cleanupPodSetName, 1).Obj(), now).
			AdmissionChecks(
				utiltesting.MakeAdmissionCheckState(acName).
					State(kueue.CheckStateReady).
					LastTransitionTime(now).
					PodSetUpdates(kueue.PodSetUpdate{
						Name: cleanupPodSetName,
						Labels: map[string]string{
							constants.PodComputeDomainLabel: cdName,
						},
					}).
					Obj(),
			).
			Obj()
		gomega.Expect(k8sClient.Status().Update(ctx, wlUpdate)).To(gomega.Succeed())

		resyncClient := resyncMgr.GetClient()
		gomega.Eventually(func(g gomega.Gomega) {
			cachedAC := &kueue.AdmissionCheck{}
			g.Expect(resyncClient.Get(ctx, types.NamespacedName{Name: string(acName)}, cachedAC)).To(gomega.Succeed())

			cachedWL := &kueue.Workload{}
			g.Expect(mgrClient.Get(ctx, client.ObjectKeyFromObject(wl), cachedWL)).To(gomega.Succeed())
			g.Expect(apimeta.IsStatusConditionTrue(cachedWL.Status.Conditions, kueue.WorkloadQuotaReserved)).To(gomega.BeTrue())
			g.Expect(cachedWL.Status.AdmissionChecks).To(gomega.BeComparableTo(wlUpdate.Status.AdmissionChecks))

			resyncWL := &kueue.Workload{}
			g.Expect(resyncClient.Get(ctx, client.ObjectKeyFromObject(wl), resyncWL)).To(gomega.Succeed())
			g.Expect(apimeta.IsStatusConditionTrue(resyncWL.Status.Conditions, kueue.WorkloadQuotaReserved)).To(gomega.BeTrue())
			g.Expect(resyncWL.Status.AdmissionChecks).To(gomega.BeComparableTo(wlUpdate.Status.AdmissionChecks))
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		ginkgo.By("recording the reconcile counter baseline and creating a kept ComputeDomain")
		var beforeCreate float64
		mfs, err := ctrlmetrics.Registry.Gather()
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		for _, mf := range mfs {
			if mf.GetName() != reconcileTotalMetricName {
				continue
			}
			for _, m := range mf.GetMetric() {
				var isController, isSuccess bool
				for _, l := range m.GetLabel() {
					if l.GetName() == "controller" && l.GetValue() == cleanupControllerName {
						isController = true
					}
					if l.GetName() == "result" && l.GetValue() == "success" {
						isSuccess = true
					}
				}
				if isController && isSuccess {
					beforeCreate = m.GetCounter().GetValue()
				}
			}
		}

		cd := utiltesting.MakeComputeDomain(cdName, ns.Name).
			WorkloadUID(wl.UID).
			Activated(wlUpdate.ResourceVersion).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, cd)).To(gomega.Succeed())
		initialRV := cd.ResourceVersion
		ginkgo.DeferCleanup(func(ctx ginkgo.SpecContext) {
			gomega.Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, cd))).To(gomega.Succeed())
			gomega.Eventually(func(g gomega.Gomega) {
				err := mgrClient.Get(ctx, client.ObjectKeyFromObject(cd), &nvv1beta1.ComputeDomain{})
				g.Expect(apierrors.IsNotFound(err)).To(gomega.BeTrue())
			}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())
		})

		ginkgo.By("verifying periodic resync increases the reconcile counter while the ComputeDomain stays unchanged")
		// Both managers reconcile the Create event (+2). Reaching +4 with zero writes requires at least two resyncs.
		gomega.Eventually(func(g gomega.Gomega) {
			var current float64
			families, gatherErr := ctrlmetrics.Registry.Gather()
			g.Expect(gatherErr).NotTo(gomega.HaveOccurred())
			for _, mf := range families {
				if mf.GetName() != reconcileTotalMetricName {
					continue
				}
				for _, m := range mf.GetMetric() {
					var isController, isSuccess bool
					for _, l := range m.GetLabel() {
						if l.GetName() == "controller" && l.GetValue() == cleanupControllerName {
							isController = true
						}
						if l.GetName() == "result" && l.GetValue() == "success" {
							isSuccess = true
						}
					}
					if isController && isSuccess {
						current = m.GetCounter().GetValue()
					}
				}
			}
			g.Expect(current).To(gomega.BeNumerically(">=", beforeCreate+4))

			got := &nvv1beta1.ComputeDomain{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(cd), got)).To(gomega.Succeed())
			g.Expect(got.ResourceVersion).To(gomega.Equal(initialRV))
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())
	})

	ginkgo.It("clears teardown-started-at when a ComputeDomain stops being stale", func(ctx ginkgo.SpecContext) {
		const cdName = "cd-recover"
		now := time.Now().UTC()

		ginkgo.By("creating an active Workload and Running labeled Pod")
		wl := utiltesting.MakeWorkload("wl-recover", ns.Name).
			PodSets(utiltesting.MakePodSet(cleanupPodSetName, 1).Container(cleanupContainerName, nil, nil).Obj()).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, wl)).To(gomega.Succeed())

		readyCheck := utiltesting.MakeAdmissionCheckState(acName).
			State(kueue.CheckStateReady).
			LastTransitionTime(now).
			PodSetUpdates(kueue.PodSetUpdate{
				Name: cleanupPodSetName,
				Labels: map[string]string{
					constants.PodComputeDomainLabel: cdName,
				},
			})

		wlUpdate := utiltesting.FromWorkload(wl).
			ReserveQuotaAt(utiltesting.MakeAdmission("cq").PodSet(cleanupPodSetName, 1).Obj(), now).
			AdmissionChecks(readyCheck.Clone().Obj()).
			Obj()
		gomega.Expect(k8sClient.Status().Update(ctx, wlUpdate)).To(gomega.Succeed())
		activatedRV := wlUpdate.ResourceVersion

		pod := &corev1.Pod{
			Name:      "worker-recover",
			Namespace: ns.Name,
			Labels:    map[string]string{constants.PodComputeDomainLabel: cdName},
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{{Name: cleanupContainerName, Image: cleanupPauseImage}},
			},
		}
		gomega.Expect(k8sClient.Create(ctx, pod)).To(gomega.Succeed())
		pod.Status.Phase = corev1.PodRunning
		gomega.Expect(k8sClient.Status().Update(ctx, pod)).To(gomega.Succeed())

		ginkgo.By("waiting for the manager cache to observe the Workload status and Running Pod")
		gomega.Eventually(func(g gomega.Gomega) {
			cachedWL := &kueue.Workload{}
			g.Expect(mgrClient.Get(ctx, client.ObjectKeyFromObject(wl), cachedWL)).To(gomega.Succeed())
			g.Expect(apimeta.IsStatusConditionTrue(cachedWL.Status.Conditions, kueue.WorkloadQuotaReserved)).To(gomega.BeTrue())
			g.Expect(cachedWL.Status.AdmissionChecks).To(gomega.BeComparableTo(wlUpdate.Status.AdmissionChecks))

			cachedPod := &corev1.Pod{}
			g.Expect(mgrClient.Get(ctx, client.ObjectKeyFromObject(pod), cachedPod)).To(gomega.Succeed())
			g.Expect(cachedPod.Status.Phase).To(gomega.Equal(corev1.PodRunning))
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		ginkgo.By("creating the activated ComputeDomain and moving the AdmissionCheck to Pending")
		cd := utiltesting.MakeComputeDomain(cdName, ns.Name).
			WorkloadUID(wl.UID).
			Activated(activatedRV).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, cd)).To(gomega.Succeed())
		ginkgo.DeferCleanup(func(ctx ginkgo.SpecContext) {
			gomega.Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, cd))).To(gomega.Succeed())
			gomega.Eventually(func(g gomega.Gomega) {
				err := mgrClient.Get(ctx, client.ObjectKeyFromObject(cd), &nvv1beta1.ComputeDomain{})
				g.Expect(apierrors.IsNotFound(err)).To(gomega.BeTrue())
			}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())
		})

		gomega.Eventually(func(g gomega.Gomega) {
			current := &kueue.Workload{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(wl), current)).To(gomega.Succeed())
			pending := utiltesting.FromWorkload(current).
				AdmissionChecks(utiltesting.MakeAdmissionCheckState(acName).LastTransitionTime(now).Obj()).
				Obj()
			g.Expect(k8sClient.Status().Update(ctx, pending)).To(gomega.Succeed())
			g.Expect(pending.ResourceVersion).NotTo(gomega.Equal(activatedRV))
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		ginkgo.By("waiting for teardown-started-at and restoring the AdmissionCheck to Ready before timeout")
		gomega.Eventually(func(g gomega.Gomega) {
			got := &nvv1beta1.ComputeDomain{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(cd), got)).To(gomega.Succeed())
			g.Expect(got.Annotations).To(gomega.HaveKey(constants.TeardownStartedAtAnnotation))
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		gomega.Eventually(func(g gomega.Gomega) {
			current := &kueue.Workload{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(wl), current)).To(gomega.Succeed())
			restored := utiltesting.FromWorkload(current).
				AdmissionChecks(readyCheck.Clone().Obj()).
				Obj()
			g.Expect(k8sClient.Status().Update(ctx, restored)).To(gomega.Succeed())
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		ginkgo.By("verifying teardown-started-at is removed and the ComputeDomain stays alive")
		gomega.Eventually(func(g gomega.Gomega) {
			got := &nvv1beta1.ComputeDomain{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(cd), got)).To(gomega.Succeed())
			g.Expect(got.Annotations).NotTo(gomega.HaveKey(constants.TeardownStartedAtAnnotation))
			g.Expect(got.Annotations).To(
				gomega.HaveKeyWithValue(constants.ActivatedAnnotation, activatedRV),
			)
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		gomega.Consistently(func(g gomega.Gomega) {
			got := &nvv1beta1.ComputeDomain{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(cd), got)).To(gomega.Succeed())
			g.Expect(got.Annotations).NotTo(gomega.HaveKey(constants.TeardownStartedAtAnnotation))
		}, consistentlyDuration, pollInterval).Should(gomega.Succeed())
	})
})
