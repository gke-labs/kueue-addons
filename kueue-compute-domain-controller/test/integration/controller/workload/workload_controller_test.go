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

package workload_test

import (
	"fmt"
	"sync"
	"time"

	"github.com/google/go-cmp/cmp/cmpopts"
	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	eventsv1 "k8s.io/api/events/v1"
	resourcev1 "k8s.io/api/resource/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/component-base/metrics/testutil"
	"sigs.k8s.io/controller-runtime/pkg/client"
	nvv1beta1 "sigs.k8s.io/dra-driver-nvidia-gpu/api/nvidia.com/resource/v1beta1"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	kueueac "sigs.k8s.io/kueue/client-go/applyconfiguration/kueue/v1beta2"
	"sigs.k8s.io/kueue/pkg/util/roletracker"

	"github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/internal/constants"
	"github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/internal/controller"
	"github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/internal/metrics"
	utiltesting "github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/internal/util/testing"
)

var _ = ginkgo.Describe("WorkloadReconciler", func() {
	const (
		gpuResource      = corev1.ResourceName("nvidia.com/gpu")
		testClusterQueue = kueue.ClusterQueueReference("gb200-cq")
		workersPodSet    = kueue.PodSetReference("workers")
	)

	var (
		ns                 *corev1.Namespace
		managedCheckName   kueue.AdmissionCheckReference
		managedCheck2Name  kueue.AdmissionCheckReference
		unrelatedCheckName kueue.AdmissionCheckReference
		gpuOne             = corev1.ResourceList{gpuResource: resource.MustParse("1")}
		gpuZero            = corev1.ResourceList{gpuResource: resource.MustParse("0")}
		cpuOne             = corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")}
	)

	ginkgo.BeforeEach(func(ctx ginkgo.SpecContext) {
		ns = &corev1.Namespace{
			GenerateName: "cd-wl-it-",
		}
		gomega.Expect(k8sClient.Create(ctx, ns)).To(gomega.Succeed())
		ginkgo.DeferCleanup(func(ctx ginkgo.SpecContext) {
			gomega.Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, ns))).To(gomega.Succeed())
		})

		managedCheckName = kueue.AdmissionCheckReference("wl-cd-" + ns.Name)
		managedCheck2Name = kueue.AdmissionCheckReference("wl-cd-2-" + ns.Name)
		unrelatedCheckName = kueue.AdmissionCheckReference("wl-other-" + ns.Name)

		managedAC := utiltesting.MakeAdmissionCheck(string(managedCheckName)).
			ControllerName(constants.ControllerName).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, managedAC)).To(gomega.Succeed())
		ginkgo.DeferCleanup(func(ctx ginkgo.SpecContext) {
			gomega.Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, managedAC))).To(gomega.Succeed())
		})
		gomega.Eventually(func(g gomega.Gomega) {
			got := &kueue.AdmissionCheck{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(managedAC), got)).To(gomega.Succeed())
			g.Expect(apimeta.IsStatusConditionTrue(got.Status.Conditions, kueue.AdmissionCheckActive)).To(gomega.BeTrue())
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		unrelatedAC := utiltesting.MakeAdmissionCheck(string(unrelatedCheckName)).
			ControllerName("example.io/other-controller").
			Obj()
		gomega.Expect(k8sClient.Create(ctx, unrelatedAC)).To(gomega.Succeed())
		ginkgo.DeferCleanup(func(ctx ginkgo.SpecContext) {
			gomega.Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, unrelatedAC))).To(gomega.Succeed())
		})

		// Registered last so LIFO cleanup drains namespaced objects before deleting AdmissionChecks,
		// preventing async reconciles from leaking into the next spec's process-global metrics.
		ginkgo.DeferCleanup(func(ctx ginkgo.SpecContext) {
			inNS := client.InNamespace(ns.Name)
			gomega.Expect(k8sClient.DeleteAllOf(ctx, &kueue.Workload{}, inNS)).To(gomega.Succeed())
			gomega.Eventually(func(g gomega.Gomega) {
				var wlList kueue.WorkloadList
				g.Expect(k8sClient.List(ctx, &wlList, inNS)).To(gomega.Succeed())
				g.Expect(wlList.Items).To(gomega.BeEmpty())
			}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())
			gomega.Expect(k8sClient.DeleteAllOf(ctx, &nvv1beta1.ComputeDomain{}, inNS)).To(gomega.Succeed())
			gomega.Expect(k8sClient.DeleteAllOf(ctx, &resourcev1.ResourceClaimTemplate{}, inNS)).To(gomega.Succeed())
			gomega.Eventually(func(g gomega.Gomega) {
				var cdList nvv1beta1.ComputeDomainList
				g.Expect(k8sClient.List(ctx, &cdList, inNS)).To(gomega.Succeed())
				g.Expect(cdList.Items).To(gomega.BeEmpty())
			}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())
		})
	})

	ginkgo.It("activates ComputeDomain, marks Ready, and preserves unrelated checks", func(ctx ginkgo.SpecContext) {
		wl := utiltesting.MakeWorkload("jobset.train.long-run", ns.Name).
			PodSets(
				utiltesting.MakePodSet(workersPodSet, 2).
					InitContainer("gpu-init", nil, gpuOne).
					Container("trainer", gpuOne, gpuOne).
					Container("zero-gpu", gpuZero, gpuZero).
					Container("sidecar", cpuOne, cpuOne).
					Obj(),
				utiltesting.MakePodSet("coordinator", 1).
					Container("coord", cpuOne, cpuOne).
					Obj(),
				utiltesting.MakePodSet("scaled-down", 2).
					Container("unused", gpuOne, gpuOne).
					Obj(),
			).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, wl)).To(gomega.Succeed())

		// The metrics are global to the test process, so compare with the values before the spec.
		createdTotal := metrics.ComputeDomainsCreatedTotal.
			WithLabelValues(string(metrics.ResultSuccess), roletracker.RoleStandalone)
		createdBefore, err := testutil.GetCounterMetricValue(createdTotal)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		waitTime := metrics.AdmissionCheckWaitTime.WithLabelValues(roletracker.RoleStandalone)
		waitTimeCountBefore, err := testutil.GetHistogramMetricCount(waitTime)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())

		ginkgo.By("verifying no ComputeDomain is created before QuotaReserved=True")
		gomega.Consistently(func(g gomega.Gomega) {
			cdList := &nvv1beta1.ComputeDomainList{}
			g.Expect(k8sClient.List(ctx, cdList, client.InNamespace(ns.Name))).To(gomega.Succeed())
			g.Expect(cdList.Items).To(gomega.BeEmpty())
		}, consistentlyDuration, pollInterval).Should(gomega.Succeed())

		ginkgo.By("setting QuotaReserved=True and Pending AdmissionChecks on the Workload")
		now := time.Now()
		wl = utiltesting.FromWorkload(wl).
			ReserveQuotaAt(
				utiltesting.MakeAdmission(testClusterQueue).
					PodSet(workersPodSet, 2).
					PodSet("coordinator", 1).
					PodSet("scaled-down", 0).
					Obj(),
				now,
			).
			AdmissionChecks(
				utiltesting.MakeAdmissionCheckState(managedCheckName).LastTransitionTime(now).Obj(),
				utiltesting.MakeAdmissionCheckState(unrelatedCheckName).
					Message("waiting on external check").
					LastTransitionTime(now).
					Obj(),
			).
			Obj()
		gomega.Expect(k8sClient.Status().Update(ctx, wl)).To(gomega.Succeed())

		ginkgo.By("verifying one unactivated ComputeDomain is created with valid spec and owner reference")
		var createdCD nvv1beta1.ComputeDomain
		gomega.Eventually(func(g gomega.Gomega) {
			cdList := &nvv1beta1.ComputeDomainList{}
			g.Expect(k8sClient.List(ctx, cdList, client.InNamespace(ns.Name))).To(gomega.Succeed())
			g.Expect(cdList.Items).To(gomega.HaveLen(1))
			createdCD = cdList.Items[0]
			g.Expect(validation.IsDNS1123Label(createdCD.Name)).To(gomega.BeEmpty())
			g.Expect(createdCD.Spec.NumNodes).To(gomega.Equal(0))
			g.Expect(createdCD.Spec.Channel).NotTo(gomega.BeNil())
			g.Expect(createdCD.Spec.Channel.ResourceClaimTemplate.Name).To(gomega.Equal(createdCD.Name))
			g.Expect(createdCD.Spec.Channel.AllocationMode).To(
				gomega.Equal(nvv1beta1.ComputeDomainChannelAllocationModeSingle),
			)
			g.Expect(createdCD.Labels).To(gomega.HaveKeyWithValue(constants.WorkloadUIDLabel, string(wl.UID)))
			g.Expect(createdCD.Annotations).NotTo(gomega.HaveKey(constants.ActivatedAnnotation))
			g.Expect(createdCD.OwnerReferences).To(gomega.ContainElement(gomega.BeComparableTo(metav1.OwnerReference{
				APIVersion:         kueue.SchemeGroupVersion.String(),
				Kind:               "Workload",
				Name:               wl.Name,
				UID:                wl.UID,
				Controller:         new(true),
				BlockOwnerDeletion: new(false),
			})))
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		ginkgo.By("verifying a ComputeDomainCreated Event is emitted on the Workload and the creation is counted once")
		gomega.Eventually(func(g gomega.Gomega) {
			evList := &eventsv1.EventList{}
			g.Expect(k8sClient.List(ctx, evList, client.InNamespace(ns.Name))).To(gomega.Succeed())
			g.Expect(evList.Items).To(gomega.ContainElement(gomega.And(
				gomega.HaveField("Type", corev1.EventTypeNormal),
				gomega.HaveField("Reason", "ComputeDomainCreated"),
				gomega.HaveField("Regarding.Name", wl.Name),
				gomega.HaveField("Related.Name", createdCD.Name),
			)))

			created, err := testutil.GetCounterMetricValue(createdTotal)
			g.Expect(err).NotTo(gomega.HaveOccurred())
			g.Expect(created).To(gomega.Equal(createdBefore + 1))
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		ginkgo.By("simulating dra-driver-nvidia-gpu creating the matching ResourceClaimTemplate")
		wlBeforeActivation := &kueue.Workload{}
		gomega.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(wl), wlBeforeActivation)).To(gomega.Succeed())
		rct := utiltesting.MakeResourceClaimTemplate(createdCD.Name, ns.Name).
			ComputeDomainUID(createdCD.UID).
			WorkloadTarget().
			Obj()
		gomega.Expect(k8sClient.Create(ctx, rct)).To(gomega.Succeed())

		ginkgo.By("verifying ComputeDomain is activated with admission-attempt key and check becomes Ready")
		wantActivationKey := controller.ComputeActivationKey(
			wlBeforeActivation,
			&wlBeforeActivation.Status.AdmissionChecks[0],
		)
		gomega.Eventually(func(g gomega.Gomega) {
			gotCD := &nvv1beta1.ComputeDomain{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(&createdCD), gotCD)).To(gomega.Succeed())
			g.Expect(gotCD.Annotations).To(
				gomega.HaveKeyWithValue(constants.ActivatedAnnotation, wantActivationKey),
			)

			gotWL := &kueue.Workload{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(wl), gotWL)).To(gomega.Succeed())
			g.Expect(gotWL.ResourceVersion).NotTo(gomega.Equal(wlBeforeActivation.ResourceVersion))
			g.Expect(gotWL.Status.AdmissionChecks).To(gomega.BeComparableTo([]kueue.AdmissionCheckState{
				{
					Name:    managedCheckName,
					State:   kueue.CheckStateReady,
					Message: fmt.Sprintf("ComputeDomain %q is ready", createdCD.Name),
					PodSetUpdates: []kueue.PodSetUpdate{
						{
							Name:        workersPodSet,
							Labels:      map[string]string{constants.PodComputeDomainLabel: createdCD.Name},
							Annotations: map[string]string{constants.PodContainersAnnotation: "gpu-init,trainer"},
						},
					},
				},
				{
					Name:    unrelatedCheckName,
					State:   kueue.CheckStatePending,
					Message: "waiting on external check",
				},
			}, cmpopts.IgnoreFields(kueue.AdmissionCheckState{}, "LastTransitionTime")))
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		ginkgo.By("verifying the AdmissionCheck wait time is observed once")
		gomega.Eventually(func(g gomega.Gomega) {
			waitTimeCount, err := testutil.GetHistogramMetricCount(waitTime)
			g.Expect(err).NotTo(gomega.HaveOccurred())
			g.Expect(waitTimeCount).To(gomega.Equal(waitTimeCountBefore + 1))
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())
	})

	ginkgo.It("marks Ready without ComputeDomain when no PodSet uses managed resources", func(ctx ginkgo.SpecContext) {
		wl := utiltesting.MakeWorkload("cpu-only-wl", ns.Name).
			PodSets(
				utiltesting.MakePodSet("cpu", 2).
					Container("app", cpuOne, cpuOne).
					Obj(),
				utiltesting.MakePodSet("zero-gpu", 1).
					Container("noop", gpuZero, gpuZero).
					Obj(),
			).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, wl)).To(gomega.Succeed())

		now := time.Now()
		wl = utiltesting.FromWorkload(wl).
			ReserveQuotaAt(
				utiltesting.MakeAdmission(testClusterQueue).
					PodSet("cpu", 2).
					PodSet("zero-gpu", 1).
					Obj(),
				now,
			).
			AdmissionChecks(utiltesting.MakeAdmissionCheckState(managedCheckName).LastTransitionTime(now).Obj()).
			Obj()
		gomega.Expect(k8sClient.Status().Update(ctx, wl)).To(gomega.Succeed())

		gomega.Eventually(func(g gomega.Gomega) {
			gotWL := &kueue.Workload{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(wl), gotWL)).To(gomega.Succeed())
			g.Expect(gotWL.Status.AdmissionChecks).To(gomega.HaveLen(1))
			g.Expect(gotWL.Status.AdmissionChecks[0].State).To(gomega.Equal(kueue.CheckStateReady))
			g.Expect(gotWL.Status.AdmissionChecks[0].PodSetUpdates).To(gomega.BeEmpty())
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		gomega.Consistently(func(g gomega.Gomega) {
			cdList := &nvv1beta1.ComputeDomainList{}
			g.Expect(k8sClient.List(ctx, cdList, client.InNamespace(ns.Name))).To(gomega.Succeed())
			g.Expect(cdList.Items).To(gomega.BeEmpty())
		}, consistentlyDuration, pollInterval).Should(gomega.Succeed())
	})

	ginkgo.It("ignores evicted Workloads and waits for stale ComputeDomain deletion", func(ctx ginkgo.SpecContext) {
		wl := utiltesting.MakeWorkload("evict-readmit", ns.Name).
			PodSets(utiltesting.MakePodSet(workersPodSet, 1).Container("trainer", gpuOne, gpuOne).Obj()).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, wl)).To(gomega.Succeed())

		now := time.Now()
		wl = utiltesting.FromWorkload(wl).
			ReserveQuotaAt(utiltesting.MakeAdmission(testClusterQueue).PodSet(workersPodSet, 1).Obj(), now).
			EvictedAt(now).
			AdmissionChecks(utiltesting.MakeAdmissionCheckState(managedCheckName).LastTransitionTime(now).Obj()).
			Obj()
		gomega.Expect(k8sClient.Status().Update(ctx, wl)).To(gomega.Succeed())

		ginkgo.By("verifying no ComputeDomain is created while Evicted=True")
		gomega.Consistently(func(g gomega.Gomega) {
			cdList := &nvv1beta1.ComputeDomainList{}
			g.Expect(k8sClient.List(ctx, cdList, client.InNamespace(ns.Name))).To(gomega.Succeed())
			g.Expect(cdList.Items).To(gomega.BeEmpty())
		}, consistentlyDuration, pollInterval).Should(gomega.Succeed())

		ginkgo.By("creating an activated stale ComputeDomain and clearing Evicted to simulate re-admission")
		staleCD := utiltesting.MakeComputeDomain("evict-readmit-stale", ns.Name).
			OwnerWorkload(wl).
			Activated("stale-rv").
			Obj()
		gomega.Expect(k8sClient.Create(ctx, staleCD)).To(gomega.Succeed())

		gomega.Eventually(func(g gomega.Gomega) {
			current := &kueue.Workload{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(wl), current)).To(gomega.Succeed())
			updated := utiltesting.FromWorkload(current).RemoveCondition(kueue.WorkloadEvicted).Obj()
			g.Expect(k8sClient.Status().Update(ctx, updated)).To(gomega.Succeed())
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		ginkgo.By("verifying check stays Pending with teardown message and no second ComputeDomain is created")
		gomega.Eventually(func(g gomega.Gomega) {
			gotWL := &kueue.Workload{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(wl), gotWL)).To(gomega.Succeed())
			g.Expect(gotWL.Status.AdmissionChecks).To(gomega.HaveLen(1))
			g.Expect(gotWL.Status.AdmissionChecks[0].State).To(gomega.Equal(kueue.CheckStatePending))
			g.Expect(gotWL.Status.AdmissionChecks[0].Message).To(gomega.ContainSubstring(staleCD.Name))
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		gomega.Consistently(func(g gomega.Gomega) {
			cdList := &nvv1beta1.ComputeDomainList{}
			g.Expect(k8sClient.List(ctx, cdList, client.InNamespace(ns.Name))).To(gomega.Succeed())
			g.Expect(cdList.Items).To(gomega.HaveLen(1))
			g.Expect(cdList.Items[0].Name).To(gomega.Equal(staleCD.Name))
		}, consistentlyDuration, pollInterval).Should(gomega.Succeed())

		ginkgo.By("deleting the stale ComputeDomain and verifying the Delete watch triggers a fresh ComputeDomain")
		gomega.Expect(k8sClient.Delete(ctx, staleCD)).To(gomega.Succeed())

		var freshCD nvv1beta1.ComputeDomain
		gomega.Eventually(func(g gomega.Gomega) {
			cdList := &nvv1beta1.ComputeDomainList{}
			g.Expect(k8sClient.List(ctx, cdList, client.InNamespace(ns.Name))).To(gomega.Succeed())
			g.Expect(cdList.Items).To(gomega.HaveLen(1))
			g.Expect(cdList.Items[0].Name).NotTo(gomega.Equal(staleCD.Name))
			freshCD = cdList.Items[0]
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		rct := utiltesting.MakeResourceClaimTemplate(freshCD.Name, ns.Name).
			ComputeDomainUID(freshCD.UID).
			WorkloadTarget().
			Obj()
		gomega.Expect(k8sClient.Create(ctx, rct)).To(gomega.Succeed())

		gomega.Eventually(func(g gomega.Gomega) {
			gotWL := &kueue.Workload{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(wl), gotWL)).To(gomega.Succeed())
			g.Expect(gotWL.Status.AdmissionChecks[0].State).To(gomega.Equal(kueue.CheckStateReady))
			g.Expect(gotWL.Status.AdmissionChecks[0].PodSetUpdates).To(gomega.HaveLen(1))
			g.Expect(gotWL.Status.AdmissionChecks[0].PodSetUpdates[0].Labels).To(
				gomega.HaveKeyWithValue(constants.PodComputeDomainLabel, freshCD.Name),
			)
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())
	})

	ginkgo.It("recreates unactivated ComputeDomain on unlabeled RCT collision", func(ctx ginkgo.SpecContext) {
		watchClient, err := client.NewWithWatch(testEnv.Config, client.Options{Scheme: k8sClient.Scheme()})
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		cdWatch, err := watchClient.Watch(ctx, &nvv1beta1.ComputeDomainList{}, client.InNamespace(ns.Name))
		gomega.Expect(err).NotTo(gomega.HaveOccurred())

		var (
			mu         sync.Mutex
			createdCDs []string
			watchDone  = make(chan struct{})
		)
		go func() {
			defer close(watchDone)
			defer ginkgo.GinkgoRecover()
			for ev := range cdWatch.ResultChan() {
				if ev.Type != watch.Added {
					continue
				}
				if cd, ok := ev.Object.(*nvv1beta1.ComputeDomain); ok {
					mu.Lock()
					createdCDs = append(createdCDs, cd.Name)
					mu.Unlock()
				}
			}
		}()
		ginkgo.DeferCleanup(func() {
			cdWatch.Stop()
			<-watchDone
		})

		wl := utiltesting.MakeWorkload("collision-wl", ns.Name).
			PodSets(utiltesting.MakePodSet(workersPodSet, 1).Container("trainer", gpuOne, gpuOne).Obj()).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, wl)).To(gomega.Succeed())

		now := time.Now()
		wl = utiltesting.FromWorkload(wl).
			ReserveQuotaAt(utiltesting.MakeAdmission(testClusterQueue).PodSet(workersPodSet, 1).Obj(), now).
			AdmissionChecks(utiltesting.MakeAdmissionCheckState(managedCheckName).LastTransitionTime(now).Obj()).
			Obj()
		gomega.Expect(k8sClient.Status().Update(ctx, wl)).To(gomega.Succeed())

		var firstCD nvv1beta1.ComputeDomain
		gomega.Eventually(func(g gomega.Gomega) {
			cdList := &nvv1beta1.ComputeDomainList{}
			g.Expect(k8sClient.List(ctx, cdList, client.InNamespace(ns.Name))).To(gomega.Succeed())
			g.Expect(cdList.Items).To(gomega.HaveLen(1))
			firstCD = cdList.Items[0]
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		ginkgo.By("creating an unlabeled user ResourceClaimTemplate with the same name (invisible to filtered cache)")
		userRCT := utiltesting.MakeResourceClaimTemplate(firstCD.Name, ns.Name).Obj()
		gomega.Expect(k8sClient.Create(ctx, userRCT)).To(gomega.Succeed())

		ginkgo.By("verifying controller detects collision via APIReader and replaces the ComputeDomain")
		var secondCD nvv1beta1.ComputeDomain
		gomega.Eventually(func(g gomega.Gomega) {
			cdList := &nvv1beta1.ComputeDomainList{}
			g.Expect(k8sClient.List(ctx, cdList, client.InNamespace(ns.Name))).To(gomega.Succeed())
			g.Expect(cdList.Items).To(gomega.HaveLen(1))
			g.Expect(cdList.Items[0].Name).NotTo(gomega.Equal(firstCD.Name))
			secondCD = cdList.Items[0]
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		ginkgo.By("creating a valid driver ResourceClaimTemplate for the replacement ComputeDomain")
		validRCT := utiltesting.MakeResourceClaimTemplate(secondCD.Name, ns.Name).
			ComputeDomainUID(secondCD.UID).
			WorkloadTarget().
			Obj()
		gomega.Expect(k8sClient.Create(ctx, validRCT)).To(gomega.Succeed())

		gomega.Eventually(func(g gomega.Gomega) {
			gotWL := &kueue.Workload{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(wl), gotWL)).To(gomega.Succeed())
			g.Expect(gotWL.Status.AdmissionChecks[0].State).To(gomega.Equal(kueue.CheckStateReady))
			g.Expect(gotWL.Status.AdmissionChecks[0].PodSetUpdates[0].Labels).To(
				gomega.HaveKeyWithValue(constants.PodComputeDomainLabel, secondCD.Name),
			)
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		ginkgo.By("verifying the controller created exactly one replacement ComputeDomain")
		gomega.Eventually(func(g gomega.Gomega) {
			mu.Lock()
			got := append([]string(nil), createdCDs...)
			mu.Unlock()
			g.Expect(got).To(gomega.Equal([]string{firstCD.Name, secondCD.Name}))
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())
		gomega.Consistently(func(g gomega.Gomega) {
			mu.Lock()
			got := append([]string(nil), createdCDs...)
			mu.Unlock()
			g.Expect(got).To(gomega.Equal([]string{firstCD.Name, secondCD.Name}))
		}, consistentlyDuration, pollInterval).Should(gomega.Succeed())
	})

	ginkgo.It("rejects duplicate managed AdmissionChecks and emits Warning", func(ctx ginkgo.SpecContext) {
		managedAC2 := utiltesting.MakeAdmissionCheck(string(managedCheck2Name)).
			ControllerName(constants.ControllerName).
			Obj()
		gomega.Expect(client.IgnoreAlreadyExists(k8sClient.Create(ctx, managedAC2))).To(gomega.Succeed())
		ginkgo.DeferCleanup(func(ctx ginkgo.SpecContext) {
			gomega.Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, managedAC2))).To(gomega.Succeed())
		})
		gomega.Eventually(func(g gomega.Gomega) {
			got := &kueue.AdmissionCheck{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(managedAC2), got)).To(gomega.Succeed())
			g.Expect(apimeta.IsStatusConditionTrue(got.Status.Conditions, kueue.AdmissionCheckActive)).To(gomega.BeTrue())
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		wl := utiltesting.MakeWorkload("dup-checks-wl", ns.Name).
			PodSets(utiltesting.MakePodSet(workersPodSet, 1).Container("trainer", gpuOne, gpuOne).Obj()).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, wl)).To(gomega.Succeed())

		now := time.Now()
		wl = utiltesting.FromWorkload(wl).
			ReserveQuotaAt(utiltesting.MakeAdmission(testClusterQueue).PodSet(workersPodSet, 1).Obj(), now).
			AdmissionChecks(
				utiltesting.MakeAdmissionCheckState(managedCheckName).LastTransitionTime(now).Obj(),
				utiltesting.MakeAdmissionCheckState(managedCheck2Name).LastTransitionTime(now).Obj(),
			).
			Obj()
		gomega.Expect(k8sClient.Status().Update(ctx, wl)).To(gomega.Succeed())

		gomega.Eventually(func(g gomega.Gomega) {
			gotWL := &kueue.Workload{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(wl), gotWL)).To(gomega.Succeed())
			g.Expect(gotWL.Status.AdmissionChecks).To(gomega.HaveLen(2))
			for _, check := range gotWL.Status.AdmissionChecks {
				g.Expect(check.State).To(gomega.Equal(kueue.CheckStateRejected))
				g.Expect(check.Message).To(gomega.ContainSubstring("multiple AdmissionChecks"))
			}

			evList := &eventsv1.EventList{}
			g.Expect(k8sClient.List(ctx, evList, client.InNamespace(ns.Name))).To(gomega.Succeed())
			g.Expect(evList.Items).To(gomega.ContainElement(gomega.And(
				gomega.HaveField("Type", corev1.EventTypeWarning),
				gomega.HaveField("Reason", "DuplicateAdmissionChecks"),
				gomega.HaveField("Regarding.Name", wl.Name),
			)))
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		ginkgo.By("resetting one check back to Pending and verifying SSA rejects it cleanly")
		gomega.Eventually(func(g gomega.Gomega) {
			current := &kueue.Workload{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(wl), current)).To(gomega.Succeed())
			current.Status.AdmissionChecks[0].State = kueue.CheckStatePending
			current.Status.AdmissionChecks[0].Message = "reset"
			g.Expect(k8sClient.Status().Update(ctx, current)).To(gomega.Succeed())
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		gomega.Eventually(func(g gomega.Gomega) {
			gotWL := &kueue.Workload{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(wl), gotWL)).To(gomega.Succeed())
			g.Expect(gotWL.Status.AdmissionChecks).To(gomega.HaveLen(2))
			for _, check := range gotWL.Status.AdmissionChecks {
				g.Expect(check.State).To(gomega.Equal(kueue.CheckStateRejected))
				g.Expect(check.Message).To(gomega.ContainSubstring("multiple AdmissionChecks"))
			}
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		gomega.Consistently(func(g gomega.Gomega) {
			cdList := &nvv1beta1.ComputeDomainList{}
			g.Expect(k8sClient.List(ctx, cdList, client.InNamespace(ns.Name))).To(gomega.Succeed())
			g.Expect(cdList.Items).To(gomega.BeEmpty())
		}, consistentlyDuration, pollInterval).Should(gomega.Succeed())
	})

	ginkgo.It("emits Warning when ResourceClaimTemplate does not appear", func(ctx ginkgo.SpecContext) {
		wl := utiltesting.MakeWorkload("missing-rct-wl", ns.Name).
			PodSets(utiltesting.MakePodSet(workersPodSet, 1).Container("trainer", gpuOne, gpuOne).Obj()).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, wl)).To(gomega.Succeed())

		now := time.Now()
		wl = utiltesting.FromWorkload(wl).
			ReserveQuotaAt(utiltesting.MakeAdmission(testClusterQueue).PodSet(workersPodSet, 1).Obj(), now).
			AdmissionChecks(utiltesting.MakeAdmissionCheckState(managedCheckName).LastTransitionTime(now).Obj()).
			Obj()
		gomega.Expect(k8sClient.Status().Update(ctx, wl)).To(gomega.Succeed())

		gomega.Eventually(func(g gomega.Gomega) {
			gotWL := &kueue.Workload{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(wl), gotWL)).To(gomega.Succeed())
			g.Expect(gotWL.Status.AdmissionChecks).To(gomega.HaveLen(1))
			g.Expect(gotWL.Status.AdmissionChecks[0].State).To(gomega.Equal(kueue.CheckStatePending))
			g.Expect(gotWL.Status.AdmissionChecks[0].Message).To(gomega.ContainSubstring("has not been created yet"))

			evList := &eventsv1.EventList{}
			g.Expect(k8sClient.List(ctx, evList, client.InNamespace(ns.Name))).To(gomega.Succeed())
			g.Expect(evList.Items).To(gomega.ContainElement(gomega.And(
				gomega.HaveField("Type", corev1.EventTypeWarning),
				gomega.HaveField("Reason", "ClaimTemplateNotReady"),
				gomega.HaveField("Regarding.Name", wl.Name),
			)))
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())
	})

	ginkgo.It("keeps oldest unactivated ComputeDomain and deletes cache-lag extras", func(ctx ginkgo.SpecContext) {
		wl := utiltesting.MakeWorkload("dup-cd-wl", ns.Name).
			PodSets(utiltesting.MakePodSet(workersPodSet, 1).Container("trainer", gpuOne, gpuOne).Obj()).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, wl)).To(gomega.Succeed())

		oldestCD := utiltesting.MakeComputeDomain("dup-cd-wl-aaaa1", ns.Name).
			OwnerWorkload(wl).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, oldestCD)).To(gomega.Succeed())

		// Create a second unactivated ComputeDomain for the same Workload with a lexicographically
		// higher name (and equal or newer CreationTimestamp) so oldestCD always wins the tie-break.
		extraCD := utiltesting.MakeComputeDomain("dup-cd-wl-zzzz9", ns.Name).
			OwnerWorkload(wl).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, extraCD)).To(gomega.Succeed())

		now := time.Now()
		wl = utiltesting.FromWorkload(wl).
			ReserveQuotaAt(utiltesting.MakeAdmission(testClusterQueue).PodSet(workersPodSet, 1).Obj(), now).
			AdmissionChecks(utiltesting.MakeAdmissionCheckState(managedCheckName).LastTransitionTime(now).Obj()).
			Obj()
		gomega.Expect(k8sClient.Status().Update(ctx, wl)).To(gomega.Succeed())

		gomega.Eventually(func(g gomega.Gomega) {
			cdList := &nvv1beta1.ComputeDomainList{}
			g.Expect(k8sClient.List(ctx, cdList, client.InNamespace(ns.Name))).To(gomega.Succeed())
			g.Expect(cdList.Items).To(gomega.HaveLen(1))
			g.Expect(cdList.Items[0].Name).To(gomega.Equal(oldestCD.Name))
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		rct := utiltesting.MakeResourceClaimTemplate(oldestCD.Name, ns.Name).
			ComputeDomainUID(oldestCD.UID).
			WorkloadTarget().
			Obj()
		gomega.Expect(k8sClient.Create(ctx, rct)).To(gomega.Succeed())

		gomega.Eventually(func(g gomega.Gomega) {
			gotWL := &kueue.Workload{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(wl), gotWL)).To(gomega.Succeed())
			g.Expect(gotWL.Status.AdmissionChecks[0].State).To(gomega.Equal(kueue.CheckStateReady))
			g.Expect(gotWL.Status.AdmissionChecks[0].PodSetUpdates[0].Labels).To(
				gomega.HaveKeyWithValue(constants.PodComputeDomainLabel, oldestCD.Name),
			)
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())
	})

	ginkgo.It("resumes Ready when ComputeDomain is activated for current admission attempt", func(ctx ginkgo.SpecContext) {
		wl := utiltesting.MakeWorkload("resume-activated-wl", ns.Name).
			PodSets(utiltesting.MakePodSet(workersPodSet, 1).Container("trainer", gpuOne, gpuOne).Obj()).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, wl)).To(gomega.Succeed())

		now := time.Now()
		wl = utiltesting.FromWorkload(wl).
			ReserveQuotaAt(utiltesting.MakeAdmission(testClusterQueue).PodSet(workersPodSet, 1).Obj(), now).
			EvictedAt(now).
			AdmissionChecks(utiltesting.MakeAdmissionCheckState(managedCheckName).LastTransitionTime(now).Obj()).
			Obj()
		gomega.Expect(k8sClient.Status().Update(ctx, wl)).To(gomega.Succeed())

		// Create a pre-activated CD while the Workload is still Evicted so the controller
		// neither creates another CD nor activates this one itself. Stamp the activation key
		// matching the post-clear status, and withhold the matching RCT until after the
		// unrelated annotation patch is cached so the RV bump happens while Pending.
		wlNoQuota := &kueue.Workload{}
		gomega.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(wl), wlNoQuota)).To(gomega.Succeed())
		wlReadyToResume := utiltesting.FromWorkload(wlNoQuota).
			RemoveCondition(kueue.WorkloadEvicted).
			Obj()
		resumeKey := controller.ComputeActivationKey(wlReadyToResume, &wlReadyToResume.Status.AdmissionChecks[0])
		resumedCD := utiltesting.MakeComputeDomain("resume-activated-cd", ns.Name).
			OwnerWorkload(wlNoQuota).
			Activated(resumeKey).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, resumedCD)).To(gomega.Succeed())

		gomega.Expect(k8sClient.Status().Update(ctx, wlReadyToResume)).To(gomega.Succeed())

		// Bump Workload ResourceVersion with an unrelated annotation and wait for the manager
		// cache to observe it while the check is still Pending.
		patchedWL := &kueue.Workload{}
		gomega.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(wl), patchedWL)).To(gomega.Succeed())
		patch := client.MergeFrom(patchedWL.DeepCopy())
		if patchedWL.Annotations == nil {
			patchedWL.Annotations = make(map[string]string, 1)
		}
		patchedWL.Annotations["test.kueue-addons.gke.io/rv-bump"] = "1"
		gomega.Expect(k8sClient.Patch(ctx, patchedWL, patch)).To(gomega.Succeed())
		patchedRV := patchedWL.ResourceVersion

		gomega.Eventually(func(g gomega.Gomega) {
			cachedWL := &kueue.Workload{}
			g.Expect(mgrClient.Get(ctx, client.ObjectKeyFromObject(wl), cachedWL)).To(gomega.Succeed())
			g.Expect(cachedWL.ResourceVersion).To(gomega.Equal(patchedRV))
			g.Expect(cachedWL.Status.AdmissionChecks).To(gomega.HaveLen(1))
			g.Expect(cachedWL.Status.AdmissionChecks[0].State).To(gomega.Equal(kueue.CheckStatePending))
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		rct := utiltesting.MakeResourceClaimTemplate(resumedCD.Name, ns.Name).
			ComputeDomainUID(resumedCD.UID).
			WorkloadTarget().
			Obj()
		gomega.Expect(k8sClient.Create(ctx, rct)).To(gomega.Succeed())

		gomega.Eventually(func(g gomega.Gomega) {
			gotWL := &kueue.Workload{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(wl), gotWL)).To(gomega.Succeed())
			g.Expect(gotWL.Status.AdmissionChecks).To(gomega.HaveLen(1))
			g.Expect(gotWL.Status.AdmissionChecks[0].State).To(gomega.Equal(kueue.CheckStateReady))
			g.Expect(gotWL.Status.AdmissionChecks[0].PodSetUpdates).To(gomega.HaveLen(1))
			g.Expect(gotWL.Status.AdmissionChecks[0].PodSetUpdates[0].Labels).To(
				gomega.HaveKeyWithValue(constants.PodComputeDomainLabel, resumedCD.Name),
			)
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		cdList := &nvv1beta1.ComputeDomainList{}
		gomega.Expect(k8sClient.List(ctx, cdList, client.InNamespace(ns.Name))).To(gomega.Succeed())
		gomega.Expect(cdList.Items).To(gomega.HaveLen(1))
	})

	ginkgo.It("rejects Workload status SSA with Conflict on stale ResourceVersion", func(ctx ginkgo.SpecContext) {
		wl := utiltesting.MakeWorkload("ssa-stale-rv-wl", ns.Name).
			PodSets(utiltesting.MakePodSet(workersPodSet, 1).Container("trainer", gpuOne, gpuOne).Obj()).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, wl)).To(gomega.Succeed())

		now := time.Now()
		wl = utiltesting.FromWorkload(wl).
			AdmissionChecks(utiltesting.MakeAdmissionCheckState(managedCheckName).LastTransitionTime(now).Obj()).
			Obj()
		gomega.Expect(k8sClient.Status().Update(ctx, wl)).To(gomega.Succeed())
		staleRV := wl.ResourceVersion

		// Bump Workload ResourceVersion via another status update.
		wl = utiltesting.FromWorkload(wl).
			AdmissionChecks(
				utiltesting.MakeAdmissionCheckState(managedCheckName).
					LastTransitionTime(now).
					Message("updated concurrently").
					Obj(),
			).
			Obj()
		gomega.Expect(k8sClient.Status().Update(ctx, wl)).To(gomega.Succeed())
		gomega.Expect(wl.ResourceVersion).NotTo(gomega.Equal(staleRV))

		// Verify the real apiserver rejects SSA Status().Apply carrying the stale ResourceVersion.
		wlApply := kueueac.Workload(wl.Name, wl.Namespace).
			WithResourceVersion(staleRV).
			WithStatus(kueueac.WorkloadStatus().
				WithAdmissionChecks(kueueac.AdmissionCheckState().
					WithName(managedCheckName).
					WithState(kueue.CheckStateReady).
					WithLastTransitionTime(metav1.NewTime(now)).
					WithMessage("stale apply should conflict")))
		err := k8sClient.Status().Apply(
			ctx,
			wlApply,
			client.FieldOwner(constants.ControllerName),
			client.ForceOwnership,
		)
		gomega.Expect(apierrors.IsConflict(err)).To(gomega.BeTrue(), "expected Conflict error, got: %v", err)

		gotWL := &kueue.Workload{}
		gomega.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(wl), gotWL)).To(gomega.Succeed())
		gomega.Expect(gotWL.Status.AdmissionChecks).To(gomega.HaveLen(1))
		gomega.Expect(gotWL.Status.AdmissionChecks[0].State).To(gomega.Equal(kueue.CheckStatePending))
		gomega.Expect(gotWL.Status.AdmissionChecks[0].Message).To(gomega.Equal("updated concurrently"))
	})

	ginkgo.It("recovers after deleting duplicate check and removes unactivated CD", func(ctx ginkgo.SpecContext) {
		managedAC2 := utiltesting.MakeAdmissionCheck(string(managedCheck2Name)).
			ControllerName(constants.ControllerName).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, managedAC2)).To(gomega.Succeed())
		ginkgo.DeferCleanup(func(ctx ginkgo.SpecContext) {
			gomega.Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, managedAC2))).To(gomega.Succeed())
		})
		gomega.Eventually(func(g gomega.Gomega) {
			got := &kueue.AdmissionCheck{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(managedAC2), got)).To(gomega.Succeed())
			g.Expect(apimeta.IsStatusConditionTrue(got.Status.Conditions, kueue.AdmissionCheckActive)).To(gomega.BeTrue())
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		wl := utiltesting.MakeWorkload("dup-recover-wl", ns.Name).
			PodSets(utiltesting.MakePodSet(workersPodSet, 1).Container("trainer", gpuOne, gpuOne).Obj()).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, wl)).To(gomega.Succeed())

		now := time.Now()
		wl = utiltesting.FromWorkload(wl).
			ReserveQuotaAt(utiltesting.MakeAdmission(testClusterQueue).PodSet(workersPodSet, 1).Obj(), now).
			AdmissionChecks(utiltesting.MakeAdmissionCheckState(managedCheckName).LastTransitionTime(now).Obj()).
			Obj()
		gomega.Expect(k8sClient.Status().Update(ctx, wl)).To(gomega.Succeed())

		var initialCD nvv1beta1.ComputeDomain
		gomega.Eventually(func(g gomega.Gomega) {
			cdList := &nvv1beta1.ComputeDomainList{}
			g.Expect(k8sClient.List(ctx, cdList, client.InNamespace(ns.Name))).To(gomega.Succeed())
			g.Expect(cdList.Items).To(gomega.HaveLen(1))
			initialCD = cdList.Items[0]
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		ginkgo.By("adding a second owned check to Workload status deletes unactivated ComputeDomain")
		gomega.Eventually(func(g gomega.Gomega) {
			current := &kueue.Workload{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(wl), current)).To(gomega.Succeed())
			updated := utiltesting.FromWorkload(current).
				AdmissionChecks(
					utiltesting.MakeAdmissionCheckState(managedCheckName).LastTransitionTime(now).Obj(),
					utiltesting.MakeAdmissionCheckState(managedCheck2Name).LastTransitionTime(now).Obj(),
				).
				Obj()
			g.Expect(k8sClient.Status().Update(ctx, updated)).To(gomega.Succeed())
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		gomega.Eventually(func(g gomega.Gomega) {
			err := k8sClient.Get(ctx, client.ObjectKeyFromObject(&initialCD), &nvv1beta1.ComputeDomain{})
			g.Expect(apierrors.IsNotFound(err)).To(gomega.BeTrue())

			gotWL := &kueue.Workload{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(wl), gotWL)).To(gomega.Succeed())
			g.Expect(gotWL.Status.AdmissionChecks).To(gomega.HaveLen(2))
			for _, c := range gotWL.Status.AdmissionChecks {
				g.Expect(c.State).To(gomega.Equal(kueue.CheckStateRejected))
				g.Expect(c.Message).To(gomega.ContainSubstring("multiple AdmissionChecks"))
			}
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		ginkgo.By("deleting the second AdmissionCheck and resetting checks to Pending allows recovery without SSA 422")
		gomega.Expect(k8sClient.Delete(ctx, managedAC2)).To(gomega.Succeed())
		gomega.Eventually(func(g gomega.Gomega) {
			err := mgrClient.Get(ctx, client.ObjectKeyFromObject(managedAC2), &kueue.AdmissionCheck{})
			g.Expect(apierrors.IsNotFound(err)).To(gomega.BeTrue())
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())
		gomega.Eventually(func(g gomega.Gomega) {
			current := &kueue.Workload{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(wl), current)).To(gomega.Succeed())
			reset := utiltesting.FromWorkload(current).
				AdmissionChecks(
					utiltesting.MakeAdmissionCheckState(managedCheckName).LastTransitionTime(now).Obj(),
					utiltesting.MakeAdmissionCheckState(managedCheck2Name).LastTransitionTime(now).Obj(),
				).
				Obj()
			g.Expect(k8sClient.Status().Update(ctx, reset)).To(gomega.Succeed())
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		var newCD nvv1beta1.ComputeDomain
		gomega.Eventually(func(g gomega.Gomega) {
			cdList := &nvv1beta1.ComputeDomainList{}
			g.Expect(k8sClient.List(ctx, cdList, client.InNamespace(ns.Name))).To(gomega.Succeed())
			g.Expect(cdList.Items).To(gomega.HaveLen(1))
			newCD = cdList.Items[0]
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		rct := utiltesting.MakeResourceClaimTemplate(newCD.Name, ns.Name).
			ComputeDomainUID(newCD.UID).
			WorkloadTarget().
			Obj()
		gomega.Expect(k8sClient.Create(ctx, rct)).To(gomega.Succeed())

		gomega.Eventually(func(g gomega.Gomega) {
			gotWL := &kueue.Workload{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(wl), gotWL)).To(gomega.Succeed())
			g.Expect(gotWL.Status.AdmissionChecks).To(gomega.HaveLen(2))
			g.Expect(gotWL.Status.AdmissionChecks[0].Name).To(gomega.Equal(managedCheckName))
			g.Expect(gotWL.Status.AdmissionChecks[0].State).To(gomega.Equal(kueue.CheckStateReady))
			g.Expect(gotWL.Status.AdmissionChecks[1].Name).To(gomega.Equal(managedCheck2Name))
			g.Expect(gotWL.Status.AdmissionChecks[1].State).To(gomega.Equal(kueue.CheckStatePending))
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())
	})

	ginkgo.It("recreates ComputeDomain when ResourceClaimTemplate enters deletion", func(ctx ginkgo.SpecContext) {
		wl := utiltesting.MakeWorkload("deleting-rct-wl", ns.Name).
			PodSets(utiltesting.MakePodSet(workersPodSet, 1).Container("trainer", gpuOne, gpuOne).Obj()).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, wl)).To(gomega.Succeed())

		now := time.Now()
		wl = utiltesting.FromWorkload(wl).
			ReserveQuotaAt(utiltesting.MakeAdmission(testClusterQueue).PodSet(workersPodSet, 1).Obj(), now).
			EvictedAt(now).
			AdmissionChecks(utiltesting.MakeAdmissionCheckState(managedCheckName).LastTransitionTime(now).Obj()).
			Obj()
		gomega.Expect(k8sClient.Status().Update(ctx, wl)).To(gomega.Succeed())

		cd1 := utiltesting.MakeComputeDomain("deleting-rct-wl-cd1", ns.Name).
			OwnerWorkload(wl).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, cd1)).To(gomega.Succeed())

		rct1 := utiltesting.MakeResourceClaimTemplate(cd1.Name, ns.Name).
			ComputeDomainUID(cd1.UID).
			WorkloadTarget().
			Finalizers(constants.DriverComputeDomainLabel).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, rct1)).To(gomega.Succeed())
		ginkgo.DeferCleanup(func(ctx ginkgo.SpecContext) {
			current := &resourcev1.ResourceClaimTemplate{}
			if err := k8sClient.Get(ctx, client.ObjectKeyFromObject(rct1), current); err == nil && len(current.Finalizers) > 0 {
				current.Finalizers = nil
				_ = k8sClient.Update(ctx, current)
			}
		})
		gomega.Expect(k8sClient.Delete(ctx, rct1)).To(gomega.Succeed())

		gomega.Eventually(func(g gomega.Gomega) {
			gotRCT := &resourcev1.ResourceClaimTemplate{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(rct1), gotRCT)).To(gomega.Succeed())
			g.Expect(gotRCT.DeletionTimestamp.IsZero()).To(gomega.BeFalse())
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		gomega.Eventually(func(g gomega.Gomega) {
			current := &kueue.Workload{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(wl), current)).To(gomega.Succeed())
			readmitted := utiltesting.FromWorkload(current).RemoveCondition(kueue.WorkloadEvicted).Obj()
			g.Expect(k8sClient.Status().Update(ctx, readmitted)).To(gomega.Succeed())
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		var cd2 nvv1beta1.ComputeDomain
		gomega.Eventually(func(g gomega.Gomega) {
			cdList := &nvv1beta1.ComputeDomainList{}
			g.Expect(k8sClient.List(ctx, cdList, client.InNamespace(ns.Name))).To(gomega.Succeed())
			g.Expect(cdList.Items).To(gomega.HaveLen(1))
			g.Expect(cdList.Items[0].Name).NotTo(gomega.Equal(cd1.Name))
			cd2 = cdList.Items[0]
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		rct2 := utiltesting.MakeResourceClaimTemplate(cd2.Name, ns.Name).
			ComputeDomainUID(cd2.UID).
			WorkloadTarget().
			Obj()
		gomega.Expect(k8sClient.Create(ctx, rct2)).To(gomega.Succeed())

		gomega.Eventually(func(g gomega.Gomega) {
			gotWL := &kueue.Workload{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(wl), gotWL)).To(gomega.Succeed())
			g.Expect(gotWL.Status.AdmissionChecks[0].State).To(gomega.Equal(kueue.CheckStateReady))
			g.Expect(gotWL.Status.AdmissionChecks[0].PodSetUpdates[0].Labels).To(
				gomega.HaveKeyWithValue(constants.PodComputeDomainLabel, cd2.Name),
			)
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())
	})

	ginkgo.It("watches AdmissionCheck creation and enforces Parameters == nil", func(ctx ginkgo.SpecContext) {
		delayedACName := kueue.AdmissionCheckReference("delayed-cd-" + ns.Name)
		wl := utiltesting.MakeWorkload("delayed-ac-wl", ns.Name).
			PodSets(utiltesting.MakePodSet(workersPodSet, 1).Container("trainer", gpuOne, gpuOne).Obj()).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, wl)).To(gomega.Succeed())

		now := time.Now()
		wl = utiltesting.FromWorkload(wl).
			ReserveQuotaAt(utiltesting.MakeAdmission(testClusterQueue).PodSet(workersPodSet, 1).Obj(), now).
			AdmissionChecks(utiltesting.MakeAdmissionCheckState(delayedACName).LastTransitionTime(now).Obj()).
			Obj()
		gomega.Expect(k8sClient.Status().Update(ctx, wl)).To(gomega.Succeed())

		delayedAC := utiltesting.MakeAdmissionCheck(string(delayedACName)).
			ControllerName(constants.ControllerName).
			Parameters("example.io", "Config", "unsupported").
			Obj()
		gomega.Expect(k8sClient.Create(ctx, delayedAC)).To(gomega.Succeed())
		ginkgo.DeferCleanup(func(ctx ginkgo.SpecContext) {
			gomega.Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, delayedAC))).To(gomega.Succeed())
		})

		ginkgo.By("verifying AdmissionCheck with Parameters != nil keeps check Pending with no ComputeDomain")
		gomega.Eventually(func(g gomega.Gomega) {
			gotWL := &kueue.Workload{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(wl), gotWL)).To(gomega.Succeed())
			g.Expect(gotWL.Status.AdmissionChecks).To(gomega.HaveLen(1))
			g.Expect(gotWL.Status.AdmissionChecks[0].State).To(gomega.Equal(kueue.CheckStatePending))
			g.Expect(gotWL.Status.AdmissionChecks[0].Message).To(gomega.Equal("AdmissionCheck parameters are not supported"))
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		gomega.Consistently(func(g gomega.Gomega) {
			cdList := &nvv1beta1.ComputeDomainList{}
			g.Expect(k8sClient.List(ctx, cdList, client.InNamespace(ns.Name))).To(gomega.Succeed())
			g.Expect(cdList.Items).To(gomega.BeEmpty())
		}, consistentlyDuration, pollInterval).Should(gomega.Succeed())

		ginkgo.By("clearing Spec.Parameters wakes WorkloadReconciler via watch and creates ComputeDomain")
		gomega.Eventually(func(g gomega.Gomega) {
			current := &kueue.AdmissionCheck{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(delayedAC), current)).To(gomega.Succeed())
			current.Spec.Parameters = nil
			g.Expect(k8sClient.Update(ctx, current)).To(gomega.Succeed())
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		gomega.Eventually(func(g gomega.Gomega) {
			cdList := &nvv1beta1.ComputeDomainList{}
			g.Expect(k8sClient.List(ctx, cdList, client.InNamespace(ns.Name))).To(gomega.Succeed())
			g.Expect(cdList.Items).To(gomega.HaveLen(1))
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())
	})

	ginkgo.It("retries Pending check on timeout and preserves RetryCount", func(ctx ginkgo.SpecContext) {
		wl := utiltesting.MakeWorkload("pending-timeout-wl", ns.Name).
			PodSets(utiltesting.MakePodSet(workersPodSet, 1).Container("trainer", gpuOne, gpuOne).Obj()).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, wl)).To(gomega.Succeed())

		nearExpiry := time.Now().UTC().Truncate(time.Second).Add(-integrationPendingTimeout + 3*time.Second)
		wl = utiltesting.FromWorkload(wl).
			ReserveQuotaAt(utiltesting.MakeAdmission(testClusterQueue).PodSet(workersPodSet, 1).Obj(), nearExpiry).
			AdmissionChecks(
				utiltesting.MakeAdmissionCheckState(managedCheckName).LastTransitionTime(nearExpiry).RetryCount(1).Obj(),
			).
			Obj()
		gomega.Expect(k8sClient.Status().Update(ctx, wl)).To(gomega.Succeed())

		ginkgo.By("waiting for an unactivated ComputeDomain before pending timeout")
		var initialCD nvv1beta1.ComputeDomain
		gomega.Eventually(func(g gomega.Gomega) {
			cdList := &nvv1beta1.ComputeDomainList{}
			g.Expect(k8sClient.List(ctx, cdList, client.InNamespace(ns.Name))).To(gomega.Succeed())
			g.Expect(cdList.Items).To(gomega.HaveLen(1))
			initialCD = cdList.Items[0]
			g.Expect(initialCD.Annotations).NotTo(gomega.HaveKey(constants.ActivatedAnnotation))
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		ginkgo.By("waiting for Retry transition, backoff, Warning event, and deletion of unactivated ComputeDomain")
		gomega.Eventually(func(g gomega.Gomega) {
			gotWL := &kueue.Workload{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(wl), gotWL)).To(gomega.Succeed())
			g.Expect(gotWL.Status.AdmissionChecks).To(gomega.HaveLen(1))
			check := gotWL.Status.AdmissionChecks[0]
			g.Expect(check.State).To(gomega.Equal(kueue.CheckStateRetry))
			g.Expect(check.RequeueAfterSeconds).To(gomega.HaveValue(gomega.Equal(int32(120))))
			g.Expect(check.RetryCount).To(gomega.HaveValue(gomega.Equal(int32(1))))
			g.Expect(check.Message).To(gomega.ContainSubstring("Timed out after"))

			cdList := &nvv1beta1.ComputeDomainList{}
			g.Expect(k8sClient.List(ctx, cdList, client.InNamespace(ns.Name))).To(gomega.Succeed())
			g.Expect(cdList.Items).To(gomega.BeEmpty())

			evList := &eventsv1.EventList{}
			g.Expect(k8sClient.List(ctx, evList, client.InNamespace(ns.Name))).To(gomega.Succeed())
			g.Expect(evList.Items).To(gomega.ContainElement(gomega.And(
				gomega.HaveField("Type", corev1.EventTypeNormal),
				gomega.HaveField("Reason", "ComputeDomainDeleted"),
				gomega.HaveField("Regarding.Name", wl.Name),
				gomega.HaveField("Note", gomega.ContainSubstring(initialCD.Name)),
			)))
			g.Expect(evList.Items).To(gomega.ContainElement(gomega.And(
				gomega.HaveField("Type", corev1.EventTypeWarning),
				gomega.HaveField("Reason", "AdmissionCheckPendingTimeout"),
				gomega.HaveField("Regarding.Name", wl.Name),
			)))
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		ginkgo.By("simulating Kueue reset to Pending and verifying Ready clears RequeueAfterSeconds")
		retryAt := time.Now().UTC()
		gomega.Eventually(func(g gomega.Gomega) {
			current := &kueue.Workload{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(wl), current)).To(gomega.Succeed())
			patch := client.MergeFrom(current.DeepCopy())
			current.Status.AdmissionChecks[0].State = kueue.CheckStatePending
			current.Status.AdmissionChecks[0].LastTransitionTime = metav1.NewTime(retryAt)
			current.Status.AdmissionChecks[0].Message = "Reset to Pending after eviction"
			current.Status.AdmissionChecks[0].RetryCount = new(int32(2))
			g.Expect(k8sClient.Status().Patch(ctx, current, patch)).To(gomega.Succeed())
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		var newCD nvv1beta1.ComputeDomain
		gomega.Eventually(func(g gomega.Gomega) {
			cdList := &nvv1beta1.ComputeDomainList{}
			g.Expect(k8sClient.List(ctx, cdList, client.InNamespace(ns.Name))).To(gomega.Succeed())
			g.Expect(cdList.Items).To(gomega.HaveLen(1))
			newCD = cdList.Items[0]
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		rct := utiltesting.MakeResourceClaimTemplate(newCD.Name, ns.Name).
			ComputeDomainUID(newCD.UID).
			WorkloadTarget().
			Obj()
		gomega.Expect(k8sClient.Create(ctx, rct)).To(gomega.Succeed())

		gomega.Eventually(func(g gomega.Gomega) {
			gotWL := &kueue.Workload{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(wl), gotWL)).To(gomega.Succeed())
			g.Expect(gotWL.Status.AdmissionChecks).To(gomega.HaveLen(1))
			check := gotWL.Status.AdmissionChecks[0]
			g.Expect(check.State).To(gomega.Equal(kueue.CheckStateReady))
			g.Expect(check.RetryCount).To(gomega.HaveValue(gomega.Equal(int32(2))))
			g.Expect(check.RequeueAfterSeconds).To(gomega.BeNil())
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())
	})

	ginkgo.It("retries stale CD wait on timeout without deleting it", func(ctx ginkgo.SpecContext) {
		wl := utiltesting.MakeWorkload("stale-timeout-wl", ns.Name).
			PodSets(utiltesting.MakePodSet(workersPodSet, 1).Container("trainer", gpuOne, gpuOne).Obj()).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, wl)).To(gomega.Succeed())

		staleCD := utiltesting.MakeComputeDomain("stale-timeout-cd", ns.Name).
			OwnerWorkload(wl).
			Activated("v1:stale-prior-attempt").
			Obj()
		gomega.Expect(k8sClient.Create(ctx, staleCD)).To(gomega.Succeed())

		gomega.Eventually(func(g gomega.Gomega) {
			g.Expect(mgrClient.Get(ctx, client.ObjectKeyFromObject(staleCD), &nvv1beta1.ComputeDomain{})).To(gomega.Succeed())
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		nearExpiry := time.Now().UTC().Truncate(time.Second).Add(-integrationPendingTimeout + 3*time.Second)
		wl = utiltesting.FromWorkload(wl).
			ReserveQuotaAt(utiltesting.MakeAdmission(testClusterQueue).PodSet(workersPodSet, 1).Obj(), nearExpiry).
			AdmissionChecks(utiltesting.MakeAdmissionCheckState(managedCheckName).LastTransitionTime(nearExpiry).Obj()).
			Obj()
		gomega.Expect(k8sClient.Status().Update(ctx, wl)).To(gomega.Succeed())

		ginkgo.By("waiting for Pending message referencing the stale ComputeDomain before timeout")
		gomega.Eventually(func(g gomega.Gomega) {
			gotWL := &kueue.Workload{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(wl), gotWL)).To(gomega.Succeed())
			g.Expect(gotWL.Status.AdmissionChecks).To(gomega.HaveLen(1))
			check := gotWL.Status.AdmissionChecks[0]
			g.Expect(check.State).To(gomega.Equal(kueue.CheckStatePending))
			g.Expect(check.Message).To(gomega.ContainSubstring(staleCD.Name))
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		gomega.Eventually(func(g gomega.Gomega) {
			gotWL := &kueue.Workload{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(wl), gotWL)).To(gomega.Succeed())
			g.Expect(gotWL.Status.AdmissionChecks).To(gomega.HaveLen(1))
			check := gotWL.Status.AdmissionChecks[0]
			g.Expect(check.State).To(gomega.Equal(kueue.CheckStateRetry))
			g.Expect(check.RequeueAfterSeconds).To(gomega.HaveValue(gomega.Equal(int32(60))))

			gotCD := &nvv1beta1.ComputeDomain{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(staleCD), gotCD)).To(gomega.Succeed())
			g.Expect(gotCD.DeletionTimestamp.IsZero()).To(gomega.BeTrue())
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())
	})
})
