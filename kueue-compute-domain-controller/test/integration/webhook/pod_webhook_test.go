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

package webhook_test

import (
	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/internal/constants"
	utiltesting "github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/internal/util/testing"
)

const (
	testPodImage      = "registry.k8s.io/pause:3.10"
	testTemplate      = "cd-template"
	trainerContainer  = "trainer"
	appContainer      = "app"
	existingClaimName = "existing-claim"
)

var _ = ginkgo.Describe("Pod Mutating Webhook", func() {
	var ns *corev1.Namespace

	ginkgo.BeforeEach(func(ctx ginkgo.SpecContext) {
		ns = &corev1.Namespace{
			GenerateName: "webhook-test-",
		}
		gomega.Expect(k8sClient.Create(ctx, ns)).To(gomega.Succeed())
		ginkgo.DeferCleanup(func(ctx ginkgo.SpecContext) {
			gomega.Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, ns))).To(gomega.Succeed())
		})
	})

	ginkgo.It(
		"injects ResourceClaimTemplate and container claim refs while preserving existing claims",
		func(ctx ginkgo.SpecContext) {
			pod := utiltesting.MakePod("", ns.Name).
				GenerateName("labeled-pod-").
				Label(constants.PodComputeDomainLabel, "cd-template-1").
				Annotation(constants.PodContainersAnnotation, "gpu-init,trainer").
				PodResourceClaims(corev1.PodResourceClaim{
					Name:              existingClaimName,
					ResourceClaimName: new("preexisting-rc"),
				}).
				InitContainer("gpu-init").
				InitContainer("plain-init").
				Container(trainerContainer, corev1.ResourceClaim{Name: existingClaimName}).
				Container("sidecar").
				Image(testPodImage).
				Obj()

			gomega.Expect(k8sClient.Create(ctx, pod)).To(gomega.Succeed())

			got := &corev1.Pod{}
			gomega.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(pod), got)).To(gomega.Succeed())

			gomega.Expect(got.Spec.ResourceClaims).To(gomega.BeComparableTo([]corev1.PodResourceClaim{
				{
					Name:              existingClaimName,
					ResourceClaimName: new("preexisting-rc"),
				},
				{
					Name:                      constants.PodResourceClaimName,
					ResourceClaimTemplateName: new("cd-template-1"),
				},
			}))
			gomega.Expect(got.Spec.InitContainers[0].Resources.Claims).To(gomega.BeComparableTo([]corev1.ResourceClaim{
				{Name: constants.PodResourceClaimName},
			}))
			gomega.Expect(got.Spec.InitContainers[1].Resources.Claims).To(gomega.BeEmpty())
			gomega.Expect(got.Spec.Containers[0].Resources.Claims).To(gomega.BeComparableTo([]corev1.ResourceClaim{
				{Name: existingClaimName},
				{Name: constants.PodResourceClaimName},
			}))
			gomega.Expect(got.Spec.Containers[1].Resources.Claims).To(gomega.BeEmpty())
		},
	)

	ginkgo.It(
		"is idempotent when matching claim template exists and adds missing container refs",
		func(ctx ginkgo.SpecContext) {
			pod := utiltesting.MakePod("", ns.Name).
				GenerateName("idempotent-pod-").
				Label(constants.PodComputeDomainLabel, "cd-template-idempotent").
				Annotation(constants.PodContainersAnnotation, "gpu-init,trainer").
				ResourceClaimTemplate(constants.PodResourceClaimName, "cd-template-idempotent").
				InitContainer("gpu-init").
				Container(trainerContainer, corev1.ResourceClaim{Name: constants.PodResourceClaimName}).
				Image(testPodImage).
				Obj()

			gomega.Expect(k8sClient.Create(ctx, pod)).To(gomega.Succeed())

			got := &corev1.Pod{}
			gomega.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(pod), got)).To(gomega.Succeed())

			gomega.Expect(got.Spec.ResourceClaims).To(gomega.BeComparableTo([]corev1.PodResourceClaim{
				{
					Name:                      constants.PodResourceClaimName,
					ResourceClaimTemplateName: new("cd-template-idempotent"),
				},
			}))
			gomega.Expect(got.Spec.InitContainers[0].Resources.Claims).To(gomega.BeComparableTo([]corev1.ResourceClaim{
				{Name: constants.PodResourceClaimName},
			}))
			gomega.Expect(got.Spec.Containers[0].Resources.Claims).To(gomega.BeComparableTo([]corev1.ResourceClaim{
				{Name: constants.PodResourceClaimName},
			}))
		},
	)

	ginkgo.It("does not inject claims into Pods without the compute-domain label", func(ctx ginkgo.SpecContext) {
		pod := utiltesting.MakePod("", ns.Name).
			GenerateName("unlabeled-pod-").
			Container(appContainer).
			Image(testPodImage).
			Obj()

		gomega.Expect(k8sClient.Create(ctx, pod)).To(gomega.Succeed())

		got := &corev1.Pod{}
		gomega.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(pod), got)).To(gomega.Succeed())
		gomega.Expect(got.Spec.ResourceClaims).To(gomega.BeEmpty())
		gomega.Expect(got.Spec.Containers[0].Resources.Claims).To(gomega.BeEmpty())
	})

	ginkgo.It("bypasses Pods in kube-system due to namespaceSelector", func(ctx ginkgo.SpecContext) {
		// Include the compute-domain label without the containers annotation: if the webhook
		// were invoked, it would reject this Pod.
		pod := utiltesting.MakePod("", metav1.NamespaceSystem).
			GenerateName("kube-system-pod-").
			Label(constants.PodComputeDomainLabel, "cd-ignored").
			Container(appContainer).
			Image(testPodImage).
			Obj()

		gomega.Expect(k8sClient.Create(ctx, pod)).To(gomega.Succeed())
		ginkgo.DeferCleanup(func(ctx ginkgo.SpecContext) {
			gomega.Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, pod))).To(gomega.Succeed())
		})

		got := &corev1.Pod{}
		gomega.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(pod), got)).To(gomega.Succeed())
		gomega.Expect(got.Spec.ResourceClaims).To(gomega.BeEmpty())
		gomega.Expect(got.Spec.Containers[0].Resources.Claims).To(gomega.BeEmpty())
	})

	ginkgo.It("bypasses Pods in the controller namespace due to namespaceSelector", func(ctx ginkgo.SpecContext) {
		ctrlNS := &corev1.Namespace{
			Name: controllerNamespace,
		}
		err := k8sClient.Create(ctx, ctrlNS)
		gomega.Expect(client.IgnoreAlreadyExists(err)).To(gomega.Succeed())

		// Include the compute-domain label without the containers annotation: if the webhook
		// were invoked, it would reject this Pod.
		pod := utiltesting.MakePod("", controllerNamespace).
			GenerateName("controller-ns-pod-").
			Label(constants.PodComputeDomainLabel, "cd-ignored").
			Container(appContainer).
			Image(testPodImage).
			Obj()

		gomega.Expect(k8sClient.Create(ctx, pod)).To(gomega.Succeed())
		ginkgo.DeferCleanup(func(ctx ginkgo.SpecContext) {
			gomega.Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, pod))).To(gomega.Succeed())
		})

		got := &corev1.Pod{}
		gomega.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(pod), got)).To(gomega.Succeed())
		gomega.Expect(got.Spec.ResourceClaims).To(gomega.BeEmpty())
		gomega.Expect(got.Spec.Containers[0].Resources.Claims).To(gomega.BeEmpty())
	})

	// basePod is a labeled Pod template without a namespace and without the containers annotation.
	basePod := utiltesting.MakePod("", "").
		Label(constants.PodComputeDomainLabel, testTemplate).
		Container(trainerContainer).
		Image(testPodImage)

	ginkgo.DescribeTable("rejects invalid labeled Pods on create",
		func(ctx ginkgo.SpecContext, template *corev1.Pod, wantErrSubstr string) {
			pod := template.DeepCopy()
			pod.Namespace = ns.Name

			err := k8sClient.Create(ctx, pod)
			gomega.Expect(err).To(gomega.HaveOccurred())
			gomega.Expect(apierrors.IsInvalid(err)).To(
				gomega.BeTrue(),
				"expected Invalid admission error, got: %v",
				err,
			)
			gomega.Expect(err.Error()).To(gomega.ContainSubstring(wantErrSubstr))
		},
		ginkgo.Entry("empty compute-domain label value",
			basePod.Clone().
				GenerateName("empty-label-").
				Label(constants.PodComputeDomainLabel, "").
				Annotation(constants.PodContainersAnnotation, trainerContainer).
				Obj(),
			"metadata.labels["+constants.PodComputeDomainLabel+"]: Invalid value: \"\": must not be empty"),
		ginkgo.Entry("compute-domain label value that is not a DNS-1123 label",
			basePod.Clone().
				GenerateName("bad-label-").
				Label(constants.PodComputeDomainLabel, "Bad_Name").
				Annotation(constants.PodContainersAnnotation, trainerContainer).
				Obj(),
			"metadata.labels["+constants.PodComputeDomainLabel+"]: Invalid value: \"Bad_Name\""),
		ginkgo.Entry("missing containers annotation",
			basePod.Clone().
				GenerateName("missing-annotation-").
				Obj(),
			"required when label"),
		ginkgo.Entry("empty containers annotation",
			basePod.Clone().
				GenerateName("empty-annotation-").
				Annotation(constants.PodContainersAnnotation, "").
				Obj(),
			"metadata.annotations["+constants.PodContainersAnnotation+"]: Invalid value: \"\": must not be empty"),
		ginkgo.Entry("whitespace in containers annotation",
			basePod.Clone().
				GenerateName("bad-annotation-ws-").
				Annotation(constants.PodContainersAnnotation, "trainer, ").
				Obj(),
			"must not contain whitespace"),
		ginkgo.Entry("duplicate container in containers annotation",
			basePod.Clone().
				GenerateName("dup-annotation-").
				Annotation(constants.PodContainersAnnotation, "trainer,trainer").
				Obj(),
			"duplicate container name"),
		ginkgo.Entry("unknown container name in containers annotation",
			basePod.Clone().
				GenerateName("unknown-container-").
				Annotation(constants.PodContainersAnnotation, "trainer,missing").
				Obj(),
			"container not found"),
		ginkgo.Entry("conflicting existing claim with different template name",
			basePod.Clone().
				GenerateName("conflict-template-").
				Label(constants.PodComputeDomainLabel, "cd-template-want").
				Annotation(constants.PodContainersAnnotation, trainerContainer).
				ResourceClaimTemplate(constants.PodResourceClaimName, "cd-template-other").
				Obj(),
			"spec.resourceClaims[0].name: Invalid value: \""+constants.PodResourceClaimName+
				"\": is reserved for the ComputeDomain ResourceClaimTemplate \"cd-template-want\""),
		ginkgo.Entry("conflicting existing claim with ResourceClaimName source",
			basePod.Clone().
				GenerateName("conflict-claim-name-").
				Label(constants.PodComputeDomainLabel, "cd-template-want").
				Annotation(constants.PodContainersAnnotation, trainerContainer).
				PodResourceClaims(corev1.PodResourceClaim{
					Name:              constants.PodResourceClaimName,
					ResourceClaimName: new("some-claim"),
				}).
				Obj(),
			"spec.resourceClaims[0].name: Invalid value: \""+constants.PodResourceClaimName+
				"\": is reserved for the ComputeDomain ResourceClaimTemplate \"cd-template-want\""),
	)
})
