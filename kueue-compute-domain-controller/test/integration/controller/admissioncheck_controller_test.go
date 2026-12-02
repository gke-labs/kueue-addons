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

package controller_test

import (
	"time"

	"github.com/google/go-cmp/cmp/cmpopts"
	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	metaac "k8s.io/client-go/applyconfigurations/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	kueueac "sigs.k8s.io/kueue/client-go/applyconfiguration/kueue/v1beta2"

	"github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/internal/constants"
	utiltesting "github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/internal/util/testing"
)

const (
	eventuallyTimeout    = 10 * time.Second
	consistentlyDuration = 250 * time.Millisecond
	pollInterval         = 50 * time.Millisecond
)

var _ = ginkgo.Describe("AdmissionCheckReconciler", func() {
	ginkgo.It("reconciles Active condition transitions and preserves unrelated conditions", func(ctx ginkgo.SpecContext) {
		ac := utiltesting.MakeAdmissionCheck("compute-domain-managed").
			ControllerName(constants.ControllerName).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, ac)).To(gomega.Succeed())
		ginkgo.DeferCleanup(func(ctx ginkgo.SpecContext) {
			gomega.Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, ac))).To(gomega.Succeed())
		})

		ginkgo.By("verifying Active becomes True when spec.parameters is unset")
		gomega.Eventually(func(g gomega.Gomega) {
			got := &kueue.AdmissionCheck{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(ac), got)).To(gomega.Succeed())
			cond := apimeta.FindStatusCondition(got.Status.Conditions, kueue.AdmissionCheckActive)
			g.Expect(cond).NotTo(gomega.BeNil())
			g.Expect(*cond).To(gomega.BeComparableTo(metav1.Condition{
				Type:               kueue.AdmissionCheckActive,
				Status:             metav1.ConditionTrue,
				Reason:             "Active",
				Message:            "The admission check is active",
				ObservedGeneration: got.Generation,
			}, cmpopts.IgnoreFields(metav1.Condition{}, "LastTransitionTime")))
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		ginkgo.By("adding an unrelated condition under another field manager")
		otherCondApply := kueueac.AdmissionCheck(ac.Name).
			WithStatus(kueueac.AdmissionCheckStatus().
				WithConditions(
					metaac.Condition().
						WithType("ExternalProbe").
						WithStatus(metav1.ConditionTrue).
						WithObservedGeneration(1).
						WithLastTransitionTime(metav1.Now()).
						WithReason("Ready").
						WithMessage("External check ready"),
				))
		gomega.Expect(k8sClient.Status().Apply(
			ctx,
			otherCondApply,
			client.FieldOwner("external-controller"),
			client.ForceOwnership,
		)).To(gomega.Succeed())

		ginkgo.By("setting spec.parameters and verifying Active becomes False while ExternalProbe stays intact")
		gomega.Eventually(func(g gomega.Gomega) {
			current := &kueue.AdmissionCheck{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(ac), current)).To(gomega.Succeed())
			current.Spec.Parameters = &kueue.AdmissionCheckParametersReference{
				APIGroup: "example.io",
				Kind:     "ComputeDomainConfig",
				Name:     "unsupported",
			}
			g.Expect(k8sClient.Update(ctx, current)).To(gomega.Succeed())
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		gomega.Eventually(func(g gomega.Gomega) {
			got := &kueue.AdmissionCheck{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(ac), got)).To(gomega.Succeed())
			activeCond := apimeta.FindStatusCondition(got.Status.Conditions, kueue.AdmissionCheckActive)
			g.Expect(activeCond).NotTo(gomega.BeNil())
			g.Expect(*activeCond).To(gomega.BeComparableTo(metav1.Condition{
				Type:               kueue.AdmissionCheckActive,
				Status:             metav1.ConditionFalse,
				Reason:             "ParametersNotSupported",
				Message:            "AdmissionCheck parameters are not supported",
				ObservedGeneration: got.Generation,
			}, cmpopts.IgnoreFields(metav1.Condition{}, "LastTransitionTime")))
			g.Expect(apimeta.FindStatusCondition(got.Status.Conditions, "ExternalProbe")).NotTo(gomega.BeNil())
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		ginkgo.By("clearing spec.parameters and verifying Active returns to True")
		gomega.Eventually(func(g gomega.Gomega) {
			current := &kueue.AdmissionCheck{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(ac), current)).To(gomega.Succeed())
			current.Spec.Parameters = nil
			g.Expect(k8sClient.Update(ctx, current)).To(gomega.Succeed())
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		gomega.Eventually(func(g gomega.Gomega) {
			got := &kueue.AdmissionCheck{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(ac), got)).To(gomega.Succeed())
			activeCond := apimeta.FindStatusCondition(got.Status.Conditions, kueue.AdmissionCheckActive)
			g.Expect(activeCond).NotTo(gomega.BeNil())
			g.Expect(*activeCond).To(gomega.BeComparableTo(metav1.Condition{
				Type:               kueue.AdmissionCheckActive,
				Status:             metav1.ConditionTrue,
				Reason:             "Active",
				Message:            "The admission check is active",
				ObservedGeneration: got.Generation,
			}, cmpopts.IgnoreFields(metav1.Condition{}, "LastTransitionTime")))
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())
	})

	ginkgo.It("ignores AdmissionChecks targeting another controller", func(ctx ginkgo.SpecContext) {
		ginkgo.By("waiting until the reconciler sets Active on a managed AdmissionCheck")
		before := utiltesting.MakeAdmissionCheck("managed-before-other").
			ControllerName(constants.ControllerName).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, before)).To(gomega.Succeed())
		ginkgo.DeferCleanup(func(ctx ginkgo.SpecContext) {
			gomega.Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, before))).To(gomega.Succeed())
		})
		gomega.Eventually(func(g gomega.Gomega) {
			got := &kueue.AdmissionCheck{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(before), got)).To(gomega.Succeed())
			g.Expect(apimeta.IsStatusConditionTrue(got.Status.Conditions, kueue.AdmissionCheckActive)).To(gomega.BeTrue())
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		ginkgo.By("creating an AdmissionCheck of another controller")
		other := utiltesting.MakeAdmissionCheck("other-controller-check").
			ControllerName("example.io/other-controller").
			Obj()
		gomega.Expect(k8sClient.Create(ctx, other)).To(gomega.Succeed())
		ginkgo.DeferCleanup(func(ctx ginkgo.SpecContext) {
			gomega.Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, other))).To(gomega.Succeed())
		})

		// The reconciler has one worker and handles events in order. So when it has set Active on
		// a managed AdmissionCheck that was created later, it has also seen the other AdmissionCheck.
		ginkgo.By("waiting until the reconciler sets Active on a managed AdmissionCheck that was created later")
		after := utiltesting.MakeAdmissionCheck("managed-after-other").
			ControllerName(constants.ControllerName).
			Obj()
		gomega.Expect(k8sClient.Create(ctx, after)).To(gomega.Succeed())
		ginkgo.DeferCleanup(func(ctx ginkgo.SpecContext) {
			gomega.Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, after))).To(gomega.Succeed())
		})
		gomega.Eventually(func(g gomega.Gomega) {
			got := &kueue.AdmissionCheck{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(after), got)).To(gomega.Succeed())
			g.Expect(apimeta.IsStatusConditionTrue(got.Status.Conditions, kueue.AdmissionCheckActive)).To(gomega.BeTrue())
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		ginkgo.By("verifying that the AdmissionCheck of the other controller has no conditions")
		gomega.Consistently(func(g gomega.Gomega) {
			got := &kueue.AdmissionCheck{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(other), got)).To(gomega.Succeed())
			g.Expect(got.Status.Conditions).To(gomega.BeEmpty())
		}, consistentlyDuration, pollInterval).Should(gomega.Succeed())
	})
})
