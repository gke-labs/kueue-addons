//go:build e2e
// +build e2e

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

package e2e

import (
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	admissionv1 "k8s.io/api/admissionregistration/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	eventsv1 "k8s.io/api/events/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	nvv1beta1 "sigs.k8s.io/dra-driver-nvidia-gpu/api/nvidia.com/resource/v1beta1"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/internal/constants"
	utiltesting "github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/internal/util/testing"
	"github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/test/utils"
)

// namespace where the project is deployed in
const namespace = "kueue-addons-system"

// serviceAccountName created for the project
const serviceAccountName = "kueue-compute-domain-controller-manager"

// metricsServiceName is the name of the metrics service of the project
const metricsServiceName = "kueue-compute-domain-controller-manager-metrics-service"

// metricsRoleBindingName is the name of the RBAC that will be created to allow get the metrics data
const metricsRoleBindingName = "kueue-compute-domain-metrics-binding"

// webhookServiceName is the name of the webhook service created by config/default.
const webhookServiceName = "kueue-compute-domain-webhook-service"

// mutatingWebhookConfigName is the name of the MutatingWebhookConfiguration created by config/default.
const mutatingWebhookConfigName = "kueue-compute-domain-mutating-webhook-configuration"

// webhookTestImage is a lightweight image used for webhook Pod creation tests.
const webhookTestImage = "registry.k8s.io/pause:3.10"

// trainerContainerName is the container name used for GPU/webhook test Pods.
const trainerContainerName = "trainer"

// existingClaimName is a pre-existing Pod ResourceClaim name preserved across webhook mutation.
const existingClaimName = "existing-claim"

var _ = Describe("Manager", Ordered, func() {
	var controllerPodName string
	// metricsToken is the service account token that the specs use to read the metrics endpoint.
	var metricsToken string

	// Before running the tests, set up the environment by creating the namespace,
	// enforce the restricted security policy to the namespace, installing CRDs,
	// and deploying the controller.
	BeforeAll(func() {
		By("creating manager namespace")
		cmd := exec.Command("kubectl", "create", "ns", namespace)
		_, err := utils.Run(cmd)
		Expect(err).NotTo(HaveOccurred(), "Failed to create namespace")

		By("labeling the namespace to enforce the restricted security policy")
		cmd = exec.Command("kubectl", "label", "--overwrite", "ns", namespace,
			"pod-security.kubernetes.io/enforce=restricted")
		_, err = utils.Run(cmd)
		Expect(err).NotTo(HaveOccurred(), "Failed to label namespace with restricted policy")

		By("installing CRDs")
		cmd = exec.Command("make", "install")
		_, err = utils.Run(cmd)
		Expect(err).NotTo(HaveOccurred(), "Failed to install CRDs")

		By("deploying the controller-manager")
		cmd = exec.Command("make", "deploy", fmt.Sprintf("IMG=%s", managerImage))
		_, err = utils.Run(cmd)
		Expect(err).NotTo(HaveOccurred(), "Failed to deploy the controller-manager")
	})

	// After all tests have been executed, clean up by undeploying the controller, uninstalling CRDs,
	// and deleting the namespace.
	AfterAll(func() {
		By("cleaning up the curl pod for metrics")
		Expect(utils.KubectlDelete("pod", "curl-metrics", "-n", namespace, "--grace-period=1")).To(
			Succeed(), "Failed to delete the curl pod",
		)

		By("undeploying the controller-manager")
		cmd := exec.Command("make", "undeploy", "ignore-not-found=true")
		_, err := utils.Run(cmd)
		Expect(err).NotTo(HaveOccurred(), "Failed to undeploy the controller-manager")

		By("uninstalling CRDs")
		cmd = exec.Command("make", "uninstall", "ignore-not-found=true")
		_, err = utils.Run(cmd)
		Expect(err).NotTo(HaveOccurred(), "Failed to uninstall CRDs")

		By("removing manager namespace")
		Expect(utils.KubectlDelete("ns", namespace)).To(
			Succeed(), "Failed to delete the manager namespace",
		)
	})

	// After each test, check for failures and collect logs, events,
	// and pod descriptions for debugging.
	AfterEach(func() {
		specReport := CurrentSpecReport()
		if specReport.Failed() {
			By("Fetching controller manager pod logs")
			cmd := exec.Command("kubectl", "logs", controllerPodName, "-n", namespace)
			controllerLogs, err := utils.Run(cmd)
			if err == nil {
				_, _ = fmt.Fprintf(GinkgoWriter, "Controller logs:\n %s", controllerLogs)
			} else {
				_, _ = fmt.Fprintf(GinkgoWriter, "Failed to get Controller logs: %s", err)
			}

			By("Fetching Kubernetes events")
			cmd = exec.Command("kubectl", "get", "events", "-n", namespace, "--sort-by=.lastTimestamp")
			eventsOutput, err := utils.Run(cmd)
			if err == nil {
				_, _ = fmt.Fprintf(GinkgoWriter, "Kubernetes events:\n%s", eventsOutput)
			} else {
				_, _ = fmt.Fprintf(GinkgoWriter, "Failed to get Kubernetes events: %s", err)
			}

			By("Fetching curl-metrics logs")
			cmd = exec.Command("kubectl", "logs", "curl-metrics", "-n", namespace)
			metricsOutput, err := utils.Run(cmd)
			if err == nil {
				_, _ = fmt.Fprintf(GinkgoWriter, "Metrics logs:\n %s", metricsOutput)
			} else {
				_, _ = fmt.Fprintf(GinkgoWriter, "Failed to get curl-metrics logs: %s", err)
			}

			By("Fetching controller manager pod description")
			cmd = exec.Command("kubectl", "describe", "pod", controllerPodName, "-n", namespace)
			podDescription, err := utils.Run(cmd)
			if err == nil {
				fmt.Println("Pod description:\n", podDescription)
			} else {
				fmt.Println("Failed to describe controller pod")
			}

			By("Fetching Kueue controller manager logs")
			cmd = exec.Command("kubectl", "logs", "-n", "kueue-system",
				"-l", "control-plane=controller-manager", "--tail=100")
			kueueLogs, err := utils.Run(cmd)
			if err == nil {
				_, _ = fmt.Fprintf(GinkgoWriter, "Kueue controller logs:\n%s\n", kueueLogs)
			} else {
				_, _ = fmt.Fprintf(GinkgoWriter, "Failed to get Kueue controller logs: %s\n", err)
			}
		}
	})

	SetDefaultEventuallyTimeout(2 * time.Minute)
	SetDefaultEventuallyPollingInterval(time.Second)

	Context("Manager", func() {
		It("should run successfully", func() {
			By("validating that the controller-manager pod is running as expected")
			verifyControllerUp := func(g Gomega) {
				By("getting the name of the controller-manager pod")
				cmd := exec.Command("kubectl", "get",
					"pods", "-l", "control-plane=controller-manager",
					"-o", "go-template={{ range .items }}"+
						"{{ if not .metadata.deletionTimestamp }}"+
						"{{ .metadata.name }}"+
						"{{ \"\\n\" }}{{ end }}{{ end }}",
					"-n", namespace,
				)

				podOutput, err := utils.Run(cmd)
				g.Expect(err).NotTo(HaveOccurred(), "Failed to retrieve controller-manager pod information")
				podNames := utils.GetNonEmptyLines(podOutput)
				g.Expect(podNames).To(HaveLen(1), "expected 1 controller pod running")
				controllerPodName = podNames[0]
				g.Expect(controllerPodName).To(ContainSubstring("controller-manager"))

				By("validating the pod's status")
				cmd = exec.Command("kubectl", "get",
					"pods", controllerPodName, "-o", "jsonpath={.status.phase}",
					"-n", namespace,
				)
				output, err := utils.Run(cmd)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(output).To(Equal("Running"), "Incorrect controller-manager pod status")
			}
			Eventually(verifyControllerUp).Should(Succeed())
		})

		It("should ensure the metrics endpoint is serving metrics", func() {
			By("creating a ClusterRoleBinding for the service account to allow access to metrics")
			cmd := exec.Command("kubectl", "create", "clusterrolebinding", metricsRoleBindingName,
				"--clusterrole=kueue-compute-domain-metrics-reader",
				fmt.Sprintf("--serviceaccount=%s:%s", namespace, serviceAccountName),
			)
			_, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred(), "Failed to create ClusterRoleBinding")

			By("validating that the metrics service is available")
			cmd = exec.Command("kubectl", "get", "service", metricsServiceName, "-n", namespace)
			_, err = utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred(), "Metrics service should exist")

			By("getting the service account token")
			metricsToken, err = serviceAccountToken()
			Expect(err).NotTo(HaveOccurred())
			Expect(metricsToken).NotTo(BeEmpty())

			By("ensuring the controller pod is ready")
			verifyControllerPodReady := func(g Gomega) {
				cmd := exec.Command("kubectl", "get", "pod", controllerPodName, "-n", namespace,
					"-o", "jsonpath={.status.conditions[?(@.type=='Ready')].status}")
				output, err := utils.Run(cmd)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(output).To(Equal("True"), "Controller pod not ready")
			}
			Eventually(verifyControllerPodReady, 3*time.Minute, time.Second).Should(Succeed())

			By("verifying that the controller manager is serving the metrics server")
			verifyMetricsServerStarted := func(g Gomega) {
				cmd := exec.Command("kubectl", "logs", controllerPodName, "-n", namespace)
				output, err := utils.Run(cmd)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(output).To(ContainSubstring("Serving metrics server"),
					"Metrics server not yet started")
			}
			Eventually(verifyMetricsServerStarted, 3*time.Minute, time.Second).Should(Succeed())

			// +kubebuilder:scaffold:e2e-metrics-webhooks-readiness

			By("creating the curl-metrics pod to access the metrics endpoint")
			cmd = exec.Command("kubectl", "run", "curl-metrics", "--restart=Never",
				"--namespace", namespace,
				"--image=curlimages/curl:latest",
				"--overrides",
				fmt.Sprintf(`{
					"spec": {
						"containers": [{
							"name": "curl",
							"image": "curlimages/curl:latest",
							"command": ["sleep", "3600"],
							"securityContext": {
								"readOnlyRootFilesystem": true,
								"allowPrivilegeEscalation": false,
								"capabilities": {
									"drop": ["ALL"]
								},
								"runAsNonRoot": true,
								"runAsUser": 1000,
								"seccompProfile": {
									"type": "RuntimeDefault"
								}
							}
						}],
						"serviceAccountName": "%s"
					}
				}`, serviceAccountName))
			_, err = utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred(), "Failed to create curl-metrics pod")

			By("waiting for the curl-metrics pod to run")
			verifyCurlUp := func(g Gomega) {
				cmd := exec.Command("kubectl", "get", "pods", "curl-metrics",
					"-o", "jsonpath={.status.phase}",
					"-n", namespace)
				output, err := utils.Run(cmd)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(output).To(Equal("Running"), "curl pod in wrong status")
			}
			Eventually(verifyCurlUp, 5*time.Minute).Should(Succeed())

			By("getting the metrics from the metrics endpoint")
			verifyMetricsAvailable := func(g Gomega) {
				g.Expect(scrapeMetrics(g, metricsToken)).To(ContainSubstring("computedomain_controller_active_computedomains"))
			}
			Eventually(verifyMetricsAvailable, 2*time.Minute).Should(Succeed())
		})

		// +kubebuilder:scaffold:e2e-webhooks-checks

		It("should mutate and reject Pods via the mutating webhook", func(ctx SpecContext) {
			By("waiting for the MutatingWebhookConfiguration CA bundle and webhook endpoints to be ready")
			Eventually(func(g Gomega) {
				cfg := &admissionv1.MutatingWebhookConfiguration{}
				g.Expect(k8sClient.Get(ctx, client.ObjectKey{Name: mutatingWebhookConfigName}, cfg)).To(Succeed())
				g.Expect(cfg.Webhooks).NotTo(BeEmpty())
				for _, wh := range cfg.Webhooks {
					g.Expect(wh.ClientConfig.CABundle).NotTo(BeEmpty(), "CA bundle not yet injected for %s", wh.Name)
				}

				endpointSlices := &discoveryv1.EndpointSliceList{}
				g.Expect(k8sClient.List(ctx, endpointSlices,
					client.InNamespace(namespace),
					client.MatchingLabels{discoveryv1.LabelServiceName: webhookServiceName},
				)).To(Succeed())

				readyEndpoints := 0
				for i := range endpointSlices.Items {
					for j := range endpointSlices.Items[i].Endpoints {
						ep := &endpointSlices.Items[i].Endpoints[j]
						if (ep.Conditions.Ready == nil || *ep.Conditions.Ready) && len(ep.Addresses) > 0 {
							readyEndpoints++
						}
					}
				}
				g.Expect(readyEndpoints).To(BeNumerically(">", 0), "no ready webhook endpoints")
			}, 3*time.Minute, time.Second).Should(Succeed())

			ns := &corev1.Namespace{GenerateName: "compute-domain-e2e-wh-"}
			Expect(k8sClient.Create(ctx, ns)).To(Succeed())
			DeferCleanup(func(ctx SpecContext) {
				utils.ExpectObjectToBeDeleted(ctx, k8sClient, ns, true)
			})

			By("probing the Pod mutating webhook data path")
			Eventually(func(g Gomega) {
				probePod := utiltesting.MakePod("", ns.Name).
					GenerateName("webhook-probe-").
					Label(constants.PodComputeDomainLabel, "probe-template").
					Annotation(constants.PodContainersAnnotation, trainerContainerName).
					Container(trainerContainerName).
					Image(webhookTestImage).
					Obj()
				g.Expect(k8sClient.Create(ctx, probePod, client.DryRunAll)).To(Succeed())
				g.Expect(probePod.Spec.ResourceClaims).To(ContainElement(corev1.PodResourceClaim{
					Name:                      constants.PodResourceClaimName,
					ResourceClaimTemplateName: new("probe-template"),
				}))
			}, 2*time.Minute, time.Second).Should(Succeed())

			By("creating a labeled Pod and verifying ResourceClaimTemplate and container claim injection")
			labeledPod := utiltesting.MakePod("", ns.Name).
				GenerateName("mutated-pod-").
				Label(constants.PodComputeDomainLabel, "cd-e2e-template").
				Annotation(constants.PodContainersAnnotation, "gpu-init,trainer").
				PodResourceClaims(corev1.PodResourceClaim{
					Name:              existingClaimName,
					ResourceClaimName: new("preexisting-rc"),
				}).
				InitContainer("gpu-init").
				Container(trainerContainerName, corev1.ResourceClaim{Name: existingClaimName}).
				Container("sidecar").
				Image(webhookTestImage).
				Obj()
			Expect(k8sClient.Create(ctx, labeledPod)).To(Succeed())

			gotPod := &corev1.Pod{}
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(labeledPod), gotPod)).To(Succeed())
			Expect(gotPod.Spec.ResourceClaims).To(BeComparableTo([]corev1.PodResourceClaim{
				{
					Name:              existingClaimName,
					ResourceClaimName: new("preexisting-rc"),
				},
				{
					Name:                      constants.PodResourceClaimName,
					ResourceClaimTemplateName: new("cd-e2e-template"),
				},
			}))
			Expect(gotPod.Spec.InitContainers[0].Resources.Claims).To(BeComparableTo([]corev1.ResourceClaim{
				{Name: constants.PodResourceClaimName},
			}))
			Expect(gotPod.Spec.Containers[0].Resources.Claims).To(BeComparableTo([]corev1.ResourceClaim{
				{Name: existingClaimName},
				{Name: constants.PodResourceClaimName},
			}))
			Expect(gotPod.Spec.Containers[1].Resources.Claims).To(BeEmpty())

			By("verifying an unlabeled Pod bypasses the webhook")
			unlabeledPod := utiltesting.MakePod("", ns.Name).
				GenerateName("unlabeled-pod-").
				Container("app").
				Image(webhookTestImage).
				Obj()
			Expect(k8sClient.Create(ctx, unlabeledPod)).To(Succeed())
			gotUnlabeled := &corev1.Pod{}
			Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(unlabeledPod), gotUnlabeled)).To(Succeed())
			Expect(gotUnlabeled.Spec.ResourceClaims).To(BeEmpty())

			By("verifying a labeled Pod without the containers annotation is rejected")
			invalidPod := utiltesting.MakePod("", ns.Name).
				GenerateName("invalid-pod-").
				Label(constants.PodComputeDomainLabel, "cd-e2e-template").
				Container(trainerContainerName).
				Image(webhookTestImage).
				Obj()
			err := k8sClient.Create(ctx, invalidPod)
			Expect(err).To(HaveOccurred())
			Expect(apierrors.IsInvalid(err)).To(
				BeTrue(),
				"expected Invalid admission error, got: %v",
				err,
			)
			Expect(err.Error()).To(ContainSubstring("required when label"))

			By("verifying Pods in the excluded controller namespace bypass the webhook")
			excludedPod := utiltesting.MakePod("", namespace).
				GenerateName("excluded-ns-pod-").
				Label(constants.PodComputeDomainLabel, "cd-e2e-ignored").
				Container("app").
				Image(webhookTestImage).
				RestrictedSecurityContext().
				Obj()
			Expect(k8sClient.Create(ctx, excludedPod, client.DryRunAll)).To(Succeed())
			Expect(excludedPod.Spec.ResourceClaims).To(BeEmpty())
		})

		It("should reconcile the Active condition on AdmissionChecks", func(ctx SpecContext) {
			By("creating a managed AdmissionCheck without parameters")
			ac := utiltesting.MakeAdmissionCheck("compute-domain-e2e").
				ControllerName(constants.ControllerName).
				Obj()
			Expect(k8sClient.Create(ctx, ac)).To(Succeed())
			DeferCleanup(func(ctx SpecContext) {
				utils.ExpectObjectToBeDeleted(ctx, k8sClient, ac, true)
			})

			By("verifying Active becomes True")
			Eventually(func(g Gomega) {
				got := &kueue.AdmissionCheck{}
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(ac), got)).To(Succeed())
				cond := apimeta.FindStatusCondition(got.Status.Conditions, kueue.AdmissionCheckActive)
				g.Expect(cond).NotTo(BeNil())
				g.Expect(cond.Status).To(Equal(metav1.ConditionTrue))
				g.Expect(cond.Reason).To(Equal("Active"))
			}).Should(Succeed())

			By("setting spec.parameters on the AdmissionCheck")
			Eventually(func(g Gomega) {
				current := &kueue.AdmissionCheck{}
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(ac), current)).To(Succeed())
				current.Spec.Parameters = &kueue.AdmissionCheckParametersReference{
					APIGroup: "example.io",
					Kind:     "Config",
					Name:     "unsupported",
				}
				g.Expect(k8sClient.Update(ctx, current)).To(Succeed())
			}).Should(Succeed())

			By("verifying Active becomes False with ParametersNotSupported")
			Eventually(func(g Gomega) {
				got := &kueue.AdmissionCheck{}
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(ac), got)).To(Succeed())
				cond := apimeta.FindStatusCondition(got.Status.Conditions, kueue.AdmissionCheckActive)
				g.Expect(cond).NotTo(BeNil())
				g.Expect(cond.Status).To(Equal(metav1.ConditionFalse))
				g.Expect(cond.Reason).To(Equal("ParametersNotSupported"))
			}).Should(Succeed())
		})

		It("should admit a Kueue-managed Job with an activated ComputeDomain", func(ctx SpecContext) {
			const (
				rfName      = kueue.ResourceFlavorReference("gb200-e2e")
				acName      = kueue.AdmissionCheckReference("compute-domain-job-e2e")
				cqName      = kueue.ClusterQueueReference("gb200-cq-e2e")
				lqName      = "gb200-lq-e2e"
				jobName     = "train-job-e2e"
				gpuResource = corev1.ResourceName("nvidia.com/gpu")
			)
			gpuOne := corev1.ResourceList{gpuResource: resource.MustParse("1")}
			cpuSmall := corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("100m")}

			By("creating Kueue queueing resources with the managed AdmissionCheck")
			rf := utiltesting.MakeResourceFlavor(string(rfName)).Obj()
			Expect(k8sClient.Create(ctx, rf)).To(Succeed())
			DeferCleanup(func(ctx SpecContext) {
				utils.ExpectObjectToBeDeleted(ctx, k8sClient, rf, true)
			})

			ac := utiltesting.MakeAdmissionCheck(string(acName)).
				ControllerName(constants.ControllerName).
				Obj()
			Expect(k8sClient.Create(ctx, ac)).To(Succeed())
			DeferCleanup(func(ctx SpecContext) {
				utils.ExpectObjectToBeDeleted(ctx, k8sClient, ac, true)
			})

			cq := utiltesting.MakeClusterQueue(string(cqName)).
				ResourceGroup(
					utiltesting.MakeFlavorQuotas(rfName).
						Resource(corev1.ResourceCPU, "8").
						Resource(corev1.ResourceMemory, "8Gi").
						Resource(gpuResource, "8").
						Obj(),
				).
				AdmissionCheckStrategy(kueue.AdmissionCheckStrategyRule{
					Name:      acName,
					OnFlavors: []kueue.ResourceFlavorReference{rfName},
				}).
				Obj()
			Expect(k8sClient.Create(ctx, cq)).To(Succeed())
			DeferCleanup(func(ctx SpecContext) {
				utils.ExpectObjectToBeDeleted(ctx, k8sClient, cq, true)
			})

			ns := &corev1.Namespace{GenerateName: "compute-domain-e2e-job-"}
			Expect(k8sClient.Create(ctx, ns)).To(Succeed())
			DeferCleanup(func(ctx SpecContext) {
				utils.ExpectObjectToBeDeleted(ctx, k8sClient, ns, true)
			})

			lq := utiltesting.MakeLocalQueue(lqName, ns.Name).ClusterQueue(cqName).Obj()
			Expect(k8sClient.Create(ctx, lq)).To(Succeed())

			By("waiting for AdmissionCheck and ClusterQueue to become Active")
			Eventually(func(g Gomega) {
				gotAC := &kueue.AdmissionCheck{}
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(ac), gotAC)).To(Succeed())
				g.Expect(apimeta.IsStatusConditionTrue(gotAC.Status.Conditions, kueue.AdmissionCheckActive)).To(BeTrue())

				gotCQ := &kueue.ClusterQueue{}
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(cq), gotCQ)).To(Succeed())
				g.Expect(apimeta.IsStatusConditionTrue(gotCQ.Status.Conditions, kueue.ClusterQueueActive)).To(BeTrue())
			}).Should(Succeed())

			By("submitting a suspended batch/v1 Job requesting GPUs to the LocalQueue")
			job := utiltesting.MakeJob(jobName, ns.Name).
				Queue(lqName).
				Suspend(true).
				Parallelism(2).
				Completions(2).
				InitContainer("gpu-init", nil, gpuOne).
				Container("trainer", gpuOne, gpuOne).
				Container("sidecar", cpuSmall, nil).
				Obj()
			Expect(k8sClient.Create(ctx, job)).To(Succeed())

			By("verifying Kueue creates the Workload and our controller creates an unactivated ComputeDomain")
			var gotWL kueue.Workload
			var createdCD nvv1beta1.ComputeDomain
			Eventually(func(g Gomega) {
				wlList := &kueue.WorkloadList{}
				g.Expect(k8sClient.List(
					ctx, wlList,
					client.InNamespace(ns.Name),
					client.MatchingLabels{"kueue.x-k8s.io/job-uid": string(job.UID)},
				)).To(Succeed())
				g.Expect(wlList.Items).To(HaveLen(1))
				gotWL = wlList.Items[0]
				g.Expect(apimeta.IsStatusConditionTrue(gotWL.Status.Conditions, kueue.WorkloadQuotaReserved)).To(BeTrue())

				cdList := &nvv1beta1.ComputeDomainList{}
				g.Expect(k8sClient.List(
					ctx, cdList,
					client.InNamespace(ns.Name),
					client.MatchingLabels{constants.WorkloadUIDLabel: string(gotWL.UID)},
				)).To(Succeed())
				g.Expect(cdList.Items).To(HaveLen(1))
				createdCD = cdList.Items[0]
				g.Expect(createdCD.Spec.NumNodes).To(Equal(0))
				g.Expect(createdCD.Spec.Channel).NotTo(BeNil())
				g.Expect(createdCD.Spec.Channel.AllocationMode).To(
					Equal(nvv1beta1.ComputeDomainChannelAllocationModeSingle),
				)
				g.Expect(createdCD.Spec.Channel.ResourceClaimTemplate.Name).To(Equal(createdCD.Name))
				g.Expect(createdCD.Annotations).NotTo(HaveKey(constants.ActivatedAnnotation))
				g.Expect(createdCD.OwnerReferences).To(HaveLen(1))
				g.Expect(createdCD.OwnerReferences[0].Kind).To(Equal("Workload"))
				g.Expect(createdCD.OwnerReferences[0].Name).To(Equal(gotWL.Name))
				g.Expect(createdCD.OwnerReferences[0].UID).To(Equal(gotWL.UID))
				g.Expect(createdCD.OwnerReferences[0].BlockOwnerDeletion).NotTo(BeNil())
				g.Expect(*createdCD.OwnerReferences[0].BlockOwnerDeletion).To(BeFalse())
			}).Should(Succeed())

			By("simulating the NVIDIA DRA driver creating the ResourceClaimTemplate for the ComputeDomain")
			rct := utiltesting.MakeResourceClaimTemplate(createdCD.Name, ns.Name).
				ComputeDomainUID(createdCD.UID).
				WorkloadTarget().
				Obj()
			Expect(k8sClient.Create(ctx, rct)).To(Succeed())

			By("verifying ComputeDomain activation, Workload admission, and Job PodSetUpdates propagation")
			Eventually(func(g Gomega) {
				gotCD := &nvv1beta1.ComputeDomain{}
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(&createdCD), gotCD)).To(Succeed())
				g.Expect(gotCD.Annotations).To(
					HaveKeyWithValue(constants.ActivatedAnnotation, Not(BeEmpty())),
				)

				latestWL := &kueue.Workload{}
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(&gotWL), latestWL)).To(Succeed())
				g.Expect(gotCD.Annotations[constants.ActivatedAnnotation]).NotTo(Equal(latestWL.ResourceVersion))
				g.Expect(apimeta.IsStatusConditionTrue(latestWL.Status.Conditions, kueue.WorkloadAdmitted)).To(BeTrue())
				g.Expect(latestWL.Status.AdmissionChecks).To(HaveLen(1))
				check := latestWL.Status.AdmissionChecks[0]
				g.Expect(check.Name).To(Equal(acName))
				g.Expect(check.State).To(Equal(kueue.CheckStateReady))
				g.Expect(check.PodSetUpdates).To(HaveLen(1))
				g.Expect(check.PodSetUpdates[0].Name).To(Equal(kueue.DefaultPodSetName))
				g.Expect(check.PodSetUpdates[0].Labels).To(
					HaveKeyWithValue(constants.PodComputeDomainLabel, createdCD.Name),
				)
				g.Expect(check.PodSetUpdates[0].Annotations).To(
					HaveKeyWithValue(constants.PodContainersAnnotation, "gpu-init,trainer"),
				)

				gotJob := &batchv1.Job{}
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(job), gotJob)).To(Succeed())
				g.Expect(gotJob.Spec.Suspend).NotTo(BeNil())
				g.Expect(*gotJob.Spec.Suspend).To(BeFalse())
				g.Expect(gotJob.Spec.Template.Labels).To(
					HaveKeyWithValue(constants.PodComputeDomainLabel, createdCD.Name),
				)
				g.Expect(gotJob.Spec.Template.Annotations).To(
					HaveKeyWithValue(constants.PodContainersAnnotation, "gpu-init,trainer"),
				)
			}).Should(Succeed())

			By("verifying Pods created for the admitted Job receive ResourceClaimTemplate injection")
			Eventually(func(g Gomega) {
				podList := &corev1.PodList{}
				g.Expect(k8sClient.List(
					ctx, podList,
					client.InNamespace(ns.Name),
					client.MatchingLabels{"job-name": jobName},
				)).To(Succeed())
				g.Expect(podList.Items).To(HaveLen(2))
				for i := range podList.Items {
					pod := &podList.Items[i]
					g.Expect(pod.Spec.ResourceClaims).To(ContainElement(corev1.PodResourceClaim{
						Name:                      constants.PodResourceClaimName,
						ResourceClaimTemplateName: new(createdCD.Name),
					}))
					g.Expect(pod.Spec.InitContainers).To(HaveLen(1))
					g.Expect(pod.Spec.InitContainers[0].Resources.Claims).To(ContainElement(
						corev1.ResourceClaim{Name: constants.PodResourceClaimName},
					))
					g.Expect(pod.Spec.Containers).To(HaveLen(2))
					g.Expect(pod.Spec.Containers[0].Name).To(Equal(trainerContainerName))
					g.Expect(pod.Spec.Containers[0].Resources.Claims).To(ContainElement(
						corev1.ResourceClaim{Name: constants.PodResourceClaimName},
					))
					g.Expect(pod.Spec.Containers[1].Name).To(Equal("sidecar"))
					g.Expect(pod.Spec.Containers[1].Resources.Claims).To(BeEmpty())
				}
			}).Should(Succeed())

			By("verifying that the metrics endpoint reports the ComputeDomain of the Job as active")
			Eventually(func(g Gomega) {
				g.Expect(scrapeMetrics(g, metricsToken)).To(MatchRegexp(
					`(?m)^computedomain_controller_active_computedomains\{replica_role="leader"\} [1-9]\d*$`,
				))
			}).Should(Succeed())
		})

		// The manager runs with --leader-elect, so its one replica reports replica_role="leader".
		It("should report the ComputeDomain metrics after a Job was admitted", func(ctx SpecContext) {
			By("creating a managed ComputeDomain whose Workload does not exist")
			ns := &corev1.Namespace{GenerateName: "compute-domain-e2e-orphan-"}
			Expect(k8sClient.Create(ctx, ns)).To(Succeed())
			DeferCleanup(func(ctx SpecContext) {
				utils.ExpectObjectToBeDeleted(ctx, k8sClient, ns, true)
			})
			orphanCD := utiltesting.MakeComputeDomain("orphan-e2e", ns.Name).
				WorkloadUID("workload-that-does-not-exist").
				Obj()
			Expect(k8sClient.Create(ctx, orphanCD)).To(Succeed())

			By("verifying that the controller deletes the orphan ComputeDomain")
			utils.ExpectObjectToBeDeleted(ctx, k8sClient, orphanCD, false)

			By("verifying the ComputeDomain metrics")
			Eventually(func(g Gomega) {
				metricsOutput := scrapeMetrics(g, metricsToken)
				// The previous spec admitted a Job with one ComputeDomain.
				g.Expect(metricsOutput).To(MatchRegexp(
					`(?m)^computedomain_controller_computedomains_created_total\{replica_role="leader",result="success"\} [1-9]\d*$`,
				))
				g.Expect(metricsOutput).To(MatchRegexp(
					`(?m)^computedomain_controller_admission_check_wait_time_seconds_count\{replica_role="leader"\} [1-9]\d*$`,
				))
				// The controller deleted the orphan ComputeDomain.
				g.Expect(metricsOutput).To(MatchRegexp(
					`(?m)^computedomain_controller_computedomains_deleted_total\{replica_role="leader",result="success"\} [1-9]\d*$`,
				))
				g.Expect(metricsOutput).To(MatchRegexp(
					`(?m)^computedomain_controller_orphans_cleaned_total\{replica_role="leader",type="computedomain"\} [1-9]\d*$`,
				))
				// The namespace of the Job and the orphan are deleted, so no managed ComputeDomain is left.
				g.Expect(metricsOutput).To(MatchRegexp(
					`(?m)^computedomain_controller_active_computedomains\{replica_role="leader"\} 0$`,
				))
			}).Should(Succeed())
		})

		It("should keep duplicate managed AdmissionChecks Pending and emit a Warning for a Job", func(ctx SpecContext) {
			const (
				rfName      = kueue.ResourceFlavorReference("gb200-dup-e2e")
				acName1     = kueue.AdmissionCheckReference("compute-domain-dup-1-e2e")
				acName2     = kueue.AdmissionCheckReference("compute-domain-dup-2-e2e")
				cqName      = kueue.ClusterQueueReference("gb200-dup-cq-e2e")
				lqName      = "gb200-dup-lq-e2e"
				jobName     = "dup-job-e2e"
				gpuResource = corev1.ResourceName("nvidia.com/gpu")
			)
			gpuOne := corev1.ResourceList{gpuResource: resource.MustParse("1")}

			By("creating Kueue resources with two managed AdmissionChecks")
			rf := utiltesting.MakeResourceFlavor(string(rfName)).Obj()
			Expect(k8sClient.Create(ctx, rf)).To(Succeed())
			DeferCleanup(func(ctx SpecContext) {
				utils.ExpectObjectToBeDeleted(ctx, k8sClient, rf, true)
			})

			ac1 := utiltesting.MakeAdmissionCheck(string(acName1)).
				ControllerName(constants.ControllerName).
				Obj()
			Expect(k8sClient.Create(ctx, ac1)).To(Succeed())
			DeferCleanup(func(ctx SpecContext) {
				utils.ExpectObjectToBeDeleted(ctx, k8sClient, ac1, true)
			})

			ac2 := utiltesting.MakeAdmissionCheck(string(acName2)).
				ControllerName(constants.ControllerName).
				Obj()
			Expect(k8sClient.Create(ctx, ac2)).To(Succeed())
			DeferCleanup(func(ctx SpecContext) {
				utils.ExpectObjectToBeDeleted(ctx, k8sClient, ac2, true)
			})

			cq := utiltesting.MakeClusterQueue(string(cqName)).
				ResourceGroup(
					utiltesting.MakeFlavorQuotas(rfName).
						Resource(corev1.ResourceCPU, "8").
						Resource(corev1.ResourceMemory, "8Gi").
						Resource(gpuResource, "8").
						Obj(),
				).
				AdmissionCheckStrategy(
					kueue.AdmissionCheckStrategyRule{
						Name:      acName1,
						OnFlavors: []kueue.ResourceFlavorReference{rfName},
					},
					kueue.AdmissionCheckStrategyRule{
						Name:      acName2,
						OnFlavors: []kueue.ResourceFlavorReference{rfName},
					},
				).
				Obj()
			Expect(k8sClient.Create(ctx, cq)).To(Succeed())
			DeferCleanup(func(ctx SpecContext) {
				utils.ExpectObjectToBeDeleted(ctx, k8sClient, cq, true)
			})

			ns := &corev1.Namespace{GenerateName: "compute-domain-e2e-dup-"}
			Expect(k8sClient.Create(ctx, ns)).To(Succeed())
			DeferCleanup(func(ctx SpecContext) {
				utils.ExpectObjectToBeDeleted(ctx, k8sClient, ns, true)
			})

			lq := utiltesting.MakeLocalQueue(lqName, ns.Name).ClusterQueue(cqName).Obj()
			Expect(k8sClient.Create(ctx, lq)).To(Succeed())

			By("waiting for both AdmissionChecks and the ClusterQueue to become Active")
			Eventually(func(g Gomega) {
				for _, ac := range []*kueue.AdmissionCheck{ac1, ac2} {
					gotAC := &kueue.AdmissionCheck{}
					g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(ac), gotAC)).To(Succeed())
					g.Expect(apimeta.IsStatusConditionTrue(gotAC.Status.Conditions, kueue.AdmissionCheckActive)).To(BeTrue())
				}
				gotCQ := &kueue.ClusterQueue{}
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(cq), gotCQ)).To(Succeed())
				g.Expect(apimeta.IsStatusConditionTrue(gotCQ.Status.Conditions, kueue.ClusterQueueActive)).To(BeTrue())
			}).Should(Succeed())

			By("submitting a suspended batch/v1 Job to the LocalQueue with duplicate managed checks")
			job := utiltesting.MakeJob(jobName, ns.Name).
				Queue(lqName).
				Suspend(true).
				Container("trainer", gpuOne, gpuOne).
				Obj()
			Expect(k8sClient.Create(ctx, job)).To(Succeed())

			By("verifying both checks stay Pending, Warning event is emitted, and Job stays suspended")
			Eventually(func(g Gomega) {
				wlList := &kueue.WorkloadList{}
				g.Expect(k8sClient.List(
					ctx, wlList,
					client.InNamespace(ns.Name),
					client.MatchingLabels{"kueue.x-k8s.io/job-uid": string(job.UID)},
				)).To(Succeed())
				g.Expect(wlList.Items).To(HaveLen(1))
				gotWL := wlList.Items[0]
				g.Expect(apimeta.IsStatusConditionTrue(gotWL.Status.Conditions, kueue.WorkloadQuotaReserved)).To(BeTrue())
				g.Expect(apimeta.IsStatusConditionTrue(gotWL.Status.Conditions, kueue.WorkloadAdmitted)).To(BeFalse())
				g.Expect(gotWL.Status.AdmissionChecks).To(HaveLen(2))
				for _, check := range gotWL.Status.AdmissionChecks {
					g.Expect(check.State).To(Equal(kueue.CheckStatePending))
					g.Expect(check.Message).To(ContainSubstring("multiple AdmissionChecks"))
				}

				cdList := &nvv1beta1.ComputeDomainList{}
				g.Expect(k8sClient.List(ctx, cdList, client.InNamespace(ns.Name))).To(Succeed())
				g.Expect(cdList.Items).To(BeEmpty())

				gotJob := &batchv1.Job{}
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(job), gotJob)).To(Succeed())
				g.Expect(gotJob.Spec.Suspend).NotTo(BeNil())
				g.Expect(*gotJob.Spec.Suspend).To(BeTrue())

				evList := &eventsv1.EventList{}
				g.Expect(k8sClient.List(ctx, evList, client.InNamespace(ns.Name))).To(Succeed())
				g.Expect(evList.Items).To(ContainElement(And(
					HaveField("Type", corev1.EventTypeWarning),
					HaveField("Reason", "DuplicateAdmissionChecks"),
					HaveField("Regarding.Name", gotWL.Name),
				)))
			}).Should(Succeed())
		})
	})
})

// serviceAccountToken returns a token for the specified service account in the given namespace.
// It uses the Kubernetes TokenRequest API to generate a token by directly sending a request
// and parsing the resulting token from the API response.
func serviceAccountToken() (string, error) {
	const tokenRequestRawString = `{
		"apiVersion": "authentication.k8s.io/v1",
		"kind": "TokenRequest"
	}`

	By("creating temporary file to store the token request")
	secretName := fmt.Sprintf("%s-token-request", serviceAccountName)
	tokenRequestFile := filepath.Join("/tmp", secretName)
	err := os.WriteFile(tokenRequestFile, []byte(tokenRequestRawString), os.FileMode(0o644))
	if err != nil {
		return "", err
	}

	var out string
	verifyTokenCreation := func(g Gomega) {
		By("executing kubectl command to create the token")
		cmd := exec.Command("kubectl", "create", "--raw", fmt.Sprintf(
			"/api/v1/namespaces/%s/serviceaccounts/%s/token",
			namespace,
			serviceAccountName,
		), "-f", tokenRequestFile)

		output, err := cmd.CombinedOutput()
		g.Expect(err).NotTo(HaveOccurred())

		By("parsing the JSON output to extract the token")
		var token tokenRequest
		err = json.Unmarshal(output, &token)
		g.Expect(err).NotTo(HaveOccurred())

		out = token.Status.Token
	}
	Eventually(verifyTokenCreation).Should(Succeed())

	return out, err
}

// scrapeMetrics reads the metrics endpoint from the curl-metrics Pod with token and returns the response.
// Callers poll it from Eventually, so curl has a time limit and fails on an HTTP error status.
func scrapeMetrics(g Gomega, token string) string {
	GinkgoHelper()
	cmd := exec.Command("kubectl", "exec", "curl-metrics", "-n", namespace, "--",
		"curl", "-sS", "--fail", "--connect-timeout", "5", "--max-time", "15", "-k",
		"-H", "Authorization: Bearer "+token,
		fmt.Sprintf("https://%s.%s.svc.cluster.local:8443/metrics", metricsServiceName, namespace))
	metricsOutput, err := utils.Run(cmd)
	g.Expect(err).NotTo(HaveOccurred(), "Failed to scrape the metrics endpoint")
	return metricsOutput
}

// tokenRequest is a simplified representation of the Kubernetes TokenRequest API response,
// containing only the token field that we need to extract.
type tokenRequest struct {
	Status struct {
		Token string `json:"token"`
	} `json:"status"`
}
