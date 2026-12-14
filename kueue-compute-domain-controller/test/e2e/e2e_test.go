//go:build e2e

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
	"context"
	"fmt"
	"os/exec"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	admissionv1 "k8s.io/api/admissionregistration/v1"
	appsv1 "k8s.io/api/apps/v1"
	authenticationv1 "k8s.io/api/authentication/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	eventsv1 "k8s.io/api/events/v1"
	resourcev1 "k8s.io/api/resource/v1"
	schedulingv1 "k8s.io/api/scheduling/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	"sigs.k8s.io/controller-runtime/pkg/client"
	nvv1beta1 "sigs.k8s.io/dra-driver-nvidia-gpu/api/nvidia.com/resource/v1beta1"
	jobset "sigs.k8s.io/jobset/api/jobset/v1alpha2"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/internal/constants"
	utiltesting "github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/internal/util/testing"
	"github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/test/utils"
)

const (
	// namespace where the project is deployed.
	namespace = "kueue-compute-domain-system"
	// serviceAccountName created for the project.
	serviceAccountName = "kueue-compute-domain-controller-manager"
	// metricsServiceName is the name of the metrics service of the project.
	metricsServiceName = "kueue-compute-domain-controller-manager-metrics-service"
	// metricsRoleBindingName is the name of the RBAC binding allowing access to metrics.
	metricsRoleBindingName = "kueue-compute-domain-metrics-binding"

	gpuResource        = corev1.ResourceName("nvidia.com/gpu")
	jobUIDLabel        = "kueue.x-k8s.io/job-uid"
	jobNameLabel       = "job-name"
	defaultQuotaAmount = "8"
	defaultMemoryQuota = "8Gi"

	// webhookServiceName is the name of the webhook service created by config/default.
	webhookServiceName = "kueue-compute-domain-webhook-service"
	// mutatingWebhookConfigName is the name of the MutatingWebhookConfiguration created by config/default.
	mutatingWebhookConfigName = "kueue-compute-domain-mutating-webhook-configuration"
	// webhookTestImage is a lightweight image used for webhook Pod creation tests.
	webhookTestImage = "registry.k8s.io/pause:3.10"
	// workloadTestImage is a lightweight shell-capable image used for live IMEX channel verification.
	workloadTestImage = "registry.k8s.io/e2e-test-images/busybox:1.36.1-1"
	// sleepUntilTermScript keeps a test container running until SIGTERM and exits 0 (normal completion).
	sleepUntilTermScript = "trap 'exit 0' TERM; sleep 3600 & wait"
	// sleepUntilPreemptScript keeps a test container running until SIGTERM and exits non-zero
	// so Kubernetes does not count an evicted Pod as Succeeded during Job suspension.
	sleepUntilPreemptScript = "trap 'exit 143' TERM; sleep 3600 & wait"
	// imexChannelDir is the CDI-injected directory containing IMEX channel devices inside workload containers.
	imexChannelDir = "/dev/nvidia-caps-imex-channels"
	// imexChannelZero is the single IMEX channel device name exposed in Single allocation mode.
	imexChannelZero = "channel0"
	// trainerContainerName is the container name used for GPU/webhook test Pods.
	trainerContainerName = "trainer"
	// existingClaimName is a pre-existing Pod ResourceClaim name preserved across webhook mutation.
	existingClaimName = "existing-claim"
)

var _ = Describe("Manager", Ordered, func() {
	// metricsToken is the service account token that the specs use to read the metrics endpoint.
	var metricsToken string

	// Before running the tests, install CRDs and deploy the controller into its
	// dedicated PSS-restricted namespace from config/default.
	BeforeAll(func(ctx SpecContext) {
		By("installing CRDs")
		cmd := exec.Command("make", "install")
		_, err := utils.Run(cmd)
		Expect(err).NotTo(HaveOccurred(), "Failed to install CRDs")

		By("deploying the controller-manager")
		cmd = exec.Command("make", "deploy", fmt.Sprintf("IMG=%s", managerImage))
		_, err = utils.Run(cmd)
		Expect(err).NotTo(HaveOccurred(), "Failed to deploy the controller-manager")

		By("verifying the deployed namespace enforces the restricted Pod Security Standard")
		ns := &corev1.Namespace{}
		Expect(k8sClient.Get(ctx, client.ObjectKey{Name: namespace}, ns)).To(Succeed())
		Expect(ns.Labels).To(HaveKeyWithValue("pod-security.kubernetes.io/enforce", "restricted"))
		Expect(ns.Labels).To(HaveKeyWithValue("pod-security.kubernetes.io/audit", "restricted"))
		Expect(ns.Labels).To(HaveKeyWithValue("pod-security.kubernetes.io/warn", "restricted"))

		By("creating a ClusterRoleBinding for the service account to allow access to metrics")
		cmd = exec.Command("kubectl", "create", "clusterrolebinding", metricsRoleBindingName,
			"--clusterrole=kueue-compute-domain-metrics-reader",
			fmt.Sprintf("--serviceaccount=%s:%s", namespace, serviceAccountName),
		)
		_, err = utils.Run(cmd)
		Expect(err).NotTo(HaveOccurred(), "Failed to create ClusterRoleBinding")
		DeferCleanup(func() {
			Expect(utils.KubectlDelete("clusterrolebinding", metricsRoleBindingName)).To(Succeed())
		})

		By("getting the service account token")
		metricsToken = serviceAccountToken(ctx)
		Expect(metricsToken).NotTo(BeEmpty())

		By("creating the curl-metrics pod to access the metrics endpoint")
		cmd = exec.Command("kubectl", "run", "curl-metrics", "--restart=Never",
			"--namespace", namespace,
			"--image=curlimages/curl:latest",
			"--overrides",
			fmt.Sprintf(`{
				"spec": {
					"terminationGracePeriodSeconds": 1,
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
		DeferCleanup(func() {
			Expect(utils.KubectlDelete("pod", "curl-metrics", "-n", namespace)).To(Succeed())
		})

		By("waiting for the curl-metrics pod to run")
		Eventually(func(g Gomega) {
			cmd := exec.Command("kubectl", "get", "pods", "curl-metrics",
				"-o", "jsonpath={.status.phase}",
				"-n", namespace)
			output, err := utils.Run(cmd)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(output).To(Equal("Running"), "curl pod in wrong status")
		}, 5*time.Minute, time.Second).Should(Succeed())
	})

	// After all tests have been executed, clean up by undeploying the controller, uninstalling CRDs,
	// and deleting the namespace.
	AfterAll(func() {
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
	AfterEach(func(ctx SpecContext) {
		specReport := CurrentSpecReport()
		if !specReport.Failed() {
			return
		}

		pod, podErr := getControllerPod(ctx)
		if podErr == nil {
			By("Fetching controller manager pod logs")
			cmd := exec.Command("kubectl", "logs", pod.Name, "-n", namespace)
			if controllerLogs, err := utils.Run(cmd); err == nil {
				_, _ = fmt.Fprintf(GinkgoWriter, "Controller logs:\n %s", controllerLogs)
			} else {
				_, _ = fmt.Fprintf(GinkgoWriter, "Failed to get Controller logs: %s", err)
			}

			By("Fetching controller manager pod description")
			cmd = exec.Command("kubectl", "describe", "pod", pod.Name, "-n", namespace)
			if podDescription, err := utils.Run(cmd); err == nil {
				_, _ = fmt.Fprintf(GinkgoWriter, "Pod description:\n%s\n", podDescription)
			} else {
				_, _ = fmt.Fprintf(GinkgoWriter, "Failed to describe controller pod: %s\n", err)
			}
		} else {
			_, _ = fmt.Fprintf(GinkgoWriter, "Failed to locate controller pod for logs: %s\n", podErr)
			cmd := exec.Command("kubectl", "logs", "-n", namespace, "-l", "control-plane=controller-manager")
			if controllerLogs, err := utils.Run(cmd); err == nil {
				_, _ = fmt.Fprintf(GinkgoWriter, "Fallback controller logs:\n%s\n", controllerLogs)
			}
		}

		By("Fetching Kubernetes events")
		cmd := exec.Command("kubectl", "get", "events", "-n", namespace, "--sort-by=.lastTimestamp")
		if eventsOutput, err := utils.Run(cmd); err == nil {
			_, _ = fmt.Fprintf(GinkgoWriter, "Kubernetes events:\n%s", eventsOutput)
		} else {
			_, _ = fmt.Fprintf(GinkgoWriter, "Failed to get Kubernetes events: %s", err)
		}

		By("Fetching Kueue controller manager logs")
		cmd = exec.Command("kubectl", "logs", "-n", kueueNamespace,
			"-l", "control-plane=controller-manager", "--tail=100")
		if kueueLogs, err := utils.Run(cmd); err == nil {
			_, _ = fmt.Fprintf(GinkgoWriter, "Kueue controller logs:\n%s\n", kueueLogs)
		} else {
			_, _ = fmt.Fprintf(GinkgoWriter, "Failed to get Kueue controller logs: %s\n", err)
		}

		By("Fetching NVIDIA DRA driver controller logs")
		cmd = exec.Command("kubectl", "logs", "-n", draDriverNamespace,
			"-l", "dra-driver-nvidia-gpu-component=controller", "--tail=100")
		if draLogs, err := utils.Run(cmd); err == nil {
			_, _ = fmt.Fprintf(GinkgoWriter, "NVIDIA DRA controller logs:\n%s\n", draLogs)
		} else {
			_, _ = fmt.Fprintf(GinkgoWriter, "Failed to get NVIDIA DRA controller logs: %s\n", err)
		}

		By("Fetching NVIDIA DRA kubelet-plugin compute-domains logs")
		cmd = exec.Command("kubectl", "logs", "-n", draDriverNamespace,
			"-l", "dra-driver-nvidia-gpu-component=kubelet-plugin",
			"-c", "compute-domains", "--prefix", "--tail=50")
		if draPluginLogs, err := utils.Run(cmd); err == nil {
			_, _ = fmt.Fprintf(GinkgoWriter, "NVIDIA DRA kubelet-plugin logs:\n%s\n", draPluginLogs)
		} else {
			_, _ = fmt.Fprintf(GinkgoWriter, "Failed to get NVIDIA DRA kubelet-plugin logs: %s\n", err)
		}

		By("Fetching Mokka node-agent logs")
		cmd = exec.Command("kubectl", "logs", "-n", mokkaNamespace,
			"-l", "app.kubernetes.io/name=nvml-mock", "-c", "node-agent", "--prefix", "--tail=50")
		if mokkaLogs, err := utils.Run(cmd); err == nil {
			_, _ = fmt.Fprintf(GinkgoWriter, "Mokka node-agent logs:\n%s\n", mokkaLogs)
		} else {
			_, _ = fmt.Fprintf(GinkgoWriter, "Failed to get Mokka node-agent logs: %s\n", err)
		}

		By("Fetching JobSet controller manager logs")
		cmd = exec.Command("kubectl", "logs", "-n", jobSetNamespace,
			"-l", "control-plane=controller-manager", "--tail=100")
		if jobSetLogs, err := utils.Run(cmd); err == nil {
			_, _ = fmt.Fprintf(GinkgoWriter, "JobSet controller logs:\n%s\n", jobSetLogs)
		} else {
			_, _ = fmt.Fprintf(GinkgoWriter, "Failed to get JobSet controller logs: %s\n", err)
		}
	})

	SetDefaultEventuallyTimeout(2 * time.Minute)
	SetDefaultEventuallyPollingInterval(time.Second)

	Context("Manager", func() {
		It("should run successfully", func(ctx SpecContext) {
			By("validating that the controller-manager pod is running as expected")
			verifyControllerUp := func(g Gomega) {
				pod, err := getControllerPod(ctx)
				g.Expect(err).NotTo(HaveOccurred(), "Failed to retrieve controller-manager pod")
				g.Expect(pod.Name).To(ContainSubstring("controller-manager"))
				g.Expect(pod.Status.Phase).To(Equal(corev1.PodRunning), "Incorrect controller-manager pod status")
			}
			Eventually(verifyControllerUp).Should(Succeed())
		})

		It("should ensure the metrics endpoint is serving metrics", func(ctx SpecContext) {
			By("validating that the metrics service is available")
			cmd := exec.Command("kubectl", "get", "service", metricsServiceName, "-n", namespace)
			_, err := utils.Run(cmd)
			Expect(err).NotTo(HaveOccurred(), "Metrics service should exist")

			var podName string
			By("ensuring the controller pod is ready")
			verifyControllerPodReady := func(g Gomega) {
				pod, podErr := getControllerPod(ctx)
				g.Expect(podErr).NotTo(HaveOccurred())
				g.Expect(isPodReady(pod)).To(BeTrue(), "Controller pod not ready")
				podName = pod.Name
			}
			Eventually(verifyControllerPodReady, 3*time.Minute, time.Second).Should(Succeed())

			By("verifying that the controller manager is serving the metrics server")
			verifyMetricsServerStarted := func(g Gomega) {
				cmd := exec.Command("kubectl", "logs", podName, "-n", namespace)
				output, err := utils.Run(cmd)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(output).To(ContainSubstring("Serving metrics server"),
					"Metrics server not yet started")
			}
			Eventually(verifyMetricsServerStarted, 3*time.Minute, time.Second).Should(Succeed())

			// +kubebuilder:scaffold:e2e-metrics-webhooks-readiness

			By("getting the metrics from the metrics endpoint")
			verifyMetricsAvailable := func(g Gomega) {
				metricsOutput, err := scrapeMetrics(metricsToken)
				g.Expect(err).NotTo(HaveOccurred(), "Failed to scrape the metrics endpoint")
				g.Expect(metricsOutput).To(ContainSubstring("computedomain_controller_active_computedomains"))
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
				rfName  = kueue.ResourceFlavorReference("gb200-e2e")
				acName  = kueue.AdmissionCheckReference("compute-domain-job-e2e")
				cqName  = kueue.ClusterQueueReference("gb200-cq-e2e")
				lqName  = "gb200-lq-e2e"
				jobName = "train-job-e2e"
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
						Resource(corev1.ResourceCPU, defaultQuotaAmount).
						Resource(corev1.ResourceMemory, defaultMemoryQuota).
						Resource(gpuResource, defaultQuotaAmount).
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
				Container(trainerContainerName, gpuOne, gpuOne).
				Container("sidecar", cpuSmall, nil).
				Obj()
			Expect(k8sClient.Create(ctx, job)).To(Succeed())

			By("verifying Workload, ComputeDomain, and driver ResourceClaimTemplate creation")
			var gotWL kueue.Workload
			var createdCD nvv1beta1.ComputeDomain
			Eventually(func(g Gomega) {
				wlList := &kueue.WorkloadList{}
				g.Expect(k8sClient.List(
					ctx, wlList,
					client.InNamespace(ns.Name),
					client.MatchingLabels{jobUIDLabel: string(job.UID)},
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
				g.Expect(createdCD.OwnerReferences).To(HaveLen(1))
				g.Expect(createdCD.OwnerReferences[0].Kind).To(Equal("Workload"))
				g.Expect(createdCD.OwnerReferences[0].Name).To(Equal(gotWL.Name))
				g.Expect(createdCD.OwnerReferences[0].UID).To(Equal(gotWL.UID))
				g.Expect(createdCD.OwnerReferences[0].BlockOwnerDeletion).NotTo(BeNil())
				g.Expect(*createdCD.OwnerReferences[0].BlockOwnerDeletion).To(BeFalse())

				gotRCT := &resourcev1.ResourceClaimTemplate{}
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(&createdCD), gotRCT)).To(Succeed())
				g.Expect(gotRCT.Labels).To(HaveKeyWithValue(constants.DriverComputeDomainLabel, string(createdCD.UID)))
				g.Expect(gotRCT.Labels).To(
					HaveKeyWithValue(constants.DriverComputeDomainTargetLabel, constants.DriverComputeDomainTargetWorkload),
				)
			}).Should(Succeed())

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
					client.MatchingLabels{jobNameLabel: jobName},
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
				metricsOutput, err := scrapeMetrics(metricsToken)
				g.Expect(err).NotTo(HaveOccurred(), "Failed to scrape the metrics endpoint")
				g.Expect(metricsOutput).To(MatchRegexp(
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
				metricsOutput, err := scrapeMetrics(metricsToken)
				g.Expect(err).NotTo(HaveOccurred(), "Failed to scrape the metrics endpoint")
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

		It("should admit a CPU-only Job without creating a ComputeDomain", func(ctx SpecContext) {
			const (
				rfName  = kueue.ResourceFlavorReference("cpu-only-e2e")
				acName  = kueue.AdmissionCheckReference("compute-domain-cpu-e2e")
				cqName  = kueue.ClusterQueueReference("cpu-only-cq-e2e")
				lqName  = "cpu-only-lq-e2e"
				jobName = "cpu-job-e2e"
			)
			cpuOnly := corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("100m")}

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
						Resource(corev1.ResourceCPU, defaultQuotaAmount).
						Resource(corev1.ResourceMemory, defaultMemoryQuota).
						Resource(gpuResource, defaultQuotaAmount).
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

			ns := &corev1.Namespace{GenerateName: "compute-domain-e2e-cpu-"}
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

			By("submitting a suspended CPU-only Job to the LocalQueue")
			job := utiltesting.MakeJob(jobName, ns.Name).
				Queue(lqName).
				Suspend(true).
				Container("worker", cpuOnly, nil).
				Obj()
			Expect(k8sClient.Create(ctx, job)).To(Succeed())

			By("verifying Workload admission without PodSetUpdates and zero ComputeDomains")
			Eventually(func(g Gomega) {
				wlList := &kueue.WorkloadList{}
				g.Expect(k8sClient.List(
					ctx, wlList,
					client.InNamespace(ns.Name),
					client.MatchingLabels{jobUIDLabel: string(job.UID)},
				)).To(Succeed())
				g.Expect(wlList.Items).To(HaveLen(1))
				gotWL := wlList.Items[0]
				g.Expect(apimeta.IsStatusConditionTrue(gotWL.Status.Conditions, kueue.WorkloadQuotaReserved)).To(BeTrue())
				g.Expect(apimeta.IsStatusConditionTrue(gotWL.Status.Conditions, kueue.WorkloadAdmitted)).To(BeTrue())
				g.Expect(gotWL.Status.AdmissionChecks).To(HaveLen(1))
				g.Expect(gotWL.Status.AdmissionChecks[0].Name).To(Equal(acName))
				g.Expect(gotWL.Status.AdmissionChecks[0].State).To(Equal(kueue.CheckStateReady))
				g.Expect(gotWL.Status.AdmissionChecks[0].PodSetUpdates).To(BeEmpty())

				cdList := &nvv1beta1.ComputeDomainList{}
				g.Expect(k8sClient.List(ctx, cdList, client.InNamespace(ns.Name))).To(Succeed())
				g.Expect(cdList.Items).To(BeEmpty())

				gotJob := &batchv1.Job{}
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(job), gotJob)).To(Succeed())
				g.Expect(gotJob.Spec.Suspend).NotTo(BeNil())
				g.Expect(*gotJob.Spec.Suspend).To(BeFalse())
				g.Expect(gotJob.Spec.Template.Labels).NotTo(HaveKey(constants.PodComputeDomainLabel))
				g.Expect(gotJob.Spec.Template.Annotations).NotTo(HaveKey(constants.PodContainersAnnotation))
			}).Should(Succeed())
		})

		It("should tear down an activated ComputeDomain when its Workload is deactivated", func(ctx SpecContext) {
			const (
				rfName  = kueue.ResourceFlavorReference("teardown-e2e")
				acName  = kueue.AdmissionCheckReference("compute-domain-teardown-e2e")
				cqName  = kueue.ClusterQueueReference("teardown-cq-e2e")
				lqName  = "teardown-lq-e2e"
				jobName = "teardown-job-e2e"
			)
			gpuOne := corev1.ResourceList{gpuResource: resource.MustParse("1")}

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
						Resource(corev1.ResourceCPU, defaultQuotaAmount).
						Resource(corev1.ResourceMemory, defaultMemoryQuota).
						Resource(gpuResource, defaultQuotaAmount).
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

			ns := &corev1.Namespace{GenerateName: "compute-domain-e2e-teardown-"}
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

			By("submitting a suspended GPU Job and waiting for its ComputeDomain")
			job := utiltesting.MakeJob(jobName, ns.Name).
				Queue(lqName).
				Suspend(true).
				Container("trainer", gpuOne, gpuOne).
				Obj()
			Expect(k8sClient.Create(ctx, job)).To(Succeed())

			var gotWL kueue.Workload
			var createdCD nvv1beta1.ComputeDomain
			Eventually(func(g Gomega) {
				wlList := &kueue.WorkloadList{}
				g.Expect(k8sClient.List(
					ctx, wlList,
					client.InNamespace(ns.Name),
					client.MatchingLabels{jobUIDLabel: string(job.UID)},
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
			}).Should(Succeed())

			By("waiting for driver ResourceClaimTemplate creation, ComputeDomain activation, and Workload admission")
			Eventually(func(g Gomega) {
				gotRCT := &resourcev1.ResourceClaimTemplate{}
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(&createdCD), gotRCT)).To(Succeed())
				g.Expect(gotRCT.Labels).To(HaveKeyWithValue(constants.DriverComputeDomainLabel, string(createdCD.UID)))
				g.Expect(gotRCT.Labels).To(
					HaveKeyWithValue(constants.DriverComputeDomainTargetLabel, constants.DriverComputeDomainTargetWorkload),
				)

				gotCD := &nvv1beta1.ComputeDomain{}
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(&createdCD), gotCD)).To(Succeed())
				g.Expect(gotCD.Annotations).To(HaveKeyWithValue(constants.ActivatedAnnotation, Not(BeEmpty())))

				latestWL := &kueue.Workload{}
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(&gotWL), latestWL)).To(Succeed())
				g.Expect(apimeta.IsStatusConditionTrue(latestWL.Status.Conditions, kueue.WorkloadAdmitted)).To(BeTrue())
			}).Should(Succeed())

			By("deactivating the Workload so Kueue evicts it")
			Eventually(func(g Gomega) {
				current := &kueue.Workload{}
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(&gotWL), current)).To(Succeed())
				current.Spec.Active = new(false)
				g.Expect(k8sClient.Update(ctx, current)).To(Succeed())
			}).Should(Succeed())

			By("verifying CleanupReconciler deletes the ComputeDomain while the evicted Workload remains")
			Eventually(func(g Gomega) {
				latestWL := &kueue.Workload{}
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(&gotWL), latestWL)).To(Succeed())
				g.Expect(apimeta.IsStatusConditionTrue(latestWL.Status.Conditions, kueue.WorkloadEvicted)).To(BeTrue())

				gotCD := &nvv1beta1.ComputeDomain{}
				err := k8sClient.Get(ctx, client.ObjectKeyFromObject(&createdCD), gotCD)
				g.Expect(apierrors.IsNotFound(err)).To(BeTrue(),
					"expected ComputeDomain %s to be deleted after Workload eviction, got err=%v", createdCD.Name, err)
			}).Should(Succeed())
		})

		It("should keep duplicate managed AdmissionChecks Pending and emit a Warning for a Job", func(ctx SpecContext) {
			const (
				rfName  = kueue.ResourceFlavorReference("gb200-dup-e2e")
				acName1 = kueue.AdmissionCheckReference("compute-domain-dup-1-e2e")
				acName2 = kueue.AdmissionCheckReference("compute-domain-dup-2-e2e")
				cqName  = kueue.ClusterQueueReference("gb200-dup-cq-e2e")
				lqName  = "gb200-dup-lq-e2e"
				jobName = "dup-job-e2e"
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
						Resource(corev1.ResourceCPU, defaultQuotaAmount).
						Resource(corev1.ResourceMemory, defaultMemoryQuota).
						Resource(gpuResource, defaultQuotaAmount).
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
					client.MatchingLabels{jobUIDLabel: string(job.UID)},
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

	// TODO(https://github.com/kubernetes-sigs/kueue/issues/17753): Add a multi-node
	// JobSet TAS preemption + rapid re-admission spec once KueueDRADeviceFeasibility
	// supports multi-hop owner traversal (Pod -> Job -> JobSet). In Kueue v0.21.0,
	// preemption only releases DRA devices when Pods and the Workload share a direct
	// owner (such as batch/v1 Job), not through a child Job (see
	// https://kueue.sigs.k8s.io/docs/concepts/dynamic_resource_allocation/#limitations-of-the-check).
	Context("Multi-node ComputeDomain lifecycle", func() {
		It("should run a multi-node JobSet across one NVLink clique with Kueue TAS, DRA, and IMEX channel0",
			func(ctx SpecContext) {
				const (
					topoName         = kueue.TopologyReference("nvlink-clique-e2e")
					rfName           = kueue.ResourceFlavorReference("gb200-tas-e2e")
					acName           = kueue.AdmissionCheckReference("compute-domain-tas-e2e")
					cqName           = kueue.ClusterQueueReference("gb200-tas-cq-e2e")
					lqName           = "gb200-tas-lq-e2e"
					jsName           = "train-jobset-e2e"
					replicatedJobKey = "workers"
				)
				podResources := corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("100m"),
					corev1.ResourceMemory: resource.MustParse("64Mi"),
					gpuResource:           resource.MustParse("4"),
				}

				By("creating a two-level Kueue Topology, TAS ResourceFlavor, AdmissionCheck, and ClusterQueue")
				topo := utiltesting.MakeTopology(string(topoName)).
					Levels(gpuCliqueLabelKey, corev1.LabelHostname).
					Obj()
				Expect(k8sClient.Create(ctx, topo)).To(Succeed())
				DeferCleanup(func(ctx SpecContext) {
					utils.ExpectObjectToBeDeleted(ctx, k8sClient, topo, true)
				})

				rf := utiltesting.MakeResourceFlavor(string(rfName)).
					NodeLabel(mokkaWorkerLabelKey, mokkaWorkerLabelValue).
					TopologyName(topoName).
					Obj()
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
							Resource(corev1.ResourceCPU, "16").
							Resource(corev1.ResourceMemory, "16Gi").
							Resource(gpuResource, "16").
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

				ns := &corev1.Namespace{GenerateName: "compute-domain-e2e-tas-"}
				Expect(k8sClient.Create(ctx, ns)).To(Succeed())
				DeferCleanup(func(ctx SpecContext) {
					utils.ExpectObjectToBeDeleted(ctx, k8sClient, ns, true)
				})

				lq := utiltesting.MakeLocalQueue(lqName, ns.Name).ClusterQueue(cqName).Obj()
				Expect(k8sClient.Create(ctx, lq)).To(Succeed())

				By("waiting for AdmissionCheck and ClusterQueue to become Active")
				expectActiveQueueing(ctx, ac, cq)

				By("submitting a suspended 2-node JobSet requiring co-location within one NVLink clique")
				workersJobSpec := utiltesting.MakeJob("", "").
					Parallelism(2).
					Completions(2).
					PodAnnotation(kueue.PodSetRequiredTopologyAnnotation, gpuCliqueLabelKey).
					TerminationGracePeriod(1).
					Container(trainerContainerName, podResources, podResources).
					Image(workloadTestImage).
					Command("/bin/sh", "-c", sleepUntilTermScript).
					Obj().Spec
				js := utiltesting.MakeJobSet(jsName, ns.Name).
					Queue(lqName).
					Suspend(true).
					ReplicatedJob(replicatedJobKey, 1, workersJobSpec).
					Obj()
				Expect(k8sClient.Create(ctx, js)).To(Succeed())

				By("verifying TAS Workload admission, ComputeDomain activation, and JobSet unsuspension")
				var gotWL kueue.Workload
				var createdCD nvv1beta1.ComputeDomain
				Eventually(func(g Gomega) {
					wlList := &kueue.WorkloadList{}
					g.Expect(k8sClient.List(
						ctx, wlList,
						client.InNamespace(ns.Name),
						client.MatchingLabels{jobUIDLabel: string(js.UID)},
					)).To(Succeed())
					g.Expect(wlList.Items).To(HaveLen(1))
					gotWL = wlList.Items[0]
					g.Expect(apimeta.IsStatusConditionTrue(gotWL.Status.Conditions, kueue.WorkloadAdmitted)).To(BeTrue())
					g.Expect(gotWL.Status.Admission).NotTo(BeNil())
					g.Expect(gotWL.Status.Admission.PodSetAssignments).To(HaveLen(1))
					g.Expect(gotWL.Status.Admission.PodSetAssignments[0].TopologyAssignment).NotTo(BeNil())

					cdList := &nvv1beta1.ComputeDomainList{}
					g.Expect(k8sClient.List(
						ctx, cdList,
						client.InNamespace(ns.Name),
						client.MatchingLabels{constants.WorkloadUIDLabel: string(gotWL.UID)},
					)).To(Succeed())
					g.Expect(cdList.Items).To(HaveLen(1))
					createdCD = cdList.Items[0]
					g.Expect(createdCD.Annotations).To(HaveKeyWithValue(constants.ActivatedAnnotation, Not(BeEmpty())))

					gotJS := &jobset.JobSet{}
					g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(js), gotJS)).To(Succeed())
					g.Expect(gotJS.Spec.Suspend).NotTo(BeNil())
					g.Expect(*gotJS.Spec.Suspend).To(BeFalse())
					g.Expect(gotJS.Spec.ReplicatedJobs).To(HaveLen(1))
					podMeta := gotJS.Spec.ReplicatedJobs[0].Template.Spec.Template.ObjectMeta
					g.Expect(podMeta.Labels).To(HaveKeyWithValue(constants.PodComputeDomainLabel, createdCD.Name))
					g.Expect(podMeta.Annotations).To(HaveKeyWithValue(constants.PodContainersAnnotation, trainerContainerName))
				}).Should(Succeed())

				By("verifying both JobSet Pods run on two workers in the same clique with a Ready IMEX ComputeDomain")
				var podNames []string
				var scheduledNodes []string
				Eventually(func(g Gomega) {
					podList := &corev1.PodList{}
					g.Expect(k8sClient.List(
						ctx, podList,
						client.InNamespace(ns.Name),
						client.MatchingLabels{jobset.JobSetNameKey: js.Name},
					)).To(Succeed())
					g.Expect(podList.Items).To(HaveLen(2))

					names := make([]string, 0, 2)
					nodesSet := sets.New[string]()
					cliques := sets.New[string]()
					for i := range podList.Items {
						pod := &podList.Items[i]
						g.Expect(pod.Status.Phase).To(Equal(corev1.PodRunning))
						g.Expect(pod.Spec.NodeName).NotTo(BeEmpty())
						g.Expect(pod.Spec.ResourceClaims).To(ContainElement(corev1.PodResourceClaim{
							Name:                      constants.PodResourceClaimName,
							ResourceClaimTemplateName: new(createdCD.Name),
						}))
						g.Expect(pod.Spec.Containers).To(HaveLen(1))
						g.Expect(pod.Spec.Containers[0].Resources.Claims).To(ContainElement(
							corev1.ResourceClaim{Name: constants.PodResourceClaimName},
						))

						node := &corev1.Node{}
						g.Expect(k8sClient.Get(ctx, client.ObjectKey{Name: pod.Spec.NodeName}, node)).To(Succeed())
						g.Expect(node.Labels).To(HaveKeyWithValue(gpuCliqueLabelKey, Not(BeEmpty())))
						g.Expect(node.Labels).To(HaveKeyWithValue(constants.DriverComputeDomainLabel, string(createdCD.UID)))

						names = append(names, pod.Name)
						nodesSet.Insert(pod.Spec.NodeName)
						cliques.Insert(node.Labels[gpuCliqueLabelKey])
					}
					g.Expect(nodesSet).To(HaveLen(2), "expected Pods to spread across 2 worker nodes")
					g.Expect(cliques).To(HaveLen(1), "expected both workers to share one NVLink clique")
					targetClique := cliques.UnsortedList()[0]

					gotCD := &nvv1beta1.ComputeDomain{}
					g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(&createdCD), gotCD)).To(Succeed())
					g.Expect(gotCD.Status.Status).To(Equal(nvv1beta1.ComputeDomainStatusReady))
					g.Expect(gotCD.Status.Nodes).To(HaveLen(2))
					cdNodes := make([]string, 0, len(gotCD.Status.Nodes))
					for _, cdNode := range gotCD.Status.Nodes {
						g.Expect(cdNode.Status).To(Equal(nvv1beta1.ComputeDomainStatusReady))
						g.Expect(cdNode.CliqueID).To(Equal(targetClique))
						cdNodes = append(cdNodes, cdNode.Name)
					}
					g.Expect(cdNodes).To(ConsistOf(nodesSet.UnsortedList()))

					dsList := &appsv1.DaemonSetList{}
					g.Expect(k8sClient.List(
						ctx, dsList,
						client.InNamespace(draDriverNamespace),
						client.MatchingLabels{constants.DriverComputeDomainLabel: string(createdCD.UID)},
					)).To(Succeed())
					g.Expect(dsList.Items).To(HaveLen(1))
					g.Expect(dsList.Items[0].Status.DesiredNumberScheduled).To(Equal(int32(2)))
					g.Expect(dsList.Items[0].Status.NumberReady).To(Equal(int32(2)))

					podNames = names
					scheduledNodes = nodesSet.UnsortedList()
				}).Should(Succeed())

				By("verifying both running Pods see only channel0 under /dev/nvidia-caps-imex-channels")
				expectIMEXChannelZero(ctx, ns.Name, podNames...)

				By("deleting the JobSet and verifying clean ComputeDomain, IMEX DaemonSet, and node-label teardown")
				Expect(client.IgnoreNotFound(
					k8sClient.Delete(ctx, js, client.PropagationPolicy(metav1.DeletePropagationBackground)),
				)).To(Succeed())
				utils.ExpectObjectToBeDeleted(ctx, k8sClient, js, false)
				expectComputeDomainTornDown(ctx, &createdCD, scheduledNodes...)
			})

		It("should recover from an orphan ComputeDomain and preserve unmanaged ones", func(ctx SpecContext) {
			const (
				danglingCDUID = "00000000-0000-0000-0000-00000000dead"
				rfName        = kueue.ResourceFlavorReference("gb200-orphan-e2e")
				acName        = kueue.AdmissionCheckReference("compute-domain-orphan-e2e")
				cqName        = kueue.ClusterQueueReference("gb200-orphan-cq-e2e")
				lqName        = "gb200-orphan-lq-e2e"
				jobName       = "recover-job-e2e"
			)
			podResources := corev1.ResourceList{
				corev1.ResourceCPU:    resource.MustParse("100m"),
				corev1.ResourceMemory: resource.MustParse("64Mi"),
				gpuResource:           resource.MustParse("1"),
			}

			By("selecting a simulated GPU worker node for fault injection")
			gpuNodes := &corev1.NodeList{}
			Expect(k8sClient.List(ctx, gpuNodes,
				client.MatchingLabels{mokkaWorkerLabelKey: mokkaWorkerLabelValue},
			)).To(Succeed())
			Expect(gpuNodes.Items).NotTo(BeEmpty())
			targetNodeName := gpuNodes.Items[0].Name

			var orphanUID string
			DeferCleanup(func(ctx SpecContext) {
				Eventually(func(g Gomega) {
					node := &corev1.Node{}
					g.Expect(k8sClient.Get(ctx, client.ObjectKey{Name: targetNodeName}, node)).To(Succeed())
					val, exists := node.Labels[constants.DriverComputeDomainLabel]
					if !exists || ((orphanUID == "" || val != orphanUID) && val != danglingCDUID) {
						return
					}
					patch := client.MergeFrom(node.DeepCopy())
					delete(node.Labels, constants.DriverComputeDomainLabel)
					g.Expect(k8sClient.Patch(ctx, node, patch)).To(Succeed())
				}).Should(Succeed())
			})

			By("creating Kueue queueing resources pinned to the target worker node")
			rf := utiltesting.MakeResourceFlavor(string(rfName)).
				NodeLabel(corev1.LabelHostname, targetNodeName).
				Obj()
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
						Resource(corev1.ResourceCPU, "4").
						Resource(corev1.ResourceMemory, "4Gi").
						Resource(gpuResource, "4").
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

			ns := &corev1.Namespace{GenerateName: "compute-domain-e2e-orphan-"}
			Expect(k8sClient.Create(ctx, ns)).To(Succeed())
			DeferCleanup(func(ctx SpecContext) {
				utils.ExpectObjectToBeDeleted(ctx, k8sClient, ns, true)
			})

			By("creating an unmanaged ComputeDomain that must remain untouched by orphan cleanup")
			unmanagedCD := utiltesting.MakeComputeDomain("unmanaged-cd-e2e", ns.Name).Obj()
			Expect(k8sClient.Create(ctx, unmanagedCD)).To(Succeed())
			DeferCleanup(func(ctx SpecContext) {
				Expect(client.IgnoreNotFound(k8sClient.Delete(ctx, unmanagedCD))).To(Succeed())
				expectComputeDomainTornDown(ctx, unmanagedCD)
			})

			By("creating an orphan candidate ComputeDomain so the DRA driver attaches its finalizer, RCT, and IMEX DaemonSet")
			orphanCD := utiltesting.MakeComputeDomain("orphan-cd-e2e", ns.Name).Obj()
			Expect(k8sClient.Create(ctx, orphanCD)).To(Succeed())
			orphanUID = string(orphanCD.UID)

			Eventually(func(g Gomega) {
				for _, cd := range []*nvv1beta1.ComputeDomain{unmanagedCD, orphanCD} {
					gotCD := &nvv1beta1.ComputeDomain{}
					g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(cd), gotCD)).To(Succeed())
					g.Expect(gotCD.Finalizers).To(ContainElement(constants.DriverComputeDomainLabel))

					gotRCT := &resourcev1.ResourceClaimTemplate{}
					g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(cd), gotRCT)).To(Succeed())

					dsList := &appsv1.DaemonSetList{}
					g.Expect(k8sClient.List(
						ctx, dsList,
						client.InNamespace(draDriverNamespace),
						client.MatchingLabels{constants.DriverComputeDomainLabel: string(cd.UID)},
					)).To(Succeed())
					g.Expect(dsList.Items).To(HaveLen(1))
				}
			}).WithContext(ctx).Should(Succeed())

			By("injecting a dangling ComputeDomain label on the worker node and marking the ComputeDomain as orphaned")
			Eventually(func(g Gomega) {
				node := &corev1.Node{}
				g.Expect(k8sClient.Get(ctx, client.ObjectKey{Name: targetNodeName}, node)).To(Succeed())
				patch := client.MergeFrom(node.DeepCopy())
				if node.Labels == nil {
					node.Labels = make(map[string]string, 1)
				}
				node.Labels[constants.DriverComputeDomainLabel] = orphanUID
				g.Expect(k8sClient.Patch(ctx, node, patch)).To(Succeed())
			}).Should(Succeed())

			Eventually(func(g Gomega) {
				current := &nvv1beta1.ComputeDomain{}
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(orphanCD), current)).To(Succeed())
				patch := client.MergeFrom(current.DeepCopy())
				if current.Labels == nil {
					current.Labels = make(map[string]string, 1)
				}
				current.Labels[constants.WorkloadUIDLabel] = "00000000-0000-0000-0000-000000000000"
				g.Expect(k8sClient.Patch(ctx, current, patch)).To(Succeed())
			}).Should(Succeed())

			By("verifying CleanupReconciler and the DRA driver remove the orphan CR, RCT, DaemonSet, and node label")
			expectComputeDomainTornDown(ctx, orphanCD, targetNodeName)

			By("verifying CleanupReconciler leaves the unmanaged ComputeDomain, its RCT, and its IMEX DaemonSet untouched")
			Consistently(func(g Gomega) {
				gotCD := &nvv1beta1.ComputeDomain{}
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(unmanagedCD), gotCD)).To(Succeed())
				g.Expect(gotCD.DeletionTimestamp).To(BeNil())
				g.Expect(gotCD.Labels).NotTo(HaveKey(constants.WorkloadUIDLabel))

				gotRCT := &resourcev1.ResourceClaimTemplate{}
				g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(unmanagedCD), gotRCT)).To(Succeed())
				g.Expect(gotRCT.DeletionTimestamp).To(BeNil())

				dsList := &appsv1.DaemonSetList{}
				g.Expect(k8sClient.List(
					ctx, dsList,
					client.InNamespace(draDriverNamespace),
					client.MatchingLabels{constants.DriverComputeDomainLabel: string(unmanagedCD.UID)},
				)).To(Succeed())
				g.Expect(dsList.Items).To(HaveLen(1))
				g.Expect(dsList.Items[0].DeletionTimestamp).To(BeNil())
			}, 5*time.Second, 500*time.Millisecond).WithContext(ctx).Should(Succeed())

			By("injecting a standalone dangling ComputeDomain node label with no ComputeDomain CR")
			Eventually(func(g Gomega) {
				node := &corev1.Node{}
				g.Expect(k8sClient.Get(ctx, client.ObjectKey{Name: targetNodeName}, node)).To(Succeed())
				patch := client.MergeFrom(node.DeepCopy())
				if node.Labels == nil {
					node.Labels = make(map[string]string, 1)
				}
				node.Labels[constants.DriverComputeDomainLabel] = danglingCDUID
				g.Expect(k8sClient.Patch(ctx, node, patch)).To(Succeed())
			}).Should(Succeed())

			By("creating the LocalQueue and waiting for AdmissionCheck and ClusterQueue to become Active")
			lq := utiltesting.MakeLocalQueue(lqName, ns.Name).ClusterQueue(cqName).Obj()
			Expect(k8sClient.Create(ctx, lq)).To(Succeed())
			expectActiveQueueing(ctx, ac, cq)

			By("submitting a GPU Job pinned to the affected node")
			job := utiltesting.MakeJob(jobName, ns.Name).
				Queue(lqName).
				Suspend(true).
				Parallelism(1).
				Completions(1).
				TerminationGracePeriod(1).
				Container(trainerContainerName, podResources, podResources).
				Image(workloadTestImage).
				Command("/bin/sh", "-c", sleepUntilTermScript).
				Obj()
			Expect(k8sClient.Create(ctx, job)).To(Succeed())

			By("verifying the recovery Job replaces the stale node label and runs with a Ready ComputeDomain")
			_, recoveredCD, recoveredPods := expectJobRunningWithComputeDomain(ctx, job, []string{targetNodeName})

			By("verifying the recovery Job Pod sees only channel0 under /dev/nvidia-caps-imex-channels")
			expectIMEXChannelZero(ctx, ns.Name, recoveredPods...)

			By("deleting the recovery Job and verifying final ComputeDomain and node-label teardown")
			Expect(client.IgnoreNotFound(
				k8sClient.Delete(ctx, job, client.PropagationPolicy(metav1.DeletePropagationBackground)),
			)).To(Succeed())
			utils.ExpectObjectToBeDeleted(ctx, k8sClient, job, false)
			expectComputeDomainTornDown(ctx, &recoveredCD, targetNodeName)
		})

		It("should isolate two concurrent JobSets across racks and tear down only the completed ComputeDomain",
			func(ctx SpecContext) {
				const (
					topoName         = kueue.TopologyReference("nvlink-two-rack-e2e")
					rfName           = kueue.ResourceFlavorReference("gb200-two-rack-e2e")
					acName           = kueue.AdmissionCheckReference("compute-domain-two-rack-e2e")
					cqName           = kueue.ClusterQueueReference("gb200-two-rack-cq-e2e")
					lqName           = "gb200-two-rack-lq-e2e"
					jsAName          = "rack-a-jobset-e2e"
					jsBName          = "rack-b-jobset-e2e"
					replicatedJobKey = "workers"
				)
				podResources := corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("100m"),
					corev1.ResourceMemory: resource.MustParse("64Mi"),
					gpuResource:           resource.MustParse("4"),
				}

				By("creating two-rack TAS queueing resources")
				topo := utiltesting.MakeTopology(string(topoName)).
					Levels(gpuCliqueLabelKey, corev1.LabelHostname).
					Obj()
				Expect(k8sClient.Create(ctx, topo)).To(Succeed())
				DeferCleanup(func(ctx SpecContext) {
					utils.ExpectObjectToBeDeleted(ctx, k8sClient, topo, true)
				})

				rf := utiltesting.MakeResourceFlavor(string(rfName)).
					NodeLabel(mokkaWorkerLabelKey, mokkaWorkerLabelValue).
					TopologyName(topoName).
					Obj()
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
							Resource(corev1.ResourceCPU, "16").
							Resource(corev1.ResourceMemory, "16Gi").
							Resource(gpuResource, "16").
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

				ns := &corev1.Namespace{GenerateName: "compute-domain-e2e-tworack-"}
				Expect(k8sClient.Create(ctx, ns)).To(Succeed())
				DeferCleanup(func(ctx SpecContext) {
					utils.ExpectObjectToBeDeleted(ctx, k8sClient, ns, true)
				})

				lq := utiltesting.MakeLocalQueue(lqName, ns.Name).ClusterQueue(cqName).Obj()
				Expect(k8sClient.Create(ctx, lq)).To(Succeed())

				By("waiting for AdmissionCheck and ClusterQueue to become Active")
				expectActiveQueueing(ctx, ac, cq)

				By("submitting two suspended 2-node x 4-GPU JobSets concurrently")
				workersJobSpec := utiltesting.MakeJob("", "").
					Parallelism(2).
					Completions(2).
					PodAnnotation(kueue.PodSetRequiredTopologyAnnotation, gpuCliqueLabelKey).
					TerminationGracePeriod(1).
					Container(trainerContainerName, podResources, podResources).
					Image(workloadTestImage).
					Command("/bin/sh", "-c", sleepUntilTermScript).
					Obj().Spec
				jsA := utiltesting.MakeJobSet(jsAName, ns.Name).
					Queue(lqName).
					Suspend(true).
					ReplicatedJob(replicatedJobKey, 1, workersJobSpec).
					Obj()
				jsB := utiltesting.MakeJobSet(jsBName, ns.Name).
					Queue(lqName).
					Suspend(true).
					ReplicatedJob(replicatedJobKey, 1, *workersJobSpec.DeepCopy()).
					Obj()
				Expect(k8sClient.Create(ctx, jsA)).To(Succeed())
				Expect(k8sClient.Create(ctx, jsB)).To(Succeed())

				jobSets := [2]*jobset.JobSet{jsA, jsB}
				var (
					wls     [2]kueue.Workload
					cds     [2]nvv1beta1.ComputeDomain
					cliques [2]string
					pods    [2][]string
					nodes   [2]sets.Set[string]
				)

				By("verifying Kueue admits both JobSets and creates distinct Ready ComputeDomains")
				Eventually(func(g Gomega) {
					for i, js := range jobSets {
						wlList := &kueue.WorkloadList{}
						g.Expect(k8sClient.List(
							ctx, wlList,
							client.InNamespace(ns.Name),
							client.MatchingLabels{jobUIDLabel: string(js.UID)},
						)).To(Succeed())
						g.Expect(wlList.Items).To(HaveLen(1))
						g.Expect(apimeta.IsStatusConditionTrue(
							wlList.Items[0].Status.Conditions, kueue.WorkloadAdmitted,
						)).To(BeTrue())
						wls[i] = wlList.Items[0]

						cdList := &nvv1beta1.ComputeDomainList{}
						g.Expect(k8sClient.List(
							ctx, cdList,
							client.InNamespace(ns.Name),
							client.MatchingLabels{constants.WorkloadUIDLabel: string(wls[i].UID)},
						)).To(Succeed())
						g.Expect(cdList.Items).To(HaveLen(1))
						g.Expect(cdList.Items[0].Status.Status).To(Equal(nvv1beta1.ComputeDomainStatusReady))
						g.Expect(cdList.Items[0].Status.Nodes).To(HaveLen(2))
						cds[i] = cdList.Items[0]
					}
					g.Expect(cds[0].UID).NotTo(Equal(cds[1].UID))
				}).WithContext(ctx).Should(Succeed())

				By("verifying both JobSets run on separate NVLink cliques with isolated node labels and IMEX DaemonSets")
				Eventually(func(g Gomega) {
					for i, js := range jobSets {
						podList := &corev1.PodList{}
						g.Expect(k8sClient.List(
							ctx, podList,
							client.InNamespace(ns.Name),
							client.MatchingLabels{jobset.JobSetNameKey: js.Name},
						)).To(Succeed())
						g.Expect(podList.Items).To(HaveLen(2))

						podNames := make([]string, 0, 2)
						nodesSet := sets.New[string]()
						cliqueSet := sets.New[string]()
						for j := range podList.Items {
							pod := &podList.Items[j]
							g.Expect(pod.Status.Phase).To(Equal(corev1.PodRunning))
							g.Expect(pod.Spec.NodeName).NotTo(BeEmpty())
							g.Expect(pod.Spec.ResourceClaims).To(ContainElement(corev1.PodResourceClaim{
								Name:                      constants.PodResourceClaimName,
								ResourceClaimTemplateName: new(cds[i].Name),
							}))
							node := &corev1.Node{}
							g.Expect(k8sClient.Get(ctx, client.ObjectKey{Name: pod.Spec.NodeName}, node)).To(Succeed())
							g.Expect(node.Labels).To(HaveKeyWithValue(gpuCliqueLabelKey, Not(BeEmpty())))
							g.Expect(node.Labels).To(HaveKeyWithValue(constants.DriverComputeDomainLabel, string(cds[i].UID)))
							podNames = append(podNames, pod.Name)
							nodesSet.Insert(pod.Spec.NodeName)
							cliqueSet.Insert(node.Labels[gpuCliqueLabelKey])
						}
						g.Expect(nodesSet).To(HaveLen(2))
						g.Expect(cliqueSet).To(HaveLen(1))
						targetClique := cliqueSet.UnsortedList()[0]

						gotCD := &nvv1beta1.ComputeDomain{}
						g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(&cds[i]), gotCD)).To(Succeed())
						g.Expect(gotCD.Status.Status).To(Equal(nvv1beta1.ComputeDomainStatusReady))
						g.Expect(gotCD.Status.Nodes).To(HaveLen(2))
						cdNodeNames := make([]string, 0, len(gotCD.Status.Nodes))
						for _, cdNode := range gotCD.Status.Nodes {
							g.Expect(cdNode.Status).To(Equal(nvv1beta1.ComputeDomainStatusReady))
							g.Expect(cdNode.CliqueID).To(Equal(targetClique))
							cdNodeNames = append(cdNodeNames, cdNode.Name)
						}
						g.Expect(cdNodeNames).To(ConsistOf(nodesSet.UnsortedList()))

						dsList := &appsv1.DaemonSetList{}
						g.Expect(k8sClient.List(
							ctx, dsList,
							client.InNamespace(draDriverNamespace),
							client.MatchingLabels{constants.DriverComputeDomainLabel: string(cds[i].UID)},
						)).To(Succeed())
						g.Expect(dsList.Items).To(HaveLen(1))
						g.Expect(dsList.Items[0].Status.DesiredNumberScheduled).To(Equal(int32(2)))
						g.Expect(dsList.Items[0].Status.NumberReady).To(Equal(int32(2)))

						cliques[i] = targetClique
						pods[i] = podNames
						nodes[i] = nodesSet
					}
					g.Expect(cliques[0]).NotTo(Equal(cliques[1]),
						"expected concurrent JobSets on distinct NVLink cliques")
					g.Expect(nodes[0].Intersection(nodes[1])).To(BeEmpty())
				}).WithContext(ctx).Should(Succeed())

				By("completing the first JobSet's Pods normally")
				for _, podName := range pods[0] {
					Eventually(func(g Gomega) {
						pod := &corev1.Pod{}
						g.Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: ns.Name, Name: podName}, pod)).To(Succeed())
						if pod.Status.Phase == corev1.PodSucceeded {
							return
						}
						if pod.Status.Phase == corev1.PodFailed {
							StopTrying(fmt.Sprintf("Pod %s entered terminal phase %s", podName, pod.Status.Phase)).Now()
						}
						cmd := exec.CommandContext(ctx, "kubectl", "exec", "-n", ns.Name, podName,
							"-c", trainerContainerName, "--", "kill", "-TERM", "1")
						out, execErr := utils.Run(cmd)
						g.Expect(k8sClient.Get(ctx, client.ObjectKey{Namespace: ns.Name, Name: podName}, pod)).To(Succeed())
						g.Expect(pod.Status.Phase).To(Equal(corev1.PodSucceeded),
							"expected Pod %s to succeed after SIGTERM (execErr=%v, out=%q)", podName, execErr, out)
					}, time.Minute, time.Second).WithContext(ctx).Should(Succeed())
				}

				By("verifying the completed JobSet's Workload reaches Finished=True")
				Eventually(func(g Gomega) {
					latestWLA := &kueue.Workload{}
					g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(&wls[0]), latestWLA)).To(Succeed())
					g.Expect(apimeta.IsStatusConditionTrue(latestWLA.Status.Conditions, kueue.WorkloadFinished)).To(BeTrue())
				}).WithContext(ctx).Should(Succeed())

				By("verifying the completed JobSet's ComputeDomain tears down cleanly")
				expectComputeDomainTornDown(ctx, &cds[0], nodes[0].UnsortedList()...)

				By("verifying the second rack's ComputeDomain, IMEX DaemonSet, Pods, and node labels stay Ready")
				Consistently(func(g Gomega) {
					gotCDB := &nvv1beta1.ComputeDomain{}
					g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(&cds[1]), gotCDB)).To(Succeed())
					g.Expect(gotCDB.DeletionTimestamp).To(BeNil())
					g.Expect(gotCDB.Status.Status).To(Equal(nvv1beta1.ComputeDomainStatusReady))
					g.Expect(gotCDB.Status.Nodes).To(HaveLen(2))
					for _, cdNode := range gotCDB.Status.Nodes {
						g.Expect(cdNode.Status).To(Equal(nvv1beta1.ComputeDomainStatusReady))
						g.Expect(cdNode.CliqueID).To(Equal(cliques[1]))
					}

					dsListB := &appsv1.DaemonSetList{}
					g.Expect(k8sClient.List(
						ctx, dsListB,
						client.InNamespace(draDriverNamespace),
						client.MatchingLabels{constants.DriverComputeDomainLabel: string(cds[1].UID)},
					)).To(Succeed())
					g.Expect(dsListB.Items).To(HaveLen(1))
					g.Expect(dsListB.Items[0].Status.NumberReady).To(Equal(int32(2)))

					podListB := &corev1.PodList{}
					g.Expect(k8sClient.List(
						ctx, podListB,
						client.InNamespace(ns.Name),
						client.MatchingLabels{jobset.JobSetNameKey: jsB.Name},
					)).To(Succeed())
					g.Expect(podListB.Items).To(HaveLen(2))
					for i := range podListB.Items {
						g.Expect(podListB.Items[i].Status.Phase).To(Equal(corev1.PodRunning))
					}

					for nodeName := range nodes[1] {
						node := &corev1.Node{}
						g.Expect(k8sClient.Get(ctx, client.ObjectKey{Name: nodeName}, node)).To(Succeed())
						g.Expect(node.Labels).To(HaveKeyWithValue(constants.DriverComputeDomainLabel, string(cds[1].UID)))
					}
				}, 5*time.Second, time.Second).WithContext(ctx).Should(Succeed())

				By("deleting the second JobSet and verifying clean final ComputeDomain teardown")
				Expect(client.IgnoreNotFound(
					k8sClient.Delete(ctx, jsB, client.PropagationPolicy(metav1.DeletePropagationBackground)),
				)).To(Succeed())
				utils.ExpectObjectToBeDeleted(ctx, k8sClient, jsB, false)
				expectComputeDomainTornDown(ctx, &cds[1], nodes[1].UnsortedList()...)
			})

		It("should preempt a low-priority multi-node Job, tear down its ComputeDomain, and re-admit it",
			func(ctx SpecContext) {
				const (
					lowPCName   = "compute-domain-low-e2e"
					highPCName  = "compute-domain-high-e2e"
					topoName    = kueue.TopologyReference("nvlink-preempt-e2e")
					rfName      = kueue.ResourceFlavorReference("gb200-preempt-e2e")
					acName      = kueue.AdmissionCheckReference("compute-domain-preempt-e2e")
					cqName      = kueue.ClusterQueueReference("gb200-preempt-cq-e2e")
					lqName      = "gb200-preempt-lq-e2e"
					lowJobName  = "low-prio-job-e2e"
					highJobName = "high-prio-job-e2e"
				)
				podResources := corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("100m"),
					corev1.ResourceMemory: resource.MustParse("64Mi"),
					gpuResource:           resource.MustParse("4"),
				}

				By("selecting one two-node NVLink clique to force preemption on the same physical GPUs")
				gpuNodes := &corev1.NodeList{}
				Expect(k8sClient.List(ctx, gpuNodes,
					client.MatchingLabels{mokkaWorkerLabelKey: mokkaWorkerLabelValue},
				)).To(Succeed())
				Expect(gpuNodes.Items).NotTo(BeEmpty())
				targetClique := gpuNodes.Items[0].Labels[gpuCliqueLabelKey]
				Expect(targetClique).NotTo(BeEmpty())
				var cliqueNodes []string
				for i := range gpuNodes.Items {
					if gpuNodes.Items[i].Labels[gpuCliqueLabelKey] == targetClique {
						cliqueNodes = append(cliqueNodes, gpuNodes.Items[i].Name)
					}
				}
				Expect(cliqueNodes).To(HaveLen(2))

				By("creating PriorityClasses and single-rack TAS queueing resources with preemption enabled")
				lowPC := &schedulingv1.PriorityClass{
					Name:  lowPCName,
					Value: 100,
				}
				Expect(k8sClient.Create(ctx, lowPC)).To(Succeed())
				DeferCleanup(func(ctx SpecContext) {
					utils.ExpectObjectToBeDeleted(ctx, k8sClient, lowPC, true)
				})

				highPC := &schedulingv1.PriorityClass{
					Name:  highPCName,
					Value: 1000,
				}
				Expect(k8sClient.Create(ctx, highPC)).To(Succeed())
				DeferCleanup(func(ctx SpecContext) {
					utils.ExpectObjectToBeDeleted(ctx, k8sClient, highPC, true)
				})

				topo := utiltesting.MakeTopology(string(topoName)).
					Levels(gpuCliqueLabelKey, corev1.LabelHostname).
					Obj()
				Expect(k8sClient.Create(ctx, topo)).To(Succeed())
				DeferCleanup(func(ctx SpecContext) {
					utils.ExpectObjectToBeDeleted(ctx, k8sClient, topo, true)
				})

				rf := utiltesting.MakeResourceFlavor(string(rfName)).
					NodeLabel(mokkaWorkerLabelKey, mokkaWorkerLabelValue).
					NodeLabel(gpuCliqueLabelKey, targetClique).
					TopologyName(topoName).
					Obj()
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
					Preemption(kueue.ClusterQueuePreemption{
						WithinClusterQueue: kueue.PreemptionPolicyLowerPriority,
					}).
					Obj()
				Expect(k8sClient.Create(ctx, cq)).To(Succeed())
				DeferCleanup(func(ctx SpecContext) {
					utils.ExpectObjectToBeDeleted(ctx, k8sClient, cq, true)
				})

				ns := &corev1.Namespace{GenerateName: "compute-domain-e2e-preempt-"}
				Expect(k8sClient.Create(ctx, ns)).To(Succeed())
				DeferCleanup(func(ctx SpecContext) {
					utils.ExpectObjectToBeDeleted(ctx, k8sClient, ns, true)
				})

				lq := utiltesting.MakeLocalQueue(lqName, ns.Name).ClusterQueue(cqName).Obj()
				Expect(k8sClient.Create(ctx, lq)).To(Succeed())

				By("waiting for AdmissionCheck and ClusterQueue to become Active")
				expectActiveQueueing(ctx, ac, cq)

				By("submitting a low-priority 2-node x 4-GPU Job")
				lowJob := utiltesting.MakeJob(lowJobName, ns.Name).
					Queue(lqName).
					Suspend(true).
					Parallelism(2).
					Completions(2).
					PriorityClass(lowPCName).
					PodAnnotation(kueue.PodSetRequiredTopologyAnnotation, gpuCliqueLabelKey).
					TerminationGracePeriod(1).
					Container(trainerContainerName, podResources, podResources).
					Image(workloadTestImage).
					Command("/bin/sh", "-c", sleepUntilPreemptScript).
					Obj()
				Expect(k8sClient.Create(ctx, lowJob)).To(Succeed())

				By("verifying the low-priority Job runs on the clique with a Ready ComputeDomain")
				lowWL, lowCD, _ := expectJobRunningWithComputeDomain(ctx, lowJob, cliqueNodes)

				By("submitting a high-priority 2-node x 4-GPU Job to preempt the low-priority Job")
				highJob := utiltesting.MakeJob(highJobName, ns.Name).
					Queue(lqName).
					Suspend(true).
					Parallelism(2).
					Completions(2).
					PriorityClass(highPCName).
					PodAnnotation(kueue.PodSetRequiredTopologyAnnotation, gpuCliqueLabelKey).
					TerminationGracePeriod(1).
					Container(trainerContainerName, podResources, podResources).
					Image(workloadTestImage).
					Command("/bin/sh", "-c", sleepUntilTermScript).
					Obj()
				Expect(k8sClient.Create(ctx, highJob)).To(Succeed())

				By("verifying Kueue evicts the low-priority Workload due to preemption")
				Eventually(func(g Gomega) {
					latestLowWL := &kueue.Workload{}
					g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(&lowWL), latestLowWL)).To(Succeed())
					evictedCond := apimeta.FindStatusCondition(latestLowWL.Status.Conditions, kueue.WorkloadEvicted)
					g.Expect(evictedCond).NotTo(BeNil())
					g.Expect(evictedCond.Status).To(Equal(metav1.ConditionTrue))
					g.Expect(evictedCond.Reason).To(Equal(kueue.WorkloadEvictedByPreemption))
					g.Expect(apimeta.IsStatusConditionTrue(latestLowWL.Status.Conditions, kueue.WorkloadAdmitted)).To(BeFalse())
				}).WithContext(ctx).Should(Succeed())

				By("verifying the evicted low-priority ComputeDomain tears down cleanly")
				expectComputeDomainTornDown(ctx, &lowCD)

				By("verifying the high-priority Job runs on the same rack with a fresh Ready ComputeDomain")
				_, highCD, highPodNames := expectJobRunningWithComputeDomain(ctx, highJob, cliqueNodes)
				Expect(highCD.UID).NotTo(Equal(lowCD.UID))

				By("verifying both high-priority Job Pods see only channel0 under /dev/nvidia-caps-imex-channels")
				expectIMEXChannelZero(ctx, ns.Name, highPodNames...)

				By("deleting the high-priority Job and verifying its ComputeDomain tears down cleanly")
				Expect(client.IgnoreNotFound(
					k8sClient.Delete(ctx, highJob, client.PropagationPolicy(metav1.DeletePropagationBackground)),
				)).To(Succeed())
				utils.ExpectObjectToBeDeleted(ctx, k8sClient, highJob, false)
				expectComputeDomainTornDown(ctx, &highCD)

				By("verifying the low-priority Job re-admits on the same rack with a fresh Ready ComputeDomain")
				_, reAdmittedCD, reAdmittedPods := expectJobRunningWithComputeDomain(ctx, lowJob, cliqueNodes)
				Expect(reAdmittedCD.UID).NotTo(Equal(lowCD.UID))
				Expect(reAdmittedCD.UID).NotTo(Equal(highCD.UID))

				By("verifying both re-admitted low-priority Job Pods see only channel0 under /dev/nvidia-caps-imex-channels")
				expectIMEXChannelZero(ctx, ns.Name, reAdmittedPods...)

				By("deleting the re-admitted low-priority Job and verifying final ComputeDomain teardown")
				Expect(client.IgnoreNotFound(
					k8sClient.Delete(ctx, lowJob, client.PropagationPolicy(metav1.DeletePropagationBackground)),
				)).To(Succeed())
				utils.ExpectObjectToBeDeleted(ctx, k8sClient, lowJob, false)
				expectComputeDomainTornDown(ctx, &reAdmittedCD, cliqueNodes...)
			})
	})
})

// expectActiveQueueing waits until both the AdmissionCheck and ClusterQueue report Active=True.
func expectActiveQueueing(ctx context.Context, ac *kueue.AdmissionCheck, cq *kueue.ClusterQueue) {
	GinkgoHelper()
	Eventually(func(g Gomega) {
		gotAC := &kueue.AdmissionCheck{}
		g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(ac), gotAC)).To(Succeed())
		g.Expect(apimeta.IsStatusConditionTrue(gotAC.Status.Conditions, kueue.AdmissionCheckActive)).To(BeTrue())

		gotCQ := &kueue.ClusterQueue{}
		g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(cq), gotCQ)).To(Succeed())
		g.Expect(apimeta.IsStatusConditionTrue(gotCQ.Status.Conditions, kueue.ClusterQueueActive)).To(BeTrue())
	}).WithContext(ctx).Should(Succeed())
}

// expectJobRunningWithComputeDomain waits until job's Workload is admitted, its ComputeDomain and IMEX
// DaemonSet are Ready on expectedNodes, and one active Running Pod per node carries the ComputeDomain claim.
func expectJobRunningWithComputeDomain(
	ctx context.Context,
	job *batchv1.Job,
	expectedNodes []string,
) (kueue.Workload, nvv1beta1.ComputeDomain, []string) {
	GinkgoHelper()
	Expect(job).NotTo(BeNil())
	Expect(job.UID).NotTo(BeEmpty())
	Expect(expectedNodes).NotTo(BeEmpty())

	var (
		gotWL        kueue.Workload
		gotCD        nvv1beta1.ComputeDomain
		runningNames []string
	)
	Eventually(func(g Gomega) {
		wlList := &kueue.WorkloadList{}
		g.Expect(k8sClient.List(
			ctx, wlList,
			client.InNamespace(job.Namespace),
			client.MatchingLabels{jobUIDLabel: string(job.UID)},
		)).To(Succeed())
		g.Expect(wlList.Items).To(HaveLen(1))
		wl := wlList.Items[0]
		g.Expect(apimeta.IsStatusConditionTrue(wl.Status.Conditions, kueue.WorkloadAdmitted)).To(BeTrue())

		cdList := &nvv1beta1.ComputeDomainList{}
		g.Expect(k8sClient.List(
			ctx, cdList,
			client.InNamespace(job.Namespace),
			client.MatchingLabels{constants.WorkloadUIDLabel: string(wl.UID)},
		)).To(Succeed())
		g.Expect(cdList.Items).To(HaveLen(1))
		cd := cdList.Items[0]
		g.Expect(cd.Status.Status).To(Equal(nvv1beta1.ComputeDomainStatusReady))
		g.Expect(cd.Status.Nodes).To(HaveLen(len(expectedNodes)))
		cdNodeNames := make([]string, 0, len(cd.Status.Nodes))
		for _, cdNode := range cd.Status.Nodes {
			g.Expect(cdNode.Status).To(Equal(nvv1beta1.ComputeDomainStatusReady))
			cdNodeNames = append(cdNodeNames, cdNode.Name)
		}
		g.Expect(cdNodeNames).To(ConsistOf(expectedNodes))

		podList := &corev1.PodList{}
		g.Expect(k8sClient.List(
			ctx, podList,
			client.InNamespace(job.Namespace),
			client.MatchingLabels{jobNameLabel: job.Name},
		)).To(Succeed())
		var activePods []string
		scheduledNodes := sets.New[string]()
		for i := range podList.Items {
			pod := &podList.Items[i]
			if pod.Status.Phase != corev1.PodRunning || pod.DeletionTimestamp != nil {
				continue
			}
			g.Expect(pod.Spec.NodeName).NotTo(BeEmpty())
			g.Expect(pod.Spec.ResourceClaims).To(ContainElement(corev1.PodResourceClaim{
				Name:                      constants.PodResourceClaimName,
				ResourceClaimTemplateName: new(cd.Name),
			}))
			node := &corev1.Node{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKey{Name: pod.Spec.NodeName}, node)).To(Succeed())
			g.Expect(node.Labels).To(HaveKeyWithValue(constants.DriverComputeDomainLabel, string(cd.UID)))
			activePods = append(activePods, pod.Name)
			scheduledNodes.Insert(pod.Spec.NodeName)
		}
		g.Expect(activePods).To(HaveLen(len(expectedNodes)))
		g.Expect(scheduledNodes.UnsortedList()).To(ConsistOf(expectedNodes))

		dsList := &appsv1.DaemonSetList{}
		g.Expect(k8sClient.List(
			ctx, dsList,
			client.InNamespace(draDriverNamespace),
			client.MatchingLabels{constants.DriverComputeDomainLabel: string(cd.UID)},
		)).To(Succeed())
		g.Expect(dsList.Items).To(HaveLen(1))
		g.Expect(dsList.Items[0].Status.DesiredNumberScheduled).To(Equal(int32(len(expectedNodes))))
		g.Expect(dsList.Items[0].Status.NumberReady).To(Equal(int32(len(expectedNodes))))

		gotWL = wl
		gotCD = cd
		runningNames = activePods
	}).WithContext(ctx).Should(Succeed())

	return gotWL, gotCD, runningNames
}

// expectIMEXChannelZero verifies each Pod's trainer container exposes only channel0 under imexChannelDir.
func expectIMEXChannelZero(ctx context.Context, nsName string, podNames ...string) {
	GinkgoHelper()
	Expect(podNames).NotTo(BeEmpty())
	for _, podName := range podNames {
		Eventually(func(g Gomega) {
			cmd := exec.CommandContext(ctx, "kubectl", "exec", "-n", nsName, podName,
				"-c", trainerContainerName, "--", "ls", imexChannelDir)
			out, err := utils.Run(cmd)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(strings.Fields(out)).To(Equal([]string{imexChannelZero}))
		}, time.Minute, 2*time.Second).WithContext(ctx).Should(Succeed())
	}
}

// expectComputeDomainTornDown waits until the ComputeDomain, its driver-managed ResourceClaimTemplate,
// its IMEX DaemonSet, and the ComputeDomain label on every node in nodeNames are removed.
func expectComputeDomainTornDown(ctx context.Context, cd *nvv1beta1.ComputeDomain, nodeNames ...string) {
	GinkgoHelper()
	Expect(cd).NotTo(BeNil())
	Expect(cd.UID).NotTo(BeEmpty())

	cdKey := client.ObjectKeyFromObject(cd)
	rctKey := cdKey
	if cd.Spec.Channel != nil && cd.Spec.Channel.ResourceClaimTemplate.Name != "" {
		rctKey.Name = cd.Spec.Channel.ResourceClaimTemplate.Name
	}
	cdUID := string(cd.UID)

	Eventually(func(g Gomega) {
		err := k8sClient.Get(ctx, cdKey, &nvv1beta1.ComputeDomain{})
		g.Expect(apierrors.IsNotFound(err)).To(BeTrue(),
			"expected ComputeDomain %s deletion, got: %v", cdKey, err)

		err = k8sClient.Get(ctx, rctKey, &resourcev1.ResourceClaimTemplate{})
		g.Expect(apierrors.IsNotFound(err)).To(BeTrue(),
			"expected ResourceClaimTemplate %s deletion, got: %v", rctKey, err)

		dsList := &appsv1.DaemonSetList{}
		g.Expect(k8sClient.List(
			ctx, dsList,
			client.InNamespace(draDriverNamespace),
			client.MatchingLabels{constants.DriverComputeDomainLabel: cdUID},
		)).To(Succeed())
		g.Expect(dsList.Items).To(BeEmpty())

		for _, nodeName := range nodeNames {
			node := &corev1.Node{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKey{Name: nodeName}, node)).To(Succeed())
			g.Expect(node.Labels).NotTo(HaveKey(constants.DriverComputeDomainLabel))
		}
	}).WithContext(ctx).Should(Succeed())
}

func getControllerPod(ctx context.Context) (*corev1.Pod, error) {
	pods := &corev1.PodList{}
	if err := k8sClient.List(
		ctx,
		pods,
		client.InNamespace(namespace),
		client.MatchingLabels{"control-plane": "controller-manager"},
	); err != nil {
		return nil, fmt.Errorf("listing controller-manager pods: %w", err)
	}
	var matching []*corev1.Pod
	var names []string
	for i := range pods.Items {
		pod := &pods.Items[i]
		if pod.DeletionTimestamp.IsZero() {
			matching = append(matching, pod)
			names = append(names, pod.Name)
		}
	}
	if len(matching) != 1 {
		return nil, fmt.Errorf("expected 1 running controller-manager pod, found %d: %v", len(matching), names)
	}
	return matching[0], nil
}

// serviceAccountToken requests a bound token for the controller ServiceAccount via the TokenRequest API.
func serviceAccountToken(ctx context.Context) string {
	var token string
	Eventually(func(g Gomega) {
		tr, err := k8sClientset.CoreV1().ServiceAccounts(namespace).CreateToken(
			ctx,
			serviceAccountName,
			&authenticationv1.TokenRequest{},
			metav1.CreateOptions{},
		)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(tr.Status.Token).NotTo(BeEmpty())
		token = tr.Status.Token
	}).WithContext(ctx).Should(Succeed())

	return token
}

// scrapeMetrics reads the metrics endpoint from the curl-metrics Pod with token and returns the response.
// Callers poll it from Eventually, so curl has a time limit and fails on an HTTP error status.
func scrapeMetrics(token string) (string, error) {
	cmd := exec.Command("kubectl", "exec", "curl-metrics", "-n", namespace, "--",
		"curl", "-sS", "--fail", "--connect-timeout", "5", "--max-time", "15", "-k",
		"-H", "Authorization: Bearer "+token,
		fmt.Sprintf("https://%s.%s.svc.cluster.local:8443/metrics", metricsServiceName, namespace))
	return utils.Run(cmd)
}
