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
	"os"
	"os/exec"
	"slices"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	admissionv1 "k8s.io/api/admissionregistration/v1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	resourcev1 "k8s.io/api/resource/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/client-go/kubernetes"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	nvv1beta1 "sigs.k8s.io/dra-driver-nvidia-gpu/api/nvidia.com/resource/v1beta1"
	jobset "sigs.k8s.io/jobset/api/jobset/v1alpha2"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/test/utils"
)

const (
	mokkaNamespace                    = "mokka"
	mokkaDaemonSetName                = "nvml-mock"
	draDriverNamespace                = "nvidia-dra-driver-gpu"
	draControllerDeploymentName       = "dra-driver-nvidia-gpu-controller"
	draKubeletPluginDaemonSetName     = "dra-driver-nvidia-gpu-kubelet-plugin"
	jobSetNamespace                   = "jobset-system"
	jobSetDeploymentName              = "jobset-controller-manager"
	jobSetWebhookServiceName          = "jobset-webhook-service"
	jobSetMutatingWebhookConfigName   = "jobset-mutating-webhook-configuration"
	jobSetValidatingWebhookConfigName = "jobset-validating-webhook-configuration"
	kueueNamespace                    = "kueue-system"
	kueueDeploymentName               = "kueue-controller-manager"
	kueueWebhookServiceName           = "kueue-webhook-service"
	mokkaWorkerLabelKey               = "mokka.nvidia.com/type"
	mokkaWorkerLabelValue             = "sgpu"
	gpuCliqueLabelKey                 = "nvidia.com/gpu.clique"
)

var (
	// managerImage is the manager image to be built and loaded for testing.
	managerImage = "example.com/kueue-compute-domain:v0.0.1"
	// k8sClient is a direct controller-runtime client connected to the e2e cluster.
	k8sClient client.Client
	// k8sClientset is a typed client-go Interface used for subresource requests such as TokenRequest.
	k8sClientset kubernetes.Interface
)

// TestE2E runs the e2e test suite to validate the solution in an isolated environment.
// The default setup requires Kind, Mokka, NVIDIA DRA driver, JobSet, and Kueue.
//
// To enable kubectl kuberc (use custom kubectl configurations), set: KUBECTL_KUBERC=true
// By default, kuberc is disabled to ensure consistent test behavior across different environments.
func TestE2E(t *testing.T) {
	RegisterFailHandler(Fail)
	_, _ = fmt.Fprintf(GinkgoWriter, "Starting kueue-compute-domain e2e test suite\n")
	RunSpecs(t, "e2e suite")
}

var _ = BeforeSuite(func(ctx SpecContext) {
	configureKubectlKubeRC()
	initK8sClient()
	verifyClusterPrerequisites(ctx)
	waitForDRADriverAvailability(ctx)
	waitForJobSetAvailability(ctx)
	waitForKueueAvailability(ctx)

	By("building the manager image")
	cmd := exec.Command("make", "docker-build", fmt.Sprintf("IMG=%s", managerImage))
	_, err := utils.Run(cmd)
	ExpectWithOffset(1, err).NotTo(HaveOccurred(), "Failed to build the manager image")

	// TODO(user): If you want to change the e2e test vendor from Kind,
	// ensure the image is built and available, then remove the following block.
	By("loading the manager image on Kind")
	err = utils.LoadImageToKindClusterWithName(managerImage)
	ExpectWithOffset(1, err).NotTo(HaveOccurred(), "Failed to load the manager image into Kind")
})

// Disable kubectl kuberc by default for test isolation.
// This prevents local kubectl configurations from affecting test behavior.
// To enable kuberc, set: KUBECTL_KUBERC=true
func configureKubectlKubeRC() {
	if os.Getenv("KUBECTL_KUBERC") != "true" {
		By("disabling kubectl kuberc for test isolation")
		err := os.Setenv("KUBECTL_KUBERC", "false")
		ExpectWithOffset(1, err).NotTo(HaveOccurred(), "Failed to disable kubectl kuberc")
		_, _ = fmt.Fprintf(GinkgoWriter,
			"kubectl kuberc disabled for consistent test behavior (override with KUBECTL_KUBERC=true)\n")
	} else {
		_, _ = fmt.Fprintf(GinkgoWriter, "kubectl kuberc enabled (KUBECTL_KUBERC=true)\n")
	}
}

// verifyClusterPrerequisites checks that Mokka, NVIDIA DRA driver, ComputeDomain CRD,
// JobSet, and Kueue are installed in the target cluster (installed by `make setup-test-e2e`).
func verifyClusterPrerequisites(ctx context.Context) {
	By("checking that Mokka is installed")
	err := k8sClient.Get(ctx, types.NamespacedName{
		Namespace: mokkaNamespace,
		Name:      mokkaDaemonSetName,
	}, &appsv1.DaemonSet{})
	ExpectWithOffset(1, apierrors.IsNotFound(err)).To(BeFalse(),
		"Mokka is not installed in the cluster; run 'make install-mokka' or 'make setup-test-e2e'")
	ExpectWithOffset(1, err).NotTo(HaveOccurred(), "Failed to check for Mokka")

	By("checking that the NVIDIA DRA driver is installed")
	err = k8sClient.Get(ctx, types.NamespacedName{
		Namespace: draDriverNamespace,
		Name:      draControllerDeploymentName,
	}, &appsv1.Deployment{})
	ExpectWithOffset(1, apierrors.IsNotFound(err)).To(BeFalse(),
		"NVIDIA DRA driver is not installed in the cluster; run 'make install-dra-driver' or 'make setup-test-e2e'")
	ExpectWithOffset(1, err).NotTo(HaveOccurred(), "Failed to check for NVIDIA DRA driver")

	By("checking that the ComputeDomain CRD is installed")
	cdCRDInstalled, err := utils.IsComputeDomainCRDInstalled()
	ExpectWithOffset(1, err).NotTo(HaveOccurred(), "Failed to check for ComputeDomain CRD")
	ExpectWithOffset(1, cdCRDInstalled).To(BeTrue(),
		"ComputeDomain CRD is not installed in the cluster; run 'make install-compute-domain-crd' or 'make setup-test-e2e'")

	By("checking that JobSet is installed")
	err = k8sClient.Get(ctx, types.NamespacedName{
		Namespace: jobSetNamespace,
		Name:      jobSetDeploymentName,
	}, &appsv1.Deployment{})
	ExpectWithOffset(1, apierrors.IsNotFound(err)).To(BeFalse(),
		"JobSet is not installed in the cluster; run 'make install-jobset' or 'make setup-test-e2e'")
	ExpectWithOffset(1, err).NotTo(HaveOccurred(), "Failed to check for JobSet")

	By("checking that Kueue is installed")
	kueueInstalled, err := utils.IsKueueInstalled()
	ExpectWithOffset(1, err).NotTo(HaveOccurred(), "Failed to check for Kueue")
	ExpectWithOffset(1, kueueInstalled).To(BeTrue(),
		"Kueue is not installed in the cluster; run 'make install-kueue' or 'make setup-test-e2e'")
}

func initK8sClient() {
	By("initializing Kubernetes client for the e2e cluster")
	cfg, err := ctrl.GetConfig()
	ExpectWithOffset(1, err).NotTo(HaveOccurred(), "Failed to load kubeconfig")

	scheme := runtime.NewScheme()
	ExpectWithOffset(1, clientgoscheme.AddToScheme(scheme)).To(Succeed())
	ExpectWithOffset(1, kueue.AddToScheme(scheme)).To(Succeed())
	ExpectWithOffset(1, nvv1beta1.AddToScheme(scheme)).To(Succeed())
	ExpectWithOffset(1, jobset.AddToScheme(scheme)).To(Succeed())

	k8sClient, err = client.New(cfg, client.Options{Scheme: scheme})
	ExpectWithOffset(1, err).NotTo(HaveOccurred(), "Failed to create Kubernetes client")

	k8sClientset, err = kubernetes.NewForConfig(cfg)
	ExpectWithOffset(1, err).NotTo(HaveOccurred(), "Failed to create Kubernetes clientset")
}

// waitForDRADriverAvailability waits until Mokka GPU workers, the NVIDIA DRA controller,
// kubelet plugins, DeviceClasses, and per-worker ResourceSlices are ready.
func waitForDRADriverAvailability(ctx context.Context) {
	const (
		gpuDeviceClassName           = "gpu.nvidia.com"
		gpuExtendedResourceName      = "nvidia.com/gpu"
		gpuDriverName                = "gpu.nvidia.com"
		computeDomainDriverName      = "compute-domain.nvidia.com"
		computeDomainDeviceClassName = "compute-domain-default-channel.nvidia.com"
		expectedWorkerCount          = 4
		expectedCliqueCount          = 2
		expectedWorkersPerClique     = 2
		expectedGPUsPerWorker        = 4
		readyTimeout                 = 5 * time.Minute
		readyPollInterval            = time.Second
	)

	GinkgoHelper()

	var gpuWorkerNames sets.Set[string]
	By("waiting for simulated GPU worker nodes")
	Eventually(func(g Gomega) {
		nodes := &corev1.NodeList{}
		g.Expect(k8sClient.List(ctx, nodes,
			client.MatchingLabels{mokkaWorkerLabelKey: mokkaWorkerLabelValue},
		)).To(Succeed())
		g.Expect(nodes.Items).To(HaveLen(expectedWorkerCount))

		workers := sets.New[string]()
		for i := range nodes.Items {
			workers.Insert(nodes.Items[i].Name)
		}
		gpuWorkerNames = workers
	}, readyTimeout, readyPollInterval).WithContext(ctx).Should(Succeed())

	By("waiting for NVIDIA DRA driver controller and kubelet-plugin readiness")
	Eventually(func(g Gomega) {
		deployment := &appsv1.Deployment{}
		g.Expect(k8sClient.Get(ctx, types.NamespacedName{
			Namespace: draDriverNamespace,
			Name:      draControllerDeploymentName,
		}, deployment)).To(Succeed())
		desired := int32(1)
		if deployment.Spec.Replicas != nil {
			desired = *deployment.Spec.Replicas
		}
		g.Expect(desired).To(BeNumerically(">", 0))
		g.Expect(deployment.Status.ObservedGeneration).To(BeNumerically(">=", deployment.Generation))
		g.Expect(deployment.Status.UpdatedReplicas).To(Equal(desired))
		g.Expect(deployment.Status.Replicas).To(Equal(desired))
		g.Expect(deployment.Status.AvailableReplicas).To(Equal(desired))

		ds := &appsv1.DaemonSet{}
		g.Expect(k8sClient.Get(ctx, types.NamespacedName{
			Namespace: draDriverNamespace,
			Name:      draKubeletPluginDaemonSetName,
		}, ds)).To(Succeed())
		g.Expect(ds.Status.ObservedGeneration).To(BeNumerically(">=", ds.Generation))
		g.Expect(ds.Status.DesiredNumberScheduled).To(Equal(int32(len(gpuWorkerNames))))
		g.Expect(ds.Status.UpdatedNumberScheduled).To(Equal(ds.Status.DesiredNumberScheduled))
		g.Expect(ds.Status.NumberReady).To(Equal(ds.Status.DesiredNumberScheduled))
	}, readyTimeout, readyPollInterval).WithContext(ctx).Should(Succeed())

	By("waiting for NVLink clique labels, DRA DeviceClasses, and per-worker ResourceSlices")
	Eventually(func(g Gomega) {
		nodes := &corev1.NodeList{}
		g.Expect(k8sClient.List(ctx, nodes,
			client.MatchingLabels{mokkaWorkerLabelKey: mokkaWorkerLabelValue},
		)).To(Succeed())
		g.Expect(nodes.Items).To(HaveLen(expectedWorkerCount))

		cliqueWorkers := make(map[string]int, expectedCliqueCount)
		for i := range nodes.Items {
			node := &nodes.Items[i]
			clique := node.Labels[gpuCliqueLabelKey]
			g.Expect(clique).NotTo(BeEmpty(),
				"expected worker %q to carry %s label", node.Name, gpuCliqueLabelKey)
			cliqueWorkers[clique]++
		}
		g.Expect(cliqueWorkers).To(HaveLen(expectedCliqueCount),
			"expected %d distinct NVLink cliques, got %v", expectedCliqueCount, cliqueWorkers)
		for clique, count := range cliqueWorkers {
			g.Expect(count).To(Equal(expectedWorkersPerClique),
				"expected %d workers in clique %q, got %d", expectedWorkersPerClique, clique, count)
		}

		gpuDC := &resourcev1.DeviceClass{}
		g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: gpuDeviceClassName}, gpuDC)).To(Succeed())
		g.Expect(gpuDC.Spec.ExtendedResourceName).NotTo(BeNil(),
			"expected DeviceClass %q to expose extendedResourceName", gpuDeviceClassName)
		g.Expect(*gpuDC.Spec.ExtendedResourceName).To(Equal(gpuExtendedResourceName))

		cdDC := &resourcev1.DeviceClass{}
		g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: computeDomainDeviceClassName}, cdDC)).To(Succeed())

		slices := &resourcev1.ResourceSliceList{}
		g.Expect(k8sClient.List(ctx, slices)).To(Succeed())

		gpuCounts := make(map[string]int, len(gpuWorkerNames))
		cdWorkers := sets.New[string]()
		for i := range slices.Items {
			slice := &slices.Items[i]
			if slice.Spec.NodeName == nil {
				continue
			}
			nodeName := *slice.Spec.NodeName
			switch slice.Spec.Driver {
			case gpuDriverName:
				gpuCounts[nodeName] += len(slice.Spec.Devices)
			case computeDomainDriverName:
				if len(slice.Spec.Devices) > 0 {
					cdWorkers.Insert(nodeName)
				}
			}
		}

		for worker := range gpuWorkerNames {
			g.Expect(gpuCounts[worker]).To(Equal(expectedGPUsPerWorker),
				"expected %d GPU devices published on worker %q", expectedGPUsPerWorker, worker)
		}
		g.Expect(cdWorkers.IsSuperset(gpuWorkerNames)).To(BeTrue(),
			"expected %s ResourceSlices on all workers %v, got %v",
			computeDomainDriverName, gpuWorkerNames.UnsortedList(), cdWorkers.UnsortedList())
	}, readyTimeout, readyPollInterval).WithContext(ctx).Should(Succeed())
}

// waitForJobSetAvailability waits until the JobSet controller manager pods,
// webhook EndpointSlices, and webhook CA bundles are ready.
func waitForJobSetAvailability(ctx context.Context) {
	const (
		jobSetReadyTimeout      = 5 * time.Minute
		jobSetReadyPollInterval = time.Second
	)

	GinkgoHelper()
	waitForDeploymentWebhookEndpoints(
		ctx,
		types.NamespacedName{Namespace: jobSetNamespace, Name: jobSetDeploymentName},
		jobSetWebhookServiceName,
		jobSetReadyTimeout,
		jobSetReadyPollInterval,
	)

	By("waiting for JobSet webhook CA bundles to be injected")
	Eventually(func(g Gomega) {
		mwc := &admissionv1.MutatingWebhookConfiguration{}
		g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: jobSetMutatingWebhookConfigName}, mwc)).To(Succeed())
		g.Expect(mwc.Webhooks).NotTo(BeEmpty())
		for _, wh := range mwc.Webhooks {
			g.Expect(wh.ClientConfig.CABundle).NotTo(BeEmpty(), "CA bundle not yet injected for %s", wh.Name)
		}

		vwc := &admissionv1.ValidatingWebhookConfiguration{}
		g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: jobSetValidatingWebhookConfigName}, vwc)).To(Succeed())
		g.Expect(vwc.Webhooks).NotTo(BeEmpty())
		for _, wh := range vwc.Webhooks {
			g.Expect(wh.ClientConfig.CABundle).NotTo(BeEmpty(), "CA bundle not yet injected for %s", wh.Name)
		}
	}, jobSetReadyTimeout, jobSetReadyPollInterval).WithContext(ctx).Should(Succeed())
}

// waitForKueueAvailability waits until the Kueue controller manager pods, webhook
// EndpointSlices, and webhook serving path are ready, matching upstream Kueue e2e checks.
func waitForKueueAvailability(ctx context.Context) {
	const (
		kueueReadyTimeout      = 5 * time.Minute
		kueueReadyPollInterval = time.Second
	)

	GinkgoHelper()
	waitForDeploymentWebhookEndpoints(
		ctx,
		types.NamespacedName{Namespace: kueueNamespace, Name: kueueDeploymentName},
		kueueWebhookServiceName,
		kueueReadyTimeout,
		kueueReadyPollInterval,
	)

	By("probing the Kueue webhook data path")
	Eventually(func(g Gomega) {
		probeRF := &kueue.ResourceFlavor{
			GenerateName: "webhook-probe-",
		}
		g.Expect(k8sClient.Create(ctx, probeRF, client.DryRunAll)).To(Succeed())
	}, kueueReadyTimeout, kueueReadyPollInterval).WithContext(ctx).Should(Succeed())
}

func waitForDeploymentWebhookEndpoints(
	ctx context.Context,
	key types.NamespacedName,
	webhookServiceName string,
	timeout time.Duration,
	pollInterval time.Duration,
) {
	GinkgoHelper()

	By(fmt.Sprintf("waiting for ready pods and webhook endpoints: %q", key))
	Eventually(func(g Gomega) {
		deployment := &appsv1.Deployment{}
		g.Expect(k8sClient.Get(ctx, key, deployment)).To(Succeed())
		desiredReplicas := int32(1)
		if deployment.Spec.Replicas != nil {
			desiredReplicas = *deployment.Spec.Replicas
		}
		g.Expect(desiredReplicas).To(BeNumerically(">", 0))
		g.Expect(deployment.Status.ObservedGeneration).To(BeNumerically(">=", deployment.Generation))
		g.Expect(deployment.Status.UpdatedReplicas).To(Equal(desiredReplicas))
		g.Expect(deployment.Status.Replicas).To(Equal(desiredReplicas))
		g.Expect(deployment.Status.AvailableReplicas).To(Equal(desiredReplicas))

		selector, err := metav1.LabelSelectorAsSelector(deployment.Spec.Selector)
		g.Expect(err).NotTo(HaveOccurred())

		pods := &corev1.PodList{}
		g.Expect(k8sClient.List(ctx, pods,
			client.InNamespace(key.Namespace),
			client.MatchingLabelsSelector{Selector: selector},
		)).To(Succeed())

		readyPodIPs := sets.New[string]()
		for i := range pods.Items {
			pod := &pods.Items[i]
			if isPodReady(pod) && pod.DeletionTimestamp == nil && pod.Status.PodIP != "" {
				readyPodIPs.Insert(pod.Status.PodIP)
			}
		}
		g.Expect(readyPodIPs).To(HaveLen(int(desiredReplicas)))

		endpointSlices := &discoveryv1.EndpointSliceList{}
		g.Expect(k8sClient.List(ctx, endpointSlices,
			client.InNamespace(key.Namespace),
			client.MatchingLabels{discoveryv1.LabelServiceName: webhookServiceName},
		)).To(Succeed())

		endpointIPs := sets.New[string]()
		for i := range endpointSlices.Items {
			for j := range endpointSlices.Items[i].Endpoints {
				ep := &endpointSlices.Items[i].Endpoints[j]
				if ep.Conditions.Ready == nil || *ep.Conditions.Ready {
					endpointIPs.Insert(ep.Addresses...)
				}
			}
		}
		g.Expect(endpointIPs).To(Equal(readyPodIPs))
	}, timeout, pollInterval).WithContext(ctx).Should(Succeed())
}

func isPodReady(pod *corev1.Pod) bool {
	return slices.ContainsFunc(pod.Status.Conditions, func(cond corev1.PodCondition) bool {
		return cond.Type == corev1.PodReady && cond.Status == corev1.ConditionTrue
	})
}
