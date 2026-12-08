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
	"testing"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	nvv1beta1 "sigs.k8s.io/dra-driver-nvidia-gpu/api/nvidia.com/resource/v1beta1"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/internal/constants"
	"github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/internal/controller"
	"github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/test/utils"
)

const (
	eventuallyTimeout          = 10 * time.Second
	consistentlyDuration       = 250 * time.Millisecond
	pollInterval               = 50 * time.Millisecond
	integrationTeardownTimeout = 4 * time.Second
)

var (
	restCfg    *rest.Config
	testScheme *runtime.Scheme
	k8sClient  client.Client
	mgrClient  client.Client
	testEnv    *envtest.Environment
	cancelMgr  context.CancelFunc
	mgrDone    chan struct{}
)

func TestCleanupIntegration(t *testing.T) {
	gomega.RegisterFailHandler(ginkgo.Fail)
	ginkgo.RunSpecs(t, "Cleanup Controller Integration Suite")
}

var _ = ginkgo.BeforeSuite(func() {
	logf.SetLogger(zap.New(zap.WriteTo(ginkgo.GinkgoWriter), zap.UseDevMode(true)))

	kueueCRDDir, err := utils.KueueCRDDir()
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	computeDomainCRDDir, err := utils.ComputeDomainCRDDir()
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	testEnv = &envtest.Environment{
		CRDDirectoryPaths:     []string{kueueCRDDir, computeDomainCRDDir},
		ErrorIfCRDPathMissing: true,
	}

	restCfg, err = testEnv.Start()
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	gomega.Expect(restCfg).NotTo(gomega.BeNil())

	testScheme = runtime.NewScheme()
	gomega.Expect(clientgoscheme.AddToScheme(testScheme)).To(gomega.Succeed())
	gomega.Expect(kueue.AddToScheme(testScheme)).To(gomega.Succeed())
	gomega.Expect(nvv1beta1.AddToScheme(testScheme)).To(gomega.Succeed())

	k8sClient, err = client.New(restCfg, client.Options{Scheme: testScheme})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	cacheOpts, err := controller.CacheOptions(0)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	mgr, err := ctrl.NewManager(restCfg, ctrl.Options{
		Scheme:  testScheme,
		Cache:   cacheOpts,
		Metrics: metricsserver.Options{BindAddress: "0"},
	})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	mgrClient = mgr.GetClient()

	var mgrCtx context.Context
	mgrCtx, cancelMgr = context.WithCancel(context.Background())

	gomega.Expect(controller.SetupIndexers(mgrCtx, mgr.GetFieldIndexer())).To(gomega.Succeed())
	gomega.Expect(controller.NewCleanupReconciler(
		mgr.GetClient(),
		mgr.GetEventRecorder(constants.ControllerName),
		controller.WithTeardownTimeout(integrationTeardownTimeout),
	).SetupWithManager(mgr)).To(gomega.Succeed())

	mgrDone = make(chan struct{})
	go func() {
		defer ginkgo.GinkgoRecover()
		defer close(mgrDone)
		gomega.Expect(mgr.Start(mgrCtx)).To(gomega.Succeed())
	}()

	gomega.Expect(mgr.GetCache().WaitForCacheSync(mgrCtx)).To(gomega.BeTrue())
})

var _ = ginkgo.AfterSuite(func() {
	if cancelMgr != nil {
		cancelMgr()
		<-mgrDone
	}
	if testEnv != nil {
		gomega.Expect(testEnv.Stop()).To(gomega.Succeed())
	}
})
