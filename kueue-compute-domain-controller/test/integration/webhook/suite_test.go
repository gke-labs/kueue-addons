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
	"context"
	"crypto/tls"
	"crypto/x509"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp/cmpopts"
	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	admissionv1 "k8s.io/api/admissionregistration/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/webhook"

	"github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/internal/constants"
	webhookv1 "github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/internal/webhook/v1"
	"github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/test/utils"
)

const (
	eventuallyTimeout    = 10 * time.Second
	pollInterval         = 50 * time.Millisecond
	controllerNamespace  = "kueue-compute-domain-system"
	webhookConfigName    = "mutating-webhook-configuration"
	podMutatingHookName  = "mpod.compute-domain.kueue-addons.gke.io"
	renderedManifestName = "manifests.yaml"
)

var (
	k8sClient   client.Client
	testEnv     *envtest.Environment
	cancelMgr   context.CancelFunc
	mgrDone     chan struct{}
	manifestDir string
)

func TestWebhookIntegration(t *testing.T) {
	gomega.RegisterFailHandler(ginkgo.Fail)
	ginkgo.RunSpecs(t, "Pod Mutating Webhook Integration Suite")
}

var _ = ginkgo.BeforeSuite(func(ctx ginkgo.SpecContext) {
	logf.SetLogger(zap.New(zap.WriteTo(ginkgo.GinkgoWriter), zap.UseDevMode(true)))

	rendered, err := utils.KustomizeBuild("config/webhook")
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	manifestDir, err = os.MkdirTemp("", "compute-domain-webhook-manifests-")
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	manifestPath := filepath.Join(manifestDir, renderedManifestName)
	gomega.Expect(os.WriteFile(manifestPath, rendered, 0o600)).To(gomega.Succeed())

	testEnv = &envtest.Environment{
		WebhookInstallOptions: envtest.WebhookInstallOptions{
			Paths: []string{manifestPath},
		},
	}

	cfg, err := testEnv.Start()
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	gomega.Expect(cfg).NotTo(gomega.BeNil())

	scheme := runtime.NewScheme()
	gomega.Expect(clientgoscheme.AddToScheme(scheme)).To(gomega.Succeed())

	k8sClient, err = client.New(cfg, client.Options{Scheme: scheme})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	// Prove that the webhook rendered from config/webhook reaches the API server with the expected
	// policies, rule, objectSelector and namespaceSelector. The comparison is exact, because the API
	// server defaults a missing selector to an empty selector, which is not nil and matches everything.
	wantWebhook := admissionv1.MutatingWebhook{
		Name:                    podMutatingHookName,
		AdmissionReviewVersions: []string{"v1"},
		FailurePolicy:           new(admissionv1.Fail),
		ReinvocationPolicy:      new(admissionv1.NeverReinvocationPolicy),
		SideEffects:             new(admissionv1.SideEffectClassNone),
		Rules: []admissionv1.RuleWithOperations{
			{
				Operations:  []admissionv1.OperationType{admissionv1.Create},
				APIGroups:   []string{""},
				APIVersions: []string{"v1"},
				Resources:   []string{"pods"},
			},
		},
		ObjectSelector: &metav1.LabelSelector{
			MatchExpressions: []metav1.LabelSelectorRequirement{
				{
					Key:      constants.PodComputeDomainLabel,
					Operator: metav1.LabelSelectorOpExists,
				},
			},
		},
		NamespaceSelector: &metav1.LabelSelector{
			MatchExpressions: []metav1.LabelSelectorRequirement{
				{
					Key:      corev1.LabelMetadataName,
					Operator: metav1.LabelSelectorOpNotIn,
					Values:   []string{metav1.NamespaceSystem, controllerNamespace},
				},
			},
		},
	}
	installed := &admissionv1.MutatingWebhookConfiguration{}
	gomega.Expect(k8sClient.Get(ctx, client.ObjectKey{Name: webhookConfigName}, installed)).To(gomega.Succeed())
	gomega.Expect(installed.Webhooks).To(gomega.HaveLen(1))
	gomega.Expect(installed.Webhooks[0]).To(gomega.BeComparableTo(
		wantWebhook,
		// envtest rewrites ClientConfig to point at the local webhook server. The manifest does not set
		// MatchPolicy, TimeoutSeconds, or Rule.Scope; the API server defaults them.
		cmpopts.IgnoreFields(admissionv1.MutatingWebhook{}, "ClientConfig", "MatchPolicy", "TimeoutSeconds"),
		cmpopts.IgnoreFields(admissionv1.Rule{}, "Scope"),
	))

	webhookInstallOptions := &testEnv.WebhookInstallOptions
	mgr, err := ctrl.NewManager(cfg, ctrl.Options{
		Scheme:  scheme,
		Metrics: metricsserver.Options{BindAddress: "0"},
		WebhookServer: webhook.NewServer(webhook.Options{
			Host:    webhookInstallOptions.LocalServingHost,
			Port:    webhookInstallOptions.LocalServingPort,
			CertDir: webhookInstallOptions.LocalServingCertDir,
		}),
	})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	gomega.Expect(webhookv1.SetupPodWebhookWithManager(mgr)).To(gomega.Succeed())

	var mgrCtx context.Context
	mgrCtx, cancelMgr = context.WithCancel(context.Background())

	mgrDone = make(chan struct{})
	go func() {
		defer ginkgo.GinkgoRecover()
		defer close(mgrDone)
		gomega.Expect(mgr.Start(mgrCtx)).To(gomega.Succeed())
	}()

	caPool := x509.NewCertPool()
	gomega.Expect(caPool.AppendCertsFromPEM(webhookInstallOptions.LocalServingCAData)).To(gomega.BeTrue())
	dialer := &net.Dialer{Timeout: time.Second}
	addrPort := net.JoinHostPort(
		webhookInstallOptions.LocalServingHost,
		strconv.Itoa(webhookInstallOptions.LocalServingPort),
	)
	gomega.Eventually(func(g gomega.Gomega) {
		conn, dialErr := tls.DialWithDialer(dialer, "tcp", addrPort, &tls.Config{
			MinVersion: tls.VersionTLS12,
			RootCAs:    caPool,
		})
		g.Expect(dialErr).NotTo(gomega.HaveOccurred())
		g.Expect(conn.Close()).To(gomega.Succeed())
	}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())
})

var _ = ginkgo.AfterSuite(func() {
	if cancelMgr != nil {
		cancelMgr()
		<-mgrDone
	}
	if testEnv != nil {
		gomega.Expect(testEnv.Stop()).To(gomega.Succeed())
	}
	if manifestDir != "" {
		gomega.Expect(os.RemoveAll(manifestDir)).To(gomega.Succeed())
	}
})
