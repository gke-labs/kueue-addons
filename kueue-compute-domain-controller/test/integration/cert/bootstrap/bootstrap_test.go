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

package bootstrap_test

import (
	"context"
	"net"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	"github.com/onsi/gomega/gleak"
	admissionv1 "k8s.io/api/admissionregistration/v1"
	corev1 "k8s.io/api/core/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/internal/cert"
)

// The specs run in order, because each one builds on the state that the one before it leaves. The
// manager binary has the same sequence: BootstrapCerts once, and then ManageCerts on the main manager.
var _ = ginkgo.Describe("Internal certificate management as the manager ServiceAccount", ginkgo.Ordered, func() {
	var (
		opts             cert.Options
		secretKey        client.ObjectKey
		webhookConfigKey client.ObjectKey
	)

	ginkgo.BeforeAll(func() {
		secretKey = client.ObjectKeyFromObject(renderedSecret)
		webhookConfigKey = client.ObjectKeyFromObject(renderedWebhookConfig)

		// Pick a free local port for the health probe of the temporary manager.
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		healthProbeBindAddress := listener.Addr().String()
		gomega.Expect(listener.Close()).To(gomega.Succeed())

		opts = cert.Options{
			Namespace:                        renderedSecret.Namespace,
			WebhookServiceName:               renderedWebhookConfig.Webhooks[0].ClientConfig.Service.Name,
			WebhookSecretName:                renderedSecret.Name,
			MutatingWebhookConfigurationName: renderedWebhookConfig.Name,
			CertDir:                          ginkgo.GinkgoT().TempDir(),
			CertName:                         corev1.TLSCertKey,
			KeyName:                          corev1.TLSPrivateKeyKey,
			HealthProbeBindAddress:           healthProbeBindAddress,
		}

		// The stand-in for the kubelet runs until it has written the certificate files, or until
		// the cleanup stops it.
		mountCtx, cancelMount := context.WithCancel(context.Background())
		mountDone := make(chan struct{})
		go func() {
			defer ginkgo.GinkgoRecover()
			defer close(mountDone)
			gomega.Expect(mountSecret(mountCtx, secretKey, opts.CertDir)).To(gomega.Or(
				gomega.Succeed(),
				gomega.MatchError(context.Canceled),
			))
		}()
		ginkgo.DeferCleanup(func() {
			cancelMount()
			<-mountDone
		})
	})

	ginkgo.It("BootstrapCerts generates the certificates, injects the CA bundle and stops the temporary manager", func(
		ctx ginkgo.SpecContext,
	) {
		gomega.Expect(cert.BootstrapCerts(ctx, managerConfig, opts)).To(gomega.Succeed())

		// The temporary manager serves its health probe on this address, and the main manager
		// binds the same address next. So the address must be free now, without a wait.
		listener, err := net.Listen("tcp", opts.HealthProbeBindAddress)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(listener.Close()).To(gomega.Succeed())

		secret := &corev1.Secret{}
		gomega.Expect(k8sClient.Get(ctx, secretKey, secret)).To(gomega.Succeed())
		gomega.Expect(secret.Data[corev1.TLSCertKey]).NotTo(gomega.BeEmpty())
		gomega.Expect(secret.Data[corev1.TLSPrivateKeyKey]).NotTo(gomega.BeEmpty())
		gomega.Expect(secret.Data[caCertKey]).NotTo(gomega.BeEmpty())

		webhookConfig := &admissionv1.MutatingWebhookConfiguration{}
		gomega.Expect(k8sClient.Get(ctx, webhookConfigKey, webhookConfig)).To(gomega.Succeed())
		gomega.Expect(webhookConfig.Webhooks).NotTo(gomega.BeEmpty())
		for _, webhook := range webhookConfig.Webhooks {
			gomega.Expect(webhook.ClientConfig.CABundle).To(gomega.Equal(secret.Data[caCertKey]), webhook.Name)
		}
	}, ginkgo.SpecTimeout(specTimeout))

	ginkgo.It("ManageCerts restores the CA bundle and rotates the certificates on a running manager", func(
		ctx ginkgo.SpecContext,
	) {
		bootstrapped := &corev1.Secret{}
		gomega.Expect(k8sClient.Get(ctx, secretKey, bootstrapped)).To(gomega.Succeed())
		gomega.Expect(bootstrapped.Data[caCertKey]).NotTo(gomega.BeEmpty())

		mgr, err := ctrl.NewManager(managerConfig, ctrl.Options{
			Metrics:                metricsserver.Options{BindAddress: "0"},
			HealthProbeBindAddress: "0",
		})
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(cert.ManageCerts(mgr, opts)).To(gomega.Succeed())

		mgrCtx, cancelMgr := context.WithCancel(context.Background())
		mgrDone := make(chan struct{})
		go func() {
			defer ginkgo.GinkgoRecover()
			defer close(mgrDone)
			gomega.Expect(mgr.Start(mgrCtx)).To(gomega.Succeed())
		}()
		ginkgo.DeferCleanup(func() {
			cancelMgr()
			<-mgrDone
			// The rotator polls for the CA injection in a goroutine that does not follow the
			// context of the manager, with a backoff that starts at one second. Wait until that
			// goroutine ends, so that the suite leaves nothing running.
			gomega.Eventually(gleak.Goroutines, eventuallyTimeout, pollInterval).ShouldNot(gomega.ContainElement(
				gomega.HaveField("CreatorFunction", gomega.ContainSubstring("cert-controller/pkg/rotator")),
			))
		})

		// The rotator generates certificates for an empty Secret also when it starts, which is the
		// path of BootstrapCerts. To cover the rotation on a running manager, first wait until the
		// rotator reacts to a change: it must restore a CA bundle that another client removes.
		ginkgo.By("removing the CA bundle from the MutatingWebhookConfiguration")
		withoutCABundle := &admissionv1.MutatingWebhookConfiguration{}
		gomega.Expect(k8sClient.Get(ctx, webhookConfigKey, withoutCABundle)).To(gomega.Succeed())
		for i := range withoutCABundle.Webhooks {
			withoutCABundle.Webhooks[i].ClientConfig.CABundle = nil
		}
		gomega.Expect(k8sClient.Update(ctx, withoutCABundle)).To(gomega.Succeed())

		gomega.Eventually(func(g gomega.Gomega) {
			webhookConfig := &admissionv1.MutatingWebhookConfiguration{}
			g.Expect(k8sClient.Get(ctx, webhookConfigKey, webhookConfig)).To(gomega.Succeed())
			g.Expect(webhookConfig.Webhooks).NotTo(gomega.BeEmpty())
			for _, webhook := range webhookConfig.Webhooks {
				g.Expect(webhook.ClientConfig.CABundle).To(gomega.Equal(bootstrapped.Data[caCertKey]), webhook.Name)
			}
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())

		ginkgo.By("removing the data from the Secret")
		withoutData := bootstrapped.DeepCopy()
		withoutData.Data = nil
		gomega.Expect(k8sClient.Update(ctx, withoutData)).To(gomega.Succeed())

		gomega.Eventually(func(g gomega.Gomega) {
			rotated := &corev1.Secret{}
			g.Expect(k8sClient.Get(ctx, secretKey, rotated)).To(gomega.Succeed())
			g.Expect(rotated.Data[corev1.TLSCertKey]).NotTo(gomega.BeEmpty())
			g.Expect(rotated.Data[corev1.TLSPrivateKeyKey]).NotTo(gomega.BeEmpty())
			g.Expect(rotated.Data[caCertKey]).NotTo(gomega.BeEmpty())
			g.Expect(rotated.Data[caCertKey]).NotTo(gomega.Equal(bootstrapped.Data[caCertKey]))

			webhookConfig := &admissionv1.MutatingWebhookConfiguration{}
			g.Expect(k8sClient.Get(ctx, webhookConfigKey, webhookConfig)).To(gomega.Succeed())
			g.Expect(webhookConfig.Webhooks).NotTo(gomega.BeEmpty())
			for _, webhook := range webhookConfig.Webhooks {
				g.Expect(webhook.ClientConfig.CABundle).To(gomega.Equal(rotated.Data[caCertKey]), webhook.Name)
			}
		}, eventuallyTimeout, pollInterval).Should(gomega.Succeed())
	}, ginkgo.SpecTimeout(specTimeout))
})
