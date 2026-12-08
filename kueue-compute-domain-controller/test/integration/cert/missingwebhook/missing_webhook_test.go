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

package missingwebhook_test

import (
	"context"
	"net"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/internal/cert"
)

var _ = ginkgo.Describe("BootstrapCerts as the manager ServiceAccount, with no MutatingWebhookConfiguration", func() {
	ginkgo.It("returns an error and stops the temporary manager", func(ctx ginkgo.SpecContext) {
		// Pick a free local port for the health probe of the temporary manager.
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		healthProbeBindAddress := listener.Addr().String()
		gomega.Expect(listener.Close()).To(gomega.Succeed())

		opts := cert.Options{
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
			gomega.Expect(mountSecret(mountCtx, client.ObjectKeyFromObject(renderedSecret), opts.CertDir)).To(gomega.Or(
				gomega.Succeed(),
				gomega.MatchError(context.Canceled),
			))
		}()
		ginkgo.DeferCleanup(func() {
			cancelMount()
			<-mountDone
		})

		// The rotator reports ready without the MutatingWebhookConfiguration. The manager must not
		// start with a webhook that has no CA bundle, so BootstrapCerts must return an error.
		err = cert.BootstrapCerts(ctx, managerConfig, opts)
		gomega.Expect(err).To(gomega.MatchError(gomega.ContainSubstring("MutatingWebhookConfiguration not found")))

		// The temporary manager serves its health probe on this address, so the address is free
		// only after the temporary manager stops. It must be free now, without a wait.
		listener, err = net.Listen("tcp", opts.HealthProbeBindAddress)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(listener.Close()).To(gomega.Succeed())
	}, ginkgo.SpecTimeout(specTimeout))
})
