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

// Package missingwebhook_test covers the failure path of the internal certificate management:
// BootstrapCerts when the MutatingWebhookConfiguration does not exist.
//
// The success path is in the package bootstrap, because BootstrapCerts can run only once in a
// process: controller-runtime keeps the controller names in a process-wide set, and the rotator
// registers its controller under a fixed name. go test runs each package in its own process.
package missingwebhook_test

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	admissionv1 "k8s.io/api/admissionregistration/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/wait"
	utilyaml "k8s.io/apimachinery/pkg/util/yaml"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"

	"github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/test/utils"
)

const (
	// specTimeout bounds one spec. The rotator polls for the certificate files and for the CA
	// injection with a backoff that starts at one second, so a bootstrap takes a few seconds.
	specTimeout  = time.Minute
	pollInterval = 50 * time.Millisecond

	// caCertKey is the key of the CA certificate in the Secret that the rotator writes.
	caCertKey = "ca.crt"
)

var (
	testEnv   *envtest.Environment
	k8sClient client.Client

	// managerConfig acts as the manager ServiceAccount of the config/default render, so it has
	// the permissions of the rendered RBAC and no others.
	managerConfig *rest.Config

	// The Secret and the MutatingWebhookConfiguration of the config/default render. This suite
	// does not install the MutatingWebhookConfiguration.
	renderedSecret        *corev1.Secret
	renderedWebhookConfig *admissionv1.MutatingWebhookConfiguration
)

func TestCertMissingWebhookIntegration(t *testing.T) {
	gomega.RegisterFailHandler(ginkgo.Fail)
	ginkgo.RunSpecs(t, "Internal Certificate Bootstrap Without Webhook Configuration Integration Suite")
}

var _ = ginkgo.BeforeSuite(func(ctx ginkgo.SpecContext) {
	logf.SetLogger(zap.New(zap.WriteTo(ginkgo.GinkgoWriter), zap.UseDevMode(true)))

	testEnv = &envtest.Environment{}
	cfg, err := testEnv.Start()
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	gomega.Expect(cfg).NotTo(gomega.BeNil())

	k8sClient, err = client.New(cfg, client.Options{})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	rendered, err := utils.KustomizeBuild("config/default")
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	// Install from the render the Namespace, the ServiceAccount with its RBAC and the Secret, but
	// not the MutatingWebhookConfiguration. The RBAC allows get for the name of the rendered
	// configuration, so the API server answers NotFound for it, and not Forbidden. Skip the other
	// kinds: without a kubelet the Deployment and the Services have no effect.
	var (
		serviceAccounts []*corev1.ServiceAccount
		secrets         []*corev1.Secret
		webhookConfigs  []*admissionv1.MutatingWebhookConfiguration
	)
	documents := utilyaml.NewYAMLReader(bufio.NewReader(bytes.NewReader(rendered)))
	for {
		document, err := documents.Read()
		if errors.Is(err, io.EOF) {
			break
		}
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		object, _, err := clientgoscheme.Codecs.UniversalDeserializer().Decode(document, nil, nil)
		if runtime.IsNotRegisteredError(err) {
			// A kind outside the client-go scheme, which this suite does not need.
			continue
		}
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		switch o := object.(type) {
		case *corev1.Namespace:
			gomega.Expect(k8sClient.Create(ctx, o)).To(gomega.Succeed())
		case *corev1.ServiceAccount:
			gomega.Expect(k8sClient.Create(ctx, o)).To(gomega.Succeed())
			serviceAccounts = append(serviceAccounts, o)
		case *rbacv1.ClusterRole:
			gomega.Expect(k8sClient.Create(ctx, o)).To(gomega.Succeed())
		case *rbacv1.ClusterRoleBinding:
			gomega.Expect(k8sClient.Create(ctx, o)).To(gomega.Succeed())
		case *rbacv1.Role:
			gomega.Expect(k8sClient.Create(ctx, o)).To(gomega.Succeed())
		case *rbacv1.RoleBinding:
			gomega.Expect(k8sClient.Create(ctx, o)).To(gomega.Succeed())
		case *corev1.Secret:
			gomega.Expect(k8sClient.Create(ctx, o)).To(gomega.Succeed())
			secrets = append(secrets, o)
		case *admissionv1.MutatingWebhookConfiguration:
			webhookConfigs = append(webhookConfigs, o)
		}
	}
	gomega.Expect(serviceAccounts).To(gomega.HaveLen(1))
	gomega.Expect(secrets).To(gomega.HaveLen(1))
	gomega.Expect(webhookConfigs).To(gomega.HaveLen(1))
	gomega.Expect(webhookConfigs[0].Webhooks).NotTo(gomega.BeEmpty())
	renderedSecret = secrets[0]
	renderedWebhookConfig = webhookConfigs[0]

	// The API server authenticates the client certificate of this user as the ServiceAccount, so
	// the RBAC of the render applies to it in the same way as to the manager Pod.
	serviceAccount := serviceAccounts[0]
	managerUser, err := testEnv.AddUser(envtest.User{
		Name:   "system:serviceaccount:" + serviceAccount.Namespace + ":" + serviceAccount.Name,
		Groups: []string{"system:serviceaccounts", "system:serviceaccounts:" + serviceAccount.Namespace},
	}, nil)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	managerConfig = managerUser.Config()
})

var _ = ginkgo.AfterSuite(func() {
	if testEnv != nil {
		gomega.Expect(testEnv.Stop()).To(gomega.Succeed())
	}
})

// mountSecret stands in for the kubelet. In a cluster the kubelet mounts the Secret into the
// certificate directory of the manager Pod, and the rotator waits for the certificate file there.
// envtest has no kubelet, so mountSecret writes the certificate files to dir once the Secret has
// data, and then returns.
func mountSecret(ctx context.Context, key client.ObjectKey, dir string) error {
	return wait.PollUntilContextCancel(ctx, pollInterval, true, func(ctx context.Context) (bool, error) {
		secret := &corev1.Secret{}
		if err := k8sClient.Get(ctx, key, secret); err != nil {
			return false, err
		}
		if len(secret.Data[corev1.TLSCertKey]) == 0 {
			return false, nil
		}
		// The rotator waits for the certificate file, so write it last.
		for _, name := range []string{caCertKey, corev1.TLSPrivateKeyKey, corev1.TLSCertKey} {
			if err := os.WriteFile(filepath.Join(dir, name), secret.Data[name], 0o600); err != nil {
				return false, err
			}
		}
		return true, nil
	})
}
