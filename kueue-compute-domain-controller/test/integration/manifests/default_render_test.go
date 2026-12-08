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

package manifests_test

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	admissionv1 "k8s.io/api/admissionregistration/v1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	utilyaml "k8s.io/apimachinery/pkg/util/yaml"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"

	"github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/internal/config"
	"github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/test/utils"
)

// TestDefaultRender guards the references between the objects that config/default renders.
// The manager must target the Secret, the Service and the MutatingWebhookConfiguration of the
// same render, and the webhook must exclude the namespace that the render deploys to, also when
// namespace or namePrefix in config/default/kustomization.yaml changes.
//
//nolint:gocyclo // One linear list of independent assertions; the steps stay inline, without helpers.
func TestDefaultRender(t *testing.T) {
	// go test runs in the directory of the package, so this path also works with -trimpath.
	repoConfigDir, err := filepath.Abs(filepath.Join("..", "..", "..", "config"))
	if err != nil {
		t.Fatalf("failed to resolve the config directory: %v", err)
	}

	// The default render must agree with the defaults of the --internal-cert-* flags, so the
	// case for the default render, and only that case, takes its expected values from them.
	flagDefaults := config.New().InternalCertManagement

	testCases := map[string]struct {
		// replaceLine is a line of config/default/kustomization.yaml, and withLine is the line
		// that replaces it in a copy of config. Both are empty to render config as it is.
		replaceLine string
		withLine    string

		wantNamespace         string
		wantServiceName       string
		wantSecretName        string
		wantWebhookConfigName string
	}{
		"default render agrees with the flag defaults": {
			wantNamespace:         flagDefaults.Namespace,
			wantServiceName:       flagDefaults.WebhookServiceName,
			wantSecretName:        flagDefaults.WebhookSecretName,
			wantWebhookConfigName: flagDefaults.MutatingWebhookConfigurationName,
		},
		"render with another namespace": {
			replaceLine:           "namespace: kueue-addons-system",
			withLine:              "namespace: other-system",
			wantNamespace:         "other-system",
			wantServiceName:       "kueue-compute-domain-webhook-service",
			wantSecretName:        "kueue-compute-domain-webhook-server-cert",
			wantWebhookConfigName: "kueue-compute-domain-mutating-webhook-configuration",
		},
		"render with another namePrefix": {
			replaceLine:           "namePrefix: kueue-compute-domain-",
			withLine:              "namePrefix: other-prefix-",
			wantNamespace:         "kueue-addons-system",
			wantServiceName:       "other-prefix-webhook-service",
			wantSecretName:        "other-prefix-webhook-server-cert",
			wantWebhookConfigName: "other-prefix-mutating-webhook-configuration",
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			configDir := repoConfigDir
			if tc.replaceLine != "" {
				configDir = filepath.Join(t.TempDir(), "config")
				if err := os.CopyFS(configDir, os.DirFS(repoConfigDir)); err != nil {
					t.Fatalf("failed to copy %s: %v", repoConfigDir, err)
				}
				kustomizationPath := filepath.Join(configDir, "default", "kustomization.yaml")
				kustomization, err := os.ReadFile(kustomizationPath)
				if err != nil {
					t.Fatalf("failed to read the kustomization: %v", err)
				}
				replaceLine := "\n" + tc.replaceLine + "\n"
				if diff := cmp.Diff(1, strings.Count(string(kustomization), replaceLine)); diff != "" {
					t.Fatalf("kustomization must have the line %q exactly once (-want,+got):\n%s", tc.replaceLine, diff)
				}
				rewritten := strings.Replace(string(kustomization), replaceLine, "\n"+tc.withLine+"\n", 1)
				if err := os.WriteFile(kustomizationPath, []byte(rewritten), 0o600); err != nil {
					t.Fatalf("failed to write the kustomization: %v", err)
				}
			}

			rendered, err := utils.KustomizeBuildDir(filepath.Join(configDir, "default"))
			if err != nil {
				t.Fatalf("failed to render config/default: %v", err)
			}

			var (
				deployments    []*appsv1.Deployment
				webhookConfigs []*admissionv1.MutatingWebhookConfiguration
				clusterRoles   []*rbacv1.ClusterRole
				roles          []*rbacv1.Role
				gotNamespaces  []string
				gotSecrets     []types.NamespacedName
				gotServices    []types.NamespacedName
			)
			documents := utilyaml.NewYAMLReader(bufio.NewReader(bytes.NewReader(rendered)))
			for {
				document, err := documents.Read()
				if errors.Is(err, io.EOF) {
					break
				}
				if err != nil {
					t.Fatalf("failed to read a rendered document: %v", err)
				}
				object, _, err := clientgoscheme.Codecs.UniversalDeserializer().Decode(document, nil, nil)
				if runtime.IsNotRegisteredError(err) {
					// A kind outside the client-go scheme, which this test does not check.
					continue
				}
				if err != nil {
					t.Fatalf("failed to decode a rendered document: %v\n%s", err, document)
				}
				switch o := object.(type) {
				case *appsv1.Deployment:
					deployments = append(deployments, o)
				case *admissionv1.MutatingWebhookConfiguration:
					webhookConfigs = append(webhookConfigs, o)
				case *rbacv1.ClusterRole:
					clusterRoles = append(clusterRoles, o)
				case *rbacv1.Role:
					roles = append(roles, o)
				case *corev1.Namespace:
					gotNamespaces = append(gotNamespaces, o.Name)
				case *corev1.Secret:
					gotSecrets = append(gotSecrets, types.NamespacedName{Namespace: o.Namespace, Name: o.Name})
				case *corev1.Service:
					gotServices = append(gotServices, types.NamespacedName{Namespace: o.Namespace, Name: o.Name})
				}
			}

			// The objects that the render produces: the namespace that it deploys to, and the Secret,
			// the Service and the MutatingWebhookConfiguration that the manager must target.
			wantSecret := types.NamespacedName{Namespace: tc.wantNamespace, Name: tc.wantSecretName}
			wantService := types.NamespacedName{Namespace: tc.wantNamespace, Name: tc.wantServiceName}
			if diff := cmp.Diff([]string{tc.wantNamespace}, gotNamespaces); diff != "" {
				t.Errorf("unexpected rendered Namespaces (-want,+got):\n%s", diff)
			}
			if diff := cmp.Diff([]types.NamespacedName{wantSecret}, gotSecrets); diff != "" {
				t.Errorf("unexpected rendered Secrets (-want,+got):\n%s", diff)
			}
			if !slices.Contains(gotServices, wantService) {
				t.Errorf("render has no webhook Service %s, rendered Services: %v", wantService, gotServices)
			}
			if diff := cmp.Diff(1, len(deployments)); diff != "" {
				t.Fatalf("unexpected number of rendered Deployments (-want,+got):\n%s", diff)
			}
			if diff := cmp.Diff(1, len(webhookConfigs)); diff != "" {
				t.Fatalf("unexpected number of rendered MutatingWebhookConfigurations (-want,+got):\n%s", diff)
			}
			deployment := deployments[0]
			webhookConfig := webhookConfigs[0]
			if diff := cmp.Diff(tc.wantNamespace, deployment.Namespace); diff != "" {
				t.Errorf("unexpected namespace of the Deployment (-want,+got):\n%s", diff)
			}
			if diff := cmp.Diff(tc.wantWebhookConfigName, webhookConfig.Name); diff != "" {
				t.Errorf("unexpected name of the MutatingWebhookConfiguration (-want,+got):\n%s", diff)
			}

			// The manager reads its namespace from the downward API and the three object names from
			// env entries, and passes all four to the certificate rotator through args.
			var managers []corev1.Container
			for _, container := range deployment.Spec.Template.Spec.Containers {
				if container.Name == "manager" {
					managers = append(managers, container)
				}
			}
			if diff := cmp.Diff(1, len(managers)); diff != "" {
				t.Fatalf("unexpected number of manager containers (-want,+got):\n%s", diff)
			}
			manager := managers[0]
			wantEnv := []corev1.EnvVar{
				{
					Name: "POD_NAMESPACE",
					ValueFrom: &corev1.EnvVarSource{
						FieldRef: &corev1.ObjectFieldSelector{FieldPath: "metadata.namespace"},
					},
				},
				{Name: "WEBHOOK_SERVICE_NAME", Value: tc.wantServiceName},
				{Name: "WEBHOOK_SECRET_NAME", Value: tc.wantSecretName},
				{Name: "MUTATING_WEBHOOK_CONFIGURATION_NAME", Value: tc.wantWebhookConfigName},
			}
			if diff := cmp.Diff(wantEnv, manager.Env); diff != "" {
				t.Errorf("unexpected env of the manager container (-want,+got):\n%s", diff)
			}
			for _, env := range manager.Env {
				if strings.Contains(env.Value, "PLACEHOLDER") {
					t.Errorf("env %s keeps the placeholder %q, so its replacement did not apply", env.Name, env.Value)
				}
			}
			// Kubernetes expands $(VAR) in args from the container env, so the render keeps them as they are.
			wantCertArgs := []string{
				"--enable-internal-cert-management=true",
				"--internal-cert-namespace=$(POD_NAMESPACE)",
				"--internal-cert-webhook-service-name=$(WEBHOOK_SERVICE_NAME)",
				"--internal-cert-webhook-secret-name=$(WEBHOOK_SECRET_NAME)",
				"--internal-cert-mutating-webhook-name=$(MUTATING_WEBHOOK_CONFIGURATION_NAME)",
			}
			var gotCertArgs []string
			for _, arg := range manager.Args {
				if strings.HasPrefix(arg, "--enable-internal-cert-management") || strings.HasPrefix(arg, "--internal-cert-") {
					gotCertArgs = append(gotCertArgs, arg)
				}
			}
			if diff := cmp.Diff(wantCertArgs, gotCertArgs, cmpopts.SortSlices(strings.Compare)); diff != "" {
				t.Errorf("unexpected certificate rotator args of the manager container (-want,+got):\n%s", diff)
			}

			// The manager serves the certificate from the Secret that the rotator writes.
			var gotCertSecretNames []string
			for _, volume := range deployment.Spec.Template.Spec.Volumes {
				if volume.Name == "webhook-certs" && volume.Secret != nil {
					gotCertSecretNames = append(gotCertSecretNames, volume.Secret.SecretName)
				}
			}
			if diff := cmp.Diff([]string{tc.wantSecretName}, gotCertSecretNames); diff != "" {
				t.Errorf("unexpected Secret of the webhook-certs volume (-want,+got):\n%s", diff)
			}

			// The API server calls the webhook Service, and does not call it for Pods in kube-system
			// and in the namespace that the render deploys to.
			if diff := cmp.Diff(1, len(webhookConfig.Webhooks)); diff != "" {
				t.Fatalf("unexpected number of webhooks (-want,+got):\n%s", diff)
			}
			webhook := webhookConfig.Webhooks[0]
			wantClientConfigService := &admissionv1.ServiceReference{Namespace: tc.wantNamespace, Name: tc.wantServiceName}
			if diff := cmp.Diff(
				wantClientConfigService,
				webhook.ClientConfig.Service,
				cmpopts.IgnoreFields(admissionv1.ServiceReference{}, "Path", "Port"),
			); diff != "" {
				t.Errorf("unexpected Service in the webhook client config (-want,+got):\n%s", diff)
			}
			wantNamespaceSelector := &metav1.LabelSelector{
				MatchExpressions: []metav1.LabelSelectorRequirement{
					{
						Key:      corev1.LabelMetadataName,
						Operator: metav1.LabelSelectorOpNotIn,
						Values:   []string{metav1.NamespaceSystem, tc.wantNamespace},
					},
				},
			}
			if diff := cmp.Diff(wantNamespaceSelector, webhook.NamespaceSelector); diff != "" {
				t.Errorf("unexpected namespaceSelector of the webhook (-want,+got):\n%s", diff)
			}

			// The rotator updates one MutatingWebhookConfiguration and one Secret, and RBAC allows
			// that by name: resourceNames must name the rendered objects.
			var gotWebhookConfigResourceNames []string
			for _, clusterRole := range clusterRoles {
				for _, rule := range clusterRole.Rules {
					if slices.Contains(rule.Resources, "mutatingwebhookconfigurations") {
						gotWebhookConfigResourceNames = append(gotWebhookConfigResourceNames, rule.ResourceNames...)
					}
				}
			}
			if diff := cmp.Diff([]string{tc.wantWebhookConfigName}, gotWebhookConfigResourceNames); diff != "" {
				t.Errorf("unexpected resourceNames for mutatingwebhookconfigurations in ClusterRoles (-want,+got):\n%s", diff)
			}
			// The namespace of each entry is the namespace of its Role.
			var gotSecretResourceNames []types.NamespacedName
			for _, role := range roles {
				for _, rule := range role.Rules {
					if slices.Contains(rule.Resources, "secrets") {
						for _, resourceName := range rule.ResourceNames {
							gotSecretResourceNames = append(
								gotSecretResourceNames,
								types.NamespacedName{Namespace: role.Namespace, Name: resourceName},
							)
						}
					}
				}
			}
			if diff := cmp.Diff([]types.NamespacedName{wantSecret}, gotSecretResourceNames); diff != "" {
				t.Errorf("unexpected resourceNames for secrets in Roles (-want,+got):\n%s", diff)
			}
		})
	}
}
