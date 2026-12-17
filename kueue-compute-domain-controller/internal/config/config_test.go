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

package config

import (
	"flag"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/sets"
)

func TestConfigFlagsAndValidate(t *testing.T) {
	const (
		enableInternalCertFlag      = "--enable-internal-cert-management=true"
		emptyInternalCertSecretFlag = "--internal-cert-webhook-secret-name="
	)

	defaultInternalCert := InternalCertManagement{
		Enable:                           false,
		Namespace:                        "kueue-compute-domain-system",
		WebhookServiceName:               "kueue-compute-domain-webhook-service",
		WebhookSecretName:                "kueue-compute-domain-webhook-server-cert",
		MutatingWebhookConfigurationName: "kueue-compute-domain-mutating-webhook-configuration",
	}

	testCases := map[string]struct {
		args                    []string
		wantManaged             sets.Set[corev1.ResourceName]
		wantTeardownTimeout     time.Duration
		wantPendingTimeout      *time.Duration
		wantCleanupResyncPeriod time.Duration
		wantWebhookPort         int
		wantInternalCert        *InternalCertManagement
		wantErrs                []error
	}{
		"defaults": {
			wantManaged:             sets.New[corev1.ResourceName]("nvidia.com/gpu"),
			wantTeardownTimeout:     5 * time.Minute,
			wantCleanupResyncPeriod: 10 * time.Minute,
			wantWebhookPort:         9443,
		},
		"internal cert management enabled with defaults": {
			args:                    []string{enableInternalCertFlag},
			wantManaged:             sets.New[corev1.ResourceName]("nvidia.com/gpu"),
			wantTeardownTimeout:     5 * time.Minute,
			wantCleanupResyncPeriod: 10 * time.Minute,
			wantWebhookPort:         9443,
			wantInternalCert: &InternalCertManagement{
				Enable:                           true,
				Namespace:                        "kueue-compute-domain-system",
				WebhookServiceName:               "kueue-compute-domain-webhook-service",
				WebhookSecretName:                "kueue-compute-domain-webhook-server-cert",
				MutatingWebhookConfigurationName: "kueue-compute-domain-mutating-webhook-configuration",
			},
		},
		"internal cert management enabled with custom values": {
			args: []string{
				enableInternalCertFlag,
				"--internal-cert-namespace=custom-ns",
				"--internal-cert-webhook-service-name=custom-webhook-svc",
				"--internal-cert-webhook-secret-name=custom.webhook.secret",
				"--internal-cert-mutating-webhook-name=custom.mutating-webhook",
			},
			wantManaged:             sets.New[corev1.ResourceName]("nvidia.com/gpu"),
			wantTeardownTimeout:     5 * time.Minute,
			wantCleanupResyncPeriod: 10 * time.Minute,
			wantWebhookPort:         9443,
			wantInternalCert: &InternalCertManagement{
				Enable:                           true,
				Namespace:                        "custom-ns",
				WebhookServiceName:               "custom-webhook-svc",
				WebhookSecretName:                "custom.webhook.secret",
				MutatingWebhookConfigurationName: "custom.mutating-webhook",
			},
		},
		"internal cert management disabled skips internal cert field validation": {
			args: []string{
				"--enable-internal-cert-management=false",
				"--internal-cert-namespace=",
				"--internal-cert-webhook-service-name=",
				emptyInternalCertSecretFlag,
				"--internal-cert-mutating-webhook-name=",
			},
			wantManaged:             sets.New[corev1.ResourceName]("nvidia.com/gpu"),
			wantTeardownTimeout:     5 * time.Minute,
			wantCleanupResyncPeriod: 10 * time.Minute,
			wantWebhookPort:         9443,
			wantInternalCert: &InternalCertManagement{
				Enable: false,
			},
		},
		"internal cert management invalid namespace": {
			args: []string{
				enableInternalCertFlag,
				"--internal-cert-namespace=Invalid_NS",
			},
			wantErrs: []error{errInvalidInternalCertNamespace},
		},
		"internal cert management namespace with a dot is not a DNS-1123 label": {
			args: []string{
				enableInternalCertFlag,
				"--internal-cert-namespace=a.b",
			},
			wantErrs: []error{errInvalidInternalCertNamespace},
		},
		"internal cert management invalid service name starting with digit": {
			args: []string{
				enableInternalCertFlag,
				"--internal-cert-webhook-service-name=123-svc",
			},
			wantErrs: []error{errInvalidInternalCertServiceName},
		},
		"internal cert management rejects the kustomize placeholders that were not replaced": {
			args: []string{
				enableInternalCertFlag,
				"--internal-cert-webhook-service-name=WEBHOOK_SERVICE_NAME_PLACEHOLDER",
				"--internal-cert-webhook-secret-name=WEBHOOK_SECRET_NAME_PLACEHOLDER",
				"--internal-cert-mutating-webhook-name=MUTATING_WEBHOOK_CONFIGURATION_NAME_PLACEHOLDER",
			},
			wantErrs: []error{
				errInvalidInternalCertServiceName,
				errInvalidInternalCertSecretName,
				errInvalidInternalCertWebhookName,
			},
		},
		"internal cert management empty secret name": {
			args: []string{
				enableInternalCertFlag,
				emptyInternalCertSecretFlag,
			},
			wantErrs: []error{errInvalidInternalCertSecretName},
		},
		"internal cert management invalid mutating webhook name": {
			args: []string{
				enableInternalCertFlag,
				"--internal-cert-mutating-webhook-name=Invalid/Webhook",
			},
			wantErrs: []error{errInvalidInternalCertWebhookName},
		},
		"internal cert management all fields invalid": {
			args: []string{
				enableInternalCertFlag,
				"--internal-cert-namespace=",
				"--internal-cert-webhook-service-name=",
				emptyInternalCertSecretFlag,
				"--internal-cert-mutating-webhook-name=",
			},
			wantErrs: []error{
				errInvalidInternalCertNamespace,
				errInvalidInternalCertServiceName,
				errInvalidInternalCertSecretName,
				errInvalidInternalCertWebhookName,
			},
		},
		"multiple unique resources with surrounding whitespace": {
			args: []string{
				"--managed-resources=nvidia.com/gpu, nvidia.com/mig-1g.24gb, example.com/gpu_0",
			},
			wantManaged: sets.New[corev1.ResourceName](
				"nvidia.com/gpu",
				"nvidia.com/mig-1g.24gb",
				"example.com/gpu_0",
			),
			wantTeardownTimeout:     5 * time.Minute,
			wantCleanupResyncPeriod: 10 * time.Minute,
			wantWebhookPort:         9443,
		},
		"maximum 8 unique resources": {
			args: []string{
				"--managed-resources=a.io/r1,a.io/r2,a.io/r3,a.io/r4,a.io/r5,a.io/r6,a.io/r7,a.io/r8",
			},
			wantManaged: sets.New[corev1.ResourceName](
				"a.io/r1", "a.io/r2", "a.io/r3", "a.io/r4",
				"a.io/r5", "a.io/r6", "a.io/r7", "a.io/r8",
			),
			wantTeardownTimeout:     5 * time.Minute,
			wantCleanupResyncPeriod: 10 * time.Minute,
			wantWebhookPort:         9443,
		},
		"teardown timeout zero disables active pod wait": {
			args:                    []string{"--teardown-timeout=0s"},
			wantManaged:             sets.New[corev1.ResourceName]("nvidia.com/gpu"),
			wantTeardownTimeout:     0,
			wantCleanupResyncPeriod: 10 * time.Minute,
			wantWebhookPort:         9443,
		},
		"teardown timeout at upper bound 1h": {
			args:                    []string{"--teardown-timeout=1h"},
			wantManaged:             sets.New[corev1.ResourceName]("nvidia.com/gpu"),
			wantTeardownTimeout:     time.Hour,
			wantCleanupResyncPeriod: 10 * time.Minute,
			wantWebhookPort:         9443,
		},
		"pending timeout zero disables pending timeout": {
			args:                    []string{"--pending-timeout=0s"},
			wantManaged:             sets.New[corev1.ResourceName]("nvidia.com/gpu"),
			wantTeardownTimeout:     5 * time.Minute,
			wantPendingTimeout:      new(time.Duration(0)),
			wantCleanupResyncPeriod: 10 * time.Minute,
			wantWebhookPort:         9443,
		},
		"pending timeout at lower bound 1m": {
			args:                    []string{"--pending-timeout=1m"},
			wantManaged:             sets.New[corev1.ResourceName]("nvidia.com/gpu"),
			wantTeardownTimeout:     5 * time.Minute,
			wantPendingTimeout:      new(time.Minute),
			wantCleanupResyncPeriod: 10 * time.Minute,
			wantWebhookPort:         9443,
		},
		"pending timeout at upper bound 24h": {
			args:                    []string{"--pending-timeout=24h"},
			wantManaged:             sets.New[corev1.ResourceName]("nvidia.com/gpu"),
			wantTeardownTimeout:     5 * time.Minute,
			wantPendingTimeout:      new(24 * time.Hour),
			wantCleanupResyncPeriod: 10 * time.Minute,
			wantWebhookPort:         9443,
		},
		"cleanup resync period at lower bound 1m": {
			args:                    []string{"--cleanup-resync-period=1m"},
			wantManaged:             sets.New[corev1.ResourceName]("nvidia.com/gpu"),
			wantTeardownTimeout:     5 * time.Minute,
			wantCleanupResyncPeriod: time.Minute,
			wantWebhookPort:         9443,
		},
		"cleanup resync period at upper bound 24h": {
			args:                    []string{"--cleanup-resync-period=24h"},
			wantManaged:             sets.New[corev1.ResourceName]("nvidia.com/gpu"),
			wantTeardownTimeout:     5 * time.Minute,
			wantCleanupResyncPeriod: 24 * time.Hour,
			wantWebhookPort:         9443,
		},
		"custom webhook port": {
			args:                    []string{"--webhook-port=8443"},
			wantManaged:             sets.New[corev1.ResourceName]("nvidia.com/gpu"),
			wantTeardownTimeout:     5 * time.Minute,
			wantCleanupResyncPeriod: 10 * time.Minute,
			wantWebhookPort:         8443,
		},
		"webhook port at lower bound 1": {
			args:                    []string{"--webhook-port=1"},
			wantManaged:             sets.New[corev1.ResourceName]("nvidia.com/gpu"),
			wantTeardownTimeout:     5 * time.Minute,
			wantCleanupResyncPeriod: 10 * time.Minute,
			wantWebhookPort:         1,
		},
		"webhook port at upper bound 65535": {
			args:                    []string{"--webhook-port=65535"},
			wantManaged:             sets.New[corev1.ResourceName]("nvidia.com/gpu"),
			wantTeardownTimeout:     5 * time.Minute,
			wantCleanupResyncPeriod: 10 * time.Minute,
			wantWebhookPort:         65535,
		},
		"empty managed resources": {
			args:     []string{"--managed-resources="},
			wantErrs: []error{errInvalidManagedResources},
		},
		"whitespace-only managed resources": {
			args:     []string{"--managed-resources=   "},
			wantErrs: []error{errInvalidManagedResources},
		},
		"trailing comma produces empty entry": {
			args:     []string{"--managed-resources=nvidia.com/gpu,"},
			wantErrs: []error{errInvalidManagedResources},
		},
		"leading comma produces empty entry": {
			args:     []string{"--managed-resources=,nvidia.com/gpu"},
			wantErrs: []error{errInvalidManagedResources},
		},
		"consecutive commas produce empty entry": {
			args:     []string{"--managed-resources=nvidia.com/gpu,,amd.com/gpu"},
			wantErrs: []error{errInvalidManagedResources},
		},
		"more than 8 managed resources": {
			args: []string{
				"--managed-resources=a.io/r1,a.io/r2,a.io/r3,a.io/r4,a.io/r5,a.io/r6,a.io/r7,a.io/r8,a.io/r9",
			},
			wantErrs: []error{errInvalidManagedResources},
		},
		"duplicate managed resources": {
			args:     []string{"--managed-resources=nvidia.com/gpu,nvidia.com/gpu"},
			wantErrs: []error{errInvalidManagedResources},
		},
		"duplicate managed resources with whitespace": {
			args:     []string{"--managed-resources=nvidia.com/gpu, nvidia.com/gpu"},
			wantErrs: []error{errInvalidManagedResources},
		},
		"invalid uppercase domain prefix": {
			args:     []string{"--managed-resources=NVIDIA.COM/gpu"},
			wantErrs: []error{errInvalidManagedResources},
		},
		"invalid empty resource suffix": {
			args:     []string{"--managed-resources=nvidia.com/"},
			wantErrs: []error{errInvalidManagedResources},
		},
		"invalid empty resource prefix": {
			args:     []string{"--managed-resources=/gpu"},
			wantErrs: []error{errInvalidManagedResources},
		},
		"invalid extra slash": {
			args:     []string{"--managed-resources=nvidia.com/gpu/extra"},
			wantErrs: []error{errInvalidManagedResources},
		},
		"invalid whitespace inside resource name": {
			args:     []string{"--managed-resources=nvidia.com/gpu extra"},
			wantErrs: []error{errInvalidManagedResources},
		},
		"standard resource name without domain prefix": {
			args:     []string{"--managed-resources=cpu"},
			wantErrs: []error{errInvalidManagedResources},
		},
		"device name without domain prefix": {
			args:     []string{"--managed-resources=gpu"},
			wantErrs: []error{errInvalidManagedResources},
		},
		"resource name in the kubernetes.io namespace": {
			args:     []string{"--managed-resources=kubernetes.io/gpu"},
			wantErrs: []error{errInvalidManagedResources},
		},
		"resource name with the quota requests prefix": {
			args:     []string{"--managed-resources=requests.nvidia.com/gpu"},
			wantErrs: []error{errInvalidManagedResources},
		},
		"domain prefix too long for the quota resource name": {
			args: []string{
				"--managed-resources=" + strings.Repeat(strings.Repeat("a", 49)+".", 4) + strings.Repeat("a", 50) + "/gpu",
			},
			wantErrs: []error{errInvalidManagedResources},
		},
		"negative teardown timeout": {
			args:     []string{"--teardown-timeout=-1s"},
			wantErrs: []error{errInvalidTeardownTimeout},
		},
		"teardown timeout above 1h": {
			args:     []string{"--teardown-timeout=1h1s"},
			wantErrs: []error{errInvalidTeardownTimeout},
		},
		"negative pending timeout": {
			args:     []string{"--pending-timeout=-1s"},
			wantErrs: []error{errInvalidPendingTimeout},
		},
		"pending timeout below 1m": {
			args:     []string{"--pending-timeout=59s"},
			wantErrs: []error{errInvalidPendingTimeout},
		},
		"pending timeout above 24h": {
			args:     []string{"--pending-timeout=24h1s"},
			wantErrs: []error{errInvalidPendingTimeout},
		},
		"cleanup resync period below 1m": {
			args:     []string{"--cleanup-resync-period=59s"},
			wantErrs: []error{errInvalidCleanupResyncPeriod},
		},
		"cleanup resync period zero": {
			args:     []string{"--cleanup-resync-period=0s"},
			wantErrs: []error{errInvalidCleanupResyncPeriod},
		},
		"cleanup resync period above 24h": {
			args:     []string{"--cleanup-resync-period=24h1s"},
			wantErrs: []error{errInvalidCleanupResyncPeriod},
		},
		"webhook port zero": {
			args:     []string{"--webhook-port=0"},
			wantErrs: []error{errInvalidWebhookPort},
		},
		"negative webhook port": {
			args:     []string{"--webhook-port=-1"},
			wantErrs: []error{errInvalidWebhookPort},
		},
		"webhook port above 65535": {
			args:     []string{"--webhook-port=65536"},
			wantErrs: []error{errInvalidWebhookPort},
		},
		"all flags invalid": {
			args:     []string{"--managed-resources=", "--teardown-timeout=2h", "--pending-timeout=30s", "--cleanup-resync-period=10s"},
			wantErrs: []error{errInvalidManagedResources, errInvalidTeardownTimeout, errInvalidPendingTimeout, errInvalidCleanupResyncPeriod},
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			cfg := New()
			fs := flag.NewFlagSet("test", flag.ContinueOnError)
			fs.SetOutput(io.Discard)
			cfg.AddFlags(fs)

			if err := fs.Parse(tc.args); err != nil {
				t.Fatalf("failed to parse flags: %v", err)
			}

			err := cfg.Validate()
			if len(tc.wantErrs) > 0 {
				for _, wantErr := range tc.wantErrs {
					if diff := cmp.Diff(wantErr, err, cmpopts.EquateErrors()); diff != "" {
						t.Errorf("unexpected Validate() error (-want,+got):\n%s", diff)
					}
				}
				if diff := cmp.Diff(sets.Set[corev1.ResourceName](nil), cfg.ManagedResources); diff != "" {
					t.Errorf("expected ManagedResources to remain nil on validation error (-want,+got):\n%s", diff)
				}
				return
			}
			if diff := cmp.Diff(error(nil), err, cmpopts.EquateErrors()); diff != "" {
				t.Fatalf("unexpected Validate() error (-want,+got):\n%s", diff)
			}

			if diff := cmp.Diff(tc.wantManaged, cfg.ManagedResources); diff != "" {
				t.Errorf("unexpected ManagedResources (-want,+got):\n%s", diff)
			}
			if diff := cmp.Diff(tc.wantTeardownTimeout, cfg.TeardownTimeout); diff != "" {
				t.Errorf("unexpected TeardownTimeout (-want,+got):\n%s", diff)
			}
			wantPendingTimeout := defaultPendingTimeout
			if tc.wantPendingTimeout != nil {
				wantPendingTimeout = *tc.wantPendingTimeout
			}
			if diff := cmp.Diff(wantPendingTimeout, cfg.PendingTimeout); diff != "" {
				t.Errorf("unexpected PendingTimeout (-want,+got):\n%s", diff)
			}
			if diff := cmp.Diff(tc.wantCleanupResyncPeriod, cfg.CleanupResyncPeriod); diff != "" {
				t.Errorf("unexpected CleanupResyncPeriod (-want,+got):\n%s", diff)
			}
			if diff := cmp.Diff(tc.wantWebhookPort, cfg.WebhookPort); diff != "" {
				t.Errorf("unexpected WebhookPort (-want,+got):\n%s", diff)
			}
			wantInternalCert := defaultInternalCert
			if tc.wantInternalCert != nil {
				wantInternalCert = *tc.wantInternalCert
			}
			if diff := cmp.Diff(wantInternalCert, cfg.InternalCertManagement); diff != "" {
				t.Errorf("unexpected InternalCertManagement (-want,+got):\n%s", diff)
			}
		})
	}
}
