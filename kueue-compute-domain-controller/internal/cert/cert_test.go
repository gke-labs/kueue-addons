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

package cert

import (
	"context"
	"crypto/x509"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	"github.com/open-policy-agent/cert-controller/pkg/rotator"
	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func TestBuildCertRotatorConfig(t *testing.T) {
	testCases := map[string]struct {
		opts           Options
		controllerName string
		want           *rotator.CertRotator
	}{
		"bootstrap rotator with the default resource names": {
			opts: Options{
				Namespace:                        "kueue-compute-domain-system",
				WebhookServiceName:               "kueue-compute-domain-webhook-service",
				WebhookSecretName:                "kueue-compute-domain-webhook-server-cert",
				MutatingWebhookConfigurationName: "kueue-compute-domain-mutating-webhook-configuration",
				CertDir:                          "/tmp/k8s-webhook-server/serving-certs",
				CertName:                         "tls.crt",
				KeyName:                          "tls.key",
			},
			controllerName: "cert-rotator-bootstrap",
			want: &rotator.CertRotator{
				SecretKey: types.NamespacedName{
					Namespace: "kueue-compute-domain-system",
					Name:      "kueue-compute-domain-webhook-server-cert",
				},
				CertDir:        "/tmp/k8s-webhook-server/serving-certs",
				CertName:       "tls.crt",
				KeyName:        "tls.key",
				CAName:         "kueue-compute-domain-ca",
				CAOrganization: "kueue-compute-domain",
				DNSName:        "kueue-compute-domain-webhook-service.kueue-compute-domain-system.svc",
				ExtraDNSNames: []string{
					"kueue-compute-domain-webhook-service.kueue-compute-domain-system.svc.cluster.local",
				},
				ControllerName: "cert-rotator-bootstrap",
				Webhooks: []rotator.WebhookInfo{{
					Type: rotator.Mutating,
					Name: "kueue-compute-domain-mutating-webhook-configuration",
				}},
			},
		},
		"custom cert dir and custom resource names": {
			opts: Options{
				Namespace:                        "custom-ns",
				WebhookServiceName:               "custom-webhook-service",
				WebhookSecretName:                "custom-webhook-cert",
				MutatingWebhookConfigurationName: "custom-mutating-webhook",
				CertDir:                          "/custom/certs",
				CertName:                         "server.crt",
				KeyName:                          "server.key",
			},
			controllerName: "cert-rotator",
			want: &rotator.CertRotator{
				SecretKey: types.NamespacedName{
					Namespace: "custom-ns",
					Name:      "custom-webhook-cert",
				},
				CertDir:        "/custom/certs",
				CertName:       "server.crt",
				KeyName:        "server.key",
				CAName:         "kueue-compute-domain-ca",
				CAOrganization: "kueue-compute-domain",
				DNSName:        "custom-webhook-service.custom-ns.svc",
				ExtraDNSNames: []string{
					"custom-webhook-service.custom-ns.svc.cluster.local",
				},
				ControllerName: "cert-rotator",
				Webhooks: []rotator.WebhookInfo{{
					Type: rotator.Mutating,
					Name: "custom-mutating-webhook",
				}},
			},
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			ready := make(chan struct{})
			got := buildCertRotatorConfig(tc.opts, tc.controllerName, ready)

			// cmp compares channels by identity, so this fails for any channel other than
			// the one that the caller passed in.
			if diff := cmp.Diff(ready, got.IsReady); diff != "" {
				t.Errorf("unexpected IsReady channel (-want,+got):\n%s", diff)
			}

			if diff := cmp.Diff(
				tc.want,
				got,
				cmpopts.IgnoreUnexported(rotator.CertRotator{}),
				cmpopts.IgnoreFields(rotator.CertRotator{}, "IsReady"),
			); diff != "" {
				t.Errorf("unexpected rotator config (-want,+got):\n%s", diff)
			}
		})
	}
}

func TestWaitForCerts(t *testing.T) {
	const (
		pollInterval     = 5 * time.Millisecond
		postReadyTimeout = 50 * time.Millisecond
	)

	testCases := map[string]struct {
		cancelCtx         bool
		closeManager      bool
		closeCertsReady   bool
		checkPoll         func(attempt int32) error
		checkRotatorReady func() error
		wantErr           error
	}{
		"certificates ready via rotator": {
			closeCertsReady: true,
			checkPoll: func(int32) error {
				return errMountedCertNotReady
			},
			checkRotatorReady: func() error {
				return nil
			},
		},
		"certificates ready via fixed-interval poll while rotator remains blocked": {
			checkPoll: func(attempt int32) error {
				if attempt < 3 {
					return errMountedCertNotReady
				}
				return nil
			},
			checkRotatorReady: func() error {
				return errors.New("unexpected rotator ready call")
			},
		},
		"missing MutatingWebhookConfiguration fails fast after rotator ready": {
			closeCertsReady: true,
			checkPoll: func(int32) error {
				return errMountedCertNotReady
			},
			checkRotatorReady: func() error {
				return errWebhookConfigurationNotFound
			},
			wantErr: errWebhookConfigurationNotFound,
		},
		"empty CA bundle fails fast after rotator ready": {
			closeCertsReady: true,
			checkPoll: func(int32) error {
				return errMountedCertNotReady
			},
			checkRotatorReady: func() error {
				return errCABundleNotInjected
			},
			wantErr: errCABundleNotInjected,
		},
		"mounted cert lags rotator ready then recovers on poll": {
			closeCertsReady: true,
			checkPoll: func(attempt int32) error {
				if attempt < 2 {
					return errMountedCertNotReady
				}
				return nil
			},
			checkRotatorReady: func() error {
				return errMountedCertNotReady
			},
		},
		"mounted cert stays invalid past post-ready timeout": {
			closeCertsReady: true,
			checkPoll: func(int32) error {
				return errMountedCertNotReady
			},
			checkRotatorReady: func() error {
				return errMountedCertNotReady
			},
			wantErr: errMountedCertNotReady,
		},
		"manager stopped before certificates ready": {
			closeManager: true,
			checkPoll: func(int32) error {
				return errMountedCertNotReady
			},
			checkRotatorReady: func() error {
				return nil
			},
			wantErr: errBootstrapManagerStopped,
		},
		"context canceled before certificates ready": {
			cancelCtx:    true,
			closeManager: true,
			checkPoll: func(int32) error {
				return errMountedCertNotReady
			},
			checkRotatorReady: func() error {
				return nil
			},
			wantErr: context.Canceled,
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.cancelCtx {
				cancel()
			}

			managerStopped := make(chan struct{})
			if tc.closeManager {
				close(managerStopped)
			}
			certsReady := make(chan struct{})
			if tc.closeCertsReady {
				close(certsReady)
			}

			var attempts atomic.Int32
			err := waitForCerts(ctx, managerStopped, certsReady, certWaitConfig{
				pollInterval:     pollInterval,
				postReadyTimeout: postReadyTimeout,
				checkPoll: func(context.Context) error {
					return tc.checkPoll(attempts.Add(1))
				},
				checkRotatorReady: func(context.Context) error {
					return tc.checkRotatorReady()
				},
			})
			if diff := cmp.Diff(tc.wantErr, err, cmpopts.EquateErrors()); diff != "" {
				t.Errorf("unexpected error (-want,+got):\n%s", diff)
			}
		})
	}
}

func TestGetInjectedCABundles(t *testing.T) {
	const (
		configurationName = "kueue-compute-domain-mutating-webhook-configuration"
		firstWebhookName  = "first-webhook.example.com"
		secondWebhookName = "second-webhook.example.com"
	)

	errGetFailed := errors.New("get failed")

	testCases := map[string]struct {
		cancelCtx   bool
		objs        []client.Object
		getErr      error
		wantBundles [][]byte
		wantErr     error
	}{
		"configuration does not exist": {
			wantErr: errWebhookConfigurationNotFound,
		},
		"only a configuration with another name exists": {
			objs: []client.Object{
				webhookConfigWithBundle("other-mutating-webhook-configuration", firstWebhookName, []byte("ca-bundle")),
			},
			wantErr: errWebhookConfigurationNotFound,
		},
		"one webhook with an empty CA bundle": {
			objs: []client.Object{
				&admissionregistrationv1.MutatingWebhookConfiguration{
					Name: configurationName,
					Webhooks: []admissionregistrationv1.MutatingWebhook{
						{
							Name:         firstWebhookName,
							ClientConfig: admissionregistrationv1.WebhookClientConfig{CABundle: []byte("ca-bundle")},
						},
						{
							Name: secondWebhookName,
						},
					},
				},
			},
			wantErr: errCABundleNotInjected,
		},
		"all webhooks have a CA bundle": {
			objs: []client.Object{
				&admissionregistrationv1.MutatingWebhookConfiguration{
					Name: configurationName,
					Webhooks: []admissionregistrationv1.MutatingWebhook{
						{
							Name:         firstWebhookName,
							ClientConfig: admissionregistrationv1.WebhookClientConfig{CABundle: []byte("ca-bundle-1")},
						},
						{
							Name:         secondWebhookName,
							ClientConfig: admissionregistrationv1.WebhookClientConfig{CABundle: []byte("ca-bundle-2")},
						},
					},
				},
			},
			wantBundles: [][]byte{[]byte("ca-bundle-1"), []byte("ca-bundle-2")},
		},
		// A configuration without webhooks has no client that needs a CA bundle, so it passes.
		"configuration without webhooks": {
			objs: []client.Object{
				&admissionregistrationv1.MutatingWebhookConfiguration{
					Name: configurationName,
				},
			},
			wantBundles: [][]byte{},
		},
		"wraps get error": {
			objs: []client.Object{
				webhookConfigWithBundle(configurationName, firstWebhookName, []byte("ca-bundle")),
			},
			getErr:  errGetFailed,
			wantErr: errGetFailed,
		},
		"context canceled": {
			cancelCtx: true,
			wantErr:   context.Canceled,
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.cancelCtx {
				cancel()
			}

			fakeClient := fake.NewClientBuilder().
				WithObjects(tc.objs...).
				WithInterceptorFuncs(interceptor.Funcs{
					Get: func(
						getCtx context.Context,
						c client.WithWatch,
						key client.ObjectKey,
						obj client.Object,
						opts ...client.GetOption,
					) error {
						if tc.getErr != nil {
							return tc.getErr
						}
						return c.Get(getCtx, key, obj, opts...)
					},
				}).
				Build()

			gotBundles, err := getInjectedCABundles(ctx, fakeClient, configurationName)
			if diff := cmp.Diff(tc.wantErr, err, cmpopts.EquateErrors()); diff != "" {
				t.Errorf("unexpected getInjectedCABundles() error (-want,+got):\n%s", diff)
			}
			if diff := cmp.Diff(tc.wantBundles, gotBundles); diff != "" {
				t.Errorf("unexpected CA bundles (-want,+got):\n%s", diff)
			}
		})
	}
}

func TestVerifyBootstrapReady(t *testing.T) {
	const (
		namespace         = "kueue-compute-domain-system"
		serviceName       = "kueue-compute-domain-webhook-service"
		configurationName = "kueue-compute-domain-mutating-webhook-configuration"
		webhookName       = "mpod.compute-domain.kueue-addons.gke.io"
	)

	now := time.Now()
	caBegin := now.Add(-time.Hour)
	caEnd := now.Add(24 * time.Hour)

	primaryCA, primaryCertPEM, primaryKeyPEM := mustCreateSignedPair(t, namespace, serviceName, caBegin, caEnd, caBegin, caEnd)
	otherCA, otherCertPEM, otherKeyPEM := mustCreateSignedPair(t, namespace, serviceName, caBegin, caEnd, caBegin, caEnd)
	wrongDNSCertPEM, wrongDNSKeyPEM := mustCreateSignedPairWithCA(
		t,
		primaryCA,
		"other-ns",
		"other-svc",
		caBegin,
		caEnd,
	)
	expiredCertPEM, expiredKeyPEM := mustCreateSignedPairWithCA(
		t,
		primaryCA,
		namespace,
		serviceName,
		now.Add(-2*time.Hour),
		now.Add(-time.Minute),
	)

	multiCABundle := append(append([]byte(nil), otherCA.CertPEM...), primaryCA.CertPEM...)

	testCases := map[string]struct {
		cancelCtx   bool
		setupFiles  func(t *testing.T, dir string) (certName, keyName string)
		objs        []client.Object
		checkTime   time.Time
		wantErr     error
		wantGetZero bool
	}{
		"valid mounted cert and key match single CA bundle": {
			setupFiles: func(t *testing.T, dir string) (string, string) {
				writeCertPair(t, dir, defaultCertName, defaultKeyName, primaryCertPEM, primaryKeyPEM)
				return defaultCertName, defaultKeyName
			},
			objs: []client.Object{
				webhookConfigWithBundle(configurationName, webhookName, primaryCA.CertPEM),
			},
			checkTime: now,
		},
		"valid mounted cert and key match multi-CA bundle": {
			setupFiles: func(t *testing.T, dir string) (string, string) {
				writeCertPair(t, dir, defaultCertName, defaultKeyName, primaryCertPEM, primaryKeyPEM)
				return defaultCertName, defaultKeyName
			},
			objs: []client.Object{
				webhookConfigWithBundle(configurationName, webhookName, multiCABundle),
			},
			checkTime: now,
		},
		"empty CertName and KeyName fall back to defaults": {
			setupFiles: func(t *testing.T, dir string) (string, string) {
				writeCertPair(t, dir, defaultCertName, defaultKeyName, primaryCertPEM, primaryKeyPEM)
				return "", ""
			},
			objs: []client.Object{
				webhookConfigWithBundle(configurationName, webhookName, primaryCA.CertPEM),
			},
			checkTime: now,
		},
		"custom CertName and KeyName": {
			setupFiles: func(t *testing.T, dir string) (string, string) {
				const (
					customCertName = "custom.crt"
					customKeyName  = "custom.key"
				)
				writeCertPair(t, dir, customCertName, customKeyName, primaryCertPEM, primaryKeyPEM)
				return customCertName, customKeyName
			},
			objs: []client.Object{
				webhookConfigWithBundle(configurationName, webhookName, primaryCA.CertPEM),
			},
			checkTime: now,
		},
		"configuration without webhooks passes for valid cert": {
			setupFiles: func(t *testing.T, dir string) (string, string) {
				writeCertPair(t, dir, defaultCertName, defaultKeyName, primaryCertPEM, primaryKeyPEM)
				return defaultCertName, defaultKeyName
			},
			objs: []client.Object{
				&admissionregistrationv1.MutatingWebhookConfiguration{Name: configurationName},
			},
			checkTime: now,
		},
		"missing cert file skips API lookup and returns not ready": {
			setupFiles: func(t *testing.T, dir string) (string, string) {
				writeCertFile(t, dir, defaultKeyName, primaryKeyPEM)
				return defaultCertName, defaultKeyName
			},
			objs: []client.Object{
				webhookConfigWithBundle(configurationName, webhookName, primaryCA.CertPEM),
			},
			checkTime:   now,
			wantErr:     errMountedCertNotReady,
			wantGetZero: true,
		},
		"missing key file skips API lookup and returns not ready": {
			setupFiles: func(t *testing.T, dir string) (string, string) {
				writeCertFile(t, dir, defaultCertName, primaryCertPEM)
				return defaultCertName, defaultKeyName
			},
			objs: []client.Object{
				webhookConfigWithBundle(configurationName, webhookName, primaryCA.CertPEM),
			},
			checkTime:   now,
			wantErr:     errMountedCertNotReady,
			wantGetZero: true,
		},
		"mismatched cert and key pair": {
			setupFiles: func(t *testing.T, dir string) (string, string) {
				writeCertPair(t, dir, defaultCertName, defaultKeyName, primaryCertPEM, otherKeyPEM)
				return defaultCertName, defaultKeyName
			},
			objs: []client.Object{
				webhookConfigWithBundle(configurationName, webhookName, primaryCA.CertPEM),
			},
			checkTime:   now,
			wantErr:     errMountedCertNotReady,
			wantGetZero: true,
		},
		"expired mounted certificate": {
			setupFiles: func(t *testing.T, dir string) (string, string) {
				writeCertPair(t, dir, defaultCertName, defaultKeyName, expiredCertPEM, expiredKeyPEM)
				return defaultCertName, defaultKeyName
			},
			objs: []client.Object{
				webhookConfigWithBundle(configurationName, webhookName, primaryCA.CertPEM),
			},
			checkTime: now,
			wantErr:   errMountedCertNotReady,
		},
		"wrong DNS name on mounted certificate": {
			setupFiles: func(t *testing.T, dir string) (string, string) {
				writeCertPair(t, dir, defaultCertName, defaultKeyName, wrongDNSCertPEM, wrongDNSKeyPEM)
				return defaultCertName, defaultKeyName
			},
			objs: []client.Object{
				webhookConfigWithBundle(configurationName, webhookName, primaryCA.CertPEM),
			},
			checkTime: now,
			wantErr:   errMountedCertNotReady,
		},
		"mounted certificate signed by untrusted CA": {
			setupFiles: func(t *testing.T, dir string) (string, string) {
				writeCertPair(t, dir, defaultCertName, defaultKeyName, otherCertPEM, otherKeyPEM)
				return defaultCertName, defaultKeyName
			},
			objs: []client.Object{
				webhookConfigWithBundle(configurationName, webhookName, primaryCA.CertPEM),
			},
			checkTime: now,
			wantErr:   errMountedCertNotReady,
		},
		"invalid PEM in webhook CA bundle": {
			setupFiles: func(t *testing.T, dir string) (string, string) {
				writeCertPair(t, dir, defaultCertName, defaultKeyName, primaryCertPEM, primaryKeyPEM)
				return defaultCertName, defaultKeyName
			},
			objs: []client.Object{
				webhookConfigWithBundle(configurationName, webhookName, []byte("not-pem")),
			},
			checkTime: now,
			wantErr:   errCABundleNotInjected,
		},
		"missing MutatingWebhookConfiguration": {
			setupFiles: func(t *testing.T, dir string) (string, string) {
				writeCertPair(t, dir, defaultCertName, defaultKeyName, primaryCertPEM, primaryKeyPEM)
				return defaultCertName, defaultKeyName
			},
			checkTime: now,
			wantErr:   errWebhookConfigurationNotFound,
		},
		"empty CA bundle in MutatingWebhookConfiguration": {
			setupFiles: func(t *testing.T, dir string) (string, string) {
				writeCertPair(t, dir, defaultCertName, defaultKeyName, primaryCertPEM, primaryKeyPEM)
				return defaultCertName, defaultKeyName
			},
			objs: []client.Object{
				webhookConfigWithBundle(configurationName, webhookName, nil),
			},
			checkTime: now,
			wantErr:   errCABundleNotInjected,
		},
		"context canceled": {
			cancelCtx: true,
			setupFiles: func(t *testing.T, dir string) (string, string) {
				writeCertPair(t, dir, defaultCertName, defaultKeyName, primaryCertPEM, primaryKeyPEM)
				return defaultCertName, defaultKeyName
			},
			objs: []client.Object{
				webhookConfigWithBundle(configurationName, webhookName, primaryCA.CertPEM),
			},
			checkTime:   now,
			wantErr:     context.Canceled,
			wantGetZero: true,
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.cancelCtx {
				cancel()
			}

			dir := t.TempDir()
			certName, keyName := tc.setupFiles(t, dir)

			var getCalls atomic.Int32
			fakeClient := fake.NewClientBuilder().
				WithObjects(tc.objs...).
				WithInterceptorFuncs(interceptor.Funcs{
					Get: func(
						getCtx context.Context,
						c client.WithWatch,
						key client.ObjectKey,
						obj client.Object,
						opts ...client.GetOption,
					) error {
						getCalls.Add(1)
						return c.Get(getCtx, key, obj, opts...)
					},
				}).
				Build()

			opts := Options{
				Namespace:                        namespace,
				WebhookServiceName:               serviceName,
				MutatingWebhookConfigurationName: configurationName,
				CertDir:                          dir,
				CertName:                         certName,
				KeyName:                          keyName,
			}

			err := verifyBootstrapReady(ctx, fakeClient, opts, tc.checkTime)
			if diff := cmp.Diff(tc.wantErr, err, cmpopts.EquateErrors()); diff != "" {
				t.Errorf("unexpected verifyBootstrapReady() error (-want,+got):\n%s", diff)
			}
			if tc.wantGetZero && getCalls.Load() != 0 {
				t.Errorf("expected zero API Get calls, got %d", getCalls.Load())
			}
		})
	}
}

func TestVerifyAfterRotatorReady(t *testing.T) {
	const (
		namespace         = "kueue-compute-domain-system"
		serviceName       = "kueue-compute-domain-webhook-service"
		configurationName = "kueue-compute-domain-mutating-webhook-configuration"
		webhookName       = "mpod.compute-domain.kueue-addons.gke.io"
	)

	now := time.Now()
	caBegin := now.Add(-time.Hour)
	caEnd := now.Add(24 * time.Hour)
	primaryCA, primaryCertPEM, primaryKeyPEM := mustCreateSignedPair(t, namespace, serviceName, caBegin, caEnd, caBegin, caEnd)

	testCases := map[string]struct {
		mountPair bool
		objs      []client.Object
		wantErr   error
	}{
		"missing MutatingWebhookConfiguration fails even when key file is absent": {
			mountPair: false,
			wantErr:   errWebhookConfigurationNotFound,
		},
		"empty CA bundle fails even when cert files are absent": {
			mountPair: false,
			objs: []client.Object{
				webhookConfigWithBundle(configurationName, webhookName, nil),
			},
			wantErr: errCABundleNotInjected,
		},
		"injected CA bundle without mounted cert files returns mounted cert not ready": {
			mountPair: false,
			objs: []client.Object{
				webhookConfigWithBundle(configurationName, webhookName, primaryCA.CertPEM),
			},
			wantErr: errMountedCertNotReady,
		},
		"injected CA bundle and matching mounted cert passes": {
			mountPair: true,
			objs: []client.Object{
				webhookConfigWithBundle(configurationName, webhookName, primaryCA.CertPEM),
			},
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			if tc.mountPair {
				writeCertPair(t, dir, defaultCertName, defaultKeyName, primaryCertPEM, primaryKeyPEM)
			}

			fakeClient := fake.NewClientBuilder().WithObjects(tc.objs...).Build()
			opts := Options{
				Namespace:                        namespace,
				WebhookServiceName:               serviceName,
				MutatingWebhookConfigurationName: configurationName,
				CertDir:                          dir,
				CertName:                         defaultCertName,
				KeyName:                          defaultKeyName,
			}

			err := verifyAfterRotatorReady(t.Context(), fakeClient, opts, now)
			if diff := cmp.Diff(tc.wantErr, err, cmpopts.EquateErrors()); diff != "" {
				t.Errorf("unexpected verifyAfterRotatorReady() error (-want,+got):\n%s", diff)
			}
		})
	}
}

func mustCreateSignedPair(
	t *testing.T,
	namespace, serviceName string,
	caBegin, caEnd, certBegin, certEnd time.Time,
) (*rotator.KeyPairArtifacts, []byte, []byte) {
	t.Helper()

	cr := &rotator.CertRotator{
		CAName:         caName,
		CAOrganization: caOrganization,
	}
	ca, err := cr.CreateCACert(caBegin, caEnd)
	if err != nil {
		t.Fatalf("CreateCACert() failed: %v", err)
	}
	certPEM, keyPEM := mustCreateSignedPairWithCA(t, ca, namespace, serviceName, certBegin, certEnd)
	return ca, certPEM, keyPEM
}

func mustCreateSignedPairWithCA(
	t *testing.T,
	ca *rotator.KeyPairArtifacts,
	namespace, serviceName string,
	certBegin, certEnd time.Time,
) ([]byte, []byte) {
	t.Helper()

	baseRotator := buildCertRotatorConfig(Options{
		Namespace:          namespace,
		WebhookServiceName: serviceName,
	}, "test-rotator", nil)

	// buildCertRotatorConfig leaves ExtKeyUsages nil (AddRotator sets the default), so initialize
	// ServerAuth explicitly here when calling CreateCertPEM directly.
	extUsages := []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
	cr := &rotator.CertRotator{
		DNSName:       baseRotator.DNSName,
		ExtraDNSNames: baseRotator.ExtraDNSNames,
		ExtKeyUsages:  &extUsages,
	}

	certPEM, keyPEM, err := cr.CreateCertPEM(ca, certBegin, certEnd)
	if err != nil {
		t.Fatalf("CreateCertPEM() failed: %v", err)
	}
	return certPEM, keyPEM
}

func writeCertPair(t *testing.T, dir, certName, keyName string, certPEM, keyPEM []byte) {
	t.Helper()
	writeCertFile(t, dir, certName, certPEM)
	writeCertFile(t, dir, keyName, keyPEM)
}

func writeCertFile(t *testing.T, dir, fileName string, data []byte) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, fileName), data, 0o600); err != nil {
		t.Fatalf("os.WriteFile(%q) failed: %v", fileName, err)
	}
}

func webhookConfigWithBundle(name, webhookName string, caBundle []byte) *admissionregistrationv1.MutatingWebhookConfiguration {
	return &admissionregistrationv1.MutatingWebhookConfiguration{
		Name: name,
		Webhooks: []admissionregistrationv1.MutatingWebhook{{
			Name: webhookName,
			ClientConfig: admissionregistrationv1.WebhookClientConfig{
				CABundle: caBundle,
			},
		}},
	}
}
