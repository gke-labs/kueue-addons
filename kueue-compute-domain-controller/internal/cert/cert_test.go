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
		pollInterval            = 5 * time.Millisecond
		defaultPostReadyTimeout = 5 * time.Second
		shortPostReadyTimeout   = 20 * time.Millisecond
	)

	errPollFailed := errors.New("poll failed")

	testCases := map[string]struct {
		cancelCtx            bool
		closeManager         bool
		closeCertsReady      bool
		postReadyTimeout     time.Duration
		pollSucceedAtAttempt int32
		pollErr              error
		rotatorReadyErr      error
		forbidRotatorReady   bool
		wantErr              error
	}{
		"certificates ready via rotator": {
			closeCertsReady: true,
		},
		"certificates ready via fixed-interval poll while rotator remains blocked": {
			pollSucceedAtAttempt: 3,
			forbidRotatorReady:   true,
		},
		"poll propagates unexpected error": {
			pollErr:            errPollFailed,
			forbidRotatorReady: true,
			wantErr:            errPollFailed,
		},
		"missing MutatingWebhookConfiguration fails fast after rotator ready": {
			closeCertsReady: true,
			rotatorReadyErr: errWebhookConfigurationNotFound,
			wantErr:         errWebhookConfigurationNotFound,
		},
		"empty CA bundle fails fast after rotator ready": {
			closeCertsReady: true,
			rotatorReadyErr: errCABundleNotInjected,
			wantErr:         errCABundleNotInjected,
		},
		"mounted cert lags rotator ready then recovers on poll": {
			closeCertsReady:      true,
			pollSucceedAtAttempt: 2,
			rotatorReadyErr:      errMountedCertNotReady,
		},
		"mounted cert stays invalid past post-ready timeout": {
			closeCertsReady:  true,
			postReadyTimeout: shortPostReadyTimeout,
			rotatorReadyErr:  errMountedCertNotReady,
			wantErr:          errMountedCertNotReady,
		},
		"manager stopped before certificates ready": {
			closeManager: true,
			wantErr:      errBootstrapManagerStopped,
		},
		"context canceled before certificates ready": {
			cancelCtx:    true,
			closeManager: true,
			wantErr:      context.Canceled,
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

			postReadyTimeout := tc.postReadyTimeout
			if postReadyTimeout == 0 {
				postReadyTimeout = defaultPostReadyTimeout
			}

			var attempts atomic.Int32
			err := waitForCerts(ctx, managerStopped, certsReady, certWaitConfig{
				pollInterval:     pollInterval,
				postReadyTimeout: postReadyTimeout,
				checkPoll: func(context.Context) (bool, error) {
					attempt := attempts.Add(1)
					if tc.pollErr != nil {
						return false, tc.pollErr
					}
					if tc.pollSucceedAtAttempt > 0 && attempt >= tc.pollSucceedAtAttempt {
						return true, nil
					}
					return false, nil
				},
				checkRotatorReady: func(context.Context) error {
					if tc.forbidRotatorReady {
						return errors.New("unexpected rotator ready call")
					}
					return tc.rotatorReadyErr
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
		customCertName    = "custom.crt"
		customKeyName     = "custom.key"
	)

	errGetFailed := errors.New("get failed")

	now := time.Now()
	caBegin := now.Add(-time.Hour)
	caEnd := now.Add(24 * time.Hour)

	primaryCA := mustCreateCA(t, caBegin, caEnd)
	primaryCertPEM, primaryKeyPEM := mustCreateSignedPairWithCA(t, primaryCA, namespace, serviceName, caBegin, caEnd)
	otherCA := mustCreateCA(t, caBegin, caEnd)
	otherCertPEM, otherKeyPEM := mustCreateSignedPairWithCA(t, otherCA, namespace, serviceName, caBegin, caEnd)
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
		files       map[string][]byte
		certName    string
		keyName     string
		objs        []client.Object
		getErr      error
		checkTime   time.Time
		wantReady   bool
		wantErr     error
		wantGetZero bool
	}{
		"valid mounted cert and key match single CA bundle": {
			files: map[string][]byte{
				defaultCertName: primaryCertPEM,
				defaultKeyName:  primaryKeyPEM,
			},
			certName: defaultCertName,
			keyName:  defaultKeyName,
			objs: []client.Object{
				webhookConfigWithBundle(configurationName, webhookName, primaryCA.CertPEM),
			},
			checkTime: now,
			wantReady: true,
		},
		"valid mounted cert and key match multi-CA bundle": {
			files: map[string][]byte{
				defaultCertName: primaryCertPEM,
				defaultKeyName:  primaryKeyPEM,
			},
			certName: defaultCertName,
			keyName:  defaultKeyName,
			objs: []client.Object{
				webhookConfigWithBundle(configurationName, webhookName, multiCABundle),
			},
			checkTime: now,
			wantReady: true,
		},
		"empty CertName and KeyName fall back to defaults": {
			files: map[string][]byte{
				defaultCertName: primaryCertPEM,
				defaultKeyName:  primaryKeyPEM,
			},
			objs: []client.Object{
				webhookConfigWithBundle(configurationName, webhookName, primaryCA.CertPEM),
			},
			checkTime: now,
			wantReady: true,
		},
		"custom CertName and KeyName": {
			files: map[string][]byte{
				customCertName: primaryCertPEM,
				customKeyName:  primaryKeyPEM,
			},
			certName: customCertName,
			keyName:  customKeyName,
			objs: []client.Object{
				webhookConfigWithBundle(configurationName, webhookName, primaryCA.CertPEM),
			},
			checkTime: now,
			wantReady: true,
		},
		"configuration without webhooks passes for valid cert": {
			files: map[string][]byte{
				defaultCertName: primaryCertPEM,
				defaultKeyName:  primaryKeyPEM,
			},
			certName: defaultCertName,
			keyName:  defaultKeyName,
			objs: []client.Object{
				&admissionregistrationv1.MutatingWebhookConfiguration{Name: configurationName},
			},
			checkTime: now,
			wantReady: true,
		},
		"missing cert file skips API lookup and returns not ready": {
			files: map[string][]byte{
				defaultKeyName: primaryKeyPEM,
			},
			certName: defaultCertName,
			keyName:  defaultKeyName,
			objs: []client.Object{
				webhookConfigWithBundle(configurationName, webhookName, primaryCA.CertPEM),
			},
			checkTime:   now,
			wantGetZero: true,
		},
		"missing key file skips API lookup and returns not ready": {
			files: map[string][]byte{
				defaultCertName: primaryCertPEM,
			},
			certName: defaultCertName,
			keyName:  defaultKeyName,
			objs: []client.Object{
				webhookConfigWithBundle(configurationName, webhookName, primaryCA.CertPEM),
			},
			checkTime:   now,
			wantGetZero: true,
		},
		"mismatched cert and key pair": {
			files: map[string][]byte{
				defaultCertName: primaryCertPEM,
				defaultKeyName:  otherKeyPEM,
			},
			certName: defaultCertName,
			keyName:  defaultKeyName,
			objs: []client.Object{
				webhookConfigWithBundle(configurationName, webhookName, primaryCA.CertPEM),
			},
			checkTime:   now,
			wantGetZero: true,
		},
		"expired mounted certificate": {
			files: map[string][]byte{
				defaultCertName: expiredCertPEM,
				defaultKeyName:  expiredKeyPEM,
			},
			certName: defaultCertName,
			keyName:  defaultKeyName,
			objs: []client.Object{
				webhookConfigWithBundle(configurationName, webhookName, primaryCA.CertPEM),
			},
			checkTime: now,
		},
		"wrong DNS name on mounted certificate": {
			files: map[string][]byte{
				defaultCertName: wrongDNSCertPEM,
				defaultKeyName:  wrongDNSKeyPEM,
			},
			certName: defaultCertName,
			keyName:  defaultKeyName,
			objs: []client.Object{
				webhookConfigWithBundle(configurationName, webhookName, primaryCA.CertPEM),
			},
			checkTime: now,
		},
		"mounted certificate signed by untrusted CA": {
			files: map[string][]byte{
				defaultCertName: otherCertPEM,
				defaultKeyName:  otherKeyPEM,
			},
			certName: defaultCertName,
			keyName:  defaultKeyName,
			objs: []client.Object{
				webhookConfigWithBundle(configurationName, webhookName, primaryCA.CertPEM),
			},
			checkTime: now,
		},
		"invalid PEM in webhook CA bundle": {
			files: map[string][]byte{
				defaultCertName: primaryCertPEM,
				defaultKeyName:  primaryKeyPEM,
			},
			certName: defaultCertName,
			keyName:  defaultKeyName,
			objs: []client.Object{
				webhookConfigWithBundle(configurationName, webhookName, []byte("not-pem")),
			},
			checkTime: now,
		},
		"missing MutatingWebhookConfiguration returns not ready": {
			files: map[string][]byte{
				defaultCertName: primaryCertPEM,
				defaultKeyName:  primaryKeyPEM,
			},
			certName:  defaultCertName,
			keyName:   defaultKeyName,
			checkTime: now,
		},
		"empty CA bundle in MutatingWebhookConfiguration returns not ready": {
			files: map[string][]byte{
				defaultCertName: primaryCertPEM,
				defaultKeyName:  primaryKeyPEM,
			},
			certName: defaultCertName,
			keyName:  defaultKeyName,
			objs: []client.Object{
				webhookConfigWithBundle(configurationName, webhookName, nil),
			},
			checkTime: now,
		},
		"wraps API get error": {
			files: map[string][]byte{
				defaultCertName: primaryCertPEM,
				defaultKeyName:  primaryKeyPEM,
			},
			certName: defaultCertName,
			keyName:  defaultKeyName,
			objs: []client.Object{
				webhookConfigWithBundle(configurationName, webhookName, primaryCA.CertPEM),
			},
			getErr:    errGetFailed,
			checkTime: now,
			wantErr:   errGetFailed,
		},
		"context canceled": {
			cancelCtx: true,
			files: map[string][]byte{
				defaultCertName: primaryCertPEM,
				defaultKeyName:  primaryKeyPEM,
			},
			certName: defaultCertName,
			keyName:  defaultKeyName,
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
			for fileName, data := range tc.files {
				if err := os.WriteFile(filepath.Join(dir, fileName), data, 0o600); err != nil {
					t.Fatalf("os.WriteFile(%q) failed: %v", fileName, err)
				}
			}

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
						if tc.getErr != nil {
							return tc.getErr
						}
						return c.Get(getCtx, key, obj, opts...)
					},
				}).
				Build()

			opts := Options{
				Namespace:                        namespace,
				WebhookServiceName:               serviceName,
				MutatingWebhookConfigurationName: configurationName,
				CertDir:                          dir,
				CertName:                         tc.certName,
				KeyName:                          tc.keyName,
			}

			gotReady, err := verifyBootstrapReady(ctx, fakeClient, opts, tc.checkTime)
			if diff := cmp.Diff(tc.wantErr, err, cmpopts.EquateErrors()); diff != "" {
				t.Errorf("unexpected verifyBootstrapReady() error (-want,+got):\n%s", diff)
			}
			if gotReady != tc.wantReady {
				t.Errorf("unexpected verifyBootstrapReady() ready = %v, want %v", gotReady, tc.wantReady)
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

	errGetFailed := errors.New("get failed")

	now := time.Now()
	caBegin := now.Add(-time.Hour)
	caEnd := now.Add(24 * time.Hour)
	primaryCA := mustCreateCA(t, caBegin, caEnd)
	primaryCertPEM, primaryKeyPEM := mustCreateSignedPairWithCA(t, primaryCA, namespace, serviceName, caBegin, caEnd)
	otherCA := mustCreateCA(t, caBegin, caEnd)
	otherCertPEM, otherKeyPEM := mustCreateSignedPairWithCA(t, otherCA, namespace, serviceName, caBegin, caEnd)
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

	testCases := map[string]struct {
		files   map[string][]byte
		objs    []client.Object
		getErr  error
		wantErr error
	}{
		"missing MutatingWebhookConfiguration fails even when key file is absent": {
			wantErr: errWebhookConfigurationNotFound,
		},
		"empty CA bundle fails even when cert files are absent": {
			objs: []client.Object{
				webhookConfigWithBundle(configurationName, webhookName, nil),
			},
			wantErr: errCABundleNotInjected,
		},
		"wraps API get error": {
			objs: []client.Object{
				webhookConfigWithBundle(configurationName, webhookName, primaryCA.CertPEM),
			},
			getErr:  errGetFailed,
			wantErr: errGetFailed,
		},
		"injected CA bundle without mounted cert files returns mounted cert not ready": {
			objs: []client.Object{
				webhookConfigWithBundle(configurationName, webhookName, primaryCA.CertPEM),
			},
			wantErr: errMountedCertNotReady,
		},
		"expired mounted certificate returns mounted cert not ready": {
			files: map[string][]byte{
				defaultCertName: expiredCertPEM,
				defaultKeyName:  expiredKeyPEM,
			},
			objs: []client.Object{
				webhookConfigWithBundle(configurationName, webhookName, primaryCA.CertPEM),
			},
			wantErr: errMountedCertNotReady,
		},
		"wrong DNS name returns mounted cert not ready": {
			files: map[string][]byte{
				defaultCertName: wrongDNSCertPEM,
				defaultKeyName:  wrongDNSKeyPEM,
			},
			objs: []client.Object{
				webhookConfigWithBundle(configurationName, webhookName, primaryCA.CertPEM),
			},
			wantErr: errMountedCertNotReady,
		},
		"untrusted CA returns mounted cert not ready": {
			files: map[string][]byte{
				defaultCertName: otherCertPEM,
				defaultKeyName:  otherKeyPEM,
			},
			objs: []client.Object{
				webhookConfigWithBundle(configurationName, webhookName, primaryCA.CertPEM),
			},
			wantErr: errMountedCertNotReady,
		},
		"invalid PEM CA bundle returns CA bundle not injected": {
			files: map[string][]byte{
				defaultCertName: primaryCertPEM,
				defaultKeyName:  primaryKeyPEM,
			},
			objs: []client.Object{
				webhookConfigWithBundle(configurationName, webhookName, []byte("not-pem")),
			},
			wantErr: errCABundleNotInjected,
		},
		"injected CA bundle and matching mounted cert passes": {
			files: map[string][]byte{
				defaultCertName: primaryCertPEM,
				defaultKeyName:  primaryKeyPEM,
			},
			objs: []client.Object{
				webhookConfigWithBundle(configurationName, webhookName, primaryCA.CertPEM),
			},
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			for fileName, data := range tc.files {
				if err := os.WriteFile(filepath.Join(dir, fileName), data, 0o600); err != nil {
					t.Fatalf("os.WriteFile(%q) failed: %v", fileName, err)
				}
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

func mustCreateCA(t *testing.T, begin, end time.Time) *rotator.KeyPairArtifacts {
	t.Helper()

	cr := &rotator.CertRotator{
		CAName:         caName,
		CAOrganization: caOrganization,
	}
	ca, err := cr.CreateCACert(begin, end)
	if err != nil {
		t.Fatalf("CreateCACert() failed: %v", err)
	}
	return ca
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
