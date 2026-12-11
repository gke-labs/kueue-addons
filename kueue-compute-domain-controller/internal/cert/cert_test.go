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
	"errors"
	"testing"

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
	closed := make(chan struct{})
	close(closed)
	open := make(chan struct{})

	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()

	testCases := map[string]struct {
		ctx            context.Context
		managerStopped chan struct{}
		certsReady     chan struct{}
		wantErr        error
	}{
		"certificates ready": {
			ctx:            context.Background(),
			managerStopped: open,
			certsReady:     closed,
		},
		"manager stopped before certificates ready": {
			ctx:            context.Background(),
			managerStopped: closed,
			certsReady:     open,
			wantErr:        errBootstrapManagerStopped,
		},
		"context canceled before certificates ready": {
			ctx:            canceledCtx,
			managerStopped: closed,
			certsReady:     open,
			wantErr:        context.Canceled,
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			err := waitForCerts(tc.ctx, tc.managerStopped, tc.certsReady)
			if diff := cmp.Diff(tc.wantErr, err, cmpopts.EquateErrors()); diff != "" {
				t.Errorf("unexpected error (-want,+got):\n%s", diff)
			}
		})
	}
}

func TestVerifyCABundleInjected(t *testing.T) {
	const (
		configurationName = "kueue-compute-domain-mutating-webhook-configuration"
		firstWebhookName  = "first-webhook.example.com"
		secondWebhookName = "second-webhook.example.com"
	)

	errGetFailed := errors.New("get failed")

	testCases := map[string]struct {
		objs    []client.Object
		getErr  error
		wantErr error
	}{
		"configuration does not exist": {
			wantErr: errWebhookConfigurationNotFound,
		},
		"only a configuration with another name exists": {
			objs: []client.Object{
				&admissionregistrationv1.MutatingWebhookConfiguration{
					Name: "other-mutating-webhook-configuration",
					Webhooks: []admissionregistrationv1.MutatingWebhook{{
						Name:         firstWebhookName,
						ClientConfig: admissionregistrationv1.WebhookClientConfig{CABundle: []byte("ca-bundle")},
					}},
				},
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
							ClientConfig: admissionregistrationv1.WebhookClientConfig{CABundle: []byte("ca-bundle")},
						},
						{
							Name:         secondWebhookName,
							ClientConfig: admissionregistrationv1.WebhookClientConfig{CABundle: []byte("ca-bundle")},
						},
					},
				},
			},
		},
		// A configuration without webhooks has no client that needs a CA bundle, so it passes.
		"configuration without webhooks": {
			objs: []client.Object{
				&admissionregistrationv1.MutatingWebhookConfiguration{
					Name: configurationName,
				},
			},
		},
		"wraps get error": {
			objs: []client.Object{
				&admissionregistrationv1.MutatingWebhookConfiguration{
					Name: configurationName,
					Webhooks: []admissionregistrationv1.MutatingWebhook{{
						Name:         firstWebhookName,
						ClientConfig: admissionregistrationv1.WebhookClientConfig{CABundle: []byte("ca-bundle")},
					}},
				},
			},
			getErr:  errGetFailed,
			wantErr: errGetFailed,
		},
	}

	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			fakeClient := fake.NewClientBuilder().
				WithObjects(tc.objs...).
				WithInterceptorFuncs(interceptor.Funcs{
					Get: func(
						ctx context.Context,
						c client.WithWatch,
						key client.ObjectKey,
						obj client.Object,
						opts ...client.GetOption,
					) error {
						if tc.getErr != nil {
							return tc.getErr
						}
						return c.Get(ctx, key, obj, opts...)
					},
				}).
				Build()

			err := verifyCABundleInjected(t.Context(), fakeClient, configurationName)
			if diff := cmp.Diff(tc.wantErr, err, cmpopts.EquateErrors()); diff != "" {
				t.Errorf("unexpected verifyCABundleInjected() error (-want,+got):\n%s", diff)
			}
		})
	}
}
