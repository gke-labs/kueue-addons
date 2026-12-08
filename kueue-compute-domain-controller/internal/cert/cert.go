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

// Package cert manages self-signed TLS certificates and webhook CA bundle injection
// via open-policy-agent/cert-controller, as an alternative to cert-manager.
//
// Startup runs in two phases: BootstrapCerts starts a temporary manager to populate
// the serving Secret, wait for kubelet to mount the cert files, and inject the CA
// bundle before the main manager's webhook server starts; ManageCerts then attaches
// the rotator to the main manager for ongoing rotation.
package cert

import (
	"context"
	"errors"
	"fmt"

	"github.com/open-policy-agent/cert-controller/pkg/rotator"
	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
)

const (
	caName         = "kueue-compute-domain-ca"
	caOrganization = "kueue-compute-domain"

	// DefaultCertDir is the default directory where webhook TLS certificates are mounted.
	DefaultCertDir = "/tmp/k8s-webhook-server/serving-certs"
)

var (
	errBootstrapManagerStopped      = errors.New("bootstrap manager stopped before certificates were ready")
	errWebhookConfigurationNotFound = errors.New("MutatingWebhookConfiguration not found")
	errCABundleNotInjected          = errors.New("CA bundle not injected into MutatingWebhookConfiguration")
)

// The webhook configuration and secret resourceNames are deliberately unprefixed: kustomize
// rewrites them via namePrefix using config/default/webhook_name_reference.yaml (for
// MutatingWebhookConfiguration) and kustomize's built-in Secret nameReference (for Secret).
// list and watch cannot be name-scoped by RBAC and the rotator's informers need them, hence
// the separate unscoped rules. Secret permissions are namespace-scoped to the controller
// namespace.
// +kubebuilder:rbac:groups="admissionregistration.k8s.io",resources=mutatingwebhookconfigurations,verbs=list;watch
// +kubebuilder:rbac:groups="admissionregistration.k8s.io",resources=mutatingwebhookconfigurations,resourceNames=mutating-webhook-configuration,verbs=get;update
// +kubebuilder:rbac:namespace=system,groups="",resources=secrets,verbs=list;watch
// +kubebuilder:rbac:namespace=system,groups="",resources=secrets,resourceNames=webhook-server-cert,verbs=get;update

// Options configures the internal webhook certificate rotator.
type Options struct {
	Namespace                        string
	WebhookServiceName               string
	WebhookSecretName                string
	MutatingWebhookConfigurationName string
	CertDir                          string
	CertName                         string
	KeyName                          string
	HealthProbeBindAddress           string
}

// BootstrapCerts runs a minimal manager to generate webhook TLS certificates, wait for them
// to be mounted in CertDir, and inject the CA bundle into the MutatingWebhookConfiguration
// before the main manager starts. It returns an error when the MutatingWebhookConfiguration
// does not exist or one of its webhooks has no CA bundle after the rotator reports ready.
func BootstrapCerts(ctx context.Context, kubeConfig *rest.Config, opts Options) error {
	log := ctrl.LoggerFrom(ctx).WithName("cert-bootstrap")

	log.V(1).Info("Creating bootstrap manager for certificate generation")
	bootstrapMgr, err := ctrl.NewManager(kubeConfig, ctrl.Options{
		Metrics: metricsserver.Options{
			BindAddress: "0",
		},
		HealthProbeBindAddress: opts.HealthProbeBindAddress,
	})
	if err != nil {
		return fmt.Errorf("unable to create bootstrap manager: %w", err)
	}

	if err := bootstrapMgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		return fmt.Errorf("unable to set up health check for bootstrap manager: %w", err)
	}

	// The rotator reports ready even when the MutatingWebhookConfiguration does not exist, so
	// BootstrapCerts reads the object back through this uncached client before it succeeds.
	apiReader, err := client.New(kubeConfig, client.Options{})
	if err != nil {
		return fmt.Errorf("unable to create client for CA bundle verification: %w", err)
	}

	certsReady := make(chan struct{})
	rotatorConfig := buildCertRotatorConfig(opts, "cert-rotator-bootstrap", certsReady)
	if err := rotator.AddRotator(bootstrapMgr, rotatorConfig); err != nil {
		return fmt.Errorf("unable to add cert rotator to bootstrap manager: %w", err)
	}

	bootstrapCtx, bootstrapCancel := context.WithCancel(ctx)
	defer bootstrapCancel()

	var startErr error
	managerStopped := make(chan struct{})
	go func() {
		defer close(managerStopped)
		log.V(1).Info("Starting bootstrap manager")
		if err := bootstrapMgr.Start(bootstrapCtx); err != nil {
			startErr = err
			log.Error(err, "Bootstrap manager failed")
		}
	}()

	log.V(1).Info("Waiting for certificate generation and CA injection to complete")
	if err := waitForCerts(ctx, managerStopped, certsReady); err != nil {
		bootstrapCancel()
		<-managerStopped
		if startErr != nil {
			return fmt.Errorf("%w: %w", err, startErr)
		}
		return err
	}

	log.V(1).Info("Verifying CA bundle injection")
	if err := verifyCABundleInjected(ctx, apiReader, opts.MutatingWebhookConfigurationName); err != nil {
		bootstrapCancel()
		<-managerStopped
		return err
	}
	log.V(1).Info("Certificates ready and CA bundle injected")

	log.V(1).Info("Stopping bootstrap manager")
	bootstrapCancel()

	log.V(1).Info("Waiting for bootstrap manager to stop")
	<-managerStopped

	log.V(1).Info("Certificate bootstrap complete")
	return nil
}

// waitForCerts returns once certsReady is closed. The rotator stops the manager
// when it runs out of retries without closing certsReady, so a stopped manager is an error.
func waitForCerts(ctx context.Context, managerStopped <-chan struct{}, certsReady <-chan struct{}) error {
	select {
	case <-certsReady:
		return nil
	case <-managerStopped:
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("context canceled before certificates were ready: %w", err)
		}
		return errBootstrapManagerStopped
	}
}

// verifyCABundleInjected returns an error when the MutatingWebhookConfiguration with the
// given name does not exist or one of its webhooks has an empty CA bundle.
//
// A configuration without webhooks passes: the API server calls no webhook through it, so
// no client needs a CA bundle. The rotator also treats such a configuration as injected.
func verifyCABundleInjected(ctx context.Context, reader client.Reader, name string) error {
	webhookConfiguration := &admissionregistrationv1.MutatingWebhookConfiguration{}
	if err := reader.Get(ctx, client.ObjectKey{Name: name}, webhookConfiguration); err != nil {
		if apierrors.IsNotFound(err) {
			return fmt.Errorf("%w: %q", errWebhookConfigurationNotFound, name)
		}
		return fmt.Errorf("unable to get MutatingWebhookConfiguration %q: %w", name, err)
	}
	for i := range webhookConfiguration.Webhooks {
		webhook := &webhookConfiguration.Webhooks[i]
		if len(webhook.ClientConfig.CABundle) == 0 {
			return fmt.Errorf("%w: %q, webhook %q", errCABundleNotInjected, name, webhook.Name)
		}
	}
	return nil
}

// ManageCerts adds the internal certificate rotator to the main manager for ongoing rotation.
func ManageCerts(mgr ctrl.Manager, opts Options) error {
	rotatorReady := make(chan struct{})
	rotatorConfig := buildCertRotatorConfig(opts, "cert-rotator", rotatorReady)
	if err := rotator.AddRotator(mgr, rotatorConfig); err != nil {
		return fmt.Errorf("unable to add cert rotator to manager: %w", err)
	}
	return nil
}

func buildCertRotatorConfig(opts Options, controllerName string, certsReady chan struct{}) *rotator.CertRotator {
	dnsName := fmt.Sprintf("%s.%s.svc", opts.WebhookServiceName, opts.Namespace)

	return &rotator.CertRotator{
		SecretKey: types.NamespacedName{
			Namespace: opts.Namespace,
			Name:      opts.WebhookSecretName,
		},
		CertDir:        opts.CertDir,
		CertName:       opts.CertName,
		KeyName:        opts.KeyName,
		CAName:         caName,
		CAOrganization: caOrganization,
		DNSName:        dnsName,
		ExtraDNSNames: []string{
			dnsName + ".cluster.local",
		},
		IsReady:        certsReady,
		ControllerName: controllerName,
		Webhooks: []rotator.WebhookInfo{{
			Type: rotator.Mutating,
			Name: opts.MutatingWebhookConfigurationName,
		}},
		RequireLeaderElection: false,
	}
}
