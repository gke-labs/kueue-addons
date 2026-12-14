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
// the rotator to the main manager for ongoing rotation. BootstrapCerts polls the
// mounted files and MutatingWebhookConfiguration at a fixed interval rather than
// waiting solely on cert-controller's uncapped backoff in ensureCertsMounted.
package cert

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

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

	defaultCertName      = "tls.crt"
	defaultKeyName       = "tls.key"
	certPollInterval     = time.Second
	postReadyMountWindow = 3 * time.Minute
)

var (
	errBootstrapManagerStopped      = errors.New("bootstrap manager stopped before certificates were ready")
	errWebhookConfigurationNotFound = errors.New("MutatingWebhookConfiguration not found")
	errCABundleNotInjected          = errors.New("CA bundle not injected into MutatingWebhookConfiguration")
	errMountedCertNotReady          = errors.New("mounted webhook certificate is not ready")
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

// BootstrapCerts ensures webhook TLS certificates are mounted in CertDir and the CA bundle
// is injected into the MutatingWebhookConfiguration before the main manager starts. When
// the mounted certificates and CA bundle are not ready yet, it runs a minimal manager to
// generate and inject them and polls at a short fixed interval so kubelet projection delays
// do not hit cert-controller's uncapped mount backoff. It returns an error when the
// MutatingWebhookConfiguration does not exist, a webhook lacks a CA bundle, or the mounted
// certificate fails validation against the injected CA bundle.
func BootstrapCerts(ctx context.Context, kubeConfig *rest.Config, opts Options) error {
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("context canceled before certificates were ready: %w", err)
	}

	log := ctrl.LoggerFrom(ctx).WithName("cert-bootstrap")
	ctx = ctrl.LoggerInto(ctx, log)

	// The rotator reports ready even when the MutatingWebhookConfiguration does not exist, so
	// BootstrapCerts reads the object back through this uncached client before it succeeds.
	apiReader, err := client.New(kubeConfig, client.Options{})
	if err != nil {
		return fmt.Errorf("unable to create client for CA bundle verification: %w", err)
	}

	ready, err := verifyBootstrapReady(ctx, apiReader, opts, time.Now())
	if err != nil {
		return err
	}
	if ready {
		log.V(1).Info("Webhook certificates are already mounted and CA bundle is injected")
		return nil
	}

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
	waitCfg := certWaitConfig{
		pollInterval:     certPollInterval,
		postReadyTimeout: postReadyMountWindow,
		checkPoll: func(checkCtx context.Context) (bool, error) {
			return verifyBootstrapReady(checkCtx, apiReader, opts, time.Now())
		},
		checkRotatorReady: func(checkCtx context.Context) error {
			return verifyAfterRotatorReady(checkCtx, apiReader, opts, time.Now())
		},
	}
	if err := waitForCerts(ctx, managerStopped, certsReady, waitCfg); err != nil {
		bootstrapCancel()
		<-managerStopped
		if startErr != nil && errors.Is(err, errBootstrapManagerStopped) {
			return fmt.Errorf("%w: %w", err, startErr)
		}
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

type certWaitConfig struct {
	pollInterval      time.Duration
	postReadyTimeout  time.Duration
	checkPoll         func(context.Context) (bool, error)
	checkRotatorReady func(context.Context) error
}

// waitForCerts blocks until either fixed-interval polling confirms the mounted certificates and
// webhook CA bundle are ready, or certsReady closes and post-ready verification succeeds. The
// rotator stops the manager when it runs out of retries without closing certsReady, so a
// stopped manager is an error.
func waitForCerts(
	ctx context.Context,
	managerStopped <-chan struct{},
	certsReady <-chan struct{},
	cfg certWaitConfig,
) error {
	ticker := time.NewTicker(cfg.pollInterval)
	defer ticker.Stop()

	var (
		postReadyTimer *time.Timer
		postReadyCh    <-chan time.Time
	)
	defer func() {
		if postReadyTimer != nil {
			postReadyTimer.Stop()
		}
	}()

	for {
		select {
		case <-certsReady:
			err := cfg.checkRotatorReady(ctx)
			if err == nil {
				return nil
			}
			if !errors.Is(err, errMountedCertNotReady) {
				return err
			}
			certsReady = nil
			postReadyTimer = time.NewTimer(cfg.postReadyTimeout)
			postReadyCh = postReadyTimer.C
		case <-managerStopped:
			if err := ctx.Err(); err != nil {
				return fmt.Errorf("context canceled before certificates were ready: %w", err)
			}
			return errBootstrapManagerStopped
		case <-ticker.C:
			ready, err := cfg.checkPoll(ctx)
			if err != nil {
				return err
			}
			if ready {
				return nil
			}
		case <-postReadyCh:
			return cfg.checkRotatorReady(ctx)
		}
	}
}

func webhookDNSName(opts Options) string {
	return fmt.Sprintf("%s.%s.svc", opts.WebhookServiceName, opts.Namespace)
}

func certFilePaths(opts Options) (string, string) {
	certDir := opts.CertDir
	if certDir == "" {
		certDir = DefaultCertDir
	}
	certName := opts.CertName
	if certName == "" {
		certName = defaultCertName
	}
	keyName := opts.KeyName
	if keyName == "" {
		keyName = defaultKeyName
	}
	return filepath.Join(certDir, certName), filepath.Join(certDir, keyName)
}

func loadMountedCert(opts Options) (*x509.Certificate, error) {
	certPath, keyPath := certFilePaths(opts)
	certPEM, err := os.ReadFile(certPath)
	if err != nil {
		return nil, fmt.Errorf("%w: unable to read certificate %q: %w", errMountedCertNotReady, certPath, err)
	}
	keyPEM, err := os.ReadFile(keyPath)
	if err != nil {
		return nil, fmt.Errorf("%w: unable to read private key %q: %w", errMountedCertNotReady, keyPath, err)
	}
	pair, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid TLS key pair: %w", errMountedCertNotReady, err)
	}
	if pair.Leaf != nil {
		return pair.Leaf, nil
	}
	leaf, err := x509.ParseCertificate(pair.Certificate[0])
	if err != nil {
		return nil, fmt.Errorf("%w: unable to parse mounted certificate: %w", errMountedCertNotReady, err)
	}
	return leaf, nil
}

// getInjectedCABundles returns the CA bundles from every webhook in the named
// MutatingWebhookConfiguration. It returns an error when the configuration does not exist
// or one of its webhooks has an empty CA bundle.
//
// A configuration without webhooks passes: the API server calls no webhook through it, so
// no client needs a CA bundle. The rotator also treats such a configuration as injected.
func getInjectedCABundles(ctx context.Context, reader client.Reader, name string) ([][]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	webhookConfiguration := &admissionregistrationv1.MutatingWebhookConfiguration{}
	if err := reader.Get(ctx, client.ObjectKey{Name: name}, webhookConfiguration); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, fmt.Errorf("%w: %q", errWebhookConfigurationNotFound, name)
		}
		return nil, fmt.Errorf("unable to get MutatingWebhookConfiguration %q: %w", name, err)
	}
	caBundles := make([][]byte, 0, len(webhookConfiguration.Webhooks))
	for i := range webhookConfiguration.Webhooks {
		webhook := &webhookConfiguration.Webhooks[i]
		if len(webhook.ClientConfig.CABundle) == 0 {
			return nil, fmt.Errorf("%w: %q, webhook %q", errCABundleNotInjected, name, webhook.Name)
		}
		caBundles = append(caBundles, webhook.ClientConfig.CABundle)
	}
	return caBundles, nil
}

func verifyCertAgainstCABundles(leaf *x509.Certificate, dnsName string, caBundles [][]byte, now time.Time) error {
	if len(caBundles) == 0 {
		if now.Before(leaf.NotBefore) || now.After(leaf.NotAfter) {
			return fmt.Errorf("%w: certificate is outside its validity window", errMountedCertNotReady)
		}
		if err := leaf.VerifyHostname(dnsName); err != nil {
			return fmt.Errorf("%w: certificate does not match DNS name %q: %w", errMountedCertNotReady, dnsName, err)
		}
		return nil
	}
	for i, caBundle := range caBundles {
		roots := x509.NewCertPool()
		if !roots.AppendCertsFromPEM(caBundle) {
			return fmt.Errorf("%w: webhook %d has invalid PEM CA bundle", errCABundleNotInjected, i)
		}
		_, err := leaf.Verify(x509.VerifyOptions{
			DNSName:     dnsName,
			Roots:       roots,
			CurrentTime: now,
			KeyUsages:   []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		})
		if err != nil {
			return fmt.Errorf("%w: certificate is not trusted by webhook %d CA bundle: %w", errMountedCertNotReady, i, err)
		}
	}
	return nil
}

// verifyBootstrapReady returns whether the mounted webhook certificate pair and injected
// CA bundle are ready. It intentionally checks local cert files before querying the API
// server so periodic polling makes zero API calls while files are missing. Expected
// not-ready states return (false, nil); unexpected errors such as context cancellation
// or API/RBAC failures are returned.
func verifyBootstrapReady(ctx context.Context, reader client.Reader, opts Options, now time.Time) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	log := ctrl.LoggerFrom(ctx)
	leaf, err := loadMountedCert(opts)
	if err != nil {
		log.V(2).Info("Mounted webhook certificates are not ready yet", "reason", err.Error())
		return false, nil
	}
	caBundles, err := getInjectedCABundles(ctx, reader, opts.MutatingWebhookConfigurationName)
	if err != nil {
		if errors.Is(err, errWebhookConfigurationNotFound) || errors.Is(err, errCABundleNotInjected) {
			log.V(2).Info("Webhook CA bundle is not ready yet", "reason", err.Error())
			return false, nil
		}
		return false, err
	}
	if err := verifyCertAgainstCABundles(leaf, webhookDNSName(opts), caBundles, now); err != nil {
		if errors.Is(err, errMountedCertNotReady) || errors.Is(err, errCABundleNotInjected) {
			log.V(2).Info("Mounted webhook certificate does not match injected CA bundle yet", "reason", err.Error())
			return false, nil
		}
		return false, err
	}
	return true, nil
}

// verifyAfterRotatorReady verifies readiness after cert-controller closes IsReady. Unlike
// verifyBootstrapReady, it intentionally queries MutatingWebhookConfiguration before reading
// local cert files so a missing configuration or empty CA bundle fails fast instead of being
// masked by mount lag; do not merge the two helpers.
func verifyAfterRotatorReady(ctx context.Context, reader client.Reader, opts Options, now time.Time) error {
	caBundles, err := getInjectedCABundles(ctx, reader, opts.MutatingWebhookConfigurationName)
	if err != nil {
		return err
	}
	leaf, err := loadMountedCert(opts)
	if err != nil {
		return err
	}
	return verifyCertAgainstCABundles(leaf, webhookDNSName(opts), caBundles, now)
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
	dnsName := webhookDNSName(opts)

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
