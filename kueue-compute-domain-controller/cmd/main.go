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

package main

import (
	"context"
	"crypto/tls"
	"flag"
	"os"

	// Import all Kubernetes client auth plugins (e.g. Azure, GCP, OIDC, etc.)
	// to ensure that exec-entrypoint and run can make use of them.
	_ "k8s.io/client-go/plugin/pkg/client/auth"

	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/apimachinery/pkg/util/sets"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	"sigs.k8s.io/controller-runtime/pkg/metrics/filters"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/webhook"
	nvv1beta1 "sigs.k8s.io/dra-driver-nvidia-gpu/api/nvidia.com/resource/v1beta1"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	"sigs.k8s.io/kueue/pkg/util/roletracker"

	"github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/internal/cert"
	"github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/internal/config"
	"github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/internal/constants"
	"github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/internal/controller"
	"github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/internal/metrics"
	webhookv1 "github.com/gke-labs/kueue-addons/kueue-compute-domain-controller/internal/webhook/v1"
	// +kubebuilder:scaffold:imports
)

var (
	scheme   = runtime.NewScheme()
	setupLog = ctrl.Log.WithName("setup")
)

func init() {
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(kueue.AddToScheme(scheme))
	utilruntime.Must(nvv1beta1.AddToScheme(scheme))

	// +kubebuilder:scaffold:scheme
}

// nolint:gocyclo
func main() {
	var metricsAddr string
	var metricsCertPath, metricsCertName, metricsCertKey string
	var webhookCertPath, webhookCertName, webhookCertKey string
	var enableLeaderElection bool
	var probeAddr string
	var secureMetrics bool
	var enableHTTP2 bool
	var tlsOpts []func(*tls.Config)
	flag.StringVar(&metricsAddr, "metrics-bind-address", "0", "The address the metrics endpoint binds to. "+
		"Use :8443 for HTTPS or :8080 for HTTP, or leave as 0 to disable the metrics service.")
	flag.StringVar(&probeAddr, "health-probe-bind-address", ":8081", "The address the probe endpoint binds to.")
	flag.BoolVar(&enableLeaderElection, "leader-elect", false,
		"Enable leader election for controller manager. "+
			"Enabling this will ensure there is only one active controller manager.")
	flag.BoolVar(&secureMetrics, "metrics-secure", true,
		"If set, the metrics endpoint is served securely via HTTPS. Use --metrics-secure=false to use HTTP instead.")
	flag.StringVar(&webhookCertPath, "webhook-cert-path", "", "The directory that contains the webhook certificate.")
	flag.StringVar(&webhookCertName, "webhook-cert-name", "tls.crt", "The name of the webhook certificate file.")
	flag.StringVar(&webhookCertKey, "webhook-cert-key", "tls.key", "The name of the webhook key file.")
	flag.StringVar(&metricsCertPath, "metrics-cert-path", "",
		"The directory that contains the metrics server certificate.")
	flag.StringVar(&metricsCertName, "metrics-cert-name", "tls.crt", "The name of the metrics server certificate file.")
	flag.StringVar(&metricsCertKey, "metrics-cert-key", "tls.key", "The name of the metrics server key file.")
	flag.BoolVar(&enableHTTP2, "enable-http2", false,
		"If set, HTTP/2 will be enabled for the metrics and webhook servers")
	cfg := config.New()
	cfg.AddFlags(flag.CommandLine)
	opts := zap.Options{
		Development: true,
	}
	opts.BindFlags(flag.CommandLine)
	flag.Parse()

	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&opts)))

	if err := cfg.Validate(); err != nil {
		setupLog.Error(err, "Invalid controller configuration")
		os.Exit(1)
	}
	setupLog.Info(
		"Loaded controller configuration",
		"managedResources", sets.List(cfg.ManagedResources),
		"teardownTimeout", cfg.TeardownTimeout,
		"cleanupResyncPeriod", cfg.CleanupResyncPeriod,
		"webhookPort", cfg.WebhookPort,
		"internalCertManagement", cfg.InternalCertManagement.Enable,
	)

	// if the enable-http2 flag is false (the default), http/2 should be disabled
	// due to its vulnerabilities. More specifically, disabling http/2 will
	// prevent from being vulnerable to the HTTP/2 Stream Cancellation and
	// Rapid Reset CVEs. For more information see:
	// - https://github.com/advisories/GHSA-qppj-fm5r-hxr3
	// - https://github.com/advisories/GHSA-4374-p667-p6c8
	disableHTTP2 := func(c *tls.Config) {
		setupLog.Info("Disabling HTTP/2")
		c.NextProtos = []string{"http/1.1"}
	}

	if !enableHTTP2 {
		tlsOpts = append(tlsOpts, disableHTTP2)
	}

	webhookServerOptions := webhook.Options{
		TLSOpts: tlsOpts,
		Port:    cfg.WebhookPort,
	}

	var certOpts cert.Options
	if cfg.InternalCertManagement.Enable {
		certDir := webhookCertPath
		if certDir == "" {
			certDir = cert.DefaultCertDir
		}
		webhookServerOptions.CertDir = certDir
		webhookServerOptions.CertName = webhookCertName
		webhookServerOptions.KeyName = webhookCertKey
		certOpts = cert.Options{
			Namespace:                        cfg.InternalCertManagement.Namespace,
			WebhookServiceName:               cfg.InternalCertManagement.WebhookServiceName,
			WebhookSecretName:                cfg.InternalCertManagement.WebhookSecretName,
			MutatingWebhookConfigurationName: cfg.InternalCertManagement.MutatingWebhookConfigurationName,
			CertDir:                          certDir,
			CertName:                         webhookCertName,
			KeyName:                          webhookCertKey,
			HealthProbeBindAddress:           probeAddr,
		}
	} else if len(webhookCertPath) > 0 {
		setupLog.Info("Initializing webhook certificate watcher using provided certificates",
			"webhookCertPath", webhookCertPath, "webhookCertName", webhookCertName, "webhookCertKey", webhookCertKey)

		webhookServerOptions.CertDir = webhookCertPath
		webhookServerOptions.CertName = webhookCertName
		webhookServerOptions.KeyName = webhookCertKey
	}

	webhookServer := webhook.NewServer(webhookServerOptions)

	// Metrics endpoint is enabled in 'config/default/kustomization.yaml'. The Metrics options configure the server.
	// More info:
	// - https://pkg.go.dev/sigs.k8s.io/controller-runtime@v0.25.0/pkg/metrics/server
	// - https://book.kubebuilder.io/reference/metrics.html
	metricsServerOptions := metricsserver.Options{
		BindAddress:   metricsAddr,
		SecureServing: secureMetrics,
		TLSOpts:       tlsOpts,
	}

	if secureMetrics {
		// FilterProvider is used to protect the metrics endpoint with authn/authz.
		// These configurations ensure that only authorized users and service accounts
		// can access the metrics endpoint. The RBAC are configured in 'config/rbac/kustomization.yaml'. More info:
		// https://pkg.go.dev/sigs.k8s.io/controller-runtime@v0.25.0/pkg/metrics/filters#WithAuthenticationAndAuthorization
		metricsServerOptions.FilterProvider = filters.WithAuthenticationAndAuthorization
	}

	// If the certificate is not specified, controller-runtime will automatically
	// generate self-signed certificates for the metrics server. While convenient for development and testing,
	// this setup is not recommended for production.
	//
	// TODO(user): If you enable certManager, uncomment the following lines:
	// - [METRICS-WITH-CERTS] at config/default/kustomization.yaml to generate and use certificates
	// managed by cert-manager for the metrics server.
	// - [PROMETHEUS-WITH-CERTS] at config/prometheus/kustomization.yaml for TLS certification.
	if len(metricsCertPath) > 0 {
		setupLog.Info("Initializing metrics certificate watcher using provided certificates",
			"metrics-cert-path", metricsCertPath, "metrics-cert-name", metricsCertName, "metrics-cert-key", metricsCertKey)

		metricsServerOptions.CertDir = metricsCertPath
		metricsServerOptions.CertName = metricsCertName
		metricsServerOptions.KeyName = metricsCertKey
	}

	cacheOpts, err := controller.CacheOptions(cfg.CleanupResyncPeriod)
	if err != nil {
		setupLog.Error(err, "Failed to build cache options")
		os.Exit(1)
	}

	ctx := ctrl.SetupSignalHandler()
	setupCtx := ctrl.LoggerInto(ctx, setupLog)
	kubeConfig := ctrl.GetConfigOrDie()

	if cfg.InternalCertManagement.Enable {
		if err := cert.BootstrapCerts(setupCtx, kubeConfig, certOpts); err != nil {
			// A signal cancels ctx. Then the bootstrap error is the result of the shutdown, not a failure.
			if ctx.Err() != nil {
				setupLog.Info("Startup interrupted during webhook certificate bootstrap")
				os.Exit(0)
			}
			setupLog.Error(err, "Failed to bootstrap webhook certificates")
			os.Exit(1)
		}
	}

	mgr, err := ctrl.NewManager(kubeConfig, ctrl.Options{
		Scheme:                 scheme,
		Cache:                  cacheOpts,
		Metrics:                metricsServerOptions,
		WebhookServer:          webhookServer,
		HealthProbeBindAddress: probeAddr,
		LeaderElection:         enableLeaderElection,
		LeaderElectionID:       "compute-domain.kueue-addons.gke.io",
		// LeaderElectionReleaseOnCancel defines if the leader should step down voluntarily
		// when the Manager ends. This requires the binary to immediately end when the
		// Manager is stopped, otherwise, this setting is unsafe. Setting this significantly
		// speeds up voluntary leader transitions as the new leader don't have to wait
		// LeaseDuration time first.
		//
		// In the default scaffold provided, the program ends immediately after
		// the manager stops, so would be fine to enable this option. However,
		// if you are doing or is intended to do any operation such as perform cleanups
		// after the manager stops then its usage might be unsafe.
		// LeaderElectionReleaseOnCancel: true,
	})
	if err != nil {
		setupLog.Error(err, "Failed to start manager")
		os.Exit(1)
	}

	if cfg.InternalCertManagement.Enable {
		if err := cert.ManageCerts(mgr, certOpts); err != nil {
			setupLog.Error(err, "Failed to set up webhook certificate rotation")
			os.Exit(1)
		}
	}

	roleTracker := setupRoleTracker(ctx, mgr, enableLeaderElection)
	metrics.Register()
	metrics.RegisterActiveCollector(mgr.GetCache(), roleTracker)

	if err := controller.SetupIndexers(ctx, mgr.GetFieldIndexer()); err != nil {
		setupLog.Error(err, "Failed to set up field indexers")
		os.Exit(1)
	}
	if err := controller.NewAdmissionCheckReconciler(mgr.GetClient()).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "Failed to create controller", "controller", "AdmissionCheck")
		os.Exit(1)
	}
	if err := controller.NewWorkloadReconciler(
		mgr.GetClient(),
		mgr.GetAPIReader(),
		mgr.GetEventRecorder(constants.ControllerName),
		cfg.ManagedResources,
		controller.WithRoleTracker(roleTracker),
	).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "Failed to create controller", "controller", "Workload")
		os.Exit(1)
	}
	if err := controller.NewCleanupReconciler(
		mgr.GetClient(),
		mgr.GetEventRecorder(constants.ControllerName),
		controller.WithTeardownTimeout(cfg.TeardownTimeout),
		controller.CleanupReconcilerWithRoleTracker(roleTracker),
	).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "Failed to create controller", "controller", "Cleanup")
		os.Exit(1)
	}
	if err := webhookv1.SetupPodWebhookWithManager(mgr); err != nil {
		setupLog.Error(err, "Failed to create webhook", "webhook", "Pod")
		os.Exit(1)
	}
	// +kubebuilder:scaffold:builder

	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		setupLog.Error(err, "Failed to set up health check")
		os.Exit(1)
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		setupLog.Error(err, "Failed to set up ready check")
		os.Exit(1)
	}
	if err := mgr.AddReadyzCheck("webhook", mgr.GetWebhookServer().StartedChecker()); err != nil {
		setupLog.Error(err, "Failed to set up webhook ready check")
		os.Exit(1)
	}

	setupLog.Info("Starting manager")
	if err := mgr.Start(ctx); err != nil {
		setupLog.Error(err, "Failed to run manager")
		os.Exit(1)
	}
}

// setupRoleTracker returns a RoleTracker that follows the leader election of mgr.
// Without leader election it returns nil, which means the standalone role.
func setupRoleTracker(ctx context.Context, mgr ctrl.Manager, leaderElection bool) *roletracker.RoleTracker {
	if leaderElection {
		tracker := roletracker.NewRoleTracker(mgr.Elected())
		go tracker.Start(ctx, setupLog)
		setupLog.V(1).Info("RoleTracker: leader election enabled")
		return tracker
	}
	setupLog.V(1).Info("RoleTracker: running in standalone mode")
	return nil
}
