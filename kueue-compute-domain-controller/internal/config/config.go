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
	"errors"
	"flag"
	"fmt"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/validate/content"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/apimachinery/pkg/util/validation"
)

const (
	defaultManagedResources = "nvidia.com/gpu"
	minManagedResources     = 1
	maxManagedResources     = 8

	defaultTeardownTimeout = 5 * time.Minute
	minTeardownTimeout     = time.Duration(0)
	maxTeardownTimeout     = time.Hour

	// DefaultPendingTimeout is the default maximum duration a managed AdmissionCheck on a
	// Workload with reserved quota may remain Pending before transitioning to Retry.
	DefaultPendingTimeout = 10 * time.Minute
	minPendingTimeout     = time.Minute
	maxPendingTimeout     = 24 * time.Hour

	defaultCleanupResyncPeriod = 10 * time.Minute
	minCleanupResyncPeriod     = time.Minute
	maxCleanupResyncPeriod     = 24 * time.Hour

	defaultWebhookPort = 9443
	minWebhookPort     = 1
	maxWebhookPort     = 65535

	defaultInternalCertNamespace       = "kueue-compute-domain-system"
	defaultInternalCertWebhookService  = "kueue-compute-domain-webhook-service"
	defaultInternalCertWebhookSecret   = "kueue-compute-domain-webhook-server-cert"
	defaultInternalCertMutatingWebhook = "kueue-compute-domain-mutating-webhook-configuration"
)

var (
	errInvalidManagedResources        = errors.New("invalid --managed-resources")
	errInvalidTeardownTimeout         = errors.New("invalid --teardown-timeout")
	errInvalidPendingTimeout          = errors.New("invalid --pending-timeout")
	errInvalidCleanupResyncPeriod     = errors.New("invalid --cleanup-resync-period")
	errInvalidWebhookPort             = errors.New("invalid --webhook-port")
	errInvalidInternalCertNamespace   = errors.New("invalid --internal-cert-namespace")
	errInvalidInternalCertServiceName = errors.New("invalid --internal-cert-webhook-service-name")
	errInvalidInternalCertSecretName  = errors.New("invalid --internal-cert-webhook-secret-name")
	errInvalidInternalCertWebhookName = errors.New("invalid --internal-cert-mutating-webhook-name")
)

// InternalCertManagement holds settings for the built-in certificate rotator
// that manages webhook TLS certificates and CA bundle injection.
type InternalCertManagement struct {
	// Enable controls whether the built-in certificate rotator manages webhook TLS certificates.
	// When false, certificates must be provided externally (for example via cert-manager
	// and --webhook-cert-path).
	Enable bool

	// Namespace is the namespace containing the webhook Service and TLS Secret.
	Namespace string

	// WebhookServiceName is the name of the Service used in the webhook certificate DNSName.
	WebhookServiceName string

	// WebhookSecretName is the name of the Secret storing the CA and webhook serving certificate.
	WebhookSecretName string

	// MutatingWebhookConfigurationName is the name of the MutatingWebhookConfiguration
	// whose CA bundle is managed by the certificate rotator.
	MutatingWebhookConfigurationName string
}

// Config holds the runtime configuration for the ComputeDomain controller.
type Config struct {
	managedResourcesRaw string

	// ManagedResources is the validated set of extended resource names whose PodSets
	// and containers receive the ComputeDomain ResourceClaim.
	// Validate sets it. It is nil until Validate succeeds.
	ManagedResources sets.Set[corev1.ResourceName]

	// TeardownTimeout is the maximum duration to wait for workload pods to stop before
	// the controller deletes a stale ComputeDomain. Zero skips the active-pod check and
	// deletes immediately. It does not apply when Kubernetes garbage collection deletes an
	// owned ComputeDomain after its Workload is deleted.
	TeardownTimeout time.Duration

	// PendingTimeout is the maximum duration a managed AdmissionCheck on a Workload with
	// reserved quota may remain Pending before transitioning to Retry. Zero disables the
	// timeout.
	PendingTimeout time.Duration

	// CleanupResyncPeriod is the periodic resync interval for managed ComputeDomain objects.
	CleanupResyncPeriod time.Duration

	// WebhookPort is the port that the webhook server listens on.
	WebhookPort int

	// InternalCertManagement holds configuration for built-in webhook TLS certificate rotation.
	InternalCertManagement InternalCertManagement
}

// New returns a Config initialized with default values.
func New() *Config {
	return &Config{
		managedResourcesRaw: defaultManagedResources,
		TeardownTimeout:     defaultTeardownTimeout,
		PendingTimeout:      DefaultPendingTimeout,
		CleanupResyncPeriod: defaultCleanupResyncPeriod,
		WebhookPort:         defaultWebhookPort,
		InternalCertManagement: InternalCertManagement{
			Enable:                           false,
			Namespace:                        defaultInternalCertNamespace,
			WebhookServiceName:               defaultInternalCertWebhookService,
			WebhookSecretName:                defaultInternalCertWebhookSecret,
			MutatingWebhookConfigurationName: defaultInternalCertMutatingWebhook,
		},
	}
}

// AddFlags binds the controller configuration flags to the provided FlagSet.
func (c *Config) AddFlags(fs *flag.FlagSet) {
	fs.StringVar(
		&c.managedResourcesRaw,
		"managed-resources",
		c.managedResourcesRaw,
		"Comma-separated list of 1 to 8 unique extended resource names (for example nvidia.com/gpu) "+
			"whose PodSets and containers receive the ComputeDomain ResourceClaim.",
	)
	fs.DurationVar(
		&c.TeardownTimeout,
		"teardown-timeout",
		c.TeardownTimeout,
		"Maximum wait for workload pods to stop before the controller deletes a stale ComputeDomain (0s to 1h). "+
			"Set to 0s to skip the active-pod check and delete immediately. "+
			"Does not apply when Kubernetes garbage collection deletes the owned ComputeDomain on Workload deletion.",
	)
	fs.DurationVar(
		&c.PendingTimeout,
		"pending-timeout",
		c.PendingTimeout,
		fmt.Sprintf(
			"Maximum wait for a reserved Workload AdmissionCheck to remain Pending before transitioning to Retry "+
				"(0s to disable, or %s to %s). "+
				"When non-zero, set this to at least --teardown-timeout so active-pod teardown can finish before Retry.",
			minPendingTimeout,
			maxPendingTimeout,
		),
	)
	fs.DurationVar(
		&c.CleanupResyncPeriod,
		"cleanup-resync-period",
		c.CleanupResyncPeriod,
		"Periodic resync interval for managed ComputeDomain objects (1m to 24h).",
	)
	fs.IntVar(
		&c.WebhookPort,
		"webhook-port",
		c.WebhookPort,
		"Port that the webhook server listens on (1 to 65535).",
	)
	fs.BoolVar(
		&c.InternalCertManagement.Enable,
		"enable-internal-cert-management",
		c.InternalCertManagement.Enable,
		"Enable the built-in certificate rotator to generate webhook TLS certificates "+
			"and inject the CA bundle into the MutatingWebhookConfiguration.",
	)
	fs.StringVar(
		&c.InternalCertManagement.Namespace,
		"internal-cert-namespace",
		c.InternalCertManagement.Namespace,
		"Namespace containing the webhook Service and TLS Secret when internal cert management is enabled.",
	)
	fs.StringVar(
		&c.InternalCertManagement.WebhookServiceName,
		"internal-cert-webhook-service-name",
		c.InternalCertManagement.WebhookServiceName,
		"Name of the webhook Service used in the certificate DNS name when internal cert management is enabled.",
	)
	fs.StringVar(
		&c.InternalCertManagement.WebhookSecretName,
		"internal-cert-webhook-secret-name",
		c.InternalCertManagement.WebhookSecretName,
		"Name of the Secret storing webhook TLS certificates when internal cert management is enabled.",
	)
	fs.StringVar(
		&c.InternalCertManagement.MutatingWebhookConfigurationName,
		"internal-cert-mutating-webhook-name",
		c.InternalCertManagement.MutatingWebhookConfigurationName,
		"Name of the MutatingWebhookConfiguration whose CA bundle is managed when internal cert management is enabled.",
	)
}

// Validate checks the flag values.
// On success, it also stores the parsed --managed-resources value in ManagedResources.
func (c *Config) Validate() error {
	var allErrs []error

	resources, err := parseManagedResources(c.managedResourcesRaw)
	if err != nil {
		allErrs = append(allErrs, err)
	}

	if c.TeardownTimeout < minTeardownTimeout || c.TeardownTimeout > maxTeardownTimeout {
		allErrs = append(allErrs, fmt.Errorf(
			"%w: must be between %s and %s, got %s",
			errInvalidTeardownTimeout,
			minTeardownTimeout,
			maxTeardownTimeout,
			c.TeardownTimeout,
		))
	}

	if c.PendingTimeout != 0 && (c.PendingTimeout < minPendingTimeout || c.PendingTimeout > maxPendingTimeout) {
		allErrs = append(allErrs, fmt.Errorf(
			"%w: must be 0s or between %s and %s, got %s",
			errInvalidPendingTimeout,
			minPendingTimeout,
			maxPendingTimeout,
			c.PendingTimeout,
		))
	}

	if c.CleanupResyncPeriod < minCleanupResyncPeriod || c.CleanupResyncPeriod > maxCleanupResyncPeriod {
		allErrs = append(allErrs, fmt.Errorf(
			"%w: must be between %s and %s, got %s",
			errInvalidCleanupResyncPeriod,
			minCleanupResyncPeriod,
			maxCleanupResyncPeriod,
			c.CleanupResyncPeriod,
		))
	}

	if c.WebhookPort < minWebhookPort || c.WebhookPort > maxWebhookPort {
		allErrs = append(allErrs, fmt.Errorf(
			"%w: must be between %d and %d, got %d",
			errInvalidWebhookPort,
			minWebhookPort,
			maxWebhookPort,
			c.WebhookPort,
		))
	}

	if c.InternalCertManagement.Enable {
		allErrs = append(allErrs, validateInternalCertManagement(c.InternalCertManagement)...)
	}

	if len(allErrs) > 0 {
		return errors.Join(allErrs...)
	}

	c.ManagedResources = resources
	return nil
}

func validateInternalCertManagement(icm InternalCertManagement) []error {
	var errs []error

	if msgs := content.IsDNS1123Label(icm.Namespace); len(msgs) > 0 {
		errs = append(errs, fmt.Errorf(
			"%w: %q is not a valid namespace name: %s",
			errInvalidInternalCertNamespace,
			icm.Namespace,
			strings.Join(msgs, "; "),
		))
	}
	if msgs := validation.IsDNS1035Label(icm.WebhookServiceName); len(msgs) > 0 {
		errs = append(errs, fmt.Errorf(
			"%w: %q is not a valid Service name: %s",
			errInvalidInternalCertServiceName,
			icm.WebhookServiceName,
			strings.Join(msgs, "; "),
		))
	}
	if msgs := content.IsDNS1123Subdomain(icm.WebhookSecretName); len(msgs) > 0 {
		errs = append(errs, fmt.Errorf(
			"%w: %q is not a valid Secret name: %s",
			errInvalidInternalCertSecretName,
			icm.WebhookSecretName,
			strings.Join(msgs, "; "),
		))
	}
	if msgs := content.IsDNS1123Subdomain(icm.MutatingWebhookConfigurationName); len(msgs) > 0 {
		errs = append(errs, fmt.Errorf(
			"%w: %q is not a valid MutatingWebhookConfiguration name: %s",
			errInvalidInternalCertWebhookName,
			icm.MutatingWebhookConfigurationName,
			strings.Join(msgs, "; "),
		))
	}

	return errs
}

func parseManagedResources(raw string) (sets.Set[corev1.ResourceName], error) {
	if strings.TrimSpace(raw) == "" {
		return nil, fmt.Errorf("%w: must specify at least %d resource name", errInvalidManagedResources, minManagedResources)
	}

	parts := strings.SplitN(raw, ",", maxManagedResources+1)
	if len(parts) > maxManagedResources {
		return nil, fmt.Errorf("%w: supports at most %d resource names", errInvalidManagedResources, maxManagedResources)
	}

	resources := sets.New[corev1.ResourceName]()
	for i, part := range parts {
		name := strings.TrimSpace(part)
		if name == "" {
			return nil, fmt.Errorf("%w: empty resource name at position %d", errInvalidManagedResources, i+1)
		}
		if errs := validateExtendedResourceName(name); len(errs) > 0 {
			return nil, fmt.Errorf(
				"%w: %q is not a valid extended resource name: %s",
				errInvalidManagedResources,
				name,
				strings.Join(errs, "; "),
			)
		}
		resName := corev1.ResourceName(name)
		if resources.Has(resName) {
			return nil, fmt.Errorf("%w: duplicate resource name %q", errInvalidManagedResources, name)
		}
		resources.Insert(resName)
	}

	return resources, nil
}

// validateExtendedResourceName returns the reasons why name is not a Kubernetes extended resource name.
// It mirrors IsExtendedResourceName in k8s.io/kubernetes/pkg/apis/core/v1/helper, which cannot be imported.
func validateExtendedResourceName(name string) []string {
	switch {
	case !strings.Contains(name, "/"):
		return []string{"must have a domain prefix, for example nvidia.com/gpu"}
	case strings.Contains(name, corev1.ResourceDefaultNamespacePrefix):
		return []string{fmt.Sprintf("must not use the %q namespace", corev1.ResourceDefaultNamespacePrefix)}
	case strings.HasPrefix(name, corev1.DefaultResourceRequestsPrefix):
		return []string{fmt.Sprintf("must not start with %q", corev1.DefaultResourceRequestsPrefix)}
	}
	// As in Kubernetes, the quota name of the resource must be a qualified name.
	// This check also rejects a name that is not a qualified name itself.
	return content.IsLabelKey(corev1.DefaultResourceRequestsPrefix + name)
}
