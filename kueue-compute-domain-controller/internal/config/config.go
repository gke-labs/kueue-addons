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
)

const (
	defaultManagedResources = "nvidia.com/gpu"
	minManagedResources     = 1
	maxManagedResources     = 8

	defaultTeardownTimeout = 5 * time.Minute
	minTeardownTimeout     = time.Duration(0)
	maxTeardownTimeout     = time.Hour

	defaultCleanupResyncPeriod = 10 * time.Minute
	minCleanupResyncPeriod     = time.Minute
	maxCleanupResyncPeriod     = 24 * time.Hour
)

var (
	errInvalidManagedResources    = errors.New("invalid --managed-resources")
	errInvalidTeardownTimeout     = errors.New("invalid --teardown-timeout")
	errInvalidCleanupResyncPeriod = errors.New("invalid --cleanup-resync-period")
)

// Config holds the runtime configuration for the ComputeDomain controller.
type Config struct {
	managedResourcesRaw string

	// ManagedResources is the validated set of extended resource names whose PodSets
	// and containers receive the ComputeDomain ResourceClaim.
	// Validate sets it. It is nil until Validate succeeds.
	ManagedResources sets.Set[corev1.ResourceName]

	// TeardownTimeout is the maximum duration to wait for workload pods to stop before
	// deleting a stale ComputeDomain. Zero skips the active-pod check and deletes immediately.
	TeardownTimeout time.Duration

	// CleanupResyncPeriod is the periodic resync interval for managed ComputeDomain objects.
	CleanupResyncPeriod time.Duration
}

// New returns a Config initialized with default values.
func New() *Config {
	return &Config{
		managedResourcesRaw: defaultManagedResources,
		TeardownTimeout:     defaultTeardownTimeout,
		CleanupResyncPeriod: defaultCleanupResyncPeriod,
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
		"Maximum wait for workload pods to stop before deleting a stale ComputeDomain (0s to 1h). "+
			"Set to 0s to skip the active-pod check and delete immediately.",
	)
	fs.DurationVar(
		&c.CleanupResyncPeriod,
		"cleanup-resync-period",
		c.CleanupResyncPeriod,
		"Periodic resync interval for managed ComputeDomain objects (1m to 24h).",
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

	if c.CleanupResyncPeriod < minCleanupResyncPeriod || c.CleanupResyncPeriod > maxCleanupResyncPeriod {
		allErrs = append(allErrs, fmt.Errorf(
			"%w: must be between %s and %s, got %s",
			errInvalidCleanupResyncPeriod,
			minCleanupResyncPeriod,
			maxCleanupResyncPeriod,
			c.CleanupResyncPeriod,
		))
	}

	if len(allErrs) > 0 {
		return errors.Join(allErrs...)
	}

	c.ManagedResources = resources
	return nil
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
