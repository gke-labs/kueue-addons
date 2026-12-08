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

package utils

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"

	. "github.com/onsi/ginkgo/v2" // nolint:revive,staticcheck
	"github.com/onsi/gomega"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	kueueNamespace         = "kueue-system"
	kueueManagerDeployment = "kueue-controller-manager"
	computeDomainCRDName   = "computedomains.resource.nvidia.com"
	kueueModulePath        = "sigs.k8s.io/kueue"
	nvidiaDRAModulePath    = "sigs.k8s.io/dra-driver-nvidia-gpu"
	controllerModulePath   = "github.com/gke-labs/kueue-addons/kueue-compute-domain-controller"

	kustomizeEnvVar = "KUSTOMIZE"

	defaultKindBinary  = "kind"
	defaultKindCluster = "kind"
)

// Run executes the provided command within the project root directory.
func Run(cmd *exec.Cmd) (string, error) {
	dir, err := GetProjectDir()
	if err != nil {
		return "", err
	}
	cmd.Dir = dir

	cmd.Env = append(os.Environ(), "GO111MODULE=on")
	command := strings.Join(cmd.Args, " ")
	_, _ = fmt.Fprintf(GinkgoWriter, "running: %q\n", command)
	output, err := cmd.CombinedOutput()
	if err != nil {
		return string(output), fmt.Errorf("%q failed with error %q: %w", command, string(output), err)
	}

	return string(output), nil
}

// KubectlDelete deletes Kubernetes resources with --ignore-not-found=true and returns any other error.
func KubectlDelete(args ...string) error {
	cmd := exec.Command("kubectl", append([]string{"delete", "--ignore-not-found=true"}, args...)...)
	_, err := Run(cmd)
	return err
}

type objAsPtr[T any] interface {
	client.Object
	*T
}

// ExpectObjectToBeDeleted optionally deletes o and waits until the API server
// returns NotFound for it, using Gomega's configured default Eventually timeout
// and polling interval.
func ExpectObjectToBeDeleted[PtrT objAsPtr[T], T any](
	ctx context.Context,
	c client.Client,
	o PtrT,
	deleteNow bool,
) {
	GinkgoHelper()
	if o == nil {
		return
	}
	if deleteNow {
		gomega.Expect(client.IgnoreNotFound(c.Delete(ctx, o))).To(gomega.Succeed())
	}
	key := client.ObjectKeyFromObject(o)
	gomega.Eventually(func(g gomega.Gomega) {
		newObj := PtrT(new(T))
		err := c.Get(ctx, key, newObj)
		g.Expect(apierrors.IsNotFound(err)).To(gomega.BeTrue(), "expected %T %s to be deleted, got err: %v", o, key, err)
	}).WithContext(ctx).Should(gomega.Succeed())
}

// IsKueueInstalled reports whether the Kueue controller manager is installed in the cluster.
func IsKueueInstalled() (bool, error) {
	cmd := exec.Command("kubectl", "get", "deployment", kueueManagerDeployment,
		"-n", kueueNamespace, "--ignore-not-found=true", "-o", "name")
	output, err := Run(cmd)
	if err != nil {
		return false, err
	}
	return strings.TrimSpace(output) != "", nil
}

// KueueCRDDir returns the path to the CRD bases directory inside the go.mod-pinned sigs.k8s.io/kueue module.
func KueueCRDDir() (string, error) {
	dir, err := goModuleDir(kueueModulePath)
	if err != nil {
		return "", err
	}
	return filepath.Join(dir, "config", "components", "crd", "bases"), nil
}

// IsComputeDomainCRDInstalled reports whether the NVIDIA ComputeDomain CRD is installed in the cluster.
func IsComputeDomainCRDInstalled() (bool, error) {
	cmd := exec.Command("kubectl", "get", "crds", "-o", "name")
	output, err := Run(cmd)
	if err != nil {
		return false, err
	}
	want := "customresourcedefinition.apiextensions.k8s.io/" + computeDomainCRDName
	return slices.Contains(GetNonEmptyLines(output), want), nil
}

// ComputeDomainCRDDir returns the path to the CRDs directory inside the go.mod-pinned dra-driver-nvidia-gpu module.
func ComputeDomainCRDDir() (string, error) {
	dir, err := goModuleDir(nvidiaDRAModulePath)
	if err != nil {
		return "", err
	}
	return filepath.Join(dir, "deployments", "helm", "dra-driver-nvidia-gpu", "crds"), nil
}

// KustomizeBuild renders the Kustomize directory at relDir, relative to the root of this module,
// and returns the manifest that kustomize writes to stdout. It runs the binary that the KUSTOMIZE
// environment variable names, or bin/kustomize under the root of this module when the variable is
// not set. It never falls back to another kustomize or kubectl on PATH, so that a test cannot run
// an unpinned version.
func KustomizeBuild(relDir string) ([]byte, error) {
	moduleRoot, err := goModuleDir(controllerModulePath)
	if err != nil {
		return nil, err
	}
	dir := filepath.Join(moduleRoot, relDir)

	kustomize := os.Getenv(kustomizeEnvVar)
	if kustomize == "" {
		kustomize = filepath.Join(moduleRoot, "bin", "kustomize")
	}
	if _, err := os.Stat(kustomize); err != nil {
		return nil, fmt.Errorf("kustomize binary %q is not available; run 'make kustomize': %w", kustomize, err)
	}

	out, err := exec.Command(kustomize, "build", dir).Output()
	if err != nil {
		if exitErr, ok := errors.AsType[*exec.ExitError](err); ok {
			stderr := strings.TrimSpace(string(exitErr.Stderr))
			return nil, fmt.Errorf("%s build %s failed: %w: %s", kustomize, dir, err, stderr)
		}
		return nil, fmt.Errorf("%s build %s failed: %w", kustomize, dir, err)
	}
	return out, nil
}

func goModuleDir(module string) (string, error) {
	out, err := exec.Command("go", "list", "-m", "-f", "{{.Dir}}", module).Output()
	if err != nil {
		return "", fmt.Errorf("failed to resolve %s module directory: %w", module, err)
	}
	dir := strings.TrimSpace(string(out))
	if dir == "" {
		// go list prints an empty directory when the module source is not in the module cache.
		return "", fmt.Errorf("%s is not in the Go module cache; run 'go mod download %s'", module, module)
	}
	return dir, nil
}

// LoadImageToKindClusterWithName loads a local docker image to the kind cluster
func LoadImageToKindClusterWithName(name string) error {
	cluster := defaultKindCluster
	if v, ok := os.LookupEnv("KIND_CLUSTER"); ok {
		cluster = v
	}
	kindOptions := []string{"load", "docker-image", name, "--name", cluster}
	kindBinary := defaultKindBinary
	if v, ok := os.LookupEnv("KIND"); ok {
		kindBinary = v
	}
	cmd := exec.Command(kindBinary, kindOptions...)
	_, err := Run(cmd)
	return err
}

// GetNonEmptyLines converts given command output string into individual objects
// according to line breakers, and ignores the empty elements in it.
func GetNonEmptyLines(output string) []string {
	var res []string
	elements := strings.SplitSeq(output, "\n")
	for element := range elements {
		if element != "" {
			res = append(res, element)
		}
	}

	return res
}

// GetProjectDir walks up from the working directory to the Go module root containing go.mod.
func GetProjectDir() (string, error) {
	wd, err := os.Getwd()
	if err != nil {
		return "", fmt.Errorf("failed to get current working directory: %w", err)
	}
	dir := wd
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir, nil
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", fmt.Errorf("failed to find go.mod walking up from %q", wd)
		}
		dir = parent
	}
}
