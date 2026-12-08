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
	"bufio"
	"bytes"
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
	certmanagerVersion = "v1.21.1"
	certmanagerURLTmpl = "https://github.com/cert-manager/cert-manager/releases/download/%s/cert-manager.yaml"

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

// Run executes the provided command within this context
func Run(cmd *exec.Cmd) (string, error) {
	dir, _ := GetProjectDir()
	cmd.Dir = dir

	if err := os.Chdir(cmd.Dir); err != nil {
		_, _ = fmt.Fprintf(GinkgoWriter, "chdir dir: %q\n", err)
	}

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

// UninstallCertManager uninstalls the cert manager
func UninstallCertManager() error {
	kubeSystemLeases := []string{
		"cert-manager-cainjector-leader-election",
		"cert-manager-controller",
	}
	errs := make([]error, 0, len(kubeSystemLeases)+1)

	url := fmt.Sprintf(certmanagerURLTmpl, certmanagerVersion)
	if err := KubectlDelete("-f", url); err != nil {
		errs = append(errs, err)
	}

	// Delete leftover leases in kube-system (not cleaned by default)
	for _, lease := range kubeSystemLeases {
		err := KubectlDelete(
			"lease", lease, "-n", "kube-system", "--force", "--grace-period=0",
		)
		if err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// InstallCertManager installs the cert manager bundle.
func InstallCertManager() error {
	url := fmt.Sprintf(certmanagerURLTmpl, certmanagerVersion)
	cmd := exec.Command("kubectl", "apply", "-f", url)
	if _, err := Run(cmd); err != nil {
		return err
	}
	// Wait for cert-manager-webhook to be ready, which can take time if cert-manager
	// was re-installed after uninstalling on a cluster.
	cmd = exec.Command("kubectl", "wait", "deployment.apps/cert-manager-webhook",
		"--for", "condition=Available",
		"--namespace", "cert-manager",
		"--timeout", "5m",
	)

	_, err := Run(cmd)
	return err
}

// IsCertManagerCRDsInstalled checks if any Cert Manager CRDs are installed
// by verifying the existence of key CRDs related to Cert Manager.
func IsCertManagerCRDsInstalled() bool {
	// List of common Cert Manager CRDs
	certManagerCRDs := []string{
		"certificates.cert-manager.io",
		"issuers.cert-manager.io",
		"clusterissuers.cert-manager.io",
		"certificaterequests.cert-manager.io",
		"orders.acme.cert-manager.io",
		"challenges.acme.cert-manager.io",
	}

	// Execute the kubectl command to get all CRDs
	cmd := exec.Command("kubectl", "get", "crds")
	output, err := Run(cmd)
	if err != nil {
		return false
	}

	// Check if any of the Cert Manager CRDs are present
	crdList := GetNonEmptyLines(output)
	for _, crd := range certManagerCRDs {
		for _, line := range crdList {
			if strings.Contains(line, crd) {
				return true
			}
		}
	}

	return false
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

// KustomizeBuild renders the Kustomize directory at relDir, relative to the root of this module.
// See KustomizeBuildDir for the kustomize binary that it runs.
func KustomizeBuild(relDir string) ([]byte, error) {
	moduleRoot, err := goModuleDir(controllerModulePath)
	if err != nil {
		return nil, err
	}
	return KustomizeBuildDir(filepath.Join(moduleRoot, relDir))
}

// KustomizeBuildDir renders the Kustomize directory at the absolute path absDir and returns the manifest
// that kustomize writes to stdout. It runs the binary that the KUSTOMIZE environment variable names, or
// bin/kustomize under the root of this module when the variable is not set. It never falls back to
// another kustomize or kubectl on PATH, so that a test cannot run an unpinned version.
func KustomizeBuildDir(absDir string) ([]byte, error) {
	if !filepath.IsAbs(absDir) {
		return nil, fmt.Errorf("kustomize directory %q must be an absolute path", absDir)
	}

	kustomize := os.Getenv(kustomizeEnvVar)
	if kustomize == "" {
		moduleRoot, err := goModuleDir(controllerModulePath)
		if err != nil {
			return nil, err
		}
		kustomize = filepath.Join(moduleRoot, "bin", "kustomize")
	}
	if _, err := os.Stat(kustomize); err != nil {
		return nil, fmt.Errorf("kustomize binary %q is not available; run 'make kustomize': %w", kustomize, err)
	}

	out, err := exec.Command(kustomize, "build", absDir).Output()
	if err != nil {
		if exitErr, ok := errors.AsType[*exec.ExitError](err); ok {
			stderr := strings.TrimSpace(string(exitErr.Stderr))
			return nil, fmt.Errorf("%s build %s failed: %w: %s", kustomize, absDir, err, stderr)
		}
		return nil, fmt.Errorf("%s build %s failed: %w", kustomize, absDir, err)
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

// GetProjectDir will return the directory where the project is
func GetProjectDir() (string, error) {
	wd, err := os.Getwd()
	if err != nil {
		return wd, fmt.Errorf("failed to get current working directory: %w", err)
	}
	wd = strings.ReplaceAll(wd, "/test/e2e", "")
	return wd, nil
}

// UncommentCode searches for target in the file and remove the comment prefix
// of the target content. The target content may span multiple lines.
func UncommentCode(filename, target, prefix string) error {
	// false positive
	// nolint:gosec
	content, err := os.ReadFile(filename)
	if err != nil {
		return fmt.Errorf("failed to read file %q: %w", filename, err)
	}
	strContent := string(content)

	idx := strings.Index(strContent, target)
	if idx < 0 {
		return fmt.Errorf("unable to find the code %q to be uncommented", target)
	}

	out := new(bytes.Buffer)
	_, err = out.Write(content[:idx])
	if err != nil {
		return fmt.Errorf("failed to write to output: %w", err)
	}

	scanner := bufio.NewScanner(bytes.NewBufferString(target))
	if !scanner.Scan() {
		return nil
	}
	for {
		if _, err = out.WriteString(strings.TrimPrefix(scanner.Text(), prefix)); err != nil {
			return fmt.Errorf("failed to write to output: %w", err)
		}
		// Avoid writing a newline in case the previous line was the last in target.
		if !scanner.Scan() {
			break
		}
		if _, err = out.WriteString("\n"); err != nil {
			return fmt.Errorf("failed to write to output: %w", err)
		}
	}

	if _, err = out.Write(content[idx+len(target):]); err != nil {
		return fmt.Errorf("failed to write to output: %w", err)
	}

	// false positive
	// nolint:gosec
	if err = os.WriteFile(filename, out.Bytes(), 0644); err != nil {
		return fmt.Errorf("failed to write file %q: %w", filename, err)
	}

	return nil
}
