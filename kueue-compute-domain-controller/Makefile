# Image URL to use all building/pushing image targets
IMG ?= controller:latest
# Optional override for the Dockerfile builder base image; empty keeps the pinned digest in Dockerfile.
BASE_IMAGE ?=
# YEAR defines the year value used for substituting the YEAR placeholder in the boilerplate header.
YEAR ?= $(shell date +%Y)

# Get the currently used golang install path (in GOPATH/bin, unless GOBIN is set)
ifeq (,$(shell go env GOBIN))
GOBIN=$(shell go env GOPATH)/bin
else
GOBIN=$(shell go env GOBIN)
endif

# CONTAINER_TOOL defines the container tool to be used for building images.
# Be aware that the target commands are only tested with Docker which is
# scaffolded by default. However, you might want to replace it to use other
# tools. (i.e. podman)
CONTAINER_TOOL ?= docker

# Setting SHELL to bash allows bash commands to be executed by recipes.
# Options are set to exit when a recipe line exits non-zero or a piped command fails.
SHELL = /usr/bin/env bash -o pipefail
.SHELLFLAGS = -ec

.PHONY: all
all: build

##@ General

# The help target prints out all targets with their descriptions organized
# beneath their categories. The categories are represented by '##@' and the
# target descriptions by '##'. The awk command is responsible for reading the
# entire set of makefiles included in this invocation, looking for lines of the
# file as xyz: ## something, and then pretty-format the target and help. Then,
# if there's a line with ##@ something, that gets pretty-printed as a category.
# More info on the usage of ANSI control characters for terminal formatting:
# https://en.wikipedia.org/wiki/ANSI_escape_code#SGR_parameters
# More info on the awk command:
# http://linuxcommand.org/lc3_adv_awk.php

.PHONY: help
help: ## Display this help.
	@awk 'BEGIN {FS = ":.*##"; printf "\nUsage:\n  make \033[36m<target>\033[0m\n"} /^[a-zA-Z_0-9-]+:.*?##/ { printf "  \033[36m%-15s\033[0m %s\n", $$1, $$2 } /^##@/ { printf "\n\033[1m%s\033[0m\n", substr($$0, 5) } ' $(MAKEFILE_LIST)

##@ Development

.PHONY: manifests
manifests: controller-gen ## Generate WebhookConfiguration, ClusterRole and CustomResourceDefinition objects.
	"$(CONTROLLER_GEN)" rbac:roleName=manager-role crd webhook paths="./..." output:crd:artifacts:config=config/crd/bases

.PHONY: generate
generate: controller-gen ## Generate code containing DeepCopy, DeepCopyInto, and DeepCopyObject method implementations.
	"$(CONTROLLER_GEN)" object:headerFile="hack/boilerplate.go.txt",year=$(YEAR) paths="./..."

.PHONY: fmt
fmt: ## Run go fmt against code.
	go fmt ./...

.PHONY: vet
vet: ## Run go vet against code.
	go vet ./...

.PHONY: test
test: manifests generate fmt vet ## Run unit tests.
	go test $$(go list ./... | grep -v /test/) -coverprofile cover.out

.PHONY: test-integration
test-integration: manifests generate fmt vet kustomize setup-envtest ## Run integration tests with envtest.
	KUSTOMIZE="$(KUSTOMIZE)" KUBEBUILDER_ASSETS="$(shell "$(ENVTEST)" use $(ENVTEST_K8S_VERSION) --bin-dir "$(LOCALBIN)" -p path)" go test ./test/integration/... -v -ginkgo.v

# TODO(user): To use a different vendor for e2e tests, modify the setup under 'tests/e2e'.
# The default setup assumes Kind is pre-installed and builds/loads the Manager Docker image locally.
# kubectl kuberc is disabled by default for test isolation; enable with:
# - KUBECTL_KUBERC=true
KIND_CLUSTER ?= kueue-compute-domain-test-e2e
KIND_CONFIG ?= test/e2e/config/kind-config.yaml
KIND_NODE_IMAGE ?= kindest/node:v1.37.0@sha256:a1ed56cfb0e7b93589bdf97c8cd566405a265939e3620fc4f5de89adff580ae5

MOKKA_CHART ?= oci://ghcr.io/nvidia/k8s-test-infra/chart/nvml-mock@sha256:f7e6c83e525a7a6f759815df02e8e3a175a98b7f184fd2143f7c659866fbcc54
MOKKA_CHART_VERSION ?= 0.9.0
MOKKA_NAMESPACE := mokka
MOKKA_RELEASE := nvml-mock
MOKKA_VALUES ?= test/e2e/config/mokka-values.yaml

DRA_DRIVER_NAMESPACE := nvidia-dra-driver-gpu
DRA_DRIVER_RELEASE := nvidia-dra-driver
DRA_DRIVER_VALUES ?= test/e2e/config/dra-driver-values.yaml

JOBSET_VERSION ?= $(shell v='$(call gomodver,sigs.k8s.io/jobset)'; \
  [ -n "$$v" ] || { echo "Set JOBSET_VERSION manually (jobset replace has no tag)" >&2; exit 1; }; \
  printf '%s\n' "$$v")
JOBSET_MANIFESTS_URL ?= https://github.com/kubernetes-sigs/jobset/releases/download/$(JOBSET_VERSION)/manifests.yaml
JOBSET_NAMESPACE := jobset-system

KUEUE_MANAGER_CONFIG ?= test/e2e/config/kueue-manager-config.yaml

.PHONY: setup-test-e2e
setup-test-e2e: ## Set up a multi-node Kind cluster with Mokka, NVIDIA DRA driver, JobSet, and Kueue
	@command -v $(KIND) >/dev/null 2>&1 || { \
		echo "Kind is not installed. Please install Kind manually."; \
		exit 1; \
	}
	@if $(KIND) get clusters | grep -qx "$(KIND_CLUSTER)"; then \
		echo "Kind cluster '$(KIND_CLUSTER)' already exists. Skipping creation."; \
		$(KIND) export kubeconfig --name "$(KIND_CLUSTER)"; \
	else \
		echo "Creating multi-node Kind cluster '$(KIND_CLUSTER)'..."; \
		$(KIND) create cluster --name "$(KIND_CLUSTER)" --image "$(KIND_NODE_IMAGE)" --config "$(KIND_CONFIG)"; \
	fi
	$(MAKE) install-mokka
	$(MAKE) install-dra-driver
	$(MAKE) install-jobset
	$(MAKE) install-kueue

.PHONY: install-mokka
install-mokka: helm ## Install Mokka (nvml-mock) on simulated GPU workers and wait for IMEX staging
	"$(HELM)" upgrade --install "$(MOKKA_RELEASE)" "$(MOKKA_CHART)" \
		--version "$(MOKKA_CHART_VERSION)" \
		--namespace "$(MOKKA_NAMESPACE)" \
		--create-namespace \
		-f "$(MOKKA_VALUES)" \
		--wait --timeout 10m
	"$(KUBECTL)" -n "$(MOKKA_NAMESPACE)" rollout status "daemonset/$(MOKKA_RELEASE)" --timeout=10m
	@# Mokka's /readyz fails open while the IMEX archive downloads asynchronously, and
	@# the node agent publishes nvidia-imex.real last as its staging sentinel. Wait for
	@# it before installing dra-driver-nvidia-gpu, whose kubelet plugin checks IMEX only at startup.
	@echo "Waiting for Mokka node agents to stage IMEX binaries..."
	@deadline=$$(( $$(date +%s) + 180 )); \
	while true; do \
		pods=$$("$(KUBECTL)" -n "$(MOKKA_NAMESPACE)" get pods -l app.kubernetes.io/name=nvml-mock -o name 2>/dev/null || true); \
		ready=true; \
		if [ -z "$$pods" ]; then ready=false; fi; \
		for pod in $$pods; do \
			if ! "$(KUBECTL)" -n "$(MOKKA_NAMESPACE)" exec "$$pod" -c node-agent -- \
				test -f /var/lib/nvml-mock/driver/usr/bin/nvidia-imex.real >/dev/null 2>&1; then \
				ready=false; \
				break; \
			fi; \
		done; \
		if [ "$$ready" = "true" ]; then \
			echo "Mokka IMEX staging complete on all workers."; \
			break; \
		fi; \
		if [ "$$(date +%s)" -ge "$$deadline" ]; then \
			echo "Timed out waiting for Mokka IMEX staging:" >&2; \
			"$(KUBECTL)" -n "$(MOKKA_NAMESPACE)" logs -l app.kubernetes.io/name=nvml-mock -c node-agent --tail=50 >&2 || true; \
			exit 1; \
		fi; \
		sleep 3; \
	done

.PHONY: uninstall-mokka
uninstall-mokka: helm ## Uninstall Mokka (nvml-mock) from the current cluster
	"$(HELM)" uninstall "$(MOKKA_RELEASE)" --namespace "$(MOKKA_NAMESPACE)" --ignore-not-found

DRA_DRIVER_CHART_DIR = $(shell go mod download sigs.k8s.io/dra-driver-nvidia-gpu >/dev/null && go list -m -f '{{.Dir}}' sigs.k8s.io/dra-driver-nvidia-gpu)/deployments/helm/dra-driver-nvidia-gpu
COMPUTE_DOMAIN_CRD_DIR = $(DRA_DRIVER_CHART_DIR)/crds

.PHONY: install-dra-driver
install-dra-driver: helm install-compute-domain-crd ## Install NVIDIA DRA driver (from go.mod) configured for Mokka
	"$(HELM)" upgrade --install "$(DRA_DRIVER_RELEASE)" "$(DRA_DRIVER_CHART_DIR)" \
		--namespace "$(DRA_DRIVER_NAMESPACE)" \
		--create-namespace \
		-f "$(DRA_DRIVER_VALUES)" \
		--wait --timeout 10m
	"$(KUBECTL)" -n "$(DRA_DRIVER_NAMESPACE)" rollout status deployment.apps/dra-driver-nvidia-gpu-controller --timeout=5m
	"$(KUBECTL)" -n "$(DRA_DRIVER_NAMESPACE)" rollout status daemonset/dra-driver-nvidia-gpu-kubelet-plugin --timeout=5m

.PHONY: uninstall-dra-driver
uninstall-dra-driver: helm ## Uninstall NVIDIA DRA driver from the current cluster
	"$(HELM)" uninstall "$(DRA_DRIVER_RELEASE)" --namespace "$(DRA_DRIVER_NAMESPACE)" --ignore-not-found

.PHONY: install-jobset
install-jobset: ## Install JobSet into the current cluster if not present
	@if "$(KUBECTL)" get deployment jobset-controller-manager -n "$(JOBSET_NAMESPACE)" >/dev/null 2>&1; then \
		echo "JobSet is already installed. Skipping installation."; \
	else \
		echo "Installing JobSet $(JOBSET_VERSION)..."; \
		"$(KUBECTL)" apply --server-side -f "$(JOBSET_MANIFESTS_URL)"; \
	fi
	"$(KUBECTL)" wait --for=condition=Established crd/jobsets.jobset.x-k8s.io --timeout=1m
	"$(KUBECTL)" rollout status deployment.apps/jobset-controller-manager \
		--namespace "$(JOBSET_NAMESPACE)" \
		--timeout=5m

.PHONY: uninstall-jobset
uninstall-jobset: ## Uninstall JobSet from the current cluster
	"$(KUBECTL)" delete --ignore-not-found=true -f "$(JOBSET_MANIFESTS_URL)"

.PHONY: install-kueue
install-kueue: ## Install Kueue (version derived from go.mod) with E2E manager configuration
	@if "$(KUBECTL)" get deployment kueue-controller-manager -n "$(KUEUE_NAMESPACE)" >/dev/null 2>&1; then \
		echo "Kueue is already installed. Skipping manifest installation."; \
	else \
		echo "Installing Kueue $(KUEUE_VERSION)..."; \
		"$(KUBECTL)" apply --server-side -f "$(KUEUE_MANIFESTS_URL)"; \
	fi
	"$(KUBECTL)" apply --server-side --force-conflicts -f "$(KUEUE_MANAGER_CONFIG)"
	"$(KUBECTL)" rollout restart deployment.apps/kueue-controller-manager \
		--namespace "$(KUEUE_NAMESPACE)"
	"$(KUBECTL)" rollout status deployment.apps/kueue-controller-manager \
		--namespace "$(KUEUE_NAMESPACE)" \
		--timeout=5m

.PHONY: uninstall-kueue
uninstall-kueue: ## Uninstall Kueue (version derived from go.mod) from the current cluster
	"$(KUBECTL)" delete --ignore-not-found=true -f "$(KUEUE_MANIFESTS_URL)"

.PHONY: install-compute-domain-crd
install-compute-domain-crd: ## Install the ComputeDomain CRD (from go.mod) into the current cluster
	"$(KUBECTL)" apply --server-side -f "$(COMPUTE_DOMAIN_CRD_DIR)"
	"$(KUBECTL)" wait --for=condition=Established crd/computedomains.resource.nvidia.com --timeout=1m

.PHONY: uninstall-compute-domain-crd
uninstall-compute-domain-crd: ## Uninstall the ComputeDomain CRD (from go.mod) from the current cluster
	"$(KUBECTL)" delete --ignore-not-found=true -f "$(COMPUTE_DOMAIN_CRD_DIR)"

.PHONY: test-e2e
test-e2e: manifests generate fmt vet setup-test-e2e ## Run the e2e tests. Expected an isolated environment using Kind.
	trap '$(MAKE) cleanup-test-e2e' EXIT; \
	KIND=$(KIND) KIND_CLUSTER=$(KIND_CLUSTER) go test -tags=e2e ./test/e2e/ -v -ginkgo.v

.PHONY: cleanup-test-e2e
cleanup-test-e2e: ## Tear down the Kind cluster used for e2e tests
	@$(KIND) delete cluster --name $(KIND_CLUSTER)

.PHONY: lint
lint: golangci-lint ## Run golangci-lint linter
	"$(GOLANGCI_LINT)" run

.PHONY: lint-fix
lint-fix: golangci-lint ## Run golangci-lint linter and perform fixes
	"$(GOLANGCI_LINT)" run --fix

.PHONY: lint-config
lint-config: golangci-lint ## Verify golangci-lint linter configuration
	"$(GOLANGCI_LINT)" config verify

##@ Build

.PHONY: build
build: manifests generate fmt vet ## Build manager binary.
	go build -o bin/manager cmd/main.go

.PHONY: run
run: manifests generate fmt vet ## Run a controller from your host.
	go run ./cmd/main.go

# If you wish to build the manager image targeting other platforms you can use the --platform flag.
# (i.e. docker build --platform linux/arm64). However, you must enable docker buildKit for it.
# More info: https://docs.docker.com/develop/develop-images/build_enhancements/
# Override BASE_IMAGE to build from another registry, e.g.
# make docker-build IMG=<img> BASE_IMAGE=docker.io/library/golang:1.27
.PHONY: docker-build
docker-build: ## Build docker image with the manager.
	$(CONTAINER_TOOL) build $(if $(BASE_IMAGE),--build-arg BASE_IMAGE=$(BASE_IMAGE)) -t ${IMG} .

.PHONY: docker-push
docker-push: ## Push docker image with the manager.
	$(CONTAINER_TOOL) push ${IMG}

# PLATFORMS defines the target platforms for the manager image be built to provide support to multiple
# architectures. (i.e. make docker-buildx IMG=myregistry/mypoperator:0.0.1). To use this option you need to:
# - be able to use docker buildx. More info: https://docs.docker.com/build/buildx/
# - have enabled BuildKit. More info: https://docs.docker.com/develop/develop-images/build_enhancements/
# - be able to push the image to your registry (i.e. if you do not set a valid value via IMG=<myregistry/image:<tag>> then the export will fail)
# To adequately provide solutions that are compatible with multiple platforms, you should consider using this option.
PLATFORMS ?= linux/arm64,linux/amd64,linux/s390x,linux/ppc64le
.PHONY: docker-buildx
docker-buildx: ## Build and push docker image for the manager for cross-platform support
	# copy existing Dockerfile and insert --platform=${BUILDPLATFORM} into Dockerfile.cross, and preserve the original Dockerfile
	sed -e '1 s/\(^FROM\)/FROM --platform=\$$\{BUILDPLATFORM\}/; t' -e ' 1,// s//FROM --platform=\$$\{BUILDPLATFORM\}/' Dockerfile > Dockerfile.cross
	- $(CONTAINER_TOOL) buildx create --name kueue-compute-domain-builder
	$(CONTAINER_TOOL) buildx use kueue-compute-domain-builder
	- $(CONTAINER_TOOL) buildx build --push --platform=$(PLATFORMS) $(if $(BASE_IMAGE),--build-arg BASE_IMAGE=$(BASE_IMAGE)) --tag ${IMG} -f Dockerfile.cross .
	- $(CONTAINER_TOOL) buildx rm kueue-compute-domain-builder
	rm Dockerfile.cross

# kustomize-build-default renders config/default with the controller image set to IMG.
# It works on a temporary copy of config/, so tracked files stay unchanged.
define kustomize-build-default
tmpdir="$$(mktemp -d)"; \
trap 'rm -rf "$$tmpdir"' EXIT; \
cp -R config "$$tmpdir/config"; \
printf 'apiVersion: kustomize.config.k8s.io/v1beta1\nkind: Kustomization\nresources:\n- config/default\n' > "$$tmpdir/kustomization.yaml"; \
(cd "$$tmpdir" && "$(KUSTOMIZE)" edit set image "controller=${IMG}"); \
"$(KUSTOMIZE)" build "$$tmpdir"
endef

.PHONY: build-installer
build-installer: manifests generate kustomize ## Generate a consolidated YAML with CRDs and deployment.
	mkdir -p dist
	$(kustomize-build-default) > dist/install.yaml

##@ Deployment

ifndef ignore-not-found
  ignore-not-found = false
endif

.PHONY: install
install: manifests kustomize ## Install CRDs into the K8s cluster specified in ~/.kube/config.
	@out="$$( "$(KUSTOMIZE)" build config/crd 2>/dev/null || true )"; \
	if [ -n "$$out" ]; then echo "$$out" | "$(KUBECTL)" apply -f -; else echo "No CRDs to install; skipping."; fi

.PHONY: uninstall
uninstall: manifests kustomize ## Uninstall CRDs from the K8s cluster specified in ~/.kube/config. Call with ignore-not-found=true to ignore resource not found errors during deletion.
	@out="$$( "$(KUSTOMIZE)" build config/crd 2>/dev/null || true )"; \
	if [ -n "$$out" ]; then echo "$$out" | "$(KUBECTL)" delete --ignore-not-found=$(ignore-not-found) -f -; else echo "No CRDs to delete; skipping."; fi

.PHONY: deploy
deploy: manifests kustomize ## Deploy controller to the K8s cluster specified in ~/.kube/config.
	$(kustomize-build-default) | "$(KUBECTL)" apply -f -

.PHONY: undeploy
undeploy: kustomize ## Undeploy controller from the K8s cluster specified in ~/.kube/config. Call with ignore-not-found=true to ignore resource not found errors during deletion.
	"$(KUSTOMIZE)" build config/default | "$(KUBECTL)" delete --ignore-not-found=$(ignore-not-found) -f -

##@ Dependencies

## Location to install dependencies to
LOCALBIN ?= $(shell pwd)/bin
$(LOCALBIN):
	mkdir -p "$(LOCALBIN)"

## Tool Binaries
KUBECTL ?= kubectl
KIND ?= kind
HELM = $(LOCALBIN)/helm
KUSTOMIZE ?= $(LOCALBIN)/kustomize
CONTROLLER_GEN ?= $(LOCALBIN)/controller-gen
ENVTEST ?= $(LOCALBIN)/setup-envtest
GOLANGCI_LINT = $(LOCALBIN)/golangci-lint

## Tool Versions
KUSTOMIZE_VERSION ?= v5.8.1
CONTROLLER_TOOLS_VERSION ?= v0.22.0
HELM_VERSION ?= v4.3.2

#KUEUE_VERSION is the Kueue release to install for e2e tests, derived from go.mod
KUEUE_VERSION ?= $(shell v='$(call gomodver,sigs.k8s.io/kueue)'; \
  [ -n "$$v" ] || { echo "Set KUEUE_VERSION manually (kueue replace has no tag)" >&2; exit 1; }; \
  printf '%s\n' "$$v")
KUEUE_MANIFESTS_URL ?= https://github.com/kubernetes-sigs/kueue/releases/download/$(KUEUE_VERSION)/manifests.yaml
KUEUE_NAMESPACE := kueue-system

#ENVTEST_VERSION is the controller-runtime version to use for setup-envtest, derived from go.mod
ENVTEST_VERSION ?= $(shell v='$(call gomodver,sigs.k8s.io/controller-runtime)'; \
  [ -n "$$v" ] || { echo "Set ENVTEST_VERSION manually (controller-runtime replace has no tag)" >&2; exit 1; }; \
  printf '%s\n' "$$v")

#ENVTEST_K8S_VERSION is the version of Kubernetes to use for setting up ENVTEST binaries (i.e. 1.31)
ENVTEST_K8S_VERSION ?= $(shell v='$(call gomodver,k8s.io/api)'; \
  [ -n "$$v" ] || { echo "Set ENVTEST_K8S_VERSION manually (k8s.io/api replace has no tag)" >&2; exit 1; }; \
  printf '%s\n' "$$v" | sed -E 's/^v?[0-9]+\.([0-9]+).*/1.\1/')

GOLANGCI_LINT_VERSION ?= v2.15.0
.PHONY: kustomize
kustomize: $(KUSTOMIZE) ## Download kustomize locally if necessary.
$(KUSTOMIZE): $(LOCALBIN)
	$(call go-install-tool,$(KUSTOMIZE),sigs.k8s.io/kustomize/kustomize/v5,$(KUSTOMIZE_VERSION))

.PHONY: helm
helm: ## Download helm locally if necessary.
	@if [ "$$("$(HELM)" version --template '{{.Version}}' 2>/dev/null)" = "$(HELM_VERSION)" ]; then exit 0; fi; \
	echo "Downloading helm $(HELM_VERSION) locally..."; \
	platform="$$(go env GOOS)-$$(go env GOARCH)"; \
	case "$$platform" in \
		linux-amd64|linux-arm64|linux-ppc64le|linux-s390x|darwin-amd64|darwin-arm64) ;; \
		*) echo "Unsupported helm platform: $$platform" >&2; exit 1 ;; \
	esac; \
	tmp_dir=$$(mktemp -d); \
	trap 'rm -rf "$$tmp_dir"' EXIT; \
	archive="helm-$(HELM_VERSION)-$$platform.tar.gz"; \
	curl -fsSL --retry 3 --connect-timeout 10 --max-time 300 -o "$$tmp_dir/$$archive" "https://get.helm.sh/$$archive"; \
	curl -fsSL --retry 3 --connect-timeout 10 --max-time 300 -o "$$tmp_dir/$$archive.sha256sum" "https://get.helm.sh/$$archive.sha256sum"; \
	if command -v sha256sum >/dev/null; then \
		(cd "$$tmp_dir" && sha256sum -c "$$archive.sha256sum"); \
	else \
		(cd "$$tmp_dir" && shasum -a 256 -c "$$archive.sha256sum"); \
	fi || exit 1; \
	tar -xzf "$$tmp_dir/$$archive" -C "$$tmp_dir" "$$platform/helm"; \
	mkdir -p "$(LOCALBIN)"; \
	install -m 0755 "$$tmp_dir/$$platform/helm" "$(HELM)"

.PHONY: controller-gen
controller-gen: $(CONTROLLER_GEN) ## Download controller-gen locally if necessary.
$(CONTROLLER_GEN): $(LOCALBIN)
	$(call go-install-tool,$(CONTROLLER_GEN),sigs.k8s.io/controller-tools/cmd/controller-gen,$(CONTROLLER_TOOLS_VERSION))

.PHONY: setup-envtest
setup-envtest: envtest ## Download the binaries required for ENVTEST in the local bin directory.
	@echo "Setting up envtest binaries for Kubernetes version $(ENVTEST_K8S_VERSION)..."
	@"$(ENVTEST)" use $(ENVTEST_K8S_VERSION) --bin-dir "$(LOCALBIN)" -p path || { \
		echo "Error: Failed to set up envtest binaries for version $(ENVTEST_K8S_VERSION)."; \
		exit 1; \
	}

.PHONY: envtest
envtest: $(ENVTEST) ## Download setup-envtest locally if necessary.
$(ENVTEST): $(LOCALBIN)
	$(call go-install-tool,$(ENVTEST),sigs.k8s.io/controller-runtime/tools/setup-envtest,$(ENVTEST_VERSION))

.PHONY: golangci-lint
golangci-lint: $(GOLANGCI_LINT) ## Download golangci-lint locally if necessary.
$(GOLANGCI_LINT): | $(LOCALBIN)
	$(call go-install-tool,$(GOLANGCI_LINT),github.com/golangci/golangci-lint/v2/cmd/golangci-lint,$(GOLANGCI_LINT_VERSION))
	@if [ -f .custom-gcl.yml ]; then \
		if [ ! -f "$(GOLANGCI_LINT)-$(GOLANGCI_LINT_VERSION).custom" ] || [ .custom-gcl.yml -nt "$(GOLANGCI_LINT)-$(GOLANGCI_LINT_VERSION).custom" ]; then \
			echo "Building custom golangci-lint with plugins..." && \
			"$(GOLANGCI_LINT)" custom --destination "$(LOCALBIN)" --name golangci-lint-custom && \
			mv -f "$(LOCALBIN)/golangci-lint-custom" "$(GOLANGCI_LINT)-$(GOLANGCI_LINT_VERSION)" && \
			ln -sf "$$(realpath "$(GOLANGCI_LINT)-$(GOLANGCI_LINT_VERSION)")" "$(GOLANGCI_LINT)" && \
			touch "$(GOLANGCI_LINT)-$(GOLANGCI_LINT_VERSION).custom"; \
		fi; \
	fi

# go-install-tool will 'go install' any package with custom target and name of binary, if it doesn't exist
# $1 - target path with name of binary
# $2 - package url which can be installed
# $3 - specific version of package
define go-install-tool
@[ -f "$(1)-$(3)" ] && [ "$$(readlink -- "$(1)" 2>/dev/null)" = "$(1)-$(3)" ] || { \
set -e; \
package=$(2)@$(3) ;\
echo "Downloading $${package}" ;\
rm -f "$(1)" ;\
GOBIN="$(LOCALBIN)" go install $${package} ;\
mv "$(LOCALBIN)/$$(basename "$(1)")" "$(1)-$(3)" ;\
} ;\
ln -sf "$$(realpath "$(1)-$(3)")" "$(1)"
endef

define gomodver
$(shell go list -m -f '{{if .Replace}}{{.Replace.Version}}{{else}}{{.Version}}{{end}}' $(1) 2>/dev/null)
endef
