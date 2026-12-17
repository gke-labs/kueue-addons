# kueue-compute-domain-controller

An experimental [Kueue](https://github.com/kubernetes-sigs/kueue) `AdmissionCheck` controller that manages NVIDIA DRA [`ComputeDomain`](https://github.com/kubernetes-sigs/dra-driver-nvidia-gpu) objects for multi-node GPU workloads on Kubernetes.

## Overview

When a Kueue `ClusterQueue` attaches an `AdmissionCheck` handled by `kueue-addons.gke.io/compute-domain`, `kueue-compute-domain-controller` runs three controllers and a Pod mutating webhook:

- **AdmissionCheck controller:** Sets `Active=True` on managed `AdmissionCheck` objects when `spec.parameters` is unset, or `Active=False` (`ParametersNotSupported`) when parameters are provided.
- **Workload controller:** For reserved `Workload`s that request a configured extended resource (default `nvidia.com/gpu`), creates a per-attempt `ComputeDomain`, waits for the NVIDIA DRA driver to create the workload `ResourceClaimTemplate`, activates the `ComputeDomain`, injects `compute-domain.kueue-addons.gke.io/name` and `compute-domain.kueue-addons.gke.io/containers` into `PodSetUpdates`, and marks the check `Ready`. CPU-only workloads pass with empty `PodSetUpdates` and no `ComputeDomain`.
- **Cleanup controller:** Deletes stale, superseded, or orphaned `ComputeDomain` objects when their owner `Workload` finishes, is evicted, loses quota reservation, stops referencing the check, or is missing (for example after `--cascade=orphan`), waiting up to `--teardown-timeout` for labeled active Pods to terminate. Normal `Workload` (or parent `Job`/`JobSet`) deletion cascades to the owned `ComputeDomain` via its Kubernetes `OwnerReference`, bypassing `--teardown-timeout`.
- **Pod webhook:** Injects a `ResourceClaimTemplate` claim and container `resources.claims` entries into new Pods carrying `compute-domain.kueue-addons.gke.io/name`, and rejects malformed ComputeDomain Pod metadata.

## Prerequisites

- Go `v1.27+` (for local builds and tests)
- Access to a Kubernetes cluster with:
  - Dynamic Resource Allocation (`resource.k8s.io/v1` `ResourceClaimTemplate`)
  - [Kueue](https://github.com/kubernetes-sigs/kueue) (`v1beta2` CRDs and controller)
  - NVIDIA DRA GPU driver `ComputeDomain` CRD (`computedomains.resource.nvidia.com`)
- Docker (or compatible `CONTAINER_TOOL`) and [Kind](https://kind.sigs.k8s.io/) `v0.33+` (for container builds and E2E tests using the default Kubernetes `v1.37.0` node image; `make helm` downloads Helm locally automatically)

## Configuration

### Controller Flags

| Flag | Default | Description |
| :--- | :--- | :--- |
| `--managed-resources` | `nvidia.com/gpu` | Comma-separated list of 1 to 8 extended resource names whose PodSets and containers receive ComputeDomain metadata. |
| `--teardown-timeout` | `5m` | Maximum wait (`0s` to `1h`) for active labeled Pods to stop before the controller deletes a stale `ComputeDomain`; `0s` deletes immediately. Does not apply when a `Workload` (or its parent `Job`/`JobSet`) is deleted and Kubernetes garbage collection removes the owned `ComputeDomain` via `OwnerReference`. |
| `--pending-timeout` | `10m` | Maximum wait (`0s` to disable, or `1m` to `24h`) for a managed `AdmissionCheck` on a `Workload` with reserved quota to stay `Pending` before transitioning to `Retry` with exponential backoff (`60s` base, `1h` cap) so Kueue releases quota. Set to at least `--teardown-timeout` so active-pod teardown can finish before `Retry`. Duplicate managed checks on one `Workload` transition to `Rejected` immediately. |
| `--cleanup-resync-period` | `10m` | Periodic resync interval (`1m` to `24h`) for managed `ComputeDomain` objects. |
| `--leader-elect` | `false` | Enable leader election (`true` in the default deployment manifests). |
| `--metrics-bind-address` | `0` | Metrics bind address (`:8443` in `config/default`, `0` disables metrics). |
| `--health-probe-bind-address` | `:8081` | Health and readiness probe bind address (`/healthz`, `/readyz`). |
| `--zap-devel` | `false` | Enable development console logging instead of production JSON logging. |

### Example `AdmissionCheck`

```yaml
apiVersion: kueue.x-k8s.io/v1beta2
kind: AdmissionCheck
metadata:
  name: compute-domain
spec:
  controllerName: kueue-addons.gke.io/compute-domain
```

Attach `compute-domain` to a `ClusterQueue` via `spec.admissionChecksStrategy`.

## Webhook and certificates

The manager serves a mutating webhook for new Pods that have the `compute-domain.kueue-addons.gke.io/name` label.
The webhook adds a resource claim for the ComputeDomain `ResourceClaimTemplate` that the label names, and a reference to that claim in each container that the `compute-domain.kueue-addons.gke.io/containers` annotation lists.

The webhook server needs a TLS serving certificate. These flags control the server and the certificate:

| Flag | Purpose |
| --- | --- |
| `--webhook-port` | Port of the webhook server. The default is `9443`. The range is `1` to `65535`. |
| `--webhook-cert-path` | Directory that contains the serving certificate and key. |
| `--enable-internal-cert-management` | Turns on the internal certificate rotator. The default is `false`. |
| `--internal-cert-namespace` | Namespace of the webhook Service and of the certificate Secret. |
| `--internal-cert-webhook-service-name` | Name of the webhook Service. The rotator uses it in the certificate DNS name. |
| `--internal-cert-webhook-secret-name` | Name of the Secret that stores the CA and the serving certificate. |
| `--internal-cert-mutating-webhook-name` | Name of the `MutatingWebhookConfiguration` that receives the CA bundle. |

The four `--internal-cert-*` flags apply only when the internal rotator is on.

There are two certificate modes:

- **Internal rotator.** This mode is on by default in `config/default`. The manager generates the certificate, stores it in the Secret, and injects the CA bundle into the `MutatingWebhookConfiguration`. `config/default` sets the four `--internal-cert-*` flags for you. The namespace comes from the downward API. The three names come from kustomize replacements, so they follow `namespace` and `namePrefix` in `config/default/kustomization.yaml`. An overlay that changes the namespace or adds a prefix on top of `config/default` does not update the three names or the namespace in the webhook `namespaceSelector`.
- **cert-manager.** cert-manager issues the certificate and injects the CA bundle. To switch, follow the `[CERTMANAGER]` steps in the comments of `config/default/kustomization.yaml`. Install cert-manager with its CA injector first.

`make run` starts the webhook server too, so a local run needs a serving certificate. Before you run it, put `tls.crt` and `tls.key` in `$TMPDIR/k8s-webhook-server/serving-certs`, or in `/tmp/k8s-webhook-server/serving-certs` if `TMPDIR` is not set.

## Metrics

The controller serves the metrics below on the controller-runtime metrics endpoint (`--metrics-bind-address`), next to the built-in controller-runtime metrics.
To scrape them with the Prometheus Operator, uncomment the `[PROMETHEUS]` section in `config/default/kustomization.yaml`. It adds the ServiceMonitor from `config/prometheus`.

| Metric name | Type | Description | Labels |
| --- | --- | --- | --- |
| `computedomain_controller_computedomains_created_total` | Counter | Attempts to create a ComputeDomain. | `result`: possible values are `success` or `error`<br> `replica_role`: one of `leader`, `follower`, or `standalone` |
| `computedomain_controller_computedomains_deleted_total` | Counter | Attempts to delete a ComputeDomain. | `result`: possible values are `success` or `error`<br> `replica_role`: one of `leader`, `follower`, or `standalone` |
| `computedomain_controller_active_computedomains` | Gauge | Managed ComputeDomains that exist and are not being deleted. | `replica_role`: one of `leader`, `follower`, or `standalone` |
| `computedomain_controller_admission_check_wait_time_seconds` | Histogram | Time that the AdmissionCheck of a Workload with reserved quota is Pending. | `replica_role`: one of `leader`, `follower`, or `standalone` |
| `computedomain_controller_orphans_cleaned_total` | Counter | ComputeDomains that the controller deleted because their Workload no longer exists and they had no matching OwnerReference. | `type`: the kind of orphan, only `computedomain` at this time<br> `replica_role`: one of `leader`, `follower`, or `standalone` |

The names, the `replica_role` label and the histogram buckets follow the Kueue conventions. See the [Kueue metrics reference](https://kueue.sigs.k8s.io/docs/reference/metrics/) and [Setup Prometheus](https://kueue.sigs.k8s.io/docs/tasks/manage/observability/setup_prometheus/).

Alert recommendations (adjust the thresholds to your cluster):

- Orphans continue to appear: `sum(rate(computedomain_controller_orphans_cleaned_total[30m])) > 0` for 1 hour.
- Create requests fail: `sum(rate(computedomain_controller_computedomains_created_total{result="error"}[15m])) / sum(rate(computedomain_controller_computedomains_created_total[15m])) > 0.1`. Use the same query with `computedomain_controller_computedomains_deleted_total` for delete requests.
- The admission check is slow: `histogram_quantile(0.95, sum by (le) (rate(computedomain_controller_admission_check_wait_time_seconds_bucket[30m]))) > 80`.

The controller records these Events on the Workload (or on the ComputeDomain for `ComputeDomainTeardownTimeout` when the Workload is gone): `ComputeDomainCreated`, `ComputeDomainDeleted`, `ComputeDomainCreateFailed`, `ComputeDomainDeleteFailed`, `ComputeDomainTeardownTimeout`, `DuplicateAdmissionChecks`, `ClaimTemplateNotReady`, `AdmissionCheckPendingTimeout`.

## Deployment

By default, `config/default` deploys the controller into the dedicated `kueue-compute-domain-system` namespace with `restricted` Pod Security Standards (`enforce`, `audit`, `warn`).

Build and push the image, then deploy using Kustomize:

```sh
make docker-build docker-push IMG=<registry>/kueue-compute-domain:<tag>
make deploy IMG=<registry>/kueue-compute-domain:<tag>
```

To generate a standalone multi-document manifest (`dist/install.yaml`) without modifying tracked files:

```sh
make build-installer IMG=<registry>/kueue-compute-domain:<tag>
kubectl apply -f dist/install.yaml
```

To remove the controller deployment and RBAC:

```sh
make undeploy
```

## Development and Testing

```sh
make lint-config && make lint   # Run golangci-lint configuration and code checks
make test                       # Run unit tests (generates cover.out)
make test-integration           # Run envtest integration suites (cleanup, combined, workload, webhook)
make test-e2e                   # Provision Kind + Mokka + DRA + JobSet + Kueue, run E2E, and tear down
```

`make setup-test-e2e` creates a 5-node Kind cluster (`v1.37.0`: 1 control-plane + 4 simulated GB200 workers in 2 NVLink cliques x 2 nodes) using the manifests in `test/e2e/config/`, installs [Mokka](https://github.com/NVIDIA/k8s-test-infra) (`nvml-mock`), the NVIDIA DRA GPU driver chart from `go.mod`, JobSet, and Kueue (with `KueueDRADeviceFeasibility` enabled via `test/e2e/config/kueue-manager-config.yaml`). Run `make cleanup-test-e2e` to tear down a cluster created manually with `make setup-test-e2e`.

## Contributing

See [`CONTRIBUTING.md`](../CONTRIBUTING.md) for details on how to contribute and `make help` for additional targets.

## License

Copyright 2026 Google LLC. Licensed under the Apache License, Version 2.0; see [`LICENSE`](../LICENSE).
