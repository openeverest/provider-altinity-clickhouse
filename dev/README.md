# Provider development with Tilt

This directory contains a [Tilt](https://tilt.dev/) setup for developing
`provider-altinity-clickhouse`. It installs the latest released OpenEverest
v2 core and then builds and deploys this provider, with live-reload on every
code change.

You do **not** need a local checkout of the OpenEverest core.

## Prerequisites

- [Docker](https://docs.docker.com/get-docker/)
- [kubectl](https://kubernetes.io/docs/tasks/tools/)
- [Helm](https://helm.sh/docs/intro/install/)
- [k3d](https://k3d.io/)
- [Tilt](https://docs.tilt.dev/install.html)

## Quick start

```bash
# 1. (Optional) configure the environment
cp dev/.env.example dev/.env

# 2. Create the local cluster and start Tilt
make dev-up
```

Tilt opens its dashboard at <http://localhost:10350>. Once everything is green:

- The Everest UI/API is available at <http://localhost:8080>
  (default credentials: `admin` / `admin`).
- Apply an example Instance to exercise the provider:

  ```bash
  kubectl apply -f examples/instance-example.yaml
  kubectl get instances -w
  ```

Edit any provider Go code and Tilt rebuilds the binary and live-updates the
running pod without recreating it.

To tear things down:

```bash
make dev-down      # stop Tilt (keeps the cluster)
make dev-destroy   # stop Tilt and delete the cluster
```

## Using a cluster you already have

`make dev-up` creates a local k3d cluster, which is what we recommend for day-to-day
work. Development itself only needs *a* cluster, though - kind, GKE, or a shared dev
cluster work just as well, and are often faster for multi-node testing. Skip
`make dev-up`, point Tilt at the context, and push images to a registry the cluster
can pull from:

```bash
cp dev/.env.example dev/.env   # set K8S_CONTEXT and DOCKER_REGISTRY_URL
tilt up -f dev/Tiltfile
```

## Configuration

All settings live in `dev/.env` (see `dev/.env.example`). Common options:

| Variable | Default | Description |
|----------|---------|-------------|
| `INSTALL_OPENEVEREST` | `true` | Install the released OpenEverest core. |
| `OPENEVEREST_VERSION` | `2.0.0-alpha.2` | Core chart version to install. |
| `OPENEVEREST_CHART_DIR` | _(unset)_ | Install a local core chart (e.g. `../helm-charts/charts/everest`, relative to the repository root) instead of the released one. |
| `OPENEVEREST_IMAGE` | _(unset)_ | Core image (`repository:tag`) to run instead of the chart's. |
| `PROVIDER_NAMESPACE` | `default` | Namespace for the provider + ClickHouse operator. |
| `K8S_CONTEXT` | _(unset)_ | Restrict Tilt to a specific Kubernetes context. |
| `DOCKER_REGISTRY_URL` | _(unset)_ | Push images here instead of the cluster's local registry. |

> **Note:** `OPENEVEREST_VERSION` defaults to the core release `go.mod` requires;
> keep it an exact version. OpenEverest v2 only publishes pre-releases, which
> Helm's default resolution skips — it would install v1, whose CRDs a v2
> provider cannot use. A range such as `>=2.0.0-0 <3.0.0` does not help either:
> SemVer sorts pre-release labels alphabetically, so `2.0.0-dev.4` ranks above
> `2.0.0-alpha.2`. Move it together with the core version in `go.mod`.
>
> While `go.mod` requires a commit of core `main` whose contract has changed
> since the last release, the chart's stamp is a development value, such as
> `2.0.0-alpha.2.next`, and no released core serves this provider: the chart
> refuses to install on one, and the provider would stay unready there. Run core
> `main` instead, as described in
> [Developing against an unreleased core](#developing-against-an-unreleased-core).

## Developing against an unreleased core

To test against core `main` without building it, install the core chart from
an [openeverest/helm-charts](https://github.com/openeverest/helm-charts)
checkout and run the image core's CI publishes from `main` (amd64 only). From
the repository root:

```bash
git clone https://github.com/openeverest/helm-charts ../helm-charts
helm repo add percona https://percona.github.io/percona-helm-charts
helm dependency build ../helm-charts/charts/everest
OPENEVEREST_CHART_DIR=../helm-charts/charts/everest \
OPENEVEREST_IMAGE=ghcr.io/openeverest/openeverest-dev:0.0.0 \
  tilt up -f dev/Tiltfile
```

The integration workflow does the same while `OPENEVEREST_CHARTS_REF` is set.

## Production-profile testing

The production profile has a portable test case that expects at least three
Ready nodes and an enforcing NetworkPolicy controller. It verifies the
`clickhouse-production` preset's hard node spread, Keeper quorum, TLS, secure
client access, three-replica replication, and actual plaintext denial.

Run it locally on a three-worker k3d cluster:

```bash
make k3d-production-cluster-up
tilt ci -f dev/Tiltfile
make test-production
```

The same test can run on an existing managed or physical cluster without
creating a new test abstraction:

```bash
K8S_CONTEXT=my-test-cluster \
OPERATOR_RUN_AS_USER=65534 \
OPERATOR_RUN_AS_GROUP=65534 \
  tilt ci -f dev/Tiltfile
make test-production
```

Set `DOCKER_REGISTRY_URL` when the provider image must be pushed to a registry
the external cluster can pull from. The numeric operator ID is optional on
platforms that assign IDs through an SCC; use the values the external cluster
requires. The test lowers only CPU, memory, and PVC sizes for constrained
execution;
it keeps the production preset's replica counts, topology spread, TLS mode, and
NetworkPolicy assumptions unchanged.

The GitHub workflow runs the k3d variant on `main`, on a nightly schedule, and
on manual dispatch. The regular integration workflow stays single-node and
fast.

## Backup and restore testing

The `backup` integration case installs an S3 mock itself and exercises the
bundled operator's `ClickHouseBackup` and `ClickHouseRestore` resources through
OpenEverest:

```bash
make test-integration INTEGRATION_CASES=test/integration/cases/backup
```

It verifies on-demand backup/restore and a replicated table after restore. The
provider's dev chart does not install persistent S3 infrastructure.

## Developing the core and the provider together

When you need to test against a locally built core (not a release), run two
Tilt instances against the same cluster:

1. In the **openeverest** core repo, start the core dev environment
   (`make dev-up`). It manages `everest-system` and the core CRDs.
2. In this repo, start the provider Tilt instance on a different port with the
   core installation disabled:

   ```bash
   INSTALL_OPENEVEREST=false tilt up -f dev/Tiltfile --port 10351
   ```

The two instances manage disjoint Kubernetes objects, so they run side by side
without conflicting. With `INSTALL_OPENEVEREST=false`, the OpenEverest core
CRDs are expected to already exist in the cluster (installed by the core Tilt
instance).
