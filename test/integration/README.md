# Integration tests (chainsaw)

End-to-end tests that run against a real Kubernetes cluster with the OpenEverest
core, this provider, and the bundled Altinity ClickHouse operator installed.

## Prerequisites

- A running cluster with OpenEverest core + this provider deployed. The easiest
  way is the local dev stack:

  ```bash
  make dev-up        # k3d cluster + OpenEverest core + provider (Tilt)
  ```

- [`chainsaw`](https://kyverno.github.io/chainsaw/) on your `PATH`:

  ```bash
  go install github.com/kyverno/chainsaw@v0.2.15
  ```

## Run

```bash
make test-integration
```

This runs `chainsaw test test/integration/cases --config test/integration/chainsaw-config.yaml`.
Run a single case with `make test-integration INTEGRATION_CASES=test/integration/cases/<case>`;
CI runs the cases this way, each in its own k3d cluster: most on every PR, and
`production`, `upgrade-chain` and `failures` nightly on every supported Kubernetes version.
Tests run in the fixed `default` namespace (matching how the dev stack installs
the provider), not chainsaw's default ephemeral per-test namespace.

## Cases

### `backup`

Installs an S3 mock and provisions a replicated Instance. It asserts the
Altinity backup sidecar, takes an on-demand backup, drops and restores a
replicated table, and verifies the restored row on every replica.

### `backup-schedule`

A schedule that runs every minute and keeps 2 backups. Each gets a `Backup`, and
the oldest goes with its data. With the schedule disabled, a deleted `Backup` takes
its data along and does not come back, and another one is restored. It stays when
the schedule is removed, and when the retention of the same schedule, added again,
removes a newer one.

### `restore-new-instance`

Deletes a replicated Instance, keeping its `Backup`, and seeds a new one with it
(`spec.dataSource`), which must not be `Ready` before. Then restores the same
`Backup` into the running Instance. The schedule of the new Instance waits for
both and writes to the Instance's own path; the source's backup stays unchanged.

### `standalone`

Provisions a standalone (single-replica) Instance and asserts:

- The CHI converges to `Completed` with a single replica.
- Custom engine `configuration` propagates to the CHI's
  `spec.configuration.settings`.
- No `ClickHouseKeeperInstallation` is provisioned for it.
- Changing the memory limit of the running cluster leaves the Instance
  `Provisioned` and not `Ready` while the pod rolls, then `Ready` again with
  the CHI at the new limit.

### `replicated`

Provisions a replicated (2-replica) Instance and asserts:

1. The Keeper is provisioned and `Completed`.
2. The CHI converges to `Completed` with 2 replicas.
3. Custom engine `configuration` propagates to the CHI's
   `spec.configuration.settings`.
4. A `ReplicatedMergeTree` table created on one replica, and a row inserted
   into it, appears on the other replica — proving the Keeper wiring works
   end-to-end, not just that both CRs reached `Completed`.
5. Without a `schedulingPolicy`, both the CHI and the CHK pod templates carry
   the default preferred pod anti-affinity (hostname and zone), and both volume
   claim templates carry the default `Delete` reclaim policy.
6. Deleting the Instance removes the ClickHouse and Keeper volumes.

### `retention`

Provisions a standalone Instance with `storageReclaimPolicy: Retain` and:

1. Writes rows, deletes the Instance and asserts the data PVC is retained.
2. Recreates the Instance under the same name and asserts the rows are back.
3. Unsets `storageReclaimPolicy`, deletes the Instance and asserts the PVC is
   removed.

### `upgrade`

Provisions a standalone Instance on the `26.3` bundle, writes rows, then:

1. Moves it to `26.8` and asserts it is not `Ready` while the image rolls out,
   then `Ready` on the 26.8 image, with the `Upgrading` condition back to
   `False`, the rows intact and `version()` reporting 26.8.
2. Moves it back to `26.3` and asserts admission rejects the downgrade: the
   CHI stays on 26.8.

### `expose`

Provisions a standalone Instance with a `LoadBalancer` Service and asserts the
Altinity operator creates the root `clickhouse-<name>` Service with the
requested `type`, annotations, and `loadBalancerSourceRanges`. The connection
Secret's `host` and `uri` then point at the load balancer address, with
`internal_host` keeping the in-cluster Service. Switching to a `NodePort`
Service publishes `http_port_node_port` and `native_port_node_port`.

### `scheduling`

Provisions a standalone Instance with an engine `schedulingPolicy` and asserts
the node selector, tolerations, affinity and topology spread constraints land
on the CHI pod template and the running pod. The spread constraint is declared
without a selector, so the provider scopes it to the engine pods' labels.

### `presets`

Asserts the chart installs the standalone, general replicated, and production
`ClusterInstancePreset`s; that all are admitted as Instance specs (server-side
dry run through the provider's admission webhook); and that an Instance
created from the standalone preset becomes `Ready`. The replicated presets
are only dry-run because they require several nodes.

### `production`

Runs separately from the regular single-node matrix. It requires at least
three nodes with NetworkPolicy enforcement, creates an Instance from the
`clickhouse-production` preset, and verifies hard ClickHouse/Keeper node spread,
Keeper quorum, three-way replication, secure client access, and actual
plaintext denial. The case is portable between the three-worker k3d fixture and
an existing external cluster.

### `failures`

Runs in the production workflow, on at least three nodes. Creates an Instance
from the `clickhouse-production` preset and takes parts of it down one after
another, while a client inserts through the client Service:

1. A ClickHouse server; every Keeper server in turn; two Keeper servers at once.
2. A ClickHouse server while the operator and the provider are down, with a
   change to the Instance that applies once they are back.
3. A node drained for maintenance. The disruption budgets refuse to drain a
   second one meanwhile.
4. A lost node, with the operator and the provider on it, when `NODE_STOP` and
   `NODE_START` name commands that stop and start one (`docker stop` and
   `docker start` with k3d). The Instance must report it within 150 seconds.
5. Everything at once.

The Instance recovers by itself each time. Inserts never stop for more than a
minute, three without a Keeper quorum and ten after everything died. At the
end every replica has every row the client saw committed, once.

### `monitoring`

Claims a test `MonitoringClass` that requires metrics by hand (no extension runs),
seeds the `PodMonitor` earlier releases created, provisions a standalone Instance
listing a destination of the class (with the deprecated `podMonitor: enabled`), and
asserts:

1. Core reports the class compatible with the provider: `ExtensionManaged`, no
   disruption, since ClickHouse serves metrics natively.
2. Core creates the `MonitoringBinding`, and the provider publishes the engine's
   endpoint (`metrics` port, `/metrics`, kind `clickhouse`) in
   `status.monitoring.sources`.
3. The endpoint serves ClickHouse metrics (scraped through the API server's pod proxy).
4. The legacy `PodMonitor` is deleted and none is created.
5. Dropping the entry deletes the binding and keeps the published endpoint.

### `user`

Provisions a standalone Instance seeded with credentials through
`spec.userSecretRef` (`dba` / a known password) and asserts:

1. The `<name>-credentials` Secret holds the seeded username and password, the
   password digest, and the generated credentials for the `default` user,
   replication fetches and the cluster secret.
2. The CHI references every password from that Secret (by digest or environment
   variable), configures `interserver_http_credentials` and the cluster secret,
   and the seeded user can log in while a password-less `default` login fails.
3. Editing `password` in the credentials Secret rotates it: after the pod rolls
   the new password works, the old one is rejected, and the connection Secret
   carries the new password.

### `tls`

Provisions a replicated Instance with `spec.parameters.tls` (`mode: requireTLS`,
the provider's CA, an additional name) and asserts (needs cert-manager,
installed by the dev stack):

1. cert-manager issues the server certificate into the `<name>-server-tls`
   `kubernetes.io/tls` Secret, covering the client and replica Services and
   the additional name.
2. The CHI serves HTTPS `8443` and native `9440`, its cluster is `secure`,
   replicas fetch parts over HTTPS (`9010`), and ClickHouse is wired to Keeper's
   client Services on `2281` over TLS. The CHK is TLS-only and mounts the same
   certificate. The client Service carries only the secure ports; the
   `<name>-plaintext` and `<name>-keeper-access` NetworkPolicies limit the
   plaintext ports and Keeper; the connection Secret reports port `8443` and
   the CA.
3. Clients connect over `9440` and `8443` verifying the certificate against
   that CA, a distributed query reaches both replicas over TLS, ClickHouse's
   Keeper session runs over TLS, and rows replicate over HTTPS.
4. After the certificate Secret is re-issued, ClickHouse and Keeper serve the
   new certificate without restarting.
5. A name added to `additionalNames` is served by ClickHouse and Keeper
   without any pod being replaced or restarted.
6. Switching to `mode: preferTLS` restores the plaintext ports on the client
   Service and removes both NetworkPolicies.
7. Turning TLS off, an issuer and a certificate Secret are refused at
   admission.

### `tls-certificates`

Bring your own CA, with a company CA set up as a cert-manager `ClusterIssuer`
(needs cert-manager):

1. A standalone Instance with `tls.issuer` and an additional name: the server
   Certificate is requested from the company CA, and the provider creates no CA
   of its own.
2. A replicated Instance with `tls.certificateSecretName`: the CHI and the CHK
   mount the user's Secret, and nothing is requested from cert-manager.
3. For both, `ca.crt` of the connection Secret is the company CA, and a client
   trusting only that CA verifies ports `8443` and `9440` by the Service name
   and by the external name, and not by another name.
4. With the user's certificate, a distributed query reaches both replicas over
   TLS, ClickHouse's Keeper session runs over TLS, and rows replicate over
   HTTPS.
5. An Instance whose certificate Secret misses the in-cluster names reports
   `InvalidReference`, naming them, and nothing is created for it.
6. Another certificate Secret for the running Instance is refused at admission.

The CI cluster does not enforce NetworkPolicies, so blocking the plaintext
ports is only asserted through the policies themselves.

### `upgrade-replicated`

Provisions a replicated Instance (2 replicas, 3 Keeper nodes) on the `26.3`
bundle and starts a client pod that inserts a row a second through the client
Service. Moving it to `26.8` makes the Instance not `Ready` while the images
roll out, then `Ready` with ClickHouse and Keeper on the 26.8 images, and:

1. Writes never stop for more than 60 seconds while the nodes roll one at a
   time.
2. Both replicas run 26.8, hold the same rows, and none of the rows the client
   saw committed is missing.

### `provider-upgrade`

Upgrades the provider chart from the last published release to this checkout,
the way users do:

1. Moves the provider's Helm release to the published chart and image (the
   latest version in `oci://ghcr.io/openeverest/charts`; set `PUBLISHED_VERSION`
   to start from an older one).
2. Creates an Instance with two shards of two replicas and backups on, writes
   rows and takes a backup.
3. Runs `helm upgrade` back to this checkout's chart and image, with the
   preflight hook on.
4. For two minutes the Instance stays `Ready`, a client in another pod
   connects as before, and no ClickHouse or Keeper server restarts: a change
   the new release would roll out is held as pending maintenance.
5. Approves whatever is held, waits for it to roll out, and checks that a
   client connects, the rows, and replication.
6. Restores the backup taken before the upgrade.

A step cleanup restores this build if the case fails. The case swaps the
provider out from under the cluster, so it does not run alongside the others.

### `upgrade-chain`

Runs in the production workflow, not on pull requests. Upgrades a replicated
Instance through every ClickHouse bundle, 24.8 to 26.8, checking versions, rows
and replication after each step:

1. The operator and the provider restart in the middle of the last step, which
   still completes.
2. A change that keeps a replica from starting stops there: the other replica
   serves, and the Instance is not `Ready`. Reverting it recovers the Instance.
3. A standalone Instance moves from 25.5 to 26.3.

### `scale`

Scales a replicated Instance from 2 to 3 replicas, back to 2 and to 3 again:

1. The new replica gets the `ReplicatedMergeTree` table and its rows.
2. With the `Retain` policy, the removed replica keeps its PVC and its
   Keeper registration (3 total, 2 active), and writes continue.
3. Scaled back up, it rejoins and catches up on the rows written meanwhile.
4. Deleted and created again, the Instance comes back with its rows and accepts
   writes.

### `day2`

Day-2 operations on a replicated Instance:

1. A `configuration` change that ClickHouse applies live reaches both replicas
   without a restart; one that needs a restart restarts both, one at a time.
2. A deleted ClickHouse pod comes back and catches up on rows written while
   it was down.
3. Inserts succeed while a Keeper pod is down, and Keeper recovers.
4. Growing `storage.size` expands the volumes when their StorageClass allows
   it. Otherwise, as with the CI cluster's `local-path` class, the provider
   blocks the Instance (`Ready` condition with reason `InvalidReference`, the
   CHI untouched), and reverting the size recovers the Instance.

### `topology-change`

Asks a running standalone Instance for the replicated topology. OpenEverest
refuses the change, naming `spec.topology.type`, and the Instance stays
standalone and `Ready`, with no Keeper.

### `admission`

Exercises the provider's admission webhook with a standalone Instance asking
for two replicas:

1. The write is rejected, with `--dry-run=server` and for real, naming
   `spec.components[engine].replicas`.
2. With the provider scaled to 0 it is admitted, and once the provider is back
   the Instance's `Ready` condition reports `ValidationFailed` with that error.
3. An update adding a CPU limit below 1 is rejected for that limit only, while
   an update changing the memory limit alone is admitted.
4. With one replica the provider creates the `ClickHouseInstallation`.
5. An Instance naming a missing `spec.userSecretRef` Secret is admitted with a
   warning.

The case scales the provider down, so it does not run alongside the others.

### `sharding`

Provisions a replicated Instance with `numShards: 2` and one replica per shard:

1. The CHI has 2 shards of 1 replica and is wired to Keeper.
2. Rows inserted through a `Distributed` table over a `ReplicatedMergeTree`
   table spread over both shards.
3. Raising `numShards` to 3: the new shard gets both tables, keeps no
   existing rows, reads every row through the `Distributed` table, and new
   rows reach it.
4. Lowering `numShards` is rejected at admission, and the CHI keeps 3 shards.

The day-2 cases share helpers in [`lib/clickhouse.sh`](lib/clickhouse.sh).

Each case cleans up its Instance in a `finally` block (the provider's own
finalizer logic garbage-collects the CHI/CHK).
