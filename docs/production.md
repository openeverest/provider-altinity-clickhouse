# Production contract

This document distinguishes configurations that are valid from the smaller
production profile.

The distinction is intentional:

- **Valid configuration:** admitted and reconciled by the provider. This
  includes development, test, experimental, and intentionally non-HA setups.
- **Production-recommended configuration:** a smaller profile with tested
  failure, upgrade, recovery, and observability expectations.

The provider does not reject a valid Instance merely because it is outside the
production profile. OpenEverest reports the relevant tradeoffs as warning
Events and admission warnings so users can deliberately choose a different
availability or recovery model.

## Production profile

The intended production profile is:

| Area | Production-recommended starting point |
|---|---|
| Topology | `replicated` |
| Replication | At least 2 ClickHouse replicas in every shard |
| Coordination | 3 ClickHouse Keeper nodes |
| Placement | Replicas spread across nodes; Keeper spread across nodes; zone spread where zones are available |
| Disruption control | Altinity PDBs enabled |
| Encryption | `requireTLS` |
| Storage | A StorageClass with working expansion, retention, and recovery behavior appropriate to the environment; set `storageReclaimPolicy: Retain` to keep volumes when an Instance is deleted (the default, also in the presets, is `Delete`) |
| Monitoring | A monitoring destination; it covers ClickHouse and Keeper |
| Recovery | A tested S3-compatible backup storage and restore procedure; current support is limited as described below |

The `clickhouse-production` preset follows the cluster-level parts of this
profile. Backup and monitoring destinations are namespace-scoped and must be
added for each Instance because a cluster preset cannot safely reference them.
An Instance created from the preset therefore still warns until those
dependencies are configured.

## Valid but not production-recommended

The following remain valid:

- `standalone`, for development, local testing, analytics, or a workload whose
  owner accepts the single-node failure mode;
- one ClickHouse replica per shard in a multi-shard layout, for scale-out
  experiments or workloads whose owner accepts losing one shard's availability
  until its host returns;
- soft or custom pod placement for clusters that cannot satisfy hard spread;
- `disabled` or `preferTLS` when transport security is handled elsewhere or
  encryption is intentionally not required;
- custom resource sizes and storage classes;
- custom configuration that does not override provider-owned settings.

These configurations may be useful and remain part of the provider's
primitives. They must not be interpreted as covered by the production
availability or recovery claim.

## Compatibility

The current release line is:

| Provider | OpenEverest | Altinity operator | Kubernetes | ClickHouse bundles |
|---|---|---|---|---|
| `1.0.x` | `2.0.0` | `0.28.x` (bundled) | `1.36` - `1.38` | `26.8`, `26.3`, `25.3`, `25.5`, `24.8` |
| `0.7.x` | `2.0.0-rc.1` | `0.28.x` (bundled) | `1.36` - `1.38` | `26.8`, `26.3`, `25.3`, `25.5`, `24.8` |
| `0.6.x` | `2.0.0-alpha.2` | `0.28.x` (bundled) | `1.36` - `1.38` | `26.8`, `26.3`, `25.3`, `25.5`, `24.8` |
| `0.5.x` | `2.0.0-alpha.2` | `0.28.x` (bundled) | `1.36` - `1.38` | `26.8`, `26.3`, `25.3`, `25.5`, `24.8` |

ClickHouse bundles and image pins are defined in
[`definition/versions.yaml`](../definition/versions.yaml). Past-support
versions remain available to existing Instances and produce deprecation
warnings; they are not new production choices.

## Upgrade contract

Today the provider:

- rejects a ClickHouse downgrade;
- gates provider-rendered rolling changes behind maintenance approval;
- preflights provider upgrades for removed versions and supported release
  windows;
- rolls ClickHouse and Keeper one host at a time through the Altinity
  operator.

Tests cover, on every supported Kubernetes version, each ClickHouse bundle in
turn from the oldest to the newest, an upgrade during which the operator and the
provider restart, and a rollout stopped by a replica that cannot start, which
recovers when the change is reverted. Every change of the provider is also
tested as an upgrade from its last release.

It does not currently promise cluster-wide rollback. If the Altinity operator
cannot complete a later host after earlier hosts succeeded, the cluster can
temporarily run mixed versions.

Upgrade only through advertised provider and operator releases. Do not skip
releases unless the compatibility matrix explicitly supports the hop.

## Data and topology guarantees

- Replication is table-engine-specific. Creating a schema on a replicated
  cluster does not automatically convert `MergeTree` into
  `ReplicatedMergeTree`.
- Adding shards copies recognized table schemas. It does not move existing
  rows onto new shards.
- Removing shards is rejected because the provider cannot prove that their
  data has been migrated.
- A one-replica shard is a valid scale-out topology, but loss of that shard's
  host makes its data unavailable until recovery.
- Volume loss is not covered by replication. Replication can rebuild a
  replica only when another current replica still holds the required data.

## Failures

An Instance of the `clickhouse-production` preset (three ClickHouse replicas and
three Keeper servers on different nodes) recovers by itself from the loss of:

- a ClickHouse or a Keeper server;
- a node, drained or lost, also the one the operator and the provider run on. The
  status of the Instances stands still until the provider runs again on another
  node, about a minute and a half after the loss;
- the operator and the provider: ClickHouse goes on without them, and pods that
  die come back;
- the Keeper quorum, or all pods at once, when their volumes survive.

These are tested nightly on every supported Kubernetes version, while a client
writes. Typical pauses of writes were a few seconds for a ClickHouse server or a
node, up to half a minute for Keeper servers, and a minute when everything died.
No row the client saw committed was lost.

Clients must retry: the inserts in flight fail when their server dies. Retry with
the same block, which ClickHouse then writes once.

Not covered: losing several nodes for good, and network partitions.

**Losing the volume of a replica needs a repair by hand.** The replica comes back
with an empty volume and without tables, and the client Service sends it queries,
which fail with `UNKNOWN_TABLE`. After a minute or two the Instance is no longer
`Ready`, with the reason `ReplicaLostTables` and the name of the replica; it stays
`Available`, as the other replicas serve. It is `Ready` again within a minute of
the repair. For every replicated table, with the name of the replica from that
message:

```sql
-- on a replica that has the table
SELECT create_table_query FROM system.tables WHERE database = 'db' AND name = 'events' FORMAT TSVRaw;
SYSTEM DROP REPLICA 'chi-<instance>-clickhouse-0-2' FROM TABLE db.events;
-- on the replica that lost its volume: the query above, then it fetches the rows
CREATE TABLE db.events ...
```

Tables that are not replicated lose the rows of that replica.

**A volume that is gone for good while its PVC is still there** (the PVC reads
`Lost`) leaves the pod `Pending` and the Instance not `Ready`. The operator
replaces the volume, but only when it next reconciles the installation: change the
Instance. It takes 5 to 20 minutes, and the replica can come back without its
tables, which needs the repair above.

## Backup and restore

The shipped BackupClass supports:

- on-demand full backup to one S3-compatible storage;
- schedules, from every minute to monthly, with retention by number or time;
- remote deletion according to `deletionPolicy`;
- restore of a successful backup into its own Instance, another one or a new one.

A backup reads one replica of each shard. On clusters with several replicas per
shard it refuses to start, and schedules are suspended, while non-replicated
tables have rows, because it could miss some of them.

It does not support:

- restore of backups taken outside OpenEverest;
- point-in-time recovery;
- transactional consistency across multiple shards.

**What you can lose (RPO).** Everything written since the start of the last
successful backup: up to one interval of the schedule plus the time a backup
takes, and one more interval for each failed run. Alert on the age of the newest
`Backup` that succeeded, not on failures alone: a suspended schedule has none.

**Consistency.** Each shard is backed up on its own, at a slightly different
time. After a restore, a write that went to several shards can be there on some
of them only, and so can rows of two tables written together. Stop the writes
during the backup if that matters.

**How long a restore takes (RTO).** Creating the new Instance, about 5 minutes
of preparation, and the download and attachment of all data. Only a drill with
your data tells: create an Instance with `spec.dataSource` from the latest
backup, check it, and delete it. Do it regularly, and before you rely on the
backups. Keep the Backups of an Instance you delete with
`spec.deletionPolicy: Orphan`.

Keeper is not part of an engine backup. A restore drill must therefore include
schema and Keeper/coordination recovery assumptions appropriate to the
cluster.

## Observability

Every ClickHouse and Keeper pod publishes native OpenMetrics. OpenEverest can send those
metrics to a configured monitoring destination, but the provider currently:

- does not ship production dashboards or alert rules;
- does not expose complete storage-resize progress;
- cannot infer all query, replication, or Keeper health from the upstream
  operator status.

Recovery signals, alerts, and runbooks remain tracked in
[#58](https://github.com/openeverest/provider-altinity-clickhouse/issues/58).
