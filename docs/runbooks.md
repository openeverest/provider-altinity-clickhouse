# Runbooks

One section per alert of the chart (see [Alerts and dashboard](../README.md#alerts-and-dashboard)).
Every alert names the Instance in `openeverest_namespace` and `openeverest_instance`.
The commands use:

```bash
NS=<openeverest_namespace>
NAME=<openeverest_instance>
kubectl config set-context --current --namespace "$NS"
q() {   # q <pod> <sql>
  kubectl exec "$1" -c clickhouse -- clickhouse-client --user admin --password \
    "$(kubectl get secret "$NAME-credentials" -o jsonpath='{.data.password}' | base64 -d)" -q "$2"
}
```

## Instances

### ClickHouseUnavailable

A shard has no replica that serves clients, or no Keeper node is ready.

1. See why: `kubectl get instance "$NAME" -o jsonpath='{.status.conditions[?(@.type=="Available")]}'`.
   - `NoReplicaReady` names the shards without a replica.
   - `KeeperUnavailable`: go to [ClickHouseKeeperQuorumLost](#clickhousekeeperquorumlost).
   - `Stopped`: someone set `spec.stop` on the `ClickHouseInstallation`. Unset it.
2. Look at the pods: `kubectl get pods -l clickhouse.altinity.com/chi="$NAME"`.
   - `Pending`: `kubectl describe pod` says what is missing, usually resources, a node or a volume.
   - Restarting: `kubectl logs <pod> -c clickhouse --previous`. `OOMKilled` needs a higher memory limit.
3. If it began with a change of the Instance, undo the change.

### ClickHouseNeedsAttention

A change does not go on, or something is wrong. The database may still serve.

1. Read the reason: `kubectl get instance "$NAME" -o jsonpath='{.status.conditions[?(@.type=="NeedsAttention")]}'`.
2. Look the reason up in [Status](../README.md#status).
   - `ReplicaLostTables`: repair the replica, see [Failures](production.md#failures).
   - `ProgressDeadlineExceeded`: a rollout is stuck. Find the pod that is not ready, as in
     [ClickHouseUnavailable](#clickhouseunavailable). Undoing the change of the Instance is safe: the
     operator stops at the first replica that does not start.
3. The log of the operator has the details:
   `kubectl logs -n <namespace of the provider> -l app.kubernetes.io/name=operator -c altinity-clickhouse-operator --tail=200`.

### ClickHousePodsNotReady

Some pods have been down for 15 minutes. The others serve, but losing one more may stop the database.

Look at the pods as in [ClickHouseUnavailable](#clickhouseunavailable), Keeper with
`kubectl get pods -l clickhouse-keeper.altinity.com/chk="$NAME-keeper"`. A pod that stays `Pending`
after a node was lost needs a new node, or its volume is bound to the lost zone.

## Keeper

### ClickHouseKeeperQuorumLost

Fewer than two of the three Keeper nodes work together. Reads go on, inserts into replicated tables fail.

1. `kubectl get pods -o wide -l clickhouse-keeper.altinity.com/chk="$NAME-keeper"`.
2. Bring the missing pods back: free the resources they wait for, or replace the node. Keeper
   recovers by itself once two nodes run.
3. All run but none leads: look for connection errors between them in `kubectl logs <pod>`, and for a
   NetworkPolicy that blocks port 9444.

Do not delete the volumes of Keeper. They hold the metadata of the replicated tables: without it the
tables stay read-only.

### ClickHouseKeeperSlow

Requests take more than 100 ms. Every insert into a replicated table waits for several.

1. Slow disks are the usual cause. Keeper needs low-latency storage: check the latency of the volume.
2. Check the CPU of the Keeper pods against their limit: `kubectl top pods`.
3. Many small inserts load Keeper. Insert larger batches, or turn on `async_insert`.

## Replication

### ClickHouseReplicaReadOnly

Replicated tables on this replica accept no inserts, because it has no working session with Keeper or
its metadata is gone.

1. If several replicas are read-only, check Keeper first:
   [ClickHouseKeeperQuorumLost](#clickhousekeeperquorumlost).
2. See which tables and why:
   `q <pod> "SELECT database, table, zookeeper_exception FROM system.replicas WHERE is_readonly"`.
3. Keeper works but the table stays read-only: `q <pod> "SYSTEM RESTART REPLICA db.table"`.
4. If its metadata is gone from Keeper: `q <pod> "SYSTEM RESTORE REPLICA db.table"`. It works only on
   a read-only table and keeps the data.

### ClickHouseReplicationLag

A replica is more than 5 minutes behind. Queries sent there miss the latest rows.

1. What it waits for:
   `q <pod> "SELECT database, table, type, num_tries, last_exception, postpone_reason FROM system.replication_queue ORDER BY create_time LIMIT 20"`.
2. After a restart or a repair it catches up by itself. Watch the queue shrink.
3. Otherwise look at the CPU, disk and network of the pod. A long mutation blocks the queue too:
   `q <pod> "SELECT * FROM system.mutations WHERE NOT is_done"`.

### ClickHouseReplicatedDataLoss

A part is gone from every replica. ClickHouse goes on without its rows.

1. Find the part: `kubectl logs <pod> -c clickhouse | grep -i 'lost forever'`.
2. Look for the cause: volumes that were lost or replaced on several replicas.
3. The rows come back only from the source, or from a backup. Copy the rows written since the backup
   somewhere else before you restore: do not count on them surviving it.

### ClickHouseInsertsRejected

Inserts fail with `TOO_MANY_PARTS`: they create parts faster than ClickHouse merges them.

1. Find the table:
   `q <pod> "SELECT database, table, partition, count() FROM system.parts WHERE active GROUP BY ALL ORDER BY 4 DESC LIMIT 5"`.
2. Insert less often, with more rows each, or turn on `async_insert`.
3. Check that the partition key is not too fine, and that merges are not short of CPU or disk space.

## Volumes

### ClickHouseVolumeFillingUp

Less than 15 % is free.

1. What takes the space:
   `q <pod> "SELECT database, table, formatReadableSize(sum(bytes_on_disk)) FROM system.parts GROUP BY ALL ORDER BY sum(bytes_on_disk) DESC LIMIT 10"`.
   Look at the `system` database too, which holds the logs of ClickHouse.
2. Drop old partitions, add a TTL, or grow `storage.size` of the component in the Instance. Volumes
   grow without a restart if the StorageClass allows expansion, and never shrink.

### ClickHouseVolumeFull

Less than 5 % is free. Merges stop first, then inserts fail; a full Keeper volume stops Keeper.

Grow the volume now, as in [ClickHouseVolumeFillingUp](#clickhousevolumefillingup). `DROP PARTITION`
also frees space at once; `DELETE` needs free space first.

### ClickHouseVolumeResizeStuck

The volume was asked to grow and has not.

1. `kubectl describe pvc <persistentvolumeclaim>` shows the error of the storage driver.
2. Common causes: a quota of the cloud provider, a minimum time between two resizes, or a driver that
   resizes only detached volumes. For the last, delete the pod, one replica at a time.

## Backups

### ClickHouseBackupFailed

1. The reason: `kubectl get backups.backup.openeverest.io -o custom-columns=NAME:.metadata.name,STATE:.status.state,MESSAGE:.status.message`.
2. `not replicated`: the tables it names would lose rows. Convert them, or allow it, see
   [Backup and restore](production.md#backup-and-restore).
3. Errors of the storage: check the credentials and the bucket of the `BackupStorage`.
4. Create a new Backup. A failed one is not tried again.

### ClickHouseBackupStuck

Backups have been running for 6 hours without a break.

`kubectl logs <pod> -c clickhouse-backup --tail=100` shows whether it still uploads. A large first
backup can take this long. If nothing moves, delete the Backup and create a new one.

### ClickHouseBackupTooOld

The last successful backup is older than `monitoring.alerts.backupMaxAgeHours`.

See whether backups fail ([ClickHouseBackupFailed](#clickhousebackupfailed)) or are not created. The
provider has no schedules yet, so whatever creates them has stopped.

### ClickHouseRestoreFailed

The Instance may hold part of the data.

1. The reason: `kubectl get restores.backup.openeverest.io -o custom-columns=NAME:.metadata.name,STATE:.status.state,MESSAGE:.status.message`.
2. Keep applications away from the Instance until a restore has succeeded.
3. Fix the cause and create a new Restore.

## Operator and provider

### ClickHouseOperatorDown

ClickHouse goes on serving, and Kubernetes restarts pods that die. Changes, upgrades and backups wait.

`kubectl describe pod -A -l app.kubernetes.io/name=operator` and its log say why. It takes up its work
when it is back.

### ClickHouseProviderDown

ClickHouse goes on serving. The status of the Instances stands still, so other alerts may be late.

`kubectl describe pod -A -l app.kubernetes.io/name=provider-altinity-clickhouse` and its log say why.
