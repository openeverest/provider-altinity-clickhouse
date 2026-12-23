#!/bin/sh
# Creates or drops a MergeTree table with a row on the second replica only.
set -eu
NAME=itest-ch-backup
. ../../lib/clickhouse.sh

case "$1" in
  create)
    wait_until "the cluster lists 2 replicas" equals 2 replicas_in_cluster
    q 0 "CREATE TABLE default.local_table ON CLUSTER '{cluster}' (id UInt64) ENGINE = MergeTree ORDER BY id"
    q 1 "INSERT INTO default.local_table VALUES (7)"
    ;;
  drop)
    q 0 "DROP TABLE default.local_table ON CLUSTER '{cluster}' SYNC"
    kubectl delete backups.backup.openeverest.io itest-ch-backup-local -n "$NS" --timeout=60s
    ;;
esac
