#!/bin/sh
# Connects as the administrative user from another pod, like an application,
# once the operator has given the backup sidecars their own user.
set -eu
NAME=itest-ch-backup
. ../../lib/clickhouse.sh

backup_user() { q 0 "SELECT count() FROM system.users WHERE name = 'openeverest_backup'"; }
wait_until "ClickHouse has the user of the backup sidecars" equals 1 backup_user
wait_until "the cluster lists 2 replicas" equals 2 replicas_in_cluster

PW=$(kubectl get secret "$NAME-credentials" -n "$NS" -o jsonpath='{.data.password}' | base64 -d)
kubectl delete pod itest-ch-backup-client -n "$NS" --ignore-not-found
kubectl run itest-ch-backup-client -n "$NS" --restart=Never --image=curlimages/curl:8.13.0 -- \
  -sS -H "X-ClickHouse-User: admin" -H "X-ClickHouse-Key: $PW" --data-binary "SELECT 'connected'" \
  "http://clickhouse-$NAME.$NS.svc:8123/"
answer() { kubectl logs -n "$NS" itest-ch-backup-client; }
wait_until "the client pod finished" kubectl wait pod/itest-ch-backup-client -n "$NS" --for=jsonpath='{.status.phase}'=Succeeded --timeout=5s
[ "$(answer)" = connected ] || fail "the administrative user cannot log in from another pod: $(answer)"
echo "ok: the administrative user logs in from another pod"
kubectl delete pod itest-ch-backup-client -n "$NS" --wait=false
