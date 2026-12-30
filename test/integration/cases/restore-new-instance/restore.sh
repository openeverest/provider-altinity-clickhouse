#!/bin/sh
# Restores the backup of one Instance into another one.
set -eu
. ../../lib/s3.sh

state() { kubectl get "$1.backup.openeverest.io" "$2" -n "$NS" -o jsonpath='{.status.state}'; }
path() { kubectl get backups.backup.openeverest.io "$1" -n "$NS" -o jsonpath='{.status.path}'; }
rows() { q "$1" "SELECT groupArray(id) FROM default.events"; }

NAME=itest-ch-source
. ../../lib/clickhouse.sh
wait_until "the source is Ready" ready
q 0 "CREATE TABLE default.events ON CLUSTER '{cluster}' (id UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/events', '{replica}') ORDER BY id"
q 0 "INSERT INTO default.events VALUES (42)"
kubectl apply -f 20-backup.yaml
wait_until "the backup succeeded" equals Succeeded state backups itest-ch-source
source_path=$(path itest-ch-source)
source_objects=$(s3_keys "$source_path" | sort)
[ -n "$source_objects" ] || fail "no objects under $source_path"

kubectl delete instances.core.openeverest.io "$NAME" -n "$NS" --timeout=10m
[ "$(state backups itest-ch-source)" = Succeeded ] || fail "the Backup went with its Instance"

NAME=itest-ch-target
kubectl apply -f 30-instance.yaml
seeded() { [ "$(state restores itest-ch-target-datasource)" = Succeeded ]; }
i=0
until seeded; do
  # A client must not take the empty cluster for the restored one.
  [ "$(ready_status)" != True ] || seeded || fail "the Instance is Ready before it is seeded"
  i=$((i + 1))
  [ "$i" -lt 300 ] || fail "timed out waiting for the seeding"
  sleep 3
done
wait_until "the seeded Instance is Ready" ready
wait_until "the first replica has the row" equals "[42]" rows 0
wait_until "the second replica has the row" equals "[42]" rows 1

scheduled() {
  kubectl get backups.backup.openeverest.io -n "$NS" -o json | jq -r --arg after "${1:-}" \
    '[.items[] | select(.spec.scheduleName == "often" and .status.state == "Succeeded" and .metadata.name > $after) | .metadata.name] | sort[]'
}
has_scheduled() { [ -n "$(scheduled "$@")" ]; }
wait_until "the schedule runs after the seeding" has_scheduled
taken=$(scheduled | tail -n 1)
target_path=$(path "$taken")
[ "$target_path" != "$source_path" ] || fail "$taken has the path of the source"
s3_keys "$target_path" | grep -q "/$taken/" || fail "$taken is not under $target_path"

q 0 "DROP TABLE default.events ON CLUSTER '{cluster}' SYNC"
kubectl apply -f 40-restore.yaml
wait_until "the running Instance was restored" equals Succeeded state restores itest-ch-again
wait_until "the first replica has the row again" equals "[42]" rows 0
wait_until "the second replica has the row again" equals "[42]" rows 1

taken=$(kubectl get backups.backup.openeverest.io -n "$NS" -o json |
  jq -r '[.items[] | select(.spec.scheduleName == "often") | .metadata.name] | max')
wait_until "the schedule goes on after the restore" has_scheduled "$taken"
taken=$(scheduled "$taken" | tail -n 1)
s3_keys "$target_path" | grep -q "/$taken/" || fail "$taken is not under $target_path"
[ "$(s3_keys "$source_path" | sort)" = "$source_objects" ] || fail "the backup of the source changed"
