#!/bin/sh
# Scheduled backups: each gets a Backup, retention removes the oldest, a
# deleted one stays deleted, and the others outlive their schedule, also when
# it is added again.
set -eu
NAME=itest-ch-sched
. ../../lib/clickhouse.sh
. ../../lib/s3.sh

schedule() { kubectl get clickhousebackupschedules.clickhouse.altinity.com -n "$NS" -o jsonpath="{.items[0]$1}"; }
schedule_gone() { [ -z "$(kubectl get clickhousebackupschedules.clickhouse.altinity.com -n "$NS" -o name)" ]; }
# backups [state]: the names of the Backups, oldest first.
backups() {
  kubectl get backups.backup.openeverest.io -n "$NS" -o json |
    jq -r --arg state "${1:-}" '[.items[] | select($state == "" or .status.state == $state) | .metadata.name] | sort[]'
}
has_succeeded() { [ "$(backups Succeeded | grep -c .)" -ge "$1" ]; }
gone() { [ -n "$(backups)" ] && ! backups | grep -qx "$1"; }
suspended() {
  [ "$(schedule .status.phase)" = Suspended ] && [ -z "$(schedule '.status.active[*].backupName')" ]
}
# stored: the names of the backups in the storage, oldest first.
stored() { s3_keys "" | grep -o '/itest-ch-sched-every-minute-[^/]*' | cut -c2- | sort -u; }
same_as_stored() { [ -n "$(backups)" ] && [ "$(backups)" = "$(stored)" ]; }
set_schedules() {
  kubectl patch instances.core.openeverest.io "$NAME" -n "$NS" --type=json \
    -p "[{\"op\":\"replace\",\"path\":\"/spec/backup/storages/0/schedules$1\",\"value\":$2}]"
}

wait_until "the Instance is Ready" ready
wait_until "the cluster lists 2 replicas" equals 2 replicas_in_cluster
q 0 "CREATE TABLE default.events ON CLUSTER '{cluster}' (id UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/events', '{replica}') ORDER BY id"
q 0 "INSERT INTO default.events VALUES (42)"

wait_until "a scheduled backup succeeded" has_succeeded 1
first=$(backups Succeeded | head -n 1)
[ "$(kubectl get backups.backup.openeverest.io "$first" -n "$NS" -o jsonpath='{.spec.scheduleName}')" = "Every minute" ] ||
  fail "Backup $first does not name its schedule"
wait_until "retention removed the oldest Backup" gone "$first"
has_succeeded 2 || fail "retention kept fewer than 2 backups: $(backups)"

set_schedules /0/enabled false
wait_until "the schedule is suspended" suspended
wait_until "the Backups match the storage" same_as_stored
[ "$(backups | grep -c .)" = 2 ] || fail "want 2 backups: $(backups)"

oldest=$(backups | head -n 1)
newest=$(backups | tail -n 1)
kubectl delete backups.backup.openeverest.io "$newest" -n "$NS" --timeout=5m
[ "$(stored)" = "$oldest" ] || fail "the storage still has $newest: $(stored)"
sleep 45
[ "$(backups)" = "$oldest" ] || fail "a deleted Backup came back: $(backups)"

q 0 "TRUNCATE TABLE default.events SYNC"
sed "s/BACKUP/$oldest/" 20-restore.yaml | kubectl apply -f -
restored() { equals Succeeded kubectl get restores.backup.openeverest.io itest-ch-sched -n "$NS" -o jsonpath='{.status.state}'; }
wait_until "the scheduled backup was restored" restored
[ "$(q 0 "SELECT groupArray(id) FROM default.events")" = "[42]" ] || fail "the row was not restored"

schedules=$(kubectl get instances.core.openeverest.io "$NAME" -n "$NS" -o json |
  jq -c '.spec.backup.storages[0].schedules | .[0].enabled = true')
set_schedules "" "[]"
wait_until "the schedule is gone" schedule_gone
[ "$(backups)" = "$oldest" ] || fail "removing the schedule removed its Backup"

set_schedules "" "$schedules"
new_backup() { backups Succeeded | grep -vx "$oldest" | head -n 1; }
has_new_backup() { [ -n "$(new_backup)" ]; }
wait_until "the schedule that was added again made a backup" has_new_backup
first=$(new_backup)
wait_until "its retention removed its oldest Backup" gone "$first"
backups | grep -qx "$oldest" || fail "it expired the Backup of the removed schedule"
stored | grep -qx "$oldest" || fail "it expired the data of the removed schedule"
