#!/bin/sh
# Helpers for the day-2 integration cases. Source it from a case script with
# NAME (the Instance) set; NS defaults to "default".
#
# POSIX sh only: chainsaw runs scripts with /bin/sh (dash on Debian).

NS=${NS:-default}

# pod <replica index> [shard index]: the ClickHouse pod of a replica, in
# the first shard unless given.
pod() { echo "chi-$NAME-clickhouse-${2:-0}-$1-0"; }

# q <replica index> <sql>: runs a query as the admin user, in the first shard.
q() { qs 0 "$1" "$2"; }

# qs <shard index> <replica index> <sql>: runs a query as the admin user.
qs() {
  kubectl exec -n "$NS" "$(pod "$2" "$1")" -c clickhouse -- clickhouse-client \
    --user admin --password "$(kubectl get secret "$NAME-credentials" -n "$NS" -o jsonpath='{.data.password}' | base64 -d)" \
    -q "$3"
}

# wait_until <description> <command...>: retries for up to 10 minutes.
wait_until() {
  desc=$1
  shift
  i=0
  until "$@" >/dev/null 2>&1; do
    i=$((i + 1))
    if [ "$i" -ge 120 ]; then
      echo "timed out waiting for: $desc"
      return 1
    fi
    sleep 5
  done
  echo "ok: $desc"
}

# equals <expected> <command...>: succeeds when the command prints expected.
equals() {
  want=$1
  shift
  [ "$("$@" 2>/dev/null)" = "$want" ]
}

ready_status() { kubectl get instances.core.openeverest.io "$NAME" -n "$NS" -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}'; }
ready_reason() { kubectl get instances.core.openeverest.io "$NAME" -n "$NS" -o jsonpath='{.status.conditions[?(@.type=="Ready")].reason}'; }
chi() { kubectl get clickhouseinstallations.clickhouse.altinity.com "$NAME" -n "$NS" -o jsonpath="$1"; }

# instance_ready: the Instance's Ready condition is True for its latest
# generation, so not left over from before the last change.
instance_ready() {
  out=$(kubectl get instances.core.openeverest.io "$NAME" -n "$NS" -o jsonpath='{.status.conditions[?(@.type=="Ready")].status} {.status.conditions[?(@.type=="Ready")].observedGeneration} {.metadata.generation}') || return 1
  set -- $out
  [ "${1:-}" = True ] && [ -n "${2:-}" ] && [ "${2:-}" = "${3:-}" ]
}

ready() { instance_ready && [ "$(chi '{.status.status}')" = Completed ]; }

# server_starts: "<pod> <uid> <restarts>" of every ClickHouse server, which
# changes when a pod is replaced or the operator restarts ClickHouse in it.
server_starts() {
  kubectl get pods -n "$NS" -l "clickhouse.altinity.com/chi=$NAME" -o json |
    jq -er '.items | sort_by(.metadata.name)[] | . as $p | .status.containerStatuses[] | select(.name == "clickhouse")
      | "\($p.metadata.name) \($p.metadata.uid) \(.restartCount)"'
}

# client_up: starts a pod that queries ClickHouse like an application does,
# over the client Service. The admin user is not limited to localhost there.
client_up() {
  kubectl run "$NAME-client" -n "$NS" --restart=Never --image=curlimages/curl:8.13.0 --command -- sleep 86400
  kubectl wait "pod/$NAME-client" -n "$NS" --for=condition=Ready --timeout=2m
}
client_down() { kubectl delete pod "$NAME-client" -n "$NS" --ignore-not-found --wait=false; }

# client_q <sql>: runs a query from the client pod as the admin user.
client_q() {
  kubectl exec -n "$NS" "$NAME-client" -- curl -sS --fail-with-body -m 10 -H "X-ClickHouse-User: admin" \
    -H "X-ClickHouse-Key: $(kubectl get secret "$NAME-credentials" -n "$NS" -o jsonpath='{.data.password}' | base64 -d)" \
    --data-binary "$1" "http://clickhouse-$NAME.$NS.svc:8123/"
}

# patch_instance <json merge patch>: remembers the task ID of the applied
# ClickHouseInstallation, which the provider renews with every change.
patch_instance() {
  BEFORE_TASK=$(chi '{.spec.taskID}')
  kubectl patch instances.core.openeverest.io "$NAME" -n "$NS" --type=merge -p "$1" >/dev/null
}

# rolled_out: the provider applied a new ClickHouseInstallation, the operator
# finished reconciling it, and the Instance is Ready. (The CHI status keeps
# reading Completed for the previous one until the operator picks it up.)
rolled_out() {
  task=$(chi '{.spec.taskID}')
  [ -n "$task" ] && [ "$task" != "$BEFORE_TASK" ] &&
    chi '{.status.taskIDsCompleted}' | grep -qF "\"$task\"" &&
    instance_ready
}

# wait_ready: waits for the change made with patch_instance to roll out.
wait_ready() { wait_until "the change rolled out and the Instance is Ready" rolled_out; }

# replicas_in_cluster: hosts in the ClickHouse cluster definition.
replicas_in_cluster() { q 0 "SELECT count() FROM system.clusters WHERE cluster = 'clickhouse'"; }

fail() {
  echo "$*"
  exit 1
}
