#!/bin/sh
# Takes down parts of an Instance of the production preset one after another,
# while a client writes. After every failure the Instance recovers by itself,
# and at the end every replica holds every row the client saw committed.
#
# Losing a node needs commands that stop and start one, called with its name:
#   NODE_STOP="docker stop" NODE_START="docker start"   # k3d
# Without them that part is skipped.
set -eu
NAME=itest-ch-failures
WRITER=$NAME-writer
. ../../lib/clickhouse.sh

engine_label="clickhouse.altinity.com/chi=$NAME"
keeper_label="clickhouse-keeper.altinity.com/chk=$NAME-keeper"
now() { date +%s; }
ready_pods() { kubectl get pods -n "$NS" -l "$1" -o json | jq '[.items[] | select(any(.status.conditions[]?; .type == "Ready" and .status == "True"))] | length'; }
log() { kubectl logs -n "$NS" "$WRITER"; }
# caught_up: every replica has every row the client has seen committed so far.
caught_up() {
  last=$(log | awk '$1 == "ok" { id = $2 } END { print id }')
  [ -n "$last" ] || return 1
  for r in 0 1 2; do [ "$(q $r "SELECT count() FROM default.failures WHERE id <= $last")" = $((last + 1)) ] || return 1; done
}
writing() { log | tail -1 | grep -q '^ok '; }

begin() {
  echo "== $1"
  started=$(now)
}

# recovered <seconds>: everything is back, and the client was never without a
# successful insert for longer than that since begin.
recovered() {
  wait_until "3 ClickHouse and 3 Keeper servers are ready" all_ready
  wait_until "the client writes" writing
  wait_until "every replica has every committed row" caught_up
  wait_until "the Instance is Ready" ready
  gap=$(log | awk -v since="$started" -v until="$(now)" '
    $1 != "ok" { next }
    $3 < since { last = $3; next }
    { if (last && $3 - last > gap) gap = $3 - last; last = $3 }
    END { if (until - last > gap) gap = until - last; print gap + 0 }')
  echo "longest time without a successful insert: ${gap}s"
  [ "$gap" -le "$1" ] || fail "writes stopped for ${gap}s, more than $1s"
}
all_ready() { [ "$(ready_pods "$engine_label")" = 3 ] && [ "$(ready_pods "$keeper_label")" = 3 ]; }

wait_until "the cluster lists 3 replicas" equals 3 replicas_in_cluster
q 0 "CREATE TABLE default.failures ON CLUSTER '{cluster}' (id UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/failures', '{replica}') ORDER BY id"

# The client stays off the nodes the test takes down: it runs next to a
# CoreDNS pod, whose loss would only test the cluster's DNS.
dns=$(kubectl get pods -n kube-system -l k8s-app=kube-dns -o jsonpath='{.items[0].spec.nodeName}')
others=$(kubectl get pods -n "$NS" -l "$engine_label" -o jsonpath='{range .items[*]}{.spec.nodeName}{"\n"}{end}' | grep -vxF "$dns" || true)
victim=$(echo "$others" | sed -n 1p)
second=$(echo "$others" | sed -n 2p)
kubectl create configmap "$WRITER" -n "$NS" --from-file=writer.sh
sed "s/@NODE@/$dns/" writer.yaml | kubectl apply -f -
wait_until "the client writes" writing

begin "a ClickHouse server dies"
kubectl delete pod -n "$NS" "$(pod 1)" --grace-period=0 --force
recovered 60

begin "every Keeper server dies in turn, the leader among them"
for i in 0 1 2; do
  kubectl delete pod -n "$NS" "chk-$NAME-keeper-keeper-0-$i-0" --grace-period=0 --force
  wait_until "Keeper server $i is back" all_ready
done
recovered 60

begin "Keeper loses its quorum"
kubectl delete pod -n "$NS" "chk-$NAME-keeper-keeper-0-0-0" "chk-$NAME-keeper-keeper-0-1-0" --grace-period=0 --force
q 0 "SELECT count() FROM default.failures" >/dev/null || fail "reads need Keeper"
recovered 180

begin "a ClickHouse server dies while the operator and the provider are down"
operator=$(kubectl get deploy -A -l app.kubernetes.io/name=operator -o jsonpath='{.items[0].metadata.namespace} {.items[0].metadata.name}')
provider=$(kubectl get deploy -A -l app.kubernetes.io/name=provider-altinity-clickhouse -o jsonpath='{.items[0].metadata.namespace} {.items[0].metadata.name}')
scale() { kubectl scale deploy -n "$1" "$2" --replicas="$3"; }
scale $operator 0
scale $provider 0
trap 'scale $operator 1; scale $provider 1' EXIT
kubectl delete pod -n "$NS" "$(pod 2)" --grace-period=0 --force
wait_until "all servers are ready without them" all_ready
# A change made now is applied once they are back.
patch_instance '{"spec":{"components":{"engine":{"parameters":{"configuration":"max_concurrent_queries: 222"}}}}}'
scale $operator 1
scale $provider 1
trap - EXIT
wait_ready
limit() { q "$1" "SELECT value FROM system.server_settings WHERE name = 'max_concurrent_queries'"; }
for r in 0 1 2; do wait_until "replica $r runs the change" equals 222 limit $r; done
recovered 60

begin "a node is drained for maintenance"
drain() { kubectl drain "$1" --ignore-daemonsets --delete-emptydir-data --force --timeout="$2" --pod-selector="$3"; }
trap 'kubectl uncordon "$victim" "$second"' EXIT
drain "$victim" 5m "$engine_label"
drain "$victim" 5m "$keeper_label"
# With one replica away, the disruption budgets keep the others.
if drain "$second" 20s "$engine_label"; then fail "a second ClickHouse replica was evicted"; fi
if drain "$second" 20s "$keeper_label"; then fail "a second Keeper server was evicted"; fi
kubectl uncordon "$victim" "$second"
trap - EXIT
recovered 60

if [ -n "${NODE_STOP:-}" ] && [ -n "${NODE_START:-}" ]; then
  # The worst node to lose: the one the operator and the provider run on, too.
  spare=$(kubectl get nodes -o name | grep -vxF "node/$victim")
  trap 'kubectl uncordon $spare' EXIT
  kubectl cordon $spare
  for d in "$operator" "$provider"; do
    kubectl rollout restart deploy -n $d
    kubectl rollout status deploy -n $d --timeout=5m
  done
  kubectl uncordon $spare
  trap - EXIT

  begin "a node is lost, with the operator and the provider on it"
  trap '$NODE_START "$victim"' EXIT
  $NODE_STOP "$victim"
  wait_until "the node is gone" sh -c "kubectl get node $victim | grep -q NotReady"
  gone=$(now)
  wait_until "the Instance is not Ready" equals False ready_status
  noticed=$(($(now) - gone))
  echo "the Instance reported it ${noticed}s after Kubernetes noticed"
  [ "$noticed" -le 150 ] || fail "the status of the Instance stood still for ${noticed}s"
  for d in "$operator" "$provider"; do kubectl rollout status deploy -n $d --timeout=3m; done
  wait_until "the client writes" writing
  $NODE_START "$victim"
  trap - EXIT
  recovered 60
else
  echo "== losing a node: skipped, NODE_STOP and NODE_START are not set"
fi

begin "everything dies at once"
kubectl delete pod -n "$NS" -l "$engine_label" --grace-period=0 --force
kubectl delete pod -n "$NS" -l "$keeper_label" --grace-period=0 --force
recovered 600

echo "== every committed row is on every replica"
log > "/tmp/$WRITER.log"
kubectl delete pod -n "$NS" "$WRITER" --wait=true
committed=$(grep -c '^ok ' "/tmp/$WRITER.log")
for r in 0 1 2; do
  wait_until "replica $r is in sync" q $r "SYSTEM SYNC REPLICA default.failures"
  got=$(q $r "SELECT countIf(id < $committed), uniqExactIf(id, id < $committed) FROM default.failures" | tr '\t' ' ')
  echo "replica $r: $got of $committed committed rows (rows, distinct)"
  [ "$got" = "$committed $committed" ] || fail "replica $r lost or repeated rows"
done

begin "a replica loses its volume"
lost=chi-$NAME-clickhouse-0-2
volume() { kubectl get pvc -n "$NS" "data-$lost-0" -o jsonpath='{.metadata.uid} {.metadata.deletionTimestamp}'; }
before=$(volume)
kubectl delete pvc -n "$NS" "data-$lost-0" --wait=false
kubectl delete pod -n "$NS" "$lost-0" --grace-period=0 --force
wait_until "the Instance reports it" equals ReplicaLostTables ready_reason
message=$(kubectl get instances.core.openeverest.io "$NAME" -n "$NS" -o jsonpath='{.status.conditions[?(@.type=="Ready")].message}')
echo "$message" | grep -q "$lost (1)" || fail "the message does not name the replica: $message"
[ "$(volume)" != "$before" ] || fail "the replica still has its volume"
kubectl get pvc -n "$NS" "data-$lost-0" -o json | jq -e '.metadata.labels["clickhouse.altinity.com/reclaimPolicy"] == "Retain"' >/dev/null || fail "the operator would delete the new volume"

table=$(q 0 "SELECT create_table_query FROM system.tables WHERE database = 'default' AND name = 'failures' FORMAT TSVRaw")
q 0 "SYSTEM DROP REPLICA '$lost' FROM TABLE default.failures"
q 2 "$table"
wait_until "the Instance is Ready after the repair" ready
wait_until "the replica fetched every row" equals "$committed" q 2 "SELECT count() FROM default.failures WHERE id < $committed"
