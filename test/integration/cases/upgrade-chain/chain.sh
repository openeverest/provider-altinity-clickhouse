#!/bin/sh
# Takes an Instance from the oldest bundle to the newest one step at a time.
set -eu
NAME=itest-ch-chain
. ../../lib/clickhouse.sh

rows() { q "$1" "SELECT count() FROM t"; }
version() { q "$1" "SELECT splitByString('.', version())[1] || '.' || splitByString('.', version())[2]"; }
keeper_image() {
  kubectl get pods -n "$NS" -l "clickhouse-keeper.altinity.com/chk=$NAME-keeper" \
    -o jsonpath='{range .items[*]}{.spec.containers[0].image}{"\n"}{end}' | sort -u
}
# image <replica>: the server image of the pod, which it may still be pulling.
image() { kubectl get pod -n "$NS" "$(pod "$1")" -o jsonpath='{.spec.containers[?(@.name=="clickhouse")].image}'; }
moved() { case "$(image "$1")" in *":$2."*) return 0 ;; esac; return 1; }

# check <version>: both replicas run it, hold every row, and still replicate.
check() {
  for r in 0 1; do
    [ "$(version $r)" = "$1" ] || fail "replica $r runs $(version $r), not $1"
    wait_until "replica $r has all $total rows on $1" equals "$total" rows $r
  done
  q 1 "INSERT INTO t SELECT $total + number FROM numbers(100)"
  total=$((total + 100))
  wait_until "new rows replicate on $1" equals "$total" rows 0
  echo "keeper: $(keeper_image)"
}

wait_until "the cluster lists 2 replicas" equals 2 replicas_in_cluster
q 0 "CREATE TABLE t ON CLUSTER '{cluster}' (id UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/t', '{replica}') ORDER BY id"
q 0 "INSERT INTO t SELECT number FROM numbers(1000)"
total=1000
check 24.8

for next in 25.3 26.3; do
  echo "== upgrade to $next"
  patch_instance "{\"spec\":{\"version\":\"$next\"}}"
  wait_ready
  check $next
done

echo "== upgrade to 26.8, interrupted"
patch_instance '{"spec":{"version":"26.8"}}'
wait_until "a replica moved to 26.8" eval 'moved 0 26.8 || moved 1 26.8'
kubectl delete pod -A -l app.kubernetes.io/name=operator --wait=false
kubectl delete pod -A -l app.kubernetes.io/name=provider-altinity-clickhouse --wait=false
wait_ready
check 26.8

echo "== a replica that cannot start"
# More memory than any node has: the rollout stops at the first replica, and
# the other one goes on serving.
patch_instance '{"spec":{"components":{"engine":{"resources":{"requests":{"memory":"4000Gi"},"limits":{"memory":"4000Gi"}}}}}}'
pending() { kubectl get pods -n "$NS" -l "clickhouse.altinity.com/chi=$NAME" --field-selector=status.phase=Pending -o name | grep -c .; }
wait_until "a replica is stuck" equals 1 pending
sleep 120
[ "$(pending)" = 1 ] || fail "the rollout went on past the stuck replica: $(pending) replicas are pending"
[ "$(ready_status)" != True ] || fail "the Instance is Ready with a stuck replica"
if [ "$(kubectl get pod -n "$NS" "$(pod 0)" -o jsonpath='{.status.phase}')" = Running ]; then alive=0; else alive=1; fi
q $alive "INSERT INTO t SELECT $total + number FROM numbers(100)"
total=$((total + 100))
echo "ok: replica $alive serves while the other one is stuck"

echo "== back to resources that fit"
patch_instance '{"spec":{"components":{"engine":{"resources":{"requests":{"memory":"512Mi"},"limits":{"memory":"1Gi"}}}}}}'
wait_ready
check 26.8

echo "== 25.5 to 26.3"
NAME=itest-ch-chain-255
q 0 "CREATE TABLE m (id UInt64) ENGINE = MergeTree ORDER BY id"
q 0 "INSERT INTO m SELECT number FROM numbers(1000)"
[ "$(version 0)" = 25.5 ] || fail "it runs $(version 0), not 25.5"
patch_instance '{"spec":{"version":"26.3"}}'
wait_ready
[ "$(version 0)" = 26.3 ] || fail "it runs $(version 0), not 26.3"
[ "$(q 0 "SELECT count() FROM m")" = 1000 ] || fail "rows are missing after the upgrade from 25.5"
