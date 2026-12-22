#!/bin/sh
# Verifies real scheduling, replication and NetworkPolicy enforcement on any
# cluster that supplies the current kubeconfig.
set -eu

NS=${NAMESPACE:-default}
NAME=itest-ch-production
PROBE=production-policy-probe

fail() {
  echo "$*" >&2
  exit 1
}

engine_selector="clickhouse.altinity.com/chi=$NAME"
keeper_selector="clickhouse-keeper.altinity.com/chk=$NAME-keeper"

engine_pods=$(kubectl get pods -n "$NS" -l "$engine_selector" -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}' | sed '/^$/d')
keeper_pods=$(kubectl get pods -n "$NS" -l "$keeper_selector" -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}' | sed '/^$/d')
[ "$(printf '%s\n' "$engine_pods" | wc -l)" -eq 3 ] || fail "expected 3 ClickHouse pods"
[ "$(printf '%s\n' "$keeper_pods" | wc -l)" -eq 3 ] || fail "expected 3 Keeper pods"

engine_nodes=$(kubectl get pods -n "$NS" -l "$engine_selector" -o jsonpath='{range .items[*]}{.spec.nodeName}{"\n"}{end}' | sort -u | sed '/^$/d')
keeper_nodes=$(kubectl get pods -n "$NS" -l "$keeper_selector" -o jsonpath='{range .items[*]}{.spec.nodeName}{"\n"}{end}' | sort -u | sed '/^$/d')
[ "$(printf '%s\n' "$engine_nodes" | wc -l)" -eq 3 ] || fail "ClickHouse replicas are not spread across 3 nodes: $engine_nodes"
[ "$(printf '%s\n' "$keeper_nodes" | wc -l)" -eq 3 ] || fail "Keeper members are not spread across 3 nodes: $keeper_nodes"
echo "ClickHouse nodes: $(printf '%s ' $engine_nodes)"
echo "Keeper nodes: $(printf '%s ' $keeper_nodes)"

first_engine=$(printf '%s\n' "$engine_pods" | head -1)
password=$(kubectl get secret "$NAME-credentials" -n "$NS" -o jsonpath='{.data.password}' | base64 -d)

i=0
while :; do
  members=$(kubectl exec -n "$NS" "$first_engine" -c clickhouse -- \
    clickhouse-client --user admin --password "$password" -q \
    "SELECT count() FROM system.clusters WHERE cluster = 'clickhouse'" 2>/dev/null || echo 0)
  [ "$members" = 3 ] && break
  i=$((i + 1))
  [ "$i" -lt 60 ] || fail "cluster registered $members replicas instead of 3"
  sleep 5
done

keeper=$(kubectl exec -n "$NS" "$first_engine" -c clickhouse -- \
  clickhouse-client --user admin --password "$password" -q \
  "SELECT concat(host, ':', toString(port)) FROM system.zookeeper_connection")
case "$keeper" in
  secure://*-client.*:2281) ;;
  *) fail "ClickHouse is not connected to Keeper over TLS: $keeper" ;;
esac

kubectl exec -n "$NS" "$first_engine" -c clickhouse -- \
  clickhouse-client --user admin --password "$password" -q \
  "CREATE TABLE IF NOT EXISTS default.production_probe ON CLUSTER '{cluster}' (id UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/production_probe', '{replica}') ORDER BY id"
kubectl exec -n "$NS" "$first_engine" -c clickhouse -- \
  clickhouse-client --user admin --password "$password" -q \
  "INSERT INTO default.production_probe VALUES (42)"

i=0
while :; do
  all_replicated=true
  for pod in $engine_pods; do
    rows=$(kubectl exec -n "$NS" "$pod" -c clickhouse -- \
      clickhouse-client --user admin --password "$password" -q \
      "SELECT count() FROM default.production_probe" 2>/dev/null || echo 0)
    [ "$rows" = 1 ] || all_replicated=false
  done
  [ "$all_replicated" = true ] && break
  i=$((i + 1))
  [ "$i" -lt 60 ] || fail "the production row did not reach all 3 replicas"
  sleep 5
done

engine_ip=$(kubectl get pod "$first_engine" -n "$NS" -o jsonpath='{.status.podIP}')
kubectl delete pod "$PROBE" -n "$NS" --ignore-not-found --wait=true
kubectl run "$PROBE" -n "$NS" --image=curlimages/curl:8.17.0 \
  --restart=Never --command -- sleep 3600
kubectl wait pod/"$PROBE" -n "$NS" --for=condition=Ready --timeout=2m

secure=$(kubectl exec -n "$NS" "$PROBE" -- \
  curl --insecure --silent --show-error --fail --connect-timeout 10 \
  "https://$engine_ip:8443/ping")
[ "$secure" = "Ok." ] || fail "secure endpoint returned: $secure"
echo "secure HTTPS endpoint is reachable from an unrelated pod"

if kubectl exec -n "$NS" "$PROBE" -- \
  curl --silent --show-error --fail --connect-timeout 5 \
  "http://$engine_ip:8123/ping" >/tmp/production-plaintext.out 2>&1; then
  cat /tmp/production-plaintext.out
  fail "plaintext HTTP port is reachable through the NetworkPolicy"
fi
echo "plaintext HTTP endpoint is blocked by an enforced NetworkPolicy"
