#!/bin/sh
# Helpers for the provider-upgrade case: find the provider's Helm release and
# move it between the last published chart and this checkout's chart.
#
# POSIX sh only: chainsaw runs scripts with /bin/sh (dash on Debian).

STATE=${STATE:-/tmp/itest-provider-upgrade}
CHART_OCI=${CHART_OCI:-oci://ghcr.io/openeverest/charts/provider-altinity-clickhouse}
CHART_DIR=$(git rev-parse --show-toplevel)/charts/provider-altinity-clickhouse

# release: "<name> <namespace>" of the provider's Helm release.
release() {
  helm list -A -o json |
    jq -r '[.[] | select(.chart | test("^provider-altinity-clickhouse-[0-9]"))][0] | "\(.name) \(.namespace)"'
}

# provider_deploy: "<namespace> <name>" of the provider Deployment.
provider_deploy() {
  set -- $(release)
  echo "$2 $(kubectl get deploy -n "$2" -l app.kubernetes.io/name=provider-altinity-clickhouse,app.kubernetes.io/instance="$1" \
    -o jsonpath='{.items[0].metadata.name}')"
}

# provider_image: the image the provider Deployment runs.
provider_image() {
  set -- $(provider_deploy)
  kubectl get deploy -n "$1" "$2" -o jsonpath='{.spec.template.spec.containers[0].image}'
}

# wait_provider: waits for the provider Deployment to roll out.
wait_provider() {
  set -- $(provider_deploy)
  kubectl rollout status deploy -n "$1" "$2" --timeout=5m
}

# servers: the ClickHouse and Keeper servers of the Instance, as sorted
# "<pod> <uid> <restarts>" lines: the operator also restarts ClickHouse without
# replacing its pod. Fails, printing nothing, when the API cannot be read, so
# a transient API error is never mistaken for a restart.
servers() {
  keepers=$(kubectl get pods -n "$NS" -l "clickhouse-keeper.altinity.com/chk=$NAME-keeper" -o json |
    jq -er '.items[] | "\(.metadata.name) \(.metadata.uid) \(.status.containerStatuses[0].restartCount)"') || return 1
  engines=$(server_starts) || return 1
  printf '%s\n%s\n' "$engines" "$keepers" | sort
}

# rows <shard> <replica>: rows of the probe table on a server.
rows() { qs "$1" "$2" "SELECT count() FROM default.upgrade_probe"; }

# phase <backups|restores> <name>: the state of a Backup or Restore.
phase() { kubectl get "$1.backup.openeverest.io" "$2" -n "$NS" -o jsonpath='{.status.state}'; }
# from_backup_case <file>: applies a manifest of the backup case for this Instance.
from_backup_case() {
  sed "s/itest-ch-backup-full/$NAME-full/; s/itest-ch-backup-restore/$NAME-restore/; s/name: itest-ch-backup\$/name: $NAME/" \
    "../backup/$1" | kubectl apply -f -
}
