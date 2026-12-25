#!/usr/bin/env bash
# Tests the alerts as the chart renders them, and that each has a runbook.
#
# PROMTOOL is the promtool to use; without one it runs from a container image.
set -euo pipefail
cd "$(dirname "$0")/.."
chart=charts/provider-altinity-clickhouse
image=prom/prometheus:v3.8.0
yq=${YQ:-yq}

dir=$(mktemp -d)
trap 'rm -rf "$dir"' EXIT
chmod 755 "$dir"
helm template provider-altinity-clickhouse "$chart" -n ns -s templates/monitoring.yaml \
  --set monitoring.alerts.enabled=true,monitoring.alerts.backupMaxAgeHours=24 | "$yq" '.spec' - > "$dir/rules.yaml"
sed "s/@VERSION@/$("$yq" .appVersion "$chart/Chart.yaml")/" test/alerts/alerts_test.yaml > "$dir/alerts_test.yaml"

if [ -n "${PROMTOOL:-}" ]; then
  (cd "$dir" && "$PROMTOOL" check rules rules.yaml && "$PROMTOOL" test rules alerts_test.yaml)
else
  "${CONTAINER_TOOL:-docker}" run --rm -v "$dir:/rules:ro" -w /rules --entrypoint sh "$image" \
    -c "promtool check rules rules.yaml && promtool test rules alerts_test.yaml"
fi

for alert in $("$yq" '.groups[].rules[].alert | select(.)' "$dir/rules.yaml"); do
  grep -qx "### $alert" docs/runbooks.md || { echo "docs/runbooks.md has no section $alert"; exit 1; }
  grep -q "alertname=\"$alert\"" test/alerts/alerts_test.yaml || { echo "$alert has no test"; exit 1; }
done
