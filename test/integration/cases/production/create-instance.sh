#!/bin/sh
# Creates an Instance from the installed production preset, then reduces only
# the resource/storage sizes so the same topology runs on local CI.
set -eu

NAME=${NAME:-itest-ch-production}
NS=${NAMESPACE:-default}

ready=$(kubectl get nodes -o json | jq \
  '[.items[] | select(any(.status.conditions[]; .type == "Ready" and .status == "True"))] | length')
if [ "$ready" -lt 3 ]; then
  echo "production profile requires at least 3 Ready nodes, got $ready"
  exit 1
fi

kubectl get clusterinstancepreset clickhouse-production -o json \
  | jq --arg name "$NAME" --arg ns "$NS" '
      .spec.components.engine.resources.limits.cpu = "1"
      | .spec.components.engine.resources.limits.memory = "1Gi"
      | .spec.components.engine.storage.size = "5Gi"
      | .spec.components.engine.parameters.storageReclaimPolicy = "Retain"
      | .spec.components.keeper.resources.limits.cpu = "250m"
      | .spec.components.keeper.resources.limits.memory = "512Mi"
      | .spec.components.keeper.storage.size = "3Gi"
      | .spec.monitoring = {sources: {metrics: {policy: "Always"}}}
      | {
          apiVersion: "core.openeverest.io/v1alpha1",
          kind: "Instance",
          metadata: {
            name: $name,
            namespace: $ns,
            annotations: {
              "openeverest.io/cluster-instance-preset": "clickhouse-production"
            }
          },
          spec: .spec
        }' \
  | kubectl apply -f -
