#!/bin/sh
# An S3 mock with a bucket and the BackupStorage "clickhouse-backup-s3" for
# it, shared with the backup case. Source it from a case script.

s3_manifest=../backup/00-s3.yaml

s3_up() {
  kubectl apply -f "$s3_manifest"
  kubectl rollout status deploy/clickhouse-backup-s3 -n default --timeout=5m
  kubectl run clickhouse-backup-s3-create-bucket -n default --restart=Never --rm -i --attach \
    --image=curlimages/curl:8.13.0 --command -- curl -fsS --retry 30 --retry-connrefused --retry-delay 2 \
    -X PUT http://clickhouse-backup-s3.default.svc.cluster.local:9000/backups
}

s3_down() { kubectl delete -f "$s3_manifest" --ignore-not-found --wait=false; }

# s3_keys <prefix>: the objects of the bucket under the prefix, one per line.
s3_keys() {
  kubectl get --raw "/api/v1/namespaces/default/services/clickhouse-backup-s3:s3/proxy/backups?list-type=2&prefix=$1" |
    grep -o '<Key>[^<]*' | cut -c6- || true
}
