#!/bin/sh
# Checks the user IDs the chart renders for the bundled operator's pods:
#   - by default a numeric one, without which the kubelet refuses to start
#     them under runAsNonRoot and the install hangs on the CRD hook;
#   - on OpenShift none, and a render error until they are unset.
# Helm 3 and 4 treat nulls in values.yaml differently, so run it with both.
set -eu
chart=charts/provider-altinity-clickhouse

fail() {
  echo "ERROR: $*" >&2
  exit 1
}

# users <helm flags...>: "<kind>/<name> <runAsNonRoot> <runAsUser>" of the
# operator Deployment and the CRD hook Job.
users() {
  helm template p "$chart" "$@" | yq -N 'select(.kind == "Deployment" or .kind == "Job")
    | select(.metadata.name | test("operator"))
    | .kind + "/" + .metadata.name
      + " " + (.spec.template.spec.securityContext.runAsNonRoot | tostring)
      + " " + (.spec.template.spec.securityContext.runAsUser | tostring)'
}

helm version --short
got=$(users)
echo "$got"
[ "$(echo "$got" | grep -c ' true 65534$')" = 2 ] ||
  fail "expected the operator and the CRD hook to run as 65534 by default"

if helm template p "$chart" --api-versions security.openshift.io/v1 >/dev/null 2>&1; then
  fail "expected the render to fail on OpenShift with the default user IDs"
fi
got=$(users --api-versions security.openshift.io/v1 \
  --set operator.podSecurityContext.runAsUser=null \
  --set operator.podSecurityContext.runAsGroup=null \
  --set operator.crdHook.podSecurityContext.runAsUser=null \
  --set operator.crdHook.podSecurityContext.runAsGroup=null)
echo "$got"
[ "$(echo "$got" | grep -c ' true $')" = 2 ] || fail "expected no user ID on OpenShift"
echo OK
