#!/bin/zsh
set -euo pipefail

ROOT=/Users/akulikov/aegis
CONTEXT=ak8seu51
NAMESPACE=aegis
RELEASE=aegis-core
BASELINE_IMAGE=registry.nexus.dev.pl.spotwa.re/registry/base/aegis:v0.5.0
BASELINE_IMAGE_ID=registry.nexus.dev.pl.spotwa.re/registry/base/aegis@sha256:06ec3ee9a9704ec9ca91ca6fa145a8bccf43005a62007eb11a07c5e7efddb303
RUN_ID=$(date -u +%Y%m%dT%H%M%SZ)
OUT="$ROOT/verification/deployment/work/rollback-$RUN_ID"

cd "$ROOT"
umask 077
mkdir -m 700 "$OUT"
exec > >(tee "$OUT/run.log") 2>&1
trap 'printf "FAILED line=%s status=%s\n" "$LINENO" "$?"' ZERR

for tool in kubectl helm jq shasum; do
  command -v "$tool" >/dev/null
done

printf 'STEP collect-preflight\n'
helm --kube-context "$CONTEXT" -n "$NAMESPACE" list -o json > "$OUT/helm-before.json"
helm --kube-context "$CONTEXT" -n "$NAMESPACE" history "$RELEASE" -o json > "$OUT/core-history-before.json"
kubectl --context "$CONTEXT" -n "$NAMESPACE" get pods -o json > "$OUT/pods-before.json"
jq -e 'map(select(.revision == 6)) | length == 1' "$OUT/core-history-before.json" >/dev/null
jq -e 'map(select(.name == "aegis-nats" and .revision == "1" and .status == "deployed")) | length == 1' "$OUT/helm-before.json" >/dev/null

CURRENT_REVISION=$(jq -r '.[] | select(.name == "aegis-core") | .revision' "$OUT/helm-before.json")
[[ "$CURRENT_REVISION" -ge 7 ]]
EXPECTED_ROLLBACK_REVISION=$((CURRENT_REVISION + 1))

NATS_UID=$(jq -r '.items[] | select(.metadata.name == "aegis-nats-server-0") | .metadata.uid' "$OUT/pods-before.json")
NATS_RESTARTS=$(jq -r '.items[] | select(.metadata.name == "aegis-nats-server-0") | .status.containerStatuses[0].restartCount' "$OUT/pods-before.json")

printf 'STEP helm-rollback\n'
helm rollback "$RELEASE" 6 --kube-context "$CONTEXT" --namespace "$NAMESPACE" --wait --timeout 10m | tee "$OUT/helm-rollback.txt"

printf 'STEP collect-postflight\n'
helm --kube-context "$CONTEXT" -n "$NAMESPACE" list -o json > "$OUT/helm-after.json"
helm --kube-context "$CONTEXT" -n "$NAMESPACE" history "$RELEASE" -o json > "$OUT/core-history-after.json"
kubectl --context "$CONTEXT" -n "$NAMESPACE" get deployment aegis-core-core -o json > "$OUT/core-deployment-after.json"
kubectl --context "$CONTEXT" -n "$NAMESPACE" get statefulset aegis-nats-server -o json > "$OUT/nats-statefulset-after.json"
kubectl --context "$CONTEXT" -n "$NAMESPACE" get pods -o json > "$OUT/pods-after.json"
kubectl --context "$CONTEXT" -n "$NAMESPACE" get pvc -o json > "$OUT/pvcs-after.json"

jq -e --arg revision "$EXPECTED_ROLLBACK_REVISION" 'map(select(.name == "aegis-core" and .revision == $revision and .status == "deployed")) | length == 1' "$OUT/helm-after.json" >/dev/null
jq -e 'map(select(.name == "aegis-nats" and .revision == "1" and .status == "deployed")) | length == 1' "$OUT/helm-after.json" >/dev/null
jq -e --arg image "$BASELINE_IMAGE" '.spec.replicas == 1 and .status.readyReplicas == 1 and .status.availableReplicas == 1 and .spec.template.spec.containers[0].image == $image' "$OUT/core-deployment-after.json" >/dev/null
jq -e '.status.readyReplicas == 1 and .status.currentReplicas == 1 and .status.replicas == 1' "$OUT/nats-statefulset-after.json" >/dev/null
jq -e 'all(.items[]; .status.phase == "Running" and all(.status.containerStatuses[]; .ready == true and .restartCount == 0))' "$OUT/pods-after.json" >/dev/null
jq -e 'all(.items[]; .status.phase == "Bound")' "$OUT/pvcs-after.json" >/dev/null

CORE_POD=$(jq -r '.items[] | select(.metadata.labels.app == "core" and .metadata.labels.release == "aegis-core") | .metadata.name' "$OUT/pods-after.json")
CORE_COUNT=$(jq '[.items[] | select(.metadata.labels.app == "core" and .metadata.labels.release == "aegis-core")] | length' "$OUT/pods-after.json")
CORE_IMAGE_ID=$(jq -r '.items[] | select(.metadata.labels.app == "core" and .metadata.labels.release == "aegis-core") | .status.containerStatuses[0].imageID' "$OUT/pods-after.json")
[[ "$CORE_COUNT" == 1 ]]
[[ "$CORE_IMAGE_ID" == "$BASELINE_IMAGE_ID" ]]
[[ "$(jq -r '.items[] | select(.metadata.name == "aegis-nats-server-0") | .metadata.uid' "$OUT/pods-after.json")" == "$NATS_UID" ]]
[[ "$(jq -r '.items[] | select(.metadata.name == "aegis-nats-server-0") | .status.containerStatuses[0].restartCount' "$OUT/pods-after.json")" == "$NATS_RESTARTS" ]]

printf 'STEP verify-startup\n'
kubectl --context "$CONTEXT" -n "$NAMESPACE" logs "$CORE_POD" > "$OUT/core-startup.jsonl"
jq -s -e 'any(.[]; .msg == "NATS connected") and ([.[] | select(.msg == "store ready" and .created == false)] | length == 3) and ([.[] | select(.msg == "consumer started")] | length == 3) and any(.[]; .msg == "listening") and all(.[]; .msg != "start failed" and .msg != "consumer loop stopped" and .msg != "stopped on error")' "$OUT/core-startup.jsonl" >/dev/null

printf 'STEP finalize\n'
find "$OUT" -type f ! -name evidence-sha256.txt ! -name run.log | sort | xargs shasum -a 256 > "$OUT/evidence-sha256.txt"
chmod -R go-rwx "$OUT"
printf '%s\n' "$OUT" "$CORE_POD" "$CORE_IMAGE_ID"
