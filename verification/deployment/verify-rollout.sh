#!/bin/zsh
set -euo pipefail

ROOT=/Users/akulikov/aegis
CONTEXT=ak8seu51
NAMESPACE=aegis
EXPECTED_VALUES_NORMALIZED=43dc227435c7aa4ae17d302453795eefbb0663a829a9d53444c9784bf821ecc4
EXPECTED_MANIFEST=359c07ffa33c63d69d8aad5bd5286d84528ac20ba194357884316c4eca882d73
CANDIDATE_IMAGE=registry.nexus.dev.pl.spotwa.re/registry/base/aegis:v0.5.1@sha256:c755ce589f9269343ef21e37f4e846cd9d708e2d5160a8495b174f144c1c5126
CANDIDATE_INDEX_DIGEST=sha256:c755ce589f9269343ef21e37f4e846cd9d708e2d5160a8495b174f144c1c5126
CANDIDATE_PLATFORM_DIGEST=sha256:8fbe7fb32c43849c1b14ec7143437fc0d36ff367a46f3b594edc47171f092752
ROLLOUT_EVIDENCE="$ROOT/verification/deployment/work/rollout-20261120T142416Z"
RUN_ID=$(date -u +%Y%m%dT%H%M%SZ)
OUT="$ROOT/verification/deployment/work/rollout-verification-$RUN_ID"

cd "$ROOT"
umask 077
mkdir -m 700 "$OUT"
exec > >(tee "$OUT/run.log") 2>&1
trap 'printf "FAILED line=%s status=%s\n" "$LINENO" "$?"' ZERR

for tool in kubectl helm jq yq shasum; do
  command -v "$tool" >/dev/null
done

printf 'STEP load-rollout-baseline\n'
[[ -f "$ROLLOUT_EVIDENCE/pods-before.json" ]]
NATS_UID_BEFORE=$(jq -r '.items[] | select(.metadata.name == "aegis-nats-server-0") | .metadata.uid' "$ROLLOUT_EVIDENCE/pods-before.json")
NATS_RESTARTS_BEFORE=$(jq -r '.items[] | select(.metadata.name == "aegis-nats-server-0") | .status.containerStatuses[0].restartCount' "$ROLLOUT_EVIDENCE/pods-before.json")

printf 'STEP collect-current-state\n'
helm --kube-context "$CONTEXT" -n "$NAMESPACE" list -o json > "$OUT/helm.json"
helm --kube-context "$CONTEXT" -n "$NAMESPACE" history aegis-core -o json > "$OUT/core-history.json"
helm --kube-context "$CONTEXT" -n "$NAMESPACE" get values aegis-core -o yaml > "$OUT/core-values.yaml"
helm --kube-context "$CONTEXT" -n "$NAMESPACE" get manifest aegis-core > "$OUT/core-manifest.yaml"
kubectl --context "$CONTEXT" -n "$NAMESPACE" get deployment aegis-core-core -o json > "$OUT/core-deployment.json"
kubectl --context "$CONTEXT" -n "$NAMESPACE" get statefulset aegis-nats-server -o json > "$OUT/nats-statefulset.json"
kubectl --context "$CONTEXT" -n "$NAMESPACE" get pods -o json > "$OUT/pods.json"
kubectl --context "$CONTEXT" -n "$NAMESPACE" get pvc -o json > "$OUT/pvcs.json"
kubectl --context "$CONTEXT" -n "$NAMESPACE" get events --sort-by=.metadata.creationTimestamp > "$OUT/events.txt"

jq -e 'map(select(.name == "aegis-core" and .revision == "7" and .status == "deployed" and .chart == "helm-unified-4.4.0")) | length == 1' "$OUT/helm.json" >/dev/null
jq -e 'map(select(.name == "aegis-nats" and .revision == "1" and .status == "deployed")) | length == 1' "$OUT/helm.json" >/dev/null
jq -e --arg image "$CANDIDATE_IMAGE" '.spec.strategy.type == "Recreate" and .spec.replicas == 1 and .status.readyReplicas == 1 and .status.availableReplicas == 1 and .spec.template.spec.containers[0].image == $image' "$OUT/core-deployment.json" >/dev/null
jq -e '.status.readyReplicas == 1 and .status.currentReplicas == 1 and .status.replicas == 1' "$OUT/nats-statefulset.json" >/dev/null
jq -e 'all(.items[]; .status.phase == "Running" and all(.status.containerStatuses[]; .ready == true and .restartCount == 0))' "$OUT/pods.json" >/dev/null
jq -e 'all(.items[]; .status.phase == "Bound")' "$OUT/pvcs.json" >/dev/null

CORE_POD=$(jq -r '.items[] | select(.metadata.labels.app == "core" and .metadata.labels.release == "aegis-core") | .metadata.name' "$OUT/pods.json")
CORE_COUNT=$(jq '[.items[] | select(.metadata.labels.app == "core" and .metadata.labels.release == "aegis-core")] | length' "$OUT/pods.json")
CORE_IMAGE_ID=$(jq -r '.items[] | select(.metadata.labels.app == "core" and .metadata.labels.release == "aegis-core") | .status.containerStatuses[0].imageID' "$OUT/pods.json")
[[ "$CORE_COUNT" == 1 ]]
[[ "$CORE_IMAGE_ID" == *"@$CANDIDATE_INDEX_DIGEST" || "$CORE_IMAGE_ID" == *"@$CANDIDATE_PLATFORM_DIGEST" ]]
[[ "$(jq -r '.items[] | select(.metadata.name == "aegis-nats-server-0") | .metadata.uid' "$OUT/pods.json")" == "$NATS_UID_BEFORE" ]]
[[ "$(jq -r '.items[] | select(.metadata.name == "aegis-nats-server-0") | .status.containerStatuses[0].restartCount' "$OUT/pods.json")" == "$NATS_RESTARTS_BEFORE" ]]

printf 'STEP verify-startup\n'
kubectl --context "$CONTEXT" -n "$NAMESPACE" logs "$CORE_POD" > "$OUT/core-startup.jsonl"
jq -s -e 'any(.[]; .msg == "NATS connected") and ([.[] | select(.msg == "store ready" and .created == false)] | length == 3) and ([.[] | select(.msg == "consumer started")] | length == 3) and any(.[]; .msg == "listening") and all(.[]; .msg != "start failed" and .msg != "consumer loop stopped" and .msg != "stopped on error")' "$OUT/core-startup.jsonl" >/dev/null

LIVE_VALUES_NORMALIZED=$(yq -o=json -I=0 '(.envSecrets[]?) = "REDACTED" | (.secrets[]?) = "REDACTED" | sort_keys(..)' "$OUT/core-values.yaml" | shasum -a 256 | awk '{print $1}')
LIVE_MANIFEST=$(yq eval-all -o=json -I=0 'with(select(.kind == "Secret"); del(.data, .stringData)) | sort_keys(..)' "$OUT/core-manifest.yaml" | shasum -a 256 | awk '{print $1}')
[[ "$LIVE_VALUES_NORMALIZED" == "$EXPECTED_VALUES_NORMALIZED" ]]
[[ "$LIVE_MANIFEST" == "$EXPECTED_MANIFEST" ]]

printf 'STEP finalize\n'
find "$OUT" -type f ! -name evidence-sha256.txt ! -name run.log | sort | xargs shasum -a 256 > "$OUT/evidence-sha256.txt"
chmod -R go-rwx "$OUT"
printf '%s\n' "$OUT" "$CORE_POD" "$CORE_IMAGE_ID"
