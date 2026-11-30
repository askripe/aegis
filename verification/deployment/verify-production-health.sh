#!/bin/zsh
set -euo pipefail

ROOT=/Users/akulikov/aegis
CONTEXT=ak8seu51
NAMESPACE=aegis
NATS_IMAGE=natsio/nats-box@sha256:abdc9f9f0120bb8adfbf674eb037d1551db55356eb198b7bd4ffed377f6950a6
P4_EVIDENCE="$ROOT/verification/deployment/work/preflight-20261120T105034Z"
APPROVED_MANIFEST="$ROOT/verification/deployment/work/rollout-verification-20261120T162617Z/core-manifest.yaml"
EXPECTED_IMAGE=registry.nexus.dev.pl.spotwa.re/registry/base/aegis:v0.5.1@sha256:c755ce589f9269343ef21e37f4e846cd9d708e2d5160a8495b174f144c1c5126
EXPECTED_INDEX_DIGEST=sha256:c755ce589f9269343ef21e37f4e846cd9d708e2d5160a8495b174f144c1c5126
EXPECTED_PLATFORM_DIGEST=sha256:8fbe7fb32c43849c1b14ec7143437fc0d36ff367a46f3b594edc47171f092752
OLD_CORE_POD=aegis-core-core-7dd49c545-rpzcg
RUN_ID=$(date -u +%Y%m%dT%H%M%SZ)
OUT="$ROOT/verification/deployment/work/production-health-$RUN_ID"
PF_PID=

cleanup() {
  if [[ -n "$PF_PID" ]]; then
    kill "$PF_PID" >/dev/null 2>&1 || true
    wait "$PF_PID" >/dev/null 2>&1 || true
  fi
  unset NATS_PASSWORD BASIC_PASSWORD
}

trap cleanup EXIT INT TERM
trap 'printf "FAILED line=%s status=%s\n" "$LINENO" "$?"' ZERR

cd "$ROOT"
umask 077
mkdir -m 700 "$OUT"
exec > >(tee "$OUT/run.log") 2>&1

for tool in kubectl helm docker curl jq yq nc shasum cmp; do
  command -v "$tool" >/dev/null
done

[[ -d "$P4_EVIDENCE" ]]
[[ -f "$APPROVED_MANIFEST" ]]

printf 'STEP collect-health\n'
date -u +%Y-%m-%dT%H:%M:%SZ > "$OUT/timestamp.txt"
git rev-parse HEAD > "$OUT/workspace-head.txt"
helm --kube-context "$CONTEXT" -n "$NAMESPACE" list -o json > "$OUT/helm.json"
kubectl --context "$CONTEXT" -n "$NAMESPACE" get deployment aegis-core-core -o json > "$OUT/core-deployment.json"
kubectl --context "$CONTEXT" -n "$NAMESPACE" get statefulset aegis-nats-server -o json > "$OUT/nats-statefulset.json"
kubectl --context "$CONTEXT" -n "$NAMESPACE" get pods -o json > "$OUT/pods.json"
kubectl --context "$CONTEXT" -n "$NAMESPACE" get pvc -o json > "$OUT/pvcs.json"
kubectl --context "$CONTEXT" -n "$NAMESPACE" get service,ingress -o json > "$OUT/network.json"
kubectl --context "$CONTEXT" -n "$NAMESPACE" get events --sort-by=.metadata.creationTimestamp > "$OUT/events.txt"

jq -e 'map(select(.name == "aegis-core" and .revision == "7" and .status == "deployed" and .chart == "helm-unified-4.4.0")) | length == 1' "$OUT/helm.json" >/dev/null
jq -e 'map(select(.name == "aegis-nats" and .revision == "1" and .status == "deployed" and .chart == "helm-unified-4.4.0")) | length == 1' "$OUT/helm.json" >/dev/null
jq -e --arg image "$EXPECTED_IMAGE" '.spec.strategy.type == "Recreate" and .spec.replicas == 1 and .status.readyReplicas == 1 and .status.availableReplicas == 1 and .spec.template.spec.containers[0].image == $image' "$OUT/core-deployment.json" >/dev/null
jq -e '.status.readyReplicas == 1 and .status.currentReplicas == 1 and .status.replicas == 1' "$OUT/nats-statefulset.json" >/dev/null
jq -e 'all(.items[]; .status.phase == "Running" and all(.status.containerStatuses[]; .ready == true and .restartCount == 0))' "$OUT/pods.json" >/dev/null
jq -e 'all(.items[]; .status.phase == "Bound")' "$OUT/pvcs.json" >/dev/null

CORE_POD=$(jq -r '.items[] | select(.metadata.labels.app == "core" and .metadata.labels.release == "aegis-core") | .metadata.name' "$OUT/pods.json")
CORE_COUNT=$(jq '[.items[] | select(.metadata.labels.app == "core" and .metadata.labels.release == "aegis-core")] | length' "$OUT/pods.json")
CORE_IMAGE_ID=$(jq -r '.items[] | select(.metadata.labels.app == "core" and .metadata.labels.release == "aegis-core") | .status.containerStatuses[0].imageID' "$OUT/pods.json")
[[ "$CORE_COUNT" == 1 ]]
[[ "$CORE_POD" != "$OLD_CORE_POD" ]]
[[ "$CORE_IMAGE_ID" == *"@$EXPECTED_INDEX_DIGEST" || "$CORE_IMAGE_ID" == *"@$EXPECTED_PLATFORM_DIGEST" ]]
[[ "$(jq -r '.items[] | select(.metadata.name == "aegis-nats-server-0") | .metadata.uid' "$OUT/pods.json")" == "$(jq -r '.items[] | select(.metadata.name == "aegis-nats-server-0") | .metadata.uid' "$P4_EVIDENCE/pods.json")" ]]

printf 'STEP compare-configmaps\n'
for name in aegis-core-core-aegis-yaml aegis-core-core-procedures aegis-core-core-procedure-modules; do
  kubectl --context "$CONTEXT" -n "$NAMESPACE" get configmap "$name" -o json > "$OUT/configmap-$name.json"
  jq -S -c '.data' "$OUT/configmap-$name.json" > "$OUT/configmap-$name-live.json"
  yq eval-all -o=json -I=0 "select(.kind == \"ConfigMap\" and .metadata.name == \"$name\") | .data | sort_keys(..)" "$APPROVED_MANIFEST" > "$OUT/configmap-$name-approved.json"
  cmp "$OUT/configmap-$name-live.json" "$OUT/configmap-$name-approved.json"
done

printf 'STEP verify-logs-and-traffic\n'
kubectl --context "$CONTEXT" -n "$NAMESPACE" logs "$CORE_POD" > "$OUT/core-current.jsonl"
jq -s -e 'any(.[]; .msg == "NATS connected") and ([.[] | select(.msg == "store ready" and .created == false)] | length == 3) and ([.[] | select(.msg == "consumer started")] | length == 3) and any(.[]; .msg == "listening") and all(.[]; .level != "ERROR" and .msg != "start failed" and .msg != "consumer loop stopped" and .msg != "stopped on error" and .msg != "message abandoned") and ([.[] | select(.msg == "webhook stored")] | length > 0) and ([.[] | select(.msg == "alert linked")] | length > 0) and ([.[] | select(.msg == "ticket created" or .msg == "comment added")] | length > 0)' "$OUT/core-current.jsonl" >/dev/null
jq -r '.msg // empty' "$OUT/core-current.jsonl" | sort | uniq -c > "$OUT/core-message-counts.txt"
jq -c 'select(.level == "WARN" or .level == "ERROR") | {time,level,msg,consumer,cause}' "$OUT/core-current.jsonl" > "$OUT/core-warn-error.jsonl"

printf 'STEP verify-ingress-contract\n'
BASIC_PASSWORD=$(awk '$1 == "#" && $2 == "alertmanager:" {print $3}' "$ROOT/verification/deployment/work/production-baseline.yaml")
[[ -n "$BASIC_PASSWORD" ]]
curl --silent --show-error --output /dev/null --user "alertmanager:$BASIC_PASSWORD" --request GET --write-out '%{http_code}\n' https://aegis.pl.spotwa.re/v1/alertmanager > "$OUT/ingress-wrong-method-status.txt"
curl --silent --show-error --output /dev/null --user "alertmanager:$BASIC_PASSWORD" --header 'Content-Type: application/json' --data-binary '{}' --write-out '%{http_code}\n' https://aegis.pl.spotwa.re/v1/alertmanager/ > "$OUT/ingress-wrong-path-status.txt"
[[ "$(<"$OUT/ingress-wrong-method-status.txt")" == 405 ]]
[[ "$(<"$OUT/ingress-wrong-path-status.txt")" == 404 ]]

printf 'STEP compare-nats\n'
export NATS_PASSWORD=$(kubectl --context "$CONTEXT" -n "$NAMESPACE" get secret aegis-nats-server-env -o jsonpath='{.data.NATS_PROBE_PASSWORD}' | base64 -D)
kubectl --context "$CONTEXT" -n "$NAMESPACE" port-forward service/aegis-nats 14222:4222 > "$OUT/nats-port-forward.log" 2>&1 &
PF_PID=$!

for attempt in {1..30}; do
  if nc -z 127.0.0.1 14222; then
    break
  fi
  sleep 1
done
nc -z 127.0.0.1 14222

nats_run() {
  docker run --rm --entrypoint nats --user "$(id -u):$(id -g)" --env NATS_URL=nats://host.docker.internal:14222 --env NATS_USER=probe --env NATS_PASSWORD "$NATS_IMAGE" "$@"
}

for stream in AEGIS KV_aegis KV_aegis_records; do
  nats_run stream info "$stream" --json > "$OUT/nats-stream-$stream.json"
  jq -S '.config' "$P4_EVIDENCE/nats-stream-$stream.json" > "$OUT/nats-stream-$stream-p4-config.json"
  jq -S '.config' "$OUT/nats-stream-$stream.json" > "$OUT/nats-stream-$stream-current-config.json"
  cmp "$OUT/nats-stream-$stream-p4-config.json" "$OUT/nats-stream-$stream-current-config.json"
done

for consumer in linking closure ticket; do
  nats_run consumer info AEGIS "$consumer" --json > "$OUT/nats-consumer-$consumer.json"
  jq -S '.config' "$P4_EVIDENCE/nats-consumer-$consumer.json" > "$OUT/nats-consumer-$consumer-p4-config.json"
  jq -S '.config' "$OUT/nats-consumer-$consumer.json" > "$OUT/nats-consumer-$consumer-current-config.json"
  cmp "$OUT/nats-consumer-$consumer-p4-config.json" "$OUT/nats-consumer-$consumer-current-config.json"
  jq -e --slurpfile baseline "$P4_EVIDENCE/nats-consumer-$consumer.json" '.num_ack_pending <= $baseline[0].num_ack_pending and .num_redelivered <= $baseline[0].num_redelivered and .num_pending <= $baseline[0].num_pending' "$OUT/nats-consumer-$consumer.json" >/dev/null
done

printf 'STEP finalize\n'
find "$OUT" -type f ! -name evidence-sha256.txt ! -name run.log | sort | xargs shasum -a 256 > "$OUT/evidence-sha256.txt"
chmod -R go-rwx "$OUT"
printf '%s\n' "$OUT" "$CORE_POD" "$CORE_IMAGE_ID"
