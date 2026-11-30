#!/bin/zsh
set -euo pipefail

ROOT=/Users/akulikov/aegis
CONTEXT=ak8seu51
NAMESPACE=aegis
NATS_IMAGE=natsio/nats-box@sha256:abdc9f9f0120bb8adfbf674eb037d1551db55356eb198b7bd4ffed377f6950a6
RUN_ID=$(date -u +%Y%m%dT%H%M%SZ)
OUT="$ROOT/verification/deployment/work/preflight-$RUN_ID"
PF_PID=

cleanup() {
  if [[ -n "$PF_PID" ]]; then
    kill "$PF_PID" >/dev/null 2>&1 || true
    wait "$PF_PID" >/dev/null 2>&1 || true
  fi
  unset NATS_PASSWORD BASIC_PASSWORD
}

trap cleanup EXIT INT TERM

cd "$ROOT"
umask 077
mkdir -m 700 "$OUT" "$OUT/backup"

for tool in kubectl helm docker curl jq yq nc shasum; do
  command -v "$tool" >/dev/null
done

date -u +%Y-%m-%dT%H:%M:%SZ > "$OUT/timestamp.txt"
git rev-parse HEAD > "$OUT/workspace-head.txt"
printf '%s\n' 'fb7e19897ae5248f892f39be901cea7cb96c61b3' > "$OUT/candidate-source-commit.txt"
printf '%s\n' 'sha256:c755ce589f9269343ef21e37f4e846cd9d708e2d5160a8495b174f144c1c5126' > "$OUT/candidate-local-digest.txt"
printf '%s\n' 'sha256:06ec3ee9a9704ec9ca91ca6fa145a8bccf43005a62007eb11a07c5e7efddb303' > "$OUT/baseline-registry-digest.txt"

kubectl --context "$CONTEXT" cluster-info > "$OUT/cluster-info.txt"
kubectl --context "$CONTEXT" -n "$NAMESPACE" get deploy,sts,pods,pvc,svc,ingress -o wide > "$OUT/resources-wide.txt"
kubectl --context "$CONTEXT" -n "$NAMESPACE" get deployment aegis-core-core -o json > "$OUT/core-deployment.json"
kubectl --context "$CONTEXT" -n "$NAMESPACE" get statefulset aegis-nats-server -o json > "$OUT/nats-statefulset.json"
kubectl --context "$CONTEXT" -n "$NAMESPACE" get pods -o json > "$OUT/pods.json"
kubectl --context "$CONTEXT" -n "$NAMESPACE" get pvc -o json > "$OUT/pvcs.json"
kubectl --context "$CONTEXT" -n "$NAMESPACE" get service,ingress -o json > "$OUT/network.json"
kubectl --context "$CONTEXT" -n "$NAMESPACE" get events --sort-by=.metadata.creationTimestamp > "$OUT/events.txt"

helm --kube-context "$CONTEXT" -n "$NAMESPACE" list -o json > "$OUT/helm-list.json"
helm --kube-context "$CONTEXT" -n "$NAMESPACE" history aegis-core -o json > "$OUT/core-history.json"
helm --kube-context "$CONTEXT" -n "$NAMESPACE" history aegis-nats -o json > "$OUT/nats-history.json"
helm --kube-context "$CONTEXT" -n "$NAMESPACE" get values aegis-core -o yaml > "$OUT/core-values.yaml"
helm --kube-context "$CONTEXT" -n "$NAMESPACE" get values aegis-nats -o yaml > "$OUT/nats-values.yaml"
helm --kube-context "$CONTEXT" -n "$NAMESPACE" get manifest aegis-core > "$OUT/core-manifest.yaml"
helm --kube-context "$CONTEXT" -n "$NAMESPACE" get manifest aegis-nats > "$OUT/nats-manifest.yaml"

jq -e 'map(select(.name == "aegis-core" and .status == "deployed")) | length == 1' "$OUT/helm-list.json" >/dev/null
jq -e 'map(select(.name == "aegis-nats" and .status == "deployed")) | length == 1' "$OUT/helm-list.json" >/dev/null
jq -e '.status.readyReplicas == 1 and .status.availableReplicas == 1 and .status.replicas == 1' "$OUT/core-deployment.json" >/dev/null
jq -e '.status.readyReplicas == 1 and .status.currentReplicas == 1 and .status.replicas == 1' "$OUT/nats-statefulset.json" >/dev/null
jq -e 'all(.items[]; .status.phase == "Running" and all(.status.containerStatuses[]; .ready == true and .restartCount == 0))' "$OUT/pods.json" >/dev/null
jq -e 'all(.items[]; .status.phase == "Bound")' "$OUT/pvcs.json" >/dev/null

CORE_POD=$(kubectl --context "$CONTEXT" -n "$NAMESPACE" get pods -l app=core,release=aegis-core -o jsonpath='{.items[0].metadata.name}')
kubectl --context "$CONTEXT" -n "$NAMESPACE" logs "$CORE_POD" --since=24h > "$OUT/core-24h.jsonl"
jq -r '.msg // empty' "$OUT/core-24h.jsonl" | sort | uniq -c > "$OUT/core-message-counts.txt"
jq -c 'select(.level == "WARN" or .level == "ERROR") | {time,level,msg,consumer,cause}' "$OUT/core-24h.jsonl" > "$OUT/core-warn-error.jsonl"
jq -r 'select(.msg == "webhook stored" or .msg == "alert linked" or .msg == "ticket created" or .msg == "comment added" or .msg == "link closed" or .msg == "handler failed, message will be redelivered" or .msg == "message abandoned") | .msg' "$OUT/core-24h.jsonl" | sort | uniq -c > "$OUT/core-flow-counts.txt"

BASIC_PASSWORD=$(awk '$1 == "#" && $2 == "alertmanager:" {print $3}' "$ROOT/verification/deployment/work/production-baseline.yaml")
[[ -n "$BASIC_PASSWORD" ]]
curl --silent --show-error --output /dev/null --user "alertmanager:$BASIC_PASSWORD" --request GET --write-out '%{http_code}\n' https://aegis.pl.spotwa.re/v1/alertmanager > "$OUT/ingress-wrong-method-status.txt"
curl --silent --show-error --output /dev/null --user "alertmanager:$BASIC_PASSWORD" --header 'Content-Type: application/json' --data-binary '{}' --write-out '%{http_code}\n' https://aegis.pl.spotwa.re/v1/alertmanager/ > "$OUT/ingress-wrong-path-status.txt"
[[ "$(<"$OUT/ingress-wrong-method-status.txt")" == 405 ]]
[[ "$(<"$OUT/ingress-wrong-path-status.txt")" == 404 ]]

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
  docker run --rm --entrypoint nats --user "$(id -u):$(id -g)" --volume "$OUT:/evidence" --env NATS_URL=nats://host.docker.internal:14222 --env NATS_USER=probe --env NATS_PASSWORD "$NATS_IMAGE" "$@"
}

nats_run stream info AEGIS --json > "$OUT/nats-stream-AEGIS.json"
nats_run stream info KV_aegis --json > "$OUT/nats-stream-KV_aegis.json"
nats_run stream info KV_aegis_records --json > "$OUT/nats-stream-KV_aegis_records.json"
for consumer in linking closure ticket; do
  nats_run consumer info AEGIS "$consumer" --json > "$OUT/nats-consumer-$consumer.json"
done

nats_run stream backup --check --no-progress AEGIS /evidence/backup/AEGIS > "$OUT/backup-AEGIS.log"
nats_run stream backup --check --no-progress KV_aegis /evidence/backup/KV_aegis > "$OUT/backup-KV_aegis.log"
nats_run stream backup --check --no-progress KV_aegis_records /evidence/backup/KV_aegis_records > "$OUT/backup-KV_aegis_records.log"

find "$OUT/backup" -type f | sort | xargs shasum -a 256 > "$OUT/backup-sha256.txt"
find "$OUT" -type f ! -path "$OUT/backup/*" ! -name evidence-sha256.txt | sort | xargs shasum -a 256 > "$OUT/evidence-sha256.txt"
chmod -R go-rwx "$OUT"
printf '%s\n' "$OUT"
