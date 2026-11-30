#!/bin/zsh
set -euo pipefail

ROOT=/Users/akulikov/aegis
CONTEXT=ak8seu51
NAMESPACE=aegis
NATS_IMAGE=natsio/nats-box@sha256:abdc9f9f0120bb8adfbf674eb037d1551db55356eb198b7bd4ffed377f6950a6
BASELINE="$ROOT/verification/deployment/work/production-baseline.yaml"
INITIAL="$ROOT/verification/deployment/work/production-equivalence-20261120T181006Z"
RESUME="$ROOT/verification/deployment/work/production-equivalence-resume-20261120T204105Z"
AEGIS_URL=https://aegis.pl.spotwa.re
YOUTRACK_URL=https://yt.ctrader.com
RUN_ID=$(date -u +%Y%m%dT%H%M%SZ)
OUT="$ROOT/verification/deployment/work/production-equivalence-finalize-$RUN_ID"
PF_PID=
WORKFLOW_HEADER_FILE=
YOUTRACK_HEADER_FILE=

cleanup() {
  if [[ -n "$PF_PID" ]]; then
    kill "$PF_PID" >/dev/null 2>&1 || true
    wait "$PF_PID" >/dev/null 2>&1 || true
  fi
  for file in "$WORKFLOW_HEADER_FILE" "$YOUTRACK_HEADER_FILE"; do
    if [[ -n "$file" ]]; then
      rm -f "$file"
    fi
  done
  unset NATS_PASSWORD WORKFLOW_PASSWORD YOUTRACK_TOKEN
}

trap cleanup EXIT INT TERM
trap 'printf "FAILED line=%s status=%s\n" "$LINENO" "$?"' ZERR

cd "$ROOT"
umask 077
mkdir -m 700 "$OUT"
exec > >(tee "$OUT/run.log") 2>&1

for tool in kubectl docker curl jq nc shasum base64 mktemp cmp; do
  command -v "$tool" >/dev/null
done

[[ -f "$INITIAL/state.json" ]]
[[ -f "$RESUME/link-after-new-episode.json" ]]
shasum -a 256 -c "$INITIAL/evidence-sha256.txt" > "$OUT/initial-checksums.txt"

ALERTNAME=$(jq -r '.alertname' "$INITIAL/state.json")
LINK_KEY=$(jq -r '.link' "$INITIAL/state.json")
TICKET_1=$(jq -r '.ticket' "$INITIAL/state.json")
EPISODE_1=$(jq -r '.first.sequence' "$INITIAL/state.json")
TICKET_2=$(jq -r '.ticket' "$RESUME/link-after-new-episode.json")
EPISODE_2=$(jq -r '.episode' "$RESUME/link-after-new-episode.json")
RECORD_3=$(jq -r '.record' "$RESUME/response-3.json")

jq -e --arg ticket "$TICKET_1" --arg episode "$EPISODE_1" '.state == "closed" and .ticket == $ticket and .episode == $episode' "$RESUME/link-after-workflow.json" >/dev/null
jq -e --arg old "$TICKET_1" --arg ticket "$TICKET_2" --arg episode "$EPISODE_2" '.state == "open" and .ticket == $ticket and .ticket != $old and .episode == $episode' "$RESUME/link-after-new-episode.json" >/dev/null
jq -e --arg link "$LINK_KEY" --arg episode "$EPISODE_2" --arg record "$RECORD_3" '.link == $link and .episode == $episode and .record == $record and .alert == 0' "$RESUME/member-3.json" >/dev/null
jq -e --arg link "$LINK_KEY" '.link == $link and length == 1' "$RESUME/ticket-index-2.json" >/dev/null
jq -e --arg ticket "$TICKET_2" '.idReadable == $ticket and .resolved == null and (.comments | length == 0)' "$RESUME/youtrack-issue-2.json" >/dev/null
jq -s -e --arg link "$LINK_KEY" --arg ticket "$TICKET_2" --arg episode "$EPISODE_2" '([.[] | select(.msg == "alert linked" and .link == $link and .episode == $episode and .opened == true)] | length == 1) and ([.[] | select(.msg == "ticket created" and .link == $link and .episode == $episode and .ticket == $ticket)] | length == 1) and ([.[] | select(.msg == "closure skipped" and .state == "closed")] | length >= 1)' "$RESUME/core-current.jsonl" >/dev/null

WORKFLOW_PASSWORD=$(awk '$1 == "#" && $2 == "youtrack:" {print $3}' "$BASELINE")
[[ -n "$WORKFLOW_PASSWORD" ]]
export YOUTRACK_TOKEN=$(kubectl --context "$CONTEXT" -n "$NAMESPACE" get secret aegis-core-core-env -o jsonpath='{.data.YOUTRACK_TOKEN}' | base64 -D)
[[ -n "$YOUTRACK_TOKEN" ]]
WORKFLOW_HEADER_FILE=$(mktemp /tmp/aegis-workflow-header.XXXXXX)
YOUTRACK_HEADER_FILE=$(mktemp /tmp/aegis-youtrack-header.XXXXXX)
chmod 600 "$WORKFLOW_HEADER_FILE" "$YOUTRACK_HEADER_FILE"
printf 'Authorization: Basic %s\n' "$(printf '%s' "youtrack:$WORKFLOW_PASSWORD" | base64)" > "$WORKFLOW_HEADER_FILE"
printf 'Authorization: Bearer %s\n' "$YOUTRACK_TOKEN" > "$YOUTRACK_HEADER_FILE"

printf 'STEP establish-read-channel\n'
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

read_link() {
  nats_run kv get aegis "$LINK_KEY" --raw > "$OUT/link-current.json" 2>/dev/null
}

collect_logs() {
  kubectl --context "$CONTEXT" -n "$NAMESPACE" logs -l app=core,release=aegis-core > "$OUT/core-current.jsonl"
}

printf 'STEP verify-current-new-episode\n'
read_link
cmp "$OUT/link-current.json" "$RESUME/link-after-new-episode.json"
nats_run kv get aegis "ticket.$TICKET_1" --raw > "$OUT/ticket-index-1.json"
nats_run kv get aegis "ticket.$TICKET_2" --raw > "$OUT/ticket-index-2.json"
jq -e --arg link "$LINK_KEY" '.link == $link and length == 1' "$OUT/ticket-index-1.json" "$OUT/ticket-index-2.json" >/dev/null
curl --silent --show-error --fail-with-body --header "@$YOUTRACK_HEADER_FILE" "$YOUTRACK_URL/api/issues/$TICKET_1?fields=idReadable,resolved,comments(text)" > "$OUT/youtrack-issue-1.json"
curl --silent --show-error --fail-with-body --header "@$YOUTRACK_HEADER_FILE" "$YOUTRACK_URL/api/issues/$TICKET_2?fields=idReadable,resolved,summary,description,comments(text)" > "$OUT/youtrack-issue-2.json"
jq -e --arg ticket "$TICKET_1" '.idReadable == $ticket and .resolved != null and (.comments | length == 1)' "$OUT/youtrack-issue-1.json" >/dev/null
jq -e --arg ticket "$TICKET_2" '.idReadable == $ticket and .resolved == null and (.comments | length == 0)' "$OUT/youtrack-issue-2.json" >/dev/null

printf 'STEP stale-old-ticket-callback\n'
collect_logs
OTHER_BEFORE=$(jq -s '[.[] | select(.msg == "closure skipped" and .state == "other ticket")] | length' "$OUT/core-current.jsonl")
jq -cn --arg issue "$TICKET_1" '{issue:$issue,resolved:true}' > "$OUT/stale-callback.json"
curl --silent --show-error --fail-with-body --header "@$WORKFLOW_HEADER_FILE" --header 'Content-Type: application/json' --data-binary "@$OUT/stale-callback.json" "$AEGIS_URL/v1/youtrack" > "$OUT/stale-callback-response.txt"
[[ ! -s "$OUT/stale-callback-response.txt" ]]
for attempt in {1..90}; do
  collect_logs
  OTHER_AFTER=$(jq -s '[.[] | select(.msg == "closure skipped" and .state == "other ticket")] | length' "$OUT/core-current.jsonl")
  if (( OTHER_AFTER > OTHER_BEFORE )); then
    break
  fi
  sleep 1
done
(( OTHER_AFTER > OTHER_BEFORE ))
read_link
cmp "$OUT/link-current.json" "$RESUME/link-after-new-episode.json"

printf 'STEP verify-final-state\n'
nats_run kv get aegis "ticket.$TICKET_1" --raw > "$OUT/ticket-index-1-final.json"
nats_run kv get aegis "ticket.$TICKET_2" --raw > "$OUT/ticket-index-2-final.json"
cmp "$OUT/ticket-index-1.json" "$OUT/ticket-index-1-final.json"
cmp "$OUT/ticket-index-2.json" "$OUT/ticket-index-2-final.json"
for consumer in linking closure ticket; do
  nats_run consumer info AEGIS "$consumer" --json > "$OUT/nats-consumer-$consumer.json"
  jq -e '.num_pending == 0 and .num_ack_pending == 0 and .num_redelivered == 0' "$OUT/nats-consumer-$consumer.json" >/dev/null
done
collect_logs
jq -s -e --arg link "$LINK_KEY" 'all(.[]; .msg != "message abandoned") and ([.[] | select(.link == $link and .level == "ERROR")] | length == 0)' "$OUT/core-current.jsonl" >/dev/null

jq -n --arg alertname "$ALERTNAME" --arg link "$LINK_KEY" --arg ticket1 "$TICKET_1" --arg episode1 "$EPISODE_1" --arg ticket2 "$TICKET_2" --arg episode2 "$EPISODE_2" --arg record3 "$RECORD_3" '{alertname:$alertname,link:$link,first:{ticket:$ticket1,episode:$episode1,state:"closed"},second:{ticket:$ticket2,episode:$episode2,record:$record3,state:"open"},stale_old_ticket_callback:"ignored"}' > "$OUT/final-state.json"

printf 'STEP finalize\n'
find "$OUT" -type f ! -name evidence-sha256.txt ! -name run.log | sort | xargs shasum -a 256 > "$OUT/evidence-sha256.txt"
chmod -R go-rwx "$OUT"
printf '%s\n' "$OUT" "$ALERTNAME" "$LINK_KEY" "$TICKET_1" "$TICKET_2" "$EPISODE_2"
