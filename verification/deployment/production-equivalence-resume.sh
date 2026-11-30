#!/bin/zsh
set -euo pipefail

ROOT=/Users/akulikov/aegis
CONTEXT=ak8seu51
NAMESPACE=aegis
NATS_IMAGE=natsio/nats-box@sha256:abdc9f9f0120bb8adfbf674eb037d1551db55356eb198b7bd4ffed377f6950a6
BASELINE="$ROOT/verification/deployment/work/production-baseline.yaml"
SOURCE="$ROOT/verification/deployment/work/production-equivalence-20261120T181006Z"
AEGIS_URL=https://aegis.pl.spotwa.re
YOUTRACK_URL=https://yt.ctrader.com
RUN_ID=$(date -u +%Y%m%dT%H%M%SZ)
OUT="$ROOT/verification/deployment/work/production-equivalence-resume-$RUN_ID"
PF_PID=
ALERTMANAGER_HEADER_FILE=
WORKFLOW_HEADER_FILE=
YOUTRACK_HEADER_FILE=

cleanup() {
  if [[ -n "$PF_PID" ]]; then
    kill "$PF_PID" >/dev/null 2>&1 || true
    wait "$PF_PID" >/dev/null 2>&1 || true
  fi
  for file in "$ALERTMANAGER_HEADER_FILE" "$WORKFLOW_HEADER_FILE" "$YOUTRACK_HEADER_FILE"; do
    if [[ -n "$file" ]]; then
      rm -f "$file"
    fi
  done
  unset NATS_PASSWORD ALERTMANAGER_PASSWORD WORKFLOW_PASSWORD YOUTRACK_TOKEN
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

[[ -f "$BASELINE" ]]
[[ -f "$SOURCE/state.json" ]]
shasum -a 256 -c "$SOURCE/evidence-sha256.txt" > "$OUT/source-checksums.txt"

ALERTNAME=$(jq -r '.alertname' "$SOURCE/state.json")
LINK_KEY=$(jq -r '.link' "$SOURCE/state.json")
TICKET_1=$(jq -r '.ticket' "$SOURCE/state.json")
EPISODE_1=$(jq -r '.first.sequence' "$SOURCE/state.json")
EXTERNAL_URL=$(jq -r '.externalURL' "$SOURCE/payload-1.json")
ALERTMANAGER_PASSWORD=$(awk '$1 == "#" && $2 == "alertmanager:" {print $3}' "$BASELINE")
WORKFLOW_PASSWORD=$(awk '$1 == "#" && $2 == "youtrack:" {print $3}' "$BASELINE")
[[ -n "$ALERTMANAGER_PASSWORD" ]]
[[ -n "$WORKFLOW_PASSWORD" ]]
export YOUTRACK_TOKEN=$(kubectl --context "$CONTEXT" -n "$NAMESPACE" get secret aegis-core-core-env -o jsonpath='{.data.YOUTRACK_TOKEN}' | base64 -D)
[[ -n "$YOUTRACK_TOKEN" ]]

ALERTMANAGER_HEADER_FILE=$(mktemp /tmp/aegis-alertmanager-header.XXXXXX)
WORKFLOW_HEADER_FILE=$(mktemp /tmp/aegis-workflow-header.XXXXXX)
YOUTRACK_HEADER_FILE=$(mktemp /tmp/aegis-youtrack-header.XXXXXX)
chmod 600 "$ALERTMANAGER_HEADER_FILE" "$WORKFLOW_HEADER_FILE" "$YOUTRACK_HEADER_FILE"
printf 'Authorization: Basic %s\n' "$(printf '%s' "alertmanager:$ALERTMANAGER_PASSWORD" | base64)" > "$ALERTMANAGER_HEADER_FILE"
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

send_callback() {
  local response_file=$1
  curl --silent --show-error --fail-with-body --header "@$WORKFLOW_HEADER_FILE" --header 'Content-Type: application/json' --data-binary "@$OUT/callback-old-ticket.json" "$AEGIS_URL/v1/youtrack" > "$response_file"
  [[ ! -s "$response_file" ]]
}

printf 'STEP verify-workflow-closure\n'
for attempt in {1..180}; do
  curl --silent --show-error --fail-with-body --header "@$YOUTRACK_HEADER_FILE" "$YOUTRACK_URL/api/issues/$TICKET_1?fields=idReadable,resolved,summary,comments(text)" > "$OUT/youtrack-issue-1-resolved.json"
  read_link
  if jq -e '.resolved != null' "$OUT/youtrack-issue-1-resolved.json" >/dev/null && jq -e --arg ticket "$TICKET_1" --arg episode "$EPISODE_1" '.state == "closed" and .ticket == $ticket and .episode == $episode' "$OUT/link-current.json" >/dev/null; then
    break
  fi
  sleep 1
done
jq -e --arg ticket "$TICKET_1" '.idReadable == $ticket and .resolved != null and (.comments | length == 1)' "$OUT/youtrack-issue-1-resolved.json" >/dev/null
jq -e --arg ticket "$TICKET_1" --arg episode "$EPISODE_1" '.state == "closed" and .ticket == $ticket and .episode == $episode' "$OUT/link-current.json" >/dev/null
cp "$OUT/link-current.json" "$OUT/link-after-workflow.json"
nats_run kv get aegis "ticket.$TICKET_1" --raw > "$OUT/ticket-index-1.json"
jq -e --arg link "$LINK_KEY" '.link == $link and length == 1' "$OUT/ticket-index-1.json" >/dev/null
collect_logs
jq -s --arg link "$LINK_KEY" --arg ticket "$TICKET_1" --arg episode "$EPISODE_1" '{first_available:(map(.time) | min),last_available:(map(.time) | max),matching_link_closed:([.[] | select(.msg == "link closed" and .link == $link and .ticket == $ticket and .episode == $episode)] | length)}' "$OUT/core-current.jsonl" > "$OUT/workflow-log-window.json"

printf 'STEP duplicate-closed-callback\n'
jq -cn --arg issue "$TICKET_1" '{issue:$issue,resolved:true}' > "$OUT/callback-old-ticket.json"
CLOSED_BEFORE=$(jq -s '[.[] | select(.msg == "closure skipped" and .state == "closed")] | length' "$OUT/core-current.jsonl")
send_callback "$OUT/duplicate-closed-response.txt"
for attempt in {1..90}; do
  collect_logs
  CLOSED_AFTER=$(jq -s '[.[] | select(.msg == "closure skipped" and .state == "closed")] | length' "$OUT/core-current.jsonl")
  if (( CLOSED_AFTER > CLOSED_BEFORE )); then
    break
  fi
  sleep 1
done
(( CLOSED_AFTER > CLOSED_BEFORE ))
read_link
cmp "$OUT/link-current.json" "$OUT/link-after-workflow.json"

printf 'STEP new-episode\n'
START_3=$(date -u +%Y-%m-%dT%H:%M:%SZ)
jq -cn --arg name "$ALERTNAME" --arg started "$START_3" --arg external "$EXTERNAL_URL" '{externalURL:$external,alerts:[{status:"firing",labels:{alertname:$name,instance:"production-verification"},startsAt:$started}]}' > "$OUT/payload-3.json"
curl --silent --show-error --fail-with-body --header "@$ALERTMANAGER_HEADER_FILE" --header 'Content-Type: application/json' --data-binary "@$OUT/payload-3.json" "$AEGIS_URL/v1/alertmanager" > "$OUT/response-3.json"
jq -e '.record | strings | startswith("record.")' "$OUT/response-3.json" >/dev/null
jq -e '.events | (type == "array" and length == 1 and .[0] > 0)' "$OUT/response-3.json" >/dev/null
RECORD_3=$(jq -r '.record' "$OUT/response-3.json")
SEQ_3=$(jq -r '.events[0] | tostring' "$OUT/response-3.json")
[[ "$SEQ_3" != "$EPISODE_1" ]]

for attempt in {1..90}; do
  read_link
  if jq -e --arg old "$TICKET_1" --arg episode "$SEQ_3" '.state == "open" and .episode == $episode and (.ticket | strings | length > 0) and .ticket != $old' "$OUT/link-current.json" >/dev/null; then
    break
  fi
  sleep 1
done
TICKET_2=$(jq -r '.ticket' "$OUT/link-current.json")
jq -e --arg old "$TICKET_1" --arg ticket "$TICKET_2" --arg episode "$SEQ_3" '.state == "open" and .episode == $episode and .ticket == $ticket and .ticket != $old' "$OUT/link-current.json" >/dev/null
cp "$OUT/link-current.json" "$OUT/link-after-new-episode.json"

MEMBER_3="member.${LINK_KEY#link.}.$SEQ_3.$RECORD_3.0"
nats_run kv get aegis "$MEMBER_3" --raw > "$OUT/member-3.json"
nats_run kv get aegis "ticket.$TICKET_2" --raw > "$OUT/ticket-index-2.json"
nats_run kv get aegis_records "$RECORD_3" --raw > "$OUT/record-3.json"
jq -e --arg link "$LINK_KEY" --arg episode "$SEQ_3" --arg record "$RECORD_3" '.link == $link and .episode == $episode and .record == $record and .alert == 0' "$OUT/member-3.json" >/dev/null
jq -e --arg link "$LINK_KEY" '.link == $link and length == 1' "$OUT/ticket-index-2.json" >/dev/null
jq -e --arg name "$ALERTNAME" '.body.alerts | length == 1 and .[0].status == "firing" and .[0].labels.alertname == $name' "$OUT/record-3.json" >/dev/null

EPISODE_PADDED=$(printf '%08d' "$SEQ_3")
EXPECTED_SUMMARY="test AEGIS-$EPISODE_PADDED $ALERTNAME"
EXPECTED_DESCRIPTION=$(printf '%s\n\nfiring  %s  since %s' "$EXTERNAL_URL" "$ALERTNAME" "$START_3")
for attempt in {1..90}; do
  if curl --silent --show-error --fail-with-body --header "@$YOUTRACK_HEADER_FILE" "$YOUTRACK_URL/api/issues/$TICKET_2?fields=idReadable,resolved,summary,description,comments(text)" > "$OUT/youtrack-issue-2.json"; then
    if jq -e --arg ticket "$TICKET_2" --arg summary "$EXPECTED_SUMMARY" --arg description "$EXPECTED_DESCRIPTION" '.idReadable == $ticket and .resolved == null and .summary == $summary and .description == $description and (.comments | length == 0)' "$OUT/youtrack-issue-2.json" >/dev/null; then
      break
    fi
  fi
  sleep 1
done
jq -e --arg ticket "$TICKET_2" --arg summary "$EXPECTED_SUMMARY" --arg description "$EXPECTED_DESCRIPTION" '.idReadable == $ticket and .resolved == null and .summary == $summary and .description == $description and (.comments | length == 0)' "$OUT/youtrack-issue-2.json" >/dev/null
curl --silent --show-error --fail-with-body --get --header "@$YOUTRACK_HEADER_FILE" --data-urlencode "query=summary: {$EXPECTED_SUMMARY}" --data-urlencode 'fields=idReadable,summary' "$YOUTRACK_URL/api/issues" > "$OUT/youtrack-summary-search-2.json"
jq -e --arg ticket "$TICKET_2" --arg summary "$EXPECTED_SUMMARY" '[.[] | select(.summary == $summary)] | length == 1 and .[0].idReadable == $ticket' "$OUT/youtrack-summary-search-2.json" >/dev/null

collect_logs
jq -s -e --arg link "$LINK_KEY" --arg ticket "$TICKET_2" --arg episode "$SEQ_3" '([.[] | select(.msg == "alert linked" and .link == $link and .episode == $episode and .opened == true)] | length == 1) and ([.[] | select(.msg == "ticket created" and .link == $link and .episode == $episode and .ticket == $ticket)] | length == 1)' "$OUT/core-current.jsonl" >/dev/null

printf 'STEP stale-old-ticket-callback\n'
OTHER_BEFORE=$(jq -s '[.[] | select(.msg == "closure skipped" and .state == "other ticket")] | length' "$OUT/core-current.jsonl")
send_callback "$OUT/stale-old-ticket-response.txt"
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
cmp "$OUT/link-current.json" "$OUT/link-after-new-episode.json"

printf 'STEP verify-final-state\n'
nats_run kv get aegis "ticket.$TICKET_1" --raw > "$OUT/ticket-index-1-final.json"
cmp "$OUT/ticket-index-1.json" "$OUT/ticket-index-1-final.json"
for consumer in linking closure ticket; do
  nats_run consumer info AEGIS "$consumer" --json > "$OUT/nats-consumer-$consumer.json"
  jq -e '.num_pending == 0 and .num_ack_pending == 0 and .num_redelivered == 0' "$OUT/nats-consumer-$consumer.json" >/dev/null
done
collect_logs
jq -s -e --arg link "$LINK_KEY" 'all(.[]; .msg != "message abandoned") and ([.[] | select(.link == $link and .level == "ERROR")] | length == 0)' "$OUT/core-current.jsonl" >/dev/null

jq -n --arg alertname "$ALERTNAME" --arg link "$LINK_KEY" --arg ticket1 "$TICKET_1" --arg episode1 "$EPISODE_1" --arg ticket2 "$TICKET_2" --arg episode2 "$SEQ_3" --arg record3 "$RECORD_3" --arg start3 "$START_3" '{alertname:$alertname,link:$link,first:{ticket:$ticket1,episode:$episode1,state:"closed"},second:{ticket:$ticket2,episode:$episode2,record:$record3,startsAt:$start3,state:"open"}}' > "$OUT/final-state.json"

printf 'STEP finalize\n'
find "$OUT" -type f ! -name evidence-sha256.txt ! -name run.log | sort | xargs shasum -a 256 > "$OUT/evidence-sha256.txt"
chmod -R go-rwx "$OUT"
printf '%s\n' "$OUT" "$ALERTNAME" "$LINK_KEY" "$TICKET_1" "$TICKET_2" "$SEQ_3"
