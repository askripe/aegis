#!/bin/zsh
set -euo pipefail

ROOT=/Users/akulikov/aegis
CONTEXT=ak8seu51
NAMESPACE=aegis
NATS_IMAGE=natsio/nats-box@sha256:abdc9f9f0120bb8adfbf674eb037d1551db55356eb198b7bd4ffed377f6950a6
BASELINE="$ROOT/verification/deployment/work/production-baseline.yaml"
AEGIS_URL=https://aegis.pl.spotwa.re
YOUTRACK_URL=https://yt.ctrader.com
RUN_ID=$(date -u +%Y%m%dT%H%M%SZ)
OUT="$ROOT/verification/deployment/work/production-equivalence-$RUN_ID"
ALERTNAME="AegisV1ProductionVerify-$RUN_ID"
LINK_HASH=$(printf '%s' "$ALERTNAME" | shasum -a 256 | awk '{print $1}')
LINK_KEY="link.$LINK_HASH"
EXTERNAL_URL="https://aegis.pl.spotwa.re/verification/$RUN_ID"
START_1=$(date -u +%Y-%m-%dT%H:%M:%SZ)
PF_PID=
BASIC_HEADER_FILE=
YOUTRACK_HEADER_FILE=

cleanup() {
  if [[ -n "$PF_PID" ]]; then
    kill "$PF_PID" >/dev/null 2>&1 || true
    wait "$PF_PID" >/dev/null 2>&1 || true
  fi
  if [[ -n "$BASIC_HEADER_FILE" ]]; then
    rm -f "$BASIC_HEADER_FILE"
  fi
  if [[ -n "$YOUTRACK_HEADER_FILE" ]]; then
    rm -f "$YOUTRACK_HEADER_FILE"
  fi
  unset NATS_PASSWORD BASIC_PASSWORD YOUTRACK_TOKEN
}

trap cleanup EXIT INT TERM
trap 'printf "FAILED line=%s status=%s\n" "$LINENO" "$?"' ZERR

cd "$ROOT"
umask 077
mkdir -m 700 "$OUT"
exec > >(tee "$OUT/run.log") 2>&1

for tool in kubectl docker curl jq nc shasum base64 mktemp; do
  command -v "$tool" >/dev/null
done

[[ -f "$BASELINE" ]]
BASIC_PASSWORD=$(awk '$1 == "#" && $2 == "alertmanager:" {print $3}' "$BASELINE")
[[ -n "$BASIC_PASSWORD" ]]
export YOUTRACK_TOKEN=$(kubectl --context "$CONTEXT" -n "$NAMESPACE" get secret aegis-core-core-env -o jsonpath='{.data.YOUTRACK_TOKEN}' | base64 -D)
[[ -n "$YOUTRACK_TOKEN" ]]
BASIC_HEADER_FILE=$(mktemp /tmp/aegis-basic-header.XXXXXX)
YOUTRACK_HEADER_FILE=$(mktemp /tmp/aegis-youtrack-header.XXXXXX)
chmod 600 "$BASIC_HEADER_FILE" "$YOUTRACK_HEADER_FILE"
printf 'Authorization: Basic %s\n' "$(printf '%s' "alertmanager:$BASIC_PASSWORD" | base64)" > "$BASIC_HEADER_FILE"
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

if nats_run kv get aegis "$LINK_KEY" --raw > "$OUT/preexisting-link.txt" 2>/dev/null; then
  printf 'unique link already exists: %s\n' "$LINK_KEY"
  exit 1
fi

send_alert() {
  local started=$1
  local payload_file=$2
  local response_file=$3
  jq -cn --arg name "$ALERTNAME" --arg started "$started" --arg external "$EXTERNAL_URL" '{externalURL:$external,alerts:[{status:"firing",labels:{alertname:$name,instance:"production-verification"},startsAt:$started}]}' > "$payload_file"
  curl --silent --show-error --fail-with-body --header "@$BASIC_HEADER_FILE" --header 'Content-Type: application/json' --data-binary "@$payload_file" "$AEGIS_URL/v1/alertmanager" > "$response_file"
  jq -e '.record | strings | startswith("record.")' "$response_file" >/dev/null
  jq -e '.events | (type == "array" and length == 1 and .[0] > 0)' "$response_file" >/dev/null
}

read_link_until() {
  local expected_ticket=${1:-}
  for attempt in {1..90}; do
    if nats_run kv get aegis "$LINK_KEY" --raw > "$OUT/link-current.json" 2>/dev/null; then
      if [[ -z "$expected_ticket" ]] && jq -e '.state == "open" and (.ticket | strings | length > 0) and (.episode | strings | length > 0)' "$OUT/link-current.json" >/dev/null; then
        return 0
      fi
      if [[ -n "$expected_ticket" ]] && jq -e --arg ticket "$expected_ticket" '.state == "open" and .ticket == $ticket' "$OUT/link-current.json" >/dev/null; then
        return 0
      fi
    fi
    sleep 1
  done
  return 1
}

printf 'STEP first-firing\n'
send_alert "$START_1" "$OUT/payload-1.json" "$OUT/response-1.json"
RECORD_1=$(jq -r '.record' "$OUT/response-1.json")
SEQ_1=$(jq -r '.events[0] | tostring' "$OUT/response-1.json")
read_link_until
TICKET_1=$(jq -r '.ticket' "$OUT/link-current.json")
jq -e --arg episode "$SEQ_1" --arg ticket "$TICKET_1" '.state == "open" and .episode == $episode and .ticket == $ticket' "$OUT/link-current.json" >/dev/null
cp "$OUT/link-current.json" "$OUT/link-after-first.json"

MEMBER_1="member.$LINK_HASH.$SEQ_1.$RECORD_1.0"
nats_run kv get aegis "$MEMBER_1" --raw > "$OUT/member-1.json"
nats_run kv get aegis "ticket.$TICKET_1" --raw > "$OUT/ticket-index-1.json"
nats_run kv get aegis_records "$RECORD_1" --raw > "$OUT/record-1.json"
jq -e --arg link "$LINK_KEY" --arg episode "$SEQ_1" --arg record "$RECORD_1" '.link == $link and .episode == $episode and .record == $record and .alert == 0' "$OUT/member-1.json" >/dev/null
jq -e --arg link "$LINK_KEY" '.link == $link and length == 1' "$OUT/ticket-index-1.json" >/dev/null
jq -e --arg name "$ALERTNAME" '.body.alerts | length == 1 and .[0].status == "firing" and .[0].labels.alertname == $name' "$OUT/record-1.json" >/dev/null

EPISODE_PADDED=$(printf '%08d' "$SEQ_1")
EXPECTED_SUMMARY="test AEGIS-$EPISODE_PADDED $ALERTNAME"
EXPECTED_DESCRIPTION=$(printf '%s\n\nfiring  %s  since %s' "$EXTERNAL_URL" "$ALERTNAME" "$START_1")
for attempt in {1..90}; do
  if curl --silent --show-error --fail-with-body --header "@$YOUTRACK_HEADER_FILE" "$YOUTRACK_URL/api/issues/$TICKET_1?fields=idReadable,summary,description,comments(text)" > "$OUT/youtrack-issue-after-first.json"; then
    if jq -e --arg ticket "$TICKET_1" --arg summary "$EXPECTED_SUMMARY" --arg description "$EXPECTED_DESCRIPTION" '.idReadable == $ticket and .summary == $summary and .description == $description and (.comments | length == 0)' "$OUT/youtrack-issue-after-first.json" >/dev/null; then
      break
    fi
  fi
  sleep 1
done
jq -e --arg ticket "$TICKET_1" --arg summary "$EXPECTED_SUMMARY" --arg description "$EXPECTED_DESCRIPTION" '.idReadable == $ticket and .summary == $summary and .description == $description and (.comments | length == 0)' "$OUT/youtrack-issue-after-first.json" >/dev/null

for attempt in {1..90}; do
  kubectl --context "$CONTEXT" -n "$NAMESPACE" logs -l app=core,release=aegis-core > "$OUT/core-current.jsonl"
  if jq -s -e --arg link "$LINK_KEY" --arg ticket "$TICKET_1" --arg episode "$SEQ_1" '([.[] | select(.msg == "alert linked" and .link == $link and .episode == $episode and .opened == true)] | length == 1) and ([.[] | select(.msg == "ticket created" and .link == $link and .episode == $episode and .ticket == $ticket)] | length == 1)' "$OUT/core-current.jsonl" >/dev/null; then
    break
  fi
  sleep 1
done
jq -s -e --arg link "$LINK_KEY" --arg ticket "$TICKET_1" --arg episode "$SEQ_1" '([.[] | select(.msg == "alert linked" and .link == $link and .episode == $episode and .opened == true)] | length == 1) and ([.[] | select(.msg == "ticket created" and .link == $link and .ticket == $ticket)] | length == 1)' "$OUT/core-current.jsonl" >/dev/null

printf 'STEP repeated-firing\n'
sleep 1
START_2=$(date -u +%Y-%m-%dT%H:%M:%SZ)
send_alert "$START_2" "$OUT/payload-2.json" "$OUT/response-2.json"
RECORD_2=$(jq -r '.record' "$OUT/response-2.json")
SEQ_2=$(jq -r '.events[0] | tostring' "$OUT/response-2.json")
[[ "$RECORD_2" != "$RECORD_1" ]]
[[ "$SEQ_2" != "$SEQ_1" ]]
read_link_until "$TICKET_1"
jq -e --arg episode "$SEQ_1" --arg ticket "$TICKET_1" '.state == "open" and .episode == $episode and .ticket == $ticket' "$OUT/link-current.json" >/dev/null
cp "$OUT/link-current.json" "$OUT/link-after-second.json"

MEMBER_2="member.$LINK_HASH.$SEQ_1.$RECORD_2.0"
nats_run kv get aegis "$MEMBER_2" --raw > "$OUT/member-2.json"
nats_run kv get aegis_records "$RECORD_2" --raw > "$OUT/record-2.json"
jq -e --arg link "$LINK_KEY" --arg episode "$SEQ_1" --arg record "$RECORD_2" '.link == $link and .episode == $episode and .record == $record and .alert == 0' "$OUT/member-2.json" >/dev/null

for attempt in {1..90}; do
  kubectl --context "$CONTEXT" -n "$NAMESPACE" logs -l app=core,release=aegis-core > "$OUT/core-current.jsonl"
  if jq -s -e --arg link "$LINK_KEY" --arg ticket "$TICKET_1" --arg episode "$SEQ_1" '([.[] | select(.msg == "alert linked" and .link == $link and .episode == $episode and .opened == false)] | length == 1) and ([.[] | select(.msg == "comment added" and .link == $link and .episode == $episode and .ticket == $ticket)] | length == 1)' "$OUT/core-current.jsonl" >/dev/null; then
    break
  fi
  sleep 1
done
jq -s -e --arg link "$LINK_KEY" --arg ticket "$TICKET_1" --arg episode "$SEQ_1" '([.[] | select(.msg == "alert linked" and .link == $link and .episode == $episode and .opened == false)] | length == 1) and ([.[] | select(.msg == "ticket created" and .link == $link)] | length == 1) and ([.[] | select(.msg == "comment added" and .link == $link and .ticket == $ticket)] | length == 1) and all(.[]; .level != "ERROR" and .msg != "message abandoned")' "$OUT/core-current.jsonl" >/dev/null

EXPECTED_COMMENT="Alertmanager: firing  $ALERTNAME  since $START_2"
for attempt in {1..90}; do
  if curl --silent --show-error --fail-with-body --header "@$YOUTRACK_HEADER_FILE" "$YOUTRACK_URL/api/issues/$TICKET_1?fields=idReadable,summary,description,comments(text)" > "$OUT/youtrack-issue-after-second.json"; then
    if jq -e --arg comment "$EXPECTED_COMMENT" '.comments | length == 1 and .[0].text == $comment' "$OUT/youtrack-issue-after-second.json" >/dev/null; then
      break
    fi
  fi
  sleep 1
done
jq -e --arg comment "$EXPECTED_COMMENT" '.comments | length == 1 and .[0].text == $comment' "$OUT/youtrack-issue-after-second.json" >/dev/null
curl --silent --show-error --fail-with-body --get --header "@$YOUTRACK_HEADER_FILE" --data-urlencode "query=summary: {$EXPECTED_SUMMARY}" --data-urlencode 'fields=idReadable,summary' "$YOUTRACK_URL/api/issues" > "$OUT/youtrack-summary-search.json"
jq -e --arg ticket "$TICKET_1" --arg summary "$EXPECTED_SUMMARY" '[.[] | select(.summary == $summary)] | length == 1 and .[0].idReadable == $ticket' "$OUT/youtrack-summary-search.json" >/dev/null

printf 'STEP verify-consumers\n'
for consumer in linking closure ticket; do
  nats_run consumer info AEGIS "$consumer" --json > "$OUT/nats-consumer-$consumer.json"
  jq -e '.num_pending == 0 and .num_ack_pending == 0 and .num_redelivered == 0' "$OUT/nats-consumer-$consumer.json" >/dev/null
done

jq -n --arg alertname "$ALERTNAME" --arg link "$LINK_KEY" --arg ticket "$TICKET_1" --arg record1 "$RECORD_1" --arg sequence1 "$SEQ_1" --arg record2 "$RECORD_2" --arg sequence2 "$SEQ_2" --arg start1 "$START_1" --arg start2 "$START_2" '{alertname:$alertname,link:$link,ticket:$ticket,first:{record:$record1,sequence:$sequence1,startsAt:$start1},second:{record:$record2,sequence:$sequence2,startsAt:$start2}}' > "$OUT/state.json"

printf 'STEP finalize\n'
find "$OUT" -type f ! -name evidence-sha256.txt ! -name run.log | sort | xargs shasum -a 256 > "$OUT/evidence-sha256.txt"
chmod -R go-rwx "$OUT"
printf '%s\n' "$OUT" "$ALERTNAME" "$LINK_KEY" "$TICKET_1"
printf 'Resolve issue %s in YouTrack through the installed workflow, then stop.\n' "$TICKET_1"
