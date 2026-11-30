#!/bin/zsh
set -euo pipefail

ROOT=/Users/akulikov/aegis
SOURCE=aegis-local:v0.5.1
REPOSITORY=registry.nexus.dev.pl.spotwa.re/registry/base/aegis
TARGET=$REPOSITORY:v0.5.1
EXPECTED=sha256:c755ce589f9269343ef21e37f4e846cd9d708e2d5160a8495b174f144c1c5126
DOCKER_CONFIG=/Users/akulikov/cbridge.alerts/aegis/tasks/s26/registry-auth
RUN_ID=$(date -u +%Y%m%dT%H%M%SZ)
OUT="$ROOT/verification/deployment/work/publication-$RUN_ID"

export DOCKER_CONFIG
cd "$ROOT"
umask 077
mkdir -m 700 "$OUT"

for tool in docker jq shasum; do
  command -v "$tool" >/dev/null
done

LOCAL_ID=$(docker image inspect "$SOURCE" --format '{{.Id}}')
LOCAL_DIGEST=$(docker image inspect "$SOURCE" --format '{{index .RepoDigests 0}}' | sed 's/^.*@//')
LOCAL_PLATFORM=$(docker image inspect "$SOURCE" --format '{{.Os}}/{{.Architecture}}')
LOCAL_ENTRYPOINT=$(docker image inspect "$SOURCE" --format '{{json .Config.Entrypoint}}')
LOCAL_USER=$(docker image inspect "$SOURCE" --format '{{.Config.User}}')

[[ "$LOCAL_ID" == "$EXPECTED" ]]
[[ "$LOCAL_DIGEST" == "$EXPECTED" ]]
[[ "$LOCAL_PLATFORM" == linux/amd64 ]]
[[ "$LOCAL_ENTRYPOINT" == '["aegis"]' ]]
[[ "$LOCAL_USER" == 10001 ]]

printf '%s\n' "$SOURCE" "$LOCAL_ID" "$LOCAL_DIGEST" "$LOCAL_PLATFORM" "$LOCAL_ENTRYPOINT" "$LOCAL_USER" > "$OUT/local-image.txt"

if docker manifest inspect "$TARGET" > "$OUT/preexisting-manifest.json" 2> "$OUT/preexisting-error.txt"; then
  docker pull --platform linux/amd64 "$TARGET" 2>&1 | tee "$OUT/registry-pull.log"
  REMOTE_DIGEST=$(awk '$1 == "Digest:" {print $2; exit}' "$OUT/registry-pull.log")
else
  docker tag "$SOURCE" "$TARGET"
  docker push "$TARGET" | tee "$OUT/push.log"
  REMOTE_DIGEST=$(awk '{for (i = 1; i < NF; i++) if ($i == "digest:") {print $(i + 1); exit}}' "$OUT/push.log")
fi

[[ "$REMOTE_DIGEST" == "$EXPECTED" ]]

docker manifest inspect "$REPOSITORY@$REMOTE_DIGEST" > "$OUT/registry-manifest.json"
jq -e 'if has("manifests") then any(.manifests[]; .platform.os == "linux" and .platform.architecture == "amd64") else true end' "$OUT/registry-manifest.json" >/dev/null

find "$OUT" -type f ! -name evidence-sha256.txt | sort | xargs shasum -a 256 > "$OUT/evidence-sha256.txt"
chmod -R go-rwx "$OUT"
printf '%s\n' "$OUT" "$REMOTE_DIGEST"
