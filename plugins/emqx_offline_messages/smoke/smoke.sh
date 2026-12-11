#!/usr/bin/env bash
## Smoke test of the offline messages plugin on an EMQX release built from this tree.
##
## Usage: smoke.sh [-k] <mysql|postgresql|redis>
##        smoke.sh -c          (remove the containers)
##
## Before running, build the release and the plugin package in the emqx-builder image named by
## env.sh:
##   make emqx-enterprise
##   make plugin-emqx_offline_messages
##
## The release runs in the same image, because that image has the libraries the release was built
## against.
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "$0")/../../.." && pwd)"
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
PLUGIN_APP="emqx_offline_messages"
PLUGIN_VSN="$(tr -d '[:space:]' < "$ROOT_DIR/plugins/$PLUGIN_APP/VERSION")"
PLUGIN="$PLUGIN_APP-$PLUGIN_VSN"
PLUGIN_TAR="$ROOT_DIR/_build/plugins/$PLUGIN.tar.gz"
EMQX_REL_DIR="${EMQX_REL_DIR:-$ROOT_DIR/_build/emqx-enterprise/rel/emqx}"
EMQX_API_PORT="${EMQX_API_PORT:-58083}"
EMQX_MQTT_PORT="${EMQX_MQTT_PORT:-5883}"
BASE_URL="http://127.0.0.1:$EMQX_API_PORT"
TOPIC="offline/smoke"
KEEP=false
BACKEND=""

IFS=: read -r API_KEY API_SECRET < "$SCRIPT_DIR/bootstrap-api-keys.txt"

while [[ $# -gt 0 ]]; do
    case "$1" in
        -c)
            cd "$SCRIPT_DIR"
            docker compose down -v --remove-orphans 2>/dev/null || true
            exit 0
            ;;
        -k)
            KEEP=true
            shift
            ;;
        mysql|postgresql|redis)
            BACKEND="$1"
            shift
            ;;
        *)
            echo "Unknown argument: $1" >&2
            exit 1
            ;;
    esac
done

if [[ -z "$BACKEND" ]]; then
    echo "Usage: $0 [-k] <mysql|postgresql|redis>" >&2
    exit 1
fi

log() {
    echo "[$BACKEND] $*"
}

fail() {
    echo "[$BACKEND] FAIL: $*" >&2
    exit 1
}

[[ -f "$PLUGIN_TAR" ]] || fail "plugin tarball not found: $PLUGIN_TAR"
[[ -x "$EMQX_REL_DIR/bin/emqx" ]] || fail "EMQX release not found: $EMQX_REL_DIR"

# shellcheck disable=SC1091
source "$ROOT_DIR/env.sh"
export EMQX_RUN_IMAGE="${EMQX_RUN_IMAGE:-$EMQX_BUILDER}"
export EMQX_REL_DIR PLUGIN

cleanup() {
    if [[ "$KEEP" == "true" ]]; then
        log "containers kept running (-k). Clean up with: $0 -c"
        return
    fi
    cd "$SCRIPT_DIR"
    docker compose down -v --remove-orphans 2>/dev/null || true
}
trap cleanup EXIT

wait_for() {
    local what="$1"
    shift
    local attempts=90
    while ((attempts > 0)); do
        if "$@" >/dev/null 2>&1; then
            return 0
        fi
        sleep 1
        ((attempts--))
    done
    fail "$what did not become ready"
}

api() {
    curl -sS -f -u "$API_KEY:$API_SECRET" -H 'content-type: application/json' "$@"
}

## Print the payloads that one subscriber receives on a topic, one per line.
subscribe_capture() {
    local topic="$1"
    local timeout_s="$2"
    local outfile="$3"
    timeout "$timeout_s" mqttx sub -h 127.0.0.1 -p "$EMQX_MQTT_PORT" -V 5 -q 1 \
        -t "$topic" --output-mode clean 2>&1 | grep -oE 'seq-[0-9]+' >"$outfile" || true
}

publish() {
    local topic="$1"
    local payload="$2"
    local out
    out="$(mqttx pub -h 127.0.0.1 -p "$EMQX_MQTT_PORT" -V 5 -q 1 -t "$topic" -m "$payload" 2>&1)"
    if grep -q "Error" <<<"$out"; then
        fail "publish to $topic: $out"
    fi
}

backend_ready() {
    case "$BACKEND" in
        mysql) docker compose exec -T mysql mysqladmin ping -h 127.0.0.1 -u emqx -ppublic --silent ;;
        postgresql) docker compose exec -T postgresql pg_isready -U emqx -d emqx ;;
        redis) docker compose exec -T redis redis-cli -a public PING ;;
    esac
}

## The backend fields that differ from the plugin defaults.
backend_config() {
    case "$BACKEND" in
        mysql) echo '{"host": "mysql", "port": 3306, "username": "emqx", "password": "public", "database": "emqx", "init_default_schema": true}' ;;
        postgresql) echo '{"host": "postgresql", "port": 5432, "username": "emqx", "password": "public", "database": "emqx", "init_default_schema": true}' ;;
        redis) echo '{"servers": "redis:6379", "redis_type": "single", "password": "public"}' ;;
    esac
}

log "starting EMQX and $BACKEND"
cd "$SCRIPT_DIR"
docker compose down -v --remove-orphans 2>/dev/null || true
docker compose up -d emqx "$BACKEND"
wait_for "$BACKEND" backend_ready
wait_for "EMQX API" curl -sS -f "$BASE_URL/api/v5/status"
wait_for "plugin config" api "$BASE_URL/api/v5/plugins/$PLUGIN/config"

log "enabling the $BACKEND backend for $TOPIC"
CONFIG="$(api "$BASE_URL/api/v5/plugins/$PLUGIN/config" |
    jq --arg b "$BACKEND" --argjson c "$(backend_config)" \
        '.[$b] += $c | .[$b].enable = true | .[$b].topics = ["offline/#"]')"
api -X PUT "$BASE_URL/api/v5/plugins/$PLUGIN/config" --data "$CONFIG" >/dev/null ||
    fail "config update was rejected"
sleep 3

log "publishing three messages before anyone subscribes"
for seq in 1 2 3; do
    publish "$TOPIC" "seq-$seq"
done

log "subscribing two clients, then publishing one more message"
OUT_A="$(mktemp)"
OUT_B="$(mktemp)"
subscribe_capture "$TOPIC" 8 "$OUT_A" &
PID_A=$!
subscribe_capture "$TOPIC" 8 "$OUT_B" &
PID_B=$!
sleep 3
publish "$TOPIC" "seq-4"
wait "$PID_A" "$PID_B"

EXPECTED="$(printf 'seq-%s\n' 1 2 3 4)"
for out in "$OUT_A" "$OUT_B"; do
    GOT="$(cat "$out")"
    [[ "$GOT" == "$EXPECTED" ]] || fail "expected stored then live messages in order, got: $(tr '\n' ' ' <"$out")"
done
rm -f "$OUT_A" "$OUT_B"

log "checking that a topic outside the filters is not stored"
publish "other/topic" "seq-5"
OUT_C="$(mktemp)"
subscribe_capture "other/topic" 4 "$OUT_C"
[[ ! -s "$OUT_C" ]] || fail "message on other/topic was replayed"
rm -f "$OUT_C"

log "PASS"
