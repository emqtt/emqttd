#!/usr/bin/env bash
set -euo pipefail

usage() {
    echo "Usage: $0 CANDIDATE_IMAGE BASELINE_IMAGE SCENARIO CONNECTIONS RUNS NEW_OUTPUT_DIR" >&2
    echo "Scenarios: idle-tcp, idle-tls13, busy-tls13 (paired clients), sparse-echo (adds one probe)" >&2
    echo "Use at least three runs for a gate verdict. The output directory must be new." >&2
    exit 2
}

[[ $# == 6 ]] || usage
candidate=$1 baseline=$2 scenario=$3 connections=$4 runs=$5 out=$6
case "$scenario" in idle-tcp|idle-tls13|sparse-echo|busy-tls13) ;; *) usage ;; esac
[[ $connections =~ ^[1-9][0-9]{0,4}$ && $runs =~ ^[1-9][0-9]?$ ]] || usage
(( connections <= 20000 )) || usage
[[ $scenario != busy-tls13 ]] || (( connections % 2 == 0 )) || usage
for image in "$candidate" "$baseline"; do [[ $image != -* && -n $image ]] || usage; done
here=$(cd "$(dirname "$0")" && pwd)
mkdir -p "$(dirname "$out")"
mkdir "$out"
out=$(cd "$out" && pwd)
generator=emqx/emqx-enterprise:6.0.4
expected=$connections
warm=30
if [[ $scenario == sparse-echo ]]; then
    expected=$((connections + 1))
    warm=105
fi

# Give each broker and generator an equal, disjoint share of the available CPUs.
mapfile -t cpus < <(python3 - <<'PY'
import os
cpus = sorted(os.sched_getaffinity(0))
width = min(8, len(cpus) // 4)
if width:
    for start in range(0, 4 * width, width):
        print(",".join(map(str, cpus[start:start + width])))
PY
)
[[ ${#cpus[@]} == 4 ]] || { echo "Need at least four available CPUs." >&2; exit 1; }
for image in "$candidate" "$baseline" "$generator"; do
    docker image inspect "$image" >/dev/null 2>&1 || docker pull "$image"
done

containers=()
network=
cleanup() {
    if (( ${#containers[@]} )); then docker rm -fv "${containers[@]}" >/dev/null; fi
    if [[ -n $network ]]; then docker network rm "$network" >/dev/null; fi
    containers=()
    network=
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
common=(--ulimit nofile=1048576:1048576)
ready() {
    local id=$1 role=$2
    for ((attempt=0; attempt<150; attempt++)); do
        if [[ $(docker inspect -f '{{.State.Running}}' "$id") != true ]]; then break; fi
        if [[ $role == generator ]]; then
            docker exec "$id" test -f /tmp/clients-ready && return 0
        elif docker exec "$id" emqx ctl status 2>/dev/null | grep 'is started' >/dev/null; then
            return 0
        fi
        sleep 2
    done
    echo "$role failed to become ready" >&2
    docker logs --tail 30 "$id" >&2
    return 1
}
both() {
    local first second rc=0
    "$@" candidate & first=$!
    "$@" baseline & second=$!
    wait "$first" || rc=1
    wait "$second" || rc=1
    return "$rc"
}
wait_broker() { ready "${broker[$1]}" broker; }
wait_clients() { ready "${clients[$1]}" generator; }
observe() {
    local phase=$1 arm=$2
    docker exec "${broker[$arm]}" emqx eval "Phase = $phase, $sampler" | tee "$dir/$arm-$phase.log"
    grep -qx ok "$dir/$arm-$phase.log"
}
sampler=$(cat "$here/mem-per-conn-sample.erl.expr")
client_program=$(cat "$here/mem-per-conn-clients.erl.expr")
runtime=$(cat <<'SH'
export ROOTDIR=/opt/emqx EMU=beam PROGNAME=erl
BINDIR=$(echo /opt/emqx/erts-*/bin)
export BINDIR
exec "$BINDIR/erlexec" -boot_var RELEASE_LIB /opt/emqx/lib -boot /opt/emqx/bin/no_dot_erlang \
    -noshell -pa lib/*/ebin -eval "$1"
SH
)
declare -A broker clients images=([candidate]="$candidate" [baseline]="$baseline")
for ((run=1; run<=runs; run++)); do
    dir="$out/run-$run"
    mkdir "$dir"
    echo "Starting $scenario run $run/$runs with $expected connections per broker"
    network=$(docker network create --internal "mem-per-conn-$(cat /proc/sys/kernel/random/uuid)")
    index=0
    for arm in candidate baseline; do
        # Swap CPU placement between repetitions.
        slot=$(((index + run - 1) % 2))
        options=()
        if [[ $scenario == sparse-echo ]]; then options+=(-e EMQX_MQTT__IDLE_TIMEOUT=15s); fi
        broker[$arm]=$(docker run -d --network "$network" --network-alias "$arm" \
            "${common[@]}" --cpuset-cpus "${cpus[slot]}" -e EXPECTED="$expected" \
            "${options[@]}" "${images[$arm]}")
        containers+=("${broker[$arm]}")
        index=$((index + 1))
    done
    both wait_broker
    sleep 30
    both observe baseline
    index=0
    for arm in candidate baseline; do
        slot=$((2 + (index + run - 1) % 2))
        clients[$arm]=$(docker run -d --network "$network" "${common[@]}" --cpuset-cpus "${cpus[slot]}" \
            -e SCENARIO="$scenario" -e CONNECTIONS="$connections" -e BROKER="$arm" \
            --entrypoint sh "$generator" -c "$runtime" sh "$client_program")
        containers+=("${clients[$arm]}")
        index=$((index + 1))
    done
    both wait_clients
    sleep "$warm"
    both observe steady
    for arm in candidate baseline; do
        [[ $(docker inspect -f '{{.State.Running}}' "${clients[$arm]}") == true ]]
        docker cp "${broker[$arm]}:/tmp/node.csv" "$dir/$arm-node.csv"
        docker cp "${broker[$arm]}:/tmp/process.csv" "$dir/$arm-process.csv"
        gzip "$dir/$arm-process.csv"
        docker inspect -f '{{.Image}} {{.HostConfig.CpusetCpus}}' "${broker[$arm]}" > "$dir/$arm-image.txt"
    done
    cleanup
done
python3 "$here/mem-per-conn.py" "$out" "$scenario" "$expected" "$candidate" "$baseline"
