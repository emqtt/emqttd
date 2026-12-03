#!/usr/bin/env bash

## If EMQX_CT_SUITES or SUITES is provided, it prints the variable.
## Otherwise this script tries to find all test/*_SUITE.erl files of then given app,
## file names are separated by comma for rebar3 ct's `--suite` option

## If SUITEGROUP is set as M_N, it prints group M of N groups.
## scripts/ct_groups.py selects configured CI groups. Other group counts
## deal suites round-robin in sorted order.
## SUITEGROUP default value is 1_1

set -euo pipefail

# ensure dir
cd -P -- "$(dirname -- "$0")/.."

RELATIVE_OUTPUT=0
if [[ "${1:-}" == "--relative" ]]; then
    RELATIVE_OUTPUT=1
    shift
fi

DIR="$1"

complete_path() {
    local filename="$1"
    local base_dir="$DIR/test"

    if [[ "$RELATIVE_OUTPUT" == "1" ]]; then
        base_dir="test"
    fi

    # Check if path prefix is present
    if [[ "$filename" != */* ]]; then
        filename="$base_dir/$filename"
    fi

    # Check if suffix is present
    if [[ "$filename" != *.erl ]]; then
        filename="$filename.erl"
    fi

    if [[ "$RELATIVE_OUTPUT" == "1" ]]; then
        filename="${filename#"${DIR}"/}"
        filename="${filename#./"${DIR}"/}"
        filename="${filename#./}"
    fi

    echo "$filename"
}
## EMQX_CT_SUITES or SUITES is useful in ad-hoc runs
EMQX_CT_SUITES="${EMQX_CT_SUITES:-${SUITES:-}}"
if [ -n "${EMQX_CT_SUITES:-}" ]; then
    OUTPUT=""
    IFS=',' read -ra FILE_ARRAY <<< "$EMQX_CT_SUITES"
    for file in "${FILE_ARRAY[@]}"; do
        path=$(complete_path "$file")
        check_path="$path"
        if [[ "$RELATIVE_OUTPUT" == "1" ]]; then
            check_path="$DIR/$path"
        fi
        if [ ! -f "$check_path" ]; then
            echo ''
            echo "ERROR: '$check_path' is not a file. Ignored!" >&2
            exit 1
        fi
        if [ -z "$OUTPUT" ]; then
            OUTPUT="$path"
        else
            OUTPUT="$OUTPUT,$path"
        fi
    done
    echo "${OUTPUT}"
    exit 0
fi

TESTDIR="$DIR/test"
INTEGRATION_TESTDIR="$DIR/integration_test"
# Get the output of the find command
FILES=()
if [[ -d "${TESTDIR}" ]]; then
  IFS=$'\n' read -r -d '' -a FILES < <(find "${TESTDIR}" -name "*_SUITE.erl" 2>/dev/null | LC_ALL=C sort && printf '\0')
fi
FILES_INTEGRATION=()
if [[ -d "${INTEGRATION_TESTDIR}" ]]; then
  IFS=$'\n' read -r -d '' -a FILES_INTEGRATION < <(find "${INTEGRATION_TESTDIR}" -name "*_SUITE.erl" 2>/dev/null | LC_ALL=C sort && printf '\0')
fi
FILES+=("${FILES_INTEGRATION[@]}")

SUITEGROUP_RAW="${SUITEGROUP:-1_1}"
SUITEGROUP="$(echo "$SUITEGROUP_RAW" | cut -d '_' -f1)"
SUITEGROUP_COUNT="$(echo "$SUITEGROUP_RAW" | cut -d '_' -f2)"

if (( SUITEGROUP > SUITEGROUP_COUNT )); then
    echo "Error: SUITEGROUP in the format of M_N, M must be not greater than M"
    exit 1
fi

GROUP_FILES="$(python3 scripts/ct_groups.py "$DIR" "$SUITEGROUP_RAW" "${FILES[@]}")"
sep=''
while IFS= read -r path; do
    [ -n "$path" ] || continue
    if [[ "$RELATIVE_OUTPUT" == "1" ]]; then
        path="${path#"${DIR}"/}"
        path="${path#./}"
    fi
    echo -n "${sep}${path}"
    sep=','
done <<< "$GROUP_FILES"
echo
