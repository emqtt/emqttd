#!/usr/bin/env python3
"""Share CT job counts and suite placement between the matrix and selector."""

import argparse
import os
from pathlib import Path
from typing import Dict, List, NamedTuple, Tuple


class SuiteGroups(NamedTuple):
    count: int
    isolated: Tuple[str, ...] = ()
    spread: Tuple[str, ...] = ()


APP_GROUPS: Dict[str, SuiteGroups] = {
    "apps/emqx": SuiteGroups(9, isolated=(
        "test/emqx_persistent_session_SUITE.erl",
        "test/emqx_persistent_session_ds_SUITE.erl",
    )),
    "apps/emqx_management": SuiteGroups(4, spread=(
        "test/emqx_mgmt_data_backup_SUITE.erl",
        "test/emqx_mgmt_api_data_backup_SUITE.erl",
        "test/emqx_mgmt_api_data_backup_authz_SUITE.erl",
        "test/emqx_mgmt_api_data_backup_ns_SUITE.erl",
    )),
    "plugins/emqx_backup_sync": SuiteGroups(2),
}


def suite_group_count(app: str) -> int:
    return APP_GROUPS.get(app, SuiteGroups(1)).count


def group_suites(app: str, suites: List[str], count: int) -> List[List[str]]:
    if count < 1:
        raise ValueError("suite group count must be positive")
    groups: List[List[str]] = [[] for _ in range(count)]
    policy = APP_GROUPS.get(app)
    # Other counts, including an unsharded local run, use ordinary round-robin.
    if policy is None or policy.count != count:
        for i, suite in enumerate(suites):
            groups[i % count].append(suite)
        return groups

    anchors = policy.isolated or policy.spread
    missing = [suite for suite in anchors if suite not in suites]
    if missing:
        raise ValueError(f"missing configured CT suites for {app}: {', '.join(missing)}")
    for i, suite in enumerate(anchors):
        groups[i].append(suite)
    remaining = groups[len(policy.isolated):]
    for i, suite in enumerate(suite for suite in suites if suite not in anchors):
        remaining[i % len(remaining)].append(suite)
    return groups


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("app")
    parser.add_argument("group", help="M_N: group M of N groups")
    parser.add_argument("suites", nargs="*")
    args = parser.parse_args()
    try:
        group, count = (int(value) for value in args.group.split("_"))
        if not 1 <= group <= count:
            raise ValueError("suite group must satisfy 1 <= M <= N")
        root = Path(__file__).resolve().parent.parent
        app_path = Path(os.path.abspath(args.app))
        try:
            app = app_path.resolve().relative_to(root).as_posix()
        except ValueError:
            app = str(app_path)
        relative = [Path(os.path.abspath(suite)).relative_to(app_path).as_posix() for suite in args.suites]
        original = dict(zip(relative, args.suites))
        if len(original) != len(relative):
            raise ValueError("duplicate CT suite paths")
        selected = group_suites(app, relative, count)[group - 1]
    except ValueError as error:
        parser.error(str(error))
    for suite in selected:
        print(original[suite])


if __name__ == "__main__":
    main()
