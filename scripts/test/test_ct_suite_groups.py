"""Check CI matrix sizes and suite coverage through the public selector."""

import importlib.util
import os
from pathlib import Path
import shutil
import subprocess
from types import SimpleNamespace

import pytest


SCRIPTS = Path(__file__).resolve().parents[1]
CORE = (
    "test/emqx_persistent_session_SUITE.erl",
    "test/emqx_persistent_session_ds_SUITE.erl",
)
BACKUPS = (
    "test/emqx_mgmt_data_backup_SUITE.erl",
    "test/emqx_mgmt_api_data_backup_SUITE.erl",
    "test/emqx_mgmt_api_data_backup_authz_SUITE.erl",
    "test/emqx_mgmt_api_data_backup_ns_SUITE.erl",
)


@pytest.fixture
def project(tmp_path):
    root = tmp_path / "project with spaces"
    scripts = root / "scripts"
    scripts.mkdir(parents=True)
    shutil.copy(SCRIPTS / "find-suites.sh", scripts)
    policy = SCRIPTS / "ct_groups.py"
    if policy.exists():
        shutil.copy(policy, scripts)
    for app, anchors in (("apps/emqx", CORE), ("apps/emqx_management", BACKUPS)):
        files = list(anchors) + [f"test/emqx_fixture_{i:02d}_SUITE.erl" for i in range(17)]
        files += ["integration_test/emqx_fixture_integration_SUITE.erl"]
        if app == "apps/emqx_management":
            files.append("test/emqx_mgmt_api_data_backup_a_SUITE.erl")
        for name in files:
            path = root / app / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.touch()
    return root


def select(root, app, group, relative=False, overrides=None, check=True):
    env = dict(os.environ)
    for key in ("SUITES", "EMQX_CT_SUITES", "SUITEGROUP"):
        env.pop(key, None)
    env["SUITEGROUP"] = group
    env.update(overrides or {})
    command = [str(root / "scripts/find-suites.sh")]
    if relative:
        command.append("--relative")
    result = subprocess.run(command + [app], cwd=root, env=env, text=True, capture_output=True)
    if check:
        assert result.returncode == 0, result.stderr
        return result.stdout.strip().split(",") if result.stdout.strip() else []
    return result


def partition(root, app, count):
    return [select(root, app, f"{i}_{count}") for i in range(1, count + 1)]


def assert_coverage(root, app, groups):
    expected = {p.relative_to(root).as_posix() for p in (root / app).rglob("*_SUITE.erl")}
    found = [path for group in groups for path in group]
    assert len(found) == len(set(found)), "a suite was assigned more than once"
    assert set(found) == expected, "a suite was lost or added"


def test_core_dedicated_suites(project):
    groups = partition(project, "apps/emqx", 9)
    assert groups[:2] == [[f"apps/emqx/{name}"] for name in CORE]
    assert all(groups[2:])
    assert_coverage(project, "apps/emqx", groups)


def test_management_spreads_backups(project):
    groups = partition(project, "apps/emqx_management", 4)
    anchors = {f"apps/emqx_management/{name}" for name in BACKUPS}
    for group, anchor in zip(groups, BACKUPS):
        assert set(group) & anchors == {f"apps/emqx_management/{anchor}"}
    assert_coverage(project, "apps/emqx_management", groups)


@pytest.mark.parametrize("count", [1, 2, 9, 11])
def test_core_coverage_for_ad_hoc_counts(project, count):
    assert_coverage(project, "apps/emqx", partition(project, "apps/emqx", count))


@pytest.mark.parametrize("count", [1, 3, 4, 6])
def test_management_coverage_for_ad_hoc_counts(project, count):
    assert_coverage(project, "apps/emqx_management", partition(project, "apps/emqx_management", count))


@pytest.mark.parametrize("app,count", [("apps/emqx", 9), ("apps/emqx_management", 4)])
@pytest.mark.parametrize("spelling", ["relative", "dot", "absolute"])
def test_relative_output(project, app, count, spelling):
    argument = {"relative": app, "dot": f"./{app}", "absolute": str(project / app)}[spelling]
    for group in range(1, count + 1):
        paths = select(project, argument, f"{group}_{count}", relative=True)
        assert all(path.startswith(("test/", "integration_test/")) for path in paths)
        expected = select(project, app, f"{group}_{count}")
        assert paths == [str(Path(path).relative_to(app)) for path in expected]


@pytest.mark.parametrize("app,count,missing", [
    ("apps/emqx", 9, CORE[0]), ("apps/emqx_management", 4, BACKUPS[0]),
])
def test_missing_configured_suite_fails(project, app, count, missing):
    (project / app / missing).unlink()
    result = select(project, app, f"1_{count}", check=False)
    assert result.returncode != 0
    assert missing in result.stderr


@pytest.mark.parametrize("variable", ["SUITES", "EMQX_CT_SUITES"])
def test_explicit_suites_bypass_grouping(project, variable):
    (project / "apps/emqx" / CORE[0]).unlink()
    paths = select(project, "apps/emqx", "1_9", relative=True,
                   overrides={variable: "emqx_fixture_00_SUITE,emqx_fixture_01_SUITE"})
    assert paths == ["test/emqx_fixture_00_SUITE.erl", "test/emqx_fixture_01_SUITE.erl"]


def test_multiple_integration_suites(project):
    app = "apps/example"
    for name in ("test/a_SUITE.erl", "integration_test/b_SUITE.erl", "integration_test/c_SUITE.erl"):
        path = project / app / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.touch()
    assert_coverage(project, app, partition(project, app, 2))


def test_symlink_suite(project, tmp_path):
    target = tmp_path / "shared_SUITE.erl"
    target.touch()
    (project / "apps/emqx/test/emqx_link_SUITE.erl").symlink_to(target)
    assert_coverage(project, "apps/emqx", partition(project, "apps/emqx", 9))


def test_app_through_repo_symlink(project, tmp_path):
    alias = tmp_path / "repo-link"
    alias.symlink_to(project, target_is_directory=True)
    assert select(project, str(alias / "apps/emqx"), "1_9", relative=True) == [CORE[0]]


def test_external_app(project, tmp_path):
    app = tmp_path / "external app"
    (app / "test").mkdir(parents=True)
    for name in ("a_SUITE.erl", "b_SUITE.erl"):
        (app / "test" / name).touch()
    assert select(project, str(app), "1_1", relative=True) == ["test/a_SUITE.erl", "test/b_SUITE.erl"]


def make_ct(root, app, group, plugin=False):
    name = "gen-plugin-ct-target" if plugin else "gen-app-ct-target"
    source = (SCRIPTS.parent / "Makefile").read_text()
    definition = source.split(f"define {name}\n", 1)[1].split("\nendef", 1)[0]
    (root / "Makefile").write_text(
        f"SCRIPTS := ./scripts\ndefine {name}\n{definition}\nendef\n"
        f"$(eval $(call {name},{app}))\n"
        "merge-config clean-test-cluster-config render-test-env:\n"
    )
    env = dict(os.environ, SUITEGROUP=group)
    for key in ("SUITES", "EMQX_CT_SUITES"):
        env.pop(key, None)
    return subprocess.run(["make", "-n", f"{app}-ct"], cwd=root, env=env, text=True, capture_output=True)


@pytest.mark.parametrize("plugin", [False, True])
@pytest.mark.parametrize("failure", ["missing_anchor", "invalid_group"])
def test_make_propagates_selection_failure(project, plugin, failure):
    group = "10_9"
    if failure == "missing_anchor":
        (project / "apps/emqx" / CORE[0]).unlink()
        group = "1_9"
    result = make_ct(project, "apps/emqx", group, plugin=plugin)
    assert result.returncode != 0
    assert "CT suite selection failed" in result.stderr


@pytest.mark.parametrize("plugin", [False, True])
def test_make_allows_app_without_suites(project, plugin):
    result = make_ct(project, "apps/empty", "1_1", plugin=plugin)
    assert result.returncode == 0, result.stderr
    assert "No suites found" in result.stdout


@pytest.mark.parametrize("group", ["0_9", "-1_9", "1_0"])
def test_invalid_group(project, group):
    assert select(project, "apps/emqx", group, check=False).returncode != 0


@pytest.fixture
def app_module(monkeypatch):
    monkeypatch.syspath_prepend(str(SCRIPTS))
    spec = importlib.util.spec_from_file_location("find_apps_under_test", SCRIPTS / "find_apps.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_matrix_group_sizes(project, app_module):
    apps = {"apps/emqx": 9, "apps/emqx_management": 4, "plugins/emqx_backup_sync": 2,
            "apps/emqx_rule_engine": 1}
    entries = app_module.generate_matrix(list(apps), project)
    for app, count in apps.items():
        assert [row["suitegroup"] for row in entries if row["app"] == app] == [
            f"{i}_{count}" for i in range(1, count + 1)
        ]


@pytest.mark.parametrize("changed", ["Makefile", "scripts/ct_groups.py", "scripts/find-suites.sh", "scripts/find_apps.py"])
def test_selection_changes_test_all_apps(project, app_module, monkeypatch, changed):
    (project / "plugins/example/test").mkdir(parents=True)
    monkeypatch.chdir(project)
    monkeypatch.setattr(app_module.subprocess, "run", lambda *a, **k: SimpleNamespace(stdout=changed))
    assert app_module.get_changed_apps("HEAD", project) == [
        "apps/emqx", "apps/emqx_management", "plugins/example"
    ]
