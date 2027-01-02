"""Tests for plugin metadata, MCP launch configs, server.json, and skills/chronolog/SKILL.md."""
from __future__ import annotations

import asyncio
import importlib.util
import json
import os
import pathlib
import re
import stat
import subprocess
import sys

import pytest

from chronomcp.server import ChronologApp, build_mcp
from tests.fake_backend import FakeBackend, FakeCluster

PLUGIN_ROOT = pathlib.Path(__file__).resolve().parents[1]
MCP_JSON = PLUGIN_ROOT / ".mcp.json"
PLUGIN_JSON = PLUGIN_ROOT / ".claude-plugin" / "plugin.json"
SERVER_JSON = PLUGIN_ROOT / "server.json"
SKILL_MD = PLUGIN_ROOT / "skills" / "chronolog" / "SKILL.md"
README_MD = PLUGIN_ROOT / "README.md"

_MCP_MISSING = importlib.util.find_spec("mcp") is None
_ENV_REF = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)(?::-(.*?))?\}")
_TOOL_TOKEN = re.compile(r"\b(?:context|instance)_[a-z0-9_]+\b")
_SERVER_NAME_RE = re.compile(r"^[a-zA-Z0-9.-]+/[a-zA-Z0-9._-]+$")
_PLACEHOLDER_DEFAULT_RE = re.compile(r"<[^>]+>|\$\{|~/")


def _registered_tools(tmp_path: pathlib.Path) -> set[str]:
    cluster = FakeCluster()
    backend = FakeBackend(cluster)
    app = ChronologApp(backend, home=tmp_path / "state", idle_close_s=0)
    mcp = build_mcp(app)
    return {tool.name for tool in asyncio.run(mcp.list_tools())}


def _expand_env_value(value: str, env: dict[str, str]) -> str:
    """Expand ${VAR} and ${VAR:-default} the way Claude Code does: an exported empty string is set."""
    def repl(match: re.Match[str]) -> str:
        name, default = match.group(1), match.group(2)
        if name in env:
            return env[name]
        return "" if default is None else default

    return _ENV_REF.sub(repl, value)


def _write_stub_launcher(install_root: pathlib.Path, out_path: pathlib.Path) -> pathlib.Path:
    launcher = install_root / "bin" / "chronolog-mcp"
    launcher.parent.mkdir(parents=True, exist_ok=True)
    launcher.write_text(
        f"#!{sys.executable}\n"
        "import json, os, pathlib, sys\n"
        f"pathlib.Path({str(out_path)!r}).write_text(json.dumps({{\n"
        "    'argv': sys.argv,\n"
        "    'identity': os.environ.get('CHRONOLOG_MCP_IDENTITY'),\n"
        "    'work_dir': os.environ.get('CHRONOLOG_WORK_DIR'),\n"
        "    'home': os.environ.get('CHRONOLOG_HOME'),\n"
        "}), encoding='utf-8')\n",
        encoding="utf-8",
    )
    launcher.chmod(launcher.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
    return launcher


def _run_server_entry(entry: dict, env: dict[str, str]) -> subprocess.CompletedProcess[str]:
    child_env = dict(env)
    for key, raw in entry.get("env", {}).items():
        child_env[key] = _expand_env_value(str(raw), env)
    cmd = [_expand_env_value(str(entry["command"]), env)]
    cmd.extend(_expand_env_value(str(arg), env) for arg in entry.get("args", []))
    return subprocess.run(cmd, env=child_env, capture_output=True, text=True, timeout=15, check=False)


@pytest.mark.parametrize("path", [MCP_JSON, PLUGIN_JSON, SERVER_JSON])
def test_metadata_files_are_valid_json(path: pathlib.Path):
    assert path.is_file(), f"missing {path}"
    data = json.loads(path.read_text(encoding="utf-8"))
    assert isinstance(data, dict)


def _load_server_entries() -> list[tuple[str, dict]]:
    mcp_data = json.loads(MCP_JSON.read_text(encoding="utf-8"))
    plugin_data = json.loads(PLUGIN_JSON.read_text(encoding="utf-8"))
    return [
        (".mcp.json", mcp_data["mcpServers"]["chronolog"]),
        (".claude-plugin/plugin.json", plugin_data["mcpServers"]["chronolog"]),
    ]


@pytest.mark.parametrize("source", [".mcp.json", ".claude-plugin/plugin.json"])
def test_plugin_and_mcp_json_keep_path_expansion_in_shell(source: str):
    entry = dict(_load_server_entries())[source]
    assert not _ENV_REF.search(str(entry["command"])), f"{source} command must not rely on pre-shell expansion"
    for arg in entry.get("args", []):
        assert not _ENV_REF.search(str(arg)), f"{source} args must keep path expansion inside sh: {arg!r}"


@pytest.mark.parametrize("source", [".mcp.json", ".claude-plugin/plugin.json"])
@pytest.mark.parametrize("work_dir_mode", ["unset", "empty", "quoted"])
def test_plugin_and_mcp_json_launch_chronolog_mcp_across_work_dir_modes(
    tmp_path: pathlib.Path, source: str, work_dir_mode: str,
):
    entry = dict(_load_server_entries())[source]
    out_path = tmp_path / f"out-{work_dir_mode}.json"
    fake_home = tmp_path / "home"
    default_install = fake_home / "chronolog-install" / "chronolog"
    quoted_install = tmp_path / 'dir "quoted" install'

    env = {
        "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
        "HOME": str(fake_home),
        "CHRONOLOG_HOME": str(tmp_path / "state-home"),
        "CHRONOLOG_MCP_IDENTITY": "team/agent-42",
    }
    if work_dir_mode == "unset":
        expected = _write_stub_launcher(default_install, out_path)
    elif work_dir_mode == "empty":
        expected = _write_stub_launcher(default_install, out_path)
        env["CHRONOLOG_WORK_DIR"] = ""
    else:
        expected = _write_stub_launcher(quoted_install, out_path)
        env["CHRONOLOG_WORK_DIR"] = str(quoted_install)

    proc = _run_server_entry(entry, env)
    assert proc.returncode == 0, f"{source} ({work_dir_mode}) failed: stdout={proc.stdout!r} stderr={proc.stderr!r}"
    recorded = json.loads(out_path.read_text(encoding="utf-8"))
    assert pathlib.Path(recorded["argv"][0]).resolve() == expected.resolve()
    assert recorded["identity"] == "team/agent-42"
    assert recorded["home"] == str(tmp_path / "state-home")


def test_plugin_json_points_to_existing_skill_and_uses_repo_license():
    plugin_data = json.loads(PLUGIN_JSON.read_text(encoding="utf-8"))
    assert plugin_data["name"] == "chronolog"
    assert plugin_data["license"] == "BSD-2-Clause"
    skills = plugin_data.get("skills")
    assert isinstance(skills, list) and skills
    for rel in skills:
        skill_dir = (PLUGIN_ROOT / rel).resolve()
        assert (skill_dir / "SKILL.md").is_file(), f"missing SKILL.md under {rel}"


def _load_toml_module():
    try:
        import tomllib
        return tomllib
    except ImportError:
        try:
            import tomli as tomllib
            return tomllib
        except ImportError:
            return None


def test_package_metadata_uses_bsd_2_clause_and_ships_root_license():
    tomllib = _load_toml_module()
    if tomllib is not None:
        with (PLUGIN_ROOT / "pyproject.toml").open("rb") as fh:
            pyproject = tomllib.load(fh)
        assert pyproject["project"]["license"] == "BSD-2-Clause"

    import chronomcp

    assert chronomcp.__license__ == "BSD-2-Clause"
    doc = chronomcp.__doc__ or ""
    assert "License: BSD-2-Clause" in doc
    assert "License: MIT" not in doc
    for tool in (
        "context_open",
        "context_close",
        "context_list",
        "context_status",
        "context_recall",
        "context_latest",
        "context_follow",
        "context_checkpoint",
        "context_remember",
        "context_reconcile",
        "context_search",
        "context_task_claim",
        "context_task_extend",
        "context_task_end",
        "context_tasks",
        "instance_list",
        "instance_control",
    ):
        assert f"``{tool}``" in doc, f"package docstring omits {tool}"

    plugin_license = PLUGIN_ROOT / "LICENSE"
    repo_license = PLUGIN_ROOT.parents[1] / "LICENSE"
    assert plugin_license.is_file(), f"missing {plugin_license}"
    license_text = plugin_license.read_text(encoding="utf-8")
    assert "BSD 2-Clause License" in license_text
    assert "Redistribution and use in source and binary forms" in license_text
    if repo_license.is_file():
        # The same text; the plugin copy ends at its last line, without the root file's blank line.
        assert license_text == repo_license.read_text(encoding="utf-8").rstrip("\n") + "\n"


@pytest.mark.skipif(_MCP_MISSING, reason="mcp is not installed")
def test_skill_tool_names_match_server(tmp_path: pathlib.Path):
    assert SKILL_MD.is_file(), f"missing {SKILL_MD}"
    text = SKILL_MD.read_text(encoding="utf-8")
    assert text.startswith("---\n"), "SKILL.md must start with YAML frontmatter"
    assert "name: chronolog\n" in text

    registered = _registered_tools(tmp_path)
    allowed = registered
    mentioned = set(_TOOL_TOKEN.findall(text))
    assert mentioned, "SKILL.md must mention ChronoLog MCP tools"
    unknown = mentioned - allowed
    assert not unknown, f"SKILL.md mentions unregistered tools: {sorted(unknown)}"
    missing = allowed - mentioned
    assert not missing, f"SKILL.md omits tools: {sorted(missing)}"


def test_skill_has_no_sprint_or_legacy_references_and_states_key_rules():
    text = SKILL_MD.read_text(encoding="utf-8")
    for forbidden in (
        "chronolog up",
        "chronolog doctor",
        "chronolog-demo",
        "50051",
        "50054",
        "HLC",
        "clio-kit",
        "start_chronolog",
        "record_interaction",
        "retrieve_interaction",
        "stop_chronolog",
    ):
        assert forbidden not in text, f"SKILL.md must not mention {forbidden!r}"
    for required in (
        "--with-mcp",
        "deploy_local.sh",
        "--wal",
        "--live-tail",
        "instance_control",
        "unbound",
        "answer_complete",
        "operation_id",
        "context_reconcile",
        'until="now"',
        "repeat",
        "poll `instance_list`",
    ):
        assert required in text, f"SKILL.md must mention {required!r}"

    follow_row = next((line for line in text.splitlines() if line.startswith("| `context_follow`")), "")
    assert "up to about 5 s past `timeout_s`" in follow_row, f"follow row missing deadline overrun note: {follow_row!r}"
    checkpoint_row = next((line for line in text.splitlines() if line.startswith("| `context_checkpoint`")), "")
    assert "`session_handle` is optional" in checkpoint_row, (
        f"checkpoint row missing optional session_handle note: {checkpoint_row!r}"
    )
    wal_row = next(
        (line for line in text.splitlines() if line.startswith("| `rejected` (`CL_ERR_DURABILITY_UNAVAILABLE`)")),
        "",
    )
    assert "wait for `instance_list` to show `stopped`" in wal_row and "restart the MCP server" in wal_row, (
        f"WAL recovery row must tell the agent to wait for stopped and restart before up: {wal_row!r}"
    )


@pytest.mark.skipif(_MCP_MISSING, reason="mcp is not installed")
def test_server_json_schema_limits_tools_and_env_vars(tmp_path: pathlib.Path):
    raw = SERVER_JSON.read_text(encoding="utf-8")
    data = json.loads(raw)
    for forbidden in ("clio-kit", "start_chronolog", "record_interaction", "stop_chronolog", "retrieve_interaction"):
        assert forbidden not in raw

    # MCP Registry schema (2025-12-11) required fields and length/format limits.
    for field in ("name", "description", "version"):
        assert isinstance(data.get(field), str) and data[field].strip(), f"server.json missing {field}"
    assert _SERVER_NAME_RE.fullmatch(data["name"]), f"invalid registry server name: {data['name']!r}"
    assert len(data["name"]) <= 200
    assert len(data["description"]) <= 100, f"server.json description exceeds 100 chars: {len(data['description'])}"
    assert len(data["version"]) <= 255

    assert "py_chronolog_client" in raw, "server.json must state the py_chronolog_client native install prerequisite"
    assert "--with-mcp" in raw, "server.json must reference the --with-mcp install"

    packages = data.get("packages")
    assert isinstance(packages, list) and packages
    for pkg in packages:
        assert isinstance(pkg.get("registryType"), str) and pkg["registryType"]
        assert isinstance(pkg.get("identifier"), str) and pkg["identifier"]
        transport = pkg.get("transport", {})
        assert transport.get("type") in {"stdio", "streamable-http", "sse"}
        for var in pkg.get("environmentVariables", []):
            assert isinstance(var.get("name"), str) and var["name"]
            if "default" in var:
                default = str(var["default"])
                assert not _PLACEHOLDER_DEFAULT_RE.search(default), (
                    f"env var {var['name']} default must not contain placeholders or shell syntax: {default!r}"
                )

    registered = _registered_tools(tmp_path)
    allowed = registered
    listed = {item["name"] if isinstance(item, dict) else item for item in data.get("tools", [])}
    assert listed == allowed

    env_names = {
        var["name"]
        for pkg in packages
        for var in pkg.get("environmentVariables", [])
    }
    for required in (
        "CHRONOLOG_MCP_IDENTITY",
        "CHRONOLOG_WORK_DIR",
        "CHRONOLOG_CLIENT_CONF",
        "CHRONOLOG_CHRONICLE",
        "CHRONOLOG_HOME",
    ):
        assert required in env_names


def test_readme_has_claude_codex_and_antigravity_examples_without_legacy_claude_cmd():
    text = README_MD.read_text(encoding="utf-8")
    for required in ("Claude Code", "Codex", "Antigravity", "chronolog-mcp", "CHRONOLOG_MCP_IDENTITY"):
        assert required in text, f"README.md missing {required!r}"
    assert "claude mcp add chronolog-mcp -- uvx clio-kit" not in text
    assert "omit it for read-only access" not in text
    assert "blocks writable memory contexts and checkpoint resume" in text
    assert 'env_vars = ["CHRONOLOG_WORK_DIR"]' in text
