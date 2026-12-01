"""Behavioural guard for scripts/build-image.sh: the isolated Docker config must keep buildx discoverable.

A fake ``docker`` on PATH models the Docker CLI's plugin lookup (``<config>/cli-plugins`` plus
``cliPluginsExtraDirs`` from ``<config>/config.json``) and records the build it was asked to run.
"""

import json
import os
import stat
import subprocess
from pathlib import Path


ROOT = Path(__file__).parent.parent
BUILD_SCRIPT = ROOT / "scripts" / "build-image.sh"

FAKE_DOCKER = """#!/usr/bin/env python3
import json
import os
import sys
from pathlib import Path

args = sys.argv[1:]
if args[:2] == ["context", "ls"]:
    print("default")
    sys.exit(0)
if args[:2] == ["context", "inspect"]:
    print("unix:///fake/docker.sock")
    sys.exit(0)
if not args or args[0] != "--config":
    sys.exit(f"fake docker: unexpected call {args}")

config_dir = Path(args[1])
rest = args[2:]
config_file = config_dir / "config.json"
settings = json.loads(config_file.read_text()) if config_file.exists() else {}
plugin_dirs = [config_dir / "cli-plugins", *(Path(p) for p in settings.get("cliPluginsExtraDirs", []))]
if rest[:2] in (["buildx", "version"], ["buildx", "build"]) and not any(
    (d / "docker-buildx").is_file() for d in plugin_dirs
):
    sys.exit("docker: unknown command: docker buildx")
if rest[:2] == ["buildx", "version"]:
    print("github.com/docker/buildx fake")
    sys.exit(0)
if rest[:2] == ["buildx", "build"]:
    Path(os.environ["FAKE_DOCKER_LOG"]).write_text(
        json.dumps({"config": settings, "argv": rest, "docker_host": os.environ.get("DOCKER_HOST")})
    )
    sys.exit(0)
sys.exit(f"fake docker: unexpected call {rest}")
"""

CREDENTIAL_KEYS = {"auths", "credHelpers", "credsStore", "credStore"}


def _write_plugin(config_dir: Path) -> None:
    plugins = config_dir / "cli-plugins"
    plugins.mkdir(parents=True)
    buildx = plugins / "docker-buildx"
    buildx.write_text("#!/bin/sh\n")
    buildx.chmod(buildx.stat().st_mode | stat.S_IXUSR)


def _run_build(tmp_path: Path, env_overrides: dict[str, str]) -> tuple[subprocess.CompletedProcess[str], dict[str, object]]:
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    fake = bin_dir / "docker"
    fake.write_text(FAKE_DOCKER)
    fake.chmod(fake.stat().st_mode | stat.S_IXUSR)
    log = tmp_path / "build.json"

    env = {key: value for key, value in os.environ.items() if key != "DOCKER_CONFIG"}
    env.update(
        {
            "PATH": f"{bin_dir}{os.pathsep}{os.environ['PATH']}",
            "FAKE_DOCKER_LOG": str(log),
            **env_overrides,
        }
    )
    result = subprocess.run(  # noqa: S603 -- runs the repository's own script with a fake docker
        ["/bin/bash", str(BUILD_SCRIPT)],
        capture_output=True,
        text=True,
        check=False,
        cwd=tmp_path,
        env=env,
    )
    recorded: dict[str, object] = json.loads(log.read_text()) if log.exists() else {}
    return result, recorded


def test_isolated_config_discovers_operator_buildx_and_carries_no_credentials(tmp_path: Path) -> None:
    home = tmp_path / "home"
    operator_config = home / ".docker"
    _write_plugin(operator_config)
    (operator_config / "config.json").write_text(json.dumps({"auths": {"ghcr.io": {"auth": "c2VjcmV0"}}, "credsStore": "osxkeychain"}))

    result, recorded = _run_build(tmp_path, {"HOME": str(home)})

    assert result.returncode == 0, result.stderr
    assert recorded["argv"] == ["buildx", "build", "--load", "--tag", "musicbrainz-graph-enricher:local", "."]
    assert recorded["docker_host"] == "unix:///fake/docker.sock"
    config = recorded["config"]
    assert isinstance(config, dict)
    assert config == {"cliPluginsExtraDirs": [str(operator_config / "cli-plugins")]}
    assert not CREDENTIAL_KEYS & config.keys()


def test_docker_config_override_is_the_plugin_source(tmp_path: Path) -> None:
    home = tmp_path / "home"
    (home / ".docker").mkdir(parents=True)
    operator_config = tmp_path / "custom-docker"
    _write_plugin(operator_config)

    result, recorded = _run_build(tmp_path, {"HOME": str(home), "DOCKER_CONFIG": str(operator_config)})

    assert result.returncode == 0, result.stderr
    assert recorded["config"] == {"cliPluginsExtraDirs": [str(operator_config / "cli-plugins")]}


def test_build_fails_loudly_when_buildx_is_not_discoverable(tmp_path: Path) -> None:
    home = tmp_path / "home"
    (home / ".docker").mkdir(parents=True)

    result, recorded = _run_build(tmp_path, {"HOME": str(home)})

    assert result.returncode != 0
    assert "unknown command: docker buildx" in result.stderr
    assert recorded == {}
