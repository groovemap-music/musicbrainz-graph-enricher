"""`just demo` without Docker: what it asks for, where it listens, and that nothing outlives it."""

from __future__ import annotations

import re
import subprocess
from pathlib import Path
from typing import Any

import pytest

from brainzgraphinator import brainzgraphinator as service
from scripts import demo


ROOT = Path(__file__).parents[1]
SCRIPT = (ROOT / "scripts/demo.sh").read_text()
IMAGES = re.findall(r"DEMO_(?:NEO4J|RABBITMQ)_IMAGE:-([^}]+)\}", SCRIPT)


def executable(path: Path, body: str) -> None:
    path.write_text(f"#!/bin/bash\n{body}\n")
    path.chmod(0o755)


def run_demo(tmp_path: Path) -> subprocess.CompletedProcess[str]:
    environment = {"PATH": f"{tmp_path}:/usr/bin:/bin", "LOG": str(tmp_path / "log")}
    return subprocess.run(  # noqa: S603
        ["/bin/bash", str(ROOT / "scripts/demo.sh")], env=environment, cwd=ROOT, capture_output=True, text=True, check=False, timeout=50
    )


def test_missing_images_are_answered_with_the_commands_that_fetch_them(tmp_path: Path) -> None:
    executable(tmp_path / "docker", 'echo "$*" >> "$LOG"; exit 1')
    result = run_demo(tmp_path)
    assert result.returncode == 2
    assert [line.strip() for line in result.stderr.splitlines() if "docker pull" in line] == [f"docker pull {image}" for image in IMAGES]
    assert (tmp_path / "log").read_text().splitlines() == [f"image inspect {image}" for image in IMAGES]  # nothing pulled or started


def test_the_readme_pulls_the_images_the_demo_uses() -> None:
    assert len(IMAGES) == 2
    section = (ROOT / "README.md").read_text().split("### See it work", 1)[1].split("\n### ", 1)[0]
    assert re.findall(r"^docker pull (\S+)$", section, re.MULTILINE) == IMAGES
    assert section.index("docker pull") < section.index("\njust demo ")


@pytest.mark.parametrize("verify_status", [0, 1])
def test_the_service_has_exited_when_the_demo_returns(tmp_path: Path, verify_status: int) -> None:
    from brainzgraphinator.queue_names import queue_name

    queue = queue_name("brainzgraphinator", "artists")
    executable(
        tmp_path / "docker",
        f'case "$*" in port*) echo 127.0.0.1:1;; *list_queues*) echo "{queue}";; rm*) echo removed >> "$LOG";; esac',
    )
    executable(tmp_path / "service", """trap 'sleep 1; echo exited >> "$LOG"; exit 0' TERM; echo "$*" >> "$LOG"; while :; do sleep 0.1; done""")
    executable(
        tmp_path / "uv",
        f'case "$*" in *sys.executable*) echo "{tmp_path}/service";; *queue_name*) echo "{queue}";; *verify*) sleep 0.5; echo result; exit {verify_status};; esac',
    )
    result = run_demo(tmp_path)
    assert result.returncode == verify_status, result.stderr
    assert result.stdout.splitlines()[-1] == "result"
    assert (tmp_path / "log").read_text().splitlines() == ["scripts/demo.py serve", "exited", "removed"]


def test_the_demo_serves_health_on_loopback_only(monkeypatch: pytest.MonkeyPatch) -> None:
    started: list[Any] = []
    monkeypatch.setattr(service, "HealthServer", service.HealthServer)
    monkeypatch.setattr(service, "cli", started.append)
    demo.serve()
    assert started == [[]]
    server = service.HealthServer(0, dict)
    try:
        assert server.socket.getsockname()[0] == "127.0.0.1"
    finally:
        server.server_close()


def test_the_demo_driver_asks_for_no_notifications(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in ("NEO4J_URI", "NEO4J_USERNAME", "NEO4J_PASSWORD"):
        monkeypatch.setenv(name, "unused")
    options: dict[str, Any] = {}
    monkeypatch.setattr(demo.AsyncGraphDatabase, "driver", lambda *_args, **given: options.update(given))
    demo._driver()
    assert options["notifications_min_severity"] == "OFF"
