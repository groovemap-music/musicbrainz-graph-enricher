"""The JSON codec on the message path is the patched meteorjson fork, never upstream orjson.

orjson up to and including 3.13.0 (the latest release as of 2026-12-14) is affected by
PYSEC-2026-4403 (``loads()`` can substitute one object key for another on a 64-bit hash
collision), PYSEC-2026-4404 and PYSEC-2026-4406 (heap overflow in ``dumps()`` of lists that mix
strings and numbers, and of nested arrays) and PYSEC-2026-4405 (use-after-free in ``loads()`` of
a released memoryview). Every event body goes through ``loads()`` and every projected payload
through ``dumps()``, so ``just audit`` fails and the release gate blocks while orjson is locked.

meteorjson 3.13.0 is Trail of Bits' fork of orjson with those defects fixed and the same API.
Move back to orjson only once a release fixes all four advisories.
"""

from __future__ import annotations

import ast
import hashlib
import json
import re
import tomllib
from pathlib import Path
from typing import Any

import meteorjson

import brainzgraphinator.brainzgraphinator as service
from brainzgraphinator import _projections


ROOT = Path(__file__).parent.parent
FIRST_PARTY_DIRS = ("brainzgraphinator", "tests", "scripts")

# Payload shapes named by the advisories: lists mixing strings and numbers, and nested arrays,
# next to the record and relation shapes payload_hash() digests.
ADVISORY_SHAPED_PARTS: list[tuple[Any, ...]] = [
    (
        {"mbid": "a", "mb_type": "Group", "mb_area": None, "mb_begin_date": "1991"},
        [["member of band", 1, "b", 2.5, True]],
    ),
    ({"b": 1, "a": "Bj\u00f6rk \u2013 \u65e5\u672c", "c": [None, False, 0, -7, 10**15]}, None),
    ([{"z": "s", "a": [1, "2", 3]}, {"m": [[["deep", [4, ["five"]]]]]}],),
]


def _locked_packages() -> list[dict[str, Any]]:
    return tomllib.loads((ROOT / "uv.lock").read_text())["package"]


def test_lock_installs_no_orjson() -> None:
    packages = _locked_packages()
    names = {package["name"] for package in packages}
    dependents = sorted(package["name"] for package in packages for dependency in package.get("dependencies", []) if dependency["name"] == "orjson")

    assert "orjson" not in names
    assert dependents == []
    assert any(package["name"] == "meteorjson" for package in packages)


def test_project_declares_the_patched_codec_not_orjson() -> None:
    project = tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]
    requirements = {re.match(r"[A-Za-z0-9._-]+", spec)[0].lower(): spec for spec in project["dependencies"]}

    assert "orjson" not in requirements
    assert requirements["meteorjson"].startswith("meteorjson>=3.13.0")


def test_no_first_party_module_imports_orjson() -> None:
    offenders = []
    for directory in FIRST_PARTY_DIRS:
        for source in sorted((ROOT / directory).rglob("*.py")):
            for node in ast.walk(ast.parse(source.read_text(), filename=str(source))):
                if isinstance(node, ast.Import):
                    modules = [alias.name for alias in node.names]
                elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
                    modules = [node.module]
                else:
                    continue
                if any(module.split(".")[0] == "orjson" for module in modules):
                    offenders.append(f"{source.relative_to(ROOT)}:{node.lineno}")

    assert offenders == []


def test_message_path_decodes_and_encodes_with_meteorjson() -> None:
    assert service.loads is meteorjson.loads
    assert _projections.meteorjson is meteorjson


def test_decoding_keeps_every_distinct_key() -> None:
    body = {f"k{index}": index for index in range(4096)}

    assert service.loads(json.dumps(body).encode()) == body


def test_advisory_shaped_payloads_round_trip() -> None:
    for parts in ADVISORY_SHAPED_PARTS:
        assert meteorjson.loads(meteorjson.dumps(parts)) == json.loads(json.dumps(parts))


def test_codec_swap_keeps_v1_payload_hashes() -> None:
    # The v1 digests already stored on nodes were taken over orjson's canonical bytes: compact
    # separators, sorted keys, UTF-8 unescaped. The same bytes from meteorjson mean the stored
    # digests still match, so HASH_VERSION stays v1 and replays of unchanged data stay no-ops.
    assert _projections.HASH_VERSION == "v1"
    for parts in ADVISORY_SHAPED_PARTS:
        canonical = json.dumps(parts, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()

        assert _projections.payload_hash(*parts) == f"v1:{hashlib.sha256(canonical).hexdigest()}"
