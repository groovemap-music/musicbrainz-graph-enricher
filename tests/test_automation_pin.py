"""The automation pin is verified to be the release its comment names, offline, on recorded output."""

from __future__ import annotations

import importlib.util
import re
import sys
from pathlib import Path
from typing import TYPE_CHECKING

import pytest
import yaml


if TYPE_CHECKING:
    from types import ModuleType


ROOT = Path(__file__).parent.parent
SHA = "8e00573c94eac5e4f9a5cad6b989b51f6572fde5"
TAG_OBJECT = "1127a8f8a7e9a9202bbe69aed94aa52ffb01795a"
OTHER = "0123456789abcdef0123456789abcdef01234567"
CHECKOUT = "actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1"
USES = "groovemap-music/automation/.github/workflows/reusable-ci.yml"
PIN = f"{USES}@{SHA} # v0.1.0"


def _load() -> ModuleType:
    spec = importlib.util.spec_from_file_location("verify_automation_pin", ROOT / "scripts" / "verify-automation-pin.py")
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


pin = _load()

ANNOTATED = f"{TAG_OBJECT}\trefs/tags/v0.1.0\n{SHA}\trefs/tags/v0.1.0^{{}}\n"
LIGHTWEIGHT = f"{SHA}\trefs/tags/v0.1.0\n"


def test_annotated_tag_peels_to_the_caret_line() -> None:
    assert pin.peeled_commit(ANNOTATED, "v0.1.0") == SHA
    pin.verify_pin(SHA, "v0.1.0", ANNOTATED)


def test_lightweight_tag_uses_the_direct_line() -> None:
    assert pin.peeled_commit(LIGHTWEIGHT, "v0.1.0") == SHA
    pin.verify_pin(SHA, "v0.1.0", LIGHTWEIGHT)


def test_the_tag_object_is_not_accepted_for_an_annotated_tag() -> None:
    with pytest.raises(pin.PinError, match="peels to"):
        pin.verify_pin(TAG_OBJECT, "v0.1.0", ANNOTATED)


def test_a_sha_that_does_not_match_the_tag_fails() -> None:
    with pytest.raises(pin.PinError, match=r"is not v0\.1\.0"):
        pin.verify_pin(OTHER, "v0.1.0", ANNOTATED)
    with pytest.raises(pin.PinError, match=r"is not v0\.1\.0"):
        pin.verify_pin(OTHER, "v0.1.0", LIGHTWEIGHT)


def test_a_missing_tag_fails() -> None:
    with pytest.raises(pin.PinError, match="does not exist"):
        pin.verify_pin(SHA, "v0.1.0", "")


@pytest.mark.parametrize(
    "output",
    [
        f"{SHA} refs/tags/v0.1.0\n",  # space, not a tab
        f"{SHA}\trefs/heads/refs/tags/v0.1.0\n",  # another ref that ls-remote's tail match returns
        f"{SHA}\trefs/tags/v0.1.00\n",
        f"{OTHER[:39]}\trefs/tags/v0.1.0\n",
        f"{SHA.upper()}\trefs/tags/v0.1.0\n",
        f"{SHA}\trefs/tags/v0.1.0^{{}}\n",  # peeled line without the tag line
        f"{LIGHTWEIGHT}{LIGHTWEIGHT}",
        f"{ANNOTATED}{OTHER}\trefs/tags/v0.1.0-rc1\n",
    ],
)
def test_unreadable_ls_remote_output_fails_closed(output: str) -> None:
    with pytest.raises(pin.PinError):
        pin.verify_pin(SHA, "v0.1.0", output)


def test_ls_remote_rejects_a_non_release_tag_before_running_git() -> None:
    with pytest.raises(pin.PinError, match="not a release tag"):
        pin.ls_remote("--upload-pack=evil")


def _workflow(*lines: str) -> str:
    return "\n".join(["on: push", "jobs:", "  a:", *lines, ""])


def test_a_plain_pin_is_read() -> None:
    assert pin.scan_workflow(_workflow(f"    uses: {PIN}"), "w.yml") == [(SHA, "v0.1.0")]
    assert pin.scan_workflow(_workflow(f"    steps:\n      - uses: {PIN}   "), "w.yml") == [(SHA, "v0.1.0")]


def test_a_tab_after_the_key_is_valid_yaml_and_still_read() -> None:
    assert pin.scan_workflow(_workflow(f"    uses:\t{PIN}"), "w.yml") == [(SHA, "v0.1.0")]


def test_other_actions_are_not_pins() -> None:
    assert pin.scan_workflow(_workflow(f"    steps:\n      - uses: {CHECKOUT} # v7.0.1"), "w.yml") == []


@pytest.mark.parametrize(
    "line",
    [
        f"    uses: {USES}@{SHA}",  # no version comment
        f"    uses: {USES}@{SHA} # 0.1.0",
        f"    uses: {USES}@{SHA}  # v0.1.0",
        f"    uses: {USES}@{SHA[:39]} # v0.1.0",
        f"    uses: {USES}@{SHA.upper()} # v0.1.0",
        f"    uses: {USES}@main # v0.1.0",
        f"    uses: {USES}@{SHA} # v0.1.0 extra",
        f"    uses: GrooveMap-Music/Automation/.github/workflows/reusable-ci.yml@{SHA} # v0.1.0",
        f"    uses: {USES}@{SHA}\t# v0.1.0",
        f"    uses: 'groovemap-music/automation/.github/workflows/reusable-ci.yml@{SHA} # v0.1.0'",
        f'    "uses": {USES}@{SHA} # v0.1.0',
        f"    {{uses: {USES}@{SHA} # v0.1.0}}",
        f"    uses: &pin {USES}@{SHA} # v0.1.0",
        "    uses: *pin",
        f"    uses: !!str {USES}@{SHA} # v0.1.0",
        f"    uses: >-\n      {USES}@{SHA} # v0.1.0",
        f"    uses: |\n      {USES}@{SHA} # v0.1.0",
        "    uses: groovemap-music/\n      automation/.github/workflows/reusable-ci.yml@" + SHA + " # v0.1.0",
        "    uses:\n      groovemap-music/automation",
        f"    ? uses\n    : {PIN}",
        f"    <<: {{uses: {PIN}}}",
        f"    uses: {USES}@{SHA}\\\n      # v0.1.0",
        f"    run: echo \\\n      {PIN}",
        f"    uses: {USES}@{SHA} # v0.1.0\r",
        f"    uses: {USES}@{SHA} # v0.1.0\r    uses: other",
        f"\tuses: {PIN}",
        f"    steps: [{{uses: {PIN}}}]",
        f"    uses: {PIN}\n      continued",
    ],
)
def test_anything_that_could_hide_or_blur_a_pin_is_an_error(line: str) -> None:
    with pytest.raises(pin.PinError):
        pin.scan_workflow(_workflow(line), "w.yml")


def test_a_second_workflow_pin_is_collected(tmp_path: Path) -> None:
    (tmp_path / "a.yml").write_text(_workflow(f"    uses: {PIN}"))
    (tmp_path / "b.yml").write_text(_workflow(f"    uses: {USES}@{OTHER} # v0.2.0"))
    assert pin.scan_workflows(tmp_path) == [(OTHER, "v0.2.0"), (SHA, "v0.1.0")]


def test_a_yaml_suffix_workflow_is_scanned_too(tmp_path: Path) -> None:
    (tmp_path / "a.yml").write_text(_workflow(f"    uses: {PIN}"))
    (tmp_path / "b.yaml").write_text(_workflow(f"    uses: {USES}@{OTHER} # v0.1.0"))
    assert pin.scan_workflows(tmp_path) == [(OTHER, "v0.1.0"), (SHA, "v0.1.0")]
    (tmp_path / "c.YAML").write_text(_workflow(f"    uses: '{PIN}'"))
    with pytest.raises(pin.PinError):
        pin.scan_workflows(tmp_path)


def test_a_bare_carriage_return_in_a_workflow_file_is_rejected(tmp_path: Path) -> None:
    # Written as bytes: a bare CR must reach the checker unchanged, not be turned into LF on read.
    (tmp_path / "a.yml").write_bytes(f"on: push\njobs:\n  a:\n    steps:\n      - run: echo hi\r      uses: {PIN}\n".encode())
    with pytest.raises(pin.PinError, match="carriage return"):
        pin.scan_workflows(tmp_path)


def test_a_workflow_file_that_is_not_utf8_still_fails(tmp_path: Path) -> None:
    (tmp_path / "a.yml").write_bytes(b"\xff\xfe" + _workflow(f"    uses: {PIN}").encode("utf-8"))
    with pytest.raises(UnicodeDecodeError):
        pin.scan_workflows(tmp_path)


def test_this_repositorys_workflows_have_only_readable_pins() -> None:
    pins = pin.scan_workflows()
    assert pins
    assert all(re.fullmatch(r"[0-9a-f]{40}", sha) for sha, _ in pins)


def _job() -> dict[str, object]:
    document = yaml.safe_load((ROOT / ".github" / "workflows" / "ci.yml").read_text())
    job = document["jobs"]["automation-pin"]
    assert isinstance(job, dict)
    return job


def test_ci_has_the_caller_owned_automation_pin_job() -> None:
    job = _job()
    assert job["name"] == "Automation pin"
    assert job["runs-on"] == "ubuntu-24.04"
    assert "uses" not in job
    assert "secrets" not in job
    assert "needs" not in job
    assert job["permissions"] == {"contents": "read"}
    checkout, verify = job["steps"]
    assert checkout["uses"] == CHECKOUT
    assert checkout["with"] == {"persist-credentials": False}
    assert verify == {"run": "python3 -I -B scripts/verify-automation-pin.py"}
    source = (ROOT / ".github" / "workflows" / "ci.yml").read_text()
    reusable = yaml.safe_load(source)["jobs"]["required"]["with"]
    assert not any("verify-automation-pin" in str(value) for value in reusable.values())


def test_hygiene_fetch_verifies_the_pin_before_fetching() -> None:
    justfile = (ROOT / "Justfile").read_text()
    verify = justfile.index('scripts/verify-automation-pin.py --require "$pin"')
    assert verify < justfile.index("fetch --quiet --depth=1")
    assert verify > justfile.index("== --fetch")


def test_codeowners_covers_the_workflows_and_the_verifier() -> None:
    owners = (ROOT / ".github" / "CODEOWNERS").read_text()
    assert re.search(r"^/\.github/workflows/\s+@\S+", owners, re.MULTILINE)
    assert re.search(r"^/scripts/verify-automation-pin\.py\s+@\S+", owners, re.MULTILINE)
