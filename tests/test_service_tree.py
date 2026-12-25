"""The service tree carries no spike material (it lives in the design repository)."""

import importlib.util
import subprocess
from pathlib import Path

import pytest


ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("check_service_tree", ROOT / "scripts/check-service-tree.py")
assert spec is not None
assert spec.loader is not None
check = importlib.util.module_from_spec(spec)
spec.loader.exec_module(check)


def test_service_tree_has_no_spike_files() -> None:
    assert check.find_spikes(ROOT) == []


@pytest.mark.parametrize(
    "relative",
    [
        "spikes/tag-mapping/common.py",
        "spikes/tag-mapping/data/captures/claude_cache.json",
        "scripts/spike_tag_mapping.py",
        "tests/test_tag_mapping_spike.py",
    ],
)
def test_reappearing_spike_file_fails_the_check(tmp_path: Path, relative: str) -> None:
    subprocess.run(["git", "init", "-q", str(tmp_path)], check=True)  # noqa: S603, S607
    (tmp_path / "brainzgraphinator").mkdir()
    (tmp_path / "brainzgraphinator/ok.py").write_text("x = 1\n")
    assert check.main(["check", str(tmp_path)]) == 0
    target = tmp_path / relative
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text("x = 1\n")
    assert check.main(["check", str(tmp_path)]) == 1
    assert check.find_spikes(tmp_path) == [relative]
