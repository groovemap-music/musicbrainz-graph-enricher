"""Fail when spike code or its captured data reappears in the service tree.

The tag-mapping spike lives in the design repository (docs/spikes/mb-tag-mapping). Spikes
are evidence, not service code: they must not ship inside this repository.
"""

import subprocess
import sys
from pathlib import Path, PurePosixPath


ROOT = Path(__file__).resolve().parents[1]


def is_spike(path: str) -> bool:
    """Return whether a repository-relative path is spike material."""
    p = PurePosixPath(path)
    if p.parts[0] == "spikes":
        return True
    if p.parts[0] == "scripts" and len(p.parts) == 2 and p.name.startswith("spike_"):
        return True
    return p.parts[0] == "tests" and p.name.startswith("test_") and "spike" in p.name


def tree_files(root: Path) -> list[str]:
    """List tracked and untracked-but-not-ignored files under root."""
    out = subprocess.run(  # noqa: S603
        ["git", "-C", str(root), "ls-files", "--cached", "--others", "--exclude-standard", "-z"],  # noqa: S607
        check=True,
        capture_output=True,
        text=True,
    ).stdout
    return [name for name in out.split("\0") if name and (root / name).exists()]


def find_spikes(root: Path) -> list[str]:
    """Return the spike paths present under root."""
    return sorted(name for name in tree_files(root) if is_spike(name))


def main(argv: list[str]) -> int:
    """Report spike files and return a process exit status."""
    found = find_spikes(Path(argv[1]) if len(argv) > 1 else ROOT)
    if found:
        print("spike files are not allowed in the service tree (they live in the design repository):")
        for name in found:
            print(f"  {name}")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
