"""Write non-publishing build metadata for the local release candidate.

The release ships the container image, so the provenance names what the image is built from: the
tagged commit, the lock and Dockerfile it installs through, and the pinned groovemap-runtime
revision. The registry attests the image itself; this file binds those inputs to the tag.
"""

import json
import shutil
import subprocess
import sys
import tomllib
from hashlib import sha256
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
DIST = ROOT / "dist"
IMAGE_INPUTS = ("Dockerfile", "uv.lock")


def digest(path: Path) -> str:
    """Return the hexadecimal SHA-256 digest for a file."""
    return sha256(path.read_bytes()).hexdigest()


def provenance(commit: str) -> dict[str, object]:
    """Return the provenance record for the image built from this tree at ``commit``."""
    pyproject = tomllib.loads((ROOT / "pyproject.toml").read_text())
    runtime = pyproject["tool"]["uv"]["sources"]["groovemap-runtime"]
    return {
        "builder": "scripts/release-dry-run.sh",
        "commit": commit,
        "image": {
            "name": "ghcr.io/groovemap-music/musicbrainz-graph-enricher",
            "version": pyproject["project"]["version"],
            "inputs": [{"name": name, "sha256": digest(ROOT / name)} for name in IMAGE_INPUTS],
            "groovemap-runtime": {"git": runtime["git"], "rev": runtime["rev"]},
        },
        "python": sys.version.split()[0],
        "repository": "https://github.com/groovemap-music/musicbrainz-graph-enricher",
    }


def main() -> None:
    git = shutil.which("git")
    if git is None:
        raise RuntimeError("git is required to write build provenance")
    commit = subprocess.run(  # noqa: S603 -- executable is resolved from the operator's PATH
        [git, "rev-parse", "HEAD"],
        cwd=ROOT,
        capture_output=True,
        check=True,
        text=True,
        timeout=10,
    ).stdout.strip()
    DIST.mkdir(exist_ok=True)
    (DIST / "provenance.json").write_text(json.dumps(provenance(commit), indent=2, sort_keys=True) + "\n")


if __name__ == "__main__":
    main()
