"""The release attaches only artifacts that someone can use on their own.

A wheel or sdist is only useful if it installs from an index by itself. This project depends on
groovemap-runtime, which `[tool.uv.sources]` pins to a git commit and no index serves, so its
distributions cannot be installed alone. The release workflow must not attach them until every
runtime dependency resolves from an index.
"""

import importlib.util
import json
import re
import tomllib
from fnmatch import fnmatch
from hashlib import sha256
from pathlib import Path

import pytest
import yaml


ROOT = Path(__file__).parent.parent
DISTRIBUTION_PATTERNS = ("*.whl", "*.tar.gz", "*.zip", "*.egg")
REQUIREMENT_NAME = re.compile(r"^\s*([A-Za-z0-9][A-Za-z0-9._-]*)")

SPEC = importlib.util.spec_from_file_location("write_build_provenance", ROOT / "scripts" / "write-build-provenance.py")
assert SPEC and SPEC.loader
provenance = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(provenance)


def normalize(name: str) -> str:
    return re.sub(r"[-_.]+", "-", name).lower()


def attached_paths(workflow: str) -> list[str]:
    """Return the `artifact-path` entries the release job passes to the reusable release."""
    document = yaml.safe_load(workflow)
    value = document["jobs"]["release"]["with"]["artifact-path"]
    return [line.strip() for line in value.splitlines() if line.strip()]


def attached_distributions(paths: list[str]) -> list[str]:
    """Return the attached paths that name a Python distribution."""
    return [path for path in paths if any(fnmatch(Path(path).name, pattern) for pattern in DISTRIBUTION_PATTERNS)]


def unindexed_dependencies(pyproject: dict[str, object]) -> list[str]:
    """Return runtime dependencies that uv takes from a non-index source (git, path, url)."""
    project = pyproject["project"]
    assert isinstance(project, dict)
    names = {normalize(match[1]) for requirement in project["dependencies"] if (match := REQUIREMENT_NAME.match(requirement))}
    sources = pyproject.get("tool", {}).get("uv", {}).get("sources", {})  # type: ignore[attr-defined]
    return sorted(normalize(name) for name, source in sources.items() if normalize(name) in names and "index" not in source)


def standalone_violations(workflow: str, pyproject: dict[str, object]) -> list[str]:
    distributions = attached_distributions(attached_paths(workflow))
    unindexed = unindexed_dependencies(pyproject)
    if distributions and unindexed:
        return [f"{path} is attached but requires {', '.join(unindexed)}, which no index serves" for path in distributions]
    return []


def repository_pyproject() -> dict[str, object]:
    return tomllib.loads((ROOT / "pyproject.toml").read_text())


def release_workflow() -> str:
    return (ROOT / ".github" / "workflows" / "release.yml").read_text()


def test_release_attaches_no_distribution_that_cannot_be_installed_on_its_own() -> None:
    assert standalone_violations(release_workflow(), repository_pyproject()) == []


def test_groovemap_runtime_is_still_unindexed_so_the_check_is_not_vacuous() -> None:
    assert unindexed_dependencies(repository_pyproject()) == ["groovemap-runtime"]


@pytest.mark.parametrize("pattern", ["dist/*.whl", "dist/*.tar.gz"])
def test_attaching_a_distribution_with_an_unindexed_dependency_fails(pattern: str) -> None:
    workflow = release_workflow().replace("        dist/provenance.json\n", f"        {pattern}\n        dist/provenance.json\n")

    assert standalone_violations(workflow, repository_pyproject()) == [
        f"{pattern} is attached but requires groovemap-runtime, which no index serves",
    ]


def test_a_distribution_is_allowed_once_every_dependency_comes_from_an_index() -> None:
    pyproject = repository_pyproject()
    published = {**pyproject, "tool": {"uv": {"sources": {}}}}
    workflow = release_workflow().replace("        dist/provenance.json\n", "        dist/*.whl\n        dist/provenance.json\n")

    assert standalone_violations(workflow, published) == []


def test_an_index_source_counts_as_indexed() -> None:
    pyproject = {
        "project": {"dependencies": ["groovemap-runtime[neo4j]==0.1.0"]},
        "tool": {"uv": {"sources": {"groovemap-runtime": {"index": "groovemap"}}}},
    }

    assert unindexed_dependencies(pyproject) == []


def test_release_dry_run_checksums_exactly_the_attached_evidence() -> None:
    script = (ROOT / "scripts" / "release-dry-run.sh").read_text()

    assert "uv build" not in script
    assert "shasum -a 256 provenance.json sbom.json THIRD_PARTY_NOTICES.json > SHA256SUMS" in script
    assert attached_paths(release_workflow()) == ["dist/provenance.json"]


def test_provenance_names_the_image_inputs() -> None:
    record = provenance.provenance("0" * 40)
    pyproject = repository_pyproject()

    assert record["commit"] == "0" * 40
    image = record["image"]
    assert image["name"] == "ghcr.io/groovemap-music/musicbrainz-graph-enricher"
    assert image["version"] == pyproject["project"]["version"]  # type: ignore[index]
    assert image["inputs"] == [
        {"name": "Dockerfile", "sha256": sha256((ROOT / "Dockerfile").read_bytes()).hexdigest()},
        {"name": "uv.lock", "sha256": sha256((ROOT / "uv.lock").read_bytes()).hexdigest()},
    ]
    assert image["groovemap-runtime"] == pyproject["tool"]["uv"]["sources"]["groovemap-runtime"]  # type: ignore[index]
    assert "artifacts" not in record
    json.dumps(record)
