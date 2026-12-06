"""Static contracts for immutable, fail-closed repository automation."""

import hashlib
import json
import re
from pathlib import Path


ROOT = Path(__file__).parent.parent
AUTOMATION_CI_REVISION = "233a6a1d2c29f8c8fe6a7c36b19dc385936a044c"
AUTOMATION_RELEASE_REVISION = "233a6a1d2c29f8c8fe6a7c36b19dc385936a044c"
PYTHON_LIBRARIES_REVISION = "c440b6f8c23850ab20eb2851d4603cb63a58ce91"
# Recipes beyond the shared capability vocabulary (automation docs/justfile-contract.md, "Repository-specific extensions").
REPOSITORY_EXTENSIONS = frozenset({"hygiene"})
# The publication-hygiene recipe copied unchanged from automation docs/interfaces.md ("Run publication hygiene locally").
# Changing it means re-copying the documented block, not editing this one.
HYGIENE_RECIPE_SHA256 = "0b09f84286a595276841a08ab99f3572495ce9f69f1b605807d60a9b91c063a6"


def test_reusable_workflows_are_immutably_pinned() -> None:
    expected = {
        "ci.yml": ("reusable-ci.yml", AUTOMATION_CI_REVISION),
        "release.yml": ("reusable-release.yml", AUTOMATION_RELEASE_REVISION),
    }
    for name, (reusable_name, revision) in expected.items():
        workflow = (ROOT / ".github" / "workflows" / name).read_text()
        refs = re.findall(
            rf"uses: groovemap-music/automation/\.github/workflows/{reusable_name}@([^\s]+)",
            workflow,
        )
        assert refs == [revision]
        assert "groovemap-music/.github/" not in workflow
        assert "secrets: inherit" not in workflow


def test_dependabot_pull_requests_run_the_ordinary_required_ci_graph() -> None:
    workflow = (ROOT / ".github" / "workflows" / "ci.yml").read_text()

    assert "pull_request:" in workflow
    assert "schedule:" in workflow
    assert "workflow_dispatch:" in workflow
    jobs = workflow.split("jobs:\n", 1)[1]
    assert len(re.findall(r"^  [a-zA-Z0-9_-]+:\s*$", jobs, re.MULTILINE)) == 1
    assert "jobs:\n  required:" in workflow
    assert "github.actor" not in workflow.lower()
    assert "dependabot" not in workflow.lower()
    assert "fallback-command" not in workflow
    assert "if:" not in workflow.lower()

    for fragment in (
        "language: python",
        "setup-command: just setup",
        "check-command: just check",
        "coverage-command: just coverage",
        "audit-command: just audit",
        "license-command: just license-check",
        "secret-scan-command: just secret-scan",
        "package-command: just build",
        "install-command: just install-check",
        "image-command: just image",
        "integration-command: just test-integration",
        "coverage-files: coverage.xml",
        "upload-codecov: true",
        "CODECOV_TOKEN: ${{ secrets.CODECOV_TOKEN }}",
    ):
        assert fragment in workflow

    for marker in (
        "requires-private-library",
        "private-library-client-id",
        "private-library-revision",
        "private_library_private_key",
        "groovemap_ci_app_client_id",
        "groovemap_ci_app_private_key",
    ):
        assert marker not in workflow.lower()

    pyproject = (ROOT / "pyproject.toml").read_text()
    assert "https://github.com/groovemap-music/python-libraries.git" in pyproject
    assert PYTHON_LIBRARIES_REVISION in pyproject


def test_release_is_tag_only_attested_and_repository_named() -> None:
    workflow = (ROOT / ".github" / "workflows" / "release.yml").read_text()

    assert re.search(r'on:\s*\n  push:\s*\n    tags: \["v\*"\]', workflow)
    assert "workflow_dispatch:" not in workflow
    assert "schedule:" not in workflow
    assert "branches:" not in workflow
    assert "attestations: write" in workflow
    assert "id-token: write" in workflow
    assert "packages: write" in workflow
    assert "repository-name: musicbrainz-graph-enricher" in workflow
    assert "release-command: just release-dry-run" in workflow
    assert "publish-image: true" in workflow
    assert "prepare-image-command: just prepare-runtime-wheel" in workflow
    assert re.findall(r"^\s+platforms: (.+)$", workflow, re.MULTILINE) == ["linux/amd64,linux/arm64"]
    assert "arm64-runner:" not in workflow
    assert "latest" not in workflow.lower()
    for marker in (
        "requires-private-library",
        "private-library-client-id",
        "private-library-revision",
        "private_library_private_key",
        "groovemap_ci_app_client_id",
        "groovemap_ci_app_private_key",
    ):
        assert marker not in workflow.lower()


def test_public_library_cutover_is_documented_as_complete() -> None:
    documents = (
        ROOT / "README.md",
        ROOT / "docs" / "release-compliance.md",
    )
    for path in documents:
        text = path.read_text()
        normalized = " ".join(text.split())
        assert "**Public-library cutover: complete.**" in text
        assert "without private-package credentials" in normalized

    readme = documents[0].read_text()
    assert "public `groovemap-music/python-libraries` repository" in readme
    assert "While that dependency is private" not in readme
    assert "GitHub App provides short-lived read access" not in readme


def test_required_regression_suites_remain_in_the_full_gate() -> None:
    expected_tests = {
        "tests/test_shutdown_delivery_churn.py": (
            "test_shutdown_guard_leaves_repeated_deliveries_unsettled",
            "test_shutdown_cancels_every_consumer_before_connection_close",
        ),
        "tests/test_brainzgraphinator.py": (
            "test_on_data_message_neo4j_error_requeues",
            "test_driver_unavailable_is_transient",
        ),
    }
    for relative_path, test_names in expected_tests.items():
        source = (ROOT / relative_path).read_text()
        for test_name in test_names:
            assert f"def {test_name}(" in source


def test_real_neo4j_lane_is_pinned_disposable_and_credential_free() -> None:
    contract = json.loads((ROOT / "contracts" / "integration-testing" / "v1" / "contract.json").read_text())
    image = contract["database"]["image"]
    script = (ROOT / "scripts" / "test-integration.sh").read_text()
    justfile = (ROOT / "Justfile").read_text()

    assert image == "neo4j:2026-community@sha256:dbc377fb9cd8fe8dabc19d3041b197d5ca0ef8bae514cea175b8df265e5b7a76"
    assert image in script
    assert "--publish 127.0.0.1::7687" in script
    assert "trap cleanup EXIT" in script
    assert 'docker rm --force --volumes "${container}"' in script
    assert "NEO4J_INTEGRATION_PASSWORD" in script
    assert "test-integration:\n    bash scripts/test-integration.sh" in justfile
    assert 'pytest -m "not integration"' in justfile


def test_neo4j_scripts_remove_their_anonymous_volumes_on_cleanup() -> None:
    # `docker rm --force` alone keeps the container's anonymous volumes; every disposable Neo4j
    # script must pass --volumes so repeated runs do not fill the host disk.
    for name in ("test-integration.sh", "bench-batching.sh", "bench-contention.sh"):
        script = (ROOT / "scripts" / name).read_text()
        assert "trap cleanup EXIT" in script, name
        assert 'docker rm --force --volumes "${container}"' in script, name


def test_publication_hygiene_is_a_declared_extension_wired_into_setup_and_check() -> None:
    justfile = (ROOT / "Justfile").read_text()

    for name in REPOSITORY_EXTENSIONS:
        assert re.search(rf"^{re.escape(name)} \*args:$", justfile, re.MULTILINE), name

    setup = justfile.split("\nsetup:\n", 1)[1].split("\n\n", 1)[0]
    assert setup.splitlines()[0] == "    just hygiene --fetch"
    check_line = next(line for line in justfile.splitlines() if line.startswith("check:"))
    assert check_line.endswith(' && (hygiene "--base" "origin/main")')
    assert "--fetch" not in check_line

    start = justfile.index("# CI's required publication-hygiene step")
    block = justfile[start : justfile.index("\nformat:\n", start)].rstrip("\n") + "\n"
    assert hashlib.sha256(block.encode()).hexdigest() == HYGIENE_RECIPE_SHA256


def test_no_renovate_or_legacy_claude_workflow_exists() -> None:
    repository_paths = [path.relative_to(ROOT).as_posix().lower() for path in ROOT.rglob("*") if path.is_file()]
    assert not any("renovate" in path for path in repository_paths)
    assert not any(path.startswith(".github/workflows/claude") for path in repository_paths)
