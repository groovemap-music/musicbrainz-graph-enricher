"""Static regression tests for the repository-owned runtime image."""

import re
import shlex
from pathlib import Path


ROOT = Path(__file__).parent.parent
DOCKERFILE = (ROOT / "Dockerfile").read_text()
SENSITIVE_ENV = re.compile(r"(?:PASSWORD|USERNAME|SECRET|TOKEN|CREDENTIAL|PRIVATE_KEY)(?:$|_)")


def _instructions() -> list[str]:
    instructions: list[str] = []
    parts: list[str] = []
    for raw_line in DOCKERFILE.splitlines():
        line = raw_line.strip()
        if not parts and (not line or line.startswith("#")):
            continue
        continued = line.endswith("\\")
        parts.append(line.removesuffix("\\").rstrip())
        if not continued:
            instructions.append(" ".join(parts))
            parts.clear()
    return instructions


def test_image_metadata_uses_repository_name() -> None:
    assert 'org.opencontainers.image.title="musicbrainz-graph-enricher"' in DOCKERFILE
    assert "github.com/groovemap-music/musicbrainz-graph-enricher" in DOCKERFILE


def test_runtime_user_is_numeric_and_non_root() -> None:
    users = [line.removeprefix("USER ") for line in _instructions() if line.startswith("USER ")]
    assert users
    assert users[-1] in {"1000:1000", "${UID}:${GID}"}


def test_healthcheck_uses_exec_form() -> None:
    healthchecks = [line for line in _instructions() if line.startswith("HEALTHCHECK ")]
    assert healthchecks
    assert 'CMD ["' in healthchecks[0]


def test_image_does_not_persist_credential_placeholders() -> None:
    for instruction in _instructions():
        if instruction.startswith("ENV "):
            keys = (assignment.split("=", 1)[0] for assignment in shlex.split(instruction.removeprefix("ENV ")))
            assert not [key for key in keys if SENSITIVE_ENV.search(key)]


def test_dependencies_are_installed_from_the_hashed_lock_export() -> None:
    installs = [command.strip() for line in _instructions() if line.startswith("RUN ") for command in line.split("&&")]
    installs = [command.removeprefix("RUN ") for command in installs if "uv pip install" in command]

    assert installs == [
        # Third-party distributions: hashed, and wheels only, so no sdist build backend is fetched.
        "uv pip install --no-config --python /app/.venv/bin/python --require-hashes --only-binary :all: --requirements /wheels/requirements.txt",
        # The two first-party wheels, staged by prepare-runtime-wheel; neither may pull anything in.
        "uv pip install --no-config --python /app/.venv/bin/python --no-deps /wheels/*.whl",
    ]
    assert "uv pip check --python /app/.venv/bin/python" in DOCKERFILE


def test_image_build_copies_no_project_sources() -> None:
    copies = [line.removeprefix("COPY ") for line in _instructions() if line.startswith("COPY ")]
    # Only staged artifacts and the lock export reach the builder; nothing is built from source.
    # Stage-to-stage copies (--from=builder) move the built venv, not project sources.
    # Other flags such as --chown= are not operands, so drop them before checking.
    for copy in (copy for copy in copies if "--from=" not in copy):
        operands = [token for token in copy.split() if not token.startswith("--")]
        sources = operands[:-1]
        assert all(source.startswith(".build/") for source in sources), copy
    assert ".build/requirements.txt /wheels/" in copies
    assert ".build/runtime/*.whl .build/project/*.whl /wheels/" in copies
    assert "build-backend" not in DOCKERFILE
    assert "hatchling" not in DOCKERFILE


def test_project_wheel_is_staged_for_the_image() -> None:
    script = (ROOT / "scripts" / "prepare-runtime-wheel.sh").read_text()
    assert "mkdir -p .build/runtime .build/project" in script
    assert "find .build/runtime .build/project -type f -name '*.whl' -delete" in script
    assert "uv build --wheel --out-dir .build/project ." in script


def test_lock_export_is_frozen_and_keeps_hashes() -> None:
    script = (ROOT / "scripts" / "prepare-runtime-wheel.sh").read_text()
    export = script[script.index("uv export") :].replace("\\\n", " ").splitlines()[0].split()

    for flag in ("--frozen", "--no-dev", "--no-emit-project"):
        assert flag in export
    assert export[export.index("--output-file") + 1] == ".build/requirements.txt"
    assert "--no-hashes" not in export


def test_image_recipe_holds_the_built_image_to_the_lock() -> None:
    justfile = (ROOT / "Justfile").read_text()
    recipe = justfile.split("\nimage: prepare-runtime-wheel\n", 1)[1].split("\n\n", 1)[0]

    assert "just image-deps-check" in recipe


def test_install_check_installs_exactly_what_the_image_installs() -> None:
    """install-check runs the Dockerfile's install commands, against the same staged inputs."""
    image = [command.strip().removeprefix("RUN ") for line in _instructions() if line.startswith("RUN ") for command in line.split("&&")]
    image = [command for command in image if command.startswith(("uv pip install", "uv pip check"))]
    staged = {
        "/app/.venv/bin/python": '"${venv_python}"',
        "/wheels/requirements.txt": ".build/requirements.txt",
        "/wheels/*.whl": '"${first_party[@]}"',
    }
    for image_path, local in staged.items():
        image = [command.replace(image_path, local) for command in image]
    script = (ROOT / "scripts" / "install-check.sh").read_text()
    local = [line.strip() for line in script.splitlines() if line.strip().startswith(("uv pip install", "uv pip check"))]

    assert local == image
    assert "first_party=(.build/runtime/*.whl .build/project/*.whl)" in script
    assert "dist/" not in script


def test_install_check_fails_on_any_drift_from_the_lock() -> None:
    script = (ROOT / "scripts" / "install-check.sh").read_text()

    assert script.rstrip().endswith('uv run python scripts/check-image-deps.py --python "${venv_python}"')
    assert "set -euo pipefail" in script
