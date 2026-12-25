set shell := ["bash", "-euo", "pipefail", "-c"]

default:
    @just --list

setup:
    just hygiene --fetch
    uv sync --dev --frozen

source-check: format-check lint contract-check tree-check

format-check:
    uv run ruff format --check .

lint:
    uv run ruff check .

contract-check:
    uv run python scripts/check-contracts.py

tree-check:
    uv run python scripts/check-service-tree.py

secret-scan:
    gitleaks git --redact --no-banner
    gitleaks dir . --redact --no-banner

check: source-check typecheck coverage secret-scan build install-check license-check bump-preview && (hygiene "--base" "origin/main")

# CI's required publication-hygiene step, at the revision this repository pins reusable-ci.yml to.
hygiene *args:
    #!/usr/bin/env bash
    set -euo pipefail
    set -- {{args}}
    pin="$(find .github/workflows -type f \( -name '*.yml' -o -name '*.yaml' \) -exec cat {} + | sed -nE 's#^[[:space:]]*(-[[:space:]]+)?uses:[[:space:]]*groovemap-music/automation/\.github/workflows/reusable-ci\.yml@([^[:space:]]+).*#\2#p' | sort -u)"
    if [[ ! "$pin" =~ ^[0-9a-f]{40}$ ]]; then
      echo "ERROR .github/workflows/*.yml must pin reusable-ci.yml to exactly one full commit SHA" >&2
      exit 2
    fi
    cache="$(git rev-parse --git-common-dir)/publication-hygiene"
    script="$cache/$pin.py"
    if [[ "${1:-}" == --fetch ]]; then
      # Refuse to fetch or run automation code unless the pin is the commit its # vX.Y.Z tag peels to.
      python3 -I -B scripts/verify-automation-pin.py --require "$pin"
      if [[ ! -s "$script" ]]; then
        mkdir -p "$cache"
        work="$(mktemp -d "$cache/fetch.XXXXXX")"
        trap 'rm -rf "$work"' EXIT
        git init --quiet --bare "$work/source"
        git --git-dir="$work/source" fetch --quiet --depth=1 --no-tags https://github.com/groovemap-music/automation.git "$pin"
        git --git-dir="$work/source" show "$pin:scripts/publication-hygiene.py" > "$work/script.py"
        mv "$work/script.py" "$script"
      fi
      exit 0
    fi
    if [[ ! -s "$script" ]]; then
      echo "ERROR publication hygiene for $pin is not fetched; run: just hygiene --fetch" >&2
      exit 2
    fi
    exec python3 -I -B "$script" "$@"

format:
    uv run ruff format .
    uv run ruff check --fix .

typecheck:
    uv run mypy

test:
    uv run pytest -m "not integration" --cov=brainzgraphinator --cov-report=term-missing --cov-report=xml

# Starts and removes a disposable, loopback-only Neo4j container.
test-integration:
    bash scripts/test-integration.sh

coverage: test

build:
    uv build --out-dir dist --clear

# Installs the image's exact inputs (hashed lock export + staged first-party wheels) into a throwaway
# venv and fails if it differs from uv.lock by one version.
install-check:
    bash scripts/install-check.sh

license-check:
    uv run python scripts/check-license.py
    uv run pip-licenses --fail-on "GPL-2.0-only;GPL-3.0-only;AGPL-3.0-only"

audit:
    uv run pip-audit

prepare-runtime-wheel:
    bash scripts/prepare-runtime-wheel.sh

image: prepare-runtime-wheel
    bash scripts/build-image.sh
    docker run --rm --entrypoint /app/.venv/bin/python musicbrainz-graph-enricher:local -c 'import brainzgraphinator.brainzgraphinator'
    test "$(docker run --rm --entrypoint /usr/bin/id musicbrainz-graph-enricher:local -u):$(docker run --rm --entrypoint /usr/bin/id musicbrainz-graph-enricher:local -g)" = "1000:1000"
    just image-deps-check

# The built image's installed distributions must be exactly the set uv.lock pins.
image-deps-check:
    uv run python scripts/check-image-deps.py musicbrainz-graph-enricher:local

bump-preview:
    uv run python scripts/check_bump_preview.py

# Update local version metadata and changelog only; do not commit, tag, push, or publish.
# The wrapper keeps hand-written Unreleased notes under "### Release notes" (vendored unmodified from
# groovemap-music/automation scripts/bump_keeping_release_notes.py at d55ef787d397054b781473162aa6d475a9f376d9).
bump:
    uv run python scripts/bump_keeping_release_notes.py
    uv lock

release-dry-run: check
    bash scripts/release-dry-run.sh

# Seeds two Artist nodes and publishes one fixture event against throwaway local containers.
# Pulls no images; see scripts/demo.sh for the image overrides.
demo:
    bash scripts/demo.sh
