#!/usr/bin/env bash
set -euo pipefail

# The release ships the image, not Python distributions: the wheel and sdist depend on
# groovemap-runtime, which no index serves, so they are not release evidence. dist/ holds only what
# the release workflow attaches and attests: provenance of the image inputs, the SBOM, the
# third-party notices, and their checksums.
rm -rf -- dist
mkdir dist
uv run cyclonedx-py environment --output-file dist/sbom.json
uv run pip-licenses --format=json --output-file=dist/THIRD_PARTY_NOTICES.json
uv run python scripts/write-build-provenance.py
(
  cd dist
  shasum -a 256 provenance.json sbom.json THIRD_PARTY_NOTICES.json > SHA256SUMS
)
test -s dist/SHA256SUMS
test -s dist/sbom.json
test -s dist/THIRD_PARTY_NOTICES.json
test -s dist/provenance.json
