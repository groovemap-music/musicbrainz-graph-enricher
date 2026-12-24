#!/usr/bin/env bash
set -euo pipefail

# Install exactly what the image installs, the way the Dockerfile installs it: the hash-pinned,
# wheels-only export of uv.lock, then the two staged first-party wheels without dependency
# resolution. Nothing here resolves a version, so the venv holds the set that ships, and
# check-image-deps.py fails if any installed version differs from uv.lock.
# tests/test_dockerfile_contract.py keeps these commands identical to the Dockerfile's.
bash scripts/prepare-runtime-wheel.sh
enricher_tmp="$(mktemp -d)"
trap 'rm -rf "${enricher_tmp}"' EXIT
venv_python="${enricher_tmp}/venv/bin/python"
shopt -s nullglob
first_party=(.build/runtime/*.whl .build/project/*.whl)
shopt -u nullglob
if [[ "${#first_party[@]}" -ne 2 ]]; then
  echo "expected exactly two staged first-party wheels, found ${#first_party[@]}" >&2
  exit 2
fi

uv venv --quiet "${enricher_tmp}/venv"
uv pip install --no-config --python "${venv_python}" --require-hashes --only-binary :all: --requirements .build/requirements.txt
uv pip install --no-config --python "${venv_python}" --no-deps "${first_party[@]}"
uv pip check --python "${venv_python}"
"${venv_python}" -I -c 'import brainzgraphinator.brainzgraphinator; import brainzgraphinator.config'
uv run python scripts/check-image-deps.py --python "${venv_python}"
