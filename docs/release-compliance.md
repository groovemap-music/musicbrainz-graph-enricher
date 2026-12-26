# Release compliance

The repository gate is credential-free and does not contact a deployment. `just check`
verifies formatting, linting, types, tests and coverage, promoted catalog and schema contracts,
immutable automation, publication hygiene (committed bytecode and local home paths, scanned by the
same pinned script the reusable CI runs), package construction and installation, MIT metadata,
complete Git and worktree secret scans, and version consistency. `just setup` fetches that pinned
script (`just hygiene --fetch`); `just check` runs it offline. `just audit` adds the current
network-backed Python vulnerability audit.

The reusable CI graph also runs `just test-integration`, the explicit service-backed lane
defined by `contracts/integration-testing/v1/contract.json`. It needs no repository secret: the
runner starts pinned image
`neo4j:2026-community@sha256:dbc377fb9cd8fe8dabc19d3041b197d5ca0ef8bae514cea175b8df265e5b7a76`
with disposable local credentials, publishes only a random loopback Bolt port, and removes the
container after the tests. The default `just check` remains network- and service-free.

`just image` builds the repository-named `musicbrainz-graph-enricher:local` image. Its dependencies come
from a hashed export of `uv.lock`, installed as prebuilt wheels only, and the two first-party wheels
(this project and `groovemap-runtime`) that `just prepare-runtime-wheel` builds and stages, so the
image build fetches no build backend. It then
verifies the installed service import and the numeric non-root runtime identity, and `just
image-deps-check` verifies that the image holds exactly the distributions `uv.lock` pins. `just
install-check` (part of `just check`, no Docker needed) runs the Dockerfile's install commands on the
same staged inputs in a throwaway venv, runs `uv pip check` and the service import, and fails if the
venv differs from `uv.lock` by a single version; `tests/test_dockerfile_contract.py` keeps its commands
identical to the Dockerfile's. `just release-dry-run` produces local checksums, an SBOM, third-party
notices, and provenance without creating a tag, upload, release, or repository setting.

The release is the image. The workflow attaches and attests only `dist/provenance.json` (the tagged
commit, the `Dockerfile` and `uv.lock` digests, and the pinned `groovemap-runtime` revision) with the
checksums, SBOM, and notices. It attaches no wheel or sdist: both require `groovemap-runtime`, which
`[tool.uv.sources]` takes from a git commit and no index serves, so neither installs on its own.
`tests/test_release_artifacts.py` fails if `artifact-path` names a Python distribution while any runtime
dependency still comes from a non-index source. Attaching the wheel again needs `groovemap-runtime`
published to an index first, which is an operator decision.

The thin workflow callers pin `groovemap-music/automation` as `@<forty-character commit SHA> # vX.Y.Z`,
for example `@8e00573c94eac5e4f9a5cad6b989b51f6572fde5 # v0.1.0`. The SHA is the commit that the
annotated automation tag dereferences to; the comment names the tag. Dependabot's github-actions
updates read the comment to move the pin release by release. `just hygiene` reads only the bare SHA,
which the trailing comment does not change. `tests/test_automation_contract.py` checks this shape, not
a fixed SHA, so each bump keeps the check green.

That shape does not prove the SHA is the release the comment names, so `scripts/verify-automation-pin.py`
binds them. It reads every pin in `.github/workflows/*.yml` and `*.yaml`, then asks `groovemap-music/automation`'s own
tags (`git ls-remote` of `refs/tags/vX.Y.Z` and `refs/tags/vX.Y.Z^{}`) which commit the tag peels to, and
fails unless that is the pinned SHA. It never resolves the SHA itself, because GitHub also resolves
fork-network commits. It fails closed on any line it cannot read as a pin, including backslashes,
carriage returns, and quoted, flow, anchored, or multi-line `uses:` syntax.

- `just hygiene --fetch` (so `just setup`) runs it first and refuses to fetch or run automation code
  for a pin that is not its tag's commit. `just check` stays offline.
- The `Automation pin` job in `ci.yml` runs it on every pull request, outside the reusable workflow, with
  `contents: read`, no secrets, and no setup or check command.
- **Operator action:** add `Automation pin` as a required status check in the repository ruleset. A job
  that is not required does not block a merge.
- `.github/CODEOWNERS` covers `.github/workflows/` and the verifier.
- Background: automation's `docs/interfaces.md`, "Verifying that a pin is the release it names".

A version-tag release publishes one multi-platform image index for `linux/amd64` and
`linux/arm64`. Each platform builds on a native runner, which runs only `just setup` and `just
prepare-runtime-wheel` before the image build (`just setup` also fetches the pinned publication-hygiene script), so the Dockerfile must not copy anything that
`just release-dry-run` produces. Deployments pin the index digest, so each host pulls its native
image.

The CI caller pins the organization Automation workflows to an immutable commit.
**Public-library cutover: complete.** The `python-libraries` dependency is public, pinned to an
immutable commit, and fetched without private-package credentials. Ordinary and
Dependabot-authored pull requests run the same required job graph. The CI caller retains the
supported explicit `CODECOV_TOKEN`, and the release caller retains the supported
`prepare-image-command`; neither caller inherits secrets. Releases remain tag-only, and no
Renovate workflow is active.

The first-party package is MIT licensed. Dependency rights and vulnerabilities are checked from
the Python 3.14 lock before release approval. Publication additionally requires a sanitized
reachable history, a reviewed green commit, successful hosted CI, and explicit operator
approval. Visibility, tags, packages, images, and releases remain separate gates.

The JSON codec is `meteorjson`, Trail of Bits' API-compatible fork of `orjson`. Every orjson
release up to 3.13.0 (the latest as of 2026-12-14) is affected by PYSEC-2026-4403, -4404, -4405
and -4406, on both `loads()` (every event body) and `dumps()` (every payload hash), and has no
fixed version. `pyproject.toml` admits meteorjson 3.13.0 past the 7-day `exclude-newer` cooldown
through `exclude-newer-package`; nothing else bypasses it. meteorjson emits the same bytes for the
hashed payloads, so stored `v1` digests stay valid. `tests/test_json_codec.py` fails if orjson
returns to the lock or to a first-party import. Move back to orjson only once a release fixes
all four advisories, and keep `HASH_VERSION` unless that release changes the hashed bytes.
