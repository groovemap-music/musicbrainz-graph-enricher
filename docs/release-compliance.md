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
release-dry-run` produces local checksums, an SBOM, third-party notices, and provenance without
creating a tag, upload, release, or repository setting.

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
