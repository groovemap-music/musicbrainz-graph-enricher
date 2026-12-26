# Changelog

All notable changes to this repository will be recorded here by Commitizen from
Conventional Commits.

## Unreleased

### Release notes

A record that lacks a key the enricher matches on (`discogs_artist_id`, `discogs_label_id`, `discogs_master_id`, `discogs_release_id`, an artist's `relations`, or a relation's `type`, `target_type`, `direction` or, for an artist target, `target_discogs_artist_id`) is now dead-lettered on its first delivery instead of being acked as unmatched. A null value is still an ordinary unmatched record. Such a record counts as `failed` with `error.type=ContractViolation`, and is counted in the health payload's `contract_violations`, so an upstream field rename no longer looks like a dump that matched nothing. The violation is persisted on a `(:MusicBrainzEnricherState {stream})` node in Neo4j, one per stream, which the service also writes at every `extraction_complete`: while it is blocked the service reports `unhealthy` (also after a restart) and an `extraction_complete` whose dump dead-lettered a record skips the withdrawal sweep, which would otherwise withdraw the data of every record it dead-lettered. The block lifts when a newer dump of the stream completes with no violation; docs/graph-enrichment.md#match-keys gives the Cypher to lift it by hand. The current musicbrainz-ingestion producer writes every one of these keys, so no record it sends is affected. No configuration change; the new node label needs no schema change.

Releases no longer attach the Python wheel or sdist. Neither could be installed on its own: both require `groovemap-runtime`, which is not on any package index. The release ships the image, as before, and its attested evidence is now `provenance.json` (commit, `Dockerfile` and `uv.lock` digests, `groovemap-runtime` revision) with the checksums, SBOM and notices. `just install-check` now installs exactly what the image installs and fails on any version that differs from `uv.lock`. No runtime, schema or configuration change.

## v0.6.1 (2026-12-07)

### Release notes

This patch release fixes a shutdown crash. A SIGTERM that arrived during a stdout write could raise `reentrant call inside <stdout>` instead of exiting gracefully. The signal handler now only records the request, and the service logs the receipt from normal code. No schema or configuration change.

Locked dependency updates ship with this release: commitizen 4.20.1 and filelock 4.3.0. The declared dependencies in `pyproject.toml` are unchanged.

This release publishes one multi-platform image index for `linux/amd64` and `linux/arm64`, and the release attests that index. Operators should pin the index digest, not a per-platform digest, so each host pulls its native image.

### Fix

- **hygiene**: cache the pinned script per clone so new worktrees find it
- **service**: keep the shutdown signal handler free of I/O

## v0.6.0 (2026-12-01)

### Release notes

This release moves `groovemap-runtime` from `6d0425f` to `c440b6f`. No schema or configuration change. Operators will see:

- **Requeues are paced and bounded.** Every requeue now waits on the outage backoff (2 s doubling to 60 s), including malformed JSON and other unexpected processing errors, which were requeued immediately before. After 500 requeues a delivery goes to the dead-letter queue, with the error log "Redelivery budget spent, dead-lettering", and counts as `failed`. `x-delivery-limit` never ended these loops, because RabbitMQ does not count `nack(requeue=True)` against it. An outage of about 8.3 hours or more can dead-letter valid records.
- **Duration histograms have new buckets.** `db.client.operation.duration` and `messaging.client.operation.duration` now use seconds-scale buckets from 0.1 ms to 60 s. Names and units are unchanged. Percentiles from before the upgrade are not meaningful, and queries that name specific `le` values must be updated.
- **Neo4j health probes changed.** A probe now runs outside the connection lock with a 5 s timeout. An unanswered probe is tolerated only while the sessions fill the connection pool and one has completed in the last 120 s; repeated failures otherwise replace the driver.

This release publishes one multi-platform image index for `linux/amd64` and `linux/arm64`, and the release attests that index. Operators should pin the index digest, not a per-platform digest, so each host pulls its native image.

### Fix

- **image**: keep buildx discoverable in the isolated docker config
- **test**: remove neo4j test containers' anonymous volumes on cleanup
- **telemetry**: give pipeline duration histograms seconds-scale buckets
- **runtime**: pin groovemap-runtime c440b6f for bounded requeues and seconds buckets
- **release**: keep breaking changes below 1.0 with major_version_zero

## v0.5.0 (2026-11-06)

### Release notes

No schema change. Enrichment batches across messages, replayed records are skipped by payload hash, and orphan Medium nodes are pruned.

### Feat

- **contracts**: publish the MusicBrainz relationship types

### Fix

- **enricher**: keep the replay gate from dropping newer or unresolved data
- **enricher**: prune orphan Medium nodes on the batch path and lock before deleting
- **enricher**: prune orphan Medium nodes left by media updates

### Perf

- **enricher**: lock media vocabulary in one global order to allow parallel flushes
- **enricher**: skip replayed MusicBrainz records with a payload hash
- **enricher**: measure media lock contention and add NEO4J_SERIALIZE_FLUSHES
- **enricher**: batch MusicBrainz enrichment with cross-message UNWIND

## v0.4.0 (2026-10-31)

### Feat

- **health**: move health port to role port 8001 and read HEALTH_PORT

### Fix

- **deps**: upgrade msgpack past CVE-2026-114613
- **cli**: exit 1 when startup gives up so Docker restarts the service
- **health**: reject set-but-empty HEALTH_PORT
- **deps**: upgrade filelock to 4.2.1 past CVE-2026-112940
- **deps**: bump certifi and opentelemetry stack to fix pip-audit advisories
- **deps**: bump multidict to fix CVE-2026-104874 (#10)
- **deps**: bump multidict to fix CVE-2026-104874 flagged by pip-audit

## v0.3.1 (2026-10-04)

### Fix

- **consumers**: confirm bounded cancellation and rearm MusicBrainz runs
- **contracts**: promote persistence compatibility from database-schema@525cbc1
- **consumers**: detect silent stream starvation

## v0.3.0 (2026-09-15)

### Feat

- **graph**: project mb_country and mb_release_events onto matched releases
- **telemetry**: trace consumed messages and neo4j batch flushes

### Fix

- **deps**: bump python to 3.14.7-slim and dockerfile frontend to 1.27 (#1)
- **ci**: accept the no-bumpable-commits bump-preview state

### Refactor

- **delivery**: centralize MusicBrainz settlement
- extract MusicBrainz graph seams

## v0.2.0 (2026-09-04)

### Feat

- **graph**: reconcile MusicBrainz media onto matched releases
- **telemetry**: adopt common.telemetry and record pipeline metrics

### Fix

- **ci**: use public python libraries

## v0.1.1 (2026-08-31)

### Fix

- **ci**: accept release-boundary bump states and use Commitizen's supported files-only option

## v0.1.0 (2026-08-31)

The v0.1.0 workflow failed before publishing artifacts or images. The tag is
retained as an immutable record of that release attempt.
