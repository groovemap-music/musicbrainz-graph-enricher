# MusicBrainz event flow

This repository owns the consumer that projects matched MusicBrainz catalog data into the
GrooveMap Neo4j graph. Downloading, parsing, and publishing belong to
[`musicbrainz-ingestion`](https://github.com/groovemap-music/musicbrainz-ingestion), while
storing the full relational catalog belongs to
[`musicbrainz-sql-loader`](https://github.com/groovemap-music/musicbrainz-sql-loader).

## Input streams

The promoted v1 catalog-event contract defines four fanout exchanges.
`MUSICBRAINZ_EXCHANGE_PREFIX` can replace the default prefix. Each exchange binds one durable
quorum queue for this consumer, plus a consumer-owned fanout dead-letter exchange and classic
dead-letter queue.

| Stream | Exchange | Consumer queue | Dead-letter exchange / queue |
| --- | --- | --- | --- |
| `artists` | `groovemap-musicbrainz-artists` | `groovemap-musicbrainz-brainzgraphinator-artists` | `groovemap-musicbrainz-brainzgraphinator-artists.dlx` / `groovemap-musicbrainz-brainzgraphinator-artists.dlq` |
| `labels` | `groovemap-musicbrainz-labels` | `groovemap-musicbrainz-brainzgraphinator-labels` | `groovemap-musicbrainz-brainzgraphinator-labels.dlx` / `groovemap-musicbrainz-brainzgraphinator-labels.dlq` |
| `release-groups` | `groovemap-musicbrainz-release-groups` | `groovemap-musicbrainz-brainzgraphinator-release-groups` | `groovemap-musicbrainz-brainzgraphinator-release-groups.dlx` / `groovemap-musicbrainz-brainzgraphinator-release-groups.dlq` |
| `releases` | `groovemap-musicbrainz-releases` | `groovemap-musicbrainz-brainzgraphinator-releases` | `groovemap-musicbrainz-brainzgraphinator-releases.dlx` / `groovemap-musicbrainz-brainzgraphinator-releases.dlq` |

```mermaid
flowchart LR
    Producer[musicbrainz-ingestion]
    Artist[artists exchange]
    Label[labels exchange]
    Group[release-groups exchange]
    Release[releases exchange]
    Enricher[musicbrainz-graph-enricher]
    Neo4j[(Neo4j)]
    DeadLetter[Consumer dead-letter queues]

    Producer --> Artist --> Enricher
    Producer --> Label --> Enricher
    Producer --> Group --> Enricher
    Producer --> Release --> Enricher
    Enricher -->|matched metadata and edges| Neo4j
    Enricher -->|rejected or exhausted delivery| DeadLetter
```

Queue names retain `brainzgraphinator` as the v1 consumer token, for example
`groovemap-musicbrainz-brainzgraphinator-artists`. This is a wire-compatibility identifier,
not the service's public name. Changing it would create different durable queues and leave the
existing queues unconsumed.

## Record processing and throughput

Data records must have a non-empty `id`. The entity-specific processor matches the relevant
Discogs identifier to an existing graph node, writes MusicBrainz properties, and acknowledges the
delivery after the Neo4j transaction holding its record commits. Artist relations are written only
when both graph endpoints exist. See [graph enrichment](graph-enrichment.md) for the property and
edge mapping.

The shared channel uses a prefetch count of 200 per consumer: each stream can have up to 200
unacknowledged deliveries, for a theoretical maximum of 800 across all four consumers.
Processing is concurrent, and concurrent deliveries of one entity type are aggregated into a
shared `UNWIND` transaction:

- **Flush.** A batch is written when `NEO4J_BATCH_SIZE` records (default `100`; the service exits
  at startup on a value below `1`) are waiting, or when `NEO4J_BATCH_LINGER` seconds (default `0.05`) pass without
  another record of that type arriving. The wait restarts on each arrival, so a steady stream fills
  whole batches and a lone delivery waits at most `NEO4J_BATCH_LINGER`. Each entity type batches
  separately, and several of its batches can commit at once unless `NEO4J_SERIALIZE_FLUSHES=true`
  (see [media lock contention](media-family-contention.md)).
- **Settlement.** Every delivery keeps its own broker message and is settled from its own record's
  result: acknowledged once the batch commits, counted `processed` or `skipped` by whether that
  record enriched a node.
- **Failure.** A transient Neo4j failure (`ServiceUnavailable`, `SessionExpired`,
  `DatabaseUnavailableError`) fails every delivery in the batch, and each one is requeued after the
  outage backoff. Any other batch failure is logged once and the batch's records are rewritten one
  transaction each, so a poison record fails only its own delivery. A record Neo4j rejects with a
  client error is dead-lettered on that first delivery, so it does not fail later batches. See
  [failure handling](database-resilience.md).
- **Opt-out.** `NEO4J_BATCH_MODE=false` (any value other than `true`) writes each delivery in its
  own transaction. That path does not use the relationship replay gate; see
  [replays](graph-enrichment.md#relationships-duplicates-and-the-override).

These settings are read once at startup.

Measure throughput from the service's pipeline and Neo4j client metrics. Database sizing,
collector storage, and whole-stack performance testing belong to
[`deployment`](https://github.com/groovemap-music/deployment); Neo4j constraints and indexes
belong to [`database-schema`](https://github.com/groovemap-music/database-schema).

## Control events

`file_complete` and `extraction_complete` are terminal control events for one entity stream.
They update completion state, acknowledge the event, and may schedule consumer cancellation.
Before that, `extraction_complete` withdraws from the graph what its dump no longer asserts:
MusicBrainz properties on nodes it no longer links, and relationships it no longer has. Records are
stamped with their `dump_version` for this, and a record older than the data it would overwrite is
skipped. The sweep runs only for a dump applied in full; otherwise it is refused (see
[when the sweep is refused](graph-enrichment.md#when-the-sweep-is-refused)). See
[dump versions and withdrawal](graph-enrichment.md#dump-versions-and-withdrawal) and
[completion signals](file-completion-tracking.md).

## Observability

`http://localhost:8001/health` (the graph-enricher role port; override with `HEALTH_PORT`, which must be
an integer from 1 to 65535 or startup fails) reports the service status, current task, per-stream message
counts and timestamps, active consumers, completed streams, and enrichment counters. Runtime
logs and health data identify the service as `musicbrainz-graph-enricher`.
