# musicbrainz-graph-enricher

`musicbrainz-graph-enricher` consumes versioned MusicBrainz catalog events and enriches
existing GrooveMap Neo4j entities with MusicBrainz metadata and relationships. It does not
create unmatched catalog entities: records and relationship endpoints without a resolved
Discogs identifier are deliberately skipped.

## Quick start

**To run GrooveMap, use the [deployment repository](https://github.com/groovemap-music/deployment).**
It provides the RabbitMQ broker, the Neo4j graph and the other services this one depends on, and
runs this service from the published image. This section is for working on the enricher itself.

Published image:
[`ghcr.io/groovemap-music/musicbrainz-graph-enricher`](https://github.com/groovemap-music/musicbrainz-graph-enricher/pkgs/container/musicbrainz-graph-enricher),
one tag per release (`v<version>`; the release workflow publishes no `latest` tag). The link lists
the tags. Pin the multi-platform index digest in production.

### See it work: `just demo`

```bash
mise install              # pinned Python, uv, just, and gitleaks
just setup                # install locked dependencies
docker pull neo4j:2026-community@sha256:dbc377fb9cd8fe8dabc19d3041b197d5ca0ef8bae514cea175b8df265e5b7a76
docker pull rabbitmq:4
just demo                 # throwaway Neo4j and RabbitMQ, two seeded nodes, one fixture event
```

`just demo` starts a disposable loopback-only Neo4j and RabbitMQ, seeds two `Artist` nodes (Discogs
ids `1001` and `1002`), starts the service, publishes one `artists` event that names `1001`, and
prints what the graph holds: `1001` is enriched with the fixture's MusicBrainz data and `1002` is
untouched. It pulls nothing itself, hence the two `docker pull` lines; set `DEMO_NEO4J_IMAGE` and
`DEMO_RABBITMQ_IMAGE` (an image ID works) to use images you already have. When it returns, the
service has exited and the containers are removed.

### Run it against your own services

You need Docker, [mise](https://mise.jdx.dev), a running RabbitMQ that receives the
`musicbrainz-ingestion` catalog events, and a Neo4j graph that already holds GrooveMap
`Artist`, `Label`, `Master`, and `Release` nodes. The deployment repository sets these up.

```bash
just check                # format, lint, types, tests, and packaging checks (no services needed)
just image                # build musicbrainz-graph-enricher:local (needs network access)

cp .env.example .env      # then replace the placeholder credentials and hosts
docker run --rm -p 8001:8001 --env-file .env musicbrainz-graph-enricher:local

curl -i http://localhost:8001/health
```

`.env.example` lists every variable the service reads, with safe placeholders (no secrets): the
required Neo4j settings are uncommented and the optional ones show their defaults. Attach the
container to the Docker network that can reach both services. RabbitMQ credentials default to
`groovemap` / `groovemap`. `just image` needs network
access because it fetches the pinned `groovemap-runtime` source. The health endpoint answers
`503` with status `starting` until Neo4j has answered a query and a consumer is registered for
every entity stream, then `200` `healthy`. It answers `503` `unhealthy` while the Neo4j driver's
circuit breaker is open, so use `curl -i` to see the status code and body. The full variable list is under
[Configuration](#configuration).

## Data flow

```mermaid
flowchart LR
    Producer[musicbrainz-ingestion]
    Exchange[groovemap-musicbrainz-* fanout exchanges]
    Service[musicbrainz-graph-enricher]
    Graph[(GrooveMap Neo4j graph)]
    Health[HTTP health endpoint :8001]
    DLQ[Per-entity dead-letter queues]

    Producer --> Exchange --> Service
    Service -->|matched nodes and relationships| Graph
    Service --> Health
    Service -->|rejected identifier or exhausted delivery| DLQ
```

The service consumes `artists`, `labels`, `release-groups`, and `releases`. Successful
records add `mb_*` properties and MusicBrainz-sourced relationship edges to matched
`Artist`, `Label`, `Master`, and `Release` nodes. See [graph enrichment](docs/graph-enrichment.md)
for the exact outputs.

## Processing and shutdown

RabbitMQ prefetch is 200 per consumer, so the four entity consumers can hold up to 800
unacknowledged deliveries on their shared channel. Concurrent deliveries of one entity type are
written together: they share one `UNWIND` Neo4j transaction, which is flushed when
`NEO4J_BATCH_SIZE` records (default 100) are waiting or when `NEO4J_BATCH_LINGER` seconds
(default 0.05) pass without another record of that type arriving. Each delivery is still
acknowledged only after the transaction holding its record commits, and is settled from its own
record's result. A transient Neo4j failure fails every delivery in the batch, and each is requeued.
Any other batch failure rewrites the batch's records one transaction each, so a poison record
fails only its own delivery. `NEO4J_BATCH_MODE=false` turns batching off and writes each delivery
in its own transaction. See [record processing](docs/musicbrainz-sync.md#record-processing-and-throughput).

`file_complete` and `extraction_complete` events mark an entity stream complete and schedule
its consumer for cancellation. `extraction_complete` first withdraws the MusicBrainz properties
and relationships its dump no longer asserts, using the `dump_version` every write stamps (see
[graph enrichment](docs/graph-enrichment.md#dump-versions-and-withdrawal)). It does so only for a
dump applied in full: a dead-lettered record of the stream, a `record_counts` shortfall, or a sweep
larger than `MB_WITHDRAWAL_MAX_SHARE` refuses it, logs the reason at error level and reports
`unhealthy` until a newer dump sweeps. A share refusal for a genuine removal repeats on every
later dump until `MB_WITHDRAWAL_MAX_SHARE` is raised for one (see
[when the sweep is refused](docs/graph-enrichment.md#when-the-sweep-is-refused)). On process shutdown, consumers are cancelled before database
and broker teardown so new deliveries cannot be requeued in a hot loop. Records with a missing or
empty `id` are rejected without requeue, and so are records no retry can repair: a body that is
not JSON or not a JSON object, and a record Neo4j rejects with a client error. Transient Neo4j
failures, and the unexpected errors that follow the generic requeue path, wait on the outage backoff
before each requeue, and a delivery that keeps failing is dead-lettered after 500 requeues.

See [consumer lifecycle](docs/consumer-cancellation.md),
[completion signals](docs/file-completion-tracking.md), and
[failure handling](docs/database-resilience.md) for the operational contract.

## Configuration

Connection settings:

| Variable | Purpose |
| --- | --- |
| `NEO4J_HOST` | Required Neo4j host or complete URI |
| `NEO4J_PORT` | Port for a bare `NEO4J_HOST`; defaults to `7687` and is ignored when the host is a full URI |
| `NEO4J_USERNAME` | Required Neo4j user |
| `NEO4J_PASSWORD` | Required Neo4j password |
| `RABBITMQ_HOST` | RabbitMQ host; defaults to `rabbitmq` |
| `RABBITMQ_PORT` | RabbitMQ port; defaults to `5672` |
| `RABBITMQ_USERNAME` | RabbitMQ user; defaults to `groovemap` |
| `RABBITMQ_PASSWORD` | RabbitMQ password; defaults to `groovemap` |

Only the credential variables (`NEO4J_USERNAME`, `NEO4J_PASSWORD`, `RABBITMQ_USERNAME`, and
`RABBITMQ_PASSWORD`) support the Docker secret `_FILE` convention. Host and port variables are
read directly from the environment.

Run `musicbrainz-graph-enricher --help` for every setting with its default and meaning, and `--version` for the package version; both exit `0` without starting the service. An unknown argument exits `2` with usage.

Every setting is validated before the `STARTUP_DELAY` wait, and every problem is reported together: a missing `NEO4J_HOST`, `NEO4J_USERNAME` or `NEO4J_PASSWORD`, an unreadable `_FILE` secret, or a bad numeric value exits with status `2` straight away. Numeric rules: delays and timeouts must be integers of at least `0`, intervals and `NEO4J_BATCH_SIZE` integers of at least `1`, `NEO4J_BATCH_LINGER` a number of at least `0`, `HEALTH_PORT` an integer from `1` to `65535`. Each bad value is logged as one line naming the variable, the value and the expected form, with no traceback.

Consumer timing, exchange prefix and log files:

| Variable | Default | Purpose |
| --- | ---: | --- |
| `CONSUMER_CANCEL_DELAY` | `300` | Grace period before cancelling a completed stream consumer; `0` disables cancellation |
| `QUEUE_CHECK_INTERVAL` | `3600` | Interval for checking idle queues for new work |
| `STUCK_CHECK_INTERVAL` | `30` | Interval for detecting and recovering missing consumers |
| `STARTUP_IDLE_TIMEOUT` | `30` | Time without messages before entering idle mode; also the stuck-detector's startup grace period (see [Consumer cancellation](docs/consumer-cancellation.md#stuck-state-recovery)) |
| `IDLE_LOG_INTERVAL` | `300` | Idle status log interval |
| `STARTUP_DELAY` | `5` | Delay before dependency initialization |
| `MUSICBRAINZ_EXCHANGE_PREFIX` | `groovemap-musicbrainz` | Producer-owned exchange prefix |
| `LOG_FILE` | `/logs/musicbrainz-graph-enricher.log` | Log file path. The container writes `/logs/<service>.log`; when the file cannot be opened (for example `/logs` is absent in a local run) the runtime warns once and logs to the console instead. An empty value disables the file |
| `PROFILING_LOG_FILE` | `/logs/profiling.log` | Query-profiling log path. An empty value disables the file. If the file cannot be opened, the runtime logs one warning and discards profiling output (no console fallback) |
| `LOG_FILE_MAX_BYTES` | `104857600` (100 MiB) | Size cap for the log file before it rotates; read by the pinned `groovemap-runtime` at handler-construction time |
| `LOG_FILE_BACKUP_COUNT` | `5` | Number of rotated log backups retained alongside the active file |

Neo4j transport security (read by the pinned `groovemap-runtime` when the driver is built, so a bad value stops start-up with a `ValueError` before any connection):

| Variable | Default | Purpose |
| --- | ---: | --- |
| `NEO4J_TLS_ENABLED` | `false` | Encrypts Bolt. Accepts `true`, `1`, `yes`, `on` (turns TLS on) or `false`, `0`, `no`, `off`, case-insensitive; unset or blank means off. Any other value, such as `enable` or `y`, stops the service at start-up |
| `NEO4J_TLS_VERIFY` | `true` | With TLS on, checks the server certificate against the system CAs. Accepts the same values; `false` encrypts without verifying the server's identity. Any other value stops the service at start-up |

Write batching and replays (all read once at startup):

| Variable | Default | Purpose |
| --- | ---: | --- |
| `NEO4J_BATCH_MODE` | `true` | Batch concurrent deliveries of one entity type into a shared `UNWIND` transaction. Any value other than `true` (case-insensitive) writes each delivery in its own transaction |
| `NEO4J_BATCH_SIZE` | `100` | Most records in one transaction; a full batch flushes at once. Integer of at least `1` |
| `NEO4J_BATCH_LINGER` | `0.05` | Seconds a batch waits for another record before it flushes. The wait restarts on each arrival, so a lone delivery is delayed by at most this long |
| `NEO4J_SERIALIZE_FLUSHES` | `false` | `true` lets only one batch per entity type commit at a time (see [media lock contention](docs/media-family-contention.md)); batches keep filling meanwhile |
| `MB_REPLAY_GATE` | `true` | `false` turns off the payload-hash replay gate so every event rewrites its node and re-projects its relationships and media; see [replays](docs/graph-enrichment.md#replays-of-unchanged-data) |

Withdrawal (validated at startup; see [when the sweep is refused](docs/graph-enrichment.md#when-the-sweep-is-refused)):

| Variable | Default | Purpose |
| --- | ---: | --- |
| `MB_WITHDRAWAL` | `true` | `true` withdraws, at `extraction_complete`, the MusicBrainz data the completed dump no longer asserts. `log-only` runs every check and logs what the sweep would withdraw, or why it would be refused, and changes nothing. `false` skips the sweep. Any other value stops startup with a configuration error |
| `MB_WITHDRAWAL_MAX_SHARE` | `0.05` | Largest share, from `0` to `1`, of a stream's nodes holding MusicBrainz data, or of its MusicBrainz artist relationships, one sweep may withdraw. A larger sweep is refused, logged at error and reported `unhealthy`; `1` turns the check off |
| `MB_WITHDRAWAL_SHARE_FLOOR` | `100` | A sweep that withdraws at most this many nodes and this many relationships is never refused for its share, so a small graph can still lose a few entries. Integer of at least `0` |

Other settings:

| Variable | Default | Purpose |
| --- | ---: | --- |
| `HEALTH_PORT` | `8001` | Health endpoint port; 8001 is the role port shared by every graph enricher. An empty, non-numeric, or out-of-range value stops startup with a configuration error |
| `LOG_LEVEL` | `INFO` | Log verbosity; an unrecognized value falls back to `INFO` |
| `ENVIRONMENT` | `development` | Deployment name added to every log record; it does not change verbosity |

The health endpoint is served at `http://localhost:8001/health` and identifies the service as
`musicbrainz-graph-enricher`. It never serves `/metrics`: that path always answers `404`
regardless of the OpenTelemetry configuration below.

## Observability

The service pushes OpenTelemetry metrics and traces over OTLP/HTTP-protobuf via the pinned
`groovemap-runtime`. With no collector endpoint configured, its instruments and spans are
no-ops. Metrics and traces can be disabled independently. The deployment-owned collector
remote-writes metrics to VictoriaMetrics and spans to VictoriaTraces; it also owns dashboards,
retention, and backend configuration. See
[deployment observability](https://github.com/groovemap-music/deployment/blob/main/docs/observability.md)
and the accepted
[telemetry decision](https://github.com/groovemap-music/design/blob/main/docs/adr/0008-victoriametrics-tracing-runtime-alerting.md).

| Variable | Meaning | Default |
| --- | --- | --- |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | Collector base URL, for example `http://otel-collector:4318`; unset disables export | unset |
| `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT` | Metrics-only endpoint override | base endpoint |
| `OTEL_METRICS_EXPORTER` | `otlp` or `none` | `otlp` |
| `OTEL_METRIC_EXPORT_INTERVAL` | Push interval in milliseconds | SDK default |
| `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` | Traces-only endpoint override | base endpoint |
| `OTEL_TRACES_EXPORTER` | `otlp` or `none` | `otlp` |
| `OTEL_TRACES_SAMPLER` | Sampler name the SDK understands | `parentbased_traceidratio` |
| `OTEL_TRACES_SAMPLER_ARG` | Sampling ratio for the ratio samplers | `1.0` |
| `OTEL_SERVICE_NAME` | Overrides the `service.name` resource attribute | `musicbrainz-graph-enricher` |
| `OTEL_RESOURCE_ATTRIBUTES` | Extra resource attributes, for example `service.namespace=groovemap,deployment.environment.name=dev` | empty |

The service records the following instruments, following the GrooveMap OpenTelemetry
metrics conventions (`source=musicbrainz`, `store=neo4j`):

| Metric | Instrument | Attributes |
| --- | --- | --- |
| `groovemap.pipeline.messages` | counter | `source`, `entity`, `outcome` (`processed`\|`skipped`\|`failed`) |
| `groovemap.pipeline.message.duration` | histogram, s | `source`, `entity` |
| `groovemap.pipeline.batch.size` | histogram, items | `store`, `entity` |
| `groovemap.pipeline.batch.flush.duration` | histogram, s | `store`, `entity`, `outcome` |
| `groovemap.pipeline.consumers.active` | up-down counter | `source` |

`outcome=skipped` is the common case here: a record whose Discogs id is null is
deliberately left unenriched rather than treated as an error (see [Data flow](#data-flow)). A
record that lacks the Discogs id key, another key the enricher matches on, or a usable
`dump_version`, is a contract violation instead: it is dead-lettered and counted as `failed` with
`error.type=ContractViolation`. Every dead-lettered record, whatever the reason, keeps health
`unhealthy` and the stream's withdrawal sweep blocked, across restarts, until a newer dump
completes clean (see [every dead letter blocks the sweep](docs/graph-enrichment.md#every-dead-letter-blocks-the-sweep)).
`groovemap.pipeline.batch.size` records the number of records each flush wrote, up to
`NEO4J_BATCH_SIZE`; it is always `1` with `NEO4J_BATCH_MODE=false`. A batch that fails for a
non-transient reason is recorded as one `failed` flush, and the one-record rewrites that follow
it are not counted as flushes.

The runtime wrappers add `db.client.operation.duration`,
`groovemap.pipeline.reconnects`, process metrics, and
`groovemap.runtime.event_loop.lag`. This service records
`messaging.client.consumed.messages` and `messaging.client.operation.duration` itself because
it registers directly with `queue.consume()`. Those shared instruments and their attribute
contracts are authoritative in `groovemap-runtime` and the deployment metric catalog linked
above; they are not redefined here. `db.client.operation.duration` and
`messaging.client.operation.duration` both use the runtime's seconds-scale buckets, 0.1 ms to
60 s. The two `groovemap.pipeline.*` duration histograms above (`s` unit) use the same buckets.

### Spans

Trace context travels in the AMQP message headers, so one MusicBrainz record's extraction,
publish, enrichment, and Neo4j write are a single trace. A delivery whose headers carry no
readable `traceparent` starts a new trace rather than failing.

| Span | Kind | Attributes | Opened by |
| --- | --- | --- | --- |
| `process {queue}` | `CONSUMER` | `messaging.system`, `messaging.destination.name`, `messaging.operation.name`, `error.type` on failure | this service, per delivery, as a child of the publisher's span |
| `flush neo4j {entity}` | `INTERNAL` | `db.system.name`, `groovemap.entity`, `outcome` (`committed`\|`failed`), `error.type` on failure | this service, around the write, linked to the message spans in the batch |
| `session neo4j` | `CLIENT` | `db.system.name`, `db.operation.name`, `error.type` on failure | `AsyncResilientNeo4jDriver`, nested inside the flush span |

`common.run_delivery` is the sole terminal ACK/NACK authority. The service keeps its
MusicBrainz-specific validation, failure classifier, counters, and consumer-span observer local;
fixes to settlement ordering, cancellation, or exactly-once behavior belong in
`common.delivery` so every direct consumer receives the same repair. A flush span links the
message span of each delivery in its batch; `common.flush_span` caps the links at 64, so a
batch larger than that links only its first 64 members. A failure sets span status `ERROR` with `error.type`
only: never a message, a stack trace, or a span event carrying a payload. Call counts and
durations per span name are derived by the collector's `spanmetrics` connector, never emitted
here.

## Development

**Public-library cutover: complete.** The service consumes the shared `groovemap-runtime`
package from the public `groovemap-music/python-libraries` repository at the immutable revision
recorded in `pyproject.toml` and `uv.lock`. Local setup and CI fetch that source without
private-package credentials.

```bash
mise install
just setup
just check
just test-integration
just audit
just image
```

`just check` runs the locked format, lint, contract, type, coverage, secret, package,
installation, license, and version-preview checks against mocked RabbitMQ and Neo4j
boundaries. `just test-integration` starts a disposable Neo4j container from
`neo4j:2026-community@sha256:dbc377fb9cd8fe8dabc19d3041b197d5ca0ef8bae514cea175b8df265e5b7a76`,
binds its random Bolt port to loopback, proves the shared delivery contract against real
transactions, and removes the container on exit; it needs Docker but no operator credentials.
See [integration testing](docs/integration-testing.md). `just audit` is the dedicated locked
dependency audit. `just image` builds and inspects `musicbrainz-graph-enricher:local`.
`just release-dry-run` reruns the full check and builds local release evidence; publishing,
tagging, and pushing remain separate operations.

## Contracts and compatibility

The v1 catalog-event contract is promoted byte-for-byte from
[`musicbrainz-ingestion`](https://github.com/groovemap-music/musicbrainz-ingestion), and the
persistence contract is promoted from
[`database-schema`](https://github.com/groovemap-music/database-schema). The event schema the
catalog contract pins by digest is vendored beside it, and full per-stream fixtures record the
producer's payload shape at the pinned commit, including every key the enricher matches on.
`just source-check` verifies the promoted artifacts, the generated binding, and that every full
fixture carries those [match keys](docs/graph-enrichment.md#match-keys).

Some internal names remain intentionally unchanged because they are compatibility boundaries:

- `brainzgraphinator` is the Python package name and the v1 AMQP consumer identifier. Existing
  durable queue, dead-letter exchange, and dead-letter queue names include this token.
- `BrainzgraphinatorConfig` is the internal configuration class used by existing imports.
- `groovemap.brainzgraphinator` is the OpenTelemetry instrumentation scope of the service's own
  metrics and spans. A scope names the instrumenting Python package, not the service.

These identifiers are not the public service identity. Runtime logs (the `service` field),
health data (the `service` field), telemetry (the `service.name` resource attribute, with
`service.version` set to the package version), image metadata, the console command, and
documentation use `musicbrainz-graph-enricher`. A deployment can still set `OTEL_SERVICE_NAME`
to report a different `service.name`. The `logger` field in log lines is the Python module path,
so it starts with the package name.

## Documentation

- [Documentation index](docs/README.md)
- [Graph enrichment](docs/graph-enrichment.md)
- [MusicBrainz event flow](docs/musicbrainz-sync.md)
- [Consumer lifecycle](docs/consumer-cancellation.md)
- [Completion signals](docs/file-completion-tracking.md)
- [Database resilience](docs/database-resilience.md)
- [Integration testing](docs/integration-testing.md)
- [Release compliance](docs/release-compliance.md)
- [History rewrite approval gate](docs/history-rewrite-gate.md)

## Archived spike

The MusicBrainz tag-mapping spike (verdict: GO for an offline reviewed lookup) now lives in the design repository at [`docs/spikes/mb-tag-mapping`](https://github.com/groovemap-music/design/tree/main/docs/spikes/mb-tag-mapping). Its last commit in this repository is `bff27ea`.

## License

The current tree is available under the [MIT License](LICENSE). Historical revisions retain
their then-applicable license.
