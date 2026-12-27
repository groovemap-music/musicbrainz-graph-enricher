# Completion signals and health state

The `musicbrainz-ingestion` catalog-event contract carries two terminal control messages. They
coordinate consumer lifecycle; they are not graph records and do not run an enrichment
transaction. `extraction_complete` also runs the withdrawal sweep.

## `file_complete`

A `file_complete` event names the entity stream and may include `total_processed`. The service:

1. logs the producer's processed count;
2. schedules cancellation after `CONSUMER_CANCEL_DELAY` when enabled;
3. records the stream in `completed_files`; and
4. acknowledges the event.

The completion flag is set after scheduling so stuck-state detection still observes work that is
in flight during the grace period.

## `extraction_complete`

An `extraction_complete` event is also terminal for the stream. The service:

1. waits until every delivery of the stream that arrived before the event has settled, and holds
   back the stream's records that arrive after it until it is decided;
2. withdraws what the dump named by `version` no longer asserts: the MusicBrainz properties of
   nodes stamped by an older dump and, for `artists`, relationships stamped by one (see
   [dump versions and withdrawal](graph-enrichment.md#dump-versions-and-withdrawal)), unless a
   record of the dump was dead-lettered, fewer of its records were applied than `record_counts`
   says were sent, or the sweep would withdraw more than `MB_WITHDRAWAL_MAX_SHARE` of the stream;
   a refused sweep is logged at error level, recorded and reported `unhealthy` (see
   [when the sweep is refused](graph-enrichment.md#when-the-sweep-is-refused));
3. records the stream as complete, even if a restart or consumer recovery removed an earlier
   `file_complete` marker, so a completed stream is not reported as permanently stuck; and
4. schedules cancellation and acknowledges the event.

If the sweep fails, the event is requeued without marking the stream complete, and the sweep runs
again on redelivery; so is an event that arrives before all of its dump's records were applied,
up to 3 times, before its sweep is refused. A `version` that is not a dump version (`YYYYMMDD` or
`YYYYMMDD-HHMMSS`) skips the sweep with a warning, and so does `MB_WITHDRAWAL=false`. This service
never deletes a catalog node: it creates none, and withdrawal removes only its own properties and
edges. The only nodes it creates and deletes are its own bookkeeping, `MusicBrainzEnricherState`
and the per-stream applied-record markers (`MusicBrainzEnricherArtistRecord` and the like).

```mermaid
stateDiagram-v2
    [*] --> Consuming
    Consuming --> Complete: file_complete or extraction_complete
    Complete --> GracePeriod: cancellation enabled
    Complete --> Idle: cancellation disabled
    GracePeriod --> Idle: consumer cancelled
    Idle --> Consuming: periodic check finds messages
    Consuming --> Draining: shutdown signal
    GracePeriod --> Draining: shutdown signal
    Draining --> [*]: consumers cancelled before connection close
```

## Health interpretation

The health payload contains:

- `status`: `starting`, `healthy`, or `unhealthy`;
- `service`: `musicbrainz-graph-enricher`;
- `message_counts` and `last_message_time` by entity stream;
- `active_consumers` and `completed_files`;
- `consumer_alarm_types`: incomplete streams whose consumer is missing or never delivered;
- `neo4j_circuit`: the Neo4j driver's circuit-breaker state (`closed`, `open`, or `half_open`),
  or `null` before the driver exists;
- `enrichment_stats`;
- `current_task`, including idle, startup, or stuck status; and
- `timestamp`.

The service is `starting` until startup has finished: Neo4j has answered the connectivity query,
RabbitMQ is connected, and a consumer is registered for every entity stream. `current_task` names
the step underway (`Initializing Neo4j connection`, `Connecting to RabbitMQ`, or `Registering
consumers`). Readiness is reached once per process: a later empty consumer set, such as a
completed run, is judged by the consumer alarms below, not reported as `starting` again.

The service is `unhealthy`, whether or not startup has finished, while the Neo4j driver's circuit
breaker is open: the driver has stopped trying the database, so nothing consumed can be written.
Deliveries check the driver out as they arrive, and a background probe checks it out every 15 s,
so an outage reaches the breaker, and the breaker sees the recovery, even while no message flows.
The driver answers that probe from its last healthy verdict for up to 30 s, so an outage shows as
`unhealthy` within about 45 s. Once the database is back, the first probe after the breaker's 30 s
recovery timeout reconnects and the service reports `healthy` again.

A started service is `unhealthy` while `consumer_alarm_types` is non-empty or a consumer recovery
is pending, or while `contract_violation_types` is non-empty: a stream dead-lettered a record that
lacks a [match key](graph-enrichment.md#match-keys), and no newer dump of it has completed clean
since. That state is persisted in Neo4j and survives a restart. An incomplete stream is alarmed when
its consumer is missing after messages have flowed or after the `STARTUP_IDLE_TIMEOUT`
registration grace period, or when it never received a delivery after every sibling stream
completed; see
[stuck-state recovery](consumer-cancellation.md#stuck-state-recovery). Otherwise a started
service is healthy, including a completed idle run.
