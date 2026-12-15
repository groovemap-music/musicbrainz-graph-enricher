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

1. waits until every delivery of the stream that arrived before the event has settled;
2. withdraws what the dump named by `version` no longer asserts: the MusicBrainz properties of
   nodes stamped by an older dump and, for `artists`, relationships stamped by one (see
   [dump versions and withdrawal](graph-enrichment.md#dump-versions-and-withdrawal));
3. records the stream as complete, even if a restart or consumer recovery removed an earlier
   `file_complete` marker, so a completed stream is not reported as permanently stuck; and
4. schedules cancellation and acknowledges the event.

If the sweep fails, the event is requeued without marking the stream complete, and the sweep runs
again on redelivery. A `version` that is not a dump version (`YYYYMMDD` or `YYYYMMDD-HHMMSS`)
skips the sweep with a warning. This service never deletes a node: it creates none, and withdrawal
removes only its own properties and edges.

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
- `enrichment_stats`;
- `current_task`, including idle, startup, or stuck status; and
- `timestamp`.

A service with no Neo4j driver is `starting` before any work and `unhealthy` after activity. A
connected service is `unhealthy` while `consumer_alarm_types` is non-empty or a consumer recovery
is pending. An incomplete stream is alarmed when its consumer is missing after messages have
flowed or after the `STARTUP_IDLE_TIMEOUT` registration grace period, or when it never received a
delivery after every sibling stream completed; see
[stuck-state recovery](consumer-cancellation.md#stuck-state-recovery). Otherwise a connected
service is healthy, including a completed idle run.
