# Failure handling and database resilience

`musicbrainz-graph-enricher` acknowledges a catalog delivery only after the Neo4j transaction
holding its record succeeds. By default that transaction is a batch shared with other concurrent
deliveries of the same entity type (see
[record processing](musicbrainz-sync.md#record-processing-and-throughput)); each delivery is still
settled on its own. Its RabbitMQ and Neo4j adapters come from `groovemap-runtime`; the service adds
delivery classification and recovery behavior around those adapters.

## Delivery outcomes

| Outcome | Broker action | Reason |
| --- | --- | --- |
| Neo4j transaction succeeds | `ack` | The graph change is committed |
| Missing or empty record `id` | `nack(requeue=False)` | Retrying an invalid identifier cannot repair it |
| A record that lacks a catalog-event match key (`ContractViolation`; see [match keys](graph-enrichment.md#match-keys)) | `nack(requeue=False)` | The producer and this consumer disagree on the event shape; redelivery cannot add the key |
| Malformed JSON (`JSONDecodeError`) | `nack(requeue=False)` | The same bytes fail to parse on every redelivery |
| A JSON body that is not an object (`InvalidMessageError`) | `nack(requeue=False)` | Every catalog event is an object; redelivery cannot change the body |
| Neo4j `ClientError` raised by the record, such as `CypherTypeError` or `ConstraintError` | `nack(requeue=False)` | Neo4j rejects the same record the same way every time |
| `ServiceUnavailable`, `SessionExpired`, or `DatabaseUnavailableError` | outage backoff, then `nack(requeue=True)` | The dependency failure is transient |
| Neo4j `TransientError`, or a retryable, `Security`, `Database`, `Transaction` or `Cluster` client error | outage backoff, then `nack(requeue=True)` | The server or session is at fault, not the record, and it can clear |
| Other processing exception | outage backoff, then `nack(requeue=True)` | Preserve the record for another attempt |
| A requeue after the 500-requeue budget is spent | `nack(requeue=False)` | A delivery that keeps failing ends in the dead-letter queue |
| Shutdown begins before processing | leave unacknowledged | Connection close returns it once without redelivery churn |

The three rejections without requeue go to the dead-letter queue on their first delivery, with
the outcome `deterministic` (counted as `failed` in `groovemap.pipeline.messages`) and the error
type as `error.type`, and the error log "Rejecting ... message that cannot succeed on retry". They
do not spend the requeue budget or wait on the outage backoff. `is_deterministic_failure` decides
which failures these are; `classify_delivery_failure` then classifies them as `DETERMINISTIC`.

A batch that fails with one of the transient errors above fails every delivery in it, and each is
requeued on its own. A batch that fails with any other exception is rewritten one record per
transaction, so each delivery then takes the outcome of its own record: the other records are
written and acknowledged, and a poison record is dead-lettered alone, on that first delivery, so it
does not come back to fail later batches. A poison record that fails for an unknown reason is
requeued alone.

Main queues are durable quorum queues with `x-delivery-limit=20`. Their dead-letter exchange and
queue use the same durable v1 consumer identifier. On RabbitMQ 4.3.5 and 4.4.0 that limit counts
`basic.reject` and channel or connection closes. It does not count `nack(requeue=True)`.

The runtime therefore bounds requeues itself. Every requeue first waits on the outage backoff, 2 s
doubling to 60 s. The backoff is shared by the process and reset by each successful delivery. Once
the broker's `x-acquired-count` reaches `DEFAULT_MAX_REQUEUES` (500), `common.run_delivery`
dead-letters the delivery, logs it at error level, and reports the outcome `redelivery_exhausted`
(counted as `failed` in `groovemap.pipeline.messages`). The bound is a count, not a time: at the
60 s cap it lasts about 8.3 hours, so an outage that long can dead-letter valid records, and a
record that keeps failing on a healthy backend, where successes reset the backoff, ends sooner.

The runtime's Neo4j driver also checks its health outside the connection lock and gives each probe
5 s. An unanswered probe is tolerated only while the driver's sessions fill the connection pool and
one has completed in the last 120 s; otherwise it counts as a failed probe, and repeated failures
replace the driver. A `ServiceUnavailable` or `SessionExpired` raised inside a session makes the next
checkout probe again.

```mermaid
flowchart TD
    Delivery[Catalog delivery]
    Parse{JSON object?}
    Valid{Non-empty id?}
    Write[Neo4j transaction]
    Result{Result}
    Ack[Acknowledge]
    Reject[Reject without requeue]
    Backoff[Wait on outage backoff]
    Retry[Requeue]

    Delivery --> Parse
    Parse -->|no| Reject
    Parse -->|yes| Valid
    Valid -->|no| Reject
    Valid -->|yes| Write --> Result
    Result -->|success| Ack
    Result -->|record rejected by Neo4j| Reject
    Result -->|known transient| Backoff --> Retry
    Result -->|other exception| Backoff
    Retry -.->|budget spent| Reject
```

Successful Neo4j work resets the outage backoff. Enrichment counters are collected per delivery
and merged into shared health state after the transaction completes but before the broker
acknowledgement. Transaction retries do not inflate counts. An acknowledgement failure can requeue
an already committed delivery after its counters were merged, so health counters are operational
telemetry rather than an exactly-once accounting ledger.

## Connection startup and recovery

Startup verifies Neo4j connectivity, then makes up to five RabbitMQ connection attempts with an
increasing wait capped at 30 seconds. The resilient RabbitMQ adapter also receives retry and
heartbeat settings. After completion-driven idle shutdown, the periodic checker briefly reconnects
and passively checks every queue. If any queue has work, it declares the full consumer topology and
starts a consumer for every stream, including streams that were empty at the instant of the check.

This repository's default tests mock both external boundaries. `just test-integration` separately
proves delivery settlement against a disposable real Neo4j container; see
[integration testing](integration-testing.md). Operational validation against live RabbitMQ and
Neo4j belongs to the deployment stack and is intentionally separate from `just check`.
