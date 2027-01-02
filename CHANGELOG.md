# Changelog

All notable changes to this repository will be recorded here by Commitizen from
Conventional Commits.

## Unreleased

### Release notes

- **The secret scan loads its rules again.** The tracked `.gitleaks.toml` held one newline, and gitleaks uses that file instead of its built-in rules, so `just secret-scan` loaded none and could report nothing. It now extends the default rules, with no allowlist. A scan of the full history and the working tree with those rules found nothing. The service itself does not change.
- **No statement uses the `CALL` form Neo4j deprecates.** The three subqueries that lock media and record an ambiguous Discogs id import their variables with a scope clause, `CALL (item) { ... }`, so a later Neo4j that drops the old form still accepts them. What they write does not change.
- **Each catalog owns its own `MEMBER_OF` edge, in either load order.** The Discogs enricher's statements are re-pinned from `discogs-graph-enricher` `e94ab47dfa3c4844234b42891c1da0f0b7577433`, which also seeks each record's artist through the `id` index. A Discogs write now creates or claims only the edge without `source` and separates an edge both catalogs still share; up to v0.11.3 it took a MusicBrainz edge over when MusicBrainz had loaded first. This service's edges and its withdrawal rules do not change, and a graph with shared edges from an older load is still read correctly.
- **The startup split locks artists before edges.** It deadlocks less often with a Discogs write running at the same time. Discogs artist writes take the same order as of `discogs-graph-enricher` `f053977`; up to v0.11.3 they have no fixed order. A deadlock can still happen: Discogs release and master writes, two writers withdrawing an edge between the same artists, and some writes of a second replica of this service lock artists in another order. Neo4j then fails one side and its transaction is retried, as before. The result in the graph is the same either way.
- **The withdrawal of stale relationships locks artists before edges too.** It uses the same order as the startup split, for every relationship type, so it deadlocks less often with a Discogs write of the same artists. It can still happen, and the transaction is then retried, as before. What is withdrawn does not change.
- **The split and the withdrawal no longer risk a scan of the whole graph per membership.** To see whether Discogs has an edge beside a MusicBrainz one, they used a subquery that Neo4j could plan, depending on its statistics, as a scan of every relationship for each candidate; on a large graph that can hold up a start for hours. They now read it once per chunk from the members' own edges. At the first start, a MusicBrainz edge that an older Discogs enricher left without `mb_created` beside a Discogs edge gets that mark back.
- **A record no longer risks a read of every release id.** Neo4j could plan the two statements that lock a release's media as a scan of the whole `Release(id)` index, depending on its statistics, for a single message. Every statement that matches an artist, label, master, release or medium by id now tells Neo4j to seek it. What is written and the order of the locks do not change. The hints need the uniqueness constraints on `id` that `database-schema` creates; without them Neo4j warns, ignores the hints and reads the whole label, as it did before.
- **Running the same dump again can correct a Discogs link.** A corrected link used to make the node ambiguous until the next dump, because both records carry the same `dump_version`. Once a dump has been applied in full, its records now count as a later run, which replaces the link and, when it completes, withdraws what the earlier run got wrong. Two entities that claim one id within a run are still ambiguous. The stamps show the run: `mb_dump_version` reads `20261201+001` for the second run of `20261201`, on nodes, on relationships and in the applied-record ledger, and still sorts as a string. This needs `MB_WITHDRAWAL=true`, and takes effect from the first dump that completes after the upgrade. See "Running the same dump again" in `docs/graph-enrichment.md`, also for what a message delivered again can do.
- **The withdrawal at the end of a dump reads the stale ids once.** Each chunk of 1000 used to look for its own, which read the whole label every time. At 5% stale, the benchmark's sweep now takes 57 seconds for 19.6 million releases and 37 for 10.3 million artists on a 4-CPU GitHub-hosted runner; an earlier run of the old sweep took about 7 and 6 minutes. The sweep now reads the ids once, at most 250,000 at a time, and each chunk locks its nodes or relationships and checks again that they are still stale. What is withdrawn does not change. See "What a sweep costs" in `docs/graph-enrichment.md`.
- **`just demo` works by copy and paste.** The README and the error for a missing image give the `docker pull` commands. The result is no longer buried under driver warnings, the service's health port listens on loopback only during the demo, and the service has exited when the recipe returns. The service itself does not change.

## v0.8.1 (2027-01-01)

### Release notes

#### Before you upgrade

- **`NEO4J_TLS_ENABLED` and `NEO4J_TLS_VERIFY` are parsed strictly.** `on`, `1` and `yes` used to be ignored and left Bolt in plaintext; they now turn TLS on, so the Neo4j must answer encrypted Bolt with a certificate the system CAs trust, unless `NEO4J_TLS_VERIFY=false` is set on purpose. Accepted values are `true`, `1`, `yes`, `on`, `false`, `0`, `no`, `off` (any case); unset or blank is the default (TLS off, verification on). Any other value, such as `enable` or `y`, now stops the service at start-up with a `ValueError` naming the variable. Check both variables in your deployment before upgrading. This service does not read `POSTGRES_HOST` or `POSTGRES_PORT`, so the runtime's stricter port check does not affect it.
- **Order of deployment.** This release runs beside `discogs-graph-enricher` v0.11.2 and v0.11.3, in either order: it writes and withdraws only its own `source: 'musicbrainz'` edges, and both releases carry statements its tests run. Coming from before v0.8.0, follow the numbered steps of the v0.8.0 section below. Coming from before v0.7.0, start this service and let its startup split finish **before** `discogs-graph-enricher` v0.11.3 runs its one-time re-projection (its `PROJECTION_VERSION` is 2): that re-projection is what clears the unattributed marks, and if it runs first they stay until Discogs edits those artists or raises the version again.

#### Fixes

- **A long outage no longer loses messages.** The runtime moves from `0.1.0` to `0.3.3` (`a7d41d0`). Its retry delay doubled with every transient failure in a row, and at the 1025th the calculation overflowed and raised, so the delivery was left unsettled until the channel closed. With one delivery in flight at the 60 s cap that takes about 17 hours of Neo4j being down, and about 10 minutes with 100 in flight. Now the delay stays at the cap however long the outage lasts, and a delivery is requeued even if the wait itself fails. Update the image and redeploy.

#### Other changes

- The Discogs enricher's `MEMBER_OF` merge and prune statements are re-pinned from `discogs-graph-enricher` v0.11.3 (`f06c93805b24c59354817f398c817157516d68ea`) in `contracts/discogs-memberships/v1`. Each end of a membership now writes its own flag (`listed_by_group`, `listed_by_member`), and a Discogs prune deletes the edge only when no flag is left; `source` and `mb_created` are handled as before. No behaviour of this service changes. Its edges between two artists now also carry the Discogs flags where Discogs lists the membership.
- `urllib3` moves from 2.8.0 to 2.8.1, which fixes four security problems of 2.8.0.

### Fix

- **deps**: update groovemap-runtime to 0.3.3 for the long-outage backoff fix
- **deps**: update urllib3 to 2.8.1

## v0.8.0 (2026-12-27)

### Release notes

#### Upgrading from v0.7.0

Do these in order. Each step was checked against the code of this release, v0.7.0 and musicbrainz-ingestion.

1. **Producer first: musicbrainz-ingestion v0.4.0 or newer (v0.6.1 is current).** From v0.4.0 every record builder (artists, labels, release groups, releases) stamps `dump_version`, and `extraction_complete` carries `record_counts` for all four streams, also when a run resumed. v0.3.0 and older stamp no `dump_version`. If your producer is older, upgrade it and let one full dump run before this step.
2. **Upgrade between dumps, with the queues drained.** Wait until v0.7.0 has handled the `extraction_complete` of the dump in flight, so one release applies each dump from start to end. Then stop v0.7.0 and start this release. What this release does with a message that has no usable `dump_version` (absent, null, or not `YYYYMMDD` or `YYYYMMDD-HHMMSS`): it dead-letters it on its first delivery as a `ContractViolation`, counts it in `records_dead_lettered`, and refuses the stream's next sweep. v0.7.0 applied such a message and stamped nothing. Only a producer older than v0.4.0 sends them, so none are left if a dump from v0.4.0 or newer has been applied and the queues are empty. To tell, open the queue `groovemap-musicbrainz-brainzgraphinator-<stream>` and its `.dlq` in the RabbitMQ management UI, use Get messages with "Nack message requeue true", and look for `dump_version` in the payloads; after the upgrade, the error log "Dead-lettering record missing catalog-event match keys" names the missing key. Do not replay a dead letter that has no `dump_version`: it fails again and blocks the next sweep. Dead letters that do carry one are safe to replay: a record older than its node's stamp is skipped and counted in `records_skipped_older`. Discarding a dead-letter queue loses those records' updates from that dump. If that is the dump in flight, its sweep is refused (`record_count_shortfall`) and the next dump, which resends every record, repairs it.
3. **Neo4j user: schema rights.** At startup, after the membership split and before any consumer, the service runs `CREATE CONSTRAINT ... IF NOT EXISTS` for four uniqueness constraints, in database `neo4j`. On Neo4j Enterprise the user needs the constraint-creation privilege, which the built-in `architect` role holds (`publisher` does not). Without it startup fails with "Failed to prepare the withdrawal state" and exits with status 1, so a restart policy loops. Check beforehand with `SHOW USER PRIVILEGES` (Enterprise; with no name it shows the current user) or by running one `CREATE CONSTRAINT` yourself and dropping it. Neo4j Community has no fine-grained roles: its one user can create constraints, so nothing needs granting. Not tested on Enterprise.
4. **Disk and speed.** The 2.5 GB for the ledger is an extrapolation: it was measured at 2 million markers (about 183 to 250 bytes per marker) and scaled to 10 million. The 9% slower batched path was measured once, on one machine (200,000 artist records, a 6-CPU Mac, Neo4j Community in Docker). Check free space for 3 GB or more and treat both figures as an estimate. See "Ledger cost" under [when the sweep is refused](docs/graph-enrichment.md#when-the-sweep-is-refused).
5. **Start the first complete dump with `MB_WITHDRAWAL=log-only`.** This release's sweep checks things v0.7.0's never did (the record count and the share limit), and no one has seen them run against your graph. `log-only` runs every check and logs, at error level, the refusal the sweep would make with its counts, or, at warning level, what it would withdraw. Read that log, then restart with `MB_WITHDRAWAL=true` before the next dump completes. A log-only dump is **not swept**: it changes neither the graph nor the state nodes, so the next dump sweeps what both would have. The cost is that stale MusicBrainz data stays one dump longer. Dead letters and ledger markers are recorded in every mode.
6. **The first dump after the upgrade.** If any record of a dump was applied by v0.7.0, this release counts the dump short, refuses its sweep (`record_count_shortfall`), and health is `unhealthy` with the stream under `withdrawal_blocked` until the next dump sweeps. Step 2 avoids it; if you could not, it happens once, for one dump, whatever the producer's schedule. Restarting does not help: the refusal is persisted and a redelivered signal repeats the decision, so an orchestrator that restarts on `unhealthy` gains nothing. The service keeps consuming.
7. **Order against `discogs-graph-enricher`.** For an upgrade from v0.7.0 the order does not matter for the split: v0.7.0 already split the graph, so there is nothing left to split first and no marks appear. Its existing plain edges stay unmarked, and nothing tells them from Discogs' own; a Discogs re-projection that runs after the upgrade still deletes the ones Discogs does not list. Only an upgrade that skips v0.7.0 must start this service first. See [startup split](docs/graph-enrichment.md#startup-split).
8. **Going back to v0.7.0.** The graph stays valid and v0.7.0 reads it: it leaves behind the four `MusicBrainzEnricher...Record` marker labels and their constraints (v0.7.0 never matches those labels), `mb_created` on plain `MEMBER_OF` edges (v0.7.0 does not read it from them, and the Discogs enricher's re-projection still removes or keeps them as the startup split note below describes), and extra properties on the `(:MusicBrainzEnricherState)` nodes (`blocked_reason`, `gate: skip_refused`). Nothing needs deleting. Two things do change. v0.7.0 sweeps on trust again: no record count and no share limit. And v0.7.0 reads a stream blocked by a refusal as blocked by an older dump, so its next clean `extraction_complete` sweeps and clears the block, including after a `withdrawal_share` refusal that this release would have kept. A signal re-published for the very dump this release refused makes v0.7.0 fail on the state `gate` value `skip_refused`, so do not re-publish it. Stop this release before you start v0.7.0.

#### Breaking changes

- **No MusicBrainz relationship touches an ambiguous artist.** When one dump gives one Discogs id to two MusicBrainz entities, every MusicBrainz relationship of that dump (or an older one) with the node at either end is now retracted, whichever artist's record asserted it, and no later one of that dump is written. v0.7.0 retracted only the edges the ambiguous artist's own records asserted, so another artist's relation could still attach to a node the service had refused to identify. Skipped writes count as `relationships_skipped_ambiguous`, a new health counter. The edges come back once a newer dump links the node. A relationship write now also locks both artists before it reads whether either is ambiguous. See [one Discogs id, two MusicBrainz entities](docs/graph-enrichment.md#one-discogs-id-two-musicbrainz-entities).
- **The startup split marks what it cannot attribute.** The v0.7.0 split turned every combined membership into a MusicBrainz edge plus a plain edge that read as Discogs', including memberships only MusicBrainz ever asserted, and that plain edge outlived MusicBrainz's withdrawal. The plain edge now carries `mb_created: true`: unattributed until the Discogs enricher next writes either artist, when its MERGE removes the mark (Discogs lists the membership) or its prune deletes the edge (it does not). Readers that count Discogs memberships should leave out a `MEMBER_OF` with no `source` that carries `mb_created`. A routine Discogs load does not clear the marks, because the Discogs enricher skips unchanged records; a load that re-projects every artist does. Upgrading `discogs-graph-enricher` from a release before v0.11.0 gives one such load: let this service start (and split) first. A graph whose Discogs re-projection already ran before the split keeps its marks until Discogs edits those artists or raises its `PROJECTION_VERSION`. A graph v0.7.0 already split has no marks, and nothing tells its plain edges from Discogs' own; the same Discogs re-projection still deletes the ones Discogs does not list. See [startup split](docs/graph-enrichment.md#startup-split).
- **The withdrawal sweep runs only for a dump this service applied in full.** v0.7.0 swept on trust at `extraction_complete`, so a signal with no records behind it, or a dump whose record for a node was dead-lettered for any reason but a missing match key, erased MusicBrainz data the dump still had while health stayed healthy. Now every dead letter is persisted on the stream's `(:MusicBrainzEnricherState)` node, counted in `records_dead_lettered`, and refuses the stream's sweep, across restarts, until a clean newer dump. The signal's `record_counts` must match the records this service applied for the dump: a shortfall requeues the signal up to 3 times, then refuses, and a signal without a count is refused. A sweep that would withdraw more than `MB_WITHDRAWAL_MAX_SHARE` (default `0.05`) of the stream's MusicBrainz nodes or relationships, and more than `MB_WITHDRAWAL_SHARE_FLOOR` (default `100`) of them, is refused. A refusal withdraws nothing, is logged at error, and reports `unhealthy` with the stream under `withdrawal_blocked`. Every reason but `withdrawal_share` ends when a newer dump sweeps; `withdrawal_share` does not end by itself when the removal is genuine: raise `MB_WITHDRAWAL_MAX_SHARE` above the logged share and restart before the next dump completes. The service keeps consuming. A dump a previous release started applying counts short and is refused; the next dump sweeps. See [when the sweep is refused](docs/graph-enrichment.md#when-the-sweep-is-refused).
- **Records without a usable `dump_version` are dead-lettered.** `dump_version` is now a match key of every stream: it may not be null and must be `YYYYMMDD` or `YYYYMMDD-HHMMSS`. A record without it counts as `failed` with `error.type=ContractViolation` and blocks the stream's sweep. musicbrainz-ingestion has stamped every record since v0.4.0.
- **The service needs Neo4j schema rights and more store.** Each applied record is marked, in the same transaction as its write, on one ledger node per record id (`MusicBrainzEnricherArtistRecord`, `MusicBrainzEnricherLabelRecord`, `MusicBrainzEnricherReleaseGroupRecord`, `MusicBrainzEnricherReleaseRecord`). At startup the service creates a uniqueness constraint for each (`musicbrainz_enricher_<stream>_record_id`), so its Neo4j user needs schema rights. The ledger takes about 2.5 GB of store for a 10 million record dump, and the batched path writes about 9% fewer records per second. See "Ledger cost" under [when the sweep is refused](docs/graph-enrichment.md#when-the-sweep-is-refused).
- **New settings: `MB_WITHDRAWAL`, `MB_WITHDRAWAL_MAX_SHARE`, `MB_WITHDRAWAL_SHARE_FLOOR`.** `MB_WITHDRAWAL=log-only` runs every check and logs what a sweep would withdraw, or why it would be refused, and changes nothing; `false` skips the sweep. An invalid value of any of them stops startup with exit status 2.

#### Other changes

- The Discogs enricher's `MEMBER_OF` merge and prune statements are pinned from `discogs-graph-enricher` at `0cb30ca9daefa43e85d810d72a442105610e233e` in `contracts/discogs-memberships/v1`. `just contract-check` fails if a re-pin drops a rule this service's withdrawal relies on, and the integration tests run the pinned statements instead of a hand-written stand-in. `scripts/pin-discogs-memberships.py` moves the pin.

### Fix

- **withdrawal**: sweep only a dump this service applied in full
- **projection**: keep MusicBrainz edges off ambiguous artists and mark unattributed split memberships

## v0.7.0 (2026-12-25)

### Release notes

#### Breaking changes

These changes need action from existing deployments and readers. Each item says what to do.

- **`/health` answers 503 until startup completes.** It returns 503 with `starting` until Neo4j is verified, RabbitMQ is connected and every consumer is registered, and 503 with `unhealthy` while the Neo4j circuit breaker is open. It used to answer 200 from process start. Any gate that waits for health (a compose `depends_on` condition, a load balancer, an orchestrator probe) must allow for the wait, and any alert on health must expect the 503.
- **Telemetry reports a new `service.name`.** Without `OTEL_SERVICE_NAME`, `service.name` is now `musicbrainz-graph-enricher` (it was `brainzgraphinator`), and `service.version` is now set. Update dashboards and alerts that match the old name, or set `OTEL_SERVICE_NAME=brainzgraphinator` to keep it.
- **Zero is refused for some numeric settings.** Every numeric setting is validated at startup. A bad one exits with status 2 and one log line per setting. `NEO4J_BATCH_SIZE=0` used to be clamped to 1, and `0` for `QUEUE_CHECK_INTERVAL`, `STUCK_CHECK_INTERVAL` or `IDLE_LOG_INTERVAL` used to start. Set each to at least 1.
- **Unknown command-line arguments exit 2.** `--help` and `--version` are new and exit 0. Any other argument exits with status 2 before startup. Fix any launcher that passes extra arguments.
- **Withdrawal removes data a dump no longer asserts.** At `extraction_complete`, the service removes `mbid` and `mb_*` properties from nodes stamped by an older dump, MusicBrainz `ISSUED_ON` edges and the media they orphan, and MusicBrainz artist relationships. Discogs data stays. Readers must treat the absence of these values after MusicBrainz drops them as correct. There is no switch to turn this off. See [dump versions and withdrawal](docs/graph-enrichment.md#dump-versions-and-withdrawal).
- **An ambiguous Discogs id links neither entity.** When one dump gives one Discogs id to two MusicBrainz entities, neither is linked, and the node keeps the sorted MBIDs in `mb_ambiguous_mbids`. The last delivery used to win. Readers that join on `mbid` find no match for these ids until a newer dump decides them.
- **A shared membership is two edges.** A `MEMBER_OF` that both catalogs assert is one edge per `source`. The old merge combined them into one edge. At startup the service splits each combined membership once, and rerunning it changes nothing. Readers that count memberships must count per `source`.
- **Records missing match keys block the withdrawal sweep.** A record that lacks a key the enricher matches on (`discogs_artist_id`, `discogs_label_id`, `discogs_master_id`, `discogs_release_id`, an artist's `relations`, or a relation's `type`, `target_type`, `direction` or, for an artist target, `target_discogs_artist_id`) is dead-lettered on its first delivery and counts as `failed` with `error.type=ContractViolation`. A null value is still an ordinary unmatched record. The violation is persisted on a `(:MusicBrainzEnricherState {stream})` node, and while it is blocked the service reports `unhealthy`, also after a restart. The block lifts when a newer dump of the stream completes with no violation. Fix the upstream field, or see [match keys](docs/graph-enrichment.md#match-keys) for the Cypher that lifts it by hand. The current musicbrainz-ingestion producer writes every one of these keys, so no record it sends is affected. No configuration change; the new node label needs no schema change.
- **Releases no longer attach the Python wheel or sdist.** Neither could be installed on its own, because both require `groovemap-runtime`, which is not on any package index. Consumers should use the image. Its attested evidence is now `provenance.json` (commit, `Dockerfile` and `uv.lock` digests, `groovemap-runtime` revision) with the checksums, SBOM and notices.

#### Other changes

- Undecodable deliveries (malformed JSON, a JSON body that is not an object, and deterministic client errors) are dead-lettered on first delivery, not after 500 paced requeues.
- The JSON codec moves from `orjson` to `meteorjson`, and `groovemap-runtime` is pinned to `a81314453ac6d72870d415567d0fac330e5a9278`. Both are security-driven. The persistence producer contract is unchanged.
- `just install-check` installs exactly what the image installs and fails on any version that differs from `uv.lock`.

### Fix

- **security**: reject a bare carriage return in workflow files read by the automation pin check
- **telemetry**: report the public service name and version on the OTEL resource
- **cli**: validate all configuration before the startup delay; add --help and --version
- **config**: validate every numeric setting at startup and exit 2 cleanly
- **projections**: close the relations gate once every writable relation is written
- **release**: stop attaching distributions that cannot install on their own
- **withdrawal**: persist contract violations and block the sweep until a clean dump
- **enrichment**: dead-letter catalog events missing their match keys
- **delivery**: dead-letter records no retry can repair on first delivery
- **health**: report starting until ready and unhealthy while Neo4j's breaker is open
- **projection**: keep Discogs memberships out of the MusicBrainz MERGE
- **projection**: link neither MusicBrainz entity when one dump gives a Discogs id two
- **tests**: import the patched JSON codec in the withdrawal tests
- **security**: pin patched runtime with verified consumer compatibility
- **security**: install patched JSON codec from locked hashes
- **projection**: withdraw what a MusicBrainz dump no longer asserts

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
