# Graph enrichment

`musicbrainz-graph-enricher` updates existing GrooveMap Neo4j nodes only when a MusicBrainz
event carries the corresponding Discogs identifier. An unmatched record, one whose identifier is
null, is acknowledged and counted as `entities_skipped_no_discogs_match`; it does not create a new
node. A record that lacks the identifier key altogether is not unmatched: it is dead-lettered as a
contract violation (see [match keys](#match-keys)). A record whose
dump links another MusicBrainz entity to the same Discogs node is acknowledged and counted as
`entities_skipped_ambiguous_match`, and neither entity is linked (see
[one Discogs id, two MusicBrainz entities](#one-discogs-id-two-musicbrainz-entities)).

## Match keys

The producer writes every key the enricher matches on into every record, with `null` when the dump
has no cross-reference. A missing key would otherwise read exactly like `null`, so an upstream field
rename would have every record acked as unmatched while the service stayed healthy. The enricher
therefore requires, before it writes anything:

| Stream | Keys every record carries (null allowed) |
| --- | --- |
| `artists` | `discogs_artist_id`, `relations`; each entry of `relations` carries `type`, `target_type` and `direction`, and an entry whose `target_type` is `artist` also carries `target_discogs_artist_id` |
| `labels` | `discogs_label_id` |
| `release-groups` | `discogs_master_id` |
| `releases` | `discogs_release_id` |

Every stream's records also carry `dump_version`, which may not be null: it must be shaped
`YYYYMMDD` or `YYYYMMDD-HHMMSS` (see [dump versions and withdrawal](#dump-versions-and-withdrawal)).
A record's `dump_version` stamps what it asserts, and its dump's sweep withdraws what was not
stamped, so a record with no usable version would be acknowledged, write nothing, and then lose
its node's MusicBrainz data when the dump completes. Absent, null or unshaped, it is a contract
violation like a missing key, reported as `dump_version (not YYYYMMDD or YYYYMMDD-HHMMSS)` when it
is present but unusable.

A record that lacks one is rejected with `nack(requeue=False)`, so it lands in its stream's
dead-letter queue on the first delivery, with the error log "Dead-lettering record missing
catalog-event match keys" naming the missing keys. It counts as `failed` in
`groovemap.pipeline.messages` and carries `error.type=ContractViolation` on
`messaging.client.consumed.messages`. The health payload counts it in
`enrichment_stats.contract_violations` and per stream in `contract_violations` (both since the
process started).

### Every dead letter blocks the sweep

A contract violation is one way a record ends in the dead-letter queue. Every other way blocks the
stream's [withdrawal sweep](#dump-versions-and-withdrawal) the same way, because a dead-lettered
record never stamped its node with the dump and the sweep would withdraw data the dump still has:

| Dead letter | `error.type` | Dump it is attributed to |
| --- | --- | --- |
| A missing match key or unusable `dump_version` | `ContractViolation` | the record's, if usable |
| A missing or empty `id` | `ValidationError` | the record's |
| A value Neo4j rejects (a client error no retry can fix, such as an object where Neo4j wants a string) | the driver's, for example `CypherTypeError` | the record's |
| A body that is not JSON, or not a JSON object | `JSONDecodeError`, `InvalidMessageError` | none: the stream is known from the queue |
| A requeue past the runtime's budget (500 paced requeues, about 8 hours) | the last failure's | the record's |

A shape change upstream (a string that becomes an object) therefore dead-letters every record of
the stream and blocks the sweep, instead of letting it withdraw every node. Each dead letter is
counted in `enrichment_stats.records_dead_lettered` and per stream in `dead_lettered`.

Each one is persisted, before the delivery is rejected, on a `(:MusicBrainzEnricherState {stream})`
node in the same Neo4j database: the record's dump version when it carries one, or a flag when it
does not. The service writes it once per stream and dump. If the write fails, the delivery is
requeued instead of rejected and the violation stays pending in memory; the stream's next
`extraction_complete` writes it first, and is itself retried if it cannot. A record whose requeues
are used up is dead-lettered even if the write fails (Neo4j may be the reason it failed); its
dump's record count then still misses it, so the sweep is refused anyway (see
[when the sweep is refused](#when-the-sweep-is-refused)). While the node is `blocked`:

- the health payload lists the stream in `contract_violation_types` and in `withdrawal_blocked`
  (with the dump and the reason), and reports `unhealthy`. The service reads the nodes at startup,
  so a restart, including one an orchestrator makes because of this status, does not clear it;
- an `extraction_complete` whose dump dead-lettered a record skips the sweep and logs "Refusing
  the withdrawal sweep" at error level with `reason=dead_lettered`. The skipped dump is recorded
  as `blocked_version`.

A dead letter belongs to its record's dump version. One without a usable version belongs to the
stream's next `extraction_complete`, which on the stream's queue follows the dump's records. The node also records the newest signal decided
(`gated_version`, `gate`): a redelivery of that signal repeats its decision, and an older signal
arriving late sweeps nothing and changes nothing, so neither can close a newer dump's violation.

The block lifts by itself when a newer dump of the stream completes without a dead letter and its
sweep is not refused: its `extraction_complete` sweeps as usual, then sets `blocked` to false unless
a later dump's violation was recorded in the meantime, and health turns healthy. To lift it by
hand, for example after the producer was fixed and the same dump was re-published, replay or
discard the stream's dead-letter queue first, then run this and restart the service so health
rereads it:

```cypher
MATCH (s:MusicBrainzEnricherState {stream: 'artists'})
SET s.blocked = false, s.blocked_reason = null, s.violation_versions = [], s.unversioned_violation = false
```

Lifting by hand turns health healthy; it does not sweep. The refused dump's signal keeps its
recorded decision, so a redelivered or re-published one is skipped again, and what that dump no
longer has is withdrawn by the stream's next dump.

The keys are declared in `contracts/catalog-events/v1/match-keys.json`, which
`tests/test_match_keys.py` keeps equal to `brainzgraphinator/match_keys.py`. The full per-stream
fixtures beside it, `contracts/catalog-events/v1/fixtures/musicbrainz-*.full.json`, are the payload
shapes musicbrainz-ingestion's parser emits at the pinned producer commit (its `parse_mb_*_line`,
`extract_entity_rels` and `enrich_relations`), and `just contract-check` fails when one of them
lacks a match key or carries a `dump_version` that does not match `dump_version_pattern`. The
producer's own fixtures in the promoted `contract.json` carry only a few display fields, so they
cannot show a renamed match key.

**`dump_version` and the pinned producer contract.** The pinned producer commit (`source.json`'s
`producer_commit`) predates `dump_version`: its event schema does not name it. The producer stamps
it on every data message from v0.4.0 (commit `0fcace8`), and v0.6.1's schema declares it but does
not require it, because messages published before it existed have none. The pin, the vendored
schema and the generated binding stay as they are; this service requires the field on its own
side, as a match key. The full fixtures carry it as `parse_mb_*_line` stamps it at v0.6.1, with a
dump-shaped example value (`source.json` records this beside the fixture digests), so
`just contract-check` fails if a re-promoted fixture drops it. Records queued by a producer older
than v0.4.0 (v0.3.0 and earlier) carry none and are dead-lettered.

## Node properties

| Node | Match input | MusicBrainz properties written |
| --- | --- | --- |
| `Artist` | `discogs_artist_id` | `mbid`, `mb_type`, `mb_gender`, begin/end dates and areas, `mb_area`, `mb_disambiguation`, `mb_updated_at` |
| `Label` | `discogs_label_id` | `mbid`, `mb_type`, `mb_label_code`, begin/end dates, `mb_area`, `mb_updated_at` |
| `Master` | `discogs_master_id` | `mbid`, `mb_type`, `mb_secondary_types`, `mb_first_release_date`, `mb_disambiguation`, `mb_updated_at` |
| `Release` | `discogs_release_id` | `mbid`, `mb_barcode`, `mb_status`, `mb_release_group_mbid`, `mb_country`, `mb_release_events`, `mb_updated_at`, `mb_media_families`, `mb_medium_count` |

Every enriched node also carries `mb_hash` (see [replays](#replays-of-unchanged-data)) and
`mb_dump_version` (see [dump versions and withdrawal](#dump-versions-and-withdrawal)); artists
also carry `mb_relations_hash`.

Discogs identifiers are converted to strings before matching because GrooveMap graph nodes use
string `id` properties.

## Relationship outputs

Artist events may create these canonical edges:

| MusicBrainz relation | Neo4j edge |
| --- | --- |
| member of band | `MEMBER_OF` |
| collaboration | `COLLABORATED_WITH` |
| teacher | `TAUGHT` |
| tribute | `TRIBUTE_TO` |
| founder | `FOUNDED` |
| supporting musician | `SUPPORTED` |
| subgroup | `SUBGROUP_OF` |
| artist rename | `RENAMED_TO` |

Both endpoints must resolve to existing `Artist` nodes. Edges are merged idempotently on
`source: 'musicbrainz'`, which is part of the MERGE pattern, as it is for media edges. They carry
`mb_created: true`, `mb_dump_version`, the newest dump that asserted them, and `mb_owners`, the
Discogs ids of the artists whose records asserted them in that dump (a relation usually appears on
both its artists' records). Backward MusicBrainz relations swap their endpoints before creation
so the stored edge follows the canonical direction. A relation whose target resolves to the
artist's own Discogs id (two MusicBrainz entities on one Discogs id, related to each other) would
be a self-loop: it is skipped and counted as `relationships_skipped_self_reference`. A relation
with an endpoint that is [ambiguous](#one-discogs-id-two-musicbrainz-entities) for the relation's
dump is skipped too, and counted as `relationships_skipped_ambiguous`.

### Memberships Discogs also asserts

The Discogs enricher writes `MEMBER_OF` too, with no `source` and its own flags,
`listed_by_group` and `listed_by_member`. Each catalog owns its own edge: this service's MERGE
carries `source: 'musicbrainz'` in the pattern, and a Discogs write creates or claims only the edge
without `source`. So a membership both catalogs assert is two edges between the same artists,
whichever loaded first, and neither catalog deletes the other's. Traversals that ignore provenance
(shortest paths, Explore) see the same `MEMBER_OF` type either way; count members with `DISTINCT`.

A graph can still hold **one** edge for both catalogs, from before both sides followed that rule:
this service before its MERGE carried `source`, or a `discogs-graph-enricher` up to v0.11.3, whose
MERGE matched a MusicBrainz edge too, took it over and removed `mb_created`. The
[startup split](#startup-split) and the next Discogs write of the membership each separate it.

| Graph state | Means | When MusicBrainz withdraws it |
| --- | --- | --- |
| A `source: 'musicbrainz'` edge with `mb_created`, no Discogs edge beside it | Only MusicBrainz asserts it | Deleted |
| A `source: 'musicbrainz'` edge beside a Discogs edge (no `source`) | Each catalog asserts it on its own edge | The MusicBrainz edge is deleted, whether or not it still has `mb_created` |
| One `source: 'musicbrainz'` edge without `mb_created` | Shared, from an older graph: it may hold both assertions | Loses `source`, `mb_dump_version` and `mb_owners` and stays, as Discogs' |
| An edge with no `source` and `mb_created: true` | Unattributed: left by the [startup split](#startup-split), which cannot tell whether Discogs asserts it | Untouched. It still counts as a Discogs edge beside a MusicBrainz one, so that edge is deleted |

These rules rest on the Discogs enricher's own statements, which this repository pins byte for byte
from a `discogs-graph-enricher` commit in
[`contracts/discogs-memberships/v1`](../contracts/discogs-memberships/v1/contract.json). Each
Discogs artist write first prunes, then writes, in one transaction:

- Its write of a membership a record lists locks both artists, then creates the edge without
  `source` or claims the one there, sets the flag of the record's own end (`listed_by_group` for
  the group's record, `listed_by_member` for the member's), and removes `mb_created` from it. A
  shared edge beside it (`source: 'musicbrainz'` with a Discogs flag or without `mb_created`) hands
  its flags to the Discogs edge and is left to MusicBrainz, marked `mb_created`. An edge that is
  MusicBrainz's alone is not touched.
- Its prune of a membership a record no longer lists clears only that record's own flag. While the
  other end's flag is still set, the edge stays. When none is left, it marks a
  `source: 'musicbrainz'` edge `mb_created`, handing a shared one back to this service, and deletes
  every other edge, the unattributed ones included. It never deletes an edge that carries
  `source: 'musicbrainz'`.

`just contract-check` fails when the pinned statements stop doing either, and the integration
tests run the pinned statements wherever Discogs writes a membership. To move the pin, run
`uv run python scripts/pin-discogs-memberships.py <discogs-graph-enricher checkout> <commit>`; it
reads the files at that commit with `git show`, not from the working tree.

#### Startup split

Before this rule, the MERGE set `source` after matching, so a MusicBrainz membership took over the
Discogs edge and relabelled it. At startup, before any consumer starts, the service splits every
edge in the third row's state: a new `source: 'musicbrainz'`, `mb_created` edge beside it takes
over its stamp and owners, and the old edge loses its MusicBrainz properties. It runs in chunks of
1000, each of which finds its own candidates, locks them and reads them again, and logs
`relationships_split`; once every edge is split it finds nothing. A failure stops startup. An edge
without `mb_created` that has a Discogs edge beside it, the table's second row, needs no split: it
only gets its `mb_created` back.

A start with nothing left to split runs one statement: one pass over the `MEMBER_OF` edges, a few
database hits each. Whether Discogs has an edge beside a MusicBrainz one is read once per chunk,
from the members' own edges, here, in the withdrawal sweep and when an artist becomes ambiguous.
It is never a subquery such as `NOT EXISTS { ... }`: Neo4j runs a subquery's plan once per row, and
depending on its statistics it planned this one as a scan of every relationship in the graph.

Each chunk locks the artists of its candidates first and the edges after them. The artists are
sorted by their `id` property, compared as strings (`'10'` before `'2'`), the order this service's
relationship writes use. Before, the split locked the edges first and needed the artists when it
committed, while a Discogs write holds artists and wants the edge, so the two could deadlock.

A Discogs artist write takes the same order as of `discogs-graph-enricher` commit `f053977`: it
first locks every artist it writes or references, sorted the same way. Up to v0.11.3 it locked its
own records' artists first and then the ones they list, in no fixed order. The shared order means
**fewer deadlocks, not none**, because some writes still lock artists in another order:

- a Discogs release or master write, which locks the artists it credits in record order;
- a Discogs artist write that deletes an edge its record no longer lists: it finds the artist at the
  other end only then, so it can deadlock with another write that withdraws an edge between the same
  two artists;
- in another replica of this service, a record batch (its own artists, as delivered), the withdrawal
  sweep of artist nodes, and the retraction of the edges of an
  [ambiguous artist](#one-discogs-id-two-musicbrainz-entities).

When one of them holds the later of two artists and wants the earlier, Neo4j fails one side, and the
retry of its managed transaction, which both services use, runs it again. How often that happens also
depends on how long a chunk holds its locks, so the split runs three statements under them, or four
when an edge only needs its mark.

The split cannot tell what the old edge was. Discogs may assert it (a Discogs membership the old
MERGE took over, or one an older Discogs enricher took over after MusicBrainz created it), or it may be a membership
only MusicBrainz ever asserted, written before `mb_created` existed. So the old edge keeps no
`source` but gets `mb_created: true`: it is **unattributed**, and readers that count Discogs
memberships should leave out an edge with no `source` that carries `mb_created`. The mark is
cleared by the Discogs enricher's next write of either artist: its write removes the mark when the
record lists the membership, and its prune deletes the edge when it does not. When MusicBrainz
withdraws its own edge in the meantime, the unattributed edge stays, still marked.

The Discogs enricher writes an artist only when its version gate lets the record through: a record
whose content and projection are unchanged is skipped, prune included. So a routine Discogs load
does **not** clear the marks. What clears them is a Discogs load that re-projects every artist:

- **Upgrading `discogs-graph-enricher` from a release before v0.11.0.** Those releases wrote no
  `projection_version`, so the first Discogs load after the upgrade re-projects every artist and
  clears every mark. Run the split first: upgrade this service and let it start before that load.
- **A graph that already had that re-projection before the split ran** keeps its marks. They clear
  only as Discogs edits the artists involved, or at the next load after the Discogs enricher raises
  its `PROJECTION_VERSION`, which re-projects every record once.

A graph v0.7.0 already split carries no marks: that release left the old edge plain, and nothing
now tells it from a Discogs edge. The same Discogs re-projection still deletes the ones Discogs
does not list.

The marks still left can be counted with
`MATCH ()-[r:MEMBER_OF]->() WHERE r.source IS NULL AND r.mb_created IS NOT NULL RETURN count(r)`.

```mermaid
flowchart TD
    Event[MusicBrainz artist event]
    Match{Source Artist exists by Discogs id?}
    Node[Update existing Artist]
    Relations{Supported relations?}
    Target{Target id and node resolve?}
    Edge[MERGE canonical relationship]
    EntitySkip[Count skipped entity]
    EdgeSkip[Count skipped relationship]
    Done[Acknowledge delivery]

    Event --> Match
    Match -->|no| EntitySkip --> Done
    Match -->|yes| Node --> Relations
    Relations -->|no| Done
    Relations -->|yes| Target
    Target -->|yes| Edge --> Done
    Target -->|no| EdgeSkip --> Done
```

## Media outputs

A matched release also carries its canonical media into the graph. The event's `media` block is
the vocabulary verdict defined by
[ADR 0007](https://github.com/groovemap-music/design/blob/main/docs/adr/0007-canonical-media-taxonomy.md)
and produced by `musicbrainz-ingestion`; the enricher writes it as nodes and edges rather than
re-deriving it:

| Output | Shape |
| --- | --- |
| `Medium` | Merged on the canonical medium id, with `family` and `label` set on creation only |
| `MediaFamily` | Merged on the family name |
| `(:Medium)-[:IN_FAMILY]->(:MediaFamily)` | Files each medium under its family |
| `(:Release)-[:ISSUED_ON {qty, source}]->(:Medium)` | Merged with `source: 'musicbrainz'`, `qty` the number of that medium the release has |
| `Release.mb_media_families` | The block's sorted family ids |
| `Release.mb_medium_count` | The number of items in the canonical media block — see Quantity and counting |

`Medium` and `MediaFamily` nodes are shared with the Discogs graph enricher on purpose. Both
services key them on the same vocabulary ids, so a medium is one node no matter which catalog
first saw it. Medium properties are written `ON CREATE` only, so neither enricher rewrites the
other's node on every event.

The edges are not shared. `source` is part of the `ISSUED_ON` merge pattern, not a property set
afterwards, so a release known to both catalogs holds one edge per catalog to the same medium
and the API can reconcile the two. A Discogs-sourced edge is never matched, updated, or
deleted here.

When a release's media change, the `ISSUED_ON` edges this service wrote to media the release no
longer has are deleted. A `Medium` node that edge pointed at is then deleted too, but only when
no `ISSUED_ON` edge from any catalog still reaches it and nothing but its own `IN_FAMILY` edge
touches it. A medium Discogs, or another release, still uses is never pruned, and `MediaFamily`
nodes never are. Orphans left by releases processed before this rule are not swept retroactively.

The orphan check runs once per medium a release dropped, and stays cheap. Profiled on Neo4j 2026
with fresh, stale and resampled statistics, beside 5,000 other `ISSUED_ON` edges, the statement that
holds it took 2,544 to 3,348 db hits for 200 dropped media, 180 of them still in use. It took 18
for one medium that 5,000 other releases use, because the check stops at the first edge that keeps
the medium.

Every statement that matches a node by its id tells Neo4j to seek it (`USING INDEX SEEK`), on every
label and on both write paths. Without the hint the plan follows the statistics of the moment. In
one of two runs on the same graph, the two statements that lock a release's media read the whole
index of `Release` ids for a single message: 5,182 db hits for 5,181 releases, and more with every
release in the graph.

One scan is left. The media summary can read the whole index of `Medium` ids once, when Neo4j
expects that to cost less than the release's own edges. A hint cannot prevent it, because the
statement asks for the media that are not in a list, and it does not grow with the catalog: the ids
come from the canonical taxonomy, which lists 55.
`tests/integration/test_real_neo4j_statement_plans.py` fails if a plan reads any other index, or a
label or relationship type, as a whole. Only the withdrawal sweep may read its label, once per pass,
to find what is stale.

## Replays of unchanged data

Every enrichment SET is gated on `mb_hash`, a versioned SHA-256 of exactly what the event
projects: the node properties, the supported relations (artists) and the canonical media block
(releases). When the stored digest matches, the statement writes nothing, and neither the
relationship nor the media statements run. A requeued or re-run message therefore costs a
read, not a write. The one exception is an unchanged record from a newer dump, which still raises
the node's `mb_dump_version` (and, on the batched path, its relationships'). `replays_skipped_unchanged` counts these matches.

`mb_updated_at` is stamped only when the node is written, so it records when the MusicBrainz data
last changed in the graph. It is the time this service wrote the change, not when MusicBrainz made
it: record ordering uses the event's `dump_version`, stamped as `mb_dump_version` (see
[dump versions and withdrawal](#dump-versions-and-withdrawal)). A node enriched before the gate existed has no digest and is rewritten once.
Changing the projection shape means bumping `HASH_VERSION` in `_projections.py`, which rewrites
every node once on its next event.

### Relationships, duplicates and the override

- **Relationships have their own digest.** An artist's `mb_relations_hash` is stored only after
  every supported relation was projected. A relation whose target Artist is not in the graph yet
  leaves the digest unset, so each replay retries it until the target appears; the node's own
  `mb_hash` never gates it. The per-message path (`NEO4J_BATCH_MODE=false`, and the replay of a
  failed batch) does not gate relationships at all, because its MERGEs are idempotent.
- **Duplicates in one batch collapse to the newest record.** Two events for the same Discogs id in
  one flush leave the node as in-order delivery would: the one from the newer dump wins. Two from
  the same dump are the same MusicBrainz entity delivered twice (the later one is applied), or two
  entities, which link neither (see below). The other does not project its relations or media.
- **Forcing a reprojection.** `MB_REPLAY_GATE=false` (read at startup) disables both gates, so every
  event rewrites its node and re-projects its relationships and media. Use it after repairing the
  graph by hand; remove it afterwards. Bumping `HASH_VERSION` does the same once, for a change in
  the projection itself.

## One Discogs id, two MusicBrainz entities

Nothing upstream makes the Discogs id unique: `musicbrainz-ingestion` takes the first Discogs URL
of each MusicBrainz entity, so one dump can resolve two entities (a person and their project, two
releases) to the same Discogs node. Keeping either one would make the graph depend on the order
the records happen to arrive in, so **a dump that links two or more MBIDs to one node links none
of them**, whatever the order and batching:

- The node keeps its Discogs properties and loses every MusicBrainz property (`mbid`, the `mb_*`
  fields, `mb_hash`, an artist's `mb_relations_hash`, a release's media summary and its
  musicbrainz `ISSUED_ON` edges). It keeps `mb_dump_version`, stamped with that dump, and gains
  `mb_ambiguous_mbids`, the sorted MBIDs that claimed it.
- Every MusicBrainz relationship that touches the artist is retracted, whichever artist's record
  asserted it: the node does not say which of the entities it is, so it says nothing about who
  they relate to. An edge stamped with that dump or an older one is deleted (or, for a `MEMBER_OF`
  that holds Discogs' assertion too, loses only its MusicBrainz claim), exactly as the withdrawal
  sweep would treat it (see [memberships Discogs also asserts](#memberships-discogs-also-asserts)).
  An edge a newer dump already asserted stays until that dump decides. Discogs' own edges are
  never touched.
- No relation of that dump (or an older one) is written to the node afterwards, from either end:
  it is skipped and counted as `relationships_skipped_ambiguous`. A relationship write locks both
  artists before it reads whether either is ambiguous, so a refusal committed at the same moment
  is never missed. The other artist's relations are projected again with its next record (its
  relations digest is dropped), so the edge comes back once a newer dump links the node.
- Every record of that dump for the node is refused, counted as
  `entities_skipped_ambiguous_match`, and logged at warning level with all the MBIDs the first
  time each one is seen; a replay of the same dump writes nothing.

"Same dump" is judged against the node's stamp. A record from a newer dump decides again from
scratch: it is linked, and the verdict is cleared, unless that dump also brings another MBID. So
does a record from a later run of a dump that was already complete (see
[running the same dump again](#running-the-same-dump-again)). A record with no usable version counts as one more dump of its own. The MBID briefly written by the
first record of an ambiguous dump is removed when the second arrives, so between those two
deliveries the node may show it. Two records for one node written in separate transactions at the
same moment can still race on the node, as any two concurrent writes of it can.

Fix the duplicate Discogs link in MusicBrainz to resolve the ambiguity: the next dump then links
the remaining entity. If the producer chose the link wrongly, fix it there and run the same dump
again.

## Dump versions and withdrawal

Every record message carries the `dump_version` of the MusicBrainz dump it came from, and the
stream's `extraction_complete` carries the same value as `version`. Only versions shaped
`YYYYMMDD` or `YYYYMMDD-HHMMSS` count, compared as strings, which for those shapes is dump order:
the same rule as `musicbrainz-sql-loader`'s ordering guard.

**Stamping.** Every node this service enriches, and every artist relationship it asserts, stores
the newest dump that asserted it as `mb_dump_version`. The stamp is written even when the
payload-hash gate skips the enrichment, and even when the relations digest skips the relationship
MERGEs, because an unchanged record is still present in the new dump. A replay of the same dump
writes nothing until that dump is complete; after that it is the dump's next run, and only raises
the stamps (see [running the same dump again](#running-the-same-dump-again)).

**Ordering.** A record from a dump older than the node's stamp writes nothing: not the node, its
stamp, its relationships or its media. It is acknowledged and counted as `records_skipped_older`.
A node with no stamp takes any record. A dead letter replayed after a newer dump has loaded
therefore cannot bring back what that dump dropped. A record with no usable version never reaches
the graph: it is a [contract violation](#match-keys).

**Withdrawal.** When a stream's `extraction_complete` arrives, the service first waits for every
delivery of that stream that arrived before it to settle, and holds back the stream's records that
arrive after it until it is decided. Then, unless the sweep is
[refused](#when-the-sweep-is-refused), it withdraws what the dump no longer asserts:

| Stale (stamp older than the dump) | What happens |
| --- | --- |
| `Artist`, `Label`, `Master` or `Release` node | `mbid` and every `mb_*` property this service writes (`mb_ambiguous_mbids` too) are removed. Discogs properties stay. |
| `Release` node | Also loses its musicbrainz-sourced `ISSUED_ON` edges, and any `Medium` they leave orphaned (see [media outputs](#media-outputs)). |
| Artist relationship it created | Deleted. Only the `artists` stream sweeps relationships. |
| `MEMBER_OF` that holds Discogs' assertion too | Loses `source`, `mb_dump_version` and `mb_owners` and stays, as Discogs' (see [memberships Discogs also asserts](#memberships-discogs-also-asserts)). |

So a MusicBrainz entity that is deleted, or whose Discogs link is removed or re-pointed, leaves no
`mbid` behind on the old node, and a relation an editor removes is removed from the graph. A record
requeued behind the signal is not yet applied, so the signal is requeued behind it (see below); if
the sweep still ran first, the redelivered record writes its node back.

The sweep first reads the ids of everything stale, once per pass and without a lock. A pass is one
label or relationship type, for older stamps or for data with no stamp at all. It
then works through the ids in chunks of 1000, each a transaction of its own that write-locks its
candidates and reads their stamps again before it changes anything:

- **A record refreshes a candidate after the read.** The chunk sees the new stamp under its lock and
  keeps the node or relationship. If the chunk has the lock first, the record waits and writes it back.
- **The sweep stops part-way.** Finished chunks stay committed. The signal is delivered again, and the
  new read finds only what is left.
- **Something becomes stale after the read.** No record of this dump or a newer one can cause that,
  because a stamp is never lowered. Two other writes can. Another replica's
  [startup split](#startup-split) can move a stale membership to a new edge: the candidate is then no
  longer stale, and a pass that withdrew fewer than it read, reads again. A record of an older dump,
  replayed late, can stamp a node that has no stamp: the next dump's sweep withdraws it.
- **A candidate cannot be withdrawn**, such as a damaged node without an `id`. The pass stops once two
  reads in a row find candidates and none can be withdrawn. The sweep withdraws everything else and is
  then recorded as [not finished](#when-the-sweep-is-refused).
- **There is a lot to withdraw.** One read returns at most 250,000 ids, and the pass reads again once it
  has withdrawn those. The ids wait in the service's memory, at about 60 bytes a node and 265 a
  relationship: at most about 15 MB and 66 MB, where a million at once would take 57 MB and 264 MB. A
  million therefore costs four or five reads instead of one (see [what a sweep costs](#what-a-sweep-costs)).

A chunk of relationships, of any type, locks the artists at both ends first and the edges after them, in the
order of the [startup split](#startup-split), because every type joins two artists. It so deadlocks
less often with a Discogs artist write, which takes the same order. It still can, with one of the
writes listed there that lock artists in another order; Neo4j then fails one transaction and its
retry runs it again. A failure
requeues the signal and the sweep runs again; it is idempotent. A signal whose `version` is not a
dump version is acknowledged without a sweep. `entities_withdrawn` and `relationships_withdrawn`
count what it removed.

### What a sweep costs

Measured in January 2027 with `scripts/bench-sweep.sh` on a GitHub-hosted `ubuntu-24.04` runner (4
CPUs, 15 GiB of memory; Neo4j Community with a 3 GiB heap and a 6 GiB page cache). A fifth of the
nodes hold MusicBrainz data, and the stale share is of those. Two runs each, except the 25% case:

| Stream | Nodes | Stale nodes | Whole sweep | One read of every stale node id |
| --- | ---: | ---: | ---: | ---: |
| `releases` | 5,000,000 | 10,000 (1%) | 10 to 12 s | 2 s |
| `releases` | 5,000,000 | 50,000 (5%) | 14 to 15 s | 2 s |
| `releases` | 19,600,000 | 39,200 (1%) | 38 s | 7 s |
| `releases` | 19,600,000 | 196,000 (5%) | 57 s | 9 s |
| `releases` | 19,600,000 | 980,000 (25%), one run | 143 s | 20 s |
| `artists` | 3,000,000 | 6,000 (1%) | 8 to 10 s | 2 s |
| `artists` | 3,000,000 | 30,000 (5%) | 11 to 12 s | 2 s |
| `artists` | 10,300,000 | 20,600 (1%) | 26 s | 5 s |
| `artists` | 10,300,000 | 103,000 (5%) | 36 to 37 s | 7 s |

5% is the largest share a sweep may withdraw by default; 25% needs a higher
`MB_WITHDRAWAL_MAX_SHARE`, and its stale ids took four reads. Every stale artist but one also has a
stale membership, which the sweep deletes; for `artists` the last column includes reading those.
The record ledger was empty, so counting and pruning it comes on top (see
[when the sweep is refused](#when-the-sweep-is-refused)).

Much of the time goes to reading the whole label or relationship type: for the share check, for data
without a stamp and for the stale ids. That happens a fixed number of times per sweep, plus once per
250,000 stale ids, so the time grows with the catalog and with what is stale, not with their product.
The benchmark process, which runs the sweep, peaked at 90 to 134 MiB of memory, and at 330 MiB with
25% stale.

### Running the same dump again

A producer fix, such as a better choice of Discogs link, is normally shipped by extracting the
current dump again. That second run carries the same `dump_version` as the first, so a stamp that
held only the dump could not tell "the corrected record replaces the wrong one" from "two entities
of one dump claim this node". The rule is:

- **Within one run, two entities that claim one Discogs id are ambiguous**, in any order, in any
  batching, across replicas and however often a message is delivered.
- **Once a run is complete, a later record of the same dump belongs to the dump's next run**, which
  counts as newer. It replaces the node's link, as a record of a newer dump would.

The runs are numbered in the stamp: `20261201` for the first, then `20261201+001`, `20261201+002`.
As strings these sort after every earlier run and before every later dump, so ordering, ambiguity,
the applied-record ledger and the sweep treat a run exactly as they treat a dump. The second run is
therefore also counted and swept on its own: what the first run wrote and the second does not assert
(a wrong link that moved away, and its relationships) is withdrawn when the second completes, under
the same checks. Like a new dump, a second run raises the stamp of everything it still asserts.

**When a run is complete.** When its `extraction_complete` finds no dead letter of the run and the
applied-record ledger holds at least as many of its records as `record_counts` says were sent.
The stream's `(:MusicBrainzEnricherState)` node then records `completed_version` and
`completed_started_at`, the signal's `started_at`. Every record's transaction reads that node, so all
replicas number the next run alike. A signal closes the next run only if its `started_at` is later
than the recorded one. The completed run's own signal, delivered again, repeats its sweep without a
new count.

**What does not open a new run:**

- A run that was not complete: a dead letter, no count or a shortfall refused it. A corrected re-run
  of that dump is still the same run, so a changed link is ambiguous and the signal stays refused.
  The next dump resolves both. A run refused only for `withdrawal_share` was applied in full and
  does count as complete.
- `MB_WITHDRAWAL=false` or `log-only`, which record nothing. There, a corrected re-run leaves the
  node ambiguous until the next dump.
- A dump completed before this rule was released. Its re-run behaves as before.

**An old message after completion.** Every message of a completed run was applied, but the broker
delivers one again when its acknowledgement was lost. The messages do not say which run they are
from, so it counts as one of the next run. Three cases follow:

- No second run comes: the record is already in the graph, and only its stamp rises.
- It arrives during the corrected run and names the wrong link: the node is **ambiguous**, whichever
  of the two arrives first. The old message does not win, but the corrected link is missing until
  the next run or dump. The service logs both MBIDs, as for any ambiguous node.
- It arrives after the corrected run is complete as well: **it wins**, until the next dump or run.
  The broker would have to hold the message through the whole second extraction. It hands a message
  back as soon as the connection that held it closes, so this is not expected, but nothing here
  rules it out.

Only a run identifier on every record could close the last two. The producer sends `started_at` on
`extraction_complete` only.

### When the sweep is refused

The sweep removes whatever its dump did not stamp, so it runs only for a dump that was applied in
full. It is refused when:

| Reason (`reason`, `blocked_reason`) | When |
| --- | --- |
| `dead_lettered` | A record of the stream was rejected or dead-lettered since the last decided signal (see [every dead letter blocks the sweep](#every-dead-letter-blocks-the-sweep)). |
| `no_record_count` | The signal's `record_counts` has no count for the stream. |
| `record_count_shortfall` | This service applied fewer distinct records of the dump than `record_counts` says the producer sent: records purged from the queue, dead-lettered by the broker's own delivery limit, lost by a producer that failed part-way, or still requeued behind the signal. The signal is first requeued up to 3 times, so records requeued after a transient failure land before it is decided. |
| `withdrawal_share` | The sweep would withdraw more than `MB_WITHDRAWAL_MAX_SHARE` (default `0.05`) of the stream's nodes holding MusicBrainz data, or of its MusicBrainz artist relationships, and more than `MB_WITHDRAWAL_SHARE_FLOOR` (default `100`) of them. Counted before anything is withdrawn. |
| `sweep_incomplete` | Not a refusal: the sweep ran and withdrew what it could, but found stale nodes or relationships twice in a row that it could not withdraw. Logged at error level as "The withdrawal sweep did not finish", with the stream and, as `left`, how many the last read found (at most 250,000 per pass). |

A refused sweep withdraws nothing. It is logged at error level ("Refusing the withdrawal sweep",
with `data_type`, `version`, `reason` and, past the dead-letter check, `expected`, `applied` and
the counts the share check read), recorded on the stream's `(:MusicBrainzEnricherState)` node
(`blocked`, `blocked_version`, `blocked_reason`, `gate: skip_refused`), and shown in health as
`unhealthy` with the stream under `withdrawal_blocked`. The signal is acknowledged and the service
keeps consuming. A redelivery of the same signal repeats the decision, also after a restart. So does
one re-published for the same dump, unless the dump was complete and this is the signal of a
[later run](#running-the-same-dump-again).

How a refusal ends depends on its reason:

- `dead_lettered`, `no_record_count` and `record_count_shortfall` end by themselves: the next dump
  of the stream that is applied in full, with a count for the stream, sweeps (withdrawing what the
  refused dump would have, too) and lifts the block, as a clean dump lifts a dead letter's.
- `sweep_incomplete` is recorded and shown as a refusal is, and ends with the next dump whose sweep
  finishes. The same damaged data stops that one too, so repair it first. This lists the nodes without
  an `id`, for the stream's label: `MATCH (n:Artist) WHERE n.id IS NULL AND n.mb_dump_version IS NOT
  NULL RETURN elementId(n), n.mbid, n.mb_dump_version`.
- `withdrawal_share` does **not** end by itself when the removal is genuine. Every node the
  refused dump did not stamp keeps its older stamp, so the next dump finds at least the same stale
  share and is refused again, dump after dump, while stale data stays. It ends by itself only if
  the next dump has those records again, that is, if the refusal caught a dump that was missing
  them. To end it:
  1. Check what would go. The refusal's log line carries `nodes` and `nodes_held` (and
     `relationships`, `relationships_held`); this lists the nodes, for the version in the log line:

     ```cypher
     MATCH (n:Artist) WHERE n.mbid IS NOT NULL AND n.mb_dump_version < '20261201'
     RETURN n.id, n.mbid, n.mb_dump_version LIMIT 100
     ```

     (`Label`, `Master` or `Release` for the other streams). To check the next dump the same way
     before anything can be removed, run the service with `MB_WITHDRAWAL=log-only` while it
     completes: it logs, at error level, the refusal it would make with the same counts, and
     changes nothing. That dump is then not swept either.
  2. If the removal is genuine, set `MB_WITHDRAWAL_MAX_SHARE` above the logged share
     (`nodes / nodes_held`, and `relationships / relationships_held` for `artists`), with
     `MB_WITHDRAWAL=true`, and restart before the next dump of the stream completes. That dump
     sweeps, lifts the block, and health turns healthy. Then set the share back.

**What "applied" counts.** Every delivery that applies a record (enriched, unmatched, ambiguous or
older) marks it, in the same transaction as its write, on one node per record id under a label of
its stream, `MusicBrainzEnricherArtistRecord`, `MusicBrainzEnricherLabelRecord`,
`MusicBrainzEnricherReleaseGroupRecord` or `MusicBrainzEnricherReleaseRecord`, holding `id` and the
newest dump that applied it as `version`, and nothing else. The count for a dump is the number of
the stream's markers carrying its version, so it is exact across restarts, across redeliveries of a
record whose acknowledgement was lost after its write committed, and across a resumed extraction
that sends a file again. The service creates one uniqueness constraint per label at startup, if
absent (`musicbrainz_enricher_artists_record_id`, `..._labels_record_id`,
`..._release_groups_record_id`, `..._releases_record_id`); the labels are this service's own
bookkeeping, not catalog schema. A record applied again by the next dump updates its marker, and
after each sweep the service deletes the stream's markers from older dumps (records the dump no
longer has), so the ledger holds about one node per record of the latest dump. A dump whose first
records were applied by a release without the ledger counts short, so it is refused, and the next
dump sweeps.

**Ledger cost.** The producer sends every entity of the dump, matched or not, so the ledger has a
node per MusicBrainz artist, label, release group and release: roughly ten million or more. It is
kept small for that: the stream is the label rather than a property, and there is no index on
`version`, so counting and pruning scan the stream's label once per dump. Measured on 2026-12-27
against a throwaway `neo4j:2026-community` (2026.07.1, 1 GB heap, 1 GB page cache, Docker on a
6-CPU Mac), with 200,000 artist records through the batched handler (prefetch 200, half matched
with one membership each, half unmatched), each run on a freshly seeded graph:

| | Without the ledger | With the ledger |
| --- | ---: | ---: |
| Records per second, two runs each | 5,579 and 5,129 | 4,935 and 4,776 |
| Mean | 5,354 | 4,856 (9% fewer) |

| Store, per million markers (after a checkpoint, constraint included) | Total | Of which the constraint's index |
| --- | ---: | ---: |
| First million | 250 bytes per marker (239 MiB) | 135 bytes |
| Second million | 183 bytes per marker (175 MiB) | 101 bytes |

A full dump of 10 million records therefore needs about 2.2 to 2.5 GB of store for the ledger, and
12 million about 2.6 to 3.0 GB, the upper figures assuming every million costs as much as the first.
Counting 2 million markers took 0.7 s and deleting 2 million stale ones 10 s, so the count and
prune at a dump's end take seconds. Writing the markers also adds about 260 MB of transaction log
per million new markers, which Neo4j rotates and prunes under its own retention policy
(`db.tx_log.rotation.retention_policy`); markers updated by the next dump add less. For comparison,
the first shape of the ledger (a `stream:id` key plus `stream` and `id` properties and a
`(stream, version)` index) measured 486 bytes per marker, 4.9 GB for 10 million, and 15% fewer
records per second.

**Turning it off.** `MB_WITHDRAWAL` (default `true`) selects the mode. `false` skips every sweep
with a warning: nothing is withdrawn, and stale MusicBrainz data stays until it is turned back on.
`log-only` runs every check and logs, at warning level, what the sweep would withdraw, or, at
error level, why it would be refused; it changes nothing in the graph or the state nodes, so health
does not report a refusal it only logged. Dead letters are recorded in every mode.

**Data written before stamping.** A node or edge with no stamp predates this behaviour. It is
withdrawn only once a node of the same stream carries a stamp older than the completed dump, which
proves an earlier dump was already stamped throughout, so every current record of this one stamped
its data. Without that proof, the first sweep after a deploy in the middle of a dump would withdraw
everything the dump enriched before the deploy. After an upgrade from a release that wrote no
stamps, the first dump therefore withdraws nothing unstamped and the second can. A record
dead-lettered in the first stamped dump keeps its old, unstamped data through the second: the
second dump either applies it (and stamps it) or dead-letters it again (and its sweep is refused).

**Known limit.** An edge both catalogs still share, from before each wrote its own, reads
`source: 'musicbrainz'` while Discogs may assert it too. The table under
[memberships Discogs also asserts](#memberships-discogs-also-asserts) keeps such an edge when
MusicBrainz withdraws it.

## Country and release events

A matched release also carries MusicBrainz's regional release data, written beside `mb_barcode`:

| Output | Shape |
| --- | --- |
| `Release.mb_country` | The event's `country` verbatim, or `null` when the event doesn't carry one |
| `Release.mb_release_events` | `release_events` collapsed into a list of compact `"date\|area_name"` strings; an empty list when the event carries no release events |

Formatting is null-safe per entry: an event missing both `date` and `area_name` contributes no
row, and one missing only a single side keeps the other (e.g. `"1969-09-26|"`). This is a
MusicBrainz-sourced field distinct from Discogs' own `Release.country`, which the Discogs graph
enricher owns; this service never writes it.

### Reconciling a change

MusicBrainz media are reconciled, not just added. Every enrichment of a matched release deletes
the `ISSUED_ON` edges it previously wrote that the current block no longer lists, scoped by
`source` and by the new medium id set. A release recatalogued from vinyl to digital therefore
ends with one digital edge, not a contradiction; a Discogs edge to the dropped vinyl medium
survives untouched.

A block carrying no items is an authoritative statement that MusicBrainz knows no media for the
release: the summary is emptied and every musicbrainz-sourced edge is removed. An event with no
media block at all is different — nothing is known, so the release's media properties and edges
are left exactly as they were.

### Quantity and counting

MusicBrainz lists one entry per physical medium, each of quantity one, so a 2xLP arrives as two
`vinyl_unspecified` entries. The graph holds at most one musicbrainz-sourced edge per release
and medium, so entries sharing a medium are summed onto that edge: the 2xLP is one edge of
`qty` 2. `mb_medium_count` counts source mediums rather than edges, so it reads 2 for the same
release.

`mb_medium_count` is the length of the canonical media block's `items` list, not a raw count of
what MusicBrainz sent. The shared runtime mapper drops a medium whose MusicBrainz format string
is not in the vocabulary into the block's `unmapped.formats` list instead of `items`, so that
medium contributes 0 to `mb_medium_count` and gets no `Medium` node or `ISSUED_ON` edge either —
an unrecognized format is invisible to the count, not folded into an "other" bucket. A medium
with no format at all is different: it maps to `other_unspecified` and is counted normally.

### Events that predate the block

An event published before the producer computed the block carries only the raw medium list in
`media_raw`. The enricher derives the block with the pinned runtime's compatibility mapper. Its
fixtures are kept consistent with the producer's Rust mapper and the canonical design taxonomy,
so a replayed backlog lands the same media as a fresh event. An event with neither field
contributes no media.

This repository owns these MusicBrainz projection queries. The Neo4j node constraints and
indexes are authoritative in
[`database-schema`](https://github.com/groovemap-music/database-schema); Discogs-owned
properties and edges are authoritative in
[`discogs-graph-enricher`](https://github.com/groovemap-music/discogs-graph-enricher).

## Health counters

The health response exposes `entities_enriched`, `entities_skipped_no_discogs_match`,
`entities_skipped_ambiguous_match`, `relationships_created`, `relationships_updated`,
`relationships_skipped_missing_side`, `relationships_skipped_self_reference`,
`relationships_skipped_ambiguous`,
`replays_skipped_unchanged`, `records_skipped_older`, `entities_withdrawn`,
`relationships_withdrawn`, `contract_violations` (records dead-lettered for a missing
[match key](#match-keys); the per-stream counts are the payload's top-level `contract_violations`),
and `records_dead_lettered` (records dead-lettered for any reason, each blocking its stream's
sweep; the per-stream counts are the payload's top-level dead-letter map).
The service merges counters into health state after a successful Neo4j transaction and before
acknowledging the delivery. If that acknowledgement fails, the generic error path may requeue an
already committed delivery and a later retry may increment its counters again. These values are
operational telemetry, not exactly-once accounting.

Beside the counters, the payload's `dead_lettered` holds the per-stream dead-letter counts,
`withdrawal_blocked` maps each blocked stream to `{"version": ..., "reason": ...}` (see
[when the sweep is refused](#when-the-sweep-is-refused)), and `withdrawal_mode` is the
`MB_WITHDRAWAL` setting.
