"""MusicBrainz-specific projections onto the shared catalog graph."""

from __future__ import annotations

import hashlib
import os
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any, NamedTuple, Protocol

import meteorjson
import structlog
from common.media import families_of, map_musicbrainz_release, medium_label

from brainzgraphinator import match_keys as _match_keys


logger = structlog.get_logger(__name__)


class Projection(Protocol):
    """A transaction-scoped graph projection used by the delivery lifecycle."""

    async def __call__(self, tx: Any, record: dict[str, Any], stats: dict[str, int]) -> bool: ...


MB_RELATIONSHIP_MAP: dict[str, str] = {
    "member of band": "MEMBER_OF",
    "collaboration": "COLLABORATED_WITH",
    "teacher": "TAUGHT",
    "tribute": "TRIBUTE_TO",
    "founder": "FOUNDED",
    "supporting musician": "SUPPORTED",
    "subgroup": "SUBGROUP_OF",
    "artist rename": "RENAMED_TO",
}

MEDIA_SOURCE = "musicbrainz"

# Every MATCH of a node by its id carries `USING INDEX SEEK`, here and below. Without it the plan
# depends on the statistics Neo4j has at that moment: for the same single message, one run looked up
# the one Release id and another read the whole index of them, which costs more with every release in
# the graph. The plain `USING INDEX` allows that scan too. A hint needs a named node and stands
# between the pattern and WHERE, in an OPTIONAL MATCH as well. MERGE takes no hint.

# Medium is a vocabulary node shared with the Discogs enricher, so only a medium the stale sweep
# just left without any ISSUED_ON edge, from any catalog, is a candidate; and only when nothing
# but its own outgoing IN_FAMILY edge touches it. MediaFamily nodes are never pruned.
#
# The candidate is write-locked (a no-op property write) BEFORE the orphan check, so a concurrent
# transaction cannot attach an edge between the check and the delete: it waits for this one and
# then re-creates the medium, rather than having its new edge silently detached. The delete is
# plain DELETE of the node and its own IN_FAMILY edge, never DETACH, so an unexpected remaining
# relationship aborts the transaction and the delivery is retried instead of losing data.
PRUNE_ORPHAN_MEDIUM = (
    "WITH DISTINCT m "
    "SET m._prune_lock = true "
    "REMOVE m._prune_lock "
    "WITH m "
    "WHERE NOT (m)<-[:ISSUED_ON]-() "
    "  AND size([(m)-[other]-() WHERE type(other) <> 'IN_FAMILY' OR startNode(other) <> m | other]) = 0 "
    "OPTIONAL MATCH (m)-[family_edge:IN_FAMILY]->() "
    "DELETE family_edge, m"
)

# Global lock order for the shared media vocabulary: every MediaFamily the write touches (sorted by
# name), then every Medium it touches (sorted by id), and only then the edges. Concurrent flushes
# that share vocabulary nodes then queue behind one another instead of each holding one node while
# waiting on the other's (DeadlockDetected). The families come first because deleting a pruned
# medium's IN_FAMILY edge also locks the family; stale media (those this write detaches) are
# locked in the same ordered pass as the media it attaches. Writes are the same as before: only
# the order in which locks are taken changes. Items arrive sorted and deduplicated from
# _media_lock_args.
LOCK_MEDIA_FAMILIES_CYPHER = (
    "UNWIND $rows AS row "
    "OPTIONAL MATCH (r:Release {id: row.discogs_id})-[stale:ISSUED_ON]->(:Medium)-[:IN_FAMILY]->(stale_family:MediaFamily) "
    "USING INDEX SEEK r:Release(id) "
    "WHERE stale.source = $source "
    "WITH collect(DISTINCT stale_family.name) AS stale_names "
    "UNWIND $families + stale_names AS name "
    "WITH DISTINCT name ORDER BY name "
    "MERGE (f:MediaFamily {name: name}) "
    "SET f._lock = true "
    "REMOVE f._lock"
)

LOCK_MEDIA_MEDIUMS_CYPHER = (
    "UNWIND $rows AS row "
    "OPTIONAL MATCH (r:Release {id: row.discogs_id})-[stale:ISSUED_ON]->(stale_medium:Medium) "
    "USING INDEX SEEK r:Release(id) "
    "WHERE stale.source = $source AND NOT stale_medium.id IN row.medium_ids "
    "WITH collect(DISTINCT stale_medium.id) AS stale_ids "
    "UNWIND $items + [id IN stale_ids WHERE NOT id IN $item_ids | {medium: id}] AS item "
    "WITH item ORDER BY item.medium "
    "CALL (item) { "
    "    WITH item WHERE item.family IS NOT NULL "
    "    MERGE (m:Medium {id: item.medium}) "
    "        ON CREATE SET m.family = item.family, m.label = item.label "
    "    SET m._lock = true "
    "    REMOVE m._lock "
    "} "
    "CALL (item) { "
    "    WITH item WHERE item.family IS NULL "
    "    MATCH (m:Medium {id: item.medium}) USING INDEX SEEK m:Medium(id) "
    "    SET m._lock = true "
    "    REMOVE m._lock "
    "}"
)


def _media_lock_args(rows: list[dict[str, Any]], edge_rows: list[dict[str, Any]]) -> dict[str, Any]:
    """Sorted, deduplicated media vocabulary a write needs locked, in global lock order."""
    items: dict[str, dict[str, Any]] = {}
    for row in edge_rows:
        items.setdefault(row["medium"], {"medium": row["medium"], "family": row["family"], "label": row.get("label")})
    ordered = [items[key] for key in sorted(items)]
    return {
        "rows": rows,
        "items": ordered,
        "item_ids": [item["medium"] for item in ordered],
        "families": sorted({item["family"] for item in ordered}),
        "source": MEDIA_SOURCE,
    }


async def lock_media_in_order(tx: Any, rows: list[dict[str, Any]], edge_rows: list[dict[str, Any]]) -> None:
    """Take the media vocabulary locks in the global order before any media edge is written."""
    arguments = _media_lock_args(rows, edge_rows)
    await tx.run(LOCK_MEDIA_FAMILIES_CYPHER, **arguments)
    await tx.run(LOCK_MEDIA_MEDIUMS_CYPHER, **arguments)


RELEASE_MEDIA_SUMMARY_CYPHER = (
    "MATCH (r:Release {id: $discogs_id}) USING INDEX SEEK r:Release(id) "
    "SET r.mb_media_families = $families, "
    "    r.mb_medium_count = $medium_count "
    "WITH r "
    "MATCH (r)-[stale:ISSUED_ON]->(m:Medium) "
    "WHERE stale.source = $source AND NOT m.id IN $medium_ids "
    "WITH stale, m ORDER BY m.id "
    "DELETE stale " + PRUNE_ORPHAN_MEDIUM
)

RELEASE_MEDIA_EDGES_CYPHER = (
    "MATCH (r:Release {id: $discogs_id}) USING INDEX SEEK r:Release(id) "
    "UNWIND $items AS item "
    "MERGE (m:Medium {id: item.medium}) "
    "    ON CREATE SET m.family = item.family, m.label = item.label "
    "MERGE (f:MediaFamily {name: item.family}) "
    "MERGE (m)-[:IN_FAMILY]->(f) "
    "MERGE (r)-[e:ISSUED_ON {source: $source}]->(m) "
    "SET e.qty = item.qty"
)


def release_media_block(record: dict[str, Any]) -> dict[str, Any] | None:
    """Return canonical release media, deriving legacy raw events when needed."""
    media = record.get("media")
    if isinstance(media, dict) and isinstance(media.get("items"), list):
        return media

    media_raw = record.get("media_raw")
    if isinstance(media_raw, list):
        return map_musicbrainz_release({**record, "media": media_raw})

    return None


def media_edge_rows(media: dict[str, Any]) -> list[dict[str, Any]]:
    """Collapse media items into one deterministic row per canonical medium."""
    rows: dict[str, dict[str, Any]] = {}
    for item in media.get("items") or []:
        if not isinstance(item, dict):
            continue
        medium_id = item.get("medium")
        family = item.get("family")
        if not isinstance(medium_id, str) or not isinstance(family, str):
            continue
        quantity = item.get("qty")
        quantity = quantity if isinstance(quantity, int) and not isinstance(quantity, bool) and quantity >= 1 else 1
        row = rows.get(medium_id)
        if row is None:
            rows[medium_id] = {
                "medium": medium_id,
                "family": family,
                "label": _medium_label(medium_id),
                "qty": quantity,
            }
        else:
            row["qty"] += quantity
    return list(rows.values())


def _medium_label(medium_id: str) -> str:
    try:
        return medium_label(medium_id)
    except KeyError:
        return medium_id


async def reconcile_release_media(tx: Any, discogs_id: str, record: dict[str, Any]) -> bool:
    """Replace this source's media summary and edges when media is present."""
    media = release_media_block(record)
    if media is None:
        return False

    rows = media_edge_rows(media)
    items = [item for item in (media.get("items") or []) if isinstance(item, dict)]
    summary = {"discogs_id": discogs_id, "medium_ids": [row["medium"] for row in rows]}
    await lock_media_in_order(tx, [summary], rows)
    await tx.run(
        RELEASE_MEDIA_SUMMARY_CYPHER,
        discogs_id=discogs_id,
        families=families_of(media),
        medium_count=len(items),
        medium_ids=[row["medium"] for row in rows],
        source=MEDIA_SOURCE,
    )
    if rows:
        await tx.run(
            RELEASE_MEDIA_EDGES_CYPHER,
            discogs_id=discogs_id,
            items=rows,
            source=MEDIA_SOURCE,
        )
    return True


async def create_relationship_edges(
    tx: Any,
    source_discogs_id: str,
    relations: list[dict[str, Any]],
    stats: dict[str, int],
    dump_version: str | None = None,
) -> None:
    """Project supported MusicBrainz artist relationships, stamped with the record's dump version.

    A relation with an endpoint that is ambiguous for this dump is not written (see
    `ambiguous_endpoints`) and is counted in `relationships_skipped_ambiguous`.
    """
    writable: list[tuple[str, str, str]] = []
    for relation in relations:
        edge_type = MB_RELATIONSHIP_MAP.get(relation.get("type", ""))
        if edge_type is None:
            continue

        target_discogs_id = relation.get("target_discogs_artist_id")
        if target_discogs_id is None:
            stats["relationships_skipped_missing_side"] += 1
            continue

        edge_source_id = str(source_discogs_id)
        edge_target_id = str(target_discogs_id)
        if edge_source_id == edge_target_id:
            _count_self_reference(stats)
            continue
        if relation.get("direction") == "backward":
            edge_source_id, edge_target_id = edge_target_id, edge_source_id
        writable.append((edge_type, edge_source_id, edge_target_id))

    ambiguous = await ambiguous_endpoints(tx, [node_id for _, *ends in writable for node_id in ends]) if writable else {}
    for edge_type, edge_source_id, edge_target_id in writable:
        if refuses_endpoints(ambiguous, dump_version, edge_source_id, edge_target_id):
            _count_ambiguous_endpoint(stats)
            continue
        # Cypher relationship types cannot be parameters; edge_type is restricted to the map.
        result = await tx.run(
            "MATCH (a:Artist {id: $source_id}) USING INDEX SEEK a:Artist(id) MATCH (b:Artist {id: $target_id}) USING INDEX SEEK b:Artist(id) "
            f"{_edge_merge(edge_type)} {_edge_assertion('$dump_version', '$owner')}",
            source_id=edge_source_id,
            target_id=edge_target_id,
            dump_version=dump_version,
            owner=str(source_discogs_id),
        )
        summary = await result.consume()
        if summary.counters.relationships_created > 0:
            stats["relationships_created"] += 1
        elif summary.counters.contains_updates:
            stats["relationships_updated"] = stats.get("relationships_updated", 0) + 1
        else:
            stats["relationships_skipped_missing_side"] += 1


# ── Payload-hash replay gate ─────────────────────────────────────────────
#
# Every enrichment SET is gated on `mb_hash`, a digest of exactly what the event projects onto
# the graph (properties, supported relations, media). A replay of unchanged data matches the
# node, finds the same digest and writes nothing; `mb_updated_at` therefore records when the
# MusicBrainz data last actually changed, not when the message was last delivered. The events
# carry no source timestamp of their own, so the time of the change is the best available.
# A node enriched before the gate existed has no digest and is rewritten once.

HASH_VERSION = "v1"

# Operator override: MB_REPLAY_GATE=false disables the gate so every event rewrites its node and
# re-projects its relationships and media. Use it to force a reprojection (e.g. after repairing
# the graph by hand) without bumping HASH_VERSION; it is read at import, so restart to change it.
REPLAY_GATE = os.environ.get("MB_REPLAY_GATE", "true").lower() != "false"

# (graph property, row key). The row key is the parameter name of both statement shapes.
ARTIST_FIELDS = [
    (key, key)
    for key in (
        "mbid",
        "mb_type",
        "mb_gender",
        "mb_begin_date",
        "mb_end_date",
        "mb_area",
        "mb_begin_area",
        "mb_end_area",
        "mb_disambiguation",
    )
]
LABEL_FIELDS = [(key, key) for key in ("mbid", "mb_type", "mb_label_code", "mb_begin_date", "mb_end_date", "mb_area")]
RELEASE_FIELDS = [
    ("mbid", "mbid"),
    ("mb_barcode", "mb_barcode"),
    ("mb_status", "mb_status"),
    ("mb_release_group_mbid", "release_group_mbid"),
    ("mb_country", "mb_country"),
    ("mb_release_events", "mb_release_events"),
]
RELEASE_GROUP_FIELDS = [(key, key) for key in ("mbid", "mb_type", "mb_secondary_types", "mb_first_release_date", "mb_disambiguation")]


def payload_hash(*parts: Any) -> str:
    """Return a versioned, order-independent digest of the projected payload."""
    digest = hashlib.sha256(meteorjson.dumps(parts, option=meteorjson.OPT_SORT_KEYS, default=str)).hexdigest()
    return f"{HASH_VERSION}:{digest}"


# ── Dump versions: ordering and withdrawal ───────────────────────────────
#
# Every record message carries the `dump_version` of the MusicBrainz dump it was extracted from,
# and the extraction's `extraction_complete` carries the same value as `version`. Each node and
# each artist relationship this service writes stores, as `mb_dump_version`, the newest dump that
# asserted it. The stamp is written even when the payload-hash gate skips the enrichment, because
# a record that is unchanged between dumps is still present in the new one. On
# `extraction_complete` the withdrawal sweep (`withdraw_stale_nodes`, `withdraw_stale_relationships`)
# removes what that dump no longer asserts: the MusicBrainz properties of every node, and every
# relationship, whose stamp is older than its version.
#
# The semantics follow musicbrainz-sql-loader's ordering guard. Only versions shaped `YYYYMMDD` or
# `YYYYMMDD-HHMMSS` order anything; for those, string order is dump order. Anything else is no
# version: a value like `bench` would otherwise sort after every real dump. A record older than
# the node's stamp writes nothing at all (not the node, its stamp, its relationships or its media),
# so a dead letter replayed after a newer dump cannot bring back what that dump dropped. A record
# with no version never replaces a stamped node; a node with no stamp takes any record.

# A record with no usable version is dead-lettered before it reaches a projection (it lacks the
# `dump_version` match key, see match_keys), so the `None` branches below serve only data written
# before that rule and the per-record functions called directly.
DUMP_VERSION_SHAPE = _match_keys.DUMP_VERSION_SHAPE
dump_version_of = _match_keys.dump_version_of


# One dump can be extracted more than once: the usual way to ship a producer fix, such as a corrected
# Discogs link, is to run the same dump again. A run that came after a completed one must be able to
# replace what that one wrote, while two entities that claim one node within a run stay ambiguous. So
# a later run counts as a dump of its own, just newer than the run before it: its version is the
# dump's with a run number behind a `+`, `20261201`, `20261201+001`, `20261201+002`. `+` sorts before
# `-` and every digit, so string order still is the order of runs and dumps: after every earlier run,
# before `20261201-000000` and before the next day. Everything here that compares versions (the
# stamps, the ambiguity, the sweep, the ledger) then treats a run as it treats a dump.
#
# The messages do not say which run they belong to. A run is complete when its extraction_complete
# found every record it counts in the applied-record ledger and no dead letter (`complete_run`,
# recorded on the stream's state node). A record of a completed dump belongs to the next run.
RUN_SEPARATOR = "+"


class RunVersion(str):
    """A dump version this service numbered itself. A message cannot carry one: its value is a plain `str`."""

    __slots__ = ()


def dump_of(version: str) -> str:
    """The dump a run's version belongs to."""
    return version.partition(RUN_SEPARATOR)[0]


def next_run(version: str) -> str:
    """The version of the run after `version`'s."""
    dump, _, number = version.partition(RUN_SEPARATOR)
    return f"{dump}{RUN_SEPARATOR}{int(number or 0) + 1:03d}"


def record_dump_version(record: dict[str, Any]) -> str | None:
    """Return the version a record is ordered and stamped by, or `None` when it has no usable one."""
    version = record.get("dump_version")
    return str(version) if isinstance(version, RunVersion) else dump_version_of(version)


def _is_newer(var: str, version: str) -> str:
    """Cypher: `version` comes from a newer dump than the one `var` is stamped with."""
    return f"({version} IS NOT NULL AND ({var}.mb_dump_version IS NULL OR {version} > {var}.mb_dump_version))"


def _is_older(var: str, version: str) -> str:
    """Cypher: `version` comes from an older dump than `var`'s stamp (or has none, and `var` has one)."""
    return f"({var}.mb_dump_version IS NOT NULL AND ({version} IS NULL OR {version} < {var}.mb_dump_version))"


def _newer_stamp(var: str, version: str) -> str:
    """Cypher for `var.mb_dump_version` raised to `version`, never lowered and never cleared by a null."""
    return f"CASE WHEN {_is_newer(var, version)} THEN {version} ELSE {var}.mb_dump_version END"


def _owners(var: str, version: str, owner: str) -> str:
    """Cypher for `var.mb_owners` once `owner` asserts the edge from dump `version`.

    `mb_owners` lists the artists (by Discogs id) whose records asserted the edge in the dump it is
    stamped with: a newer dump starts the list again, the same dump adds to it, an older one leaves
    it alone. A record with no usable version counts as one more such dump, as it does for nodes.
    """
    return (
        f"CASE WHEN {_is_newer(var, version)} THEN [{owner}] "
        f"WHEN coalesce({version}, '') = coalesce({var}.mb_dump_version, '') "
        f"THEN [o IN coalesce({var}.mb_owners, []) WHERE o <> {owner}] + [{owner}] "
        f"ELSE {var}.mb_owners END"
    )


RELATIONSHIP_SOURCE = "musicbrainz"


def _edge_merge(edge_type: str) -> str:
    """The MERGE of this service's own `edge_type` edge `r` from `a` to `b`.

    `source` is part of the pattern, as it is for `ISSUED_ON`: the Discogs enricher writes MEMBER_OF
    with no `source` and claims only such an edge, so a membership both catalogs assert is two
    edges, one per catalog, whichever wrote first. A
    MERGE that set `source` after matching would take the Discogs edge over and relabel it.
    """
    return f"MERGE (a)-[r:{edge_type} {{source: '{RELATIONSHIP_SOURCE}'}}]->(b)"


def _edge_assertion(version: str, owner: str) -> str:
    """What every artist relationship write sets on the merged edge `r`.

    `mb_created` marks an edge this service created. Since `source` is in the MERGE pattern that is
    every edge it writes now. A graph can still hold edges without the mark: one merged onto before
    the pattern carried `source` never had it, and a Discogs enricher up to v0.11.3 removed it from
    a MusicBrainz edge its own MERGE matched; see `SHARED_EDGE_TYPES`. `mb_owners` (see
    `_owners`) is computed from the stamp before it is raised, and lets an ambiguous artist retract
    exactly its own assertions (see `refuse_ambiguous`).
    """
    return f"ON CREATE SET r.mb_created = true SET r.mb_owners = {_owners('r', version, owner)}, r.mb_dump_version = {_newer_stamp('r', version)}"


# ── Is there a Discogs edge beside a MusicBrainz one? ────────────────────
#
# Withdrawing the MusicBrainz claim on a shared-type edge must keep the edge when this service did
# not create it, or cannot tell it did (no `mb_created`), and it is the one edge of its type between
# the two artists: Discogs may assert it. When Discogs holds its own edge beside it, the MusicBrainz
# one goes, whatever the mark says.
#
# Never ask that inside a statement, as `NOT EXISTS { (s)-[twin]->(t) }` or any other subquery or
# pattern evaluated per row. Neo4j runs such a subquery's plan once for every incoming row (the
# Apply operators), and with the statistics of a small or changing graph it planned that as a scan
# of every relationship: 200 candidates read a graph of 5,200 relationships 200 times. So each
# statement below has one pattern and no incoming rows: whatever the planner picks, it passes over
# the relationships at most once per chunk. `USING INDEX SEEK` makes it start at the members
# themselves; `USING INDEX` would also allow a scan of the whole index. `elementId(r) IN $ids` is a
# seek only when the pattern has one relationship type: with several, a plan made for a small graph
# read every node, so a statement over several types starts from its artists too.
_UNMARKED = f"r.source = '{RELATIONSHIP_SOURCE}' AND r.mb_created IS NULL"
LOCK_AND_READ_MEMBERSHIPS_CYPHER = (
    "MATCH (s:Artist)-[r:MEMBER_OF]->(t) USING INDEX SEEK s:Artist(id) WHERE s.id IN $members "
    "WITH s, r, t, elementId(r) IN $ids AS candidate "
    "FOREACH (_ IN CASE WHEN candidate THEN [1] ELSE [] END | SET r._membership_lock = true REMOVE r._membership_lock) "
    "RETURN elementId(r) AS id, s.id AS member, t.id AS band, r.source IS NULL AS discogs, "
    f"(candidate AND {_UNMARKED}) AS unmarked"
)


def _unclaim_cypher(condition: str) -> str:
    return (
        f"MATCH ()-[r:MEMBER_OF]->() WHERE elementId(r) IN $ids AND {condition} REMOVE r.source, r.mb_dump_version, r.mb_owners RETURN count(*) AS n"
    )


UNCLAIM_MEMBERSHIPS_CYPHER = _unclaim_cypher(_UNMARKED)


async def shared_memberships(tx: Any, edges: dict[str, str]) -> tuple[list[str], list[str]]:
    """Lock the MEMBER_OF `edges` (id to member's artist id) and sort the unmarked MusicBrainz ones into (shared, beside).

    A shared edge is the only MEMBER_OF between its artists, so it may hold Discogs' assertion too;
    beside one, Discogs has its own edge. Edges that carry `mb_created`, or are gone, are in neither.
    One statement locks the edges, reads them again under the lock and reads Discogs' edges beside
    them, so that the caller's locks are held for as few round trips as possible.
    """
    if not edges:
        return [], []
    result = await tx.run(LOCK_AND_READ_MEMBERSHIPS_CYPHER, members=sorted(set(edges.values())), ids=sorted(edges))
    rows = [row async for row in result]
    discogs = {(row["member"], row["band"]) for row in rows if row["discogs"]}
    unmarked = [(row["id"], (row["member"], row["band"]) in discogs) for row in rows if row["unmarked"]]
    return [edge for edge, beside in unmarked if not beside], [edge for edge, beside in unmarked if beside]


def _gated_cypher(label: str, var: str, fields: list[tuple[str, str]], *, batch: bool, relations: bool = False) -> str:
    """Build the MATCH-then-conditional-SET statement for one entity kind.

    The SET runs only when the stored digest differs, the record is not older than the node's
    stamp, and the record is not ambiguous (see "One Discogs id, two MusicBrainz entities" below).
    The stamp is raised separately, so an unchanged record from a newer dump still records that the
    dump asserted the node. The statement returns the matched node, whether it changed, whether it
    was refused as older and whether it was refused as ambiguous (with the MBID the node held), so
    callers can tell "no Discogs match" from "unchanged" from "stale" from "ambiguous".

    A batch row may arrive already `ambiguous`: its batch carried two MBIDs for the node from one
    dump. It is refused like any other ambiguous record, unless it is older than the node.
    """
    source = "row." if batch else "$"
    version = f"{source}mb_dump_version"
    match_id = "row.discogs_id" if batch else "$discogs_id"
    assignments = ", ".join(f"{var}.{prop} = {source}{key}" for prop, key in fields)
    prefix = "UNWIND $rows AS row " if batch else ""
    with_row = f"{var}, row" if batch else var
    returned = "row.idx AS idx" if batch else f"{var}.id AS matched_id"
    differs = f"({var}.mb_hash IS NULL OR {var}.mb_hash <> {source}mb_hash)" if REPLAY_GATE else "true"
    # Same dump as the node's stamp (neither older nor newer), and the node already holds another
    # MBID from it, or was already found ambiguous in it.
    held_elsewhere = f"(NOT newer AND ({var}.mb_ambiguous_mbids IS NOT NULL OR ({var}.mbid IS NOT NULL AND {var}.mbid <> {source}mbid)))"
    preset = " OR row.ambiguous" if batch else ""
    # Artists also report the relations digest of their last fully projected relation set.
    extra = f", {var}.mb_relations_hash AS relations_hash" if relations else ""
    return (
        f"{prefix}MATCH ({var}:{label} {{id: {match_id}}}) USING INDEX SEEK {var}:{label}(id) "
        f"WITH {with_row}, {_is_older(var, version)} AS stale, {_is_newer(var, version)} AS newer "
        f"WITH {with_row}, stale, newer, coalesce(NOT stale AND ({held_elsewhere}{preset}), false) AS ambiguous, {var}.mbid AS held_mbid "
        f"WITH {with_row}, stale, newer, ambiguous, held_mbid, (NOT stale AND NOT ambiguous AND {differs}) AS changed "
        "FOREACH (_ IN CASE WHEN changed THEN [1] ELSE [] END | "
        f"SET {assignments}, {var}.mb_hash = {source}mb_hash, {var}.mb_updated_at = $mb_updated_at, {var}.mb_ambiguous_mbids = null) "
        "FOREACH (_ IN CASE WHEN newer AND NOT ambiguous THEN [1] ELSE [] END | "
        f"SET {var}.mb_dump_version = {version}) "
        f"RETURN {returned}, changed, stale, ambiguous, held_mbid{extra}"
    )


def _count(stats: dict[str, int], key: str, count: int = 1) -> None:
    stats[key] = stats.get(key, 0) + count


def _count_stale(stats: dict[str, int], count: int = 1) -> None:
    _count(stats, "records_skipped_older", count)


def _count_self_reference(stats: dict[str, int], count: int = 1) -> None:
    _count(stats, "relationships_skipped_self_reference", count)


def _count_ambiguous_endpoint(stats: dict[str, int], count: int = 1) -> None:
    _count(stats, "relationships_skipped_ambiguous", count)


class Match(StrEnum):
    """How one record related to the Discogs graph; each value is the counter it increments."""

    ENRICHED = "entities_enriched"  # matched its node (written, unchanged, superseded or older)
    NO_DISCOGS_MATCH = "entities_skipped_no_discogs_match"
    AMBIGUOUS = "entities_skipped_ambiguous_match"  # its dump links another MBID to the same node


# ── Withdrawal-block state ───────────────────────────────────────────────
#
# A record that is dead-lettered, for any reason (a missing match key, a value Neo4j rejects, a body
# that is not JSON, its requeues used up), never stamps its node with the dump, so the
# extraction_complete sweep would withdraw data the dump still has: under a producer field rename
# or a changed value shape, every node of the stream. Whether a stream is in that state must survive
# a restart, because it also turns health unhealthy and an orchestrator may restart the service for
# it. It is kept in the graph the sweep reads, one node per stream:
#
#   (:MusicBrainzEnricherState {stream})
#     .blocked                the stream's sweep is blocked and health is unhealthy
#     .violation_versions     dump versions of dead-lettered records no signal has closed yet
#     .unversioned_violation  a dead-lettered record carried no usable dump version
#     .blocked_version        the newest dump whose extraction_complete skipped the sweep
#     .blocked_reason         why it skipped: a `RefusalReason`
#     .gated_version, .gate   the newest extraction_complete decided, and what was decided
#     .completed_version      the newest run this service applied in full (see `RunVersion`)
#     .completed_started_at   when its extraction started, as its extraction_complete says
#
# A signal the dead letters let through can still be refused (see `RefusalReason`): it is then
# recorded the same way, so a redelivery of it reuses the refusal and a clean newer dump lifts it.
#
# A violation is attributed to its record's dump version. A record without one is attributed to
# the next extraction_complete of its stream, which on a stream's queue follows the dump's records.
# A signal older than the newest decided one changes nothing and sweeps nothing, and a redelivery
# of the decided signal reuses its decision, so neither can close a newer dump's violation. The
# block lifts only after a newer dump with no violation has swept, and only if no violation of a
# later dump has been recorded meanwhile. Reads tolerate a duplicate node (MERGE without a
# uniqueness constraint can race across processes) by aggregating every match.

CONTRACT_STATE_LABEL = "MusicBrainzEnricherState"

FLAG_CONTRACT_VIOLATION = (
    f"MERGE (s:{CONTRACT_STATE_LABEL} {{stream: $stream}}) "
    "ON CREATE SET s.first_violation_at = $now "
    "WITH s, coalesce(s.violation_versions, []) AS versions "
    "SET s.blocked = true, s.last_violation_at = $now, "
    "s.violation_versions = CASE WHEN $version IS NULL OR $version IN versions THEN versions ELSE versions + $version END, "
    "s.unversioned_violation = coalesce(s.unversioned_violation, false) OR $version IS NULL"
)
BLOCKED_STREAMS = (
    f"MATCH (s:{CONTRACT_STATE_LABEL}) WHERE s.blocked "
    "RETURN s.stream AS stream, s.blocked_version AS blocked_version, s.blocked_reason AS blocked_reason"
)
# The no-op write takes the node's write lock before the read, so a violation committed by a
# concurrent delivery cannot land between the read and the write below and be lost.
LOCK_CONTRACT_STATE = (
    f"MERGE (s:{CONTRACT_STATE_LABEL} {{stream: $stream}}) "
    "SET s._lock = true REMOVE s._lock "
    "RETURN coalesce(s.blocked, false) AS blocked, coalesce(s.violation_versions, []) AS violation_versions, "
    "coalesce(s.unversioned_violation, false) AS unversioned_violation, s.blocked_version AS blocked_version, "
    "s.gated_version AS gated_version, s.gate AS gate"
)
WRITE_CONTRACT_STATE = (
    f"MATCH (s:{CONTRACT_STATE_LABEL} {{stream: $stream}}) "
    "SET s.blocked = $blocked, s.violation_versions = $violation_versions, s.unversioned_violation = $unversioned_violation, "
    "s.blocked_version = $blocked_version, s.gated_version = $gated_version, s.gate = $gate, "
    "s.blocked_reason = coalesce($blocked_reason, s.blocked_reason)"
)
# Only while `version` is still the newest decided signal: a newer one has replaced the decision.
REFUSE_WITHDRAWAL = (
    f"MATCH (s:{CONTRACT_STATE_LABEL} {{stream: $stream}}) WHERE s.gated_version = $version "
    "SET s.blocked = true, s.gate = $gate, s.blocked_reason = $reason, s.refused_at = $now, "
    "s.blocked_version = CASE WHEN s.blocked_version IS NULL OR s.blocked_version < $version THEN $version ELSE s.blocked_version END "
    "RETURN count(s) AS refused"
)
# A violation recorded after the gate (a later dump's, or a redelivered record of this one) keeps it.
LIFT_CONTRACT_BLOCK = (
    f"MATCH (s:{CONTRACT_STATE_LABEL} {{stream: $stream}}) "
    "WHERE size(coalesce(s.violation_versions, [])) = 0 AND NOT coalesce(s.unversioned_violation, false) "
    "SET s.blocked = false, s.blocked_reason = null, s.lifted_at = $now "
    f"WITH count(*) AS lifted OPTIONAL MATCH (rest:{CONTRACT_STATE_LABEL} {{stream: $stream}}) WHERE rest.blocked "
    "RETURN lifted, count(rest) AS remaining"
)


COMPLETED_RUN = (
    f"MATCH (s:{CONTRACT_STATE_LABEL} {{stream: $stream}}) WHERE s.completed_version IS NOT NULL "
    "RETURN s.completed_version AS completed_version, s.completed_started_at AS completed_started_at ORDER BY completed_version DESC LIMIT 1"
)
COMPLETE_RUN = (
    f"MATCH (s:{CONTRACT_STATE_LABEL} {{stream: $stream}}) WHERE s.completed_version IS NULL OR s.completed_version < $version "
    "SET s.completed_version = $version, s.completed_started_at = $started_at"
)


class CompletedRun(NamedTuple):
    """The newest run of a stream that this service applied in full."""

    version: str
    started_at: str | None


async def completed_run(tx: Any, data_type: str) -> CompletedRun | None:
    row = await (await tx.run(COMPLETED_RUN, stream=data_type)).single()
    version = row.get("completed_version") if row else None
    return CompletedRun(version, row.get("completed_started_at")) if isinstance(version, str) else None


async def complete_run(tx: Any, data_type: str, version: str, started_at: str | None) -> None:
    """Record that every record of run `version` was applied; its dump's later records are the next run's."""
    await (await tx.run(COMPLETE_RUN, stream=data_type, version=version, started_at=started_at)).consume()


def run_of(completed: CompletedRun | None, version: str) -> str:
    """The run a record, or a dead letter, of dump `version` belongs to."""
    return next_run(completed.version) if completed is not None and dump_of(completed.version) == version else version


async def in_current_run(tx: Any, data_type: str, records: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """`records`, those of a completed dump numbered as its next run; read in the caller's transaction.

    A message of a completed run that the broker delivers again cannot be told from one of the next
    run, and is numbered as that one. See docs/graph-enrichment.md, "Running the same dump again".
    """
    completed = await completed_run(tx, data_type)
    if completed is None:
        return records
    numbered = []
    for record in records:
        version = record_dump_version(record)
        run = version if version is None else run_of(completed, version)
        numbered.append(record if run == version else {**record, "dump_version": RunVersion(run)})
    return numbered


def _instant(value: Any) -> datetime | None:
    try:
        found = datetime.fromisoformat(value)
    except TypeError, ValueError:
        return None
    return found if found.tzinfo is not None else found.replace(tzinfo=UTC)


def signal_run(completed: CompletedRun | None, version: str, started_at: Any) -> tuple[str, bool]:
    """The run an extraction_complete of dump `version` closes, and whether that run is already complete.

    Only a signal whose extraction started later than the completed run's closes the next one. Any
    other is the completed run's own, delivered or sent again (a resumed extraction keeps its start).
    """
    if completed is None or dump_of(completed.version) != version:
        return version, False
    started, completed_start = _instant(started_at), _instant(completed.started_at)
    if started is not None and completed_start is not None and started > completed_start:
        return next_run(completed.version), False
    return completed.version, True


class SweepGate(StrEnum):
    """What a stream's extraction_complete may do, given its persisted contract-violation state."""

    SWEEP = "sweep"  # not blocked
    SWEEP_AND_CLEAR = "sweep_and_clear"  # blocked by an older dump; this newer one was clean
    SKIP_VIOLATIONS = "skip_violations"  # this dump dead-lettered a record
    SKIP_REPEAT = "skip_repeat"  # a redelivery of a signal that already skipped
    SKIP_STALE = "skip_stale"  # older than a signal already decided
    SKIP_REFUSED = "skip_refused"  # no dead letter, but the sweep was refused (see RefusalReason)


SKIPPED_GATES = frozenset({SweepGate.SKIP_VIOLATIONS, SweepGate.SKIP_REPEAT, SweepGate.SKIP_STALE, SweepGate.SKIP_REFUSED})


class RefusalReason(StrEnum):
    """Why a stream's withdrawal sweep did not run, or did not finish; recorded as `blocked_reason`."""

    DEAD_LETTERED = "dead_lettered"  # a record of the dump was rejected or dead-lettered
    NO_RECORD_COUNT = "no_record_count"  # the signal carries no usable record_counts for the stream
    RECORD_COUNT_SHORTFALL = "record_count_shortfall"  # fewer of the dump's records were applied than it sent
    WITHDRAWAL_SHARE = "withdrawal_share"  # it would withdraw more than the configured share of the stream
    SWEEP_INCOMPLETE = "sweep_incomplete"  # it ran, but some of what it read as stale could not be withdrawn


async def flag_contract_violation(tx: Any, data_type: str, version: str | None) -> None:
    """Record that this stream dead-lettered a record of dump `version` (None: not known), against its current run."""
    if version is not None:
        version = run_of(await completed_run(tx, data_type), version)
    await tx.run(FLAG_CONTRACT_VIOLATION, stream=data_type, version=version, now=datetime.now(UTC).isoformat())


async def blocked_streams(tx: Any) -> list[str]:
    """The streams whose withdrawal sweep is blocked."""
    return sorted(await blocked_details(tx))


async def blocked_details(tx: Any) -> dict[str, dict[str, Any]]:
    """Each blocked stream with the dump whose sweep it last skipped and why (`None`: not decided yet)."""
    details: dict[str, dict[str, Any]] = {}
    async for row in await tx.run(BLOCKED_STREAMS):
        found = details.setdefault(str(row["stream"]), {"version": None, "reason": None})
        version = row.get("blocked_version")
        if version is not None and (found["version"] is None or str(version) > found["version"]):
            found["version"], found["reason"] = str(version), row.get("blocked_reason")
        elif found["reason"] is None:
            found["reason"] = row.get("blocked_reason")
    return details


def _newest(values: Any) -> str | None:
    present = [str(value) for value in values if value is not None]
    return max(present) if present else None


async def gate_withdrawal(tx: Any, data_type: str, version: str, *, dry_run: bool = False) -> SweepGate:
    """Decide whether dump `version`'s extraction_complete may sweep, and close the dump's violations.

    `dry_run` decides without writing the decision (the log-only withdrawal mode).
    """
    rows = [row async for row in await tx.run(LOCK_CONTRACT_STATE, stream=data_type)]
    blocked = any(row["blocked"] for row in rows)
    versions = sorted({str(v) for row in rows for v in row["violation_versions"]})
    unversioned = any(row["unversioned_violation"] for row in rows)
    blocked_version = _newest(row["blocked_version"] for row in rows)
    gated_version = _newest(row["gated_version"] for row in rows)
    decided = next((row["gate"] for row in rows if row["gated_version"] == gated_version and row["gate"]), None)

    if gated_version is not None and version < gated_version:
        return SweepGate.SKIP_STALE
    if version == gated_version and decided is not None:
        gate = SweepGate(decided)
        if gate in SKIPPED_GATES:
            return SweepGate.SKIP_REPEAT
        if version not in versions:
            return gate  # a retry of an approved sweep; a later dump's violations stay open
        # A redelivered record of this dump violated after its signal was first decided.
        gate, unversioned_left = SweepGate.SKIP_VIOLATIONS, unversioned
    elif version in versions or unversioned:
        gate, unversioned_left = SweepGate.SKIP_VIOLATIONS, False  # the unversioned ones end here
    else:
        gate, unversioned_left = (SweepGate.SWEEP_AND_CLEAR if blocked else SweepGate.SWEEP), False
    if gate is SweepGate.SKIP_VIOLATIONS:
        blocked, blocked_version = True, _newest([blocked_version, version])
    if dry_run:
        return gate
    await tx.run(
        WRITE_CONTRACT_STATE,
        stream=data_type,
        blocked=blocked,
        violation_versions=[v for v in versions if v > version],
        unversioned_violation=unversioned_left,
        blocked_version=blocked_version,
        gated_version=version,
        gate=gate.value,
        blocked_reason=RefusalReason.DEAD_LETTERED.value if gate is SweepGate.SKIP_VIOLATIONS else None,
    )
    return gate


async def refuse_withdrawal(tx: Any, data_type: str, version: str, reason: RefusalReason) -> bool:
    """Record that dump `version`'s sweep, which `gate_withdrawal` let through, was refused or did not finish.

    The stream is then blocked, a redelivery of the signal skips as a repeat, and a clean newer
    dump lifts it. Returns False when a newer signal was decided meanwhile (nothing is written).
    """
    result = await tx.run(
        REFUSE_WITHDRAWAL,
        stream=data_type,
        version=version,
        gate=SweepGate.SKIP_REFUSED.value,
        reason=reason.value,
        now=datetime.now(UTC).isoformat(),
    )
    row = await result.single()
    return row is not None and int(row["refused"]) > 0


async def lift_contract_block(tx: Any, data_type: str) -> bool:
    """Unblock the stream unless a newer violation was recorded; return whether it is unblocked."""
    result = await tx.run(LIFT_CONTRACT_BLOCK, stream=data_type, now=datetime.now(UTC).isoformat())
    row = await result.single()
    return row is None or int(row["remaining"]) == 0


# ── One Discogs id, two MusicBrainz entities ─────────────────────────────
#
# Nothing upstream makes the Discogs id unique: the producer takes the first Discogs URL of each
# MusicBrainz entity, so two entities (a person and their project, two releases) can resolve to one
# Discogs node in the same dump. Keeping either would make the graph depend on delivery order, so
# a dump that links two MBIDs to one node links neither: the node loses every MusicBrainz property
# (an artist every MusicBrainz relationship that touches it, a release its MusicBrainz media) and
# keeps the stamp of that dump and `mb_ambiguous_mbids`, the sorted MBIDs that claimed it. The
# rest of that dump's records for the node are refused, and so is every relation of that dump with
# the node at either end, whichever artist's record asserts it: the node does not say which of the
# MusicBrainz entities it is, so it says nothing about who they relate to. A later dump decides
# again from scratch.
#
# "Same dump" is the node's stamp: a record from a newer dump replaces whatever the node holds, as a
# re-pointed link should, and so does one from a later run of a completed dump (see `RunVersion`). A record with no usable version counts as one more dump.


def _ambiguity_cypher(label: str, cleared: list[str]) -> str:
    """Mark nodes ambiguous for the rows' dump, clear their MusicBrainz properties, report each.

    The node is write-locked before it is re-read, so a concurrent write of the same node either
    commits first and is folded in, or waits. A node the row is older than is left alone. Nothing
    is written when the node already records exactly these MBIDs for this dump.
    """
    cleared_set = ", ".join(f"n.{prop} = null" for prop in cleared)
    return (
        "UNWIND $rows AS row "
        f"MATCH (n:{label} {{id: row.discogs_id}}) USING INDEX SEEK n:{label}(id) "
        "SET n._ambiguity_lock = true REMOVE n._ambiguity_lock "
        f"WITH n, row, {_is_older('n', 'row.mb_dump_version')} AS stale, {_is_newer('n', 'row.mb_dump_version')} AS newer "
        "WHERE NOT stale "
        "WITH n, row, newer, "
        "     (CASE WHEN newer THEN [] ELSE coalesce(n.mb_ambiguous_mbids, []) + [m IN [n.mbid] WHERE m IS NOT NULL] END) + row.mbids AS seen "
        "CALL (seen) { UNWIND seen AS m WITH DISTINCT m ORDER BY m RETURN collect(m) AS mbids } "
        "WITH n, row, newer, mbids, (newer OR n.mb_ambiguous_mbids IS NULL OR n.mb_ambiguous_mbids <> mbids OR n.mbid IS NOT NULL) AS changed "
        "FOREACH (_ IN CASE WHEN changed THEN [1] ELSE [] END | "
        f"SET {cleared_set}, n.mb_ambiguous_mbids = mbids, n.mb_updated_at = $mb_updated_at, "
        f"n.mb_dump_version = {_newer_stamp('n', 'row.mb_dump_version')}) "
        "RETURN row.discogs_id AS discogs_id, mbids, changed"
    )


# Retract every MusicBrainz relationship that touches an artist when it becomes ambiguous, whoever's
# record asserted it: what the node's MusicBrainz entity relates to is unknown. Edges stamped with
# the ambiguity's dump or an older one go (an older one would only be swept at the end of the dump);
# one a newer dump already asserted stays, as that dump has not decided yet. Each is treated as the
# withdrawal sweep treats it: deleted, or only unclaimed when it is a shared edge Discogs may hold
# (see `shared_memberships`). Both artists lose `mb_relations_hash`, so the next record of the other one
# projects its relations again instead of passing the relations digest as unchanged; the edge is
# written back once the node is no longer ambiguous for the record's dump.
_ARTIST_EDGE_TYPES = "|".join(sorted(set(MB_RELATIONSHIP_MAP.values())))
RETRACT_AMBIGUOUS_RELATIONSHIPS_CYPHER = (
    f"MATCH (a:Artist)-[r:{_ARTIST_EDGE_TYPES}]-(:Artist) USING INDEX SEEK a:Artist(id) "
    "WHERE a.id IN $ids AND r.source = 'musicbrainz' AND coalesce(r.mb_dump_version, '') <= $version "
    "WITH DISTINCT r "
    "SET r._retract_lock = true REMOVE r._retract_lock "
    "WITH r, startNode(r) AS s, endNode(r) AS t "
    "REMOVE s.mb_relations_hash, t.mb_relations_hash "
    "RETURN elementId(r) AS id, s.id AS member, type(r) IN $shared AS shared"
)
DELETE_RETRACTED_CYPHER = (
    f"MATCH (a:Artist)-[r:{_ARTIST_EDGE_TYPES}]-() USING INDEX SEEK a:Artist(id) "
    f"WHERE a.id IN $artists AND elementId(r) IN $ids AND r.source = '{RELATIONSHIP_SOURCE}' "
    "WITH DISTINCT r DELETE r"
)


async def retract_ambiguous_relationships(tx: Any, ids: list[str], version: str) -> None:
    """Retract every MusicBrainz relationship of dump `version` or older that touches the artists `ids` (see above)."""
    result = await tx.run(
        RETRACT_AMBIGUOUS_RELATIONSHIPS_CYPHER,
        ids=ids,
        version=version,
        shared=sorted(SHARED_EDGE_TYPES),
    )
    edges = [(row["id"], row["member"], row["shared"]) async for row in result]
    unclaim, _ = await shared_memberships(tx, {edge: member for edge, member, shared in edges if shared})
    if unclaim:
        await (await tx.run(UNCLAIM_MEMBERSHIPS_CYPHER, ids=unclaim)).consume()
    if delete := [edge for edge, _, _ in edges if edge not in set(unclaim)]:
        await (await tx.run(DELETE_RETRACTED_CYPHER, artists=ids, ids=delete)).consume()


# Write-lock the artists a relationship write is about to connect, in id order, and read whether
# each is ambiguous only once it holds the lock. The ambiguity statement locks its node before it
# retracts the node's edges, so either it commits first and this read sees the mark, or it waits
# for this write to commit and then retracts what it wrote. Read without the lock, a mark committed
# between the read and the MERGE would be missed and the edge kept.
LOCK_ARTIST_ENDPOINTS_CYPHER = (
    "UNWIND $ids AS id MATCH (n:Artist {id: id}) USING INDEX SEEK n:Artist(id) "
    "SET n._edge_lock = true REMOVE n._edge_lock "
    "WITH n WHERE n.mb_ambiguous_mbids IS NOT NULL "
    "RETURN n.id AS id, n.mb_dump_version AS stamp"
)


async def ambiguous_endpoints(tx: Any, ids: list[str]) -> dict[str, str | None]:
    """Lock the artists `ids` (see above); return the ambiguous ones, with the dump they are ambiguous in."""
    if not ids:
        return {}
    result = await tx.run(LOCK_ARTIST_ENDPOINTS_CYPHER, ids=sorted(set(ids)))
    return {str(row["id"]): row["stamp"] async for row in result}


async def lock_endpoints(tx: Any, edges: list[tuple[str, str, str]]) -> None:
    """Lock both artists of every edge (id, one artist's id, the other's), each once, in the same order as above."""
    artists = sorted({artist for _, *ends in edges for artist in ends})
    await (await tx.run(LOCK_ARTIST_ENDPOINTS_CYPHER, ids=artists)).consume()


def refuses_endpoints(ambiguous: dict[str, str | None], version: str | None, *ids: str) -> bool:
    """Whether a relation of dump `version` between `ids` touches a node ambiguous for that dump.

    The node is ambiguous for the dump it is stamped with, and refuses that dump's relations and
    older ones. A newer dump has not decided about it yet, so its relations are written; if that
    dump finds the node ambiguous too, they are retracted then.
    """
    for node_id in ids:
        if node_id not in ambiguous:
            continue
        stamp = ambiguous[node_id]
        if not (version is not None and (stamp is None or version > stamp)):
            return True
    return False


def ambiguity_cleared_properties(data_type: str) -> list[str]:
    """The MusicBrainz properties an ambiguous node loses (its stamp stays, `mb_updated_at` is reset)."""
    _, fields, extra = WITHDRAWAL_TARGETS[data_type]
    return [*(prop for prop, _ in fields), *extra, "mb_hash"]


async def refuse_ambiguous(tx: Any, data_type: str, rows: list[dict[str, Any]]) -> dict[str, list[str]]:
    """Link none of the MBIDs that one dump gives a node; return the MBIDs recorded, by Discogs id.

    Each row is `{"discogs_id", "mb_dump_version", "mbids", "refused"}`: `mbids` are the MBIDs this
    write brings for the node, `refused` the records' own (for the log). A node a row turns out to
    be older than is absent from the result.
    """
    label = WITHDRAWAL_TARGETS[data_type][0]
    result = await tx.run(
        _ambiguity_cypher(label, ambiguity_cleared_properties(data_type)),
        rows=[{"discogs_id": row["discogs_id"], "mb_dump_version": row["mb_dump_version"], "mbids": row["mbids"]} for row in rows],
        mb_updated_at=datetime.now(UTC).isoformat(),
    )
    reported = {str(row["discogs_id"]): (list(row["mbids"]), bool(row["changed"])) async for row in result}
    changed = sorted(discogs_id for discogs_id, (_, was_changed) in reported.items() if was_changed)
    if changed and data_type == "artists":
        by_version: dict[str, list[str]] = {}
        for row in rows:
            if row["discogs_id"] in changed:
                by_version.setdefault(row["mb_dump_version"] or "", []).append(row["discogs_id"])
        for version, ids in sorted(by_version.items()):
            await retract_ambiguous_relationships(tx, sorted(set(ids)), version)
    if changed and data_type == "releases":
        media_rows: list[dict[str, Any]] = [
            {"discogs_id": discogs_id, "families": None, "medium_count": None, "medium_ids": []} for discogs_id in changed
        ]
        await lock_media_in_order(tx, media_rows, [])
        await tx.run(RELEASE_MEDIA_SUMMARY_BATCH_CYPHER, rows=media_rows, source=MEDIA_SOURCE)
    for row in rows:
        mbids, was_changed = reported.get(row["discogs_id"], (None, False))
        if mbids is None:
            continue
        log = logger.warning if was_changed else logger.debug
        log(
            "⚠️ Several MusicBrainz entities link one Discogs id in one dump; linking none of them",
            data_type=data_type,
            discogs_id=row["discogs_id"],
            mbids=mbids,
            refused=row["refused"],
            dump_version=row["mb_dump_version"],
        )
    return {discogs_id: mbids for discogs_id, (mbids, _) in reported.items()}


async def _settle_record(tx: Any, data_type: str, discogs_id: str, row: dict[str, Any], matched: Any, stats: dict[str, int]) -> bool:
    """Count a single-record result, refuse it when ambiguous, and return whether the node was written."""
    if not matched:
        _count(stats, Match.NO_DISCOGS_MATCH.value)
        return False
    if matched.get("ambiguous"):
        _count(stats, Match.AMBIGUOUS.value)
        mbids = [row["mbid"]] if row.get("mbid") is not None else []
        version = row.get("mb_dump_version")
        refused = await refuse_ambiguous(tx, data_type, [{"discogs_id": discogs_id, "mb_dump_version": version, "mbids": mbids, "refused": mbids}])
        if discogs_id not in refused:  # the node moved to a newer dump meanwhile
            _count_stale(stats)
        return False
    _count(stats, Match.ENRICHED.value)
    if matched.get("stale"):
        _count_stale(stats)
        return False
    changed = bool(matched.get("changed", True))
    if not changed:
        _count(stats, "replays_skipped_unchanged")
    return changed


def _media_digest(record: dict[str, Any]) -> Any:
    """Return what the release's media block projects, for the payload hash."""
    media = release_media_block(record)
    if media is None:
        return None
    items = [item for item in (media.get("items") or []) if isinstance(item, dict)]
    return [families_of(media), len(items), media_edge_rows(media)]


async def enrich_artist(tx: Any, record: dict[str, Any], stats: dict[str, int]) -> bool:
    """Enrich a matched Artist and project its supported relationships."""
    discogs_id = record.get("discogs_artist_id")
    if discogs_id is None:
        stats["entities_skipped_no_discogs_match"] += 1
        return True

    discogs_id = str(discogs_id)
    relations = record.get("relations") or []
    row = {**_artist_row(record), "mb_dump_version": record_dump_version(record)}
    result = await tx.run(
        _gated_cypher("Artist", "a", ARTIST_FIELDS, batch=False),
        discogs_id=discogs_id,
        **row,
        mb_hash=payload_hash(_artist_row(record), relations),
        mb_updated_at=datetime.now(UTC).isoformat(),
    )
    matched = await result.single()
    await _settle_record(tx, "artists", discogs_id, row, matched, stats)
    # The per-message path never gates relationships: it cannot tell a relation skipped for a
    # missing target from an unchanged one, and the MERGEs are idempotent. Only the batch path,
    # which can, keeps a relations digest (see enrich_artists_batch). A record older than the
    # node's stamp, or ambiguous, projects nothing.
    if relations and matched and not matched.get("stale") and not matched.get("ambiguous"):
        await create_relationship_edges(tx, discogs_id, relations, stats, record_dump_version(record))
    return True


async def enrich_label(tx: Any, record: dict[str, Any], stats: dict[str, int]) -> bool:
    """Enrich a matched Label with MusicBrainz metadata."""
    discogs_id = record.get("discogs_label_id")
    if discogs_id is None:
        stats["entities_skipped_no_discogs_match"] += 1
        return True

    row = {**_label_row(record), "mb_dump_version": record_dump_version(record)}
    result = await tx.run(
        _gated_cypher("Label", "l", LABEL_FIELDS, batch=False),
        discogs_id=str(discogs_id),
        **row,
        mb_hash=payload_hash(_label_row(record), None),
        mb_updated_at=datetime.now(UTC).isoformat(),
    )
    await _settle_record(tx, "labels", str(discogs_id), row, await result.single(), stats)
    return True


def release_event_rows(release_events: Any) -> list[str]:
    """Collapse MusicBrainz release events into compact "date|area_name" rows.

    Null-safe: a missing/non-list `release_events` yields an empty list, and an
    entry missing both fields is skipped. An entry with only one of the two
    fields keeps the other side empty (e.g. "1969-09-26|" or "|United Kingdom").
    """
    rows = []
    for event in release_events or []:
        if not isinstance(event, dict):
            continue
        date = event.get("date")
        area_name = event.get("area_name")
        if date is None and area_name is None:
            continue
        rows.append(f"{date or ''}|{area_name or ''}")
    return rows


async def enrich_release(tx: Any, record: dict[str, Any], stats: dict[str, int]) -> bool:
    """Enrich a matched Release and reconcile its canonical media projection."""
    discogs_id = record.get("discogs_release_id")
    if discogs_id is None:
        stats["entities_skipped_no_discogs_match"] += 1
        return True

    discogs_id = str(discogs_id)
    row = {**_release_row(record), "mb_dump_version": record_dump_version(record)}
    result = await tx.run(
        _gated_cypher("Release", "r", RELEASE_FIELDS, batch=False),
        discogs_id=discogs_id,
        **row,
        mb_hash=payload_hash(_release_row(record), _media_digest(record)),
        mb_updated_at=datetime.now(UTC).isoformat(),
    )
    matched = await result.single()
    if await _settle_record(tx, "releases", discogs_id, row, matched, stats):
        await reconcile_release_media(tx, discogs_id, record)
    return True


async def enrich_release_group(tx: Any, record: dict[str, Any], stats: dict[str, int]) -> bool:
    """Enrich a matched Master with MusicBrainz release-group metadata."""
    discogs_id = record.get("discogs_master_id")
    if discogs_id is None:
        stats["entities_skipped_no_discogs_match"] += 1
        return True

    row = {**_release_group_row(record), "mb_dump_version": record_dump_version(record)}
    result = await tx.run(
        _gated_cypher("Master", "m", RELEASE_GROUP_FIELDS, batch=False),
        discogs_id=str(discogs_id),
        **row,
        mb_hash=payload_hash(_release_group_row(record), None),
        mb_updated_at=datetime.now(UTC).isoformat(),
    )
    await _settle_record(tx, "release-groups", str(discogs_id), row, await result.single(), stats)
    return True


# ── Cross-message UNWIND batches ─────────────────────────────────────────
#
# One transaction and one statement per entity kind per flush, instead of one transaction per
# message. The per-record functions above stay as the isolation fallback: when a batch fails
# for a non-transient reason, the flusher replays its members one by one so a single poison
# record cannot fail its neighbours.

RELEASE_MEDIA_SUMMARY_BATCH_CYPHER = (
    "UNWIND $rows AS row "
    "MATCH (r:Release {id: row.discogs_id}) USING INDEX SEEK r:Release(id) "
    "SET r.mb_media_families = row.families, "
    "    r.mb_medium_count = row.medium_count "
    "WITH r, row "
    "MATCH (r)-[stale:ISSUED_ON]->(m:Medium) "
    "WHERE stale.source = $source AND NOT m.id IN row.medium_ids "
    "WITH stale, m ORDER BY m.id "
    "DELETE stale " + PRUNE_ORPHAN_MEDIUM
)

RELEASE_MEDIA_EDGES_BATCH_CYPHER = (
    "UNWIND $items AS item "
    "MATCH (r:Release {id: item.discogs_id}) USING INDEX SEEK r:Release(id) "
    "MERGE (m:Medium {id: item.medium}) "
    "    ON CREATE SET m.family = item.family, m.label = item.label "
    "MERGE (f:MediaFamily {name: item.family}) "
    "MERGE (m)-[:IN_FAMILY]->(f) "
    "MERGE (r)-[e:ISSUED_ON {source: $source}]->(m) "
    "SET e.qty = item.qty"
)


class BatchProjection(Protocol):
    """A transaction-scoped projection of many records; returns one `Match` per record."""

    async def __call__(self, tx: Any, records: list[dict[str, Any]], stats: dict[str, int]) -> list[Match]: ...


def _life_span(record: dict[str, Any], key: str) -> Any:
    return record.get(f"{key}_date", (record.get("life_span") or {}).get(key))


class Outcome(NamedTuple):
    """What one record of a batch did to its node."""

    match: Match
    changed: bool  # written by this batch (False for an unchanged replay, a superseded duplicate, an older or an ambiguous record)
    stored_relations_hash: Any  # the artist's last fully projected relations digest, if any
    current: bool  # the record this batch applied to its node: not superseded in the batch, not older than the node, not ambiguous


def _representatives(records: list[dict[str, Any]], id_key: str) -> dict[str, int]:
    """Map each Discogs id to the index of the record a batch applies to it.

    That is the newest record by dump version and, among equals, the last one, as sequential
    delivery would leave the node. A record with no version counts as older than any that has one.
    """
    chosen: dict[str, int] = {}
    for index, record in enumerate(records):
        if record.get(id_key) is None:
            continue
        key = str(record[id_key])
        prior = chosen.get(key)
        if prior is None or (record_dump_version(record) or "") >= (record_dump_version(records[prior]) or ""):
            chosen[key] = index
    return chosen


async def _run_entity_batch(
    tx: Any,
    data_type: str,
    var: str,
    id_key: str,
    records: list[dict[str, Any]],
    build_row: Any,
    extra_hash: Any,
    stats: dict[str, int],
    *,
    relations: bool = False,
) -> list[Outcome]:
    """Write the changed records with one UNWIND and report each record's outcome.

    Several records for the same Discogs id collapse to one (see `_representatives`); a single
    statement never carries two rows for one node, so the stored-digest comparison cannot let an
    older record overwrite a newer one. The other duplicates share the node's outcome and report
    unchanged. When the records of the representative's dump carry different MBIDs, the row goes
    in already `ambiguous`, and every one of them is refused (see `refuse_ambiguous`).
    """
    label, fields, _ = WITHDRAWAL_TARGETS[data_type]
    now = datetime.now(UTC).isoformat()
    chosen = _representatives(records, id_key)

    def same_dump(index: int, representative: int) -> bool:
        return record_dump_version(records[index]) == record_dump_version(records[representative])

    claimed: dict[int, list[Any]] = {}  # representative -> MBIDs its dump's records in this batch bring
    for index, record in enumerate(records):
        if record.get(id_key) is None:
            continue
        applied = chosen[str(record[id_key])]
        if same_dump(index, applied):
            mbid = build_row(record).get("mbid")
            if mbid is not None and mbid not in claimed.setdefault(applied, []):
                claimed[applied].append(mbid)

    rows: list[dict[str, Any]] = []
    for index in sorted(chosen.values()):
        record = records[index]
        row = build_row(record)
        rows.append(
            {
                "idx": index,
                "discogs_id": str(record[id_key]),
                **row,
                "mb_hash": payload_hash(row, extra_hash(record)),
                "mb_dump_version": record_dump_version(record),
                "ambiguous": len(claimed.get(index, [])) > 1,
            }
        )

    written: dict[int, dict[str, Any]] = {}
    if rows:
        result = await tx.run(_gated_cypher(label, var, fields, batch=True, relations=relations), rows=rows, mb_updated_at=now)
        written = {int(row["idx"]): dict(row) async for row in result}

    refusals = [
        {
            "discogs_id": row["discogs_id"],
            "mb_dump_version": row["mb_dump_version"],
            "mbids": sorted(claimed.get(row["idx"], [])),
            "refused": sorted(claimed.get(row["idx"], [])),
        }
        for row in rows
        if written.get(row["idx"], {}).get("ambiguous")
    ]
    refused = await refuse_ambiguous(tx, data_type, refusals) if refusals else {}

    outcomes: list[Outcome] = []
    for index, record in enumerate(records):
        representative = chosen.get(str(record[id_key])) if record.get(id_key) is not None else None
        if representative is None or representative not in written:
            outcomes.append(Outcome(Match.NO_DISCOGS_MATCH, False, None, False))
            continue
        result_row = written[representative]
        mine = index == representative
        if result_row.get("ambiguous") and same_dump(index, representative):
            outcomes.append(Outcome(Match.AMBIGUOUS, False, None, False))
            continue
        changed, stale = bool(result_row["changed"]), bool(result_row.get("stale"))
        stored = result_row.get("relations_hash") if relations else None
        outcomes.append(Outcome(Match.ENRICHED, changed and mine, stored, mine and not stale and not result_row.get("ambiguous")))

    for match in Match:
        _count(stats, match.value, sum(outcome.match is match for outcome in outcomes))
    _count(
        stats, "replays_skipped_unchanged", sum(not row["changed"] and not row.get("stale") and not row.get("ambiguous") for row in written.values())
    )
    # A node an ambiguous row turned out to be older than (it moved to a newer dump meanwhile).
    late = sum(1 for refusal in refusals if refusal["discogs_id"] not in refused)
    _count_stale(stats, sum(bool(row.get("stale")) for row in written.values()) + late)
    return outcomes


def _artist_row(record: dict[str, Any]) -> dict[str, Any]:
    return {
        "mbid": record.get("mbid", record.get("id")),
        "mb_type": record.get("mb_type", record.get("type")),
        "mb_gender": record.get("gender"),
        "mb_begin_date": _life_span(record, "begin"),
        "mb_end_date": _life_span(record, "end"),
        "mb_area": record.get("area"),
        "mb_begin_area": record.get("begin_area"),
        "mb_end_area": record.get("end_area"),
        "mb_disambiguation": record.get("disambiguation"),
    }


class EdgeRows(NamedTuple):
    """Supported relations grouped for the batched relationship statements."""

    by_type: dict[str, list[dict[str, Any]]]  # rows by edge type, in canonical direction
    expected: dict[str, int]  # how many writable (target-resolved) relations each owner has
    missing: int  # relations that name no target
    self_references: int  # relations whose target resolves to the owner's own node
    refused: dict[str, int]  # by owner: relations left out for an endpoint ambiguous in their dump


def _edge_rows(
    relations: list[tuple[str, dict[str, Any]]],
    versions: dict[str, str | None],
    ambiguous: dict[str, str | None] | None = None,
) -> EdgeRows:
    """Group supported relations into per-edge-type rows in canonical direction.

    A relation whose target resolves to the owner's own Discogs id (two MusicBrainz entities that
    share one Discogs id, related to each other) would be a self-loop. It is skipped and, as it can
    never be projected, does not keep its owner's relations incomplete.

    A relation with an endpoint in `ambiguous` that refuses its dump (see `refuses_endpoints`)
    gets no row but still counts as expected: its owner's relations stay incomplete, so they are
    projected again once the endpoint is no longer ambiguous.
    """
    by_type: dict[str, list[dict[str, Any]]] = {}
    expected: dict[str, int] = {}
    missing = 0
    self_references = 0
    refused: dict[str, int] = {}
    for source_discogs_id, relation in relations:
        edge_type = MB_RELATIONSHIP_MAP.get(relation.get("type", ""))
        if edge_type is None:
            continue
        owner = str(source_discogs_id)
        target_discogs_id = relation.get("target_discogs_artist_id")
        if target_discogs_id is not None and str(target_discogs_id) == owner:
            self_references += 1
            continue
        if target_discogs_id is None:
            # Unwritable until the payload changes (and with it the digest), so it is counted as
            # missing but must not keep the owner's relations incomplete on every replay.
            missing += 1
            continue
        expected[owner] = expected.get(owner, 0) + 1
        edge_source_id, edge_target_id = owner, str(target_discogs_id)
        if relation.get("direction") == "backward":
            edge_source_id, edge_target_id = edge_target_id, edge_source_id
        if ambiguous and refuses_endpoints(ambiguous, versions.get(owner), edge_source_id, edge_target_id):
            refused[owner] = refused.get(owner, 0) + 1
            continue
        by_type.setdefault(edge_type, []).append(
            {"owner": owner, "source_id": edge_source_id, "target_id": edge_target_id, "dump_version": versions.get(owner)}
        )
    return EdgeRows(by_type, expected, missing, self_references, refused)


def relation_endpoints(relations: list[tuple[str, dict[str, Any]]]) -> list[str]:
    """The Discogs ids of every artist the supported, writable relations connect."""
    ids: set[str] = set()
    for owner, relation in relations:
        target = relation.get("target_discogs_artist_id")
        if MB_RELATIONSHIP_MAP.get(relation.get("type", "")) is not None and target is not None:
            ids.update((str(owner), str(target)))
    return sorted(ids)


async def create_relationship_edges_batch(
    tx: Any,
    relations: list[tuple[str, dict[str, Any]]],
    stats: dict[str, int],
    versions: dict[str, str | None] | None = None,
    ambiguous: dict[str, str | None] | None = None,
) -> dict[str, bool]:
    """Project supported relationships for many source artists, one UNWIND per edge type.

    Each edge is stamped with its owner's dump version (`versions`, by owner). Returns, per source
    artist, whether every supported relation was projected. A relation whose target is missing or
    not yet in the graph leaves its artist incomplete; one with no target id cannot be written, so it
    does not (it is counted in `relationships_skipped_missing_side`). A relation with an endpoint
    ambiguous for its dump is not written and leaves its artist incomplete (it is counted in
    `relationships_skipped_ambiguous`). `ambiguous` is what `ambiguous_endpoints` returned for these
    relations in this transaction; when omitted, the endpoints are locked and read here.
    """
    if ambiguous is None:
        ambiguous = await ambiguous_endpoints(tx, relation_endpoints(relations))
    by_type, expected, missing, self_references, refused = _edge_rows(relations, versions or {}, ambiguous)
    stats["relationships_skipped_missing_side"] += missing
    _count_self_reference(stats, self_references)
    _count_ambiguous_endpoint(stats, sum(refused.values()))

    projected: dict[str, int] = {}
    for edge_type, rows in by_type.items():
        # Cypher relationship types cannot be parameters; edge_type is restricted to the map.
        result = await tx.run(
            "UNWIND $rows AS row "
            "MATCH (a:Artist {id: row.source_id}) USING INDEX SEEK a:Artist(id) "
            "MATCH (b:Artist {id: row.target_id}) USING INDEX SEEK b:Artist(id) "
            f"{_edge_merge(edge_type)} {_edge_assertion('row.dump_version', 'row.owner')} "
            "RETURN row.owner AS owner, count(*) AS matched",
            rows=rows,
        )
        matched = 0
        async for record in result:
            matched += int(record["matched"])
            projected[record["owner"]] = projected.get(record["owner"], 0) + int(record["matched"])
        summary = await result.consume()
        created = summary.counters.relationships_created
        stats["relationships_created"] += created
        stats["relationships_updated"] += max(matched - created, 0)
        stats["relationships_skipped_missing_side"] += len(rows) - matched
    return {owner: projected.get(owner, 0) >= count for owner, count in expected.items()}


async def stamp_relationship_edges_batch(tx: Any, relations: list[tuple[str, dict[str, Any]]], versions: dict[str, str | None]) -> None:
    """Record that a newer dump still asserts relationships the relations digest let through unchanged.

    Only the stamp and the owner are written, and only on edges this service already asserts;
    nothing is created. An edge another artist already stamped with this dump gains the owner, so
    the edge stays when the other artist is later refused as ambiguous.
    """
    for edge_type, rows in _edge_rows(relations, versions).by_type.items():
        await tx.run(
            "UNWIND $rows AS row "
            f"MATCH (a:Artist {{id: row.source_id}})-[r:{edge_type}]->(b:Artist {{id: row.target_id}}) "
            "USING INDEX SEEK a:Artist(id) USING INDEX SEEK b:Artist(id) "
            "WHERE r.source = 'musicbrainz' AND row.dump_version IS NOT NULL "
            "AND (r.mb_dump_version IS NULL OR row.dump_version > r.mb_dump_version "
            "     OR (row.dump_version = r.mb_dump_version AND NOT row.owner IN coalesce(r.mb_owners, []))) "
            f"SET r.mb_owners = {_owners('r', 'row.dump_version', 'row.owner')}, r.mb_dump_version = row.dump_version",
            rows=rows,
        )


async def enrich_artists_batch(tx: Any, records: list[dict[str, Any]], stats: dict[str, int]) -> list[Match]:
    """Enrich many Artists and project their supported relationships in one transaction.

    Relationships are gated by their own digest, `mb_relations_hash`, which is stored only once
    every supported relation was projected. A relation whose target Artist is not in the graph yet
    therefore keeps being retried on replay until it resolves, instead of being gated out by the
    node's own digest. Relations the digest lets through unchanged still get the record's dump
    version stamped, so the withdrawal sweep keeps them.
    """
    outcomes = await _run_entity_batch(
        tx,
        "artists",
        "a",
        "discogs_artist_id",
        records,
        _artist_row,
        lambda record: record.get("relations") or [],
        stats,
        relations=True,
    )
    relations: list[tuple[str, dict[str, Any]]] = []
    unchanged: dict[str, tuple[str, list[dict[str, Any]]]] = {}
    digests: dict[str, str] = {}
    versions: dict[str, str | None] = {}
    for record, outcome in zip(records, outcomes, strict=True):
        if not outcome.current:
            continue
        record_relations = record.get("relations") or []
        owner = str(record["discogs_artist_id"])
        versions[owner] = record_dump_version(record)
        digest = payload_hash(record_relations)
        if REPLAY_GATE and outcome.stored_relations_hash == digest:
            if versions[owner] is not None:
                unchanged[owner] = (digest, record_relations)
            continue
        digests[owner] = digest
        relations.extend((owner, relation) for relation in record_relations)

    unchanged_pairs = [(owner, relation) for owner, (_, owned) in unchanged.items() for relation in owned]
    ambiguous = await ambiguous_endpoints(tx, relation_endpoints([*unchanged_pairs, *relations])) if unchanged_pairs or relations else {}
    # An unchanged relation set that touches an ambiguous endpoint is not only stamped: it goes
    # through the projection below, which leaves the refused relation out and the set incomplete.
    for owner in _edge_rows(unchanged_pairs, versions, ambiguous).refused:
        digest, owned = unchanged.pop(owner)
        digests[owner] = digest
        relations.extend((owner, relation) for relation in owned)
    unchanged_pairs = [(owner, relation) for owner, (_, owned) in unchanged.items() for relation in owned]

    if unchanged_pairs:
        await stamp_relationship_edges_batch(tx, unchanged_pairs, versions)
    if digests:
        complete = await create_relationship_edges_batch(tx, relations, stats, versions, ambiguous)
        # An incomplete set loses its stored digest (it may be this one, for a set moved off the
        # stamping path above), so the next record of the artist projects it again.
        rows = [{"id": owner, "hash": digest if complete.get(owner, True) else None} for owner, digest in digests.items()]
        await tx.run(
            "UNWIND $rows AS row MATCH (a:Artist {id: row.id}) USING INDEX SEEK a:Artist(id) "
            "WHERE coalesce(a.mb_relations_hash, '') <> coalesce(row.hash, '') "
            "SET a.mb_relations_hash = row.hash",
            rows=rows,
        )
    return [outcome.match for outcome in outcomes]


def _label_row(record: dict[str, Any]) -> dict[str, Any]:
    return {
        "mbid": record.get("mbid", record.get("id")),
        "mb_type": record.get("mb_type", record.get("type")),
        "mb_label_code": record.get("label_code"),
        "mb_begin_date": _life_span(record, "begin"),
        "mb_end_date": _life_span(record, "end"),
        "mb_area": record.get("area"),
    }


async def enrich_labels_batch(tx: Any, records: list[dict[str, Any]], stats: dict[str, int]) -> list[Match]:
    """Enrich many Labels in one transaction."""
    outcomes = await _run_entity_batch(tx, "labels", "l", "discogs_label_id", records, _label_row, lambda _record: None, stats)
    return [outcome.match for outcome in outcomes]


def _release_row(record: dict[str, Any]) -> dict[str, Any]:
    return {
        "mbid": record.get("mbid", record.get("id")),
        "mb_barcode": record.get("barcode"),
        "mb_status": record.get("status"),
        "release_group_mbid": record.get("release_group_mbid"),
        "mb_country": record.get("country"),
        "mb_release_events": release_event_rows(record.get("release_events")),
    }


async def enrich_releases_batch(tx: Any, records: list[dict[str, Any]], stats: dict[str, int]) -> list[Match]:
    """Enrich many Releases and reconcile their media projections in one transaction."""
    outcomes = await _run_entity_batch(tx, "releases", "r", "discogs_release_id", records, _release_row, _media_digest, stats)

    # A later message for the same release replaces an earlier one, as sequential delivery would.
    summaries: dict[str, dict[str, Any]] = {}
    edges: dict[str, list[dict[str, Any]]] = {}
    for record, outcome in zip(records, outcomes, strict=True):
        if not outcome.changed:
            continue
        media = release_media_block(record)
        if media is None:
            continue
        discogs_id = str(record["discogs_release_id"])
        media_rows = media_edge_rows(media)
        items = [item for item in (media.get("items") or []) if isinstance(item, dict)]
        summaries[discogs_id] = {
            "discogs_id": discogs_id,
            "families": families_of(media),
            "medium_count": len(items),
            "medium_ids": [row["medium"] for row in media_rows],
        }
        edges[discogs_id] = [{"discogs_id": discogs_id, **row} for row in media_rows]

    if summaries:
        items_flat = sorted((row for rows in edges.values() for row in rows), key=lambda row: (row["medium"], row["discogs_id"]))
        await lock_media_in_order(tx, list(summaries.values()), items_flat)
        await tx.run(RELEASE_MEDIA_SUMMARY_BATCH_CYPHER, rows=list(summaries.values()), source=MEDIA_SOURCE)
        if items_flat:
            await tx.run(RELEASE_MEDIA_EDGES_BATCH_CYPHER, items=items_flat, source=MEDIA_SOURCE)
    return [outcome.match for outcome in outcomes]


def _release_group_row(record: dict[str, Any]) -> dict[str, Any]:
    return {
        "mbid": record.get("mbid", record.get("id")),
        "mb_type": record.get("mb_type", record.get("type")),
        "mb_secondary_types": record.get("secondary_types", []),
        "mb_first_release_date": record.get("first_release_date"),
        "mb_disambiguation": record.get("disambiguation"),
    }


async def enrich_release_groups_batch(tx: Any, records: list[dict[str, Any]], stats: dict[str, int]) -> list[Match]:
    """Enrich many Masters with release-group metadata in one transaction."""
    outcomes = await _run_entity_batch(
        tx,
        "release-groups",
        "m",
        "discogs_master_id",
        records,
        _release_group_row,
        lambda _record: None,
        stats,
    )
    return [outcome.match for outcome in outcomes]


BATCH_PROJECTIONS: dict[str, BatchProjection] = {
    "artists": enrich_artists_batch,
    "labels": enrich_labels_batch,
    "release-groups": enrich_release_groups_batch,
    "releases": enrich_releases_batch,
}


# ── Withdrawal sweep ─────────────────────────────────────────────────────
#
# Run on a stream's `extraction_complete`, after every earlier delivery of the stream has settled
# (see brainzgraphinator.sweep_withdrawn). Every record of that dump has stamped what it asserts,
# so a node or relationship still carrying an older stamp is one the dump no longer has: its
# MusicBrainz entity was deleted, or its link to this Discogs item was removed or re-pointed, or
# the relation was removed. Its MusicBrainz properties, and its relationships, are withdrawn.
#
# Nothing indexes `mb_dump_version`, so finding what is stale reads the whole label (or relationship
# type). A pass therefore reads the stale ids once, without a lock (`stale_nodes`,
# `stale_relationships`), and works through them in chunks, each in a transaction of its own. When
# every chunk looked for its own candidates, it read past everything the chunks before had cleaned,
# and the time grew with the square of the catalog. What it takes now is in docs/graph-enrichment.md,
# "What a sweep costs".
#
# Minutes can pass between the read and a chunk, so the ids are only candidates. Each chunk
# write-locks its own (a no-op property write) and asks for the predicate again under the lock before
# it changes anything. A write that stamps a candidate meanwhile (a record of the next dump, or one
# redelivered behind the control event) either commits first and keeps it, or waits for the chunk and
# then restores it. A sweep that stops part-way is redelivered and reads again: what was withdrawn is
# no longer stale, so it finds the rest.
#
# What becomes stale after the read was missed by it. Stamps only rise and no record of this dump or a
# newer one writes an older stamp, so there are two ways:
# - another replica's startup split moves a stale assertion to a new edge. The candidate then is no
#   longer stale when its chunk locks it, and a pass that withdrew fewer than it read, reads again;
# - a record of an older dump, replayed late, stamps a node that has no stamp. That stamp is older than
#   every later dump too, so the next dump's sweep withdraws it. So it was before, for a record that
#   came after the last chunk.
#
# A candidate that every read returns and no chunk can withdraw (a damaged node without an `id`) would
# make a pass read for ever. Two reads in a row from which nothing was withdrawn end it, and the sweep
# is recorded as not finished (`RefusalReason.SWEEP_INCOMPLETE`).
#
# A read holds at most `WITHDRAWAL_READ` candidates in memory, and a pass with more reads again once
# it has withdrawn those.
#
# A chunk of relationships locks the artists at both ends first, in the order the startup split
# describes ("Lock order" there), and the edges only then. Deleting an edge needs its two artists, so
# a sweep that locked the edges first wanted the artists while it held an edge, and a Discogs prune,
# which holds its record's artist and then wants the edge, deadlocked with it. Every type this
# service writes joins two artists (`_edge_merge` runs between two `:Artist` matches), so every type
# takes this order. Of them Discogs writes only MEMBER_OF, but it locks the artists the other types
# join too, so a sweep of those, with no order of its own, could still deadlock with it on the artists.
#
# This means fewer deadlocks, not none, for every type, so the retry of `session.execute_write`
# stays. What is left is any writer that takes artists in another order:
# - a Discogs release or master write, which locks the artists it credits in record order. Its artist
#   writes take this order as of discogs-graph-enricher f053977; up to v0.11.3 they had none;
# - a Discogs prune that deletes Discogs' own edge, which needs the far artist last. The record no
#   longer lists that artist, so the sorted lock of an artist write does not cover it;
# - another replica's record batch, which locks its records' artists as delivered, before the sorted
#   lock of its relations' artists; its node sweep, which locks artists as it finds them; and its
#   retraction of an ambiguous artist, which locks that artist, its edges, then the far artists.
#
# Unstamped data, written before this service stamped dump versions, counts as stale only when the
# graph proves a whole earlier dump was stamped (`withdrawal_proven`). Otherwise the first sweep
# after deploying this mid-dump would withdraw every node the dump enriched before the deploy.

# The node label each stream enriches, and the properties it owns beyond its field list.
WITHDRAWAL_TARGETS: dict[str, tuple[str, list[tuple[str, str]], tuple[str, ...]]] = {
    "artists": ("Artist", ARTIST_FIELDS, ("mb_relations_hash",)),
    "labels": ("Label", LABEL_FIELDS, ()),
    "release-groups": ("Master", RELEASE_GROUP_FIELDS, ()),
    "releases": ("Release", RELEASE_FIELDS, ("mb_media_families", "mb_medium_count")),
}
_STAMP_PROPERTIES = ("mb_hash", "mb_updated_at", "mb_dump_version", "mb_ambiguous_mbids")

# The edge types another catalog also writes. Discogs writes its band memberships as MEMBER_OF
# edges with no `source`, and each catalog writes only its own edge (`_edge_merge`), in either
# order. A graph can still hold one edge for both, from before that: a Discogs enricher up to
# v0.11.3 merged without matching on provenance, so when MusicBrainz asserted a membership first it
# took the MusicBrainz edge over and removed `mb_created`. Such an edge, the only one of its type
# between the two artists, holds both catalogs' assertion until the startup split or the next
# Discogs write separates it: withdrawing it removes the MusicBrainz claim (`source`, the stamp and
# the owners) and keeps the edge. Beside a Discogs edge of its own, a MusicBrainz edge is always
# deleted (`shared_memberships`).
SHARED_EDGE_TYPES = frozenset({"MEMBER_OF"})

WITHDRAWAL_CHUNK = 1000
# How many candidates one read returns. They wait in memory for their chunk: about 60 bytes a node
# and 265 a relationship, so at most about 15 MB and 66 MB here, where a million at once would take
# 57 MB and 264 MB. A pass with more reads again, at the cost of one more scan per 250,000.
WITHDRAWAL_READ = 250_000


def withdrawn_properties(data_type: str) -> list[str]:
    """Every property the withdrawal sweep removes from a node of this stream."""
    _, fields, extra = WITHDRAWAL_TARGETS[data_type]
    return [*(prop for prop, _ in fields), *extra, *_STAMP_PROPERTIES]


def _node_predicate(var: str, *, unstamped: bool) -> str:
    if unstamped:
        return f"{var}.mb_dump_version IS NULL AND ({var}.mbid IS NOT NULL OR {var}.mb_hash IS NOT NULL OR {var}.mb_ambiguous_mbids IS NOT NULL)"
    return f"{var}.mb_dump_version < $version"


def _edge_predicate(var: str, *, unstamped: bool) -> str:
    stamp = f"{var}.mb_dump_version IS NULL" if unstamped else f"{var}.mb_dump_version < $version"
    return f"{var}.source = 'musicbrainz' AND {stamp}"


async def withdrawal_proven(tx: Any, data_type: str, version: str) -> bool:
    """Report whether a node of this stream carries a stamp from a dump older than `version`.

    Stamping code was then already running during an earlier dump, so it stamped every record of
    this one, and unstamped data is stale too.
    """
    label = WITHDRAWAL_TARGETS[data_type][0]
    result = await tx.run(f"MATCH (n:{label}) WHERE n.mb_dump_version < $version RETURN n.id AS id LIMIT 1", version=version)
    return await result.single() is not None


async def stale_nodes(tx: Any, data_type: str, version: str, *, unstamped: bool, limit: int) -> list[str]:
    """Read the ids of up to `limit` stale nodes of this stream, without a lock."""
    label = WITHDRAWAL_TARGETS[data_type][0]
    result = await tx.run(
        f"MATCH (n:{label}) WHERE {_node_predicate('n', unstamped=unstamped)} WITH n LIMIT $limit RETURN n.id AS id", version=version, limit=limit
    )
    return [row["id"] async for row in result]


async def withdraw_stale_nodes(tx: Any, data_type: str, version: str, candidates: list[str], *, unstamped: bool) -> tuple[int, int]:
    """Withdraw those of `candidates` (a chunk of `stale_nodes`) that are still stale; return (withdrawn, 0).

    The 0 stands where `withdraw_stale_relationships` counts what it only unclaimed. A release also loses its MusicBrainz media edges, and any medium they leave orphaned.
    """
    label = WITHDRAWAL_TARGETS[data_type][0]
    by_id = f"UNWIND $ids AS id MATCH (n:{label} {{id: id}}) USING INDEX SEEK n:{label}(id) "
    result = await tx.run(
        f"{by_id}SET n._withdraw_lock = true REMOVE n._withdraw_lock WITH n WHERE {_node_predicate('n', unstamped=unstamped)} RETURN n.id AS id",
        ids=sorted(candidates, key=str),  # artists are locked in this order everywhere (`lock_endpoints`)
        version=version,
    )
    ids = [row["id"] async for row in result]
    if ids:
        if data_type == "releases":
            rows = [{"discogs_id": discogs_id, "families": None, "medium_count": None, "medium_ids": []} for discogs_id in sorted(ids)]
            await lock_media_in_order(tx, rows, [])
            await tx.run(RELEASE_MEDIA_SUMMARY_BATCH_CYPHER, rows=rows, source=MEDIA_SOURCE)
        removed = ", ".join(f"n.{prop}" for prop in withdrawn_properties(data_type))
        await tx.run(f"{by_id}REMOVE {removed}", ids=ids)
    return len(ids), 0


def _written_edge_type(edge_type: str) -> str:
    """`edge_type`, if this service writes it: Cypher relationship types cannot be parameters."""
    if edge_type not in MB_RELATIONSHIP_MAP.values():
        raise ValueError(f"{edge_type!r} is not a MusicBrainz relationship type")
    return edge_type


async def stale_relationships(tx: Any, edge_type: str, version: str, *, unstamped: bool, limit: int) -> list[tuple[str, str, str]]:
    """Read up to `limit` stale artist relationships of one type, without a lock, as (element id, source's id, target's id)."""
    result = await tx.run(
        f"MATCH (s)-[r:{_written_edge_type(edge_type)}]->(t) WHERE {_edge_predicate('r', unstamped=unstamped)} "
        "WITH s, r, t LIMIT $limit RETURN elementId(r) AS id, s.id AS source, t.id AS target",
        version=version,
        limit=limit,
    )
    return [(row["id"], row["source"], row["target"]) async for row in result]


async def withdraw_stale_relationships(
    tx: Any, edge_type: str, version: str, candidates: list[tuple[str, str, str]], *, unstamped: bool
) -> tuple[int, int]:
    """Withdraw those of `candidates` (a chunk of `stale_relationships`) that are still stale; return (deleted, unclaimed).

    An edge this service created is deleted. A shared-type edge it did not create, or cannot tell
    it created (one written before `mb_created` existed), loses only the MusicBrainz claim
    (`source`, the stamp and the owners), unless Discogs holds its own edge beside it: then it is
    deleted too (see `SHARED_EDGE_TYPES`). The artists are locked before the edges (see above).
    """
    edge_type, predicate = _written_edge_type(edge_type), _edge_predicate("r", unstamped=unstamped)
    await lock_endpoints(tx, candidates)
    # From here on each statement asks for the predicate again, under the locks: a write that
    # stamped a candidate since it was read keeps its claim.
    unclaimed = 0
    if edge_type in SHARED_EDGE_TYPES:
        shared, _ = await shared_memberships(tx, {edge: source for edge, source, _ in candidates})
        if shared:
            result = await tx.run(_unclaim_cypher(f"{_UNMARKED} AND {predicate}"), ids=shared, version=version)
            unclaimed = int((await result.single())["n"])
    # An edge only unclaimed above no longer carries `source`, so this leaves it alone.
    result = await tx.run(
        f"MATCH ()-[r:{edge_type}]->() WHERE elementId(r) IN $ids "
        "SET r._withdraw_lock = true REMOVE r._withdraw_lock "
        f"WITH r WHERE {predicate} DELETE r RETURN count(*) AS n",
        ids=[edge for edge, _, _ in candidates],
        version=version,
    )
    return int((await result.single())["n"]), unclaimed


class WithdrawalPlan(NamedTuple):
    """What one sweep would withdraw, beside what the stream holds, read before it withdraws anything."""

    nodes: int  # nodes the sweep would withdraw
    nodes_held: int  # nodes of the stream holding MusicBrainz data
    relationships: int  # artist relationships it would delete or unclaim
    relationships_held: int  # artist relationships MusicBrainz asserts


def _holds_musicbrainz(var: str) -> str:
    return f"({var}.mb_dump_version IS NOT NULL OR {var}.mbid IS NOT NULL OR {var}.mb_hash IS NOT NULL OR {var}.mb_ambiguous_mbids IS NOT NULL)"


async def withdrawal_plan(tx: Any, data_type: str, version: str, *, proven: bool) -> WithdrawalPlan:
    """Count what the sweep of dump `version` would withdraw from this stream, and what the stream holds.

    The same predicates as the sweep's passes: older stamps, and unstamped data once `proven`.
    """
    label = WITHDRAWAL_TARGETS[data_type][0]
    stale = _node_predicate("n", unstamped=False)
    if proven:
        stale = f"({stale} OR ({_node_predicate('n', unstamped=True)}))"
    result = await tx.run(
        f"MATCH (n:{label}) WHERE {_holds_musicbrainz('n')} RETURN count(n) AS held, count(CASE WHEN {stale} THEN 1 END) AS stale",
        version=version,
    )
    row = await result.single()
    nodes, nodes_held = (int(row["stale"]), int(row["held"])) if row else (0, 0)
    relationships = relationships_held = 0
    if data_type == "artists":
        edge_stale = _edge_predicate("r", unstamped=False)
        if proven:
            edge_stale = f"({edge_stale} OR ({_edge_predicate('r', unstamped=True)}))"
        for edge_type in sorted(set(MB_RELATIONSHIP_MAP.values())):
            result = await tx.run(
                f"MATCH ()-[r:{edge_type}]->() WHERE r.source = '{RELATIONSHIP_SOURCE}' "
                f"RETURN count(r) AS held, count(CASE WHEN {edge_stale} THEN 1 END) AS stale",
                version=version,
            )
            row = await result.single()
            if row:
                relationships, relationships_held = relationships + int(row["stale"]), relationships_held + int(row["held"])
    return WithdrawalPlan(nodes, nodes_held, relationships, relationships_held)


# ── Applied-record ledger ────────────────────────────────────────────────
#
# extraction_complete carries `record_counts`: how many records of each stream the producer sent
# for the dump. The sweep runs only when this service applied at least that many of them, so
# records that never reached the handler (a purged queue, the broker's own delivery limit, a
# producer that failed part-way, records still requeued behind the signal) refuse the sweep rather
# than have their nodes withdrawn. Every delivery that applies a record marks it, in the same
# transaction as its write, on one node per (stream, record id) holding the newest dump that
# applied it, under a label of the stream's own:
#
#   (:MusicBrainzEnricherArtistRecord {id}) .version       (Label, ReleaseGroup, Release likewise)
#
# A dump's count is the number of the stream's markers carrying its version. The MERGE keeps it
# exact when a record is applied twice (an ack lost after the commit, a resumed extraction sending a
# file again) and across restarts, where an in-memory counter would count twice or forget. A record
# applied again by the next dump updates its marker, so the ledger holds about one marker per
# current record; markers older than a dump are pruned once its sweep has run.
#
# The ledger is a node per record of every dump, about ten million, so it is kept small: the stream
# is the label, not a property; the only properties are `id` and `version`; the only index is the
# uniqueness constraint on `id` (created at startup, `RECORD_LEDGER_SCHEMA`) that the MERGE needs.
# Counting and pruning scan the label instead of a version index, which a full stream does in a few
# seconds once per dump; a version index measured 68 more bytes per marker on top of 250 (see
# docs/graph-enrichment.md, "Ledger cost"). The labels are this service's own bookkeeping, not
# catalog schema.

RECORD_LEDGER_LABELS = {
    "artists": "MusicBrainzEnricherArtistRecord",
    "labels": "MusicBrainzEnricherLabelRecord",
    "release-groups": "MusicBrainzEnricherReleaseGroupRecord",
    "releases": "MusicBrainzEnricherReleaseRecord",
}
RECORD_LEDGER_SCHEMA = tuple(
    f"CREATE CONSTRAINT musicbrainz_enricher_{stream.replace('-', '_')}_record_id IF NOT EXISTS FOR (m:{label}) REQUIRE m.id IS UNIQUE"
    for stream, label in RECORD_LEDGER_LABELS.items()
)
# Pruning deletes only ledger markers, in larger chunks than the sweep, since each chunk scans the label.
PRUNE_CHUNK = 10 * WITHDRAWAL_CHUNK


def mark_applied_query(data_type: str) -> str:
    return (
        "UNWIND $rows AS row "
        f"MERGE (m:{RECORD_LEDGER_LABELS[data_type]} {{id: row.id}}) "
        "SET m.version = CASE WHEN m.version IS NULL OR row.version > m.version THEN row.version ELSE m.version END"
    )


def count_applied_query(data_type: str) -> str:
    return f"MATCH (m:{RECORD_LEDGER_LABELS[data_type]}) WHERE m.version = $version RETURN count(m) AS applied"


def prune_applied_query(data_type: str) -> str:
    return f"MATCH (m:{RECORD_LEDGER_LABELS[data_type]}) WHERE m.version < $version WITH m LIMIT $limit DELETE m RETURN count(*) AS pruned"


def applied_rows(records: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """One ledger row per record id, at the newest dump version among `records`, in id order.

    Id order makes concurrent batches lock their markers in one order. A record with no usable
    version or no id is never applied (match_keys dead-letters it), so it has no row.
    """
    rows: dict[str, dict[str, Any]] = {}
    for record in records:
        version, record_id = record_dump_version(record), record.get("id")
        if version is None or not record_id:
            continue
        key = str(record_id)
        if key not in rows or version > rows[key]["version"]:
            rows[key] = {"id": key, "version": version}
    return [rows[key] for key in sorted(rows)]


async def mark_applied(tx: Any, data_type: str, records: list[dict[str, Any]]) -> None:
    """Mark `records` applied, in the caller's write transaction (see the ledger above)."""
    rows = applied_rows(records)
    if rows:
        await tx.run(mark_applied_query(data_type), rows=rows)


async def count_applied(tx: Any, data_type: str, version: str) -> int:
    """How many distinct records of dump `version` this stream has applied."""
    row = await (await tx.run(count_applied_query(data_type), version=version)).single()
    return int(row["applied"]) if row else 0


async def prune_applied(tx: Any, data_type: str, version: str, *, limit: int = PRUNE_CHUNK) -> tuple[int, int]:
    """Delete one chunk of the stream's markers older than `version`; return (candidates, deleted)."""
    row = await (await tx.run(prune_applied_query(data_type), version=version, limit=limit)).single()
    pruned = int(row["pruned"]) if row else 0
    return pruned, pruned


# ── One-time split of shared memberships ─────────────────────────────────
#
# Before `source` was part of the MERGE pattern, a MusicBrainz membership merged onto the Discogs
# edge between the same two artists and relabelled it `source: 'musicbrainz'`, so the graph
# reported a Discogs membership as MusicBrainz's. Such an edge is the only MEMBER_OF between its
# artists, carries `source: 'musicbrainz'` and no `mb_created`. The split writes the MusicBrainz
# assertion as an edge of its own, `mb_created`, with the same stamp and owners: the shape a fresh
# write gives the pair now. The old edge loses its MusicBrainz properties and stays as Discogs'.
#
# The split cannot tell whether Discogs asserts that old edge. The same shape is left by a Discogs
# membership the old MERGE took over, by one an older Discogs enricher took over after MusicBrainz created it, and by
# a membership only MusicBrainz ever asserted, written before `mb_created` existed. So the edge it
# gives back carries `mb_created: true` (unattributed): the mark the Discogs enricher's own
# statements resolve, pinned in contracts/discogs-memberships (DISCOGS_MEMBERSHIPS in the tests).
# Its write of a membership a record lists removes the mark, and its prune of one a record no
# longer lists deletes the edge, as it deletes every edge without `source: 'musicbrainz'`. Until
# Discogs writes one of the two artists again, a source-less edge with `mb_created` reads as
# "unattributed", not as Discogs'. Nothing here reads that mark: beside it, the MusicBrainz edge is
# still deleted when MusicBrainz withdraws it (`shared_memberships` counts any source-less edge as
# Discogs'), and the marked edge itself is never touched.
#
# Lock order: the artists of the whole chunk, sorted, then the edges. Creating an edge locks its
# two artists, so a split that locked the edges first wanted the artists while it held an edge, and
# a Discogs write, which holds artists and then wants the shared edge, deadlocked with it.
#
# The sort key is the `id` property of the Artist nodes, each once, compared as a STRING by code
# point, ascending ('10' before '2', not by number). It is sorted in Python (`lock_endpoints`), and
# the statement locks in the order of the list it is given. The withdrawal sweep and this service's
# relationship writes (`ambiguous_endpoints`) use the same key. It does not depend on which way a
# membership points, so two memberships of the same two artists in opposite directions, or two
# replicas' splits, ask in the same order.
#
# A Discogs artist write takes the same order as of discogs-graph-enricher f053977: it first locks
# every artist it writes or references, sorted the same way (LOCK_ARTISTS_CYPHER there), so change
# neither alone. That lock is not one of the pinned statements. The pinned commit is older and, like
# every release up to v0.11.3, locks its records' artists and then the ones they list, as listed.
#
# This means fewer deadlocks, not none. Some writers still take artists in another order: a Discogs
# release or master write, a Discogs prune that deletes an edge, and three paths of another replica
# of this service (all listed at the withdrawal sweep, above). When one holds the later of two
# artists and wants the earlier, the two can deadlock. Neo4j then fails one side with a
# TransientError, so the retry stays: run this only through `session.execute_write`, which runs the
# transaction again.
#
# A chunk reads unmarked MusicBrainz edges, which an older Discogs enricher also left beside an edge
# of its own, and only then finds out which are shared (`shared_memberships`). An unmarked edge
# beside a Discogs one is MusicBrainz's alone, so it gets the mark every such edge has now. Every
# candidate so leaves the set the next chunk reads: a chunk of edges that need no split neither
# ends the sweep early nor comes back for ever.


async def split_shared_memberships(tx: Any, *, limit: int | None = None) -> tuple[int, int]:
    """Split one chunk of memberships both catalogs hold in one edge; return (candidates, split).

    Candidates are read without a lock, then their artists and then the edges are write-locked (see
    the lock order above), and the edges are re-read before anything changes, so a Discogs write or
    another replica's split committed meanwhile is seen. Idempotent: a split or marked edge is no
    longer a candidate. A chunk is `WITHDRAWAL_CHUNK` candidates unless `limit` says otherwise.
    """
    result = await tx.run(
        f"MATCH (s)-[r:MEMBER_OF]->(t) WHERE {_UNMARKED} WITH s, r, t LIMIT $limit RETURN elementId(r) AS id, s.id AS member, t.id AS band",
        limit=WITHDRAWAL_CHUNK if limit is None else limit,
    )
    rows = [(row["id"], row["member"], row["band"]) async for row in result]
    if not rows:
        return 0, 0
    candidates = [edge for edge, _, _ in rows]
    await lock_endpoints(tx, rows)
    shared, beside = await shared_memberships(tx, {edge: member for edge, member, _ in rows})
    if beside:
        mark = f"MATCH ()-[r:MEMBER_OF]->() WHERE elementId(r) IN $ids AND {_UNMARKED} SET r.mb_created = true"
        await (await tx.run(mark, ids=beside)).consume()
    if not shared:
        return len(candidates), 0
    result = await tx.run(
        f"MATCH (s)-[r:MEMBER_OF]->(t) WHERE elementId(r) IN $ids AND {_UNMARKED} "
        f"CREATE (s)-[m:MEMBER_OF {{source: '{RELATIONSHIP_SOURCE}', mb_created: true}}]->(t) "
        "SET m.mb_dump_version = r.mb_dump_version, m.mb_owners = r.mb_owners "
        "REMOVE r.source, r.mb_dump_version, r.mb_owners SET r.mb_created = true "
        "RETURN count(*) AS n",
        ids=shared,
    )
    return len(candidates), int((await result.single())["n"])
