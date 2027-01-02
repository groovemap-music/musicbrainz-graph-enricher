"""Time the withdrawal sweep against catalog size.

Each size grows one graph to N Discogs nodes of the stream's label, of which a share carries
MusicBrainz data and a share of that is stale (stamped by an older dump). Each case then runs the
service's own `sweep_withdrawn` and checks that it withdrew exactly the stale part. `--index` adds
cases with an index on `mb_dump_version`, which the sweep does without (docs/graph-enrichment.md,
"What a sweep costs"):

    none    what production has: `id` and `mbid` are indexed, `mb_dump_version` is not
    nodes   plus a range index on the label's `mb_dump_version`
    edges   plus one on MEMBER_OF's `mb_dump_version` (artists only)

Beside the sweep it times what the index costs (its build, its store size, raising the stamps of
unchanged records, which every dump does to every node) and one bare read of every stale id, the least
a sweep without an index can pay. The JSON lines also say how long each step of the sweep took and how
often it ran, so `stale_nodes` and `stale_relationships` show what its reads cost. One read returns at
most `WITHDRAWAL_READ` ids: a stale share of 0.25 of 19.6 million releases, about a million, shows a
pass that reads again. `peak_rss_mib` is the most memory this process has held so far, driver included.

Background writes are kept out of the timings. Community has no procedure that asks for a checkpoint
(`db.checkpoint()` is Enterprise only), so bench-sweep.sh makes the server checkpoint every 10 s, and
before each measurement the script waits, for a bounded time, until the server's log shows that one
which started after the last write has completed. The checkpoints that fall into a measurement then
only flush what it wrote itself.

The record ledger is left empty: counting and pruning it is measured in docs/graph-enrichment.md.
Reads NEO4J_URI / NEO4J_INTEGRATION_USER / NEO4J_INTEGRATION_PASSWORD (set by bench-sweep.sh).
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import os
import resource
import subprocess
import sys
import time
from typing import TYPE_CHECKING, Any, NamedTuple
from unittest.mock import patch

from neo4j import AsyncGraphDatabase

from brainzgraphinator import _projections
from brainzgraphinator import brainzgraphinator as service


if TYPE_CHECKING:
    from collections.abc import Iterator


OLD, CURRENT, NEXT = "20261101", "20261201", "20270101"
LABELS = {"artists": "Artist", "releases": "Release"}
MODES = {"artists": ("none", "nodes", "edges"), "releases": ("none", "nodes")}
MEDIA = 55  # the canonical taxonomy's media
SEED_ROWS = 10_000
STAMPED_RECORDS, STAMPED_BATCH = 20_000, 100
CHECKPOINT_WAIT_S = 300
NODE_INDEX, EDGE_INDEX = "bench_node_stamp", "bench_edge_stamp"


class Layout(NamedTuple):
    """Which of the nodes 0..nodes-1 hold MusicBrainz data: every `enriched_every`th."""

    nodes: int
    enriched_every: int

    @property
    def enriched(self) -> int:
        return -(-self.nodes // self.enriched_every)

    def stale(self, stale_every: int) -> int:
        """How many enriched nodes are stale when every `stale_every`th is, spread over the whole label."""
        return -(-self.enriched // stale_every)


def every(share: float) -> int:
    """The step that picks `share` of a range."""
    if not 0 < share <= 1:
        raise argparse.ArgumentTypeError(f"{share} is not a share above 0 and up to 1")
    return max(1, round(1 / share))


def share_step(text: str) -> int:
    return every(float(text))


def parse(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="bench-sweep.sh", description=(__doc__ or "").split("\n\n", 1)[0])
    parser.add_argument("--stream", choices=sorted(LABELS), required=True)
    parser.add_argument("--nodes", type=int, nargs="+", required=True, metavar="N", help="Discogs nodes of the label; the graph grows through them")
    parser.add_argument("--enriched-share", type=share_step, default=every(0.2), metavar="SHARE", help="share holding MusicBrainz data (default 0.2)")
    parser.add_argument(
        "--stale-share",
        type=share_step,
        nargs="+",
        default=[every(0.01), every(0.05)],
        metavar="SHARE",
        help="stale share of those (default 0.01 0.05)",
    )
    parser.add_argument(
        "--index", choices=MODES["artists"], nargs="+", default=["none"], help="index modes to time (default none; edges is for artists only)"
    )
    parser.add_argument("--repeats", type=int, default=2)
    args = parser.parse_args(argv)
    args.nodes = sorted(set(args.nodes))
    if args.nodes[0] < 1 or args.repeats < 1:
        parser.error("--nodes and --repeats must be positive")
    args.index = [mode for mode in MODES[args.stream] if mode in args.index]
    if not args.index:
        parser.error(f"--index has no mode for {args.stream}; it knows {', '.join(MODES[args.stream])}")
    return args


def fresh_keys(layout: Layout, stale_steps: list[int], limit: int) -> list[int]:
    """Up to `limit` enriched positions, spread over the label, that no stale share touches."""
    step = max(1, layout.enriched // (2 * limit))
    keys = (key for key in range(1, layout.enriched, step) if all(key % stale for stale in stale_steps))
    return [key for key, _ in zip(keys, range(limit), strict=False)]


def stamp_record(stream: str, key: int, enriched_every: int, version: str) -> dict[str, Any]:
    """The event of the MusicBrainz entity that enriches the node at position `key`, as the seed links it."""
    node_id, record = str(key * enriched_every), {"id": f"mb-{key}", "mbid": f"mb-{key}", "dump_version": version}
    if stream == "releases":
        return {**record, "discogs_release_id": node_id}
    target = str((key - 1) * enriched_every)
    relation = {"type": "member of band", "target_type": "artist", "direction": "forward", "target_discogs_artist_id": target}
    return {**record, "type": "Person", "discogs_artist_id": node_id, "relations": [relation]}


# ── The graph ────────────────────────────────────────────────────────────

# As many properties as the Discogs enricher writes: a node without `mb_dump_version` is only known
# to lack it once all its properties were read. Long values are left out, they are stored elsewhere
# and a scan does not read them.
DISCOGS_PROPERTIES = {
    "Artist": "name: 'artist ' + toString(n), gm_id: n, dump_version: $current, projection_version: 3, release_count: n % 50, label_count: n % 9, primary_genre: 'Rock'",
    "Release": "title: 'release ' + toString(n), gm_id: n, year: 1950 + n % 75, country: 'US', dump_version: $current, projection_version: 3",
}


def discogs_nodes_query(label: str) -> str:
    return (
        f"UNWIND range($low, $high - 1) AS n CALL (n) {{ CREATE (:{label} {{id: toString(n), {DISCOGS_PROPERTIES[label]}}}) }} "
        f"IN TRANSACTIONS OF {SEED_ROWS} ROWS"
    )


DISCOGS_MEMBERSHIPS = (
    "UNWIND range($low, $high - 1) AS n WITH n WHERE n % 5 = 1 CALL (n) { "
    "MATCH (s:Artist {id: toString(n)}) USING INDEX SEEK s:Artist(id) MATCH (t:Artist {id: toString(n - 1)}) USING INDEX SEEK t:Artist(id) "
    f"CREATE (s)-[:MEMBER_OF {{listed_by_group: true}}]->(t) }} IN TRANSACTIONS OF {SEED_ROWS} ROWS"
)


def enrich_query(label: str) -> str:
    """Give the nodes at positions $low, $low + $step, ... up to $high - 1 their MusicBrainz data, stamped $version."""
    node = (
        f"UNWIND range($low, $high - 1, $step) AS k CALL (k) {{ MATCH (n:{label} {{id: toString(k * $every)}}) USING INDEX SEEK n:{label}(id) "
        "SET n.mbid = 'mb-' + toString(k), n.mb_hash = 'seed', n.mb_updated_at = '2026-12-01', n.mb_dump_version = $version "
    )
    if label == "Release":
        rest = (
            "SET n.mb_media_families = ['vinyl'], n.mb_medium_count = 1 "
            "WITH n, k MATCH (m:Medium {id: 'medium_' + toString(k % $media)}) USING INDEX SEEK m:Medium(id) "
            "MERGE (n)-[e:ISSUED_ON {source: 'musicbrainz'}]->(m) SET e.qty = 1"
        )
    else:
        rest = (
            "SET n.mb_type = 'Person' "
            "WITH n, k WHERE k > 0 MATCH (t:Artist {id: toString((k - 1) * $every)}) USING INDEX SEEK t:Artist(id) "
            "MERGE (n)-[r:MEMBER_OF {source: 'musicbrainz'}]->(t) SET r.mb_created = true, r.mb_owners = [n.id], r.mb_dump_version = $version"
        )
    return f"{node}{rest} }} IN TRANSACTIONS OF {SEED_ROWS} ROWS"


async def run(driver: Any, query: str, **parameters: Any) -> list[dict[str, Any]]:
    async with driver.session(database="neo4j") as session:
        result = await session.run(query, **parameters)
        return [dict(row) async for row in result]


async def create_schema(driver: Any) -> None:
    for label in (*LABELS.values(), "Medium"):
        await run(driver, f"CREATE CONSTRAINT {label.lower()}_id IF NOT EXISTS FOR (n:{label}) REQUIRE n.id IS UNIQUE")
    for label in LABELS.values():
        await run(driver, f"CREATE INDEX {label.lower()}_mbid IF NOT EXISTS FOR (n:{label}) ON (n.mbid)")
    for statement in _projections.RECORD_LEDGER_SCHEMA:
        await run(driver, statement)
    await run(
        driver,
        "MERGE (f:MediaFamily {name: 'vinyl'}) WITH f UNWIND range(0, $media - 1) AS n "
        "MERGE (m:Medium {id: 'medium_' + toString(n)}) MERGE (m)-[:IN_FAMILY]->(f)",
        media=MEDIA,
    )


async def enrich(driver: Any, stream: str, layout: Layout, version: str, *, step: int = 1, low: int = 0) -> None:
    await run(
        driver,
        enrich_query(LABELS[stream]),
        low=low,
        high=layout.enriched,
        step=step,
        every=layout.enriched_every,
        version=version,
        media=MEDIA,
    )


async def grow(driver: Any, stream: str, before: int, layout: Layout) -> None:
    await run(driver, discogs_nodes_query(LABELS[stream]), low=before, high=layout.nodes, current=CURRENT)
    if stream == "artists":
        await run(driver, DISCOGS_MEMBERSHIPS, low=before, high=layout.nodes)
    await enrich(driver, stream, layout, CURRENT, low=Layout(before, layout.enriched_every).enriched)
    await settle_statistics(driver)


async def settle_statistics(driver: Any) -> None:
    await run(driver, "CALL db.awaitIndexes(7200)")
    await run(driver, "CALL db.resampleOutdatedIndexes()")
    await run(driver, "CALL db.prepareForReplanning(600)")
    await wait_for_checkpoint(driver)


def completed_checkpoints() -> int | None:
    """How many checkpoints the server's log reports as completed; None when it cannot be read."""
    container = os.environ.get("BENCH_CONTAINER")
    if not container:
        return None
    command = ["docker", "exec", container, "sh", "-c", "cat /logs/debug.log* /var/lib/neo4j/logs/debug.log* 2>/dev/null"]
    found = subprocess.run(command, check=False, capture_output=True, text=True, errors="replace")  # noqa: S603
    return found.stdout.count("checkpoint completed in") or None


async def wait_for_checkpoint(driver: Any) -> None:
    """Wait until everything written so far is flushed, at most `CHECKPOINT_WAIT_S`, and say so if it was not.

    The first checkpoint to complete may have started before the last write, so it waits for a second.
    The server skips a checkpoint when nothing was written since the last, hence a write before each.
    """
    if not os.environ.get("BENCH_CONTAINER"):
        return
    deadline = time.perf_counter() + CHECKPOINT_WAIT_S
    for _ in range(2):
        before = completed_checkpoints() or 0
        await run(driver, "MERGE (t:BenchTick) SET t.at = timestamp()")
        while (completed_checkpoints() or 0) <= before:
            if time.perf_counter() > deadline:
                print("no completed checkpoint seen in the server's log; the next timing may include the seed's flush", file=sys.stderr, flush=True)
                return
            await asyncio.sleep(1)


# ── The indexes ──────────────────────────────────────────────────────────


def index_store_mib() -> float | None:
    """The size of the database's index files, after a checkpoint; None when it cannot be read."""
    container = os.environ.get("BENCH_CONTAINER")
    if not container:
        return None
    command = ["docker", "exec", container, "du", "-sk", "/data/databases/neo4j/schema"]
    found = subprocess.run(command, check=False, capture_output=True, text=True)  # noqa: S603
    if found.returncode != 0:  # a run of hours must not end for want of this number
        print(f"no index size: {found.stderr.strip()}", file=sys.stderr)
        return None
    return int(found.stdout.split()[0]) / 1024


async def use_indexes(driver: Any, stream: str, mode: str) -> dict[str, Any]:
    """Leave exactly the mode's indexes on `mb_dump_version`; return the newest one's build time and size."""
    for name in (NODE_INDEX, EDGE_INDEX):
        await run(driver, f"DROP INDEX {name} IF EXISTS")
    wanted = {
        "none": [],
        "nodes": [f"CREATE INDEX {NODE_INDEX} FOR (n:{LABELS[stream]}) ON (n.mb_dump_version)"],
        "edges": [
            f"CREATE INDEX {NODE_INDEX} FOR (n:{LABELS[stream]}) ON (n.mb_dump_version)",
            f"CREATE INDEX {EDGE_INDEX} FOR ()-[r:MEMBER_OF]-() ON (r.mb_dump_version)",
        ],
    }[mode]
    built: dict[str, Any] = {}
    for statement in wanted:
        await wait_for_checkpoint(driver)
        before, started = index_store_mib(), time.perf_counter()
        await run(driver, statement)
        await run(driver, "CALL db.awaitIndexes(7200)")
        built = {"index_build_s": round(time.perf_counter() - started, 1)}
        await wait_for_checkpoint(driver)
        after = index_store_mib()
        if before is not None and after is not None:
            built["index_mib"] = round(after - before, 1)
    await settle_statistics(driver)
    return built


# ── The measurements ─────────────────────────────────────────────────────


class Phases:
    """Time spent and statements sent in each step of the sweep, by wrapping the projections it calls."""

    STEPS = (
        "withdrawal_proven",
        "withdrawal_plan",
        "stale_relationships",
        "withdraw_stale_relationships",
        "stale_nodes",
        "withdraw_stale_nodes",
    )

    def __init__(self) -> None:
        self.seconds: dict[str, float] = {}
        self.calls: dict[str, int] = {}
        self.statements: dict[str, dict[str, dict[str, Any]]] = {}

    def wrap(self, name: str) -> Any:
        step = getattr(_projections, name)

        async def timed(tx: Any, *args: Any, **options: Any) -> Any:
            phase = f"{name}, unstamped" if options.get("unstamped") else name
            sent = self.statements.setdefault(phase, {})

            class Recorded:
                @staticmethod
                async def run(query: str, **parameters: Any) -> Any:
                    sent.setdefault(query, parameters)
                    return await tx.run(query, **parameters)

            started = time.perf_counter()
            try:
                return await step(Recorded(), *args, **options)
            finally:
                self.seconds[phase] = self.seconds.get(phase, 0.0) + time.perf_counter() - started
                self.calls[phase] = self.calls.get(phase, 0) + 1

        return timed

    @contextlib.contextmanager
    def recording(self) -> Iterator[None]:
        with contextlib.ExitStack() as stack:
            for name in self.STEPS:
                stack.enter_context(patch.object(_projections, name, self.wrap(name)))
            yield


def leaves(plan: dict[str, Any]) -> list[str]:
    """Where a plan starts reading: its operators without children, with what they read."""
    children = plan.get("children") or []
    if not children:
        return [f"{plan['operatorType'].split('@')[0]}({str(plan.get('args', {}).get('Details', ''))[:120]})"]
    return [leaf for child in children for leaf in leaves(child)]


async def read_plans(driver: Any, phases: Phases) -> dict[str, list[str]]:
    """Per step, how its statements reach their data now (EXPLAIN, nothing runs)."""
    found: dict[str, list[str]] = {}
    async with driver.session(database="neo4j") as session:
        for phase, statements in phases.statements.items():
            reads: set[str] = set()
            for query, parameters in statements.items():
                summary = await (await session.run("EXPLAIN " + query, **parameters)).consume()
                reads.update(leaf for leaf in leaves(summary.plan) if not leaf.startswith("Argument"))
            found[phase] = sorted(reads)
    return found


def peak_rss_mib() -> float:
    """The most memory this process has held so far. Linux counts it in KiB, macOS in bytes."""
    return round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / (1024**2 if sys.platform == "darwin" else 1024), 1)


async def one_read(driver: Any, stream: str) -> float:
    """Seconds to read every stale node's id, and every stale membership's, once (the second of two runs)."""
    queries = [f"MATCH (n:{LABELS[stream]}) WHERE n.mb_dump_version < $version RETURN n.id AS id"]
    if stream == "artists":
        queries.append("MATCH ()-[r:MEMBER_OF]->() WHERE r.source = 'musicbrainz' AND r.mb_dump_version < $version RETURN elementId(r) AS id")
    seconds = 0.0
    for _ in range(2):
        started = time.perf_counter()
        for query in queries:
            await run(driver, query, version=CURRENT)
        seconds = time.perf_counter() - started
    return seconds


async def raise_stamps(driver: Any, stream: str, keys: list[int], enriched_every: int) -> float:
    """Records per second when a newer dump brings `keys` again unchanged, which raises their stamps."""
    projection = _projections.BATCH_PROJECTIONS[stream]

    async def deliver(version: str) -> float:
        started = time.perf_counter()
        async with driver.session(database="neo4j") as session:
            for start in range(0, len(keys), STAMPED_BATCH):
                records = [stamp_record(stream, key, enriched_every, version) for key in keys[start : start + STAMPED_BATCH]]

                async def write(tx: Any, records: list[dict[str, Any]] = records) -> None:
                    await projection(tx, records, dict.fromkeys(service.enrichment_stats, 0))

                await session.execute_write(write)
        return time.perf_counter() - started

    await deliver(CURRENT)  # leaves the digests of these very records, so the next delivery is unchanged
    rate = len(keys) / await deliver(NEXT)
    ids = [str(key * enriched_every) for key in keys]
    label = LABELS[stream]
    await run(
        driver,
        f"UNWIND $ids AS id MATCH (n:{label} {{id: id}}) USING INDEX SEEK n:{label}(id) SET n.mb_dump_version = $version",
        ids=ids,
        version=CURRENT,
    )
    if stream == "artists":
        await run(
            driver,
            "UNWIND $ids AS id MATCH (n:Artist {id: id})-[r:MEMBER_OF]->() USING INDEX SEEK n:Artist(id) "
            "WHERE r.source = 'musicbrainz' SET r.mb_dump_version = $version",
            ids=ids,
            version=CURRENT,
        )
    return rate


async def sweep(driver: Any, stream: str, layout: Layout, stale_every: int) -> dict[str, Any]:
    """Make the share stale, time the service's sweep of it, check what it withdrew, and put the data back."""
    await enrich(driver, stream, layout, OLD, step=stale_every)
    await settle_statistics(driver)
    read_s = await one_read(driver, stream)
    nodes = layout.stale(stale_every)
    edges = nodes - 1 if stream == "artists" else 0  # the first artist has no membership
    phases, before = Phases(), dict(service.enrichment_stats)
    with (
        patch.object(service, "graph", driver),
        patch.object(service, "WITHDRAWAL_MODE", "true"),
        patch.object(service, "WITHDRAWAL_MAX_SHARE", 1.0),  # the largest allowed share, rounded up, must still run
        phases.recording(),
    ):
        started = time.perf_counter()
        await service.sweep_withdrawn(stream, CURRENT, {stream: 0})
        total = time.perf_counter() - started
    withdrawn = tuple(service.enrichment_stats[key] - before[key] for key in ("entities_withdrawn", "relationships_withdrawn"))
    if withdrawn != (nodes, edges):
        raise RuntimeError(f"the sweep withdrew {withdrawn} (nodes, relationships), not {(nodes, edges)}")
    plans = await read_plans(driver, phases)
    await enrich(driver, stream, layout, CURRENT, step=stale_every)
    return {
        "stale_nodes": nodes,
        "stale_edges": edges,
        "sweep_s": round(total, 2),
        "one_read_s": round(read_s, 2),
        "phase_s": {name: round(seconds, 2) for name, seconds in phases.seconds.items()},
        "phase_calls": phases.calls,
        "peak_rss_mib": peak_rss_mib(),
        "reads": plans,
    }


COLUMNS = (
    "nodes",
    "enriched",
    "stale_nodes",
    "stale_edges",
    "index",
    "sweep_s",
    "one_read_s",
    "peak_rss_mib",
    "stamps_per_s",
    "index_build_s",
    "index_mib",
)


def table(rows: list[dict[str, Any]]) -> str:
    """The results as a Markdown table, one row per run; the phases and plans stay in the JSON lines."""
    lines = ["| " + " | ".join(COLUMNS) + " |", "|" + "---|" * len(COLUMNS)]
    lines += ["| " + " | ".join(str(row.get(column, "")) for column in COLUMNS) + " |" for row in rows]
    return "\n".join(lines)


async def bench(args: argparse.Namespace) -> list[dict[str, Any]]:
    driver = AsyncGraphDatabase.driver(
        os.environ["NEO4J_URI"],
        auth=(os.environ.get("NEO4J_INTEGRATION_USER", "neo4j"), os.environ["NEO4J_INTEGRATION_PASSWORD"]),
        notifications_min_severity="OFF",
    )
    rows: list[dict[str, Any]] = []
    before = 0
    try:
        await driver.verify_connectivity()
        await create_schema(driver)
        for nodes in args.nodes:
            layout = Layout(nodes, args.enriched_share)
            await use_indexes(driver, args.stream, "none")
            started = time.perf_counter()
            await grow(driver, args.stream, before, layout)
            before = nodes
            print(f"seeded {nodes} {args.stream} in {time.perf_counter() - started:.0f} s", file=sys.stderr, flush=True)
            keys = fresh_keys(layout, args.stale_share, STAMPED_RECORDS)
            for repeat in range(args.repeats):
                for mode in args.index:
                    built = await use_indexes(driver, args.stream, mode)
                    rate = round(await raise_stamps(driver, args.stream, keys, args.enriched_share)) if keys else None
                    for stale_every in args.stale_share:
                        row = {"stream": args.stream, "nodes": nodes, "enriched": layout.enriched, "repeat": repeat, "index": mode}
                        row |= {"stamps_per_s": rate, **built, **await sweep(driver, args.stream, layout, stale_every)}
                        rows.append(row)
                        print(json.dumps(row), flush=True)
    finally:
        await driver.close()
    return rows


def main(argv: list[str] | None = None) -> int:
    rows = asyncio.run(bench(parse(argv)))
    print("\n" + table(rows))
    return 0


if __name__ == "__main__":
    sys.exit(main())
