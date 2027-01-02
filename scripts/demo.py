#!/usr/bin/env python3
"""Seed two Artist nodes and publish one fixture MusicBrainz event, for `just demo`.

The pure parts (fixture data, seed statements, event body) are unit tested without any service.
`seed` and `publish` talk to the throwaway Neo4j and RabbitMQ containers the recipe starts, `serve`
runs the service with its health port on loopback only, and `verify` reads the result back so the
demo reports what the service actually wrote.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
from typing import Any

import aio_pika
from common import HealthServer
from neo4j import AsyncGraphDatabase

from brainzgraphinator import brainzgraphinator as service
from brainzgraphinator.catalog_contract import exchange_name


ENTITY = "artists"
MATCHED_ID = "1001"
UNMATCHED_ID = "1002"
MBID = "5b11f4ce-a62d-471e-81fc-a69a8278c7da"

SEED_NODES: list[dict[str, str]] = [
    {"id": MATCHED_ID, "name": "Demo Group"},
    {"id": UNMATCHED_ID, "name": "Other Demo Artist"},
]


def seed_statement() -> str:
    """Cypher that creates the two GrooveMap Artist nodes the event can match against."""
    return "UNWIND $nodes AS node MERGE (a:Artist {id: node.id}) SET a.name = node.name"


def fixture_event() -> dict[str, Any]:
    """One `artists` event: it names Discogs artist 1001 only, so node 1002 stays untouched."""
    return {
        "id": MBID,
        "mbid": MBID,
        "name": "Demo Group",
        "type": "Group",
        "area": "United Kingdom",
        "disambiguation": "fixture for just demo",
        "life_span": {"begin": "1990-01-01"},
        "discogs_artist_id": int(MATCHED_ID),
        "dump_version": "20261201-000000",
        "relations": [],
    }


def exchange_for(entity: str = ENTITY) -> str:
    return exchange_name(entity)


def summarize(rows: list[dict[str, Any]]) -> list[str]:
    """Human-readable result lines for the nodes read back after the event."""
    lines = []
    for row in sorted(rows, key=lambda r: r["id"]):
        enriched = row.get("mbid") is not None
        state = f"enriched (mbid {row['mbid']}, type {row.get('mb_type')})" if enriched else "untouched"
        lines.append(f"Artist {row['id']} {row['name']!r}: {state}")
    return lines


def succeeded(rows: list[dict[str, Any]]) -> bool:
    """The matched node holds the fixture's MusicBrainz data and the other node holds none."""
    by_id = {row["id"]: row for row in rows}
    matched, other = by_id.get(MATCHED_ID), by_id.get(UNMATCHED_ID)
    return bool(matched and other and matched.get("mbid") == MBID and other.get("mbid") is None)


def _driver() -> Any:
    # Until the event is written no node has `mbid`, and the server would warn about that on every
    # read, in paragraphs that bury the result.
    return AsyncGraphDatabase.driver(
        os.environ["NEO4J_URI"],
        auth=(os.environ["NEO4J_USERNAME"], os.environ["NEO4J_PASSWORD"]),
        notifications_min_severity="OFF",
    )


class LoopbackHealthServer(HealthServer):
    """The service's health server, reachable from this machine only; in a container it must listen on every interface."""

    def server_bind(self) -> None:
        self.server_address = ("127.0.0.1", self.server_address[1])
        super().server_bind()


def serve() -> None:
    service.HealthServer = LoopbackHealthServer
    service.cli([])


async def seed() -> None:
    driver = _driver()
    try:
        await driver.verify_connectivity()
        async with driver.session(database="neo4j") as session:
            await (await session.run(seed_statement(), nodes=SEED_NODES)).consume()
    finally:
        await driver.close()
    print(f"seeded {len(SEED_NODES)} Artist nodes")


async def publish() -> None:
    connection = await aio_pika.connect_robust(os.environ["AMQP_URL"])
    try:
        channel = await connection.channel()
        exchange = await channel.declare_exchange(exchange_for(), aio_pika.ExchangeType.FANOUT, durable=True)
        # The service declares and binds its queue at startup; publish only once it has, so the
        # fanout does not drop the event.
        await exchange.publish(
            aio_pika.Message(json.dumps(fixture_event()).encode(), content_type="application/json"),
            routing_key="",
        )
    finally:
        await connection.close()
    print(f"published one event to {exchange_for()}")


async def verify(timeout: float) -> int:
    driver = _driver()
    try:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        while True:
            async with driver.session(database="neo4j") as session:
                result = await session.run("MATCH (a:Artist) RETURN a.id AS id, a.name AS name, a.mbid AS mbid, a.mb_type AS mb_type")
                rows = [dict(r) async for r in result]
            if succeeded(rows) or loop.time() >= deadline:
                break
            await asyncio.sleep(1)
    finally:
        await driver.close()
    print("\n".join(summarize(rows)))
    return 0 if succeeded(rows) else 1


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("step", choices=["seed", "serve", "publish", "verify"])
    parser.add_argument("--timeout", type=float, default=60.0)
    args = parser.parse_args(argv)
    if args.step == "seed":
        asyncio.run(seed())
    elif args.step == "serve":
        serve()
    elif args.step == "publish":
        asyncio.run(publish())
    else:
        return asyncio.run(verify(args.timeout))
    return 0


if __name__ == "__main__":
    sys.exit(main())
