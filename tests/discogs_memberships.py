"""The Discogs enricher's MEMBER_OF writes, run from the statements pinned in contracts/.

contracts/discogs-memberships/v1/contract.json holds them byte for byte from a
discogs-graph-enricher commit (scripts/pin-discogs-memberships.py). Tests that need Discogs to
assert or drop a membership call `discogs_write_artists`, never a hand-written stand-in, so the
withdrawal rules are tested against what Discogs really runs. Only the enricher's upsert of the
artists themselves is not pinned: `LOCK_RECORDS` takes the node locks it takes as of that commit, at
the same point. From f053977 on, the enricher first locks the artists a record lists too, sorted by id.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any


CONTRACT = json.loads((Path(__file__).resolve().parents[1] / "contracts/discogs-memberships/v1/contract.json").read_text())
DISCOGS_MEMBERSHIPS: dict[str, str] = {name: entry["cypher"] for name, entry in CONTRACT["statements"].items()}

# The enricher upserts a batch's artists before anything else, so it holds their nodes from the start.
LOCK_RECORDS = "UNWIND $ids AS id MERGE (a:Artist {id: id}) SET a._record_lock = true REMOVE a._record_lock"


def discogs_artist(artist_id: str, *, members: tuple[str, ...] = (), groups: tuple[str, ...] = ()) -> dict[str, Any]:
    """A Discogs artist record as far as its memberships go: the ids its members and groups list."""
    return {"id": artist_id, "members": [{"id": member} for member in members], "groups": [{"id": group} for group in groups]}


def statement_parameters(artists: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    """The parameters of each pinned statement for one Discogs artist batch, as the enricher builds them."""
    return {
        "prune_members": {"records": [{"key": a["id"], "keep": [m["id"] for m in a["members"]]} for a in artists]},
        "prune_groups": {"records": [{"key": a["id"], "keep": [g["id"] for g in a["groups"]]} for a in artists]},
        "merge_members": {"members": [{"artist_id": a["id"], "member_id": m["id"]} for a in artists for m in a["members"]]},
        "merge_groups": {"groups": [{"artist_id": a["id"], "group_id": g["id"]} for a in artists for g in a["groups"]]},
    }


async def discogs_write(tx: Any, *artists: dict[str, Any]) -> None:
    """One Discogs artist batch in the caller's transaction: lock the records, both prunes, then both writes.

    As in the enricher, a write with no rows is not run.
    """
    parameters = statement_parameters(list(artists))
    await (await tx.run(LOCK_RECORDS, ids=[artist["id"] for artist in artists])).consume()
    for name in CONTRACT["order"]:
        if name.startswith("merge_") and not next(iter(parameters[name].values())):
            continue
        await (await tx.run(DISCOGS_MEMBERSHIPS[name], **parameters[name])).consume()


async def discogs_write_artists(driver: Any, *artists: dict[str, Any]) -> None:
    """Write `artists` the way the pinned Discogs enricher does, in one managed (retried) transaction."""
    async with driver.session(database="neo4j") as session:
        await session.execute_write(discogs_write, *artists)
