"""The Discogs enricher's MEMBER_OF writes, run from the statements pinned in contracts/.

contracts/discogs-memberships/v1/contract.json holds them byte for byte from a
discogs-graph-enricher commit (scripts/pin-discogs-memberships.py). Tests that need Discogs to
assert or drop a membership call `discogs_write_artists`, never a hand-written stand-in, so the
withdrawal rules are tested against what Discogs really runs. Only the enricher's first statement,
its lock of the artists, is not pinned: `LOCK_ARTISTS` and `artist_lock_order` repeat
LOCK_ARTISTS_CYPHER and `artist_lock_order` of graphinator/relationship_projection.py at that commit,
so look at those two when the pin moves. The pinned statements carry `USING INDEX SEEK`, so a graph
they run on needs the constraint on `Artist.id`.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any


CONTRACT = json.loads((Path(__file__).resolve().parents[1] / "contracts/discogs-memberships/v1/contract.json").read_text())
DISCOGS_MEMBERSHIPS: dict[str, str] = {name: entry["cypher"] for name, entry in CONTRACT["statements"].items()}

# The first write of every Discogs artist transaction, so it holds all these artists from the start.
LOCK_ARTISTS = "UNWIND $ids AS id MERGE (n:Artist {id: id}) SET n._membership_lock = true REMOVE n._membership_lock"


def discogs_artist(artist_id: str, *, members: tuple[str, ...] = (), groups: tuple[str, ...] = ()) -> dict[str, Any]:
    """A Discogs artist record as far as its memberships go: the ids its members and groups list."""
    return {"id": artist_id, "members": [{"id": member} for member in members], "groups": [{"id": group} for group in groups]}


def artist_lock_order(artists: list[dict[str, Any]]) -> list[str]:
    """Every artist id the records carry or list, once each, sorted as strings: the order the enricher locks them in."""
    return sorted({a["id"] for a in artists} | {listed["id"] for a in artists for listed in (*a["members"], *a["groups"])})


def statement_parameters(artists: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    """The parameters of each pinned statement for one Discogs artist batch, as the enricher builds them."""
    return {
        "prune_members": {"records": [{"key": a["id"], "keep": [m["id"] for m in a["members"]]} for a in artists]},
        "prune_groups": {"records": [{"key": a["id"], "keep": [g["id"] for g in a["groups"]]} for a in artists]},
        "merge_members": {"members": [{"artist_id": a["id"], "member_id": m["id"]} for a in artists for m in a["members"]]},
        "merge_groups": {"groups": [{"artist_id": a["id"], "group_id": g["id"]} for a in artists for g in a["groups"]]},
    }


async def discogs_write(tx: Any, *artists: dict[str, Any]) -> None:
    """One Discogs artist batch in the caller's transaction: lock the artists, both prunes, then both writes.

    As in the enricher, a write with no rows is not run.
    """
    parameters = statement_parameters(list(artists))
    await (await tx.run(LOCK_ARTISTS, ids=artist_lock_order(list(artists)))).consume()
    for name in CONTRACT["order"]:
        if name.startswith("merge_") and not next(iter(parameters[name].values())):
            continue
        await (await tx.run(DISCOGS_MEMBERSHIPS[name], **parameters[name])).consume()


async def discogs_write_artists(driver: Any, *artists: dict[str, Any]) -> None:
    """Write `artists` the way the pinned Discogs enricher does, in one managed (retried) transaction."""
    async with driver.session(database="neo4j") as session:
        await session.execute_write(discogs_write, *artists)
