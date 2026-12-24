"""The catalog-event keys the enricher matches on, and the check that a record carries them.

Every projection decides whether a record matches the Discogs graph from one key, and a missing key
reads exactly like an unmatched record: `record.get("discogs_artist_id")` is `None` either way. A
producer that renamed the key would therefore have every record acked as "no Discogs match", with
nothing to tell it from a dump that genuinely links nothing. So a record must carry each key it is
matched on, even when its value is null (the producer writes null for "no cross-reference"), and a
record that lacks one is a contract violation, not a skip.

The keys are the ones musicbrainz-ingestion's parser writes unconditionally at the pinned producer
commit (`src/musicbrainz/jsonl_parser.rs`, `parse_mb_*_line` and `enrich_relations`). They are
published as `contracts/catalog-events/v1/match-keys.json`, which `tests/test_match_keys.py` keeps
equal to these constants, and `scripts/check-contracts.py` fails when a promoted full fixture lacks
one.
"""

from __future__ import annotations

from typing import Any


# The record keys each entity type is matched on. `relations` drives the artist relationship edges.
RECORD_KEYS: dict[str, tuple[str, ...]] = {
    "artists": ("discogs_artist_id", "relations"),
    "labels": ("discogs_label_id",),
    "release-groups": ("discogs_master_id",),
    "releases": ("discogs_release_id",),
}

# Keys every entry of an artist's `relations` carries: the relation type picks the edge, the
# direction orients it, and the target type says whether the entry names a Discogs artist.
RELATION_KEYS: tuple[str, ...] = ("direction", "target_type", "type")

# The producer resolves a Discogs artist id only for relations to an artist, and writes it (null
# when the target has none) on every such relation.
ARTIST_TARGET_TYPE = "artist"
ARTIST_RELATION_KEYS: tuple[str, ...] = ("target_discogs_artist_id",)

# Entity types whose records carry relations the enricher projects.
RELATION_ENTITY_TYPES = frozenset({"artists"})

CONTRACT_VIOLATION = "ContractViolation"


def missing_match_keys(data_type: str, record: dict[str, Any]) -> list[str]:
    """Return the match keys `record` lacks, as dotted paths; empty when it carries all of them.

    A key that is present with a null value is not missing. A non-list `relations`, or an entry of
    it that is not an object, is reported too, since neither can carry the relation keys.
    """
    missing = [key for key in RECORD_KEYS.get(data_type, ()) if key not in record]
    if data_type not in RELATION_ENTITY_TYPES:
        return missing
    relations = record.get("relations")
    if relations is None:
        return missing
    if not isinstance(relations, list):
        return [*missing, "relations[]"]
    for index, relation in enumerate(relations):
        if not isinstance(relation, dict):
            missing.append(f"relations[{index}]")
            continue
        required = RELATION_KEYS
        if relation.get("target_type") == ARTIST_TARGET_TYPE:
            required = (*RELATION_KEYS, *ARTIST_RELATION_KEYS)
        missing.extend(f"relations[{index}].{key}" for key in required if key not in relation)
    return missing
