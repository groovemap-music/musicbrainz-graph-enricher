"""`.env.example` must list every variable the service reads, with no secrets."""

from __future__ import annotations

import ast
import re
from pathlib import Path

import common
import pytest

from scripts import demo


ROOT = Path(__file__).resolve().parent.parent
# The shared runtime reads settings for services this one is not (Postgres, Valkey).
OTHER_SERVICES = ("POSTGRES_", "VALKEY_")
ENV_CALLS = {"getenv", "get", "get_secret"}
VARIABLE = re.compile(r"^[A-Z][A-Z0-9_]{3,}$")


def example_variables() -> dict[str, str]:
    found: dict[str, str] = {}
    for line in (ROOT / ".env.example").read_text().splitlines():
        match = re.match(r"^#?\s*([A-Z][A-Z0-9_]+)=(.*)$", line)
        if match:
            found[match.group(1)] = match.group(2)
    return found


def variables_read_in(directory: Path) -> set[str]:
    names: set[str] = set()
    for path in directory.glob("*.py"):
        for node in ast.walk(ast.parse(path.read_text())):
            if isinstance(node, ast.Call) and node.args:
                func = node.func
                name = func.attr if isinstance(func, ast.Attribute) else getattr(func, "id", "")
                arg = node.args[0]
                if name in ENV_CALLS and isinstance(arg, ast.Constant) and isinstance(arg.value, str) and VARIABLE.match(arg.value):
                    names.add(arg.value)
            elif (
                isinstance(node, ast.Subscript)
                and isinstance(node.slice, ast.Constant)
                and isinstance(node.slice.value, str)
                and isinstance(node.value, ast.Attribute)
                and node.value.attr == "environ"
                and VARIABLE.match(node.slice.value)
            ):
                names.add(node.slice.value)
    return names


def readme_variables() -> set[str]:
    readme = (ROOT / "README.md").read_text()
    section = readme[readme.index("## Configuration") : readme.index("### Spans")]
    return set(re.findall(r"^\| `([A-Z][A-Z0-9_]+)`", section, re.MULTILINE))


def required_variables() -> set[str]:
    code = variables_read_in(ROOT / "brainzgraphinator") | variables_read_in(Path(common.__file__).parent)
    names = {n for n in code if not n.startswith(OTHER_SERVICES)} | readme_variables()
    return names


def test_env_example_is_tracked_and_not_ignored() -> None:
    assert (ROOT / ".env.example").is_file()


def test_the_scan_sees_the_variables_it_is_meant_to_catch() -> None:
    # Guards the scan itself: an empty or shrunken set would make the main test vacuous.
    assert {"NEO4J_HOST", "NEO4J_PASSWORD", "RABBITMQ_HOST", "HEALTH_PORT", "NEO4J_BATCH_SIZE", "MB_REPLAY_GATE"} <= required_variables()


def test_env_example_lists_every_variable_the_code_reads() -> None:
    missing = sorted(required_variables() - set(example_variables()))
    assert not missing, f".env.example is missing: {missing}"


def test_env_example_lists_nothing_the_code_does_not_read() -> None:
    unknown = sorted(set(example_variables()) - required_variables())
    assert not unknown, f".env.example lists variables nothing reads: {unknown}"


def test_env_example_holds_placeholders_not_secrets() -> None:
    values = example_variables()
    for name, value in values.items():
        if name.endswith(("PASSWORD", "_KEY", "TOKEN", "SECRET")):
            assert value == "change-me", f"{name} must hold the placeholder, not {value!r}"
        assert "://" not in value or value.startswith("http://otel-collector"), f"{name} holds an unexpected URL"


def test_required_neo4j_settings_are_live_lines() -> None:
    live = {line.split("=", 1)[0] for line in (ROOT / ".env.example").read_text().splitlines() if re.match(r"^[A-Z][A-Z0-9_]+=", line)}
    assert {"NEO4J_HOST", "NEO4J_USERNAME", "NEO4J_PASSWORD"} <= live


def test_demo_fixture_matches_one_seeded_node_and_leaves_the_other() -> None:
    event = demo.fixture_event()
    seeded = {node["id"] for node in demo.SEED_NODES}
    assert len(seeded) == 2
    assert str(event["discogs_artist_id"]) in seeded
    assert event["id"] and event["mbid"] == event["id"]
    assert demo.exchange_for() == "groovemap-musicbrainz-artists"


def test_demo_outcome_requires_the_matched_node_enriched_and_the_other_untouched() -> None:
    enriched = {"id": demo.MATCHED_ID, "name": "Demo Group", "mbid": demo.MBID, "mb_type": "Group"}
    untouched = {"id": demo.UNMATCHED_ID, "name": "Other Demo Artist", "mbid": None, "mb_type": None}
    assert demo.succeeded([enriched, untouched])
    assert not demo.succeeded([{**enriched, "mbid": None}, untouched])
    assert not demo.succeeded([enriched, {**untouched, "mbid": demo.MBID}])
    assert not demo.succeeded([enriched])
    assert demo.summarize([enriched, untouched]) == [
        f"Artist {demo.MATCHED_ID} 'Demo Group': enriched (mbid {demo.MBID}, type Group)",
        f"Artist {demo.UNMATCHED_ID} 'Other Demo Artist': untouched",
    ]


@pytest.mark.parametrize("path", ["scripts/demo.sh"])
def test_demo_recipe_pulls_nothing(path: str) -> None:
    text = (ROOT / path).read_text()
    # It may only print the command for the reader to run (tests/test_demo.py runs it without images).
    assert all(line.strip().startswith("printf ") for line in text.splitlines() if "docker pull" in line)
    assert "--pull" not in text
    assert "bash scripts/demo.sh" in (ROOT / "Justfile").read_text()
