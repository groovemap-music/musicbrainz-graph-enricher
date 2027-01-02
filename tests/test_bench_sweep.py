"""The parts of the sweep benchmark that need no Neo4j: what it seeds, sends and prints."""

from __future__ import annotations

import os
import re
import subprocess
from pathlib import Path
from typing import Any

import pytest

from brainzgraphinator import _projections
from brainzgraphinator import brainzgraphinator as service
from scripts import bench_sweep


ROOT = Path(__file__).parents[1]


class FakeResult:
    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self.rows = rows

    async def single(self) -> Any:
        return self.rows[0] if self.rows else None

    async def consume(self) -> Any:
        plan = {
            "operatorType": "ProduceResults@neo4j",
            "children": [{"operatorType": "NodeByLabelScan@neo4j", "args": {"Details": "n:Artist"}, "children": []}],
        }
        counters = type("Counters", (), {"relationships_created": 0})()
        return type("Summary", (), {"plan": plan, "counters": counters})()

    async def __aiter__(self) -> Any:
        for row in self.rows:
            yield row


class FakeDriver:
    """A server with no data: it records the statements and answers each with no rows."""

    def __init__(self) -> None:
        self.queries: list[str] = []

    def session(self, **_options: Any) -> FakeDriver:
        return self

    async def __aenter__(self) -> FakeDriver:
        return self

    async def __aexit__(self, *_exc: object) -> None: ...

    async def verify_connectivity(self) -> None: ...

    async def close(self) -> None: ...

    async def run(self, query: str, **_parameters: Any) -> FakeResult:
        self.queries.append(query)
        return FakeResult([])

    async def execute_write(self, work: Any) -> Any:
        return await work(self)

    execute_read = execute_write


def test_the_layout_counts_what_the_seed_statements_pick() -> None:
    for nodes, enriched_every, stale_every in ((1000, 5, 20), (1001, 5, 100), (7, 3, 2), (1, 5, 20)):
        layout = bench_sweep.Layout(nodes, enriched_every)
        enriched = [n for n in range(nodes) if n % enriched_every == 0]
        assert layout.enriched == len(enriched)
        assert layout.stale(stale_every) == len(range(0, layout.enriched, stale_every))


def test_fresh_keys_avoid_every_stale_share_and_the_artist_without_a_membership() -> None:
    layout = bench_sweep.Layout(100_000, 5)
    keys = bench_sweep.fresh_keys(layout, [100, 20], 500)
    assert len(keys) == len(set(keys)) == 500
    assert all(key % 20 and key % 100 and 0 < key < layout.enriched for key in keys)
    assert max(keys) > layout.enriched / 3  # spread over the label, not its first pages


def test_arguments_sort_the_sizes_and_reject_a_share_that_is_none() -> None:
    args = bench_sweep.parse(["--stream", "artists", "--nodes", "300", "100", "--stale-share", "0.05"])
    assert (args.nodes, args.enriched_share, args.stale_share, args.repeats) == ([100, 300], 5, [20], 2)
    with pytest.raises(SystemExit):
        bench_sweep.parse(["--stream", "artists", "--nodes", "100", "--stale-share", "0"])


@pytest.mark.parametrize("stream", sorted(bench_sweep.LABELS))
@pytest.mark.asyncio
async def test_a_run_times_every_index_mode_and_puts_the_data_back(stream: str, monkeypatch: pytest.MonkeyPatch) -> None:
    driver = FakeDriver()
    monkeypatch.setenv("NEO4J_URI", "bolt://unused")
    monkeypatch.setenv("NEO4J_INTEGRATION_PASSWORD", "unused")
    monkeypatch.delenv("BENCH_CONTAINER", raising=False)
    monkeypatch.setattr(bench_sweep.AsyncGraphDatabase, "driver", lambda *_args, **_options: driver)
    swept: list[str] = []
    stale = bench_sweep.Layout(1000, 5).stale(20)

    async def sweep(stream: str, version: str, _counts: dict[str, int]) -> None:
        async with driver.session() as session:
            await session.execute_read(lambda tx: _projections.withdrawal_plan(tx, stream, version, proven=True))
        service.enrichment_stats["entities_withdrawn"] += stale
        service.enrichment_stats["relationships_withdrawn"] += stale - 1 if stream == "artists" else 0
        swept.append(version)

    monkeypatch.setattr(service, "sweep_withdrawn", sweep)
    monkeypatch.setattr(service, "enrichment_stats", dict(service.enrichment_stats))
    args = bench_sweep.parse(["--stream", stream, "--nodes", "1000", "--stale-share", "0.05", "--repeats", "1"])
    rows = await bench_sweep.bench(args)

    assert [row["index"] for row in rows] == list(bench_sweep.MODES[stream])
    assert swept == [bench_sweep.CURRENT] * len(rows)
    assert all(row["reads"] == {"withdrawal_plan": ["NodeByLabelScan(n:Artist)"]} for row in rows)
    assert len(bench_sweep.table(rows).splitlines()) == 2 + len(rows)
    for query in driver.queries:  # the rule of every statement here: a node matched by its id is sought
        for variable, label in re.findall(r"\bMATCH \((\w+):(\w+) \{id:", query):
            assert f"USING INDEX SEEK {variable}:{label}(id)" in query, query


def test_the_launcher_pulls_nothing_and_says_what_to_pull(tmp_path: Path) -> None:
    docker = tmp_path / "docker"
    docker.write_text('#!/bin/sh\necho "$@" >> "$DOCKER_LOG"\nexit 1\n')
    docker.chmod(0o755)
    log = tmp_path / "log"
    environment = {"PATH": f"{tmp_path}:/usr/bin:/bin", "DOCKER_LOG": str(log), "HOME": os.environ.get("HOME", "/")}
    found = subprocess.run(["/bin/bash", str(ROOT / "scripts/bench-sweep.sh")], env=environment, capture_output=True, text=True, check=False)  # noqa: S603
    image = bench_sweep_image()
    assert found.returncode == 2
    assert f"docker pull {image}" in found.stderr
    assert log.read_text().splitlines() == [f"image inspect {image}"]


def bench_sweep_image() -> str:
    found = re.search(r"NEO4J_INTEGRATION_IMAGE:-([^}]+)\}", (ROOT / "scripts/bench-sweep.sh").read_text())
    assert found
    return found[1]
