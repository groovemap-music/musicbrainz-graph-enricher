"""A transaction for the real-Neo4j tests that profiles every statement the service runs through it."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any


if TYPE_CHECKING:
    from neo4j import AsyncManagedTransaction, AsyncTransaction


class Buffered:
    """A result already read from the server."""

    def __init__(self, rows: list[Any], summary: Any) -> None:
        self.rows, self.summary = rows, summary

    async def single(self) -> Any:
        return self.rows[0] if self.rows else None

    async def consume(self) -> Any:
        return self.summary

    async def __aiter__(self) -> Any:
        for row in self.rows:
            yield row


class ProfiledTx:
    """A transaction that profiles each statement and keeps its database hits, plan operators and deprecation notices."""

    def __init__(self, tx: AsyncManagedTransaction | AsyncTransaction) -> None:
        self.tx = tx
        self.profiles: list[tuple[int, list[str]]] = []
        self.operators: list[list[tuple[str, int, str]]] = []  # per statement: each operator's name, hits and details
        self.plans: list[str] = []  # per statement: its text, then one line per operator with hits, rows and details
        self.deprecations: list[tuple[str, str]] = []  # each deprecation notice: the statement and what Neo4j says about it

    async def run(self, query: str, **parameters: Any) -> Buffered:
        result = await self.tx.run("PROFILE " + query, **parameters)
        rows = [record async for record in result]
        summary = await result.consume()
        self.deprecations += [(query, s.status_description) for s in summary.gql_status_objects if s.raw_classification == "DEPRECATION"]
        operators, pending, lines = [], [(summary.profile, 1)], [query]
        while pending:
            operator, depth = pending.pop()
            operators.append(operator)
            pending.extend((child, depth + 1) for child in operator.get("children", []))
            details = str(operator.get("args", {}).get("Details", ""))[:200]
            lines.append(
                f"{'  ' * depth}{operator['operatorType'].split('@')[0]} hits={operator.get('dbHits', 0)} rows={operator.get('rows')} {details}"
            )
        hits = sum(operator.get("dbHits", 0) for operator in operators)
        self.profiles.append((hits, [operator["operatorType"].split("@")[0] for operator in operators]))
        self.operators.append([(o["operatorType"].split("@")[0], o.get("dbHits", 0), str(o.get("args", {}).get("Details", ""))) for o in operators])
        self.plans.append("\n".join(lines))
        return Buffered(rows, summary)
