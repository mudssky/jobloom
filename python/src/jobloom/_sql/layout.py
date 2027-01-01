"""Render only known identifiers from the packaged immutable baseline."""

from __future__ import annotations

import hashlib
import re
from importlib.resources import files
from typing import TYPE_CHECKING

from ..contracts import _LOGICAL_TABLES, _SQL_REVISIONS, DatabaseNamingConfig
from ..errors import fail, require

if TYPE_CHECKING:
    from .session import Session

_TOKEN = re.compile(r"\b(idx_|uq_)?jobloom_([a-z0-9_]+)\b")
SQLITE_CLOCK = "(CAST(strftime('%s','now') AS INTEGER)*1000+CAST(substr(strftime('%f','now'),4,3) AS INTEGER))"


class Layout:
    """Object names, checksum and migration lock are independent of driver state."""

    def __init__(self, pg: bool, naming: DatabaseNamingConfig):
        require(type(naming) is DatabaseNamingConfig)
        self.pg = pg
        dialect = "postgres" if pg else "sqlite"
        try:
            self.tables = {k: naming.table(k, dialect=dialect) for k in _LOGICAL_TABLES}
        except ValueError:
            fail("invalid_argument")
        self.schema = naming.schema if pg else None
        self.prefix = naming.table_prefix or "jobloom_"
        self.namespace = f"{self.schema or ''}:{self.prefix}"
        self.migration_key = "jobloom:migrate:" + self.namespace
        self.resolve_channel(self.schema or "")
        # Per-handle hints, never authorization. Only useful for a stable
        # blocked prefix when even enumerating alternate keys would be costly.
        self.claim_hints: dict[tuple[str, tuple[str, ...]], tuple[tuple, tuple]] = {}
        assets = files("jobloom").joinpath("assets")
        revisions: list[tuple[str, str, str]] = []
        for version in _SQL_REVISIONS:
            suffix = "" if version == "0001" else "_" + version
            raw = assets.joinpath(f"{dialect}{suffix}.sql").read_bytes()
            checksum = hashlib.sha256(raw).hexdigest()
            ddl = _TOKEN.sub(self._replace, raw.decode()).replace(
                " IF NOT EXISTS ", " "
            )
            revisions.append((version, checksum, ddl))
        self.revisions = tuple(revisions)

    def resolve_channel(self, schema: str) -> None:
        """Match explicitly named and search_path aliases of one PG namespace."""
        physical = f"{schema}:{self.prefix}"
        self.channel = "jlq_" + hashlib.sha256(physical.encode()).hexdigest()[:32]

    def _replace(self, match: re.Match) -> str:
        index, logical = match.groups()
        if index:
            name = index + self.prefix + logical
            require(len(name) <= 63)
            return f'"{name}"'
        return self.tables[logical]

    @property
    def schema_sql(self) -> str:
        return f'CREATE SCHEMA IF NOT EXISTS "{self.schema}"'

    def upgrade_sql(self) -> str:
        """Offline bootstrap is fail-fast, never a stamp for an existing schema."""
        statements = ["BEGIN IMMEDIATE;"]
        clock = SQLITE_CLOCK
        if self.pg:
            statements = [
                "BEGIN;",
                f"SELECT pg_advisory_xact_lock(hashtextextended('{self.migration_key}',0));",
            ]
            if self.schema:
                statements.append(self.schema_sql + ";")
            clock = "clock_timestamp()"
        table = self.tables["schema_migrations"]
        for version, checksum, ddl in self.revisions:
            statements.append(ddl)
            statements.append(
                f"INSERT INTO {table} (version,checksum,applied_at) VALUES ('{version}','{checksum}',{clock});"
            )
        statements.append("COMMIT;")
        return "\n".join(statements) + "\n"

    async def _apply_revision(
        self, q: Session, version: str, checksum: str, ddl: str
    ) -> None:
        table = self.tables["schema_migrations"]
        # The fixed SQL files have no procedural SQL or literal semicolons.
        # sqlite3.executescript would commit the caller's migration lock early.
        for stmt in ddl.split(";"):
            if stmt.strip():
                await q.execute(stmt)
        await q.change(
            f"INSERT INTO {table} (version,checksum,applied_at) VALUES (?,?,?)",
            version,
            checksum,
            q.stamp(await q.now()),
        )

    async def prepare(self, q: Session, migrate: bool) -> None:
        """Check the ledger and full namespace before allowing any operations."""
        if self.pg and migrate:
            await q.execute(
                "SELECT pg_advisory_xact_lock(hashtextextended(?,0))",
                self.migration_key,
            )
            if self.schema:
                await q.execute(self.schema_sql)
        names = [self.prefix + t for t in _LOGICAL_TABLES]
        marks = ",".join("?" for _ in names)
        if self.pg:
            query = f"""SELECT tablename FROM pg_catalog.pg_tables WHERE tablename IN ({marks})
                AND schemaname=COALESCE(?::text,current_schema()::text)"""
            names.append(self.schema)
        else:
            query = f"SELECT name FROM sqlite_schema WHERE type='table' AND name IN ({marks})"
        found_rows = await q.rows(query, *names)
        present = {row[0][len(self.prefix) :] for row in found_rows}
        installed = await self._verified_prefix(q, present)
        require(migrate or installed == len(self.revisions), "invalid_state_transition")
        for version, checksum, ddl in self.revisions[installed:]:
            await self._apply_revision(q, version, checksum, ddl)

    async def _verified_prefix(self, q: Session, present: set[str]) -> int:
        if not present:
            return 0
        require("schema_migrations" in present, "invalid_state_transition")
        table = self.tables["schema_migrations"]
        rows = await q.rows(
            f"SELECT version,checksum FROM {table} ORDER BY version{q.collation} LIMIT ?",
            len(self.revisions) + 1,
        )
        installed = len(rows)
        expected = [(v, digest) for v, digest, _ in self.revisions[:installed]]
        require(installed > 0 and rows == expected, "invalid_state_transition")
        tables = {name for version, _ in expected for name in _SQL_REVISIONS[version]}
        require(present == tables, "invalid_state_transition")
        return installed
