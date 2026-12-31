"""Render only known identifiers from the packaged immutable baseline."""

from __future__ import annotations

import hashlib
import re
from importlib.resources import files
from typing import TYPE_CHECKING

from ..contracts import DatabaseNamingConfig
from ..errors import fail, require

if TYPE_CHECKING:
    from .session import Session

TABLES = (
    "schema_migrations",
    "jobs",
    "attempts",
    "runs",
    "schedules",
    "schedule_runs",
    "leader_leases",
    "cache",
)
_TOKEN = re.compile(r"\b(idx_|uq_)?jobloom_([a-z0-9_]+)\b")
SQLITE_CLOCK = "(CAST(strftime('%s','now') AS INTEGER)*1000+CAST(substr(strftime('%f','now'),4,3) AS INTEGER))"


class Layout:
    """Object names, checksum and migration lock are independent of driver state."""

    def __init__(self, pg: bool, naming: DatabaseNamingConfig):
        require(type(naming) is DatabaseNamingConfig)
        self.pg = pg
        dialect = "postgres" if pg else "sqlite"
        try:
            self.tables = {k: naming.table(k, dialect=dialect) for k in TABLES}
        except ValueError:
            fail("invalid_argument")
        self.schema = naming.schema if pg else None
        self.prefix = naming.table_prefix or "jobloom_"
        self.namespace = f"{self.schema or ''}:{self.prefix}"
        self.migration_key = "jobloom:migrate:" + self.namespace
        raw = (
            files("jobloom").joinpath("assets").joinpath(dialect + ".sql").read_bytes()
        )
        self.checksum = hashlib.sha256(raw).hexdigest()
        self.ddl = _TOKEN.sub(self._replace, raw.decode()).replace(
            " IF NOT EXISTS ", " "
        )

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
        statements.extend(
            (
                self.ddl,
                f"INSERT INTO {table} (version,checksum,applied_at) VALUES ('0001','{self.checksum}',{clock});",
                "COMMIT;",
            )
        )
        return "\n".join(statements) + "\n"

    async def prepare(self, q: Session, migrate: bool) -> None:
        """Check the ledger and full namespace before allowing any operations."""
        if self.pg and migrate:
            await q.execute(
                "SELECT pg_advisory_xact_lock(hashtextextended(?,0))",
                self.migration_key,
            )
            if self.schema:
                await q.execute(self.schema_sql)
        names = [self.prefix + t for t in TABLES]
        marks = ",".join("?" for _ in names)
        if self.pg:
            query = f"""SELECT count(*) FROM pg_catalog.pg_tables WHERE tablename IN ({marks})
                AND schemaname=COALESCE(?::text,current_schema()::text)"""
            names.append(self.schema)
        else:
            query = f"SELECT count(*) FROM sqlite_schema WHERE type='table' AND name IN ({marks})"
        count = await q.scalar(query, *names)
        table = self.tables["schema_migrations"]
        if count:
            require(count == len(TABLES), "invalid_state_transition")
            rows = await q.rows(f"SELECT version,checksum FROM {table} LIMIT 2")
            require(rows == [("0001", self.checksum)], "invalid_state_transition")
            return
        require(migrate, "invalid_state_transition")
        # The fixed 0001 files have no procedural SQL or literal semicolons.
        # sqlite3.executescript would commit the caller's migration lock early.
        for stmt in self.ddl.split(";"):
            if stmt.strip():
                await q.execute(stmt)
        await q.change(
            f"INSERT INTO {table} (version,checksum,applied_at) VALUES ('0001',?,?)",
            self.checksum,
            q.stamp(await q.now()),
        )
