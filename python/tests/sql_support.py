"""Only the explicitly configured disposable PostgreSQL service is eligible."""

from __future__ import annotations

import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from uuid import uuid4

from jobloom import DatabaseNamingConfig
from jobloom._sql.session import Session
from jobloom.sqlite import SQLiteBackend

PG_ENABLED = os.environ.get("JOBLOOM_TEST_EPHEMERAL") == "1" and bool(
    os.environ.get("JOBLOOM_TEST_PG_DSN")
)
SQL_DRIVERS = ["sqlite"] + (["postgres"] if PG_ENABLED else [])


@dataclass
class Database:
    path: Path
    naming: DatabaseNamingConfig
    pg: bool

    async def open(self, **options):
        options.setdefault("naming", self.naming)
        if self.pg:
            assert PG_ENABLED
            from jobloom.postgres import PostgresBackend

            return await PostgresBackend.open(
                os.environ["JOBLOOM_TEST_PG_DSN"], **options
            )
        return await SQLiteBackend.open(self.path, **options)

    def table(self, logical: str) -> str:
        return self.naming.table(logical, dialect="postgres" if self.pg else "sqlite")

    @asynccontextmanager
    async def native(self, **kwargs):
        if self.pg:
            assert PG_ENABLED
            import psycopg

            try:
                conn = await psycopg.AsyncConnection.connect(
                    os.environ["JOBLOOM_TEST_PG_DSN"], autocommit=True, **kwargs
                )
            except psycopg.Error:
                raise AssertionError("disposable PostgreSQL unavailable") from None
        else:
            import aiosqlite

            conn = await aiosqlite.connect(self.path, isolation_level=None, **kwargs)
        try:
            yield conn
        finally:
            await conn.close()


@asynccontextmanager
async def namespace(kind: str, tmp_path: Path) -> AsyncIterator[Database]:
    name = "jt_" + uuid4().hex
    db = Database(
        tmp_path / "jobs.db",
        DatabaseNamingConfig(schema=name, table_prefix="q_"),
        kind == "postgres",
    )
    if not db.pg:
        yield db
        return
    from psycopg import sql

    # The control connection stays independent of all test actors. Drop only
    # the newly created schema, never an existing or user-provided name.
    async with db.native() as conn:
        identifier = sql.Identifier(name)
        await conn.execute(sql.SQL("CREATE SCHEMA {}").format(identifier))
        try:
            yield db
        finally:
            await conn.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(identifier))


async def scalar(conn, query: str):
    cursor = await conn.execute(query)
    try:
        row = await cursor.fetchone()
        return row[0]
    finally:
        await cursor.close()


class CommitFault:
    """Withhold the driver's successful COMMIT reply, or fail before a chosen insert."""

    def __init__(self, store):
        self.session = store._session
        self.drop = False
        self.reject = None
        self.attempts = 0
        self.committed = 0

    @asynccontextmanager
    async def open(self):
        async with self.session() as q:
            self.connection = q.connection
            yield Session(self, q.layout)

    def __getattr__(self, name):
        return getattr(self.connection, name)

    @asynccontextmanager
    async def cursor(self, **options):
        async with self.connection.cursor(**options) as real:
            fault = self

            class Cursor:
                def __getattr__(self, name):
                    return getattr(real, name)

                async def execute(self, sql, args):
                    if sql.startswith("BEGIN"):
                        fault.attempts += 1
                    if fault.reject and sql.startswith("INSERT INTO " + fault.reject):
                        raise ConnectionError()
                    await real.execute(sql, args)
                    if sql == "COMMIT":
                        fault.committed += 1
                        if fault.drop:
                            fault.drop = False
                            raise ConnectionError()

            yield Cursor()
