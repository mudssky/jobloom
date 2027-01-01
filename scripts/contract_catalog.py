"""Discover canonical package assets without trusting any SDK's own catalog."""

from pathlib import Path


def revisions(schema: Path) -> dict[str, dict[str, Path]]:
    """Require complete SQLite/PostgreSQL pairs, in migration order."""
    files = {p.name for p in schema.glob("*.sql")}
    result = {}
    for n in range(1, len(files) // 2 + 1):
        version = f"{n:04}"
        suffix = "" if n == 1 else "_" + version
        result[version] = {dialect: schema / f"{dialect}{suffix}.sql" for dialect in ("sqlite", "postgres")}
    if not result or files != {p.name for pair in result.values() for p in pair.values()}:
        raise ValueError("Expected contiguous SQLite/PostgreSQL pairs starting at revision 0001")
    return result


def assets(spec: Path) -> dict[str, Path]:
    """Map flat SDK resource names to their source under spec/v1."""
    sql = {p.name: p for pair in revisions(spec / "schema").values() for p in pair.values()}
    zones = {name: spec / "timezone" / name for name in ("timezone-names.json", "timezone-rules.json")}
    return {**sql, **zones, "dispatch.lua": spec / "redis/dispatch.lua"}
