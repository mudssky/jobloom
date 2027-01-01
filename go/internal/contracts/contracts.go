// Package contracts embeds the v1 baseline and the shared Redis dispatcher.
// Edit their sources under spec/v1 and run scripts/sync-contracts.py --write.
package contracts

import _ "embed"

// SQLite is the canonical SQLite revision 0001 before identifier rendering.
//
//go:embed sqlite.sql
var SQLite string

// SQLite0002 is the canonical SQLite revision 0002 before identifier rendering.
//
//go:embed sqlite_0002.sql
var SQLite0002 string

// SQLite0003 is the canonical SQLite revision 0003 before identifier rendering.
//
//go:embed sqlite_0003.sql
var SQLite0003 string

// SQLite0004 is the canonical SQLite revision 0004 before identifier rendering.
//
//go:embed sqlite_0004.sql
var SQLite0004 string

// SQLite0005 adds Enqueue dispatch and independent Run finishes.
//
//go:embed sqlite_0005.sql
var SQLite0005 string

// SQLite0006 adds per-Job checkpoints with cascading cleanup.
//
//go:embed sqlite_0006.sql
var SQLite0006 string

// Postgres is the canonical PostgreSQL revision 0001 before identifier rendering.
//
//go:embed postgres.sql
var Postgres string

// Postgres0002 is the canonical PostgreSQL revision 0002 before identifier rendering.
//
//go:embed postgres_0002.sql
var Postgres0002 string

// Postgres0003 is the canonical PostgreSQL revision 0003 before identifier rendering.
//
//go:embed postgres_0003.sql
var Postgres0003 string

// Postgres0004 is the canonical PostgreSQL revision 0004 before identifier rendering.
//
//go:embed postgres_0004.sql
var Postgres0004 string

// Postgres0005 adds Enqueue dispatch and independent Run finishes.
//
//go:embed postgres_0005.sql
var Postgres0005 string

// Postgres0006 adds per-Job checkpoints with cascading cleanup.
//
//go:embed postgres_0006.sql
var Postgres0006 string

// TimezoneNames maps ASCII spellings and aliases to canonical IANA names.
//
//go:embed timezone-names.json
var TimezoneNames []byte

// TimezoneRules contains the pinned historical and recurring offset tables.
//
//go:embed timezone-rules.json
var TimezoneRules []byte

// Redis is the standalone v1 Lua dispatcher.
//
//go:embed dispatch.lua
var Redis string
