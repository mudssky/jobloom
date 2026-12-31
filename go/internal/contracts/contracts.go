// Package contracts embeds the v1 baseline and the shared Redis dispatcher.
// Edit their sources under spec/v1 and run scripts/sync-contracts.py --write.
package contracts

import _ "embed"

// SQLite is the canonical SQLite revision 0001 before identifier rendering.
//
//go:embed sqlite.sql
var SQLite string

// Postgres is the canonical PostgreSQL revision 0001 before identifier rendering.
//
//go:embed postgres.sql
var Postgres string

// Redis is the standalone v1 Lua dispatcher.
//
//go:embed dispatch.lua
var Redis string
