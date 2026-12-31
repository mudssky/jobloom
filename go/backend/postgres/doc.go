// Package postgres provides the distributed PostgreSQL (pgx/v5) JobLoom Backend & LeaderLock.
// Implementation target: Milestone M2 in docs/codex-handoff.md.
// Authoritative DDL: spec/v1/schema/postgres.sql (FOR UPDATE SKIP LOCKED + LISTEN/NOTIFY + advisory lock).
package postgres

import jobloom "github.com/mudssky/jobloom/go"

type Config struct {
	DSN                string
	Naming             jobloom.DatabaseNamingConfig
	AutoMigrate        bool
	EnableListenNotify bool
}
