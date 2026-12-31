// Package redis provides the standalone Redis (go-redis/v9) JobLoom Backend with optional Memory fallback.
// Implementation target: Milestone M2 in docs/codex-handoff.md.
// Authoritative model: spec/v1/redis-model.md.
package redis

import jobloom "github.com/mudssky/jobloom/go"

type Config struct {
	URL          string
	KeyPrefix    string
	HistoryLimit int
	Fallback     jobloom.FallbackPolicy
}
