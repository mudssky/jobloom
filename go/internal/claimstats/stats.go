// Package claimstats records per-call work for the native conformance driver.
// No callback executes inside a storage lock. The caller reads its own
// counters synchronously after the single instrumented Claim returns.
package claimstats

import "context"

// Counts separates candidate visits, index seeks and due promotions.
type Counts struct{ Candidates, Lookups, Promoted int }

type key struct{}

// Measure scopes counters to the next synchronous claim using this context.
func Measure(ctx context.Context, c *Counts) context.Context { return context.WithValue(ctx, key{}, c) }

// From returns the optional counters. A nil receiver discards measurements.
func From(ctx context.Context) *Counts { c, _ := ctx.Value(key{}).(*Counts); return c }

// Add records one bounded discovery step.
func (c *Counts) Add(candidates, lookups, promoted int) {
	if c != nil {
		c.Candidates += candidates
		c.Lookups += lookups
		c.Promoted += promoted
	}
}
