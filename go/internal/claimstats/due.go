package claimstats

import "context"

// Due records the bounded index work of one native due-page request.
// Statement text and arguments stay in-process for the test's EXPLAIN.
type Due struct {
	Rows, Seeks, Statements int
	Statement               string
	Args                    []any
}

type dueKey struct{}

// MeasureDue scopes telemetry to a single synchronous page, separate from Claim.
func MeasureDue(ctx context.Context, d *Due) context.Context {
	return context.WithValue(ctx, dueKey{}, d)
}

// DueFrom returns nil when the caller is not measuring discovery.
func DueFrom(ctx context.Context) *Due { d, _ := ctx.Value(dueKey{}).(*Due); return d }
