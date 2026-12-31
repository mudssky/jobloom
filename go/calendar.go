package jobloom

import (
	"regexp"
	"strings"
	"time"
	_ "time/tzdata" // Use IANA data even in minimal containers without zoneinfo.

	"github.com/robfig/cron/v3"
)

var (
	cronParser = cron.NewParser(cron.SecondOptional | cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow)
	cronAtom   = regexp.MustCompile(`^(\*|[0-9]+(-[0-9]+)?)(/[0-9]+)?$`)
)

// Validate the portable subset before handing it to robfig. In particular,
// empty list segments, vendor macros, embedded time zones and '?' are invalid.
func parseCron(expr string) (cron.Schedule, error) {
	fields := strings.Fields(expr)
	if len(fields) != 5 && len(fields) != 6 || strings.IndexFunc(expr, func(r rune) bool { return !(r >= '0' && r <= '9' || strings.ContainsRune(" *,/-", r)) }) >= 0 {
		return nil, ErrInvalidArgument
	}
	for _, field := range fields {
		for _, part := range strings.Split(field, ",") {
			if !cronAtom.MatchString(part) {
				return nil, ErrInvalidArgument
			}
		}
	}
	plan, err := cronParser.Parse(expr)
	if err != nil {
		return nil, ErrInvalidArgument
	}
	return plan, nil
}

// NextAfter computes the first UTC cursor strictly after now. Fixed-rate
// intervals preserve the original scheduled anchor and coalesce missed ticks.
// For Cron, nonexistent local times are skipped and repeated times fire only
// at the earlier UTC instant.
func (d ScheduleDef) NextAfter(anchor, now time.Time) (time.Time, error) {
	d, err := d.Normalize()
	if err != nil || !ValidInstant(now) {
		return time.Time{}, ErrInvalidArgument
	}
	if d.IntervalSeconds > 0 {
		if !ValidInstant(anchor) {
			return time.Time{}, ErrInvalidArgument
		}
		// Unix millisecond arithmetic spans the full portable timestamp range;
		// time.Time.Sub saturates for a backlog wider than a Duration.
		width := d.IntervalSeconds * 1000
		ticks := max(int64(0), now.UnixMilli()-anchor.UnixMilli())/width + 1
		next := time.UnixMilli(anchor.UnixMilli() + ticks*width).UTC()
		if !ValidInstant(next) {
			return time.Time{}, ErrInvalidArgument
		}
		return next, nil
	}
	loc, err := time.LoadLocation(d.Timezone)
	if err != nil {
		return time.Time{}, ErrInvalidArgument
	}
	plan, err := parseCron(d.CronExpr)
	if err != nil {
		return time.Time{}, err
	}
	// Search in synthetic UTC wall time, not in the real zone, so the
	// calendar library cannot silently move a nonexistent time across a gap.
	local := now.In(loc)
	wall := time.Date(local.Year(), local.Month(), local.Day(), local.Hour(), local.Minute(), local.Second(), local.Nanosecond(), time.UTC)
	for n := 0; n <= 86400; n++ {
		previous := wall
		wall = plan.Next(previous)
		if wall.IsZero() {
			// robfig searches just five years. One bounded second window
			// also covers the eight-year leap-day gap around e.g. 2100.
			wall = plan.Next(previous.AddDate(5, 0, 0))
			if wall.IsZero() {
				break
			}
		}
		if next, ok := firstOccurrence(wall, loc); ok && next.After(now) && ValidInstant(next) {
			return next, nil
		}
	}
	return time.Time{}, ErrInvalidArgument
}

// A wall clock reading can map to zero, one or two real instants. Inspect
// zone intervals in chronological order; the first matching UTC instant
// handles non-hour transitions too, without relying on time.Date's DST choice.
func firstOccurrence(wall time.Time, loc *time.Location) (time.Time, bool) {
	end := wall.Add(24 * time.Hour)
	for t := wall.Add(-24 * time.Hour); !t.After(end); {
		local := t.In(loc)
		_, offset := local.Zone()
		_, until := local.ZoneBounds()
		candidate := wall.Add(-time.Duration(offset) * time.Second)
		if !candidate.Before(t) && (until.IsZero() || candidate.Before(until)) {
			return candidate, true
		}
		if until.IsZero() || !until.After(t) {
			break
		}
		t = until
	}
	return time.Time{}, false
}
