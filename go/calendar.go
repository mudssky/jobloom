package jobloom

import (
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/mudssky/jobloom/go/internal/timezone"
	"github.com/robfig/cron/v3"
)

var (
	cronParser = cron.NewParser(cron.SecondOptional | cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow)
	cronAtom   = regexp.MustCompile(`^(\*|[0-9]+(-[0-9]+)?)(/[0-9]+)?$`)
)

// Reject dialect shortcuts before invoking robfig for field bounds and evaluation.
func parseCron(expr string) (cron.Schedule, error) {
	if len(expr) > 4096 {
		return nil, ErrInvalidArgument
	}
	// Only ASCII spaces separate fields. Other whitespace stays in the
	// atom and is rejected by the same numeric grammar as names and macros.
	fields := strings.FieldsFunc(expr, func(r rune) bool { return r == ' ' })
	if len(fields) != 5 && len(fields) != 6 {
		return nil, ErrInvalidArgument
	}
	widths := [...]int{60, 60, 24, 31, 12, 7}
	for i, field := range fields {
		pos := i + len(widths) - len(fields)
		for part := range strings.SplitSeq(field, ",") {
			if !cronAtom.MatchString(part) {
				return nil, ErrInvalidArgument
			}
			base, step, stepped := strings.Cut(part, "/")
			if base == "*" && part != field {
				return nil, ErrInvalidArgument
			}
			if stepped {
				n, err := strconv.Atoi(step)
				if err != nil || n < 1 || n > widths[pos] ||
					base != "*" && !strings.Contains(base, "-") ||
					base == "*" && n == 1 && (pos == 3 || pos == 5) {
					return nil, ErrInvalidArgument
				}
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
	d, plan, err := d.normalizedPlan()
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
	zone, ok := timezone.Resolve(d.Timezone)
	if !ok {
		return time.Time{}, ErrInvalidArgument
	}
	// Search in synthetic UTC wall time, not in the real zone, so the
	// calendar library cannot silently move a nonexistent time across a gap.
	wall := zone.Wall(now)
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
		if next, ok := zone.First(wall); ok && next.After(now) && ValidInstant(next) {
			return next, nil
		}
	}
	return time.Time{}, ErrInvalidArgument
}
