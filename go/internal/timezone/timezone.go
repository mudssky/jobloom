// Package timezone resolves portable schedule calendars from the shared
// IANA assets. No host zoneinfo, local time or network lookup participates.
package timezone

import (
	"encoding/json"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/mudssky/jobloom/go/internal/contracts"
)

var names = sync.OnceValue(func() map[string]string {
	var m map[string]string
	if json.Unmarshal(contracts.TimezoneNames, &m) != nil {
		return nil
	}
	return m
})

// Lookup folds ASCII case only. An unrecognized spelling stays visible in
// inventories, but the false result must prevent all calendar execution.
func Lookup(name string) (string, bool) {
	for i := 0; i < len(name); i++ {
		if name[i] >= 0x80 {
			return name, false
		}
	}
	v, ok := names()[strings.ToLower(name)]
	if !ok {
		return name, false
	}
	return v, true
}

type rules struct {
	Cycle, Period int64
	Tables        [][]int64
	Zones         map[string][2]int
}

// Intervals and UTC Cron never load the transition tables.
var data = sync.OnceValue(func() *rules {
	var r rules
	if json.Unmarshal(contracts.TimezoneRules, &r) != nil || r.Period <= 0 {
		return nil
	}
	return &r
})

// Zone holds the immutable rules for one canonical location.
type Zone struct {
	source *rules
	tables [2]int
}

// Resolve expects an already canonical name. Only explicit UTC uses the
// zero-offset fast path; absent rule data cannot silently change a zone.
func Resolve(canonical string) (Zone, bool) {
	if canonical == "UTC" {
		return Zone{}, true
	}
	r := data()
	if r == nil {
		return Zone{}, false
	}
	indexes, ok := r.Zones[canonical]
	if !ok {
		return Zone{}, false
	}
	for _, idx := range indexes {
		if idx < 0 || idx >= len(r.Tables) || len(r.Tables[idx])%2 != 1 {
			return Zone{}, false
		}
	}
	return Zone{source: r, tables: indexes}, true
}

// The first value precedes all transitions. Each pair is effective at
// equality; fold only the lookup key, never the original occurrence.
func (z Zone) offset(seconds int64) int64 {
	r := z.source
	if r == nil {
		return 0
	}
	table := z.tables[0]
	if seconds >= r.Cycle {
		table = z.tables[1]
		seconds = r.Cycle + (seconds-r.Cycle)%r.Period
	}
	values := r.Tables[table]
	pos := sort.Search(len(values)/2, func(i int) bool { return values[2*i+1] > seconds })
	return values[2*pos]
}

// Wall converts an instant into synthetic UTC representing local civil time.
func (z Zone) Wall(at time.Time) time.Time {
	return at.UTC().Add(time.Duration(z.offset(at.Unix())) * time.Second)
}

// First returns the earliest actual instant for this synthetic wall time.
// The pinned tables guarantee offsets below one day and no two transitions
// within 48 hours. A gap has no matching offset; a fold has two.
func (z Zone) First(wall time.Time) (time.Time, bool) {
	w := wall.Unix()
	a, b := z.offset(w-86400), z.offset(w+86400)
	// The larger eastward offset yields the earlier instant.
	for _, offset := range [...]int64{max(a, b), min(a, b)} {
		if z.offset(w-offset) == offset {
			return time.Unix(w-offset, int64(wall.Nanosecond())).UTC(), true
		}
	}
	return time.Time{}, false
}
