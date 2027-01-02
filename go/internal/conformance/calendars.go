package conformance

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	jl "github.com/mudssky/jobloom/go"
)

func pinnedCalendars(s *scenario) {
	_, src, _, _ := runtime.Caller(0)
	raw, err := os.ReadFile(filepath.Join(filepath.Dir(src), "../../../spec/v1/conformance/timezones.json"))
	s.check(err)
	var vectors struct {
		Version      string
		Names        map[string]string
		Invalid      []string
		Cron         [][4]string
		InvalidCron  []string `json:"invalid_cron"`
		NoOccurrence []string `json:"no_occurrence"`
	}
	s.check(json.Unmarshal(raw, &vectors))
	s.want(vectors.Version == "2026f" && len(vectors.Cron) >= 9 && len(vectors.Invalid) > 0 && len(vectors.Names) > 0, "missing shared timezone vectors")
	for input, want := range vectors.Names {
		for _, d := range []jl.ScheduleDef{jl.Cron("s", "0 9 * * *"), jl.Every("s", time.Hour)} {
			d.Timezone = input
			normalized, err := d.Normalize()
			s.check(err)
			s.want(normalized.Timezone == want, "wrong IANA link or case normalization")
		}
	}
	for _, input := range vectors.Invalid {
		d := declaration("bad")
		d.Definition.Timezone = input
		_, err := dispatcher(s.Store).DeclareSchedule(s.ctx, d)
		s.code(err, "invalid_argument")
		_, err = s.Store.UpsertSchedule(s.ctx, d.Definition, nil)
		s.code(err, "invalid_argument")
	}
	for _, expr := range append(vectors.InvalidCron, strings.Repeat(" ", 4096)+"* * * * *") {
		d := declaration("bad")
		d.Definition = jl.Cron("bad", expr)
		_, err := dispatcher(s.Store).DeclareSchedule(s.ctx, d)
		s.code(err, "invalid_argument")
		_, err = s.Store.UpsertSchedule(s.ctx, d.Definition, nil)
		s.code(err, "invalid_argument")
	}
	_, err = s.Peer.GetSchedule(s.ctx, "bad")
	s.code(err, "not_found")
	for _, expr := range vectors.NoOccurrence {
		def, err := jl.Cron("absent", expr).Normalize()
		s.check(err)
		_, err = def.NextAfter(s.now(), s.now())
		s.code(err, "invalid_argument")
	}
	for _, v := range vectors.Cron {
		d := jl.Cron("s", v[1])
		d.Timezone = v[0]
		start, err := time.Parse(time.RFC3339Nano, v[2])
		s.check(err)
		next, err := d.NextAfter(start, start)
		s.check(err)
		if next.Format("2006-01-02T15:04:05.000Z") != v[3] {
			s.Fatalf("wrong pinned calendar %s after %s: %s", v[0], v[2], next)
		}
	}
	s.Logf("IANA %s: aliases=%d invalid=%d cron=%d", vectors.Version, len(vectors.Names), len(vectors.Invalid), len(vectors.Cron))

	// Pre-existing names must compare canonically without editing the old
	// row on read or changing the revision for an equivalent registration.
	now := s.now()
	future := now.Add(time.Hour)
	cb := jl.Every("retained", time.Hour)
	cb.Timezone = "US/Pacific"
	v, err := s.Store.UpsertSchedule(s.ctx, cb, &future)
	s.check(err)
	s.want(v.Timezone == "America/Los_Angeles", "callback upsert did not canonicalize")
	s.SetTimezone(cb.ID, "uS/pAcIfic")
	cb.Timezone = "America/Los_Angeles"
	same, err := s.Peer.UpsertSchedule(s.ctx, cb, nil)
	s.check(err)
	s.want(same.Revision == 1 && same.Timezone == cb.Timezone && same.NextRunAt != nil && same.NextRunAt.Equal(future), "alias consumed revision or changed cursor")

	var approvals, callbacks atomic.Int32
	policy := func(_ context.Context, a jl.DispatchAuthorization) error {
		approvals.Add(1)
		if a.Definition.Timezone != "Asia/Kolkata" || a.ScheduleID != "z-enqueue" {
			return jl.ErrForbidden
		}
		return nil
	}
	p := s.newProbe(s.Store, policy, false)
	for _, id := range []string{"a-old-callback", "c-cron-callback", "y-callback"} {
		fn := func(context.Context) (string, error) { callbacks.Add(1); return "", nil }
		_, err := p.app.RegisterSchedule(s.ctx, jl.Every(id, time.Minute), fn)
		s.check(err)
		s.SetSchedule(id, now, 1, false)
	}
	s.install(declaration("b-old-enqueue"), now, false)
	s.install(declaration("d-cron-enqueue"), now, false)
	const legacyCron = "15/20 9 * * 1-5"
	s.SetCron("c-cron-callback", legacyCron)
	s.SetCron("d-cron-enqueue", legacyCron)
	good := declaration("z-enqueue")
	good.Definition.Timezone = "Asia/Calcutta"
	good.Definition.IntervalSeconds = 60
	accepted, err := p.app.DeclareSchedule(s.ctx, good)
	s.check(err)
	s.want(accepted.Schedule.Timezone == "Asia/Kolkata" && approvals.Load() == 1, "noncanonical declaration or policy")
	p.gets.Store(0)
	s.SetSchedule(good.Definition.ID, now, 1, false)
	s.SetTimezone(good.Definition.ID, "asia/calcutta")
	for _, id := range []string{"a-old-callback", "b-old-enqueue"} {
		s.SetTimezone(id, "CST")
	}
	p.start(s)
	first := p.page(s, 6)
	s.want(p.gets.Swap(0) == 3, "expected three local callback preflight reads")
	s.want(first.rows[0].Timezone == "CST" && first.rows[5].Timezone == "Asia/Kolkata", "corrupt inventory was guessed or alias not resolved")
	p.release()
	p.page(s, 4)
	p.stop(s)
	s.want(approvals.Load() == 2 && callbacks.Load() == 1 && p.claims.Load() == 1 && p.attempts.Load() == 1, "unknown calendar claimed or healthy tail skipped")
	errors := 0
	for len(p.app.Observe()) > 0 {
		e := <-p.app.Observe()
		if e.Kind == jl.ObservedError && e.Code == jl.ErrInvalidTransition.Code {
			errors++
		}
	}
	s.want(errors == 4, "missing per-row legacy calendar diagnostics")
	for _, id := range []string{"a-old-callback", "b-old-enqueue", "c-cron-callback", "d-cron-enqueue"} {
		if strings.HasSuffix(id, "-callback") {
			_, err = p.app.TriggerScheduleNow(s.ctx, id)
		} else {
			_, err = p.app.DispatchScheduleNow(s.ctx, id, 1, intentA)
		}
		s.code(err, "invalid_state_transition")
		row, err := s.Peer.GetSchedule(s.ctx, id)
		s.check(err)
		s.want((row.Timezone == "CST" || row.CronExpr == legacyCron) && row.Revision == 1 && row.NextRunAt.Equal(now) && len(s.history(id)) == 0, "legacy calendar mutated")
	}
	s.want(approvals.Load() == 2 && callbacks.Load() == 1, "manual execution trusted unknown calendar")
	s.want(len(s.deliveries("z-enqueue")) == 1 && len(s.history("y-callback")) == 1, "missing healthy dispatch")
	view := dispatcher(s.Peer).HTTPHandler()
	for _, path := range []string{"schedules", "schedules/definitions"} {
		w := httptest.NewRecorder()
		view.ServeHTTP(w, httptest.NewRequest("GET", "/api/v1/"+path, nil))
		s.want(w.Code == 200 && strings.Count(w.Body.String(), `"timezone":"CST"`) == 2 && strings.Count(w.Body.String(), legacyCron) == 2 &&
			strings.Contains(w.Body.String(), "Asia/Kolkata") && strings.Contains(w.Body.String(), "America/Los_Angeles"), "legacy calendar poisoned inventory")
	}
	// Repairs must authorize BOTH exact old and canonical proposed values.
	// Even a valid successor cannot bypass a denied legacy target.
	repair := declaration("b-old-enqueue")
	repair.ExpectedRevision = 1
	repair.Definition.Timezone = "Asia/Calcutta"
	var seen []jl.DispatchAuthorization
	reject := true
	admin := jl.New(jl.WithBackend(s.Peer), jl.WithDispatchPolicy("test", func(_ context.Context, a jl.DispatchAuthorization) error {
		seen = append(seen, a)
		if a.Current && reject {
			return jl.ErrForbidden
		}
		return nil
	}))
	_, err = admin.DeclareSchedule(s.ctx, repair)
	s.code(err, "forbidden")
	s.want(len(seen) == 2 && seen[0].Definition.Timezone == "Asia/Kolkata" && !seen[0].Current && seen[1].Definition.Timezone == "CST" && seen[1].Current &&
		s.scheduleState(repair.Definition.ID).Revision == 1, "repair skipped legacy permission")
	reject = false
	paused, err := admin.SetSchedulePaused(s.ctx, repair.Definition.ID, 1, true)
	s.check(err)
	s.want(paused.Revision == 2 && paused.Schedule.Timezone == "CST" && seen[len(seen)-1].Definition.Timezone == "CST", "pause guessed an unsupported timezone")
	repair.ExpectedRevision = 2
	fixed, err := admin.DeclareSchedule(s.ctx, repair)
	s.check(err)
	s.want(fixed.Revision == 3 && fixed.Schedule.Paused && fixed.Schedule.Timezone == "Asia/Kolkata" && seen[len(seen)-1].Definition.Timezone == "CST", "repair did not preserve pause and prior authority")
	s.SetTimezone(repair.Definition.ID, "CST")
	tomb, err := admin.UnregisterSchedule(s.ctx, repair.Definition.ID, 3)
	s.check(err)
	s.want(tomb.Deleted && seen[len(seen)-1].Definition.Timezone == "CST", "legacy retirement skipped old input")
	repair = declaration("d-cron-enqueue")
	repair.ExpectedRevision = 1
	repair.Definition = jl.Cron("d-cron-enqueue", "15-59/20 9 * * 1-5")
	fixed, err = admin.DeclareSchedule(s.ctx, repair)
	s.check(err)
	s.want(fixed.Revision == 2 && seen[len(seen)-1].Definition.CronExpr == legacyCron, "Cron repair skipped legacy authorization")
	// Exercise the alias in a live read-modify-write path as well.
	s.SetTimezone(good.Definition.ID, "Asia/Calcutta")
	for i, paused := range []bool{true, false} {
		def, err := p.app.SetSchedulePaused(s.ctx, good.Definition.ID, int64(i+1), paused)
		s.check(err)
		s.want(def.Schedule.Timezone == "Asia/Kolkata" && def.Revision == int64(i+2), "incorrect pause receipt "+strconv.Itoa(i))
	}
}
