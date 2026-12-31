package conformance

import (
	"time"

	jl "github.com/mudssky/jobloom/go"
)

func (s *scenario) schedule(id string, overlap bool, interval time.Duration, due time.Time) jl.ScheduleState {
	def := jl.Every(id, interval)
	def.AllowConcurrent = overlap
	st, err := s.Store.UpsertSchedule(s.ctx, def, &due)
	s.check(err)
	s.want(st.Revision == 1 && st.NextRunAt.Equal(due), "initial schedule")
	return st
}

func (s *scenario) history(id string) []jl.ScheduleRun {
	rows, err := s.Store.ListScheduleRuns(s.ctx, id, jl.Page{})
	s.check(err)
	return rows
}

func (s *scenario) scheduleState(id string) jl.ScheduleState {
	v, err := s.Store.GetSchedule(s.ctx, id)
	s.check(err)
	return v
}

func occurrence(s *scenario) {
	due := s.now()
	s.schedule("s", true, time.Minute, due)
	next := due.Add(time.Minute)
	a := jl.ScheduleClaim{ScheduleID: "s", InstanceID: "a", TriggerSource: jl.TriggerSchedule,
		ExpectedRevision: 1, ScheduledFor: &due, NextRunAt: &next}
	b := a
	b.InstanceID = "b"
	var ea, eb error
	race(func() { _, ea = s.Store.ClaimScheduleRun(s.ctx, a) }, func() { _, eb = s.Peer.ClaimScheduleRun(s.ctx, b) })
	s.want((ea == nil) != (eb == nil), "one and only one occurrence must be accepted")
	if ea != nil {
		s.code(ea, "invalid_state_transition")
	} else {
		s.code(eb, "invalid_state_transition")
	}
	_, err := s.Peer.ClaimScheduleRun(s.ctx, b)
	s.code(err, "invalid_state_transition")
	rows := s.history("s")
	s.want(len(rows) == 1 && rows[0].Status == jl.ScheduleRunRunning && rows[0].ScheduledFor.Equal(due) &&
		s.scheduleState("s").NextRunAt.Equal(next), "tick duplicated or cursor incorrect")
}

func manual(s *scenario) {
	due := s.now().Add(time.Minute)
	s.schedule("single", false, time.Minute, due)
	s.schedule("overlap", true, time.Minute, due)
	request := jl.ScheduleClaim{ScheduleID: "single", InstanceID: "a", TriggerSource: jl.TriggerManual}
	first, err := s.Store.ClaimScheduleRun(s.ctx, request)
	s.check(err)
	s.want(first.TriggerSource == jl.TriggerManual && first.ScheduledFor == nil, "manual should have no tick")
	request.InstanceID = "b"
	_, err = s.Peer.ClaimScheduleRun(s.ctx, request)
	s.code(err, "schedule_already_running")
	request.ScheduleID = "overlap"
	request.InstanceID = "a"
	second, err := s.Store.ClaimScheduleRun(s.ctx, request)
	s.check(err)
	request.InstanceID = "b"
	third, err := s.Peer.ClaimScheduleRun(s.ctx, request)
	s.check(err)
	rows := s.history("overlap")
	s.want(len(rows) == 2 && rows[0].Status == jl.ScheduleRunRunning && rows[1].Status == jl.ScheduleRunRunning, "overlap not represented")
	_, err = s.Store.FinishScheduleRun(s.ctx, second.Owner(), jl.ScheduleRunCompleted, "", "")
	s.check(err)
	for id, owner := range map[string]string{"single": first.ID, "overlap": third.ID} {
		s.want(s.scheduleState(id).NextRunAt.Equal(due), "manual moved cursor")
		active := 0
		for _, r := range s.history(id) {
			if r.Status == jl.ScheduleRunRunning {
				active++
				s.want(r.ID == owner, "wrong owner")
			}
		}
		s.want(active == 1, "wrong active execution count")
	}
}

func scheduleRecovery(s *scenario) {
	due := s.now()
	next := due.Add(2 * time.Second)
	final := next.Add(2 * time.Second)
	s.schedule("s", false, 2*time.Second, due)
	req := jl.ScheduleClaim{ScheduleID: "s", InstanceID: "a", TriggerSource: jl.TriggerSchedule, ExpectedRevision: 1,
		ScheduledFor: &due, NextRunAt: &next, LeaseDuration: time.Second}
	first, err := s.Store.ClaimScheduleRun(s.ctx, req)
	s.check(err)
	s.at(*first.LockedUntil)
	rescued, err := s.Store.RescueScheduleLeases(s.ctx)
	s.check(err)
	s.want(len(rescued) == 1 && rescued[0] == first.ID, "crashed schedule not rescued")
	s.at(next)
	req.InstanceID = "b"
	req.ScheduledFor = &next
	req.NextRunAt = &final
	second, err := s.Peer.ClaimScheduleRun(s.ctx, req)
	s.check(err)
	_, err = s.Store.FinishScheduleRun(s.ctx, first.Owner(), jl.ScheduleRunCompleted, "", "")
	s.code(err, "fencing_mismatch")
	state := s.scheduleState("s")
	s.want(state.RunningRunID == second.ID && state.ConsecutiveFailures == 1, "late finish released another owner")
	_, err = s.Peer.FinishScheduleRun(s.ctx, second.Owner(), jl.ScheduleRunFailed, "", "failure")
	s.check(err)
	_, err = s.Peer.FinishScheduleRun(s.ctx, second.Owner(), jl.ScheduleRunFailed, "", "repeated")
	s.code(err, "fencing_mismatch")
	state = s.scheduleState("s")
	s.want(state.ConsecutiveFailures == 2 && state.RunningRunID == "" && state.NextRunAt.Equal(final), "duplicate finish changed counters")
	rows := s.history("s")
	s.want(len(rows) == 2 && rows[1].Status == jl.ScheduleRunFailed && rows[1].ErrorMessage == "lease_expired" &&
		rows[0].Status == jl.ScheduleRunFailed && rows[1].ScheduledFor.Equal(due) && rows[0].ScheduledFor.Equal(next), "execution history lost")
}
