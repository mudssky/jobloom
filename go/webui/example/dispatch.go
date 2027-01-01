package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"time"

	jl "github.com/mudssky/jobloom/go"
)

// Ops grants are not target authorization. This disposable demo accepts
// just two schedule IDs and empty objects on a single named destination.
func dispatchPolicy(_ context.Context, a jl.DispatchAuthorization) error {
	t := a.Target
	if a.Namespace != "library" || string(t.Payload) != "{}" || t.DedupKey != "" || t.ConcurrencyKey != "" {
		return jl.ErrForbidden
	}
	switch a.Action {
	case jl.DispatchRunFinish:
		if a.RunType == "digest.build" && a.RunQueue == "batch" && t.Queue == "reports" && t.JobType == "digest.notify" {
			return nil
		}
	case jl.DispatchDeclare, jl.DispatchPause, jl.DispatchResume, jl.DispatchUnregister, jl.DispatchManual:
		if (a.ScheduleID == "digest.hourly" || a.ScheduleID == "digest.daily") && t.Queue == "digest" && t.JobType == "digest.build" {
			return nil
		}
	}
	return jl.ErrForbidden
}

// Seed actual admissions before mounting the UI. No scheduler or worker is
// left running. A successful delivery can point at a dead Job.
func sampleDispatch(ctx context.Context, loom *jl.Loom) error {
	def, err := loom.DeclareSchedule(ctx, jl.ScheduleDeclaration{
		Definition: jl.Every("digest.hourly", time.Hour),
		Target:     jl.DispatchTarget{Queue: "digest", JobType: "digest.build"},
	})
	if err != nil {
		return err
	}
	var intent [16]byte
	if _, err = rand.Read(intent[:]); err != nil {
		return err
	}
	if _, err = loom.DispatchScheduleNow(ctx, def.ID, def.Revision, hex.EncodeToString(intent[:])); err != nil {
		return err
	}

	if err = loom.RegisterJob("digest.build", func(ctx context.Context, j *jl.Job) error {
		// The retained member reuses its first read after in-place replay.
		source, err := jl.Step(ctx, "read-digest@v1", func(context.Context) (string, error) {
			return "source-bundle", nil
		}, "Read input")
		if err != nil {
			return err
		}
		if j.RunID == "" || j.FencingToken == 1 {
			return jl.Permanent(errors.New("destination unavailable"))
		}
		_, err = jl.Step(ctx, "build-digest@v1", func(context.Context) (int, error) {
			return len(source), nil
		}, "Build digest")
		return err
	}); err != nil {
		return err
	}
	if _, err = loom.RunOnce(ctx, "digest", 1); err != nil {
		return err
	}

	// Retry the dead member in place. Each terminal snapshot keeps its
	// independent finish Job, including the first, failed generation.
	run, err := loom.SubmitRun(ctx, jl.SubmitRunRequest{
		TaskType: "digest.build", Queue: "batch", Items: []jl.SubmitRunItem{{ItemKey: "daily"}},
		OnFinish: &jl.RunFinishPolicy{Target: jl.DispatchTarget{Queue: "reports", JobType: "digest.notify"}},
	})
	if err != nil {
		return err
	}
	if _, err = loom.RunOnce(ctx, "batch", 1); err != nil {
		return err
	}
	dead, err := loom.Backend().ListJobs(ctx, jl.JobFilter{RunID: run.ID, Status: jl.JobStatusDead})
	if err != nil {
		return err
	}
	if len(dead) != 1 {
		return errors.New("expected one failed batch member")
	}
	if _, err = loom.Backend().RetryDeadJob(ctx, dead[0].ID); err != nil {
		return err
	}
	_, err = loom.RunOnce(ctx, "batch", 1)
	return err
}
