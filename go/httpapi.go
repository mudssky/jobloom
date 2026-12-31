package jobloom

import (
	"encoding/json"
	"net/http"
	"strings"
	"time"
)

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func writeErr(w http.ResponseWriter, err error) {
	status := http.StatusInternalServerError
	code := "internal_error"
	switch {
	case IsCode(err, "not_found"):
		status = http.StatusNotFound
		code = "not_found"
	case IsCode(err, "schedule_already_running"):
		status = http.StatusConflict
		code = "schedule_already_running"
	case IsCode(err, "invalid_state_transition"), IsCode(err, "fencing_mismatch"):
		status = http.StatusConflict
		code = err.(*CodedError).Code
	case IsCode(err, "registry_not_configured"):
		status = http.StatusServiceUnavailable
		code = "registry_not_configured"
	}
	writeJSON(w, status, CodedError{Code: code, Message: err.Error()})
}

// HTTPHandler returns a standard net/http handler implementing spec/v1/openapi.yaml.
// Mount with http.StripPrefix("/_jobloom", loom.HTTPHandler()).
func (l *Loom) HTTPHandler() http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("GET /api/v1/health", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, l.Health())
	})

	mux.HandleFunc("GET /api/v1/schedules", func(w http.ResponseWriter, r *http.Request) {
		list, err := l.backend.ListSchedules(r.Context())
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"schedules": list})
	})

	mux.HandleFunc("POST /api/v1/schedules/{id}/run", func(w http.ResponseWriter, r *http.Request) {
		run, err := l.TriggerScheduleNow(r.Context(), r.PathValue("id"))
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, http.StatusAccepted, run)
	})

	mux.HandleFunc("POST /api/v1/schedules/{id}/pause", func(w http.ResponseWriter, r *http.Request) {
		s, err := l.backend.PauseSchedule(r.Context(), r.PathValue("id"), time.Now().UTC())
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, http.StatusOK, s)
	})

	mux.HandleFunc("POST /api/v1/schedules/{id}/resume", func(w http.ResponseWriter, r *http.Request) {
		s, err := l.backend.ResumeSchedule(r.Context(), r.PathValue("id"), time.Now().UTC())
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, http.StatusOK, s)
	})

	mux.HandleFunc("GET /api/v1/schedules/{id}/runs", func(w http.ResponseWriter, r *http.Request) {
		runs, err := l.backend.ListScheduleRuns(r.Context(), r.PathValue("id"), 50)
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"runs": runs})
	})

	mux.HandleFunc("GET /api/v1/runs", func(w http.ResponseWriter, r *http.Request) {
		runs, err := l.backend.ListRuns(r.Context(), 50)
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"runs": runs})
	})

	mux.HandleFunc("POST /api/v1/runs/{id}/pause", func(w http.ResponseWriter, r *http.Request) {
		run, err := l.backend.PauseRun(r.Context(), r.PathValue("id"), time.Now().UTC())
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, http.StatusOK, run)
	})

	mux.HandleFunc("POST /api/v1/runs/{id}/resume", func(w http.ResponseWriter, r *http.Request) {
		run, err := l.backend.ResumeRun(r.Context(), r.PathValue("id"), time.Now().UTC())
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, http.StatusOK, run)
	})

	mux.HandleFunc("POST /api/v1/runs/{id}/cancel", func(w http.ResponseWriter, r *http.Request) {
		run, err := l.backend.CancelRun(r.Context(), r.PathValue("id"), time.Now().UTC())
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, http.StatusOK, run)
	})

	mux.HandleFunc("POST /api/v1/runs/{id}/rerun-failed", func(w http.ResponseWriter, r *http.Request) {
		run, err := l.backend.RerunFailed(r.Context(), r.PathValue("id"), "api rerun-failed", time.Now().UTC())
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, http.StatusCreated, run)
	})

	mux.HandleFunc("POST /api/v1/runs/{id}/clone", func(w http.ResponseWriter, r *http.Request) {
		run, err := l.backend.CloneRun(r.Context(), r.PathValue("id"), "api clone", time.Now().UTC())
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, http.StatusCreated, run)
	})

	mux.HandleFunc("GET /api/v1/jobs", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		jobs, err := l.backend.ListJobs(r.Context(), JobFilter{
			Queue:  strings.TrimSpace(q.Get("queue")),
			Status: JobStatus(strings.TrimSpace(q.Get("status"))),
			RunID:  strings.TrimSpace(q.Get("run_id")),
			Limit:  50,
		})
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"jobs": jobs})
	})

	mux.HandleFunc("POST /api/v1/jobs/{id}/retry", func(w http.ResponseWriter, r *http.Request) {
		job, err := l.backend.RetryDeadJob(r.Context(), r.PathValue("id"), time.Now().UTC())
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, http.StatusOK, job)
	})

	mux.HandleFunc("POST /api/v1/jobs/{id}/cancel", func(w http.ResponseWriter, r *http.Request) {
		job, err := l.backend.CancelJob(r.Context(), r.PathValue("id"), time.Now().UTC())
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, http.StatusOK, job)
	})

	mux.HandleFunc("GET /api/v1/queues/stats", func(w http.ResponseWriter, r *http.Request) {
		stats, err := l.backend.QueueStats(r.Context())
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"queues": stats})
	})

	return mux
}
