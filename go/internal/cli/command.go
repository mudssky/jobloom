// Package cli implements the embeddable command dispatcher. Process exit,
// signals and the real environment belong to cmd/jobloom.
package cli

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"runtime/debug"
	"slices"
	"strings"

	jl "github.com/mudssky/jobloom/go"
	"github.com/mudssky/jobloom/go/internal/cli/relay"
	"github.com/mudssky/jobloom/go/internal/opswire"
)

// Release archives inject buildVersion; go install records the module version
// itself. Do not report an embedding application's version as JobLoom's.
var buildVersion string

func cliVersion() string {
	if buildVersion != "" {
		return buildVersion
	}
	if info, ok := debug.ReadBuildInfo(); ok && info.Main.Path == "github.com/mudssky/jobloom/go" && strings.HasPrefix(info.Main.Version, "v") {
		return strings.TrimPrefix(info.Main.Version, "v")
	}
	return "dev"
}

// An operation has a fixed path and an explicit set of allowed query keys.
// No URL, action name or HTTP method comes from an arbitrary request string.
type route struct {
	method  string
	path    string
	filters string
	short   string
}

var routes = map[string]route{
	"schedule definitions": {"GET", "schedules/definitions", "id", "List live definitions or look up a tombstone by --id"},
	"schedule deliveries":  {"GET", "schedules/{id}/deliveries", "limit cursor", "List retained delivery receipts and target Job status"},
	"run finishes":         {"GET", "runs/{id}/finishes", "", "List the latest terminal generations and independent Jobs"},
	"schedule declare":     {"POST", "schedules/declare", "", "Create or replace an Enqueue definition from JSON on stdin"},
	"schedule set-paused":  {"POST", "schedules/set-paused", "", "Set Enqueue pause at the revision supplied as JSON on stdin"},
	"schedule unregister":  {"POST", "schedules/unregister", "", "Retire the Enqueue revision supplied as JSON on stdin"},
	"schedule dispatch":    {"POST", "schedules/dispatch", "", "Request a manual delivery with the revision and request_id supplied as JSON on stdin"},
	"queue pauses":         {"GET", "queues/pauses", "limit cursor queue", "List active queue and type pauses"},
	"queue pause":          {"POST", "queues/pause", "queue job-type", "Pause new starts on --queue, optionally scoped to --job-type"},
	"queue resume":         {"POST", "queues/resume", "queue job-type", "Remove only the selected --queue or --job-type pause"},
	"job dead":             {"GET", "jobs/dead", "limit cursor queue job-type error-code finished-from finished-before", "Preview standalone deaths for guarded replay (limit 1–100)"},
	"job replay":           {"POST", "jobs/replay", "", "Replay a reviewed JSON selection from stdin with targets of id and decimal fencing_token, and optional max_per_second"},
	"health":               {"GET", "health", "", "Show service, leadership and backend health"},
	"queue stats":          {"GET", "queues/stats", "", "Count retained jobs by queue and status"},
	"worker list":          {"GET", "workers", "status queue job-type", "List registered workers"},
	"schedule list":        {"GET", "schedules", "", "List registered schedules"},
	"schedule runs":        {"GET", "schedules/{id}/runs", "limit cursor", "List a schedule’s execution history"},
	"schedule run":         {"POST", "schedules/{id}/run", "", "Request a manual execution; acceptance is not completion"},
	"schedule pause":       {"POST", "schedules/{id}/pause", "", "Pause automatic execution"},
	"schedule resume":      {"POST", "schedules/{id}/resume", "", "Resume automatic execution"},
	"run list":             {"GET", "runs", "limit cursor status", "List batch runs"},
	"run pause":            {"POST", "runs/{id}/pause", "", "Pause new claims without interrupting running attempts"},
	"run resume":           {"POST", "runs/{id}/resume", "", "Resume a paused batch"},
	"run cancel":           {"POST", "runs/{id}/cancel", "", "Cancel unfinished batch members"},
	"run rerun-failed":     {"POST", "runs/{id}/rerun-failed", "", "Create a child batch from dead jobs"},
	"run clone":            {"POST", "runs/{id}/clone", "", "Create a child batch from every original input"},
	"job list":             {"GET", "jobs", "limit cursor status queue job-type run-id", "List jobs matching all supplied filters"},
	"job steps":            {"GET", "jobs/{id}/steps", "", "Inspect the safe checkpoint timeline for a job"},
	"job attempts":         {"GET", "jobs/{id}/attempts", "limit cursor", "List execution attempts for a job"},
	"job retry":            {"POST", "jobs/{id}/retry", "", "Requeue one dead job with a fresh retry budget"},
	"job retry-batch":      {"POST", "jobs/retry-batch", "", "Requeue 1–100 distinct dead jobs; inspect each result"},
	"job cancel":           {"POST", "jobs/{id}/cancel", "", "Cancel a pending, delayed or running job"},
}

type command struct {
	name  string
	args  []string
	flags map[string]string
}

type application struct {
	getenv  func(string) string
	in      io.Reader
	out     io.Writer
	machine bool
}

// Run parses one invocation and returns its process exit code. The only
// externally visible errors are stable machine codes and public messages.
func Run(ctx context.Context, argv []string, getenv func(string) string, out, stderr io.Writer) int {
	return RunWithInput(ctx, argv, getenv, nil, out, stderr)
}

// RunWithInput accepts reviewed JSON on stdin for job replay and declarative
// schedule changes. Direct database reads never consume stdin.
func RunWithInput(ctx context.Context, argv []string, getenv func(string) string, in io.Reader, out, stderr io.Writer) int {
	// Even errors before the JSON flag (e.g. an unknown command) must use
	// the requested wire format. Cobra still validates the flag itself.
	app := application{getenv: getenv, in: in, out: out, machine: slices.Contains(argv, "--json")}
	err := app.run(ctx, argv)
	if err == nil {
		return 0
	}
	public := safeError(err)
	if app.machine {
		_ = json.NewEncoder(stderr).Encode(public)
	} else {
		_, _ = io.WriteString(stderr, public.Error()+"\n")
	}
	if public == jl.ErrInvalidArgument {
		return 2
	}
	return 1
}

func safeError(err error) *jl.CodedError {
	for _, known := range []*jl.CodedError{jl.ErrInvalidArgument, jl.ErrNotFound, jl.ErrForbidden, jl.ErrUnauthorized, jl.ErrFencingMismatch,
		jl.ErrAlreadyExists, jl.ErrScheduleAlreadyRunning, jl.ErrRegistryNotConfigured, jl.ErrRateLimited, jl.ErrInvalidTransition,
		jl.ErrOutcomeUnknown, jl.ErrBackendUnavailable, jl.ErrInternal} {
		if jl.IsCode(err, known.Code) {
			return known
		}
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return jl.ErrBackendUnavailable
	}
	return jl.ErrInternal
}

func (a application) execute(ctx context.Context, c command) error {
	switch c.name {
	case "version":
		return a.result(map[string]string{"name": "jobloom", "version": cliVersion(), "spec_version": "v1"})
	case "db upgrade", "db upgrade-sql":
		return a.upgrade(ctx, c)
	}
	r := routes[c.name]
	path := "/api/v1/" + r.path
	var body []byte
	if c.name == "queue pause" || c.name == "queue resume" {
		body, _ = json.Marshal(opswire.PauseTarget{Queue: c.flags["queue"], JobType: c.flags["job-type"]})
	} else if c.name == "job retry-batch" {
		body, _ = json.Marshal(map[string][]string{"job_ids": c.args})
		if len(body) > 64<<10 {
			return jl.ErrInvalidArgument
		}
	} else if len(c.args) == 1 {
		path = strings.Replace(path, "{id}", url.PathEscape(c.args[0]), 1)
	}
	query := url.Values{}
	for _, key := range strings.Fields(r.filters) {
		if value := c.flags[key]; r.method == http.MethodGet && value != "" {
			query.Set(strings.ReplaceAll(key, "-", "_"), value)
		}
	}
	if base := c.flags["endpoint"]; base != "" {
		remote, err := relay.NewClient(base, a.getenv("JOBLOOM_TOKEN"))
		if err != nil {
			return err
		}
		if c.name == "job replay" || r.method == http.MethodPost && strings.HasPrefix(r.path, "schedules/") && !strings.Contains(r.path, "{id}") {
			if a.getenv("JOBLOOM_TOKEN") == "" {
				return jl.ErrUnauthorized
			}
			if a.in == nil {
				return jl.ErrInvalidArgument
			}
			body, err = io.ReadAll(io.LimitReader(a.in, (64<<10)+1))
			if err != nil || len(body) > 64<<10 {
				return jl.ErrInvalidArgument
			}
		}
		_, payload, err := remote.Do(ctx, r.method, path, query, body)
		if err != nil {
			return err
		}
		return a.printJSON(payload)
	}
	if r.method != http.MethodGet {
		return jl.ErrForbidden
	}
	return a.read(ctx, c, path, query)
}
