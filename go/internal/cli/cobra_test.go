package cli

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	jl "github.com/mudssky/jobloom/go"
)

func TestCobraCommandTree(t *testing.T) {
	root := (application{}).rootCommand()
	for name, r := range routes {
		cmd, rest, err := root.Find(strings.Fields(name))
		if err != nil || len(rest) != 0 || cmd.CommandPath() != "jobloom "+name || cmd.RunE == nil {
			t.Fatalf("missing command %s", name)
		}
		for _, key := range strings.Fields("dsn endpoint prefix schema " + r.filters) {
			if cmd.LocalFlags().Lookup(key) == nil {
				t.Fatalf("%s: missing local flag %s", name, key)
			}
		}
		if (cmd.LocalFlags().Lookup("id") != nil) != (strings.Contains(r.path, "{id}") || name == "schedule definitions") ||
			cmd.LocalFlags().Lookup("allow-writes") != nil || cmd.InheritedFlags().Lookup("json") == nil {
			t.Fatalf("incorrect flag scope: %s", name)
		}
	}
}

func TestCobraHelpAndVersion(t *testing.T) {
	var out, stderr bytes.Buffer
	if exit := Run(t.Context(), nil, env(nil), &out, &stderr); exit != 0 || stderr.Len() != 0 ||
		out.String() != invoke(t, nil, "-h") || !strings.Contains(out.String(), "Available Commands:") {
		t.Fatal("an empty invocation must not consume host process arguments")
	}
	for _, tc := range []struct {
		path, want, absent string
	}{
		{"job", "retry-batch", "--driver"},
		{"job list", "--run-id", "--allow-writes"},
		{"schedule run", "JOBLOOM_TOKEN", "--queue"},
		{"schedule declare", "30 0 9 * * 1-5", "--queue"},
		{"db upgrade-sql", "--driver", "--endpoint"},
		{"ui", "--allow-writes", "--id"},
	} {
		path := strings.Fields(tc.path)
		usage := invoke(t, nil, append([]string{"help"}, path...)...)
		if usage != invoke(t, nil, append(path, "-h")...) || !strings.Contains(usage, "jobloom "+tc.path) ||
			!strings.Contains(usage, tc.want) || strings.Contains(usage, tc.absent) {
			t.Fatalf("incorrect help for %s", tc.path)
		}
		raw := invoke(t, nil, append(path, "--help", "--json")...)
		var result map[string]string
		check(t, json.Unmarshal([]byte(raw), &result))
		if len(result) != 1 || result["usage"] != usage {
			t.Fatalf("incorrect JSON help for %s", tc.path)
		}
	}
	invoke(t, nil, "job", "list", "--dsn=SECRET_SENTINEL", "--help", "--json")
	ver := invoke(t, nil, "version", "--json")
	if ver != invoke(t, nil, "--json", "-v") || ver != invoke(t, nil, "--version", "--json") {
		t.Fatal("version aliases disagree")
	}
}

func TestCobraRejectsUnsafeArgumentsBeforeDispatch(t *testing.T) {
	var requests atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		requests.Add(1)
	}))
	defer srv.Close()
	vars := map[string]string{"JOBLOOM_TOKEN": "SECRET_SENTINEL"}
	target := "--endpoint=" + srv.URL
	cases := [][]string{
		{"help", "job", "SECRET_SENTINEL"}, {"SECRET_SENTINEL", "--help"},
		{"job", "SECRET_SENTINEL", "--help"}, {"__complete", "job", "SECRET_SENTINEL"},
		{"__completeNoDesc", "SECRET_SENTINEL"}, {"completion", "bash"},
		{"job", "list", "--status=SECRET_SENTINEL"}, {"job", "list", "--SECRET_SENTINEL"},
		{"job", "list", "--queue="}, {"job", "list", "--limit=01"}, {"version", "--dsn=SECRET_SENTINEL"},
		{"--version", "-v"}, {"-vh"}, {"--help", "-h"}, {"--json", "version", "--json"},
		{"--json=false", "version"}, {"ui", "--allow-writes=true"}, {"ui", "--allow-writes", "--allow-writes"},
		{"ui", "--endpoints=x", "--dsn=SECRET_SENTINEL"}, {"db", "upgrade", "--driver=sqlite"},
		{"job", "cancel", target, "--id=a", "--id", "b"}, {"job", "cancel", target, "--id=a", "b"},
		{"job", "cancel", target, "--id", "--help"}, {"job", "cancel", target, "--id", "-h"},
		{"job", "cancel", target, "--", "a"}, {"job", "cancel", target, "a", "--allow-writes"},
		{"job", "cancel", target, "a", "--schema=x"}, {"job", "cancel", target, "a", "--prefix=x"},
		{"job", "cancel", target, "a", "--dsn=SECRET_SENTINEL"}, {"job", "cancel", target, "a", "--endpoint", srv.URL},
	}
	oversize := []string{"job", "retry-batch", target}
	for i := range 101 {
		oversize = append(oversize, fmt.Sprint(i))
	}
	for i, args := range append(cases, oversize) {
		for _, machine := range []bool{false, true} {
			argv := slices.Clone(args)
			if machine {
				argv = append(argv, "--json")
			}
			var out, stderr bytes.Buffer
			exit := Run(t.Context(), argv, env(vars), &out, &stderr)
			want := jl.ErrInvalidArgument.Error()
			if slices.Contains(argv, "--json") {
				raw, err := json.Marshal(jl.ErrInvalidArgument)
				check(t, err)
				want = string(raw)
			}
			if exit != 2 || out.Len() != 0 || stderr.String() != want+"\n" {
				t.Errorf("case %d (json=%t): expected one safe error and exit 2, got exit %d", i, machine, exit)
			}
		}
	}
	if requests.Load() != 0 {
		t.Fatal("invalid invocation sent a request")
	}
}

func TestCobraInterspersedOptions(t *testing.T) {
	loom := jl.New()
	entry, err := loom.Enqueue(t.Context(), "collect", 1)
	check(t, err)
	srv := httptest.NewServer(loom.HTTPHandler(jl.WithOpsWrites(),
		jl.WithOpsAuthorizer(func(*http.Request, jl.Permission) error { return nil })))
	defer srv.Close()
	vars := map[string]string{"JOBLOOM_TOKEN": "SECRET_SENTINEL"}
	raw := invoke(t, vars, "--endpoint", srv.URL, "job", "--json", "--id="+entry.Job.ID, "cancel")
	var result struct{ Status jl.JobStatus }
	check(t, json.Unmarshal([]byte(raw), &result))
	if result.Status != jl.JobStatusCancelled {
		t.Fatal("reordered flags did not reach the selected operation")
	}
	argv := []string{"--allow-writes", "ui", "--dsn=file:unused", "--json"}
	original := slices.Clone(argv)
	var out, stderr bytes.Buffer
	exit := Run(t.Context(), argv, env(nil), &out, &stderr)
	var problem jl.CodedError
	check(t, json.Unmarshal(stderr.Bytes(), &problem))
	if exit != 1 || problem.Code != jl.ErrForbidden.Code || out.Len() != 0 || !slices.Equal(argv, original) {
		t.Fatal("explicit writes on direct storage must still fail without changing host arguments")
	}
}

func TestCobraIndependentInvocations(t *testing.T) {
	for i := range 8 {
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			t.Parallel()
			prefix := fmt.Sprintf("ns%d_", i)
			args := []string{"db", "upgrade-sql", "--driver=sqlite", "--prefix", prefix}
			if i%2 == 0 {
				args = append(args, "--json")
			}
			raw := invoke(t, nil, args...)
			if json.Valid([]byte(raw)) != (i%2 == 0) || !strings.Contains(raw, prefix+"jobs") {
				t.Error("output mode or namespace leaked across invocations")
			}
		})
	}
}
