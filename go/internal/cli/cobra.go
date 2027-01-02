package cli

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"

	jl "github.com/mudssky/jobloom/go"
	"github.com/mudssky/jobloom/go/internal/opswire"
)

// Cobra mutates its command and flag sets on execution. Construct a fresh
// tree for every invocation; no options, credentials or writers are global.
func (a application) run(ctx context.Context, argv []string) error {
	args, err := strictArgs(argv)
	if err != nil {
		return err
	}
	root := a.rootCommand()
	root.SetArgs(args)
	// Cobra's --help hook cannot return an error. Preserve a writer failure
	// and reject unknown command paths rather than echoing a help topic.
	var helpErr error
	root.SetHelpFunc(func(cmd *cobra.Command, _ []string) {
		if cmd.HasSubCommands() && cmd.Flags().NArg() != 0 {
			helpErr = jl.ErrInvalidArgument
			return
		}
		helpErr = a.help(cmd)
	})
	if err := root.ExecuteContext(ctx); err != nil {
		var public *jl.CodedError
		if errors.As(err, &public) {
			return public
		}
		// Cobra and pflag errors can interpolate user arguments and DSNs.
		// RunE has already mapped business and I/O failures to public codes.
		return jl.ErrInvalidArgument
	}
	return helpErr
}

// Keep the original switch syntax. Unlike pflag, the CLI does not allow
// --flag=false or treating a following --option as a missing string value.
func strictArgs(argv []string) ([]string, error) {
	// A nil slice tells Cobra to use the host process's os.Args.
	args := append([]string{}, argv...)
	for i, arg := range argv {
		name, _, inline := strings.Cut(arg, "=")
		switch name {
		case "--":
			return nil, jl.ErrInvalidArgument
		case "--json", "--allow-writes", "--help", "-h", "--version", "-v":
			if inline {
				return nil, jl.ErrInvalidArgument
			}
			if name == "--allow-writes" {
				// Preserve the switch before "ui" without making it global:
				// Cobra otherwise consumes the subcommand as a flag value.
				args[i] += "=true"
			}
		default:
			if strings.HasPrefix(name, "--") && !inline && i+1 < len(argv) && strings.HasPrefix(argv[i+1], "-") {
				// Use --id=-value to pass a literal flag-like string.
				return nil, jl.ErrInvalidArgument
			}
			if strings.HasPrefix(name, "-") && !strings.HasPrefix(name, "--") && len(name) > 1 {
				// Do not accept shorthand clusters such as -vh.
				return nil, jl.ErrInvalidArgument
			}
		}
	}
	return args, nil
}

// Preserve pflag's native types and help while forbidding last-one-wins
// parsing: a second destination or write switch is always ambiguous.
type singleValue struct {
	pflag.Value
	seen bool
}

func (v *singleValue) Set(value string) error {
	if v.seen || value == "" || !utf8.ValidString(value) || strings.IndexFunc(value, unicode.IsControl) >= 0 {
		return jl.ErrInvalidArgument
	}
	v.seen = true
	return v.Value.Set(value)
}

func singleUse(flags *pflag.FlagSet) {
	flags.VisitAll(func(f *pflag.Flag) {
		f.Value = &singleValue{Value: f.Value}
	})
}

func (a application) rootCommand() *cobra.Command {
	root := &cobra.Command{
		Use:   "jobloom",
		Short: "Manage JobLoom queues, batches and schedules",
		Long: "Manage JobLoom queues, batches and schedules.\n\n" +
			"Use --endpoint with a mounted service and JOBLOOM_TOKEN for remote operations.\n" +
			"Direct views use --dsn or JOBLOOM_DSN and are read-only. Keep credentials in the environment.",
		Example:            "  jobloom job list --status dead --limit 20 --json\n  jobloom help schedule run",
		SilenceUsage:       true,
		SilenceErrors:      true,
		DisableSuggestions: true,
		CompletionOptions:  cobra.CompletionOptions{DisableDefaultCmd: true},
		Args:               cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if cmd.Flags().Changed("version") {
				return a.dispatch(cmd.Context(), command{name: "version"})
			}
			return a.help(cmd)
		},
		PersistentPreRunE: func(cmd *cobra.Command, _ []string) error {
			// Cobra also installs hidden shell-completion protocol commands.
			// They are not part of our public single-record output contract.
			if cmd.Hidden {
				return jl.ErrInvalidArgument
			}
			return nil
		},
	}
	// Only the application's result and error encoders own the process I/O.
	root.SetOut(io.Discard)
	root.SetErr(io.Discard)
	root.SetFlagErrorFunc(func(*cobra.Command, error) error { return jl.ErrInvalidArgument })
	root.PersistentFlags().Bool("json", false, "Write one JSON result or a safe JSON error")
	root.PersistentFlags().BoolP("help", "h", false, "Show help for this command")
	root.Flags().BoolP("version", "v", false, "Show version and specification information")
	singleUse(root.PersistentFlags())
	singleUse(root.Flags())

	root.SetHelpCommand(&cobra.Command{
		Use:   "help [command ...]",
		Short: "Show help for a command or group",
		RunE: func(cmd *cobra.Command, args []string) error {
			target, rest, err := cmd.Root().Find(args)
			if err != nil || len(rest) != 0 || target.Hidden {
				return jl.ErrInvalidArgument
			}
			return a.help(target)
		},
	})

	groups := map[string]*cobra.Command{}
	for name, description := range map[string]string{
		"job":      "Inspect jobs, cancel work or replay dead jobs",
		"run":      "Inspect and control batch runs",
		"schedule": "Inspect and control scheduled work",
		"queue":    "Inspect queue depth and control new starts",
		"worker":   "Inspect registered workers",
		"db":       "Initialize or verify SQL storage",
	} {
		// A bare group is incomplete; use --help to inspect its operations.
		cmd := &cobra.Command{Use: name, Short: description, Args: cobra.NoArgs,
			RunE: func(*cobra.Command, []string) error { return jl.ErrInvalidArgument }}
		groups[name] = cmd
		root.AddCommand(cmd)
	}
	for name, r := range routes {
		parent := root
		if group, _, ok := strings.Cut(name, " "); ok {
			parent = groups[group]
		}
		parent.AddCommand(a.leaf(name, r))
	}
	root.AddCommand(a.leaf("version", route{short: "Show version and specification information"}))
	root.AddCommand(a.leaf("ui", route{short: "Serve the loopback Ops viewer using direct storage or fixed service mounts"}))
	groups["db"].AddCommand(
		a.leaf("db upgrade", route{short: "Initialize or verify one SQL namespace"}),
		a.leaf("db upgrade-sql", route{short: "Print initialization or upgrade SQL without connecting"}),
	)
	return root
}

func (a application) help(cmd *cobra.Command) error {
	cmd.InitDefaultHelpFlag()
	description := cmd.Long
	if description == "" {
		description = cmd.Short
	}
	if err := a.result(map[string]string{"usage": description + "\n\n" + cmd.UsageString()}); err != nil {
		return jl.ErrInternal
	}
	return nil
}

func (a application) dispatch(ctx context.Context, c command) error {
	var err error
	if c.name == "ui" {
		err = a.ui(ctx, c)
	} else {
		timeout := 30 * time.Second
		if c.name == "job replay" {
			timeout = 2 * time.Minute
		}
		op, stop := context.WithTimeout(ctx, timeout)
		defer stop()
		err = a.execute(op, c)
	}
	if err != nil {
		return safeError(err)
	}
	return nil
}

func (a application) leaf(name string, r route) *cobra.Command {
	_, use, grouped := strings.Cut(name, " ")
	if !grouped {
		use = name
	}
	single := strings.Contains(r.path, "{id}")
	validate := cobra.NoArgs
	switch {
	case single:
		use += " ID"
		validate = cobra.ExactArgs(1)
	case name == "job retry-batch":
		use += " ID [ID ...]"
		validate = cobra.RangeArgs(1, 100)
	}
	cmd := &cobra.Command{Use: use, Short: r.short}
	if r.method == http.MethodPost {
		cmd.Long = r.short + ".\n\nWrites require --endpoint, JOBLOOM_TOKEN and upstream authorization. Direct storage is read-only."
	}
	if name == "schedule declare" {
		cmd.Long += "\n\nUse interval_seconds or numeric cron_expr (5 fields, or 6 with seconds first)." +
			"\nExamples: */5 * * * * (every 5 minutes), 30 0 9 * * 1-5 (weekdays at 09:00:30)." +
			"\nUse */N or A-B/N for steps; use * for unrestricted days. Sunday is 0."
	}
	if name != "version" {
		registerOptions(cmd, name, r, single)
	}
	c := command{name: name, flags: make(map[string]string)}
	cmd.Args = func(cmd *cobra.Command, args []string) error {
		cmd.Flags().Visit(func(f *pflag.Flag) { c.flags[f.Name] = f.Value.String() })
		if id := c.flags["id"]; single && id != "" {
			args = append(args, id)
		}
		if err := validate(cmd, args); err != nil {
			return err
		}
		seen := make(map[string]bool, len(args))
		for _, id := range args {
			if !opswire.ValidID(id) || seen[id] {
				return jl.ErrInvalidArgument
			}
			seen[id] = true
		}
		c.args = args
		return c.validateFilters()
	}
	cmd.RunE = func(cmd *cobra.Command, _ []string) error { return a.dispatch(cmd.Context(), c) }
	return cmd
}

func registerOptions(cmd *cobra.Command, name string, r route, single bool) {
	flags := cmd.Flags()
	flags.String("dsn", "", "Database source (prefer JOBLOOM_DSN)")
	flags.String("prefix", "", "SQL table prefix or Redis namespace")
	flags.String("schema", "", "PostgreSQL schema")
	remote := "endpoint"
	switch name {
	case "db upgrade":
		remote = ""
	case "db upgrade-sql":
		remote = ""
		flags.String("driver", "", "SQL dialect: sqlite or postgres")
		flags.String("from", "", "Installed SQL revision, e.g. 0002 (omit for an empty namespace)")
		cmd.MarkFlagsMutuallyExclusive("driver", "dsn")
	case "ui":
		remote = "endpoints"
		cmd.Long = cmd.Short + ".\n\nUse --dsn for a read-only view, or --endpoints for federation. " +
			"Federated writes require --allow-writes, credentials and scopes on both sides."
		flags.String("endpoints", "", "Fixed upstream list: name=URL[,name=URL...]")
		flags.String("addr", "", "Literal loopback listener (default 127.0.0.1:8787)")
		flags.Bool("allow-writes", false, "Permit explicitly authorized federated mutations")
	default:
		flags.String("endpoint", "", "Mounted Ops base URL (JOBLOOM_TOKEN)")
		if single {
			flags.String("id", "", "Resource ID instead of a positional argument")
		}
		for _, key := range strings.Fields(r.filters) {
			help := filterHelp[key]
			if name == "job dead" && key == "limit" {
				help = "Page size: 1–100 (default 50)"
			}
			flags.String(key, "", help)
		}
	}
	if remote != "" {
		for _, local := range []string{"dsn", "schema", "prefix"} {
			cmd.MarkFlagsMutuallyExclusive(remote, local)
		}
	}
	singleUse(flags)
}

var filterHelp = map[string]string{
	"id":              "Exact Schedule ID (including a tombstone)",
	"error-code":      "Reviewed error code",
	"finished-from":   "Inclusive finished time (UTC, millisecond precision)",
	"finished-before": "Exclusive finished time (UTC, millisecond precision)",
	"limit":           "Page size: 1–200 (default 50)",
	"cursor":          "Opaque next_cursor from the same query",
	"queue":           "Exact queue name",
	"status":          "Exact lifecycle status",
	"job-type":        "Exact job type",
	"run-id":          "Parent Run ID",
}

func (c command) validateFilters() error {
	if id := c.flags["id"]; id != "" && !opswire.ValidID(id) {
		return jl.ErrInvalidArgument
	}
	if (c.name == "queue pause" || c.name == "queue resume") && !opswire.ValidText(c.flags["queue"]) {
		return jl.ErrInvalidArgument
	}
	if raw := c.flags["limit"]; raw != "" {
		n, ok := opswire.ParseLimit(raw)
		if !ok || c.name == "job dead" && n > 100 {
			return jl.ErrInvalidArgument
		}
	}
	if status := c.flags["status"]; status != "" {
		if c.name == "job list" && !jl.JobStatus(status).Valid() ||
			c.name == "run list" && !jl.RunStatus(status).Valid() ||
			c.name == "worker list" && !jl.WorkerStatus(status).Valid() {
			return jl.ErrInvalidArgument
		}
	}
	return nil
}
