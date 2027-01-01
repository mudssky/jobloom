// Command jobloom exposes the portable v1 operations and migration CLI.
package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"

	"github.com/mudssky/jobloom/go/internal/cli"
	rdb "github.com/redis/go-redis/v9"
)

// The standalone process owns stderr. Suppress driver diagnostics here
// (never in the SDK), so --json errors are exactly one safe JSON record.
type driverLog struct{}

func (driverLog) Printf(context.Context, string, ...any) {}

func main() {
	rdb.SetLogger(driverLog{})
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := cli.RunWithInput(ctx, os.Args[1:], os.Getenv, os.Stdin, os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}
