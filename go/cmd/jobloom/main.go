package main

import (
	"encoding/json"
	"fmt"
	"os"
)

const version = "0.1.0-dev"

func main() {
	if len(os.Args) < 2 {
		printUsage()
		os.Exit(0)
	}
	switch os.Args[1] {
	case "version", "--version", "-v":
		_ = json.NewEncoder(os.Stdout).Encode(map[string]string{
			"name":         "jobloom",
			"version":      version,
			"spec_version": "v1",
		})
	case "help", "--help", "-h":
		printUsage()
	case "ui", "schedule", "run", "job", "db":
		fmt.Fprintf(os.Stderr, "jobloom %s: command scaffold ready — see docs/codex-handoff.md (Milestone M2/M3)\n", os.Args[1])
		os.Exit(2)
	default:
		fmt.Fprintf(os.Stderr, "unknown subcommand %q\n", os.Args[1])
		printUsage()
		os.Exit(2)
	}
}

func printUsage() {
	fmt.Println(`jobloom — polyglot job queue, batch runs, cron scheduler & federated ops CLI (Spec v1)

Usage:
  jobloom version
  jobloom ui        [--dsn <sqlite|postgres|redis>] [--endpoints <url1,url2>] [--addr :8787]
  jobloom schedule  <list|run|pause|resume|runs> [--endpoint <url>] [--json]
  jobloom run       <list|pause|resume|cancel|rerun-failed|clone> [--endpoint <url>] [--json]
  jobloom job       <list|retry|cancel> [--endpoint <url>] [--json]
  jobloom db        <upgrade|upgrade-sql> --dsn <dsn> [--schema <name>] [--prefix <prefix>]`)
}
