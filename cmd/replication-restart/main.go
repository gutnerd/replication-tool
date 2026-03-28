package main

import (
	"context"
	"fmt"
	"os"
	"strings"
	"time"

	"replication-debugger/internal/config"
	"replication-debugger/internal/db"
)

func main() {
	configPath, envName, subname, err := parseArgs(os.Args[1:])
	if err != nil {
		fmt.Fprintln(os.Stderr, err.Error())
		usage()
		os.Exit(2)
	}

	path, err := config.ResolvePath(configPath)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	cfg, err := config.LoadPath(path)
	if err != nil {
		fmt.Fprintf(os.Stderr, "config: %v\n", err)
		os.Exit(1)
	}
	env, ok := cfg.EnvByName(envName)
	if !ok {
		fmt.Fprintf(os.Stderr, "unknown environment %q\n", envName)
		os.Exit(1)
	}
	if strings.TrimSpace(subname) == "" {
		fmt.Fprintln(os.Stderr, "subscription name is required")
		usage()
		os.Exit(2)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	if err := db.RestartSubscription(ctx, env.Subscriber, subname); err != nil {
		fmt.Fprintf(os.Stderr, "restart: %v\n", err)
		os.Exit(1)
	}
	fmt.Printf("restarted subscription %q on environment %q\n", subname, envName)
}

func parseArgs(args []string) (configPath, envName, subname string, err error) {
	switch len(args) {
	case 2:
		return "", args[0], args[1], nil
	case 3:
		return args[0], args[1], args[2], nil
	default:
		return "", "", "", fmt.Errorf("expected 2 or 3 arguments, got %d", len(args))
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, "usage:")
	fmt.Fprintln(os.Stderr, "  replication-restart <environment> <subscription>")
	fmt.Fprintln(os.Stderr, "  replication-restart <config.json> <environment> <subscription>")
	fmt.Fprintln(os.Stderr, "")
	fmt.Fprintln(os.Stderr, "Runs ALTER SUBSCRIPTION … DISABLE / ENABLE on the subscriber (same config as the TUI).")
}
