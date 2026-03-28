package main

import (
	"fmt"
	"os"

	"replication-debugger/internal/config"
	"replication-debugger/internal/ui"

	tea "github.com/charmbracelet/bubbletea"
)

func main() {
	path, err := config.ResolvePath(firstArg())
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	cfg, err := config.LoadPath(path)
	if err != nil {
		fmt.Fprintf(os.Stderr, "config: %v\n", err)
		fmt.Fprintf(os.Stderr, "Copy replication-debugger.example.json to replication-debugger.json or set REPLICATION_DEBUGGER_CONFIG.\n")
		os.Exit(1)
	}
	if len(cfg.Environments) == 0 {
		fmt.Fprintln(os.Stderr, "config: no environments")
		os.Exit(1)
	}

	m := ui.New(cfg)
	p := tea.NewProgram(m, tea.WithAltScreen())
	if _, err := p.Run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func firstArg() string {
	if len(os.Args) > 1 {
		return os.Args[1]
	}
	return ""
}
