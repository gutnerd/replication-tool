package config

import (
	"encoding/json"
	"os"
	"path/filepath"
)

type App struct {
	Environments []Environment `json:"environments"`
}

type Environment struct {
	Name       string `json:"name"`
	Primary    string `json:"primary"`
	Subscriber string `json:"subscriber"`
}

// EnvByName returns the environment with the given name.
func (a *App) EnvByName(name string) (Environment, bool) {
	for _, e := range a.Environments {
		if e.Name == name {
			return e, true
		}
	}
	return Environment{}, false
}

func LoadPath(path string) (*App, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var c App
	if err := json.Unmarshal(b, &c); err != nil {
		return nil, err
	}
	return &c, nil
}

// ResolvePath returns config path: arg > env REPLICATION_DEBUGGER_CONFIG > replication-debugger.json > replication-debugger.docker.json
func ResolvePath(arg string) (string, error) {
	if arg != "" {
		return arg, nil
	}
	if e := os.Getenv("REPLICATION_DEBUGGER_CONFIG"); e != "" {
		return e, nil
	}
	if st, err := os.Stat("replication-debugger.json"); err == nil && !st.IsDir() {
		abs, _ := filepath.Abs("replication-debugger.json")
		return abs, nil
	}
	if st, err := os.Stat("replication-debugger.docker.json"); err == nil && !st.IsDir() {
		abs, _ := filepath.Abs("replication-debugger.docker.json")
		return abs, nil
	}
	wd, _ := os.Getwd()
	return filepath.Join(wd, "replication-debugger.json"), nil
}
