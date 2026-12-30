package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
)

// config holds the settings that survive restarts: what every command and
// the installed services must agree on without a flag.
type config struct {
	Database string `json:"database,omitempty"`
	// ExcludedHarnesses are no longer collected. Listing the exclusions
	// rather than the selection keeps new harnesses collected by default.
	ExcludedHarnesses []string `json:"excluded_harnesses,omitempty"`
}

// configMu serializes updates: the tray handles menu clicks concurrently.
var configMu sync.Mutex

func configDir() string {
	if dir := os.Getenv("XDG_CONFIG_HOME"); dir != "" {
		return filepath.Join(dir, "duck-mem")
	}
	home, _ := os.UserHomeDir()
	return filepath.Join(home, ".config", "duck-mem")
}

func configPath() string { return filepath.Join(configDir(), "config.json") }

// readConfig returns the recorded settings; a missing file is an empty config.
func readConfig() (config, error) {
	var c config
	data, err := os.ReadFile(configPath())
	if os.IsNotExist(err) {
		return c, nil
	}
	if err != nil {
		return c, err
	}
	if err := json.Unmarshal(data, &c); err != nil {
		return config{}, fmt.Errorf("corrupt %s: %w", configPath(), err)
	}
	return c, nil
}

// configuredDB returns the database location recorded by relocate, or ""
// when none was recorded. A corrupt file warns instead of silently falling
// back: reading a different database than the user filled would look like
// lost data.
func configuredDB() string {
	c, err := readConfig()
	if err != nil {
		fmt.Fprintf(os.Stderr, "ignoring the recorded database location: %v\n", err)
	}
	return c.Database
}

// writeConfiguredDB records the database location.
func writeConfiguredDB(path string) error {
	return updateConfig(func(c *config) { c.Database = path })
}

// updateConfig changes the recorded settings and keeps the others. It writes
// atomically, so a crash mid-write cannot leave a truncated config behind,
// and refuses to replace a file it cannot read.
func updateConfig(change func(*config)) error {
	configMu.Lock()
	defer configMu.Unlock()
	c, err := readConfig()
	if err != nil {
		return err
	}
	change(&c)
	if err := os.MkdirAll(configDir(), 0o755); err != nil {
		return err
	}
	data, err := json.Marshal(c)
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(configDir(), ".config-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if err := f.Chmod(0o600); err != nil {
		f.Close()
		return err
	}
	if _, err := f.Write(append(data, '\n')); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(f.Name(), configPath())
}
