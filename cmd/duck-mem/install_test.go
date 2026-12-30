package main

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestUninstallPromptKeepsDataUnlessExplicitlyConfirmed(t *testing.T) {
	for _, tc := range []struct {
		answer string
		purge  bool
		fails  bool
	}{
		{"\n", false, false},
		{"no\n", false, false},
		{"yes\n", true, false},
		{"maybe\n", false, true},
	} {
		var prompt bytes.Buffer
		purge, err := askPurge(strings.NewReader(tc.answer), &prompt)
		if purge != tc.purge || (err != nil) != tc.fails || !strings.Contains(prompt.String(), "database") {
			t.Fatalf("answer %q: purge=%v err=%v prompt=%q", tc.answer, purge, err, prompt.String())
		}
	}
}

// Purging must reach a relocated database, and must not claim success when
// the config that names it cannot be read.
func TestUninstallPurgesRelocatedDatabase(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("--uninstall refuses to run as root")
	}
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("XDG_CONFIG_HOME", filepath.Join(home, "config"))
	// A stand-in keeps the test away from the real user services.
	bin := filepath.Join(home, "bin")
	if err := os.Mkdir(bin, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(bin, "systemctl"), []byte("#!/bin/sh\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin)
	database := filepath.Join(home, "elsewhere.duckdb")
	if err := os.WriteFile(database, []byte("data"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := writeConfiguredDB(database); err != nil {
		t.Fatal(err)
	}
	recorded, err := os.ReadFile(configPath())
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(configPath(), []byte("{"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := uninstallUser([]string{"--purge-data"}); err == nil {
		t.Fatal("purge reported success without knowing where the database is")
	}
	if err := os.WriteFile(configPath(), recorded, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := uninstallUser([]string{"--purge-data"}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(database); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("relocated database survived the purge: %v", err)
	}
}

func TestCompletedSyncIsReadableByTray(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	want := syncStatus{CompletedAt: time.Date(2026, 9, 27, 17, 45, 0, 0, time.UTC), Files: 12, Skipped: 1, Sessions: 40, HasSessions: true}
	if err := writeSyncStatus(defaultDB(), want); err != nil {
		t.Fatal(err)
	}
	got, err := readSyncStatus()
	if err != nil || got != want {
		t.Fatalf("last sync = %+v, err=%v; want %+v", got, err, want)
	}
}
