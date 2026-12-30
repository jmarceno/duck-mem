package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/jmarceno/duck-mem/internal/ingest"
	"github.com/jmarceno/duck-mem/internal/store"
)

// Excluding a harness must stop new collection, keep what is stored, and
// survive alongside the recorded database location.
func TestExcludedHarnessIsNotCollectedAndKeepsItsHistory(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("XDG_CONFIG_HOME", filepath.Join(home, "config"))
	dbPath := filepath.Join(home, "memory.duckdb")
	if err := writeConfiguredDB(dbPath); err != nil {
		t.Fatal(err)
	}
	write := func(path, body string) {
		t.Helper()
		path = filepath.Join(home, path)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	claude := func(id string) {
		write(".claude/projects/p/"+id+".jsonl",
			`{"type":"user","sessionId":"`+id+`","cwd":"/p","timestamp":"2026-12-01T10:00:00Z","message":{"role":"user","content":"hello"}}`+"\n")
	}
	db, err := store.Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	sync := func(roots []string, want int) {
		t.Helper()
		if _, err := performCycle(db, dbPath, roots); err != nil {
			t.Fatal(err)
		}
		if got, _, err := db.Count(); err != nil || got != want {
			t.Fatalf("stored sessions = %d (%v); want %d", got, err, want)
		}
	}
	roots := ingest.DefaultRoots(home)

	claude("before")
	sync(roots, 1)

	if err := filterHarnesses([]string{"claude"}, nil); err != nil {
		t.Fatal(err)
	}
	claude("while-excluded")
	write(".cursor/plans/a.plan.md", "# A plan\n")
	sync(roots, 2)
	sync([]string{home}, 2) // a broader root must not bring it back

	if err := filterHarnesses(nil, []string{"claude"}); err != nil {
		t.Fatal(err)
	}
	sync(roots, 3)
	if got := configuredDB(); got != dbPath {
		t.Fatalf("filtering changed the database location to %q", got)
	}
}
