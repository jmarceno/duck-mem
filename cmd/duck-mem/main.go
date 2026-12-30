// Command duck-mem ingests agent session logs into DuckDB (iteration 1:
// everything minus tool calls) and searches them (iteration 2 CLI).
package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/jmarceno/duck-mem/internal/ingest"
	"github.com/jmarceno/duck-mem/internal/owner"
	"github.com/jmarceno/duck-mem/internal/store"
)

// parserVersion 2 records failed and aborted turns as notes. Version 3
// enforces the privacy tags (private, noingest, noduck), so every stored
// session is re-parsed once and any opened with a tag is purged. Version 4
// extracts each session's model, effort and source dates, so every session
// is re-parsed once to backfill them; unchanged sessions keep their dates.
const parserVersion = 4
const openCodeParserVersion = 3
const zCodeParserVersion = 3

// snapshotIngest is one live-SQLite reader. readSince takes a watermark in
// Unix milliseconds and returns only sessions updated after it, so a
// changed store does not re-parse its whole history; a zero watermark reads
// everything.
type snapshotIngest struct {
	read      func(string) ([]ingest.Snapshot, error)
	readSince func(string, int64) ([]ingest.Snapshot, error)
	version   int
}

// snapshotIngestor picks the live-SQLite reader and its parser version.
func snapshotIngestor(kind ingest.Kind) (snapshotIngest, bool) {
	switch kind {
	case ingest.KindOpenCode:
		return snapshotIngest{ingest.IngestOpenCode, ingest.IngestOpenCodeSince, openCodeParserVersion}, true
	case ingest.KindZCode:
		return snapshotIngest{ingest.IngestZCode, ingest.IngestZCodeSince, zCodeParserVersion}, true
	}
	return snapshotIngest{}, false
}

// isSnapshotStore reports whether the kind is a live SQLite store read whole
// per cycle instead of per-file.
func isSnapshotStore(kind ingest.Kind) bool {
	_, ok := snapshotIngestor(kind)
	return ok
}

// defaultDB is the database every command and service uses: the location
// recorded by relocate when there is one, the stock path otherwise.
func defaultDB() string {
	if custom := configuredDB(); custom != "" {
		return custom
	}
	home, _ := os.UserHomeDir()
	return filepath.Join(home, ".local", "share", "duck-mem", "memory.duckdb")
}

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	switch os.Args[1] {
	case "--install":
		if err := installUser(os.Args[2:]); err != nil {
			fatal(err)
		}
	case "--uninstall":
		if err := uninstallUser(os.Args[2:]); err != nil {
			fatal(err)
		}
	case "tray":
		if err := runTray(); err != nil {
			fatal(err)
		}
	case "ingest":
		ingestCmd(os.Args[2:])
	case "query":
		queryCmd(os.Args[2:])
	case "show":
		showCmd(os.Args[2:])
	case "index":
		indexCmd(os.Args[2:])
	case "related":
		relatedCmd(os.Args[2:])
	case "daemon":
		daemonCmd(os.Args[2:])
	case "repack":
		repackCmd(os.Args[2:])
	case "relocate":
		relocateCmd(os.Args[2:])
	case "rename":
		renameCmd(os.Args[2:])
	case "projects":
		projectsCmd(os.Args[2:])
	case "filter":
		filterCmd(os.Args[2:])
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n", os.Args[1])
		usage()
		os.Exit(2)
	}
}

func usage() {
	fmt.Fprintf(os.Stderr, `usage:
  duck-mem --install [--exclude LIST]   install CLI, daemon, and tray for this user;
                                         --exclude leaves harnesses out from the first sync
  duck-mem --uninstall [--keep-data|--purge-data]
  duck-mem ingest [--db PATH] [ROOT...]   ingest session logs (default roots when omitted)
  duck-mem query [--db PATH] [--project P] [--source S] [--limit N] [--hits N] <text...>
                                        best-matching sessions, each with its matching messages
  duck-mem show [--db PATH] [--context N] [--from A] [--to B] [--full] [--system] <session>[#seq]
                                        read a session's messages around a hit
  duck-mem index [--db PATH] [--min-df N] [--full] rebuild the topic graph
  duck-mem related [--db PATH] [--project P] [--depth 1|2] [--limit N] <term>
  duck-mem daemon [--db PATH] [--interval 5m] [ROOT...]
  duck-mem repack [--db PATH] [--out PATH]
                                         rebuild the database file and reclaim unused
                                         space; without --out it swaps in place
  duck-mem relocate [--db PATH] <new-path>
                                         copy the database to a new location, verify the
                                         copy with a smoke run, then optionally move the
                                         old file to the trash; with no database yet it
                                         only records the location every command then uses
  duck-mem rename [--db PATH] <current-name> <new-name>
                                         rename a project: replace its exact name in all stored
                                         data and refresh the indexes; the new name must be unused
  duck-mem projects [--db PATH]          list stored projects, their session counts, aliases
                                         and captured git identity
  duck-mem filter [--exclude LIST] [--include LIST]
                                         choose which harnesses are collected (all by default);
                                         LIST is comma-separated names or "all", stored history
                                         is kept, and without flags it prints the selection
`)
}

// splitArgs lets flags appear before or after positionals (Go's flag
// package stops parsing at the first positional argument). The map marks
// which known flags take a value (false = boolean switch); everything
// else is positional query/root text.
func splitArgs(args []string, takesValue map[string]bool) (flags, positional []string) {
	for i := 0; i < len(args); i++ {
		a := args[i]
		name := a
		if j := strings.IndexByte(a, '='); j >= 0 {
			name = a[:j]
		}
		takes, known := takesValue[name]
		if !known {
			positional = append(positional, a)
			continue
		}
		if !takes || strings.Contains(a, "=") {
			flags = append(flags, a)
			continue
		}
		if i+1 < len(args) {
			flags = append(flags, a, args[i+1])
			i++
		} else {
			positional = append(positional, a)
		}
	}
	return flags, positional
}

func ingestCmd(args []string) {
	fs := flag.NewFlagSet("ingest", flag.ExitOnError)
	dbPath := fs.String("db", defaultDB(), "DuckDB file")
	flagArgs, positional := splitArgs(args, map[string]bool{"--db": true})
	_ = fs.Parse(flagArgs)

	roots := append(fs.Args(), positional...)
	if len(roots) == 0 {
		home, _ := os.UserHomeDir()
		roots = ingest.DefaultRoots(home)
	}
	if err := os.MkdirAll(filepath.Dir(*dbPath), 0o755); err != nil {
		logSyncFailure("all", "Database error", err)
		fatal(err)
	}
	mem, err := openMemory(*dbPath, true)
	if err != nil {
		logSyncFailure("all", "Database error", err)
		fatal(err)
	}
	defer mem.Close()
	res, err := mem.Ingest(roots)
	if err != nil {
		logSyncFailure("all", "Database error", err)
		fatal(err)
	}
	fmt.Printf("files=%d sessions=%d messages=%d skipped=%d blocked=%d db=%s\n", res.Files, res.Sessions, res.Messages, res.Skipped, res.Blocked, *dbPath)
	fmt.Printf("index: +%d messages, +%d pairs\n", res.NewMsgs, res.NewPairs)
	if err := rotateSyncLogs(); err != nil {
		logSyncFailure("all", "Other", fmt.Errorf("log rotation: %w", err))
	}
}

func daemonCmd(args []string) {
	fs := flag.NewFlagSet("daemon", flag.ExitOnError)
	dbPath := fs.String("db", defaultDB(), "DuckDB file")
	every := fs.String("interval", "5m", "ingest cadence (Go duration: 30s, 5m, 1h)")
	flagArgs, positional := splitArgs(args, map[string]bool{"--db": true, "--interval": true})
	_ = fs.Parse(flagArgs)
	fs.Parse(positional)
	interval, err := time.ParseDuration(*every)
	if err != nil || interval <= 0 {
		fmt.Fprintln(os.Stderr, "daemon needs a positive --interval duration")
		os.Exit(2)
	}
	roots := fs.Args()
	if len(roots) == 0 {
		home, _ := os.UserHomeDir()
		roots = ingest.DefaultRoots(home)
	}
	if err := os.MkdirAll(filepath.Dir(*dbPath), 0o755); err != nil {
		logSyncFailure("all", "Database error", err)
		fatal(err)
	}
	own, err := owner.Start(*dbPath, owner.Handlers{
		Ingest: func(db *store.DB, got []string) (owner.IngestResult, error) {
			if len(got) == 0 {
				got = roots
			}
			return performCycle(db, *dbPath, got)
		},
		Index:  performIndex,
		Rename: performRename,
	})
	if err != nil {
		logSyncFailure("all", "Database error", err)
		fatal(err)
	}
	defer own.Close()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	fmt.Printf("%s daemon start db=%s interval=%s roots=%d\n",
		time.Now().UTC().Format(time.RFC3339), *dbPath, interval, len(roots))
	cycle := func(n int) {
		// A pause is reported once by the cycle that caused it; staying
		// quiet afterwards avoids one failure per interval for a database
		// that needs repair.
		if own.Paused() {
			return
		}
		val, err := own.Do(owner.KindWrite, func(_ context.Context, db *store.DB) (any, error) {
			return performCycle(db, *dbPath, roots)
		})
		if err != nil {
			logSyncFailure("all", "Database error", err)
			fmt.Printf("%s cycle=%d error: %v\n", time.Now().UTC().Format(time.RFC3339), n, err)
			return
		}
		res := val.(owner.IngestResult)
		fmt.Printf("%s cycle=%d files=%d sessions=%d messages=%d skipped=%d blocked=%d indexed=+%d pairs=+%d\n",
			time.Now().UTC().Format(time.RFC3339), n, res.Files, res.Sessions, res.Messages, res.Skipped, res.Blocked, res.NewMsgs, res.NewPairs)
	}
	cycle(0)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for n := 1; ; n++ {
		select {
		case <-ctx.Done():
			fmt.Printf("%s daemon stop after %d cycles\n", time.Now().UTC().Format(time.RFC3339), n)
			return
		case <-ticker.C:
			cycle(n)
		}
	}
}

func performCycle(db *store.DB, dbPath string, roots []string) (owner.IngestResult, error) {
	excluded, err := excludedHarnesses()
	if err != nil {
		return owner.IngestResult{}, err
	}
	added, err := db.PrepareSessionCopies()
	if err != nil {
		return owner.IngestResult{}, err
	}
	files, nSess, nMsg, nSkip, nBlocked := runCycle(db, roots, excluded, newIdentityRecorder(db))
	if err := rotateSyncLogs(); err != nil {
		logSyncFailure("all", "Other", fmt.Errorf("log rotation: %w", err))
	}
	copies := 0
	// Duplicate relationships only change when a session identity was
	// added or session content moved. A quiet cycle skips loading every
	// stored hash list just to confirm nothing changed.
	if added > 0 || nMsg > 0 {
		copies, err = db.SuppressSessionCopies()
		if err != nil {
			return owner.IngestResult{}, err
		}
		if copies > 0 {
			fmt.Printf("suppressed %d copied sessions (files remain watched)\n", copies)
		}
	}
	newMsgs, newPairs, err := db.IndexNew(2)
	if err != nil {
		return owner.IngestResult{}, err
	}
	if err := db.Checkpoint(); err != nil {
		return owner.IngestResult{}, err
	}
	if err := acknowledgeCleanCycle(nSkip); err != nil {
		logSyncFailure("all", "Other", err)
	}
	status := syncStatus{CompletedAt: time.Now(), Files: files, Skipped: nSkip, Blocked: nBlocked}
	if sessions, _, err := db.Count(); err != nil {
		logSyncFailure("all", "Other", err)
		fmt.Fprintln(os.Stderr, "session count:", err)
	} else {
		status.Sessions = sessions
		status.HasSessions = true
	}
	if err := writeSyncStatus(dbPath, status); err != nil {
		logSyncFailure("all", "Other", err)
		fmt.Fprintln(os.Stderr, "sync status:", err)
	}
	return owner.IngestResult{
		Files: files, Sessions: nSess, Messages: nMsg, Skipped: nSkip, Blocked: nBlocked,
		NewMsgs: newMsgs, NewPairs: newPairs,
	}, nil
}

func performIndex(db *store.DB, minDF int, full bool) (owner.IndexResult, error) {
	if full {
		if err := db.IndexFull(minDF); err != nil {
			return owner.IndexResult{}, err
		}
		if err := db.Checkpoint(); err != nil {
			return owner.IndexResult{}, err
		}
		return owner.IndexResult{Full: true}, nil
	}
	newMsgs, newPairs, err := db.IndexNew(minDF)
	if err != nil {
		return owner.IndexResult{}, err
	}
	if err := db.Checkpoint(); err != nil {
		return owner.IndexResult{}, err
	}
	return owner.IndexResult{NewMsgs: newMsgs, NewPairs: newPairs}, nil
}

// runCycle skips unchanged files and reads only the appended bytes of
// append-only JSONL files. Rewrites take the full reconciliation path.
// Files of excluded harnesses are not read, whichever root they came from.
// nBlocked counts sessions kept out of memory by privacy tags.
func runCycle(db *store.DB, roots, excluded []string, identities *identityRecorder) (files, nSess, nMsg, nSkip, nBlocked int) {
	// The one-time OS-timestamp backfill for sessions whose sources carry
	// no dates of their own; a no-op once its meta marker is recorded.
	if err := db.BackfillSessionMeta(ingest.FileTimes); err != nil {
		logSyncFailure("all", "Database error", fmt.Errorf("backfill session metadata: %w", err))
	}
	cursorProjects := map[string]map[string]string{}
	antigravityProjects := map[string]map[string]string{}
	entries := map[string]syncLogEntry{}
	defer func() {
		keys := make([]string, 0, len(entries))
		for key := range entries {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		for _, key := range keys {
			if err := appendSyncLog(entries[key]); err != nil {
				fmt.Fprintln(os.Stderr, "sync log:", err)
			}
		}
	}()
	roots = slices.DeleteFunc(slices.Clone(roots), func(root string) bool {
		return slices.Contains(excluded, ingest.RootHarness(root))
	})
	for _, f := range ingest.DiscoverWithErrors(roots, func(path string, err error) {
		logSyncFailure("all", "Other", fmt.Errorf("discover %s: %w", path, err))
		nSkip++
	}) {
		if slices.Contains(excluded, harnessName(ingest.Classify(f))) {
			continue
		}
		files++
		func() {
			entry := syncLogEntry{Harness: harnessName(ingest.Classify(f)), Result: "success"}
			reason := "Other"
			var failure error
			defer func() {
				if failure != nil {
					entry.Result, entry.Reason, entry.Detail = "failure", reason, failure.Error()
					entry.Path = f
				}
				key := entry.Harness + "\x00" + entry.Reason + "\x00" + entry.Detail + "\x00" + entry.Path
				previous := entries[key]
				entry.Sessions += previous.Sessions
				entry.Lines += previous.Lines
				entries[key] = entry
			}()
			if kind := ingest.Classify(f); isSnapshotStore(kind) {
				sessions, messages, blocked, err := ingestSnapshotStore(db, f, kind, identities)
				entry.Sessions, entry.Lines = sessions, messages
				nSess += sessions
				nMsg += messages
				nBlocked += blocked
				if err != nil {
					failure, reason = err, extractionReason(err)
					var dbErr *syncDatabaseError
					if errors.As(err, &dbErr) {
						reason = "Database error"
					}
					fmt.Fprintf(os.Stderr, "skip %s: %v\n", f, err)
					nSkip++
				}
				return
			}
			info, err := os.Stat(f)
			if err != nil {
				failure = err
				nSkip++
				return
			}
			var projects ingest.Projects
			kind := ingest.Classify(f)
			switch kind {
			case ingest.KindCursorTranscript:
				home := ingest.CursorHome(f)
				var ok bool
				projects.Cursor, ok = cursorProjects[home]
				if !ok {
					projects.Cursor = ingest.LoadCursorProjects(home)
					cursorProjects[home] = projects.Cursor
				}
			case ingest.KindAntigravity:
				dir := ingest.AntigravityDir(f)
				var ok bool
				projects.Antigravity, ok = antigravityProjects[dir]
				if !ok {
					projects.Antigravity = ingest.LoadAntigravityProjects(dir)
					antigravityProjects[dir] = projects.Antigravity
				}
			}
			reason = "Database error"
			checkpoint, err := db.GetCheckpoint(f)
			if err != nil {
				failure = err
				nSkip++
				return
			}
			// A harness that keeps its workspace mapping outside the transcript
			// can resolve it after the transcript was first ingested, so the
			// project is re-checked even when the file has not changed.
			var workspace string
			switch kind {
			case ingest.KindCursorTranscript:
				workspace = ingest.CursorProject(f, projects.Cursor)
			case ingest.KindAntigravity:
				workspace = ingest.AntigravityProject(f, projects.Antigravity)
			}
			projectMatches := workspace == ""
			if !projectMatches && checkpoint != nil {
				current, err := db.ResolveProject(workspace)
				if err != nil {
					failure = err
					nSkip++
					return
				}
				projectMatches = checkpoint.Project == current
			}
			if checkpoint != nil && checkpoint.ParserVersion == parserVersion && projectMatches &&
				checkpoint.Size == info.Size() && checkpoint.ModTimeNS == info.ModTime().UnixNano() {
				return
			}
			var sess store.Session
			var msgs []store.Message
			appended := false
			isCopy := false
			if checkpoint != nil {
				isCopy, err = db.IsSessionCopy(checkpoint.SessionID)
				if err != nil {
					failure = err
					nSkip++
					return
				}
			}
			// DSH sessions are compressed, so they are always re-read whole;
			// the size and mtime check above still skips unchanged ones.
			if checkpoint != nil && checkpoint.ParserVersion == parserVersion && projectMatches &&
				!isCopy && kind != ingest.KindCursorPlan && kind != ingest.KindDSH && checkpoint.EndsLine && info.Size() > checkpoint.Size {
				if oldHash, err := hashTail(f, checkpoint.Size); err == nil && oldHash == checkpoint.TailHash {
					previous, err := db.GetSession(checkpoint.SessionID)
					if err != nil {
						logSyncFailure(entry.Harness, "Database error", err)
					}
					if err == nil {
						last, err := db.LastMessage(checkpoint.SessionID)
						if err != nil {
							logSyncFailure(entry.Harness, "Database error", err)
						}
						if err == nil {
							sess, msgs, err = ingest.IngestAppended(f, checkpoint.Size, previous, last, projects)
							appended = err == nil && sess.ID == checkpoint.SessionID && sess.Project == checkpoint.Project
						}
					}
				}
			}
			reason = "Other"
			if !appended {
				sess, msgs, err = ingest.IngestFileWithProjects(f, projects)
			}
			if err == nil && sess.ID == "" {
				err = ingest.ErrUnexpectedFormat
			}
			if err != nil || sess.ID == "" {
				reason = extractionReason(err)
				failure = err
				nSkip++
				return
			}
			// A session whose first user prompt opens with a privacy tag,
			// and one already marked, never enters memory: purge rows an
			// older parser left, mark it, and checkpoint the file so no
			// later cycle re-reads it. The appended path cannot newly
			// exclude: the opening prompt lives in the already-parsed prefix.
			tag := ingest.ExclusionTag(msgs)
			if tag == "" {
				marked, err := db.IsNoIngest(sess.ID)
				if err != nil {
					failure = err
					nSkip++
					return
				}
				if marked {
					tag = "marked"
				}
			}
			if tag != "" {
				reason = "Database error"
				if err := db.PurgeSession(sess.ID); err != nil {
					failure = err
					nSkip++
					return
				}
				if err := db.MarkNoIngest(sess, tag); err != nil {
					failure = err
					nSkip++
					return
				}
				state, err := fileState(f)
				if err == nil && state.Size == info.Size() && state.ModTimeNS == info.ModTime().UnixNano() {
					state.SessionID, state.Project, state.ParserVersion = sess.ID, sess.Project, parserVersion
					if err := db.SaveCheckpoint(state); err != nil {
						failure = err
						nSkip++
					}
				}
				entry.Result, entry.Reason, entry.Detail, entry.Path = "no_ingest", tag, tag, f
				nBlocked++
				return
			}
			reason = "Database error"
			rawProject := sess.Project
			err = applyProjectAlias(db, &sess, msgs)
			if err == nil {
				err = identities.record(rawProject, sess.Project)
			}
			if err == nil {
				err = db.SyncConversation(sess, msgs, appended, loadSessionCopy)
			}
			if err != nil {
				failure = err
				nSkip++
				return
			}
			reason = "Other"
			state, err := fileState(f)
			if err != nil {
				failure = err
				nSkip++
			}
			if err == nil && state.Size == info.Size() && state.ModTimeNS == info.ModTime().UnixNano() {
				state.SessionID, state.Project, state.ParserVersion = sess.ID, sess.Project, parserVersion
				if err := db.SaveCheckpoint(state); err != nil {
					failure, reason = err, "Database error"
					nSkip++
				}
			}
			entry.Sessions, entry.Lines = 1, len(msgs)
			nSess++
			nMsg += len(msgs)
		}()
	}
	if err := identities.sweepMissing(); err != nil {
		logSyncFailure("all", "Database error", fmt.Errorf("capture project identity: %w", err))
	}
	return files, nSess, nMsg, nSkip, nBlocked
}

// applyProjectAlias files a parsed session under its renamed project.
func applyProjectAlias(db *store.DB, sess *store.Session, msgs []store.Message) error {
	name, err := db.ResolveProject(sess.Project)
	if err != nil {
		return err
	}
	sess.Project = name
	for i := range msgs {
		msgs[i].Project = name
	}
	return nil
}

// ingestSnapshotStore reads a live SQLite store (OpenCode, ZCode) when its
// database or WAL changed. After a first full read it asks the parser only
// for sessions updated past the stored watermark, so a live store no longer
// re-parses its whole history every cycle. It returns the sessions and
// messages ingested plus the sessions blocked by a privacy tag.
func ingestSnapshotStore(db *store.DB, path string, kind ingest.Kind, identities *identityRecorder) (int, int, int, error) {
	ing, _ := snapshotIngestor(kind)
	before, err := sqliteState(path)
	if err != nil {
		return 0, 0, 0, err
	}
	checkpoint, err := db.GetCheckpoint(path)
	if err != nil {
		return 0, 0, 0, &syncDatabaseError{err}
	}
	if checkpoint != nil && checkpoint.ParserVersion == ing.version &&
		checkpoint.Size == before.Size && checkpoint.ModTimeNS == before.ModTimeNS &&
		checkpoint.TailHash == before.TailHash {
		return 0, 0, 0, nil
	}
	// A parser change or a first read has no trusted watermark: read it all.
	since := int64(0)
	if checkpoint != nil && checkpoint.ParserVersion == ing.version {
		since, err = db.SnapshotWatermark(path)
		if err != nil {
			return 0, 0, 0, &syncDatabaseError{err}
		}
	}
	sessions, err := ing.readSince(path, since)
	if err != nil {
		if errors.Is(err, ingest.ErrUnexpectedFormat) {
			return 0, 0, 0, err
		}
		return 0, 0, 0, &syncDatabaseError{err}
	}
	count, completed, blocked := 0, 0, 0
	maxUpdated := int64(0)
	for _, s := range sessions {
		if !s.Session.UpdatedAt.IsZero() {
			if ms := s.Session.UpdatedAt.UnixMilli(); ms > maxUpdated {
				maxUpdated = ms
			}
		}
		tag := ingest.ExclusionTag(s.Messages)
		if tag == "" {
			marked, err := db.IsNoIngest(s.Session.ID)
			if err != nil {
				return completed, count, blocked, &syncDatabaseError{err}
			}
			if marked {
				continue
			}
		}
		if tag != "" {
			if err := db.PurgeSession(s.Session.ID); err != nil {
				return completed, count, blocked, &syncDatabaseError{err}
			}
			if err := db.MarkNoIngest(s.Session, tag); err != nil {
				return completed, count, blocked, &syncDatabaseError{err}
			}
			blocked++
			continue
		}
		rawProject := s.Session.Project
		if err := applyProjectAlias(db, &s.Session, s.Messages); err != nil {
			return completed, count, blocked, &syncDatabaseError{err}
		}
		if err := identities.record(rawProject, s.Session.Project); err != nil {
			return completed, count, blocked, &syncDatabaseError{err}
		}
		if err := db.SyncConversation(s.Session, s.Messages, false, loadSessionCopy); err != nil {
			return completed, count, blocked, &syncDatabaseError{err}
		}
		count += len(s.Messages)
		completed++
	}
	after, err := sqliteState(path)
	if err != nil {
		return completed, count, blocked, err
	}
	// Advance the watermark even when the store kept changing during the
	// read: the transaction saw a consistent snapshot, and newer sessions
	// carry a newer update time. Only the checkpoint, which describes the
	// exact file state, needs the stable-file condition.
	if maxUpdated > since {
		if err := db.SetSnapshotWatermark(path, maxUpdated); err != nil {
			return completed, count, blocked, &syncDatabaseError{err}
		}
	}
	if before.Size == after.Size && before.ModTimeNS == after.ModTimeNS && before.TailHash == after.TailHash {
		after.ParserVersion = ing.version
		if err := db.SaveCheckpoint(after); err != nil {
			return completed, count, blocked, &syncDatabaseError{err}
		}
	}
	return completed, count, blocked, nil
}

func loadSessionCopy(s store.Session) (store.Session, []store.Message, error) {
	if ing, ok := snapshotIngestor(ingest.Classify(s.Path)); ok {
		sessions, err := ing.read(s.Path)
		if err != nil {
			return s, nil, err
		}
		for _, snapshot := range sessions {
			if snapshot.Session.ID == s.ID {
				return snapshot.Session, snapshot.Messages, nil
			}
		}
		return s, nil, fmt.Errorf("session %s missing from %s", s.ID, s.Path)
	}
	return ingest.IngestFile(s.Path)
}

// SQLite may keep recent writes entirely in its WAL; checkpoint both files.
func sqliteState(path string) (store.FileCheckpoint, error) {
	main, err := fileState(path)
	if err != nil {
		return store.FileCheckpoint{}, err
	}
	wal, err := fileState(path + "-wal")
	if os.IsNotExist(err) {
		return main, nil
	}
	if err != nil {
		return store.FileCheckpoint{}, err
	}
	hash := sha256.Sum256([]byte(fmt.Sprintf("%d:%d:%s:%d:%d:%s", main.Size, main.ModTimeNS, main.TailHash, wal.Size, wal.ModTimeNS, wal.TailHash)))
	main.Size += wal.Size
	if wal.ModTimeNS > main.ModTimeNS {
		main.ModTimeNS = wal.ModTimeNS
	}
	main.TailHash = hex.EncodeToString(hash[:])
	return main, nil
}

func hashTail(path string, size int64) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	start := size - 4096
	if start < 0 {
		start = 0
	}
	buf := make([]byte, size-start)
	if len(buf) > 0 {
		if n, err := f.ReadAt(buf, start); err != nil || n != len(buf) {
			if err == nil {
				err = io.ErrUnexpectedEOF
			}
			return "", err
		}
	}
	sum := sha256.Sum256(buf)
	return hex.EncodeToString(sum[:]), nil
}

func fileState(path string) (store.FileCheckpoint, error) {
	info, err := os.Stat(path)
	if err != nil {
		return store.FileCheckpoint{}, err
	}
	hash, err := hashTail(path, info.Size())
	if err != nil {
		return store.FileCheckpoint{}, err
	}
	state := store.FileCheckpoint{Path: path, Size: info.Size(), ModTimeNS: info.ModTime().UnixNano(), TailHash: hash}
	if info.Size() > 0 {
		f, err := os.Open(path)
		if err != nil {
			return store.FileCheckpoint{}, err
		}
		defer f.Close()
		var last [1]byte
		if _, err := f.ReadAt(last[:], info.Size()-1); err != nil {
			return store.FileCheckpoint{}, err
		}
		state.EndsLine = last[0] == '\n'
	}
	return state, nil
}

func indexCmd(args []string) {
	fs := flag.NewFlagSet("index", flag.ExitOnError)
	dbPath := fs.String("db", defaultDB(), "DuckDB file")
	minDF := fs.Int("min-df", 2, "min messages a term must appear in")
	full := fs.Bool("full", false, "full rebuild: exact thresholds, heals drift (run weekly)")
	flagArgs, _ := splitArgs(args, map[string]bool{"--db": true, "--min-df": true, "--full": false})
	_ = fs.Parse(flagArgs)
	mem, err := openMemory(*dbPath, true)
	if err != nil {
		fatal(err)
	}
	defer mem.Close()
	res, err := mem.Index(*minDF, *full)
	if err != nil {
		fatal(err)
	}
	if res.Full {
		fmt.Println("topic graph rebuilt (full)")
		return
	}
	fmt.Printf("index: +%d messages, +%d pairs\n", res.NewMsgs, res.NewPairs)
}

func renameCmd(args []string) {
	fs := flag.NewFlagSet("rename", flag.ExitOnError)
	dbPath := fs.String("db", defaultDB(), "DuckDB file")
	flagArgs, positional := splitArgs(args, map[string]bool{"--db": true})
	_ = fs.Parse(flagArgs)
	names := append(fs.Args(), positional...)
	if len(names) != 2 {
		fmt.Fprintln(os.Stderr, "rename needs two arguments: <current-name> <new-name>")
		os.Exit(2)
	}
	mem, err := openMemory(*dbPath, true)
	if err != nil {
		fatal(err)
	}
	defer mem.Close()
	res, err := mem.RenameProject(names[0], names[1])
	if err != nil {
		fatal(err)
	}
	fmt.Printf("renamed %d sessions: %s -> %s\n", res.Sessions, res.Old, res.New)
}

// performRename renames a project and folds the WAL back so the change is
// durable even if the owning process keeps its connection open.
func performRename(db *store.DB, old, new string) (store.RenameResult, error) {
	res, err := db.RenameProject(old, new)
	if err != nil {
		return store.RenameResult{}, err
	}
	if err := db.Checkpoint(); err != nil {
		return store.RenameResult{}, err
	}
	return res, nil
}

func relatedCmd(args []string) {
	fs := flag.NewFlagSet("related", flag.ExitOnError)
	dbPath := fs.String("db", defaultDB(), "DuckDB file")
	projectName := fs.String("project", "", "restrict to project (name, path, alias or git identity)")
	depth := fs.Int("depth", 1, "1: direct co-mentions, 2: include neighbors-of-neighbors")
	limit := fs.Int("limit", 20, "max topics")
	known := map[string]bool{"--db": true, "--project": true, "--depth": true, "--limit": true}
	flagArgs, positional := splitArgs(args, known)
	_ = fs.Parse(flagArgs)
	fs.Parse(positional)
	if fs.NArg() == 0 {
		fmt.Fprintln(os.Stderr, "related needs a term")
		os.Exit(2)
	}
	mem, err := openMemory(*dbPath, false)
	if err != nil {
		fatal(err)
	}
	defer mem.Close()
	filter, ok := resolveProjectFlag(mem, *projectName)
	if !ok {
		return
	}
	hits, err := mem.Related(strings.Join(fs.Args(), " "), filter, *depth, *limit)
	if err != nil {
		fatal(err)
	}
	for _, h := range hits {
		rel := fmt.Sprintf("%d", h.Weight)
		if h.Kind != "" && h.Kind != "co-mention" {
			rel = fmt.Sprintf("%s: %s -> %s, %d", h.Kind, h.From, h.To, h.Weight)
		}
		if h.Via == "" {
			fmt.Printf("%s (%s)", h.Term, rel)
		} else {
			fmt.Printf("%s (%s, via %s)", h.Term, rel, h.Via)
		}
		if h.Evidence != "" {
			fmt.Printf(" [%s]", clip(h.Evidence, 240))
		}
		fmt.Println()
	}
}

// resolveProjectFlag resolves --project for a read command and prints the
// advisory lines: did-you-mean when nothing matches, ambiguity when one
// filter names several projects, and a note when a git identity collapsed
// several stored names. ok=false means the caller should stop.
func resolveProjectFlag(mem *memory, request string) (filter store.ProjectFilter, ok bool) {
	if request == "" {
		return store.ProjectFilter{}, true
	}
	res, err := mem.ResolveProject(request)
	if err != nil {
		fatal(err)
	}
	if res.Reason == store.ProjectReasonNone {
		printProjectMiss(res)
		return store.ProjectFilter{}, false
	}
	printProjectNotes(res)
	return res.Filter, true
}

// printProjectMiss explains why a --project filter selected nothing: the
// path may be gone, or the name may be close to a stored one. Candidates are
// leads only; nothing is merged or rewritten.
func printProjectMiss(res store.ProjectResolution) {
	if res.StalePath {
		fmt.Printf("project path does not exist: %s\n", res.Request)
	} else {
		fmt.Printf("no project matches %q\n", res.Request)
	}
	if len(res.Candidates) == 0 {
		fmt.Println("`duck-mem projects` lists the stored names; if it was renamed, `duck-mem rename <old> <new>` records it.")
		return
	}
	printSimilarNames(res.Candidates)
}

// printSimilarNames prints unverified name leads. They are not part of the
// filter, whether the lookup missed entirely or already selected a project.
func printSimilarNames(candidates []store.ProjectCandidate) {
	parts := make([]string, len(candidates))
	for i, c := range candidates {
		parts[i] = fmt.Sprintf("%s (%d sessions, %s, %s)",
			c.Project, c.Sessions, strings.Join(c.Sources, "+"), dateRange(c.First, c.Last))
	}
	fmt.Printf("similar names: %s\n", strings.Join(parts, ", "))
	fmt.Println("Similar name only, not verified — may be a different project, or an older name for the same one.")
}

// printProjectNotes prints the advisory before a search runs: an ambiguity
// or identity collapse when a filter names several projects, then any
// similar names that were not selected.
func printProjectNotes(res store.ProjectResolution) {
	switch {
	case res.Ambiguous:
		fmt.Printf("--project %q matches %d projects: %s\n", res.Request, len(res.Matched), projectCounts(res.Matched, 3))
	case res.Reason == store.ProjectReasonIdentity && len(res.Matched) > 1:
		fmt.Printf("--project %q resolved through git identity to %d stored names: %s\n",
			res.Request, len(res.Matched), projectCounts(res.Matched, 3))
	}
	if len(res.Candidates) > 0 {
		printSimilarNames(res.Candidates)
	}
}

// projectCounts renders "name (n sessions), ..." for at most max values.
func projectCounts(stats []store.ProjectStat, max int) string {
	parts := make([]string, 0, max+1)
	for i, st := range stats {
		if i == max {
			parts = append(parts, fmt.Sprintf("+%d more", len(stats)-max))
			break
		}
		parts = append(parts, fmt.Sprintf("%s (%d sessions)", st.Project, st.Sessions))
	}
	return strings.Join(parts, ", ")
}

func queryCmd(args []string) {
	fs := flag.NewFlagSet("query", flag.ExitOnError)
	dbPath := fs.String("db", defaultDB(), "DuckDB file")
	projectName := fs.String("project", "", "filter by project: name, path, alias or git identity")
	source := fs.String("source", "", "filter by source: codex|claude|cursor|muse|opencode|dsh|zcode|antigravity")
	limit := fs.Int("limit", 5, "max sessions")
	perSession := fs.Int("hits", 3, "max matching messages shown per session")
	known := map[string]bool{"--db": true, "--project": true, "--source": true, "--limit": true, "--hits": true}
	flagArgs, positional := splitArgs(args, known)
	_ = fs.Parse(flagArgs)
	fs.Parse(positional)
	if fs.NArg() == 0 {
		fmt.Fprintln(os.Stderr, "query needs search text")
		os.Exit(2)
	}
	mem, err := openMemory(*dbPath, false)
	if err != nil {
		fatal(err)
	}
	defer mem.Close()

	filter, ok := resolveProjectFlag(mem, *projectName)
	if !ok {
		return
	}
	q := strings.Join(fs.Args(), " ")
	results, related, err := mem.Recall(q, filter, *source, *limit, *perSession)
	if err != nil {
		fatal(err)
	}
	scope := ""
	if *projectName != "" {
		scope += " in projects matching " + strconv.Quote(*projectName)
	}
	if *source != "" {
		scope += " from " + *source
	}
	if len(results) == 0 {
		fmt.Printf("no matches for %q%s\n", q, scope)
		if *projectName != "" {
			if others, _, err := mem.Recall(q, store.ProjectFilter{}, *source, 5, 1); err == nil && len(others) > 0 {
				var projects []string
				seen := map[string]bool{}
				for _, r := range others {
					if !seen[r.Session.Project] {
						seen[r.Session.Project] = true
						projects = append(projects, r.Session.Project)
					}
				}
				fmt.Printf("matches exist in other projects: %s (drop --project to see them)\n", strings.Join(projects, ", "))
			}
		}
		fmt.Println("tip: use a few distinctive words (names, identifiers, error text); word forms are matched (enemy/enemies)")
		return
	}
	fmt.Printf("%d sessions for %q%s, best first. Messages are numbered #seq.\n\n", len(results), q, scope)
	viaGraph := false
	for i, r := range results {
		fmt.Printf("[%d] %s  %s · %s · %d msgs · %s · %s\n", i+1, r.Session.ID, r.Session.Source,
			dateRange(r.Session.StartedAt, r.LastAt), r.Messages, r.Session.Project, modelLabel(r.Session.Model, r.Session.Effort))
		if r.Named {
			fmt.Println("    (this session's ID is in the query)")
		}
		if r.ViaGraph {
			viaGraph = true
			fmt.Println("    (no query words here; found through the topic-graph neighbours below)")
		}
		if r.Title != "" {
			fmt.Printf("    opened with: %q\n", clip(r.Title, 160))
		}
		// Hits and ending read as one timeline.
		hits := slices.Clone(r.Hits)
		sort.Slice(hits, func(i, j int) bool { return hits[i].Seq < hits[j].Seq })
		shown := map[int]bool{}
		for _, h := range hits {
			shown[h.Seq] = true
			fmt.Printf("    #%d %s%s: %s\n", h.Seq, h.Role, stamp(" ", h.CreatedAt), h.Snippet)
		}
		printEnding(r, shown)
		fmt.Println()
	}
	// The graph line only helps when it explains graph results or the
	// query's own words left slots empty.
	if len(related) > 0 && (viaGraph || len(results) < *limit) {
		words := make([]string, len(related))
		for i, t := range related {
			words[i] = fmt.Sprintf("%s (%d)", t.Label, t.Weight)
		}
		fmt.Printf("Topic graph: often discussed with these words: %s\n", strings.Join(words, ", "))
		fmt.Println("  Add one to the query to widen it, or map the area: duck-mem related " + projectFlag(*projectName) + related[0].Label)
	}
	top := results[0]
	if len(top.Hits) > 0 {
		fmt.Printf("Read a hit with the messages around it: duck-mem show %s#%d\n", top.Session.ID, top.Hits[0].Seq)
	} else {
		fmt.Printf("Read how it ended: duck-mem show %s#%d\n", top.Session.ID, top.Messages-1)
	}
}

// printEnding shows where a session stopped, skipping messages already
// printed as hits. A trailing note means the last turn got no reply;
// the details (tool calls, errors) are only in the original log.
func printEnding(r store.SessionResult, shown map[int]bool) {
	var lines []string
	for _, h := range r.Ending {
		if shown[h.Seq] || (h.Role == "user" && h.Snippet == r.Title) {
			continue
		}
		line := fmt.Sprintf("#%d %s%s: %s", h.Seq, h.Role, stamp(" ", h.CreatedAt), clip(h.Snippet, 240))
		if h.Role == "note" && r.Session.Path != "" {
			line += " · log " + r.Session.Path
		}
		lines = append(lines, line)
	}
	if len(lines) == 0 {
		return
	}
	fmt.Println("    ended with:")
	for _, l := range lines {
		fmt.Println("      " + l)
	}
}

func showCmd(args []string) {
	fs := flag.NewFlagSet("show", flag.ExitOnError)
	dbPath := fs.String("db", defaultDB(), "DuckDB file")
	ctxN := fs.Int("context", 3, "messages before and after #seq")
	from := fs.Int("from", -1, "first message #seq to show")
	to := fs.Int("to", -1, "last message #seq to show")
	full := fs.Bool("full", false, "print whole messages instead of truncating long ones")
	system := fs.Bool("system", false, "also print host context: system prompts, AGENTS.md, IDE state")
	known := map[string]bool{"--db": true, "--context": true, "--from": true, "--to": true, "--full": false, "--system": false}
	flagArgs, positional := splitArgs(args, known)
	_ = fs.Parse(flagArgs)
	fs.Parse(positional)
	if fs.NArg() != 1 {
		fmt.Fprintln(os.Stderr, "show needs one session reference: <session-id>[#seq] (an ID prefix works)")
		os.Exit(2)
	}
	ref, target := fs.Arg(0), -1
	if i := strings.LastIndexByte(ref, '#'); i >= 0 {
		n, err := strconv.Atoi(ref[i+1:])
		if err != nil || n < 0 {
			fmt.Fprintf(os.Stderr, "bad message number in %q: want <session-id>#<seq>\n", ref)
			os.Exit(2)
		}
		ref, target = ref[:i], n
	}
	mem, err := openMemory(*dbPath, false)
	if err != nil {
		fatal(err)
	}
	defer mem.Close()
	s, err := mem.ResolveSession(ref)
	if err != nil {
		fatal(err)
	}
	lo, hi := showWindow(target, *ctxN, *from, *to, s.Messages)
	msgs, err := mem.Window(s.Session.ID, lo, hi, target, *system)
	if err != nil {
		fatal(err)
	}
	fmt.Printf("session %s · %s · %s · %s\n", s.Session.ID, s.Session.Source, s.Session.Project, modelLabel(s.Session.Model, s.Session.Effort))
	fmt.Printf("%s · %d messages (#0–#%d) · log %s\n", dateRange(s.Session.StartedAt, s.LastAt), s.Messages, s.Messages-1, s.Session.Path)
	if len(msgs) == 0 {
		fmt.Printf("no conversation in #%d–#%d (host context only; --system shows it)\n", lo, hi)
		return
	}
	var more []string
	if lo > 0 {
		more = append(more, fmt.Sprintf("earlier: --from %d --to %d", max(0, lo-(hi-lo+1)), lo-1))
	}
	if hi < s.Messages-1 {
		more = append(more, fmt.Sprintf("later: --from %d --to %d", hi+1, min(s.Messages-1, hi+(hi-lo+1))))
	}
	if !*full {
		more = append(more, "whole messages: --full")
	}
	fmt.Printf("showing #%d–#%d; %s\n", lo, hi, strings.Join(more, "; "))
	next := lo
	hidden := func(upTo int) {
		if upTo > next {
			fmt.Printf("\n--- %s hidden: host context (system prompts, AGENTS.md, IDE state); --system shows it\n", seqRange(next, upTo-1))
		}
	}
	for _, m := range msgs {
		hidden(m.Seq)
		next = m.Seq + 1
		mark := ""
		if m.Seq == target {
			mark = "  <- hit"
		}
		fmt.Printf("\n--- #%d %s%s%s\n", m.Seq, m.Role, stamp(" · ", m.CreatedAt), mark)
		text := strings.TrimSpace(m.Text)
		limit := 1500
		if m.Seq == target {
			limit = 4000
		}
		if !*full && utf8.RuneCountInString(text) > limit {
			cut := []rune(text)
			text = string(cut[:limit]) + fmt.Sprintf(" … [+%d chars; --full]", len(cut)-limit)
		}
		fmt.Println(text)
	}
	hidden(hi + 1)
}

func seqRange(a, b int) string {
	if a == b {
		return fmt.Sprintf("#%d", a)
	}
	return fmt.Sprintf("#%d–#%d", a, b)
}

// showWindow picks the #seq range: explicit --from/--to first, then
// --context around the hit, else the session's opening messages.
func showWindow(target, context, from, to, total int) (int, int) {
	lo, hi := 0, 19
	if target >= 0 {
		lo, hi = target-context, target+context
	}
	if from >= 0 {
		lo = from
		if to < 0 {
			hi = from + 19
		}
	}
	if to >= 0 {
		hi = to
		if from < 0 && target < 0 {
			lo = to - 19
		}
	}
	return max(0, lo), min(hi, max(0, total-1))
}

func projectFlag(project string) string {
	if project == "" {
		return ""
	}
	return "--project " + project + " "
}

// modelLabel formats a session's model and effort for display. Rows the
// backfill has not reached yet may still hold empty strings; they show
// as the Unknown placeholder rather than a bare separator.
func modelLabel(model, effort string) string {
	if model == "" {
		model = store.UnknownModel
	}
	if effort == "" {
		effort = store.UnknownEffort
	}
	return model + "/" + effort
}

func dateRange(start, last time.Time) string {
	if start.IsZero() {
		start = last
	}
	if start.IsZero() {
		return "undated"
	}
	out := start.Local().Format("2006-01-02")
	if !last.IsZero() && last.Local().Format("2006-01-02") != out {
		out += " → " + last.Local().Format("2006-01-02")
	}
	return out
}

func stamp(sep string, t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return sep + t.Local().Format("2006-01-02 15:04")
}

// clip collapses whitespace and cuts s to n runes.
func clip(s string, n int) string {
	s = strings.Join(strings.Fields(s), " ")
	if utf8.RuneCountInString(s) <= n {
		return s
	}
	return string([]rune(s)[:n]) + "…"
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "error:", err)
	os.Exit(1)
}

// openTolerant retries opens that fail only because another process
// (usually the daemon mid-cycle) holds DuckDB's single-process lock.
// Any other error returns immediately.
func openTolerant(path string, readOnly bool) (*store.DB, error) {
	var err error
	var db *store.DB
	for i := 0; i < 12; i++ {
		if readOnly {
			db, err = store.OpenReadOnly(path)
		} else {
			db, err = store.Open(path)
		}
		if err == nil {
			return db, nil
		}
		if !strings.Contains(err.Error(), "Could not set lock") {
			return nil, err
		}
		time.Sleep(500 * time.Millisecond)
	}
	return nil, err
}
