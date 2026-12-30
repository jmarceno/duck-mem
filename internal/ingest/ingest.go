package ingest

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"
	"unicode"

	"github.com/jmarceno/duck-mem/internal/project"
	"github.com/jmarceno/duck-mem/internal/store"
)

var ErrUnexpectedFormat = errors.New("unexpected session format")

// toolBlock excises inline tool-call dumps embedded in newer Codex message
// text: [external_agent_tool_call: Name] ... [/external_agent_tool_call].
var toolBlock = regexp.MustCompile(`(?s)\[external_agent_tool_call:[^\]]*\].*?\[/external_agent_tool_call\]`)

// Kind identifies a session file format by path.
type Kind int

const (
	KindUnknown Kind = iota
	KindCodex
	KindClaude
	KindMuse
	KindCursorTranscript
	KindCursorPlan
	KindOpenCode
	KindDSH
	KindZCode
	KindAntigravity
)

// Snapshot is one conversation from a live SQLite store (OpenCode, ZCode).
type Snapshot struct {
	Session  store.Session
	Messages []store.Message
}

// Projects carries the workspace mappings harnesses keep outside their
// transcripts: Cursor's workspace storage and Antigravity's conversation
// summaries. A parser reads only the map for its own harness, so a nil map
// simply means that harness's mapping was not resolved.
type Projects struct {
	Cursor      map[string]string
	Antigravity map[string]string
}

// Classify picks the parser from the file path.
func Classify(path string) Kind {
	switch {
	case strings.HasSuffix(path, ".plan.md"):
		return KindCursorPlan
	case filepath.Base(path) == "opencode.db":
		return KindOpenCode
	case strings.Contains(path, "/.zcode/") && filepath.Base(path) == "db.sqlite":
		return KindZCode
	case strings.Contains(path, "/.dsh/sessions/") && strings.HasSuffix(path, ".jsonl.zstd"):
		return KindDSH
	// Only the untruncated log: transcript.jsonl beside it holds the same
	// conversation with long content clipped, and chunks/ holds partitions
	// of both, so accepting either would import one conversation twice.
	case strings.Contains(path, "/.gemini/antigravity/brain/") &&
		strings.HasSuffix(path, "/.system_generated/logs/transcript_full.jsonl"):
		return KindAntigravity
	case strings.Contains(path, "/agent-transcripts/") && strings.HasSuffix(path, ".jsonl"):
		return KindCursorTranscript
	case filepath.Base(path) == "session.jsonl" && strings.Contains(path, "/muse/sessions/"):
		return KindMuse
	case strings.Contains(path, "/.codex/") && strings.HasSuffix(path, ".jsonl"):
		return KindCodex
	case strings.Contains(path, "/.claude/projects/") && strings.HasSuffix(path, ".jsonl"):
		return KindClaude
	}
	return KindUnknown
}

// Harness is one supported agent: the source name its sessions are stored
// under, the name shown to people, and its stores relative to the home
// directory.
type Harness struct {
	Name  string
	Label string
	roots []string
}

// Harnesses lists every supported agent, in the order they are scanned.
var Harnesses = []Harness{
	{"codex", "Codex", []string{".codex/sessions", ".codex/archived_sessions"}},
	{"claude", "Claude", []string{".claude/projects"}},
	{"muse", "Muse", []string{".local/share/muse/sessions"}},
	{"cursor", "Cursor", []string{".cursor/projects", ".cursor/plans"}},
	{"opencode", "OpenCode", []string{".local/share/opencode/opencode.db"}},
	{"zcode", "ZCode", []string{".zcode/cli/db/db.sqlite"}},
	{"dsh", "DeepSeek Harness", []string{".dsh/sessions"}},
	{"antigravity", "Antigravity", []string{".gemini/antigravity/brain"}},
}

// DefaultRoots lists the session stores scanned when the user passes none.
func DefaultRoots(home string) []string {
	var out []string
	for _, h := range Harnesses {
		for _, root := range h.roots {
			out = append(out, filepath.Join(home, root))
		}
	}
	return out
}

// RootHarness names the harness whose default store root is, or "" for a
// root that is not one harness's own store.
func RootHarness(root string) string {
	root = filepath.Clean(root)
	for _, h := range Harnesses {
		for _, store := range h.roots {
			if strings.HasSuffix(root, "/"+store) {
				return h.Name
			}
		}
	}
	return ""
}

// Discover returns every ingestible file under roots.
func Discover(roots []string) []string {
	return DiscoverWithErrors(roots, nil)
}

// DiscoverWithErrors reports inaccessible stores while allowing absent optional harnesses.
func DiscoverWithErrors(roots []string, report func(string, error)) []string {
	var out []string
	for _, r := range roots {
		_ = filepath.Walk(r, func(p string, info os.FileInfo, err error) error {
			if err != nil {
				if !os.IsNotExist(err) && report != nil {
					report(p, err)
				}
				return nil
			}
			if info.IsDir() {
				return nil
			}
			if Classify(p) != KindUnknown {
				out = append(out, p)
			}
			return nil
		})
	}
	return out
}

// IngestFile parses one session file into a session plus kept messages.
func IngestFile(path string) (store.Session, []store.Message, error) {
	var projects Projects
	switch Classify(path) {
	case KindCursorTranscript:
		projects.Cursor = LoadCursorProjects(CursorHome(path))
	case KindAntigravity:
		projects.Antigravity = LoadAntigravityProjects(AntigravityDir(path))
	}
	return IngestFileWithProjects(path, projects)
}

// IngestFileWithProjects avoids reloading a harness's outside workspace
// mapping for every transcript in an ingest cycle. Cursor transcripts and plans
// carry no dates of their own, so their sessions take the OS file times.
func IngestFileWithProjects(path string, projects Projects) (store.Session, []store.Message, error) {
	kind := Classify(path)
	sess, msgs, err := func() (store.Session, []store.Message, error) {
		switch kind {
		case KindCodex:
			return parseCodex(path)
		case KindClaude:
			return parseClaude(path)
		case KindMuse:
			return parseMuse(path)
		case KindCursorTranscript:
			return parseCursorTranscript(path, projects.Cursor)
		case KindCursorPlan:
			return parseCursorPlan(path)
		case KindDSH:
			return parseDSH(path)
		case KindAntigravity:
			return parseAntigravity(path, projects.Antigravity)
		}
		return store.Session{}, nil, nil
	}()
	if err != nil {
		return sess, msgs, err
	}
	if kind == KindCursorTranscript || kind == KindCursorPlan {
		sess = applyFileTimes(sess, path)
	}
	return sess, msgs, nil
}

// IngestAppended parses only newly appended JSONL bytes. The caller must
// verify the old file prefix and fall back to a full parse on metadata change.
func IngestAppended(path string, offset int64, previous store.Session, last *store.Message, projects Projects) (store.Session, []store.Message, error) {
	switch Classify(path) {
	case KindCodex:
		return parseCodexFrom(path, offset, previous, last)
	case KindClaude:
		return parseClaudeFrom(path, offset, previous, last)
	case KindMuse:
		return parseMuseFrom(path, offset, previous, last)
	case KindAntigravity:
		return parseAntigravityFrom(path, offset, previous, last, projects.Antigravity)
	case KindCursorTranscript:
		sess, msgs, err := parseCursorTranscriptFrom(path, offset, previous, last, projects.Cursor)
		if err != nil {
			return sess, msgs, err
		}
		return applyFileTimes(sess, path), msgs, nil
	}
	return store.Session{}, nil, fmt.Errorf("append parsing unsupported for %s", path)
}

func newSession(id, source, projectName, path string, started time.Time) store.Session {
	if id == "" {
		id = strings.TrimSuffix(filepath.Base(path), filepath.Ext(path))
	}
	return store.Session{ID: id, Source: source, Project: project.Clean(projectName), Path: path, StartedAt: started}
}

// collector assigns seq numbers and drops empty texts and adjacent duplicate
// records. Some sources emit the same utterance in two neighboring envelopes;
// a later repetition in the conversation is still a distinct message.
type collector struct {
	sess    store.Session
	msgs    []store.Message
	nextSeq int
	last    *store.Message
	// lastAt is the newest timestamp any kept message carries. Parsers
	// hand it to finalize so the session's updated date comes from the
	// source, never from ingest time.
	lastAt time.Time
}

func newCollector(sess store.Session, last *store.Message) *collector {
	c := &collector{sess: sess, last: last}
	if last != nil {
		c.nextSeq = last.Seq + 1
	}
	return c
}

// turnEnded words the note left where a turn stopped without a reply, so
// a reader of the conversation (or of its last messages) sees why it ended.
func turnEnded(status, reason string) string {
	if reason == "" {
		return "turn " + status
	}
	return "turn " + status + ": " + reason
}

func (c *collector) add(role, text string, at time.Time) {
	text = strings.TrimSpace(text)
	if text == "" {
		return
	}
	if c.last != nil {
		prev := *c.last
		if prev.Role == role && prev.Text == text && !at.IsZero() && !prev.CreatedAt.IsZero() &&
			!at.Before(prev.CreatedAt) && at.Sub(prev.CreatedAt) <= time.Second {
			return
		}
	}
	m := store.Message{
		SessionID: c.sess.ID,
		Seq:       c.nextSeq,
		Source:    c.sess.Source,
		Project:   c.sess.Project,
		Role:      role,
		Text:      text,
		CreatedAt: at,
	}
	if !at.IsZero() && at.After(c.lastAt) {
		c.lastAt = at
	}
	c.msgs = append(c.msgs, m)
	c.last = &c.msgs[len(c.msgs)-1]
	c.nextSeq++
}

// finalize fills the source-derived session metadata parsers leave unset:
// the updated date from the last kept message (or the created date when
// the format carries no message timestamps), and the Unknown placeholder
// for model and effort the format did not carry. It runs at the end of
// every parse so no parser can forget the defaults.
func finalize(s store.Session, lastAt time.Time) store.Session {
	if s.UpdatedAt.IsZero() {
		if !lastAt.IsZero() {
			s.UpdatedAt = lastAt
		} else {
			s.UpdatedAt = s.StartedAt
		}
	}
	if s.Model == "" {
		s.Model = store.UnknownModel
	}
	if s.Effort == "" {
		s.Effort = store.UnknownEffort
	}
	return s
}

func readLinesFrom(path string, offset int64, fn func(map[string]any)) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	if _, err := f.Seek(offset, io.SeekStart); err != nil {
		return err
	}
	r := bufio.NewReader(f)
	for {
		data, readErr := r.ReadBytes('\n')
		// A power loss or crash can leave a block of NUL bytes where the
		// writer's last append never reached the disk. The lost bytes hold no
		// record, so they are blank space, not a reason to drop the session.
		line := bytes.Trim(data, "\x00 \t\r\n")
		if len(line) == 0 {
			if readErr == io.EOF {
				return nil
			}
			if readErr != nil {
				return readErr
			}
			offset += int64(len(data))
			continue
		}
		var o map[string]any
		if err := json.Unmarshal(line, &o); err != nil {
			// A writer may still be appending its last JSON record.
			if readErr == io.EOF && !bytes.HasSuffix(data, []byte("\n")) && strings.Contains(err.Error(), "unexpected end of JSON input") {
				return nil
			}
			return fmt.Errorf("%w: invalid JSON at byte %d", ErrUnexpectedFormat, offset)
		}
		valid := false
		switch Classify(path) {
		case KindCodex:
			valid = str(o, "type") != "" && o["payload"] != nil
		case KindClaude:
			valid = str(o, "type") != ""
		case KindMuse:
			// retained_marker stands in for an ephemeral record Muse did not keep.
			valid = o["payload"] != nil || o["retained_frame"] != nil || o["retained_marker"] != nil
		case KindCursorTranscript:
			// Cursor interleaves turn lifecycle records with conversation messages.
			valid = (str(o, "role") != "" && o["message"] != nil) || str(o, "type") == "turn_ended"
		case KindAntigravity:
			// One record per step; a step type added later is dropped by the
			// parser rather than reported as an unexpected format.
			valid = str(o, "type") != "" && o["step_index"] != nil
		}
		if !valid {
			return fmt.Errorf("%w: unrecognized record envelope at byte %d", ErrUnexpectedFormat, offset)
		}
		fn(o)
		offset += int64(len(data))
		if readErr == io.EOF {
			return nil
		}
		if readErr != nil {
			return readErr
		}
	}
}

func str(m map[string]any, keys ...string) string {
	var cur any = m
	for _, k := range keys {
		mm, ok := cur.(map[string]any)
		if !ok {
			return ""
		}
		cur = mm[k]
	}
	s, _ := cur.(string)
	return s
}

func parseTime(v any) time.Time {
	s, _ := v.(string)
	if s == "" {
		return time.Time{}
	}
	if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
		return t
	}
	if t, err := time.Parse(time.RFC3339, s); err == nil {
		return t
	}
	return time.Time{}
}

func microsToTime(v any) time.Time {
	if f, ok := v.(float64); ok && f > 0 {
		return time.UnixMicro(int64(f)).UTC()
	}
	return time.Time{}
}

// ---- Codex rollout jsonl ----

func parseCodex(path string) (store.Session, []store.Message, error) {
	return parseCodexFrom(path, 0, newSession("", "codex", "", path, time.Time{}), nil)
}

func parseCodexFrom(path string, offset int64, sess store.Session, last *store.Message) (store.Session, []store.Message, error) {
	c := newCollector(sess, last)
	cwd, sid, started := sess.Project, sess.ID, sess.StartedAt
	model, effort := sess.Model, sess.Effort
	err := readLinesFrom(path, offset, func(o map[string]any) {
		at := parseTime(o["timestamp"])
		switch s, _ := o["type"].(string); s {
		case "session_meta", "turn_context":
			if p := o["payload"].(map[string]any); p != nil {
				if v, _ := p["cwd"].(string); v != "" {
					cwd = v
				}
				if v, _ := p["session_id"].(string); v != "" {
					sid = v
				} else if v, _ := p["id"].(string); v != "" && s == "session_meta" {
					sid = v
				}
				// turn_context carries the model of the newest turn;
				// session_meta only the provider, so the model the
				// system prompt was generated for is the fallback.
				if v, _ := p["model"].(string); v != "" {
					model = v
				} else if model == "" {
					if v := str(p, "base_instructions", "provenance", "model"); v != "" {
						model = v
					}
				}
				if v, _ := p["reasoning_effort"].(string); v != "" {
					effort = v
				} else if v, _ := p["effort"].(string); v != "" {
					effort = v
				}
			}
			if s == "session_meta" {
				started = at
			}
		case "response_item":
			p, _ := o["payload"].(map[string]any)
			if p == nil || p["type"] != "message" {
				return // custom_tool_call(_output), reasoning: dropped
			}
			role, _ := p["role"].(string)
			if role == "developer" {
				role = "system"
			}
			if role != "user" && role != "assistant" && role != "system" {
				return
			}
			c.add(role, toolBlock.ReplaceAllString(codexText(p), ""), at)
		case "event_msg":
			// Newer format: item_completed envelopes carrying AgentMessage /
			// UserMessage items; Reasoning / CommandExecution / FileChange /
			// McpToolCall / ... are reasoning or tool calls: dropped.
			p, _ := o["payload"].(map[string]any)
			if p == nil {
				return
			}
			switch p["type"] {
			case "task_complete":
				if msg := str(p, "error", "message"); msg != "" {
					c.add("note", turnEnded("failed", msg), at)
				}
				return
			case "turn_aborted":
				c.add("note", turnEnded("aborted", str(p, "reason")), at)
				return
			case "item_completed":
			default:
				return
			}
			item, _ := p["item"].(map[string]any)
			if item == nil {
				return
			}
			var role string
			switch item["type"] {
			case "AgentMessage":
				role = "assistant"
			case "UserMessage":
				role = "user"
			default:
				return
			}
			var sb strings.Builder
			if arr, _ := item["content"].([]any); arr != nil {
				for _, b := range arr {
					bm, _ := b.(map[string]any)
					if bm == nil {
						continue
					}
					if t, _ := bm["type"].(string); t == "Text" || t == "text" {
						if tx, _ := bm["text"].(string); tx != "" {
							sb.WriteString(tx)
							sb.WriteString("\n")
						}
					}
				}
			}
			c.add(role, toolBlock.ReplaceAllString(sb.String(), ""), at)
		}
	})
	if err != nil {
		return sess, nil, err
	}
	sess = newSession(sid, "codex", cwd, path, started)
	sess.Model, sess.Effort = model, effort
	c.sess = sess
	for i := range c.msgs {
		c.msgs[i].SessionID = sess.ID
		c.msgs[i].Project = sess.Project
	}
	return finalize(sess, c.lastAt), c.msgs, nil
}

// codexText extracts input_text/output_text from a response_item message.
func codexText(p map[string]any) string {
	var sb strings.Builder
	if arr, _ := p["content"].([]any); arr != nil {
		for _, b := range arr {
			bm, _ := b.(map[string]any)
			if bm == nil {
				continue
			}
			if t, _ := bm["type"].(string); t == "input_text" || t == "output_text" {
				if tx, _ := bm["text"].(string); tx != "" {
					sb.WriteString(tx)
					sb.WriteString("\n")
				}
			}
		}
	}
	return sb.String()
}

// ---- Claude Code jsonl ----

func claudeText(content any) string {
	switch v := content.(type) {
	case string:
		return v
	case []any:
		var sb strings.Builder
		for _, b := range v {
			bm, _ := b.(map[string]any)
			if bm == nil {
				continue
			}
			if t, _ := bm["type"].(string); t == "text" {
				if tx, _ := bm["text"].(string); tx != "" {
					sb.WriteString(tx)
					sb.WriteString("\n")
				}
			}
			// thinking, tool_use, tool_result: dropped (reasoning / tool calls)
		}
		return sb.String()
	}
	return ""
}

func parseClaude(path string) (store.Session, []store.Message, error) {
	return parseClaudeFrom(path, 0, newSession("", "claude", "", path, time.Time{}), nil)
}

func parseClaudeFrom(path string, offset int64, sess store.Session, last *store.Message) (store.Session, []store.Message, error) {
	c := newCollector(sess, last)
	sid, cwd, started := sess.ID, sess.Project, sess.StartedAt
	model, effort := sess.Model, sess.Effort
	err := readLinesFrom(path, offset, func(o map[string]any) {
		if v, _ := o["sessionId"].(string); v != "" {
			sid = v
		}
		if v, _ := o["cwd"].(string); v != "" {
			cwd = v
		}
		at := parseTime(o["timestamp"])
		if started.IsZero() && !at.IsZero() {
			started = at
		}
		// Assistant records carry the model that answered; request records
		// carry the effort the turn ran at. Later records win, so a model
		// or effort switch mid-session keeps the final value.
		if m, ok := o["message"].(map[string]any); ok && m != nil {
			if v, _ := m["model"].(string); v != "" {
				model = v
			}
			if v := str(m, "output_config", "effort"); v != "" {
				effort = v
			}
		}
		if v, _ := o["requestedModel"].(string); v != "" {
			model = v
		}
		if v, _ := o["effort"].(string); v != "" {
			effort = v
		} else if v, _ := o["perTurnEffort"].(string); v != "" {
			effort = v
		}
		typ, _ := o["type"].(string)
		switch typ {
		case "user", "assistant":
			msg, _ := o["message"].(map[string]any)
			if msg == nil {
				return
			}
			c.add(typ, claudeText(msg["content"]), at)
		case "system", "summary":
			msg, _ := o["message"].(map[string]any)
			var content any
			if msg != nil {
				content = msg["content"]
			} else {
				content = o["content"]
			}
			c.add("system", claudeText(content), at)
		}
	})
	if err != nil {
		return sess, nil, err
	}
	sess = newSession(sid, "claude", cwd, path, started)
	sess.Model, sess.Effort = model, effort
	c.sess = sess
	for i := range c.msgs {
		c.msgs[i].SessionID = sess.ID
		c.msgs[i].Project = sess.Project
	}
	return finalize(sess, c.lastAt), c.msgs, nil
}

// ---- Muse session.jsonl ----

func museRecords(o map[string]any, yield func(map[string]any)) {
	if rf, _ := o["retained_frame"].(string); rf != "" {
		if kids, _ := o["children"].([]any); kids != nil {
			for _, k := range kids {
				km, _ := k.(map[string]any)
				if km == nil {
					continue
				}
				if rj, _ := km["record_json"].(string); rj != "" {
					var inner map[string]any
					if err := json.Unmarshal([]byte(rj), &inner); err == nil {
						yield(inner)
					}
				}
			}
		}
		return
	}
	if _, ok := o["payload"]; ok {
		yield(o)
	}
}

func museUserTexts(payload map[string]any, out *[]string) {
	for _, key := range []string{"model_messages"} {
		if arr, _ := payload[key].([]any); arr != nil {
			for _, m := range arr {
				mm, _ := m.(map[string]any)
				if mm == nil {
					continue
				}
				if carr, _ := mm["content"].([]any); carr != nil {
					for _, b := range carr {
						bm, _ := b.(map[string]any)
						if bm != nil && bm["kind"] == "text" {
							if tx, _ := bm["text"].(string); tx != "" {
								*out = append(*out, tx)
							}
						}
					}
				}
			}
		}
	}
	if arr, _ := payload["refill_blocks"].([]any); arr != nil {
		for _, b := range arr {
			if bm, _ := b.(map[string]any); bm != nil && bm["kind"] == "text" {
				if tx, _ := bm["text"].(string); tx != "" {
					*out = append(*out, tx)
				}
			}
		}
	}
}

func parseMuse(path string) (store.Session, []store.Message, error) {
	return parseMuseFrom(path, 0, newSession("", "muse", "", path, time.Time{}), nil)
}

func parseMuseFrom(path string, offset int64, sess store.Session, last *store.Message) (store.Session, []store.Message, error) {
	c := newCollector(sess, last)
	sid, cwd, started := sess.ID, sess.Project, sess.StartedAt
	model := sess.Model
	err := readLinesFrom(path, offset, func(o map[string]any) {
		museRecords(o, func(r map[string]any) {
			if v := str(r, "stream", "id"); v != "" {
				sid = v
			}
			at := microsToTime(r["recorded_at"])
			if started.IsZero() && !at.IsZero() {
				started = at
			}
			pt, _ := r["payload_type"].(string)
			pl, _ := r["payload"].(map[string]any)
			if pl == nil {
				return
			}
			switch {
			case pt == "runtime.session.route_facts":
				if v := str(pl, "record", "cwd"); v != "" {
					cwd = v
				}
			case pt == "runtime.session.metadata":
				if v := str(pl, "record", "workspace_root"); v != "" && cwd == "" {
					cwd = v
				}
				if v := str(pl, "record", "model_id"); v != "" {
					model = v
				}
			case pt == "runtime.user_intent.accepted" || pt == "runtime.user_intent.materialized":
				var texts []string
				museUserTexts(pl, &texts)
				for _, t := range texts {
					c.add("user", t, at)
				}
			case pt == "runtime.session":
				ev, _ := pl["event"].(map[string]any)
				if ev == nil {
					return
				}
				switch ev["kind"] {
				case "started":
					if tx, _ := ev["prompt"].(string); tx != "" {
						c.add("user", tx, at)
					}
				case "assistant_message_committed":
					if tx, _ := ev["text"].(string); tx != "" {
						c.add("assistant", tx, at)
					}
				case "inbox_item_queued":
					if src, _ := ev["source"].(map[string]any); src != nil && src["source"] == "user_steer" {
						if p, _ := ev["payload"].(map[string]any); p != nil {
							if tx, _ := p["prompt"].(string); tx != "" {
								c.add("user", tx, at)
							}
						} else if tx, _ := ev["body"].(string); tx != "" {
							c.add("user", tx, at)
						}
					}
				}
				// assistant_tool_calls_committed, tool_result_batch_committed,
				// output, reasoning_committed: dropped (tool calls / outputs)
			}
		})
	})
	if err != nil {
		return sess, nil, err
	}
	sess = newSession(sid, "muse", cwd, path, started)
	sess.Model = model
	c.sess = sess
	for i := range c.msgs {
		c.msgs[i].SessionID = sess.ID
		c.msgs[i].Project = sess.Project
	}
	return finalize(sess, c.lastAt), c.msgs, nil
}

// ---- Cursor agent transcripts ----

func parseCursorTranscript(path string, projects map[string]string) (store.Session, []store.Message, error) {
	return parseCursorTranscriptFrom(path, 0, newSession("", "cursor", CursorProject(path, projects), path, time.Time{}), nil, projects)
}

func parseCursorTranscriptFrom(path string, offset int64, sess store.Session, last *store.Message, projects map[string]string) (store.Session, []store.Message, error) {
	c := newCollector(sess, last)
	err := readLinesFrom(path, offset, func(o map[string]any) {
		if str(o, "type") == "turn_ended" {
			if status := str(o, "status"); status != "success" && status != "completed" {
				c.add("note", turnEnded(status, str(o, "error")), time.Time{})
			}
			return
		}
		role, _ := o["role"].(string)
		if role != "user" && role != "assistant" {
			return
		}
		msg, _ := o["message"].(map[string]any)
		if msg == nil {
			return
		}
		var sb strings.Builder
		if arr, _ := msg["content"].([]any); arr != nil {
			for _, b := range arr {
				bm, _ := b.(map[string]any)
				if bm == nil {
					continue
				}
				if t, _ := bm["type"].(string); t == "text" {
					if tx, _ := bm["text"].(string); tx != "" {
						sb.WriteString(tx)
						sb.WriteString("\n")
					}
				}
				// tool_use and friends: dropped
			}
		}
		c.add(role, sb.String(), time.Time{})
	})
	if err != nil {
		return sess, nil, err
	}
	sess.ID = strings.TrimSuffix(filepath.Base(path), ".jsonl")
	sess.Project = project.Clean(CursorProject(path, projects))
	c.sess = sess
	for i := range c.msgs {
		c.msgs[i].SessionID = sess.ID
		c.msgs[i].Project = sess.Project
	}
	return finalize(sess, c.lastAt), c.msgs, nil
}

// CursorHome finds the home directory for a Cursor transcript path.
func CursorHome(path string) string {
	if i := strings.Index(path, "/.cursor/projects/"); i >= 0 {
		return path[:i]
	}
	home, _ := os.UserHomeDir()
	return home
}

// LoadCursorProjects uses Cursor's workspace metadata as the authoritative
// slug-to-folder mapping. Ambiguous or missing slugs stay unresolved.
func LoadCursorProjects(home string) map[string]string {
	files, _ := filepath.Glob(filepath.Join(home, ".config", "Cursor", "User", "workspaceStorage", "*", "workspace.json"))
	projects := map[string]string{}
	ambiguous := map[string]bool{}
	for _, file := range files {
		raw, err := os.ReadFile(file)
		if err != nil {
			continue
		}
		var workspace struct {
			Folder string `json:"folder"`
		}
		if json.Unmarshal(raw, &workspace) != nil {
			continue
		}
		u, err := url.Parse(workspace.Folder)
		if err != nil || u.Scheme != "file" || u.Host != "" || !filepath.IsAbs(u.Path) {
			continue
		}
		folder := filepath.Clean(u.Path)
		slug := cursorSlug(folder)
		if old, ok := projects[slug]; ok && old != folder {
			ambiguous[slug] = true
		} else {
			projects[slug] = folder
		}
	}
	for slug := range ambiguous {
		delete(projects, slug)
	}
	return projects
}

func cursorSlug(path string) string {
	var b strings.Builder
	for i, segment := range strings.Split(strings.Trim(path, string(filepath.Separator)), string(filepath.Separator)) {
		if i > 0 {
			b.WriteByte('-')
		}
		for _, r := range strings.TrimLeft(segment, ".") {
			if unicode.IsLetter(r) || unicode.IsDigit(r) || r == '-' {
				b.WriteRune(r)
			} else {
				b.WriteByte('-')
			}
		}
	}
	return b.String()
}

// CursorProject returns the resolved folder or an explicit unresolved slug.
func CursorProject(path string, projects map[string]string) string {
	i := strings.Index(path, "/.cursor/projects/")
	if i < 0 {
		return ""
	}
	rest := path[i+len("/.cursor/projects/"):]
	slug, _, ok := strings.Cut(rest, "/")
	if !ok {
		return ""
	}
	if project := projects[slug]; project != "" {
		return project
	}
	// The slug alone is useful for filters, but it is not a valid path.
	return "cursor:" + slug
}

// applyFileTimes gives a Cursor session its OS file timestamps: the
// transcript or plan carries no dates of its own, so the file's birth
// time stands in for created and its mtime for last update. Only zero
// fields are filled so an appended re-parse keeps the original dates.
func applyFileTimes(sess store.Session, path string) store.Session {
	created, updated := FileTimes(path)
	if sess.StartedAt.IsZero() && !created.IsZero() {
		sess.StartedAt = created
	}
	if !updated.IsZero() {
		sess.UpdatedAt = updated
	}
	return sess
}

// ---- Cursor plan files ----

func parseCursorPlan(path string) (store.Session, []store.Message, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return store.Session{}, nil, err
	}
	id := strings.TrimSuffix(filepath.Base(path), ".plan.md")
	sess := newSession(id, "cursor", "", path, time.Time{})
	msg := store.Message{
		SessionID: id, Seq: 0, Source: "cursor",
		Role: "note", Text: strings.TrimSpace(string(raw)),
	}
	if msg.Text == "" {
		return finalize(sess, time.Time{}), nil, nil
	}
	return finalize(sess, time.Time{}), []store.Message{msg}, nil
}
