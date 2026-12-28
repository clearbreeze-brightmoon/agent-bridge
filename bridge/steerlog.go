// Steer durability (0.4.1, idempotency/tombstones 0.4.2):
// append-only JSONL log for steer boxes.
//
// Semantics (fixed, see docs/playbook.md):
//   - At-least-once delivery: check_steer returns every unacked
//     message, including ones already delivered once. A message
//     leaves the box only via ack_steer (applied or rejected) or
//     24h expiry. Executors must dedupe by message id.
//   - add/ack/forget are appended to steer.log (one JSON object per
//     line) and fsynced before the tool call returns, so a restart
//     or power cut replays exactly the unacked set.
//   - Progress stays memory-only (high frequency, no value after
//     restart); only steer (rare, consequential) is durable.
//
// Write budget: one line per steer/ack, <=~2.3KiB. Even 1,000
// steers/day is <5MB/day, far under the 100MB/day router budget.
// TASKBOARD_STEER_LOG=off disables durability (memory-only,
// pre-0.4.1 behavior); a path overrides the location.
//
// Capacity self-consistency (0.4.5): the legal live maximum is
// trackedTaskCap(256) x steerQueueCap(16) messages of <=2KiB plus
// 1024 tombstones ~= 9.4MB serialized. The pre-0.4.5 bounds were
// incoherent: compaction triggered at 256KiB (so a large live set
// was fully rewritten on EVERY append, blowing the write budget)
// and startup refused logs over 4MiB (so a fully legal backlog
// locked the board out at restart). Now compaction runs only when
// the file is both over steerLogMax AND over twice the estimated
// live bytes (dead events dominate), bounding rewrites to
// O(log size) amortized; the startup refusal line sits above the
// worst legal file size (~2x live max + one append ~= 19MB).
package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
)

const steerLogMax = 256 << 10        // minimum size before compaction is considered
const steerLogRefuseBytes = 32 << 20 // startup refusal, above worst legal size (~19MB)

type steerLogEvent struct {
	Op      string    `json:"op"` // add|ack|forget
	TaskID  string    `json:"task_id"`
	Msg     *steerMsg `json:"msg,omitempty"`
	IDs     []string  `json:"ids,omitempty"` // ack: explicit ids (legacy empty = all)
	TSUnix  int64     `json:"ts_unix,omitempty"`
	Applied *bool     `json:"applied,omitempty"` // ack audit: applied vs rejected
}

func steerLogPath() string {
	if v := os.Getenv("TASKBOARD_STEER_LOG"); v != "" {
		if v == "off" {
			return ""
		}
		return v
	}
	return filepath.Join(dataDir, "steer.log")
}

// appendSteerLog writes one event and fsyncs. Caller holds s.mu.
// Errors are returned so add/ack can fail loudly instead of
// silently losing durability.
func (s *ephemeralStore) appendSteerLog(ev steerLogEvent) error {
	path := s.logPath
	if path == "" {
		return nil
	}
	// Compact BEFORE appending: the in-memory box does not yet
	// contain an "add" being logged, so compacting after the
	// append would rewrite the log without the new message.
	if st, err := os.Stat(path); err == nil && st.Size() > steerLogMax &&
		st.Size() > 2*s.liveSteerBytesLocked()+steerLogMax {
		// Only compact when dead events dominate. If the live set
		// itself is large, rewriting it on every append would
		// write megabytes per steer for no shrinkage.
		if err := s.compactSteerLogLocked(); err != nil {
			return err
		}
	}
	b, err := json.Marshal(ev)
	if err != nil {
		return err
	}
	_, statErr := os.Stat(path)
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	if os.IsNotExist(statErr) {
		// First creation: fsync the directory so the log's very
		// existence survives power loss, not just its contents.
		if err := syncDir(filepath.Dir(path)); err != nil {
			f.Close()
			return err
		}
	}
	if _, err := f.Write(append(b, '\n')); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

// liveSteerBytesLocked estimates the serialized size of the live
// set (unacked messages + tombstones) without marshaling it.
// Per-message overhead covers JSON keys/ids/timestamps (~256B
// measured); the estimate only gates compaction, so slack is fine.
// Caller holds s.mu.
func (s *ephemeralStore) liveSteerBytesLocked() int64 {
	var n int64
	for _, q := range s.steer {
		for _, m := range q {
			n += int64(len(m.Message)) + 256
		}
	}
	n += int64(len(s.tomb)) * 160
	return n
}

// compactSteerLogLocked rewrites the log with only live unacked
// messages. Caller holds s.mu.
func (s *ephemeralStore) compactSteerLogLocked() error {
	if s.logPath == "" {
		return nil
	}
	var buf []byte
	// Tombstones first: compaction must not shorten the dedupe
	// window, or a post-restart retry could re-queue an acked
	// correction. One ack event per tombstone (bounded by cap).
	for id, tb := range s.tomb {
		b, err := json.Marshal(steerLogEvent{Op: "ack", TaskID: tb.taskID, IDs: []string{id}, TSUnix: tb.ackUnix})
		if err != nil {
			return err
		}
		buf = append(buf, b...)
		buf = append(buf, '\n')
	}
	for tid, q := range s.steer {
		for _, m := range q {
			b, err := json.Marshal(steerLogEvent{Op: "add", TaskID: tid, Msg: m})
			if err != nil {
				return err
			}
			buf = append(buf, b...)
			buf = append(buf, '\n')
		}
	}
	return writeFileAtomic(s.logPath, buf)
}

// loadSteerLog replays the log into memory at startup.
//
// Failure policy (0.4.3): replay failure refuses startup (main
// log.Fatal). Starting with empty/partial boxes and later
// compacting the log would permanently erase unacked corrections
// that were still on disk. The one tolerated defect is a torn
// FINAL line (power cut mid-append: that steer_task call never
// returned success, so nothing acknowledged is lost); it is
// skipped and the log is compacted clean so the torn bytes do
// not become a corrupt middle line for the next restart. A
// corrupt line anywhere else, an unknown op, a malformed add, or
// an unreadable/oversized log is a hard error: the operator
// inspects or quarantines steer.log by hand, the board never
// silently guesses.
func (s *ephemeralStore) loadSteerLog() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.logPath == "" {
		s.logPath = steerLogPath()
	}
	if s.logPath == "" {
		return nil
	}
	if st, err := os.Stat(s.logPath); err == nil && st.Size() > steerLogRefuseBytes {
		return fmt.Errorf("steer log oversized (%d bytes; legal maximum is ~19MB, refusal bound %d) — refusing to start", st.Size(), steerLogRefuseBytes)
	}
	data, err := os.ReadFile(s.logPath)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("steer log unreadable: %w", err)
	}
	lines := strings.Split(string(data), "\n")
	// Index of last non-empty line: only it may be torn.
	last := -1
	for i, ln := range lines {
		if strings.TrimSpace(ln) != "" {
			last = i
		}
	}
	tornTail := false
	for i, ln := range lines {
		if strings.TrimSpace(ln) == "" {
			continue
		}
		var ev steerLogEvent
		if err := json.Unmarshal([]byte(ln), &ev); err != nil {
			if i == last {
				tornTail = true
				continue
			}
			return fmt.Errorf("steer log corrupt at line %d: %v (refusing to start; inspect/quarantine %s)", i+1, err, s.logPath)
		}
		switch ev.Op {
		case "add":
			if ev.Msg == nil || ev.Msg.ID == "" || ev.TaskID == "" {
				return fmt.Errorf("steer log corrupt at line %d: add without task/msg id (refusing to start)", i+1)
			}
			if _, acked := s.tomb[ev.Msg.ID]; acked {
				continue // already acked; never resurrect
			}
			dup := false
			for _, m := range s.steer[ev.TaskID] {
				if m.ID == ev.Msg.ID {
					dup = true
					break
				}
			}
			if dup {
				continue // duplicate add line: id is stable, keep one
			}
			ev.Msg.createdAt = time.Unix(ev.Msg.CreatedUnix, 0)
			// Clock jump backwards makes age negative: keep the
			// message (expiry is a wall-clock contract; a future
			// timestamp must not silently drop a correction).
			if age := s.now().Sub(ev.Msg.createdAt); age > steerExpiry {
				continue
			}
			ev.Msg.State = "queued" // redeliver after restart
			s.steer[ev.TaskID] = append(s.steer[ev.TaskID], ev.Msg)
		case "ack":
			ids := ev.IDs
			if len(ids) == 0 { // legacy ack-all
				for _, m := range s.steer[ev.TaskID] {
					ids = append(ids, m.ID)
				}
			}
			s.ackLocked(ev.TaskID, ids)
			ackUnix := ev.TSUnix
			if ackUnix == 0 {
				ackUnix = s.now().Unix() // legacy log: window from replay
			}
			s.tombstoneLocked(ev.TaskID, ids, ackUnix)
		case "forget":
			delete(s.steer, ev.TaskID)
		default:
			return fmt.Errorf("steer log corrupt at line %d: unknown op %q (refusing to start)", i+1, ev.Op)
		}
	}
	s.pruneLocked()
	if tornTail {
		// Rewrite clean (live set only) so the torn bytes never
		// become a corrupt middle line. Failure here is fatal
		// too: appending after torn bytes would corrupt the log.
		if err := s.compactSteerLogLocked(); err != nil {
			return fmt.Errorf("steer log torn tail cleanup failed: %w", err)
		}
	}
	return nil
}

// validateSteerLog strict-parses log bytes without mutating
// anything (doctor gate). torn=true means only the final line is
// torn (tolerated at startup); any other defect is an error.
func validateSteerLog(data []byte) (torn bool, err error) {
	lines := strings.Split(string(data), "\n")
	last := -1
	for i, ln := range lines {
		if strings.TrimSpace(ln) != "" {
			last = i
		}
	}
	for i, ln := range lines {
		if strings.TrimSpace(ln) == "" {
			continue
		}
		var ev steerLogEvent
		if jerr := json.Unmarshal([]byte(ln), &ev); jerr != nil {
			if i == last {
				return true, nil
			}
			return false, fmt.Errorf("line %d: %v", i+1, jerr)
		}
		switch ev.Op {
		case "add":
			if ev.Msg == nil || ev.Msg.ID == "" || ev.TaskID == "" {
				return false, fmt.Errorf("line %d: add without task/msg id", i+1)
			}
		case "ack", "forget":
		default:
			return false, fmt.Errorf("line %d: unknown op %q", i+1, ev.Op)
		}
	}
	return false, nil
}
