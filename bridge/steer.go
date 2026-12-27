// Progress reporting + cooperative steering (0.4.0, durable 0.4.1,
// idempotency contract 0.4.2 — see docs/playbook.md).
//
// Executors are headless one-shot processes: there is no live session to
// inject into. So course correction is a mailbox, not an interrupt:
//
//	report_progress  executor posts a milestone note (memory only,
//	                 merged at most once per 30s per task)
//	steer_task       creator / strong-model role drops a correction
//	                 into the task's steer box (memory queue)
//	check_steer      executor reads the box at its next milestone
//	ack_steer        executor marks corrections applied/rejected
//
// Router budget: progress is memory-only and lost on restart by
// design. Steer is durable via an append-only log (steerlog.go):
// at-least-once delivery, ack deletes, 24h expiry. Caps keep the
// footprint trivial (<=256 tasks tracked, <=16 steer msgs per task,
// <=2KiB per message).
package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"time"
)

const (
	progressMinInterval = 30 * time.Second // merge window per task
	progressStaleAfter  = 180 * time.Second
	progressNoteMax     = 1024
	steerMsgMax         = 2048
	steerQueueCap       = 16
	steerExpiry         = 24 * time.Hour
	trackedTaskCap      = 256
	steerTombstoneCap   = 1024 // acked-id dedupe window (24h)
)

type progressInfo struct {
	Note      string
	Next      string
	Percent   int // -1 = unset
	UpdatedAt time.Time
	Reports   int
	Merged    int
}

type steerMsg struct {
	ID          string    `json:"id"`
	From        string    `json:"from"`
	Level       string    `json:"level"` // IMPORTANT|STATUS|FYI
	Message     string    `json:"message"`
	TS          string    `json:"ts"`
	State       string    `json:"state"` // queued|delivered (acked = deleted)
	CreatedUnix int64     `json:"created_unix"`
	createdAt   time.Time `json:"-"`
}

// steerTombstone remembers an acked message id for the dedupe
// window (24h from ack), so a sender retrying steer_task with the
// same idempotency_key after the executor already acked does not
// re-queue a correction that was already applied.
type steerTombstone struct {
	taskID  string
	ackUnix int64
}

// ephemeralStore has its own mutex, always taken AFTER mu (lock
// order in lock.go) and held across steer.log append+fsync: steer
// is rare and consequential, correctness over latency.
type ephemeralStore struct {
	mu       sync.Mutex
	progress map[string]*progressInfo
	steer    map[string][]*steerMsg
	tomb     map[string]steerTombstone // acked id -> tombstone
	now      func() time.Time
	logPath  string // steer.log; "" = durability off
}

var eph = &ephemeralStore{
	progress: map[string]*progressInfo{},
	steer:    map[string][]*steerMsg{},
	tomb:     map[string]steerTombstone{},
	now:      time.Now,
}

// tombstoneLocked records acked ids; caller holds s.mu.
func (s *ephemeralStore) tombstoneLocked(taskID string, ids []string, ackUnix int64) {
	if s.tomb == nil {
		s.tomb = map[string]steerTombstone{}
	}
	for _, id := range ids {
		s.tomb[id] = steerTombstone{taskID: taskID, ackUnix: ackUnix}
	}
	s.pruneTombLocked()
}

func (s *ephemeralStore) pruneTombLocked() {
	cutoff := s.now().Unix() - int64(steerExpiry/time.Second)
	for id, tb := range s.tomb {
		if tb.ackUnix < cutoff {
			delete(s.tomb, id)
		}
	}
	for len(s.tomb) > steerTombstoneCap {
		oldestID, varOldest := "", int64(0)
		for id, tb := range s.tomb {
			if oldestID == "" || tb.ackUnix < varOldest {
				oldestID, varOldest = id, tb.ackUnix
			}
		}
		delete(s.tomb, oldestID)
	}
}

// pruneLocked drops expired steer messages and, when over cap, the
// oldest progress entries (progress is memory-only by design).
// Unacked steer is NEVER evicted here: dropping it silently would
// lose a correction in memory while its add event stayed in
// steer.log, resurrecting it on restart. The tracked-task cap is
// enforced at addSteer as an explicit rejection instead.
// Caller holds s.mu.
func (s *ephemeralStore) pruneLocked() {
	s.pruneTombLocked()
	now := s.now()
	for tid, q := range s.steer {
		kept := q[:0]
		for _, m := range q {
			if now.Sub(m.createdAt) <= steerExpiry {
				kept = append(kept, m)
			}
		}
		if len(kept) == 0 {
			delete(s.steer, tid)
		} else {
			s.steer[tid] = kept
		}
	}
	for len(s.progress) > trackedTaskCap {
		oldestID, varOldest := "", time.Time{}
		for tid, p := range s.progress {
			if oldestID == "" || p.UpdatedAt.Before(varOldest) {
				oldestID, varOldest = tid, p.UpdatedAt
			}
		}
		delete(s.progress, oldestID)
	}

}

// reportProgress records a milestone. Reports inside the merge window
// update the note (latest wins) but are flagged merged so callers can
// back off; nothing is ever written to disk.
func (s *ephemeralStore) reportProgress(taskID, note, next string, percent int) (merged bool, retryAfter int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	p := s.progress[taskID]
	if p == nil {
		p = &progressInfo{Percent: -1}
		s.progress[taskID] = p
	}
	// Clock jump backwards: elapsed goes negative; treat as a fresh
	// report, never a merge window longer than the interval.
	if elapsed := now.Sub(p.UpdatedAt); !p.UpdatedAt.IsZero() && elapsed >= 0 && elapsed < progressMinInterval {
		merged = true
		retryAfter = int((progressMinInterval - elapsed).Seconds()) + 1
		p.Merged++
	}
	p.Note, p.Next = note, next
	if percent >= 0 {
		p.Percent = percent
	}
	p.UpdatedAt = now
	p.Reports++
	s.pruneLocked()
	return merged, retryAfter
}

func (s *ephemeralStore) progressView(taskID string) map[string]interface{} {
	s.mu.Lock()
	defer s.mu.Unlock()
	p := s.progress[taskID]
	if p == nil {
		return nil
	}
	age := int(s.now().Sub(p.UpdatedAt).Seconds())
	if age < 0 {
		age = 0 // wall clock jumped backwards; age is unknown, not negative
	}
	v := map[string]interface{}{
		"note": p.Note, "age_seconds": age,
		"stale": age > int(progressStaleAfter.Seconds()), "reports": p.Reports,
	}
	if p.Next != "" {
		v["next"] = p.Next
	}
	if p.Percent >= 0 {
		v["percent"] = p.Percent
	}
	return v
}

// steerIDForKey derives the stable message id for an idempotency
// key: same (task, sender, key) always maps to the same id, across
// retries and bridge restarts, so duplicates dedupe instead of
// queueing twice. Without a key, ids are random 64-bit and every
// steer_task call is a new message (documented contract).
func steerIDForKey(taskID, from, key string) string {
	sum := sha256.Sum256([]byte(taskID + "|" + from + "|" + key))
	return "steer-" + hex.EncodeToString(sum[:8])
}

// copySteerMsg: addSteer must never hand out a pointer into the
// box — checkSteer mutates State under s.mu, so a caller reading
// the returned struct after addSteer unlocks would race it.
func copySteerMsg(m *steerMsg) *steerMsg { c := *m; return &c }

// addSteer queues a correction. With an idempotency key, a retry
// while the message is still in the box returns the existing
// message (deduped=true, nothing re-logged); a retry after ack,
// inside the 24h dedupe window, returns deduped=true with
// State="acked" and does not re-queue.
func (s *ephemeralStore) addSteer(taskID, from, level, message, idemKey string) (*steerMsg, int, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pruneLocked()
	q := s.steer[taskID]
	id := ""
	if idemKey != "" {
		id = steerIDForKey(taskID, from, idemKey)
		for _, m := range q {
			if m.ID == id {
				return copySteerMsg(m), len(q), true, nil
			}
		}
		if _, acked := s.tomb[id]; acked {
			return &steerMsg{ID: id, From: from, Level: level, State: "acked"}, len(q), true, nil
		}
	}
	if len(q) >= steerQueueCap {
		return nil, len(q), false, fmt.Errorf("steer box full (%d messages); executor must check_steer before more corrections", steerQueueCap)
	}
	if _, tracked := s.steer[taskID]; !tracked && len(s.steer) >= trackedTaskCap {
		// Reject loudly, queue nothing, log nothing: the sender
		// learns the correction was NOT accepted. Evicting some
		// other task's unacked box to make room would silently
		// lose that correction (and resurrect it from the log).
		return nil, 0, false, fmt.Errorf("steer capacity full (%d tasks with unacked corrections); correction NOT queued — executors must ack_steer, or wait for 24h expiry", trackedTaskCap)
	}
	if id == "" {
		id = "steer-" + randomHex(16)
	}
	nowT := s.now()
	m := &steerMsg{
		ID: id, From: from, Level: level,
		Message: message, TS: nowT.Format("2006-01-02T15:04:05-0700"), State: "queued",
		CreatedUnix: nowT.Unix(), createdAt: nowT,
	}
	if err := s.appendSteerLog(steerLogEvent{Op: "add", TaskID: taskID, Msg: m}); err != nil {
		return nil, len(q), false, fmt.Errorf("steer log write failed, correction NOT queued: %w", err)
	}
	s.steer[taskID] = append(q, m)
	return copySteerMsg(m), len(s.steer[taskID]), false, nil
}

// checkSteer returns every unacked message (at-least-once: already
// delivered but unacked messages are returned again; dedupe by id)
// and marks them delivered.
func (s *ephemeralStore) checkSteer(taskID string) []map[string]interface{} {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pruneLocked()
	out := []map[string]interface{}{}
	for _, m := range s.steer[taskID] {
		redelivered := m.State == "delivered"
		m.State = "delivered"
		out = append(out, map[string]interface{}{
			"id": m.ID, "from": m.From, "level": m.Level,
			"message": m.Message, "ts": m.TS, "redelivered": redelivered,
		})
	}
	return out
}

// ackLocked deletes acked messages from the box. Caller holds s.mu.
// applied/rejected is the executor's declaration; either way the
// message is done and never redelivered.
func (s *ephemeralStore) ackLocked(taskID string, ids []string) int {
	want := map[string]bool{}
	for _, id := range ids {
		want[id] = true
	}
	kept := s.steer[taskID][:0]
	n := 0
	for _, m := range s.steer[taskID] {
		if len(ids) == 0 || want[m.ID] {
			n++
			continue
		}
		kept = append(kept, m)
	}
	if len(kept) == 0 {
		delete(s.steer, taskID)
	} else {
		s.steer[taskID] = kept
	}
	return n
}

// ackSteer deletes acked messages and tombstones their ids for
// the dedupe window. Ack timing contract: ack only AFTER the
// correction is applied or consciously rejected — ack is deletion,
// acking on receipt silently downgrades delivery to at-most-once.
// Repeating an ack (same ids, or ack-all on an empty box) is a
// no-op returning 0, never an error, and writes nothing to the log.
func (s *ephemeralStore) ackSteer(taskID string, ids []string, applied bool) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	want := map[string]bool{}
	for _, id := range ids {
		want[id] = true
	}
	matched := []string{}
	for _, m := range s.steer[taskID] {
		if len(ids) == 0 || want[m.ID] {
			matched = append(matched, m.ID)
		}
	}
	if len(matched) == 0 {
		return 0, nil // idempotent repeat ack
	}
	ackUnix := s.now().Unix()
	// Log first, with explicit ids (never "all": replay must
	// tombstone exactly these): if the write fails, keep the
	// messages (they will be redelivered) rather than acking
	// into the void.
	ev := steerLogEvent{Op: "ack", TaskID: taskID, IDs: matched, TSUnix: ackUnix, Applied: &applied}
	if err := s.appendSteerLog(ev); err != nil {
		return 0, fmt.Errorf("steer log write failed, ack NOT recorded: %w", err)
	}
	n := s.ackLocked(taskID, matched)
	s.tombstoneLocked(taskID, matched, ackUnix)
	return n, nil
}

func (s *ephemeralStore) steerPending(taskID string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	n = len(s.steer[taskID]) // every message in the box is unacked
	return n
}

// steerPendingFor counts queued corrections on tasks owned by agent.
func steerPendingFor(db *DB, agent string) int {
	n := 0
	for _, t := range db.Tasks {
		if ownerOf(t) == agent && (t.Status == "claimed" || t.Status == "working") {
			n += eph.steerPending(t.ID)
		}
	}
	return n
}

// forgetTask drops progress and the steer box (terminal task).
// The forget event is appended+fsynced BEFORE the in-memory
// delete; on log failure the box is kept and the error returned,
// so memory and log never disagree and a forgotten correction
// can never resurrect on restart.
func (s *ephemeralStore) forgetTask(taskID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.progress, taskID)
	if len(s.steer[taskID]) > 0 {
		if err := s.appendSteerLog(steerLogEvent{Op: "forget", TaskID: taskID}); err != nil {
			return fmt.Errorf("steer log write failed, forget NOT recorded (box kept): %w", err)
		}
		delete(s.steer, taskID)
	}
	return nil
}

// --- tool handlers (called from callDelegationTool, mu held) ---

func handleReportProgress(t *Task, args map[string]interface{}, agent string) (interface{}, error) {
	if ownerOf(t) != agent {
		return nil, fmt.Errorf("only owner (%s) can report progress", ownerOf(t))
	}
	if t.Status != "claimed" && t.Status != "working" {
		return nil, fmt.Errorf("task not in claimed/working (status %s)", t.Status)
	}
	note := strings.TrimSpace(strArg(args, "note"))
	if note == "" {
		return nil, fmt.Errorf("note required (one line: done what, doing what)")
	}
	if len(note) > progressNoteMax {
		return nil, fmt.Errorf("note too long: %d bytes, max %d", len(note), progressNoteMax)
	}
	next := strArg(args, "next")
	if len(next) > progressNoteMax {
		return nil, fmt.Errorf("next too long: max %d bytes", progressNoteMax)
	}
	percent := -1
	if v, ok := args["percent"].(float64); ok {
		if v < 0 || v > 100 {
			return nil, fmt.Errorf("percent must be 0-100")
		}
		percent = int(v)
	}
	merged, retryAfter := eph.reportProgress(t.ID, note, next, percent)
	touchPresence(agent, "working", t.ID)
	return map[string]interface{}{
		"ok": true, "task": t.ID, "merged": merged,
		"retry_after_seconds": retryAfter,
		"steer_pending":       eph.steerPending(t.ID),
		"hint":                "check_steer at milestones; steer_pending>0 means a correction is waiting",
	}, nil
}

func handleSteerTask(t *Task, args map[string]interface{}, agent string) (interface{}, error) {
	if agent != t.CreatedBy && !canSteerAny(agent) {
		return nil, fmt.Errorf("only creator (%s) or a steer role (%s) can steer this task", t.CreatedBy, strings.Join(steerRoleList(), "/"))
	}
	if terminal(t.Status) {
		return nil, fmt.Errorf("task already %s (terminal); steering cannot change the past, delegate a follow-up", t.Status)
	}
	msg := strings.TrimSpace(strArg(args, "message"))
	if msg == "" {
		return nil, fmt.Errorf("message required (the correction, concretely)")
	}
	if len(msg) > steerMsgMax {
		return nil, fmt.Errorf("message too long: %d bytes, max %d", len(msg), steerMsgMax)
	}
	level := strings.ToUpper(strings.TrimSpace(strArg(args, "level")))
	if level == "" {
		level = "IMPORTANT"
	}
	if level != "IMPORTANT" && level != "STATUS" && level != "FYI" {
		return nil, fmt.Errorf("invalid level %q (IMPORTANT|STATUS|FYI)", level)
	}
	idemKey := strings.TrimSpace(strArg(args, "idempotency_key"))
	if len(idemKey) > 128 {
		return nil, fmt.Errorf("idempotency_key too long: max 128 bytes")
	}
	m, pending, deduped, err := eph.addSteer(t.ID, agent, level, msg, idemKey)
	if err != nil {
		return nil, err
	}
	return map[string]interface{}{
		"queued": m.ID, "task": t.ID, "level": level, "deduped": deduped,
		"state": m.State, "steer_pending": pending, "owner": ownerOf(t),
		"delivery": "at-least-once: executor reads it at its next check_steer milestone and it is redelivered until ack_steer (cooperative, not an interrupt); durable across restarts; pass idempotency_key to make retries safe",
	}, nil
}

func handleCheckSteer(t *Task, args map[string]interface{}, agent string) (interface{}, error) {
	if ownerOf(t) != agent {
		return nil, fmt.Errorf("only owner (%s) can check the steer box", ownerOf(t))
	}
	msgs := eph.checkSteer(t.ID)
	return map[string]interface{}{
		"task": t.ID, "steer": msgs, "count": len(msgs),
		"hint": "dedupe by id (redelivery is normal); apply corrections first, then ack_steer with their ids",
	}, nil
}

func handleAckSteer(t *Task, args map[string]interface{}, agent string) (interface{}, error) {
	if ownerOf(t) != agent {
		return nil, fmt.Errorf("only owner (%s) can ack steer messages", ownerOf(t))
	}
	applied := true
	if b, ok := args["applied"].(bool); ok {
		applied = b
	}
	n, err := eph.ackSteer(t.ID, strListArg(args, "ids"), applied)
	if err != nil {
		return nil, err
	}
	return map[string]interface{}{"task": t.ID, "acked": n, "applied": applied,
		"steer_pending": eph.steerPending(t.ID)}, nil
}

func steerRoleList() []string {
	out := []string{}
	for _, id := range agentIDs {
		if steerAgents[id] {
			out = append(out, id)
		}
	}
	return out
}

var steerTools = []map[string]interface{}{
	{"name": "report_progress", "description": "Owner reports a milestone on a claimed/working task: note (done what, doing what), optional next + percent. Memory-only, merged if faster than 30s/task. Returns steer_pending so you know a correction is waiting.",
		"inputSchema": map[string]interface{}{"type": "object", "properties": map[string]interface{}{
			"task_id": map[string]interface{}{"type": "string"}, "note": map[string]interface{}{"type": "string"},
			"next": map[string]interface{}{"type": "string"}, "percent": map[string]interface{}{"type": "integer"}},
			"required": []string{"task_id", "note"}}},
	{"name": "steer_task", "description": "Course-correct a running task: drop a correction into its steer box. Creator or steer role (default host/brain) only. Cooperative delivery: executor reads it at its next check_steer milestone, not a hard interrupt. level IMPORTANT|STATUS|FYI. Pass idempotency_key (stable per correction) to make retries safe: same key dedupes in-box and for 24h after ack.",
		"inputSchema": map[string]interface{}{"type": "object", "properties": map[string]interface{}{
			"task_id": map[string]interface{}{"type": "string"}, "message": map[string]interface{}{"type": "string"},
			"level":           map[string]interface{}{"type": "string", "enum": []string{"IMPORTANT", "STATUS", "FYI"}},
			"idempotency_key": map[string]interface{}{"type": "string"}},
			"required": []string{"task_id", "message"}}},
	{"name": "check_steer", "description": "Owner reads queued steer corrections for a task (marks them delivered). Call at every milestone, and whenever report_progress/heartbeat shows steer_pending>0.",
		"inputSchema": map[string]interface{}{"type": "object", "properties": map[string]interface{}{
			"task_id": map[string]interface{}{"type": "string"}},
			"required": []string{"task_id"}}},
	{"name": "ack_steer", "description": "Owner acknowledges steer messages AFTER applying or consciously rejecting them (ack = deletion; acking on receipt loses the correction). applied=true (default) or false if rejected with reason in your next progress note. Omit ids to ack all in box. Repeat acks are harmless no-ops.",
		"inputSchema": map[string]interface{}{"type": "object", "properties": map[string]interface{}{
			"task_id": map[string]interface{}{"type": "string"},
			"ids":     map[string]interface{}{"type": "array", "items": map[string]interface{}{"type": "string"}},
			"applied": map[string]interface{}{"type": "boolean"}},
			"required": []string{"task_id"}}},
}

// taskView renders a task plus its ephemeral progress/steer state for
// get_task, without persisting either.
func taskView(t *Task) map[string]interface{} {
	b, _ := json.Marshal(t)
	out := map[string]interface{}{}
	json.Unmarshal(b, &out)
	if pv := eph.progressView(t.ID); pv != nil {
		out["progress"] = pv
	}
	out["steer_pending"] = eph.steerPending(t.ID)
	return out
}
