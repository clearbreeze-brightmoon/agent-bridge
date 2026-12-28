// Taskboard delegation layer: per-agent identity, graded delegation (duty boundaries,
// not hierarchy), delegate/handoff/ask, two-gate acceptance
// (verify data + creator acceptance), claim/lease/fencing, presence,
// append-only task_events with long-poll wake (wait_tasks).
//
// Roles:
//
//	host     host: organizes requirements, relays/dispatches, summarizes
//	           and reports to the user; temporary center while brain
//	           is absent. May delegate to anyone.
//	brain brain: deep work/thinking. Peer of host, not above.
//	           May delegate to coder/worker.
//	coder      secondary brain. May delegate to worker.
//	worker  execution. No delegation; handoff/ask allowed (peer).
//	server       server programs. No delegation; handoff/ask allowed.
//
// Router-first guardrails unchanged (see files.go + procd init).
package main

import (
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"fmt"
	"log"
	"os"
	"strings"
	"sync"
	"time"
)

// agentIDs / delegateMatrix / steerAgents come from env config (agents.go).

// legacyTokensEnabled: TASKBOARD_LEGACY_TOKENS defaults to 1 for
// compatibility (S-03). When rotating tokens, set it to 0 AND delete
// TASKBOARD_ADMIN_TOKEN / TASKBOARD_AGENT_TOKEN from env, otherwise the
// old values remain valid aliases and rotation is a no-op.
func legacyTokensEnabled() bool {
	v := os.Getenv("TASKBOARD_LEGACY_TOKENS")
	return v != "0" && !strings.EqualFold(v, "false")
}

func agentTokens() map[string]string {
	m := map[string]string{}
	for _, id := range agentIDs {
		if v := os.Getenv("TASKBOARD_TOKEN_" + strings.ToUpper(id)); v != "" {
			m[id] = v
		}
	}
	if legacyTokensEnabled() {
		// Legacy migration: admin = host, agent = worker.
		if _, ok := m["host"]; !ok && adminToken != "" {
			m["host"] = adminToken
		}
		if _, ok := m["worker"]; !ok && agentToken != "" {
			m["worker"] = agentToken
		}
	}
	return m
}

func agentOfToken(token string) string {
	if token == "" {
		return ""
	}
	for id, tok := range agentTokens() {
		if subtle.ConstantTimeCompare([]byte(token), []byte(tok)) == 1 {
			return id
		}
	}
	if legacyTokensEnabled() {
		// Legacy tokens stay valid as aliases during migration.
		if adminToken != "" && subtle.ConstantTimeCompare([]byte(token), []byte(adminToken)) == 1 {
			return "host"
		}
		if agentToken != "" && subtle.ConstantTimeCompare([]byte(token), []byte(agentToken)) == 1 {
			return "worker"
		}
	}
	return ""
}

// isPlaceholderToken reports whether a token is an unedited example
// value from .env.example / docs. Shipping one means anyone who has
// read the public repo knows the credential, so startup/doctor refuse.
func isPlaceholderToken(tok string) bool {
	t := strings.ToLower(strings.TrimSpace(tok))
	if t == "" {
		return false
	}
	for _, p := range []string{
		"replace-with", "replace_with", "changeme", "change-me",
		"placeholder", "your-token", "your_token", "example-token",
		"example_token", "todo", "xxxx", "<", "insert-", "fill-in",
	} {
		if strings.Contains(t, p) {
			return true
		}
	}
	switch t {
	case "token", "secret", "password", "test", "demo", "default":
		return true
	}
	return false
}

// validateTokens refuses startup when the same token value is configured
// for two different agents (identity would be random, S-03), or when a
// token is still an example placeholder. The same value as a legacy
// alias of the SAME agent is allowed (legacy token aliases may reuse
// the same value that way).
func validateTokens() error {
	seen := map[string]string{} // token value -> agent
	add := func(agent, tok, label string) error {
		if tok == "" {
			return nil
		}
		if isPlaceholderToken(tok) {
			return fmt.Errorf("placeholder token: %s is still an example value; generate a random token (openssl rand -hex 32)", label)
		}
		if len(tok) < 16 {
			return fmt.Errorf("token too short: %s is %d chars, minimum 16; generate a random token (openssl rand -hex 32)", label, len(tok))
		}
		if prev, ok := seen[tok]; ok && prev != agent {
			return fmt.Errorf("duplicate token value: %s maps to %s but the same value is already configured for %s; each agent needs its own token", label, agent, prev)
		}
		seen[tok] = agent
		return nil
	}
	for _, id := range agentIDs {
		if err := add(id, os.Getenv("TASKBOARD_TOKEN_"+strings.ToUpper(id)), "TASKBOARD_TOKEN_"+strings.ToUpper(id)); err != nil {
			return err
		}
	}
	if legacyTokensEnabled() {
		if err := add("host", adminToken, "TASKBOARD_ADMIN_TOKEN"); err != nil {
			return err
		}
		if err := add("worker", agentToken, "TASKBOARD_AGENT_TOKEN"); err != nil {
			return err
		}
	}
	return nil
}

// Field length caps (S-06). Generous for real work, small enough that a
// single call cannot bloat tasks.json / events. Bytes, not runes.
var fieldMaxLen = map[string]int{
	"title": 512, "instructions": 32768, "constraints": 8192,
	"expected_output": 8192, "acceptance": 8192, "question": 8192,
	"answer": 16384, "result": 32768, "evidence": 16384,
	"unfinished": 8192, "feedback": 8192, "note": 4096,
	"status_message": 4096, "priority": 64, "filename": 255,
	"sha256": 128, "task_id": 128, "parent_id": 128, "file_id": 128,
	"message": 2048, "next": 1024, "level": 16, "idempotency_key": 128,
}

func checkFieldLens(args map[string]interface{}) error {
	for k, max := range fieldMaxLen {
		if s, ok := args[k].(string); ok && len(s) > max {
			return fmt.Errorf("field %s too long: %d bytes, max %d (relay large content via upload_file)", k, len(s), max)
		}
	}
	if v, ok := args["verify"].([]interface{}); ok {
		if len(v) > 50 {
			return fmt.Errorf("verify list too long: %d items, max 50", len(v))
		}
		for _, x := range v {
			if s, ok := x.(string); ok && len(s) > 2048 {
				return fmt.Errorf("verify command too long: %d bytes, max 2048", len(s))
			}
		}
	}
	for _, k := range []string{"verify_result", "review"} {
		if v, ok := args[k].(map[string]interface{}); ok {
			n := 0
			for key, val := range v {
				n += len(key)
				if s, ok := val.(string); ok {
					n += len(s)
				}
			}
			if n > 16384 {
				return fmt.Errorf("field %s too large (max ~16KiB of text)", k)
			}
		}
	}
	return nil
}

// wait_tasks concurrency cap (S-06): per agent 2, global 16.
var (
	waitMu       sync.Mutex
	waitPerAgent = map[string]int{}
	waitGlobal   int
)

func acquireWait(agent string) bool {
	waitMu.Lock()
	defer waitMu.Unlock()
	if waitPerAgent[agent] >= 2 || waitGlobal >= 16 {
		return false
	}
	waitPerAgent[agent]++
	waitGlobal++
	return true
}

func releaseWait(agent string) {
	waitMu.Lock()
	defer waitMu.Unlock()
	if waitPerAgent[agent] > 0 {
		waitPerAgent[agent]--
	}
	if waitGlobal > 0 {
		waitGlobal--
	}
}

type Attempt struct {
	Agent     string `json:"agent"`
	ClaimedAt string `json:"claimed_at"`
	Outcome   string `json:"outcome,omitempty"` // submitted|lease_expired|rejected|handoff
	EndedAt   string `json:"ended_at,omitempty"`
}

type Event struct {
	Seq     int64  `json:"seq"`
	TS      string `json:"ts"`
	TaskID  string `json:"task_id,omitempty"`
	Type    string `json:"type"`
	Actor   string `json:"actor"`
	To      string `json:"to,omitempty"`
	Status  string `json:"status,omitempty"`
	Message string `json:"message,omitempty"`
}

var (
	leaseSeconds = envInt64("TASKBOARD_LEASE_SECONDS", 900) // 15 min
	maxAttempts  = int(envInt64("TASKBOARD_MAX_ATTEMPTS", 3))
	maxDepth     = int(envInt64("TASKBOARD_MAX_DEPTH", 3))
	maxHops      = int(envInt64("TASKBOARD_MAX_HOPS", 5))
	maxRejects   = int(envInt64("TASKBOARD_MAX_REJECTS", 3))
	presenceMu   sync.Mutex
	presence     = map[string]*presenceInfo{}
	eventCap     = 1000
)

type presenceInfo struct {
	LastSeen time.Time
	Status   string
	TaskID   string
}

func touchPresence(agent, status, taskID string) {
	presenceMu.Lock()
	defer presenceMu.Unlock()
	p := presence[agent]
	if p == nil {
		p = &presenceInfo{}
		presence[agent] = p
	}
	p.LastSeen = time.Now()
	if status != "" {
		p.Status = status
	}
	if taskID != "" {
		p.TaskID = taskID
	}
}

func addEvent(db *DB, taskID, typ, actor, to, status, msg string) {
	if len(msg) > 1024 { // events are capped by count; cap bytes too (S-06)
		msg = msg[:1024]
	}
	db.Seq++
	db.Events = append(db.Events, &Event{
		Seq: db.Seq, TS: now(), TaskID: taskID, Type: typ,
		Actor: actor, To: to, Status: status, Message: msg,
	})
	if len(db.Events) > eventCap {
		db.Events = db.Events[len(db.Events)-eventCap:]
	}
}

func fencingToken(taskID string, epoch int) string {
	mac := hmac.New(sha256.New, fileSecret())
	fmt.Fprintf(mac, "fence|%s|%d", taskID, epoch)
	return hex.EncodeToString(mac.Sum(nil))[:24]
}

func findTask(db *DB, id string) *Task {
	for _, t := range db.Tasks {
		if t.ID == id {
			return t
		}
	}
	return nil
}

func ownerOf(t *Task) string {
	if t.ClaimedBy != nil && *t.ClaimedBy != "" {
		return *t.ClaimedBy
	}
	return t.Assignee
}

func terminal(status string) bool {
	switch status {
	case "done", "failed", "rejected", "canceled", "dead":
		return true
	}
	return false
}

// reapExpiredLocked returns lease-expired claimed/working tasks to pending,
// or to dead when attempts are exhausted. Caller holds mu.
func reapExpiredLocked(db *DB) bool {
	return reapExpiredAt(db, time.Now().Unix())
}

// reapExpiredAt is the clock-injectable core. Lease expiry is a
// wall-clock contract: a forward jump reaps leases early (fencing
// tokens protect the old owner from submitting), a backward jump
// extends them. Neither corrupts the ledger.
func reapExpiredAt(db *DB, nowU int64) bool {
	changed := false
	for _, t := range db.Tasks {
		if (t.Status != "claimed" && t.Status != "working") || t.LeaseExpiresUnix == 0 {
			continue
		}
		if nowU <= t.LeaseExpiresUnix {
			continue
		}
		prev := ownerOf(t)
		if n := len(t.Attempts); n > 0 && t.Attempts[n-1].Outcome == "" {
			t.Attempts[n-1].Outcome = "lease_expired"
			t.Attempts[n-1].EndedAt = now()
		}
		t.ClaimedBy = nil
		t.ClaimedAt = nil
		t.LeaseExpiresUnix = 0
		t.Epoch++
		if len(t.Attempts) >= maxAttempts {
			t.Status = "dead"
			t.StatusMessage = "attempts exhausted (lease expired)"
			addEvent(db, t.ID, "dead", "board", t.CreatedBy, t.Status, "lease expired, attempts exhausted")
		} else {
			t.Status = "pending"
			t.StatusMessage = "lease expired, returned to queue"
			addEvent(db, t.ID, "lease_expired", "board", t.Assignee, t.Status, "previous owner "+prev)
		}
		changed = true
	}
	return changed
}

func strListArg(args map[string]interface{}, key string) []string {
	out := []string{}
	switch v := args[key].(type) {
	case []interface{}:
		for _, x := range v {
			if s, ok := x.(string); ok && s != "" {
				out = append(out, s)
			}
		}
	case string:
		if v != "" {
			out = append(out, v)
		}
	}
	return out
}

func mapArg(args map[string]interface{}, key string) map[string]interface{} {
	if v, ok := args[key].(map[string]interface{}); ok {
		return v
	}
	return nil
}

// createTaskLocked implements delegate (create_task / delegate_task) and
// ask_agent (kind=ask, any agent may ask any peer).
func createTaskLocked(db *DB, args map[string]interface{}, agent, kind string) (interface{}, error) {
	assignee := strArg(args, "assignee")
	if kind == "ask" && assignee == "" {
		assignee = strArg(args, "to_agent")
	}
	if !knownAgent(assignee) {
		return nil, fmt.Errorf("unknown assignee %q (known: %s)", assignee, strings.Join(agentIDs, "/"))
	}
	if kind == "delegate" && !canDelegate(agent, assignee) {
		return nil, fmt.Errorf("%s may not delegate to %s (duty boundary)", agent, assignee)
	}
	if kind == "ask" && assignee == agent {
		return nil, fmt.Errorf("cannot ask yourself")
	}
	expected := strArg(args, "expected_output")
	if expected == "" {
		expected = strArg(args, "acceptance")
	}
	if expected == "" && kind == "ask" {
		expected = "a direct answer to the question, with evidence if applicable"
	}
	if expected == "" {
		return nil, fmt.Errorf("expected_output is required (what counts as done, verifiable)")
	}
	depth := 0
	parentID := strArg(args, "parent_id")
	if parentID != "" {
		p := findTask(db, parentID)
		if p == nil {
			return nil, fmt.Errorf("parent task not found: %s", parentID)
		}
		depth = p.Depth + 1
		if depth > maxDepth {
			return nil, fmt.Errorf("depth limit %d exceeded", maxDepth)
		}
	}
	title := strArg(args, "title")
	instructions := strArg(args, "instructions")
	if kind == "ask" {
		if instructions == "" {
			instructions = strArg(args, "question")
		}
		if title == "" {
			title = "ask: " + instructions
			if len(title) > 80 {
				title = title[:80]
			}
		}
	}
	if title == "" || instructions == "" {
		return nil, fmt.Errorf("title and instructions are required")
	}
	// 64-bit random id (0.4.6, was 32-bit) with collision retry:
	// findTask returns the first match, so a duplicate id would
	// silently alias two tasks.
	taskID := ""
	for i := 0; i < 100 && taskID == ""; i++ {
		if cand := "task-" + randomHex(16); findTask(db, cand) == nil {
			taskID = cand
		}
	}
	if taskID == "" {
		return nil, fmt.Errorf("could not mint a unique task id")
	}
	t := &Task{
		ID: taskID, Title: title, Assignee: assignee,
		Instructions: instructions, Constraints: strArg(args, "constraints"),
		Acceptance: strArg(args, "acceptance"), ExpectedOutput: expected,
		Verify: strListArg(args, "verify"), ParentID: parentID, Depth: depth,
		Kind: kind, CreatedBy: agent, Status: "pending", CreatedAt: now(),
		Priority: strArg(args, "priority"),
	}
	if t.Acceptance == "" {
		t.Acceptance = expected
	}
	db.Tasks = append(db.Tasks, t)
	addEvent(db, t.ID, "created", agent, assignee, t.Status, title)
	if err := saveDB(db); err != nil {
		return nil, err
	}
	return map[string]interface{}{
		"created": t.ID, "title": t.Title, "assignee": assignee,
		"kind": kind, "depth": depth, "status": t.Status,
	}, nil
}

func checkFencing(t *Task, args map[string]interface{}, required bool) error {
	tok := strArg(args, "fencing_token")
	if tok == "" {
		if required {
			return fmt.Errorf("fencing_token required (returned by claim_task)")
		}
		return nil
	}
	if subtle.ConstantTimeCompare([]byte(tok), []byte(fencingToken(t.ID, t.Epoch))) != 1 {
		return fmt.Errorf("stale fencing_token: lease was reclaimed or handed off")
	}
	return nil
}

// callDelegationTool handles all delegation tools. Caller holds mu (except wait_tasks,
// handled in callTool before locking).
func callDelegationTool(name string, args map[string]interface{}, agent string) (interface{}, error) {
	db, err := loadDB()
	if err != nil {
		return nil, err
	}
	if reapExpiredLocked(db) {
		saveDB(db)
	}
	switch name {
	case "create_task", "delegate_task":
		return createTaskLocked(db, args, agent, "delegate")
	case "ask_agent":
		return createTaskLocked(db, args, agent, "ask")
	case "list_tasks":
		out := []map[string]interface{}{}
		for _, t := range db.Tasks {
			if s := strArg(args, "status"); s != "" && t.Status != s && !(s == "submitted" && t.Status == "pending") {
				continue
			}
			if a := strArg(args, "assignee"); a != "" && t.Assignee != a {
				continue
			}
			if c := strArg(args, "created_by"); c != "" && t.CreatedBy != c {
				continue
			}
			row := map[string]interface{}{
				"id": t.ID, "title": t.Title, "assignee": t.Assignee,
				"created_by": t.CreatedBy, "kind": t.Kind, "status": t.Status,
				"parent_id": t.ParentID, "depth": t.Depth, "hop_count": t.HopCount,
				"reject_count": t.RejectCount, "escalated": t.Escalated,
				"attempts": len(t.Attempts), "created_at": t.CreatedAt,
			}
			if pv := eph.progressView(t.ID); pv != nil {
				row["progress"] = pv
			}
			if n := eph.steerPending(t.ID); n > 0 {
				row["steer_pending"] = n
			}
			out = append(out, row)
		}
		return map[string]interface{}{"tasks": out, "seq": db.Seq}, nil
	case "list_agents":
		presenceMu.Lock()
		defer presenceMu.Unlock()
		out := []map[string]interface{}{}
		for _, id := range agentIDs {
			state := "offline"
			last := ""
			status := ""
			if p := presence[id]; p != nil {
				last = p.LastSeen.Format("2006-01-02T15:04:05-0700")
				status = p.Status
				switch age := time.Since(p.LastSeen); {
				case age < 60*time.Second:
					state = "online"
				case age < 5*time.Minute:
					state = "away"
				}
			}
			out = append(out, map[string]interface{}{
				"agent": id, "presence": state, "last_seen": last, "status": status,
				"can_delegate_to": delegateTargets(id), "can_steer": canSteerAny(id),
			})
		}
		return map[string]interface{}{"agents": out}, nil
	case "heartbeat":
		touchPresence(agent, strArg(args, "status"), strArg(args, "task_id"))
		renewed := false
		renewErr := ""
		if tid := strArg(args, "task_id"); tid != "" {
			if t := findTask(db, tid); t != nil && ownerOf(t) == agent &&
				(t.Status == "claimed" || t.Status == "working") {
				prev := t.LeaseExpiresUnix
				t.LeaseExpiresUnix = time.Now().Unix() + leaseSeconds
				// Report honestly (0.4.6): a failed save means the
				// lease was NOT renewed on disk; claiming otherwise
				// lets the executor work into a reaped lease.
				if err := saveDB(db); err != nil {
					t.LeaseExpiresUnix = prev
					renewErr = err.Error()
				} else {
					renewed = true
				}
			}
		}
		pending := 0
		for _, t := range db.Tasks {
			if t.Assignee == agent && t.Status == "pending" {
				pending++
			}
			if t.HandoffTo == agent && t.Status == "handoff_pending" {
				pending++
			}
		}
		out := map[string]interface{}{
			"ok": true, "agent": agent, "lease_renewed": renewed,
			"pending_for_you": pending, "seq": db.Seq, "steer_pending": steerPendingFor(db, agent),
		}
		if renewErr != "" {
			out["lease_renew_error"] = renewErr
		}
		return out, nil
	}

	t := findTask(db, strArg(args, "task_id"))
	if t == nil {
		return nil, fmt.Errorf("task not found: %s", strArg(args, "task_id"))
	}
	save := func() error { return saveDB(db) }
	switch name {
	case "report_progress":
		return handleReportProgress(t, args, agent)
	case "steer_task":
		return handleSteerTask(t, args, agent)
	case "check_steer":
		return handleCheckSteer(t, args, agent)
	case "ack_steer":
		return handleAckSteer(t, args, agent)
	case "get_task":
		return taskView(t), nil
	case "claim_task":
		// Only pending is claimable (S-08): blocked/input_required/
		// auth_required/in_review/handoff/terminal must go through
		// their own gates (requeue, provide_input, ack_handoff...).
		// Sole exception: owner re-claim of claimed/working = renew
		// (also how the owner picks up the new fencing_token after
		// a reject).
		if t.Status == "claimed" || t.Status == "working" {
			if ownerOf(t) == agent {
				t.LeaseExpiresUnix = time.Now().Unix() + leaseSeconds
				if err := save(); err != nil {
					return nil, err
				}
				return claimReply(t), nil
			}
			return nil, fmt.Errorf("already claimed by %s", ownerOf(t))
		}
		if t.Status != "pending" {
			return nil, fmt.Errorf("task not claimable in status %s (only pending; blocked/dead need requeue_task, input_required needs provide_input)", t.Status)
		}
		if t.Assignee != "" && t.Assignee != "pool" && t.Assignee != agent {
			return nil, fmt.Errorf("task assigned to %s, not %s (handoff first if needed)", t.Assignee, agent)
		}
		ts := now()
		t.Status = "claimed"
		t.ClaimedBy = &agent
		t.ClaimedAt = &ts
		t.Assignee = agent
		t.Epoch++
		t.LeaseExpiresUnix = time.Now().Unix() + leaseSeconds
		t.Attempts = append(t.Attempts, Attempt{Agent: agent, ClaimedAt: ts})
		addEvent(db, t.ID, "claimed", agent, t.CreatedBy, t.Status, "")
		touchPresence(agent, "working", t.ID)
		if err := save(); err != nil {
			return nil, err
		}
		return claimReply(t), nil
	case "renew_lease":
		if ownerOf(t) != agent {
			return nil, fmt.Errorf("not owner (owner %s)", ownerOf(t))
		}
		if err := checkFencing(t, args, false); err != nil {
			return nil, err
		}
		t.LeaseExpiresUnix = time.Now().Unix() + leaseSeconds
		if t.Status == "claimed" {
			t.Status = "working"
		}
		touchPresence(agent, "working", t.ID)
		if err := save(); err != nil {
			return nil, err
		}
		return map[string]interface{}{"renewed": t.ID, "lease_expires_unix": t.LeaseExpiresUnix}, nil
	case "handoff_task":
		to := strArg(args, "to_agent")
		if !knownAgent(to) {
			return nil, fmt.Errorf("unknown to_agent %q", to)
		}
		if to == agent {
			return nil, fmt.Errorf("cannot handoff to yourself")
		}
		if ownerOf(t) != agent && agent != "host" {
			return nil, fmt.Errorf("only owner (%s) or host can handoff", ownerOf(t))
		}
		// blocked included (0.4.6): it is not terminal(), so handoff
		// used to resurrect a blocked task to pending via ack,
		// bypassing the host/creator-only requeue gate.
		if terminal(t.Status) || t.Status == "in_review" || t.Status == "handoff_pending" || t.Status == "blocked" {
			return nil, fmt.Errorf("cannot handoff task in status %s", t.Status)
		}
		if t.HopCount >= maxHops {
			return nil, fmt.Errorf("hop limit %d reached; escalate to host/user", maxHops)
		}
		t.PrevStatus = t.Status
		t.Status = "handoff_pending"
		t.HandoffFrom = agent
		t.HandoffTo = to
		t.HandoffNote = strArg(args, "note")
		addEvent(db, t.ID, "handoff_offered", agent, to, t.Status, t.HandoffNote)
		if err := save(); err != nil {
			return nil, err
		}
		return map[string]interface{}{"handoff_pending": t.ID, "to": to, "hop_count": t.HopCount}, nil
	case "ack_handoff":
		if t.Status != "handoff_pending" {
			return nil, fmt.Errorf("task not in handoff_pending (status %s)", t.Status)
		}
		if t.HandoffTo != agent {
			return nil, fmt.Errorf("handoff addressed to %s, not %s", t.HandoffTo, agent)
		}
		if b, ok := args["accept"].(bool); ok && !b {
			t.Status = t.PrevStatus
			if t.Status == "" {
				t.Status = "pending"
			}
			addEvent(db, t.ID, "handoff_declined", agent, t.HandoffFrom, t.Status, strArg(args, "note"))
			t.HandoffTo, t.HandoffFrom = "", ""
			if err := save(); err != nil {
				return nil, err
			}
			return map[string]interface{}{"declined": t.ID, "status": t.Status}, nil
		}
		from := t.HandoffFrom
		t.HopCount++
		t.Assignee = agent
		t.ClaimedBy = nil
		t.ClaimedAt = nil
		t.LeaseExpiresUnix = 0
		t.Epoch++
		t.Status = "pending"
		t.HandoffTo, t.HandoffFrom = "", ""
		if n := len(t.Attempts); n > 0 && t.Attempts[n-1].Outcome == "" {
			t.Attempts[n-1].Outcome = "handoff"
			t.Attempts[n-1].EndedAt = now()
		}
		addEvent(db, t.ID, "handoff_accepted", agent, from, t.Status, "")
		if err := save(); err != nil {
			return nil, err
		}
		return map[string]interface{}{"accepted": t.ID, "assignee": agent, "hop_count": t.HopCount, "status": t.Status}, nil
	case "request_input":
		if ownerOf(t) != agent {
			return nil, fmt.Errorf("only owner can request input")
		}
		if t.Status != "claimed" && t.Status != "working" {
			return nil, fmt.Errorf("task not in claimed/working (status %s)", t.Status)
		}
		if err := checkFencing(t, args, true); err != nil {
			return nil, err
		}
		q := strArg(args, "question")
		if q == "" {
			return nil, fmt.Errorf("question required")
		}
		t.PrevStatus = t.Status
		if strArg(args, "kind") == "auth" {
			t.Status = "auth_required"
		} else {
			t.Status = "input_required"
		}
		t.Question = q
		addEvent(db, t.ID, "input_required", agent, t.CreatedBy, t.Status, q)
		if err := save(); err != nil {
			return nil, err
		}
		return map[string]interface{}{"task": t.ID, "status": t.Status}, nil
	case "provide_input":
		if t.Status != "input_required" && t.Status != "auth_required" {
			return nil, fmt.Errorf("task not waiting for input (status %s)", t.Status)
		}
		if agent != t.CreatedBy && agent != "host" {
			return nil, fmt.Errorf("only creator (%s) or host can provide input", t.CreatedBy)
		}
		t.Answer = strArg(args, "answer")
		t.Status = t.PrevStatus
		if t.Status == "" || t.Status == "input_required" || t.Status == "auth_required" {
			t.Status = "claimed"
		}
		t.LeaseExpiresUnix = time.Now().Unix() + leaseSeconds
		addEvent(db, t.ID, "input_provided", agent, ownerOf(t), t.Status, "")
		if err := save(); err != nil {
			return nil, err
		}
		return map[string]interface{}{"task": t.ID, "status": t.Status}, nil
	case "submit_result":
		if ownerOf(t) != agent {
			return nil, fmt.Errorf("not owner (owner %s)", ownerOf(t))
		}
		if err := checkFencing(t, args, true); err != nil {
			return nil, err
		}
		// Only claimed/working may submit (S-02): no overwriting an
		// in_review submission, no submitting a pending/blocked task.
		// Reject returns the task to claimed, so resubmission works.
		if t.Status != "claimed" && t.Status != "working" {
			return nil, fmt.Errorf("task not in claimed/working (status %s); claim first, in_review cannot be overwritten", t.Status)
		}
		if strings.TrimSpace(strArg(args, "result")) == "" || strings.TrimSpace(strArg(args, "evidence")) == "" {
			return nil, fmt.Errorf("result and evidence must both be non-empty (evidence = verifiable proof: file paths, command output, numbers)")
		}
		t.Result = map[string]interface{}{
			"agent": agent, "result": strArg(args, "result"),
			"evidence": strArg(args, "evidence"), "unfinished": strArg(args, "unfinished"),
			"submitted_at": now(),
		}
		if v := mapArg(args, "verify_result"); v != nil {
			t.VerifyResult = v
		}
		if v := mapArg(args, "review"); v != nil {
			t.Review = v
		}
		t.Receipt = t.Result
		t.Status = "in_review"
		t.LeaseExpiresUnix = 0
		if n := len(t.Attempts); n > 0 && t.Attempts[n-1].Outcome == "" {
			t.Attempts[n-1].Outcome = "submitted"
			t.Attempts[n-1].EndedAt = now()
		}
		addEvent(db, t.ID, "submitted", agent, t.CreatedBy, t.Status, strArg(args, "result"))
		if err := save(); err != nil {
			return nil, err
		}
		return map[string]interface{}{"submitted": t.ID, "status": t.Status, "next": "creator accept_task/reject_task"}, nil
	case "submit_receipt": // legacy compat, gates enforced since 0.4.5
		// No longer a bypass: owner only, fencing_token required,
		// claimed/working only, and "done" routes to in_review for
		// creator acceptance like submit_result. blocked/failed
		// remain direct (they claim no success). Host closes tasks
		// via cancel_task, not by receipting others' work.
		if ownerOf(t) != agent {
			return nil, fmt.Errorf("not owner (owner %s); only the owner can submit_receipt", ownerOf(t))
		}
		if err := checkFencing(t, args, true); err != nil {
			return nil, err
		}
		if t.Status != "claimed" && t.Status != "working" {
			return nil, fmt.Errorf("task not in claimed/working (status %s); claim first", t.Status)
		}
		st := strArg(args, "status")
		if st != "done" && st != "blocked" && st != "failed" {
			return nil, fmt.Errorf("invalid status %q (must be done|blocked|failed)", st)
		}
		if strings.TrimSpace(strArg(args, "result")) == "" || strings.TrimSpace(strArg(args, "evidence")) == "" {
			return nil, fmt.Errorf("result and evidence must both be non-empty")
		}
		if st == "done" {
			st = "in_review"
		}
		t.Status = st
		if terminal(st) {
			if err := eph.forgetTask(t.ID); err != nil {
				log.Printf("forget steer %s: %v", t.ID, err)
			}
		}
		if n := len(t.Attempts); n > 0 && t.Attempts[n-1].Outcome == "" {
			t.Attempts[n-1].Outcome = "submitted"
			t.Attempts[n-1].EndedAt = now()
		}
		t.Receipt = map[string]interface{}{
			"agent": agent, "result": strArg(args, "result"),
			"evidence": strArg(args, "evidence"), "unfinished": strArg(args, "unfinished"),
			"submitted_at": now(),
		}
		t.Result = t.Receipt
		t.LeaseExpiresUnix = 0
		addEvent(db, t.ID, "receipt", agent, t.CreatedBy, t.Status, strArg(args, "result"))
		if err := save(); err != nil {
			return nil, err
		}
		return map[string]interface{}{"submitted": t.ID, "status": t.Status}, nil
	case "accept_task":
		if agent != t.CreatedBy && agent != "host" {
			return nil, fmt.Errorf("only creator (%s) or host can accept", t.CreatedBy)
		}
		if t.Status != "in_review" {
			return nil, fmt.Errorf("task not in_review (status %s)", t.Status)
		}
		// Gate 1: verify (deterministic checks, run on the executing machine side).
		if len(t.Verify) > 0 {
			passed, _ := t.VerifyResult["passed"].(bool)
			if !passed {
				return nil, fmt.Errorf("verify gate not passed: task has verify commands %v, submit verify_result{passed:true} first", t.Verify)
			}
		}
		// Gate 2: review verdict (creator acceptance; see README).
		if verdict, _ := t.Review["verdict"].(string); verdict == "block" {
			return nil, fmt.Errorf("review gate blocked: verdict=block, fix and resubmit")
		}
		t.Status = "done"
		if err := eph.forgetTask(t.ID); err != nil {
			log.Printf("forget steer %s: %v", t.ID, err)
		}
		t.StatusMessage = strArg(args, "note")
		addEvent(db, t.ID, "accepted", agent, ownerOf(t), t.Status, t.StatusMessage)
		if err := save(); err != nil {
			return nil, err
		}
		return map[string]interface{}{"accepted": t.ID, "status": t.Status}, nil
	case "reject_task":
		if agent != t.CreatedBy && agent != "host" {
			return nil, fmt.Errorf("only creator (%s) or host can reject", t.CreatedBy)
		}
		if t.Status != "in_review" {
			return nil, fmt.Errorf("task not in_review (status %s)", t.Status)
		}
		feedback := strArg(args, "feedback")
		if feedback == "" {
			return nil, fmt.Errorf("feedback required")
		}
		t.RejectCount++
		t.StatusMessage = feedback
		if t.RejectCount >= maxRejects {
			t.Escalated = true
			t.Status = "blocked"
			addEvent(db, t.ID, "escalated", agent, "host", t.Status,
				fmt.Sprintf("reject limit %d reached: %s", maxRejects, feedback))
		} else {
			t.Status = "claimed"
			t.LeaseExpiresUnix = time.Now().Unix() + leaseSeconds
			t.Epoch++
			addEvent(db, t.ID, "rejected", agent, ownerOf(t), t.Status, feedback)
		}
		if err := save(); err != nil {
			return nil, err
		}
		return map[string]interface{}{
			"rejected": t.ID, "status": t.Status, "reject_count": t.RejectCount,
			"escalated": t.Escalated, "fencing_token": fencingToken(t.ID, t.Epoch),
		}, nil
	case "cancel_task":
		if agent != t.CreatedBy && agent != "host" {
			return nil, fmt.Errorf("only creator (%s) or host can cancel", t.CreatedBy)
		}
		if terminal(t.Status) {
			return nil, fmt.Errorf("task already %s", t.Status)
		}
		t.Status = "canceled"
		if err := eph.forgetTask(t.ID); err != nil {
			log.Printf("forget steer %s: %v", t.ID, err)
		}
		t.LeaseExpiresUnix = 0
		addEvent(db, t.ID, "canceled", agent, ownerOf(t), t.Status, strArg(args, "note"))
		if err := save(); err != nil {
			return nil, err
		}
		return map[string]interface{}{"canceled": t.ID}, nil
	case "requeue_task":
		if agent != "host" && agent != t.CreatedBy {
			return nil, fmt.Errorf("only host or creator can requeue")
		}
		if t.Status != "dead" && t.Status != "blocked" && t.Status != "failed" {
			return nil, fmt.Errorf("task not dead/blocked/failed (status %s)", t.Status)
		}
		t.Status = "pending"
		t.ClaimedBy, t.ClaimedAt = nil, nil
		t.LeaseExpiresUnix = 0
		t.Epoch++
		t.Escalated = false
		t.RejectCount = 0
		// Fresh start (S-08): clear attempts (else a revived dead task
		// dies again on first lease expiry) and all result-class
		// residue (else a stale verify pass could be reused).
		t.Attempts = nil
		t.Result, t.Receipt, t.VerifyResult, t.Review = nil, nil, nil, nil
		t.Question, t.Answer, t.StatusMessage = "", "", ""
		t.HandoffFrom, t.HandoffTo, t.HandoffNote, t.PrevStatus = "", "", "", ""
		addEvent(db, t.ID, "requeued", agent, t.Assignee, t.Status, "")
		if err := save(); err != nil {
			return nil, err
		}
		return map[string]interface{}{"requeued": t.ID, "status": t.Status}, nil
	}
	return nil, fmt.Errorf("unknown tool: %s", name)
}

func delegateTargets(from string) []string {
	out := []string{}
	for _, to := range agentIDs {
		if canDelegate(from, to) {
			out = append(out, to)
		}
	}
	return out
}

func claimReply(t *Task) map[string]interface{} {
	return map[string]interface{}{
		"claimed": t.ID, "title": t.Title, "instructions": t.Instructions,
		"constraints": t.Constraints, "acceptance": t.Acceptance,
		"expected_output": t.ExpectedOutput, "verify": t.Verify,
		"parent_id": t.ParentID, "depth": t.Depth, "kind": t.Kind,
		"fencing_token":      fencingToken(t.ID, t.Epoch),
		"lease_expires_unix": t.LeaseExpiresUnix,
		"lease_seconds":      leaseSeconds, "steer_pending": eph.steerPending(t.ID),
		"milestone_hint": "report_progress at milestones; check_steer whenever steer_pending>0",
	}
}

// waitTasks long-polls for events relevant to the caller. Runs WITHOUT mu
// held. Wake-up is event-driven (0.4.5): saveDB broadcasts on a
// channel and waiters select on it, so an idle waiter costs one
// cached loadDB per 5s safety tick (lease reaping + external-edit
// detection) instead of a full ledger re-read+checksum every
// 700ms, and event latency drops from ~350ms average to ~0.
func waitTasks(args map[string]interface{}, agent string) (interface{}, error) {
	cursor := numArg(args, "cursor")
	timeout := numArg(args, "timeout_seconds")
	if timeout <= 0 {
		timeout = 25
	}
	if timeout > 120 {
		timeout = 120
	}
	deadline := time.Now().Add(time.Duration(timeout) * time.Second)
	touchPresence(agent, "waiting", "")
	for {
		// Capture the broadcast channel BEFORE checking, so a save
		// landing during the check still wakes us immediately.
		changed := ledgerChanged()
		mu.Lock()
		db, err := loadDB()
		if err == nil && reapExpiredLocked(db) {
			saveDB(db)
		}
		mu.Unlock()
		if err != nil {
			return nil, err
		}
		events := []map[string]interface{}{}
		maxSeq := cursor
		for _, e := range db.Events {
			if e.Seq <= cursor {
				continue
			}
			if e.Seq > maxSeq {
				maxSeq = e.Seq
			}
			relevant := e.To == agent || e.Actor == agent || agent == "host"
			if !relevant && e.TaskID != "" {
				if t := findTask(db, e.TaskID); t != nil &&
					(t.Assignee == agent || t.CreatedBy == agent || ownerOf(t) == agent) {
					relevant = true
				}
			}
			if relevant {
				events = append(events, map[string]interface{}{
					"seq": e.Seq, "ts": e.TS, "task_id": e.TaskID, "type": e.Type,
					"actor": e.Actor, "to": e.To, "status": e.Status, "message": e.Message,
				})
			}
		}
		// Also surface currently-pending work for caller (wake after restart).
		pending := []map[string]interface{}{}
		for _, t := range db.Tasks {
			if (t.Assignee == agent && t.Status == "pending") ||
				(t.HandoffTo == agent && t.Status == "handoff_pending") {
				pending = append(pending, map[string]interface{}{
					"id": t.ID, "title": t.Title, "status": t.Status, "created_by": t.CreatedBy,
				})
			}
		}
		if len(events) > 0 || time.Now().After(deadline) {
			return map[string]interface{}{
				"events": events, "cursor": maxSeq, "pending_for_you": pending,
				"timed_out": len(events) == 0,
			}, nil
		}
		wait := time.Until(deadline)
		if wait > 5*time.Second {
			wait = 5 * time.Second // safety tick: reap leases, notice external edits
		}
		select {
		case <-changed:
		case <-time.After(wait):
		}
	}
}

var delegationTools = []map[string]interface{}{
	{"name": "delegate_task", "description": "Delegate a task (creator keeps control, accepts/rejects result). Duty boundaries: host->anyone, brain->coder/worker, coder->worker. expected_output required; verify = deterministic check commands run on the executing machine side (gate 1).",
		"inputSchema": map[string]interface{}{"type": "object", "properties": map[string]interface{}{
			"title": map[string]interface{}{"type": "string"}, "assignee": map[string]interface{}{"type": "string", "enum": agentIDs},
			"instructions": map[string]interface{}{"type": "string"}, "constraints": map[string]interface{}{"type": "string"},
			"expected_output": map[string]interface{}{"type": "string"}, "acceptance": map[string]interface{}{"type": "string"},
			"verify":    map[string]interface{}{"type": "array", "items": map[string]interface{}{"type": "string"}},
			"parent_id": map[string]interface{}{"type": "string"}, "priority": map[string]interface{}{"type": "string"}},
			"required": []string{"title", "assignee", "instructions", "expected_output"}}},
	{"name": "ask_agent", "description": "Ask a peer a question without transferring ownership. Creates a lightweight child task; any agent may ask any peer.",
		"inputSchema": map[string]interface{}{"type": "object", "properties": map[string]interface{}{
			"to_agent": map[string]interface{}{"type": "string", "enum": agentIDs},
			"question": map[string]interface{}{"type": "string"}, "parent_id": map[string]interface{}{"type": "string"}},
			"required": []string{"to_agent", "question"}}},
	{"name": "handoff_task", "description": "Offer ownership transfer to a peer (equal handoff). Recipient must ack_handoff; hop limit 5.",
		"inputSchema": map[string]interface{}{"type": "object", "properties": map[string]interface{}{
			"task_id": map[string]interface{}{"type": "string"}, "to_agent": map[string]interface{}{"type": "string", "enum": agentIDs},
			"note": map[string]interface{}{"type": "string"}},
			"required": []string{"task_id", "to_agent"}}},
	{"name": "ack_handoff", "description": "Accept (accept=true) or decline a handoff addressed to you.",
		"inputSchema": map[string]interface{}{"type": "object", "properties": map[string]interface{}{
			"task_id": map[string]interface{}{"type": "string"}, "accept": map[string]interface{}{"type": "boolean"},
			"note": map[string]interface{}{"type": "string"}},
			"required": []string{"task_id"}}},
	{"name": "submit_result", "description": "Submit result for acceptance (status -> in_review). Requires fencing_token from claim_task. Include verify_result{passed,checks} if task has verify commands, and review{verdict:pass|block} if independently reviewed.",
		"inputSchema": map[string]interface{}{"type": "object", "properties": map[string]interface{}{
			"task_id": map[string]interface{}{"type": "string"}, "fencing_token": map[string]interface{}{"type": "string"},
			"result": map[string]interface{}{"type": "string"}, "evidence": map[string]interface{}{"type": "string"},
			"unfinished":    map[string]interface{}{"type": "string"},
			"verify_result": map[string]interface{}{"type": "object"}, "review": map[string]interface{}{"type": "object"}},
			"required": []string{"task_id", "fencing_token", "result", "evidence"}}},
	{"name": "accept_task", "description": "Creator accepts an in_review task. Blocked if verify gate not passed or review verdict=block.",
		"inputSchema": map[string]interface{}{"type": "object", "properties": map[string]interface{}{
			"task_id": map[string]interface{}{"type": "string"}, "note": map[string]interface{}{"type": "string"}},
			"required": []string{"task_id"}}},
	{"name": "reject_task", "description": "Creator rejects an in_review task with feedback; back to claimed. Owner must claim_task again (re-claim) to pick up the new fencing_token before resubmitting. 3 rejects -> blocked + escalated.",
		"inputSchema": map[string]interface{}{"type": "object", "properties": map[string]interface{}{
			"task_id": map[string]interface{}{"type": "string"}, "feedback": map[string]interface{}{"type": "string"}},
			"required": []string{"task_id", "feedback"}}},
	{"name": "request_input", "description": "Owner pauses a claimed/working task: input_required (need info) or auth_required (kind=auth, needs human approval). Requires fencing_token from claim_task.",
		"inputSchema": map[string]interface{}{"type": "object", "properties": map[string]interface{}{
			"task_id": map[string]interface{}{"type": "string"}, "question": map[string]interface{}{"type": "string"},
			"fencing_token": map[string]interface{}{"type": "string"},
			"kind":          map[string]interface{}{"type": "string", "enum": []string{"info", "auth"}}},
			"required": []string{"task_id", "question", "fencing_token"}}},
	{"name": "provide_input", "description": "Creator/host answers a request_input; task resumes.",
		"inputSchema": map[string]interface{}{"type": "object", "properties": map[string]interface{}{
			"task_id": map[string]interface{}{"type": "string"}, "answer": map[string]interface{}{"type": "string"}},
			"required": []string{"task_id", "answer"}}},
	{"name": "heartbeat", "description": "Presence heartbeat; optionally renews lease of task_id you own. Returns pending count + seq cursor.",
		"inputSchema": map[string]interface{}{"type": "object", "properties": map[string]interface{}{
			"status": map[string]interface{}{"type": "string"}, "task_id": map[string]interface{}{"type": "string"}}}},
	{"name": "renew_lease", "description": "Renew your 15-min lease on a claimed/working task.",
		"inputSchema": map[string]interface{}{"type": "object", "properties": map[string]interface{}{
			"task_id": map[string]interface{}{"type": "string"}, "fencing_token": map[string]interface{}{"type": "string"}},
			"required": []string{"task_id"}}},
	{"name": "wait_tasks", "description": "Long-poll wake: wait up to timeout_seconds (max 120) for events relevant to you after cursor seq. Returns events, new cursor, pending_for_you. Watchers/agents loop on this.",
		"inputSchema": map[string]interface{}{"type": "object", "properties": map[string]interface{}{
			"cursor": map[string]interface{}{"type": "integer"}, "timeout_seconds": map[string]interface{}{"type": "integer"}}}},
	{"name": "list_agents", "description": "Agent roster with presence (online/away/offline) and delegation targets.",
		"inputSchema": map[string]interface{}{"type": "object", "properties": map[string]interface{}{}}},
	{"name": "cancel_task", "description": "Creator/host cancels a non-terminal task.",
		"inputSchema": map[string]interface{}{"type": "object", "properties": map[string]interface{}{
			"task_id": map[string]interface{}{"type": "string"}, "note": map[string]interface{}{"type": "string"}},
			"required": []string{"task_id"}}},
	{"name": "requeue_task", "description": "Host/creator requeues a dead/blocked/failed task to pending.",
		"inputSchema": map[string]interface{}{"type": "object", "properties": map[string]interface{}{
			"task_id": map[string]interface{}{"type": "string"}},
			"required": []string{"task_id"}}},
}
