package main

// Regression tests for the 0.4.3 external code-review fixes:
// addSteer copy semantics, steer capacity rejection (no silent
// eviction / no log resurrection), strict steer-log replay, and
// empty-env revocation of seed delegation rows.

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// addSteer must return a copy: mutating box state via checkSteer
// must not change (or race) the struct the caller already holds.
func TestAddSteerReturnsCopy(t *testing.T) {
	s, _ := fakeStore(time.Unix(1_700_000_000, 0))
	m, _, _, err := s.addSteer("task-1", "brain", "IMPORTANT", "go left", "k1")
	if err != nil {
		t.Fatal(err)
	}
	if m.State != "queued" {
		t.Fatalf("state at return: %q", m.State)
	}
	s.checkSteer("task-1") // flips in-box State to delivered
	if m.State != "queued" {
		t.Fatalf("returned struct mutated by checkSteer: %q (pointer leak)", m.State)
	}
	m2, _, deduped, err := s.addSteer("task-1", "brain", "IMPORTANT", "go left", "k1")
	if err != nil || !deduped {
		t.Fatalf("dedupe retry: deduped=%v err=%v", deduped, err)
	}
	m2.State = "hacked"
	if got := s.checkSteer("task-1"); len(got) != 1 {
		t.Fatalf("box corrupted via returned copy: %v", got)
	}
}

// Over the tracked-task cap, addSteer rejects loudly and queues /
// logs nothing; existing unacked boxes are never evicted, so a
// restart replays exactly the same set (no resurrection, no loss).
func TestSteerCapacityRejectsNotEvicts(t *testing.T) {
	start := time.Unix(1_700_000_000, 0)
	s, _, path := logStore(t, start)
	for i := 0; i < trackedTaskCap; i++ {
		if _, _, _, err := s.addSteer(fmt.Sprintf("task-%d", i), "brain", "FYI", "x", ""); err != nil {
			t.Fatalf("fill %d: %v", i, err)
		}
	}
	if _, _, _, err := s.addSteer("task-overflow", "brain", "IMPORTANT", "urgent", ""); err == nil ||
		!strings.Contains(err.Error(), "NOT queued") {
		t.Fatalf("overflow must reject loudly: err=%v", err)
	}
	// Existing tracked task still accepts (per-task cap separate).
	if _, _, _, err := s.addSteer("task-0", "brain", "FYI", "more", ""); err != nil {
		t.Fatalf("tracked task must still accept: %v", err)
	}
	// Pruning (progress report path) must not evict steer boxes.
	s.reportProgress("task-0", "note", "", -1)
	if s.steerPending("task-1") != 1 {
		t.Fatal("prune evicted an unacked steer box")
	}
	// Restart: exactly the accepted set replays, overflow absent.
	s2, _ := fakeStore(start.Add(time.Minute))
	s2.logPath = path
	if err := s2.loadSteerLog(); err != nil {
		t.Fatal(err)
	}
	if len(s2.steer) != trackedTaskCap {
		t.Fatalf("replayed boxes: %d want %d", len(s2.steer), trackedTaskCap)
	}
	if s2.steerPending("task-overflow") != 0 {
		t.Fatal("rejected correction resurrected from log")
	}
	// Acking one box frees capacity for a new task.
	msgs := s.checkSteer("task-1")
	if _, err := s.ackSteer("task-1", []string{msgs[0]["id"].(string)}, true); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := s.addSteer("task-overflow", "brain", "IMPORTANT", "urgent", ""); err != nil {
		t.Fatalf("after ack frees a box, add must succeed: %v", err)
	}
}

// forgetTask: forget event is durable; a forgotten box never
// replays. Log failure keeps the box and returns an error.
func TestForgetDurableAndErrorSurfaced(t *testing.T) {
	start := time.Unix(1_700_000_000, 0)
	s, _, path := logStore(t, start)
	s.addSteer("task-1", "brain", "FYI", "x", "")
	if err := s.forgetTask("task-1"); err != nil {
		t.Fatal(err)
	}
	s2, _ := fakeStore(start)
	s2.logPath = path
	if err := s2.loadSteerLog(); err != nil {
		t.Fatal(err)
	}
	if s2.steerPending("task-1") != 0 {
		t.Fatal("forgotten steer resurrected")
	}
	// Log path unwritable (a directory): forget must error + keep.
	s3, _ := fakeStore(start)
	s3.logPath = filepath.Join(t.TempDir(), "steer.log")
	s3.addSteer("task-9", "brain", "FYI", "x", "")
	os.Remove(s3.logPath)
	os.Mkdir(s3.logPath, 0700)
	if err := s3.forgetTask("task-9"); err == nil {
		t.Fatal("forget with broken log must return error")
	}
	if s3.steerPending("task-9") != 1 {
		t.Fatal("box must be kept when forget cannot be logged")
	}
}

// Strict replay: corrupt middle line / unknown op / malformed add
// refuse startup; only a torn final line is tolerated (and the
// log is cleaned so it cannot become a corrupt middle line).
func TestSteerLogStrictReplay(t *testing.T) {
	start := time.Unix(1_700_000_000, 0)
	good := `{"op":"add","task_id":"task-1","msg":{"id":"steer-a","from":"brain","level":"FYI","message":"x","ts":"","state":"queued","created_unix":1700000000}}`
	cases := map[string]string{
		"corrupt middle": good + "\n{\"op\":\"add\",BROKEN\n" + good + "\n",
		"unknown op":     good + "\n{\"op\":\"explode\",\"task_id\":\"task-1\"}\n",
		"malformed add":  "{\"op\":\"add\",\"task_id\":\"task-1\"}\n",
	}
	for name, content := range cases {
		s, _ := fakeStore(start)
		s.logPath = filepath.Join(t.TempDir(), "steer.log")
		os.WriteFile(s.logPath, []byte(content), 0600)
		if err := s.loadSteerLog(); err == nil {
			t.Errorf("%s: replay must refuse, got nil", name)
		}
		if _, verr := validateSteerLog([]byte(content)); verr == nil {
			t.Errorf("%s: doctor validation must error", name)
		}
	}
	// Torn tail: tolerated, cleaned, next append+restart clean.
	s, _, path := logStore(t, start)
	s.addSteer("task-1", "brain", "FYI", "keep", "")
	f, _ := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0600)
	f.WriteString("{\"op\":\"add\",\"task_id\":\"task-1\",\"msg\":{\"id\":\"steer-torn\"")
	f.Close()
	s2, _ := fakeStore(start)
	s2.logPath = path
	if err := s2.loadSteerLog(); err != nil {
		t.Fatalf("torn tail must load: %v", err)
	}
	if _, _, _, err := s2.addSteer("task-1", "host", "FYI", "after", ""); err != nil {
		t.Fatal(err)
	}
	s3, _ := fakeStore(start)
	s3.logPath = path
	if err := s3.loadSteerLog(); err != nil {
		t.Fatalf("log must stay clean after torn-tail cleanup + append: %v", err)
	}
	if s3.steerPending("task-1") != 2 {
		t.Fatalf("pending after cleanup: %d", s3.steerPending("task-1"))
	}
	// Unreadable log (directory) refuses.
	s4, _ := fakeStore(start)
	s4.logPath = t.TempDir()
	if err := s4.loadSteerLog(); err == nil {
		t.Fatal("unreadable steer log must refuse startup")
	}
}

// Set-but-empty TASKBOARD_DELEGATE_<ID> revokes even seed rows;
// unset keeps them. Same for steer roles.
func TestEmptyEnvRevokesSeedDelegate(t *testing.T) {
	ids, delegate, steer, err := loadAgentConfig(envFrom(map[string]string{
		"TASKBOARD_DELEGATE_BRAIN": "",
		"TASKBOARD_DELEGATE_HOST":  "worker",
	}))
	if err != nil {
		t.Fatal(err)
	}
	oldIDs, oldMatrix, oldSteer := agentIDs, delegateMatrix, steerAgents
	agentIDs, delegateMatrix, steerAgents = ids, delegate, steer
	defer func() { agentIDs, delegateMatrix, steerAgents = oldIDs, oldMatrix, oldSteer }()
	if canDelegate("brain", "worker") || canDelegate("brain", "coder") {
		t.Error("empty TASKBOARD_DELEGATE_BRAIN must revoke seed row")
	}
	if !canDelegate("coder", "worker") {
		t.Error("unset coder row must keep seed delegation")
	}
	if canDelegate("host", "coder") || !canDelegate("host", "worker") {
		t.Error("host row override broken")
	}
	// Empty steer agents = no steer roles; unset = host+brain.
	_, _, steer2, err := loadAgentConfig(envFrom(map[string]string{
		"TASKBOARD_STEER_AGENTS": "",
	}))
	if err != nil {
		t.Fatal(err)
	}
	if len(steer2) != 0 {
		t.Errorf("empty TASKBOARD_STEER_AGENTS must revoke all: %v", steer2)
	}
}

// Token minimum length (16) enforced alongside placeholder/dup.
func TestTokenMinLength(t *testing.T) {
	for _, id := range agentIDs {
		os.Unsetenv("TASKBOARD_TOKEN_" + strings.ToUpper(id))
		defer os.Unsetenv("TASKBOARD_TOKEN_" + strings.ToUpper(id))
	}
	os.Setenv("TASKBOARD_LEGACY_TOKENS", "0")
	defer os.Unsetenv("TASKBOARD_LEGACY_TOKENS")
	os.Setenv("TASKBOARD_TOKEN_HOST", "short-token-123") // 15 chars
	if err := validateTokens(); err == nil || !strings.Contains(err.Error(), "too short") {
		t.Fatalf("short token must refuse: err=%v", err)
	}
	os.Setenv("TASKBOARD_TOKEN_HOST", "0123456789abcdef") // exactly 16
	if err := validateTokens(); err != nil {
		t.Fatalf("16-char token must pass: %v", err)
	}
}
