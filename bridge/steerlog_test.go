package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func logStore(t *testing.T, start time.Time) (*ephemeralStore, *time.Time, string) {
	t.Helper()
	s, cur := fakeStore(start)
	s.logPath = filepath.Join(t.TempDir(), "steer.log")
	return s, cur, s.logPath
}

// Fault injection: kill/restart — unacked steer survives replay,
// acked does not come back, delivered redelivers.
func TestSteerLogReplayAfterRestart(t *testing.T) {
	start := time.Unix(1_700_000_000, 0)
	s, _, path := logStore(t, start)
	m1, _, _, err := s.addSteer("task-1", "brain", "IMPORTANT", "go left", "")
	if err != nil {
		t.Fatal(err)
	}
	m2, _, _, err := s.addSteer("task-1", "host", "FYI", "and slow down", "")
	if err != nil {
		t.Fatal(err)
	}
	if got := s.checkSteer("task-1"); len(got) != 2 {
		t.Fatalf("check: %v", got)
	}
	if _, err := s.ackSteer("task-1", []string{m1.ID}, true); err != nil {
		t.Fatal(err)
	}
	// Simulate restart: fresh store, same log.
	s2, _ := fakeStore(start.Add(time.Minute))
	s2.logPath = path
	if err := s2.loadSteerLog(); err != nil {
		t.Fatal(err)
	}
	got := s2.checkSteer("task-1")
	if len(got) != 1 || got[0]["id"] != m2.ID {
		t.Fatalf("only unacked must replay: %v", got)
	}
	if s2.steerPending("task-1") != 1 {
		t.Fatal("pending after replay")
	}
}

// Torn trailing line (power cut mid-append) is skipped, rest loads.
func TestSteerLogTornLineSkipped(t *testing.T) {
	start := time.Unix(1_700_000_000, 0)
	s, _, path := logStore(t, start)
	if _, _, _, err := s.addSteer("task-1", "brain", "IMPORTANT", "x", ""); err != nil {
		t.Fatal(err)
	}
	f, _ := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0600)
	f.WriteString("{\"op\":\"add\",\"task_id\":\"task-1\",\"msg\":{\"id\":\"steer-torn\"")
	f.Close()
	s2, _ := fakeStore(start)
	s2.logPath = path
	if err := s2.loadSteerLog(); err != nil {
		t.Fatal(err)
	}
	if got := s2.checkSteer("task-1"); len(got) != 1 {
		t.Fatalf("torn line skipped, good line kept: %v", got)
	}
}

// Expired messages do not replay; forget purges durably.
func TestSteerLogExpiryAndForget(t *testing.T) {
	start := time.Unix(1_700_000_000, 0)
	s, _, path := logStore(t, start)
	s.addSteer("task-1", "brain", "FYI", "old", "")
	s.addSteer("task-2", "brain", "FYI", "gone", "")
	s.forgetTask("task-2")
	s2, _ := fakeStore(start.Add(25 * time.Hour))
	s2.logPath = path
	if err := s2.loadSteerLog(); err != nil {
		t.Fatal(err)
	}
	if len(s2.checkSteer("task-1")) != 0 || len(s2.checkSteer("task-2")) != 0 {
		t.Fatal("expired/forgotten steer must not replay")
	}
}

// Compaction keeps the log bounded and preserves live messages.
func TestSteerLogCompaction(t *testing.T) {
	start := time.Unix(1_700_000_000, 0)
	s, _, path := logStore(t, start)
	big := strings.Repeat("x", steerMsgMax)
	for i := 0; i < 200; i++ {
		m, _, _, err := s.addSteer("task-1", "brain", "FYI", big, "")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := s.ackSteer("task-1", []string{m.ID}, true); err != nil {
			t.Fatal(err)
		}
	}
	if _, _, _, err := s.addSteer("task-1", "brain", "IMPORTANT", "keep me", ""); err != nil {
		t.Fatal(err)
	}
	st, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if st.Size() > steerLogMax+4096 {
		t.Fatalf("log must stay bounded: %d bytes", st.Size())
	}
	s2, _ := fakeStore(start)
	s2.logPath = path
	if err := s2.loadSteerLog(); err != nil {
		t.Fatal(err)
	}
	got := s2.checkSteer("task-1")
	if len(got) != 1 || got[0]["message"] != "keep me" {
		t.Fatalf("compaction must preserve live steer: %v", got)
	}
}

func TestValidateEnvConfig(t *testing.T) {
	env := map[string]string{"TASKBOARD_PORT": "99999", "TASKBOARD_NO_TSNET": "yes"}
	errs, _ := validateEnvConfig(func(k string) (string, bool) { v, ok := env[k]; return v, ok }, nil)
	if len(errs) != 2 {
		t.Fatalf("bad port + bad bool must error: %v", errs)
	}
	env = map[string]string{"TASKBOARD_PORT": "8931", "TASKBOARD_AGENTS": "laptop"}
	errs, warns := validateEnvConfig(func(k string) (string, bool) { v, ok := env[k]; return v, ok },
		[]string{"TASKBOARD_TYPO=1", "TASKBOARD_TOKEN_LAPTOP=x", "PATH=/bin"})
	if len(errs) != 0 {
		t.Fatalf("valid config must pass: %v", errs)
	}
	if len(warns) != 1 || !strings.Contains(warns[0], "TASKBOARD_TYPO") {
		t.Fatalf("unknown var must warn once: %v", warns)
	}
}
