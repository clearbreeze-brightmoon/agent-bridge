package main

// Regression tests for 0.4.6: crypto/rand ids (64-bit task id),
// heartbeat honest save errors, blocked handoff refused, instant
// CPU sampler math, doctor env schema for limits/CPU breaker.

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestRandomHexLengthAndUniqueness(t *testing.T) {
	for _, n := range []int{6, 8, 16, 32} {
		s := randomHex(n)
		if len(s) != n {
			t.Fatalf("randomHex(%d) len=%d (%q)", n, len(s), s)
		}
		for _, c := range s {
			if !strings.ContainsRune("0123456789abcdef", c) {
				t.Fatalf("randomHex(%d)=%q non-hex", n, s)
			}
		}
	}
	seen := map[string]bool{}
	for i := 0; i < 2000; i++ {
		s := randomHex(16)
		if seen[s] {
			t.Fatalf("duplicate randomHex(16) %q within 2000 draws", s)
		}
		seen[s] = true
	}
}

func TestTaskID64Bit(t *testing.T) {
	withTempDB(t)
	db := &DB{Tasks: []*Task{}}
	out, err := createTaskLocked(db, map[string]interface{}{
		"assignee": "worker", "title": "t", "instructions": "i",
		"expected_output": "e",
	}, "host", "delegate")
	if err != nil {
		t.Fatal(err)
	}
	id := out.(map[string]interface{})["created"].(string)
	if !strings.HasPrefix(id, "task-") || len(id) != len("task-")+16 {
		t.Fatalf("task id %q, want task- + 16 hex (64-bit)", id)
	}
}

func TestHeartbeatRenewSaveErrorHonest(t *testing.T) {
	path := withTempDB(t)
	dir := filepath.Dir(path)
	db := &DB{Tasks: []*Task{{
		ID: "task-hb", Assignee: "worker", Status: "claimed",
		LeaseExpiresUnix: 9999999999,
	}}}
	if err := saveDB(db); err != nil {
		t.Fatal(err)
	}
	// Occupy saveDB's tmp path with a directory: load still works,
	// the atomic write must fail (chmod would not stop root).
	if err := os.Mkdir(filepath.Join(dir, "tasks.json.tmp"), 0o700); err != nil {
		t.Fatal(err)
	}
	out, err := callDelegationTool("heartbeat",
		map[string]interface{}{"task_id": "task-hb"}, "worker")
	if err != nil {
		t.Fatal(err)
	}
	m := out.(map[string]interface{})
	if m["lease_renewed"] != false {
		t.Fatalf("lease_renewed=%v on failed save, want false", m["lease_renewed"])
	}
	if s, _ := m["lease_renew_error"].(string); s == "" {
		t.Fatalf("lease_renew_error missing on failed save: %v", m)
	}
}

func TestBlockedHandoffRefused(t *testing.T) {
	withTempDB(t)
	db := &DB{Tasks: []*Task{{
		ID: "task-blocked", Assignee: "worker", Status: "blocked",
	}}}
	if err := saveDB(db); err != nil {
		t.Fatal(err)
	}
	_, err := callDelegationTool("handoff_task",
		map[string]interface{}{"task_id": "task-blocked", "to_agent": "coder"}, "worker")
	if err == nil || !strings.Contains(err.Error(), "blocked") {
		t.Fatalf("blocked handoff err=%v, want refusal mentioning blocked", err)
	}
}

func TestCPUStatParseAndBusy(t *testing.T) {
	// user nice system idle iowait irq softirq steal ...
	total, idle, ok := parseCPUStat("cpu  100 0 100 800 0 0 0 0 0 0")
	if !ok || total != 1000 || idle != 800 {
		t.Fatalf("parse = %d/%d ok=%v, want 1000/800", total, idle, ok)
	}
	// Next sample: +180 busy, +20 idle over 200 jiffies = 90% busy.
	pct, ok := cpuBusyBetween(1000, 800, 1200, 820)
	if !ok || pct < 89.9 || pct > 90.1 {
		t.Fatalf("busy=%v ok=%v, want ~90", pct, ok)
	}
	if _, _, ok := parseCPUStat("cpu0 1 2 3 4 5 6 7"); ok {
		t.Fatal("per-core line must not parse as aggregate")
	}
	if _, ok := cpuBusyBetween(1000, 800, 1000, 800); ok {
		t.Fatal("zero delta must be not-ok")
	}
	// Live sampler: first call seeds or returns a sane percent.
	if pct, ok := cpuBusyPct(); ok && (pct < 0 || pct > 100) {
		t.Fatalf("live cpuBusyPct=%v out of range", pct)
	}
}

func TestDoctorLimitsAndCPUEnv(t *testing.T) {
	env := map[string]string{
		"TASKBOARD_MAX_ATTEMPTS": "3", "TASKBOARD_MAX_DEPTH": "3",
		"TASKBOARD_MAX_HOPS": "5", "TASKBOARD_MAX_REJECTS": "3",
		"TASKBOARD_CPU_SLOW_PCT": "85", "TASKBOARD_CPU_PAUSE_PCT": "95",
	}
	lookup := func(k string) (string, bool) { v, ok := env[k]; return v, ok }
	var environ []string
	for k, v := range env {
		environ = append(environ, k+"="+v)
	}
	errs, warns := validateEnvConfig(lookup, environ)
	for _, w := range warns {
		if strings.Contains(w, "unknown env var") {
			t.Fatalf("known var flagged unknown: %s", w)
		}
	}
	if len(errs) != 0 {
		t.Fatalf("valid limits/CPU env errors: %v", errs)
	}
	env["TASKBOARD_MAX_DEPTH"] = "0"
	env["TASKBOARD_CPU_PAUSE_PCT"] = "150"
	errs, _ = validateEnvConfig(lookup, environ)
	if len(errs) < 2 {
		t.Fatalf("invalid values not rejected: %v", errs)
	}
}
