package main

import (
	"strings"
	"testing"
	"time"
)

func fakeStore(start time.Time) (*ephemeralStore, *time.Time) {
	cur := start
	s := &ephemeralStore{
		progress: map[string]*progressInfo{},
		steer:    map[string][]*steerMsg{},
		now:      func() time.Time { return cur },
	}
	return s, &cur
}

func TestProgressMergeWindow(t *testing.T) {
	s, cur := fakeStore(time.Unix(1_700_000_000, 0))
	merged, _ := s.reportProgress("task-1", "step 1 done", "step 2", 10)
	if merged {
		t.Fatal("first report must not be merged")
	}
	*cur = cur.Add(10 * time.Second)
	merged, retry := s.reportProgress("task-1", "step 2 done", "", 20)
	if !merged || retry <= 0 || retry > 30 {
		t.Fatalf("inside window: merged=%v retry=%d", merged, retry)
	}
	v := s.progressView("task-1")
	if v["note"] != "step 2 done" || v["percent"] != 20 {
		t.Fatalf("latest note must win: %v", v)
	}
	*cur = cur.Add(31 * time.Second)
	merged, _ = s.reportProgress("task-1", "step 3", "", -1)
	if merged {
		t.Fatal("after window must not be merged")
	}
	if v := s.progressView("task-1"); v["percent"] != 20 {
		t.Fatalf("unset percent must keep previous: %v", v)
	}
	*cur = cur.Add(200 * time.Second)
	if v := s.progressView("task-1"); v["stale"] != true {
		t.Fatalf("old progress must be stale: %v", v)
	}
}

func TestSteerQueueLifecycle(t *testing.T) {
	s, cur := fakeStore(time.Unix(1_700_000_000, 0))
	m, pending, _, err := s.addSteer("task-1", "brain", "IMPORTANT", "use the other API", "")
	if err != nil || pending != 1 {
		t.Fatalf("add: %v pending=%d", err, pending)
	}
	if s.steerPending("task-1") != 1 {
		t.Fatal("pending count")
	}
	msgs := s.checkSteer("task-1")
	if len(msgs) != 1 || msgs[0]["id"] != m.ID {
		t.Fatalf("check: %v", msgs)
	}
	// At-least-once: unacked delivered messages redeliver.
	again := s.checkSteer("task-1")
	if len(again) != 1 || again[0]["redelivered"] != true {
		t.Fatalf("unacked must redeliver: %v", again)
	}
	if n, err := s.ackSteer("task-1", []string{m.ID}, true); err != nil || n != 1 {
		t.Fatalf("ack: %d %v", n, err)
	}
	if got := s.checkSteer("task-1"); len(got) != 0 {
		t.Fatalf("acked must be deleted: %v", got)
	}
	// Queue cap.
	for i := 0; i < steerQueueCap; i++ {
		if _, _, _, err := s.addSteer("task-2", "host", "FYI", "x", ""); err != nil {
			t.Fatal(err)
		}
	}
	if _, _, _, err := s.addSteer("task-2", "host", "FYI", "x", ""); err == nil {
		t.Fatal("queue cap must reject")
	}
	// Expiry prunes.
	*cur = cur.Add(25 * time.Hour)
	if got := s.checkSteer("task-2"); len(got) != 0 {
		t.Fatalf("expired steer must be pruned: %v", got)
	}
	s.forgetTask("task-1")
	if s.progressView("task-1") != nil {
		t.Fatal("forgetTask must drop progress")
	}
}

func TestSteerAndProgressPermissions(t *testing.T) {
	owner := "worker"
	task := &Task{ID: "task-perm", CreatedBy: "brain", Assignee: "worker",
		ClaimedBy: &owner, Status: "working"}
	// Executor cannot steer its own task; creator and host can.
	if _, err := handleSteerTask(task, map[string]interface{}{"message": "x"}, "worker"); err == nil {
		t.Fatal("worker must not steer")
	}
	if _, err := handleSteerTask(task, map[string]interface{}{"message": "go left"}, "brain"); err != nil {
		t.Fatal("creator must steer:", err)
	}
	if _, err := handleSteerTask(task, map[string]interface{}{"message": "go left"}, "host"); err != nil {
		t.Fatal("host steer role must steer:", err)
	}
	if _, err := handleSteerTask(task, map[string]interface{}{"message": strings.Repeat("x", steerMsgMax+1)}, "host"); err == nil {
		t.Fatal("oversize steer must reject")
	}
	if _, err := handleSteerTask(task, map[string]interface{}{"message": "x", "level": "LOUD"}, "host"); err == nil {
		t.Fatal("bad level must reject")
	}
	// Only owner reports / checks.
	if _, err := handleReportProgress(task, map[string]interface{}{"note": "hi"}, "brain"); err == nil {
		t.Fatal("non-owner progress must reject")
	}
	out, err := handleReportProgress(task, map[string]interface{}{"note": "halfway", "percent": float64(50)}, "worker")
	if err != nil {
		t.Fatal(err)
	}
	if out.(map[string]interface{})["steer_pending"].(int) != 2 {
		t.Fatalf("progress reply must surface steer_pending: %v", out)
	}
	if _, err := handleCheckSteer(task, nil, "brain"); err == nil {
		t.Fatal("non-owner check_steer must reject")
	}
	got, err := handleCheckSteer(task, nil, "worker")
	if err != nil || got.(map[string]interface{})["count"].(int) != 2 {
		t.Fatalf("owner check: %v %v", got, err)
	}
	eph.forgetTask(task.ID)
	// Terminal tasks cannot be steered.
	done := &Task{ID: "task-done", CreatedBy: "host", Status: "done"}
	if _, err := handleSteerTask(done, map[string]interface{}{"message": "x"}, "host"); err == nil {
		t.Fatal("terminal steer must reject")
	}
}

func TestFieldCapsCoverSteer(t *testing.T) {
	if err := checkFieldLens(map[string]interface{}{"message": strings.Repeat("x", 2049)}); err == nil {
		t.Fatal("message cap missing")
	}
}
