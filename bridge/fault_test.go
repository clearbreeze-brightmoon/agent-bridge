package main

// Fault injection (0.4.2): two-generation backup + checksum,
// disk-full / read-only filesystem, wall-clock jumps, steer
// idempotency contract, single-instance lock, concurrent hammer
// (meaningful under `go test -race`, which CI now runs).

import (
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func saveTask(t *testing.T, id string) {
	t.Helper()
	if err := saveDB(&DB{Tasks: []*Task{{ID: id, Status: "pending"}}}); err != nil {
		t.Fatal(err)
	}
}

func TestTwoGenerationRotationAndChecksum(t *testing.T) {
	withTempDB(t)
	saveTask(t, "a")
	saveTask(t, "b")
	saveTask(t, "c")
	for path, want := range map[string]string{dbPath: "c", bakPath(): "b", bak2Path(): "a"} {
		db, _, err := readLedgerFile(path)
		if err != nil || db.Tasks[0].ID != want {
			t.Fatalf("%s: want %s got %v %+v", path, want, err, db)
		}
		if db.Checksum == "" || db.Gen == 0 {
			t.Fatalf("%s: checksum/gen must be stamped", path)
		}
	}
	// Corrupt main AND .bak: .bak2 is the last line of defense.
	os.WriteFile(dbPath, []byte("{torn"), 0600)
	os.WriteFile(bakPath(), []byte("{torn"), 0600)
	db, err := loadDB()
	if err != nil || db.Tasks[0].ID != "a" {
		t.Fatalf("must fall back to bak2: %v %+v", err, db)
	}
	if state, _, _, err := checkLedger(); err != nil || state != "main" {
		t.Fatalf("restored ledger must probe as main: %s %v", state, err)
	}
}

// A torn write that still parses as JSON must be caught by the
// checksum, and a hand edit invalidates it the same way.
func TestChecksumCatchesParseableCorruption(t *testing.T) {
	withTempDB(t)
	saveTask(t, "good")
	// Receipt with floats/nesting: checksum must round-trip.
	db := &DB{Tasks: []*Task{{ID: "newer", Status: "pending",
		Receipt: map[string]interface{}{"score": 1e6, "nested": map[string]interface{}{"x": 0.1}}}}}
	if err := saveDB(db); err != nil {
		t.Fatal(err)
	}
	if _, err := loadDB(); err != nil {
		t.Fatal("float receipt must verify:", err)
	}
	raw := mustRead(t, dbPath)
	tampered := strings.Replace(string(raw), `"newer"`, `"hacked"`, 1)
	if tampered == string(raw) {
		t.Fatal("tamper setup failed")
	}
	os.WriteFile(dbPath, []byte(tampered), 0600)
	if _, err := parseDB([]byte(tampered)); err == nil || !strings.Contains(err.Error(), "checksum") {
		t.Fatalf("tampered ledger must fail checksum: %v", err)
	}
	got, err := loadDB()
	if err != nil || got.Tasks[0].ID != "good" {
		t.Fatalf("must fall back to backup: %v %+v", err, got)
	}
}

// Legacy ledger (pre-0.4.2, no checksum/gen) loads; next save stamps.
func TestLegacyLedgerWithoutChecksum(t *testing.T) {
	withTempDB(t)
	os.WriteFile(dbPath, []byte(`{"tasks":[{"id":"old","title":"","assignee":"worker","instructions":"","constraints":"","acceptance":"","status":"pending","created_at":"","claimed_by":null,"claimed_at":null,"receipt":null}]}`), 0600)
	db, err := loadDB()
	if err != nil || db.Tasks[0].ID != "old" {
		t.Fatalf("legacy load: %v %+v", err, db)
	}
	if err := saveDB(db); err != nil {
		t.Fatal(err)
	}
	if db.Checksum == "" || db.Gen != 1 {
		t.Fatalf("save must stamp checksum/gen: %+v", db)
	}
}

// Disk full: tmp write hits ENOSPC (/dev/full), old ledger intact.
func TestDiskFullSaveLeavesLedgerIntact(t *testing.T) {
	withTempDB(t)
	saveTask(t, "safe")
	if err := os.Symlink("/dev/full", dbPath+".tmp"); err != nil {
		t.Skip("no /dev/full:", err)
	}
	if err := saveDB(&DB{Tasks: []*Task{{ID: "lost", Status: "pending"}}}); err == nil {
		t.Fatal("disk-full save must error, not report success")
	}
	os.Remove(dbPath + ".tmp")
	db, err := loadDB()
	if err != nil || db.Tasks[0].ID != "safe" {
		t.Fatalf("previous ledger must survive disk-full: %v %+v", err, db)
	}
}

// Read-only filesystem: save errors, nothing half-written.
// (chmod variant skipped as root, which ignores mode bits.)
func TestReadOnlyFilesystemSaveErrors(t *testing.T) {
	old := dbPath
	dbPath = "/proc/taskboard-ro-test/tasks.json"
	t.Cleanup(func() { dbPath = old })
	if err := saveDB(&DB{Tasks: []*Task{{ID: "x", Status: "pending"}}}); err == nil {
		t.Fatal("save on read-only fs must error")
	}
	if os.Geteuid() != 0 {
		dir := t.TempDir()
		dbPath = filepath.Join(dir, "tasks.json")
		saveTask(t, "safe")
		os.Chmod(dir, 0500)
		defer os.Chmod(dir, 0700)
		if err := saveDB(&DB{Tasks: []*Task{{ID: "y", Status: "pending"}}}); err == nil {
			t.Fatal("save in read-only dir must error")
		}
		os.Chmod(dir, 0700)
		db, err := loadDB()
		if err != nil || db.Tasks[0].ID != "safe" {
			t.Fatalf("ledger must survive read-only save: %v %+v", err, db)
		}
	}
}

// Steer log on a full disk: add fails loudly and queues nothing;
// ack fails and the message is retained for redelivery.
func TestSteerLogDiskFull(t *testing.T) {
	start := time.Unix(1_700_000_000, 0)
	s, _ := fakeStore(start)
	s.logPath = "/dev/full"
	if _, _, _, err := s.addSteer("task-1", "brain", "IMPORTANT", "x", ""); err == nil {
		t.Fatal("add with full steer log must error")
	}
	if s.steerPending("task-1") != 0 {
		t.Fatal("failed add must not queue")
	}
	s.logPath = filepath.Join(t.TempDir(), "steer.log")
	m, _, _, err := s.addSteer("task-1", "brain", "IMPORTANT", "x", "")
	if err != nil {
		t.Fatal(err)
	}
	s.logPath = "/dev/full"
	if _, err := s.ackSteer("task-1", []string{m.ID}, true); err == nil {
		t.Fatal("ack with full steer log must error")
	}
	if s.steerPending("task-1") != 1 {
		t.Fatal("failed ack must retain the message")
	}
}

// Steer idempotency contract: stable id per key, dedupe in-box,
// dedupe after ack (24h window), across restart and compaction;
// repeat ack is a no-op; no key = new message every time.
func TestSteerIdempotencyContract(t *testing.T) {
	start := time.Unix(1_700_000_000, 0)
	s, cur, path := logStore(t, start)
	m1, _, deduped, err := s.addSteer("task-1", "brain", "IMPORTANT", "go left", "corr-1")
	if err != nil || deduped {
		t.Fatalf("first add: %v deduped=%v", err, deduped)
	}
	m2, pending, deduped, err := s.addSteer("task-1", "brain", "IMPORTANT", "go left", "corr-1")
	if err != nil || !deduped || m2.ID != m1.ID || pending != 1 {
		t.Fatalf("retry in-box must dedupe: %v %v %v %d", err, deduped, m2, pending)
	}
	// Same key, different sender = different correction.
	if _, _, deduped, _ := s.addSteer("task-1", "host", "FYI", "go left", "corr-1"); deduped {
		t.Fatal("different sender must not dedupe")
	}
	// No key = always new.
	a, _, _, _ := s.addSteer("task-1", "brain", "FYI", "same text", "")
	b, _, _, _ := s.addSteer("task-1", "brain", "FYI", "same text", "")
	if a.ID == b.ID {
		t.Fatal("keyless steers must get distinct ids")
	}
	if len(a.ID) < len("steer-")+16 {
		t.Fatalf("random id too short: %s", a.ID)
	}
	// Ack, then retry: deduped as acked, not re-queued.
	if n, err := s.ackSteer("task-1", []string{m1.ID}, true); err != nil || n != 1 {
		t.Fatalf("ack: %v %d", err, n)
	}
	if n, err := s.ackSteer("task-1", []string{m1.ID}, true); err != nil || n != 0 {
		t.Fatalf("repeat ack must be no-op 0: %v %d", err, n)
	}
	m3, _, deduped, err := s.addSteer("task-1", "brain", "IMPORTANT", "go left", "corr-1")
	if err != nil || !deduped || m3.State != "acked" {
		t.Fatalf("retry after ack must dedupe as acked: %v %v %+v", err, deduped, m3)
	}
	// Across restart: tombstone replays from the log.
	s2, _ := fakeStore(start.Add(time.Minute))
	s2.logPath = path
	if err := s2.loadSteerLog(); err != nil {
		t.Fatal(err)
	}
	if _, _, deduped, _ := s2.addSteer("task-1", "brain", "IMPORTANT", "go left", "corr-1"); !deduped {
		t.Fatal("dedupe window must survive restart")
	}
	// After the 24h window the key may be reused.
	*cur = start.Add(25 * time.Hour)
	if _, _, deduped, _ := s.addSteer("task-1", "brain", "IMPORTANT", "go left again", "corr-1"); deduped {
		t.Fatal("key reuse after dedupe window must queue anew")
	}
}

// Compaction must preserve tombstones (dedupe window not shortened).
func TestSteerCompactionPreservesTombstones(t *testing.T) {
	start := time.Unix(1_700_000_000, 0)
	s, _, path := logStore(t, start)
	m, _, _, _ := s.addSteer("task-1", "brain", "IMPORTANT", "x", "k1")
	s.ackSteer("task-1", []string{m.ID}, true)
	big := strings.Repeat("x", steerMsgMax)
	for i := 0; i < 200; i++ { // force compaction
		mm, _, _, err := s.addSteer("task-1", "brain", "FYI", big, "")
		if err != nil {
			t.Fatal(err)
		}
		s.ackSteer("task-1", []string{mm.ID}, true)
	}
	s2, _ := fakeStore(start)
	s2.logPath = path
	if err := s2.loadSteerLog(); err != nil {
		t.Fatal(err)
	}
	if _, _, deduped, _ := s2.addSteer("task-1", "brain", "IMPORTANT", "x", "k1"); !deduped {
		t.Fatal("tombstone must survive compaction + restart")
	}
}

// Wall-clock jumps: forward expires steer/leases, backward must
// not drop corrections, merge progress weirdly, or show negative age.
func TestClockJumps(t *testing.T) {
	start := time.Unix(1_700_000_000, 0)
	s, cur := fakeStore(start)
	s.addSteer("task-1", "brain", "IMPORTANT", "x", "")
	s.reportProgress("task-1", "step 1", "", 10)
	*cur = start.Add(-48 * time.Hour) // jump backwards
	if got := s.checkSteer("task-1"); len(got) != 1 {
		t.Fatalf("backward jump must not expire steer: %v", got)
	}
	if merged, _ := s.reportProgress("task-1", "step 2", "", 20); merged {
		t.Fatal("backward jump must not merge progress")
	}
	if age := s.progressView("task-1")["age_seconds"].(int); age < 0 {
		t.Fatalf("age must clamp at 0, got %d", age)
	}
	*cur = start.Add(25 * time.Hour) // jump forwards past expiry
	if got := s.checkSteer("task-1"); len(got) != 0 {
		t.Fatalf("forward jump past 24h must expire steer: %v", got)
	}
	// Lease reap: forward jump reaps, backward does not.
	owner := "worker"
	db := &DB{Tasks: []*Task{{ID: "t", Status: "working", Assignee: owner,
		ClaimedBy: &owner, LeaseExpiresUnix: start.Unix() + 900}}}
	if reapExpiredAt(db, start.Unix()-3600) {
		t.Fatal("backward jump must not reap a live lease")
	}
	if !reapExpiredAt(db, start.Unix()+901) || db.Tasks[0].Status != "pending" {
		t.Fatalf("forward jump past lease must reap: %+v", db.Tasks[0])
	}
}

// Single-instance lock: second acquire fails naming the holder,
// release (process exit) frees it, off-switch bypasses.
func TestInstanceLock(t *testing.T) {
	withTempDB(t)
	t.Setenv("TASKBOARD_INSTANCE_LOCK", "on")
	if err := acquireInstanceLock(); err != nil {
		t.Fatal(err)
	}
	held := instanceLockFile
	defer func() {
		held.Close()
		instanceLockFile = nil
	}()
	// flock is per open-file-description: a second acquire in the
	// same process must still fail, like a second process would.
	if err := acquireInstanceLock(); err == nil || !strings.Contains(err.Error(), "another taskboard instance") {
		t.Fatalf("second instance must be refused: %v", err)
	}
	if state := instanceLockState(); !strings.Contains(state, "held by pid") {
		t.Fatalf("doctor state must show holder: %s", state)
	}
	held.Close()
	instanceLockFile = nil
	if err := acquireInstanceLock(); err != nil {
		t.Fatal("lock must be free after release:", err)
	}
	instanceLockFile.Close()
	instanceLockFile = nil
	t.Setenv("TASKBOARD_INSTANCE_LOCK", "off")
	if err := acquireInstanceLock(); err != nil || instanceLockFile != nil {
		t.Fatal("off must bypass:", err)
	}
}

// Concurrent hammer for the race detector: steer/progress traffic
// plus ledger save/load racing each other.
func TestConcurrentHammer(t *testing.T) {
	withTempDB(t)
	saveTask(t, "seed")
	start := time.Unix(1_700_000_000, 0)
	s, _ := fakeStore(start)
	s.logPath = filepath.Join(t.TempDir(), "steer.log")
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			taskID := "task-1"
			for j := 0; j < 25; j++ {
				s.addSteer(taskID, "brain", "FYI", "x", "")
				s.checkSteer(taskID)
				s.reportProgress(taskID, "note", "", j)
				s.steerPending(taskID)
				s.progressView(taskID)
			}
			s.ackSteer(taskID, nil, true)
		}(i)
	}
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for j := 0; j < 10; j++ {
				saveDB(&DB{Tasks: []*Task{{ID: "w", Status: "pending"}}})
				if _, err := loadDB(); err != nil {
					t.Error(err)
					return
				}
				checkLedger()
			}
		}(i)
	}
	wg.Wait()
	if _, err := loadDB(); err != nil {
		t.Fatal("ledger must parse after hammer:", err)
	}
}
