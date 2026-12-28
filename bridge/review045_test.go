package main

// Regression tests for 0.4.5: file concurrency + nonce not burned
// on 429, steer.log capacity self-consistency, persisted file
// secret, legacy submit_receipt gates, submit_result non-empty
// result/evidence, ledger cache + wait broadcast.

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func resetSecret(t *testing.T) {
	t.Helper()
	secretMu.Lock()
	old, oldSrc := resolvedSecret, secretSource
	resolvedSecret, secretSource = nil, ""
	secretMu.Unlock()
	t.Cleanup(func() {
		secretMu.Lock()
		resolvedSecret, secretSource = old, oldSrc
		secretMu.Unlock()
	})
}

// A 429 (concurrency full) must not burn the one-time upload URL:
// the same URL succeeds once a slot frees.
func TestUpload429DoesNotBurnNonce(t *testing.T) {
	withTempDB(t)
	resetSecret(t)
	t.Setenv("TASKBOARD_FILE_SECRET", "test-secret-at-least-32-bytes-long!!")
	oldDir := filesDir
	filesDir = t.TempDir()
	t.Cleanup(func() { filesDir = oldDir })
	body := []byte("hello relay")
	db := &DB{Tasks: []*Task{}, Files: []*FileMeta{{
		ID: "file-test1", Filename: "a.txt", Size: int64(len(body)),
		Uploader: "worker", Status: "pending",
		ExpiresAt: time.Now().Add(time.Hour).Format("2006-01-02T15:04:05-0700"),
	}}}
	if err := saveDB(db); err != nil {
		t.Fatal(err)
	}
	url := signURL("127.0.0.1:8931", "file-test1", "upload")
	path := strings.TrimPrefix(url, "http://127.0.0.1:8931")

	// Fill every upload slot.
	for i := 0; i < cap(uploadSem); i++ {
		uploadSem <- struct{}{}
	}
	req := httptest.NewRequest(http.MethodPut, path, strings.NewReader(string(body)))
	rec := httptest.NewRecorder()
	fileHandler(rec, req)
	if rec.Code != 429 {
		t.Fatalf("full concurrency: got %d want 429 (%s)", rec.Code, rec.Body)
	}
	// Free slots; same URL must still work.
	for i := 0; i < cap(uploadSem); i++ {
		<-uploadSem
	}
	req = httptest.NewRequest(http.MethodPut, path, strings.NewReader(string(body)))
	rec = httptest.NewRecorder()
	fileHandler(rec, req)
	if rec.Code != 200 {
		t.Fatalf("retry same URL after 429: got %d (%s)", rec.Code, rec.Body)
	}
	// And now it is burned: third use is rejected.
	req = httptest.NewRequest(http.MethodPut, path, strings.NewReader(string(body)))
	rec = httptest.NewRecorder()
	fileHandler(rec, req)
	if rec.Code == 200 {
		t.Fatal("one-time URL accepted twice")
	}
}

func TestConcurrencyCapClamp(t *testing.T) {
	t.Setenv("TASKBOARD_UPLOAD_CONCURRENCY", "8")
	if got := concurrencyCap("TASKBOARD_UPLOAD_CONCURRENCY", 8); got != 8 {
		t.Fatalf("cap=%d want 8", got)
	}
	t.Setenv("TASKBOARD_UPLOAD_CONCURRENCY", "999")
	if got := concurrencyCap("TASKBOARD_UPLOAD_CONCURRENCY", 8); got != 32 {
		t.Fatalf("cap=%d want clamp 32", got)
	}
	t.Setenv("TASKBOARD_UPLOAD_CONCURRENCY", "0")
	if got := concurrencyCap("TASKBOARD_UPLOAD_CONCURRENCY", 8); got != 8 {
		t.Fatalf("cap=%d want default 8", got)
	}
	if cap(uploadSem) != 8 || cap(downloadSem) != 8 {
		t.Fatalf("default sem caps: up=%d down=%d want 8/8", cap(uploadSem), cap(downloadSem))
	}
}

// A legal steer backlog larger than the old 4MiB refusal line must
// replay fine; compaction must not rewrite a large live set on
// every append.
func TestSteerLogLegalBacklogNotRefused(t *testing.T) {
	start := time.Unix(1_700_000_000, 0)
	s, _, path := logStore(t, start)
	msg := strings.Repeat("x", steerMsgMax)
	// 160 tasks x 16 msgs x 2KiB ~= 5.5MB serialized: legal, and
	// over the pre-0.4.5 4MiB refusal line.
	for i := 0; i < 160; i++ {
		for j := 0; j < steerQueueCap; j++ {
			if _, _, _, err := s.addSteer(fmt.Sprintf("task-%d", i), "brain", "FYI", msg, ""); err != nil {
				t.Fatalf("add %d/%d: %v", i, j, err)
			}
		}
	}
	st, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if st.Size() <= 4<<20 {
		t.Fatalf("test log too small to prove the point: %d bytes", st.Size())
	}
	s2, _ := fakeStore(start.Add(time.Minute))
	s2.logPath = path
	if err := s2.loadSteerLog(); err != nil {
		t.Fatalf("legal backlog refused at startup: %v", err)
	}
	if len(s2.steer) != 160 {
		t.Fatalf("replayed %d boxes want 160", len(s2.steer))
	}
}

func TestSteerCompactionSkipsLargeLiveSet(t *testing.T) {
	start := time.Unix(1_700_000_000, 0)
	s, _, path := logStore(t, start)
	// Seed a large live set directly (no log writes), then a log
	// file over steerLogMax but far under 2x live bytes.
	msg := strings.Repeat("y", steerMsgMax)
	for i := 0; i < 100; i++ {
		tid := fmt.Sprintf("task-%d", i)
		for j := 0; j < steerQueueCap; j++ {
			s.steer[tid] = append(s.steer[tid], &steerMsg{
				ID: fmt.Sprintf("steer-%d-%d", i, j), Message: msg,
				CreatedUnix: start.Unix(), createdAt: start,
			})
		}
	}
	if err := os.WriteFile(path, []byte(strings.Repeat("z", 1<<20)), 0600); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := s.addSteer("task-0", "brain", "FYI", "one more", ""); err == nil {
		t.Fatal("box full expected") // task-0 already at cap; use new task below
	}
	if _, _, _, err := s.addSteer("task-new", "brain", "FYI", "one more", ""); err != nil {
		t.Fatal(err)
	}
	st, _ := os.Stat(path)
	// Append-only growth (~2.3KiB line), not a multi-MB rewrite.
	if st.Size() > (1<<20)+8192 {
		t.Fatalf("log rewritten despite large live set: %d bytes", st.Size())
	}
}

func TestFileSecretGeneratedAndPersisted(t *testing.T) {
	resetSecret(t)
	t.Setenv("TASKBOARD_FILE_SECRET", "")
	p := filepath.Join(t.TempDir(), "file-secret")
	t.Setenv("TASKBOARD_FILE_SECRET_FILE", p)
	if err := resolveFileSecret(); err != nil {
		t.Fatal(err)
	}
	if secretSource != "generated" {
		t.Fatalf("source=%q want generated", secretSource)
	}
	st, err := os.Stat(p)
	if err != nil {
		t.Fatal(err)
	}
	if st.Mode().Perm() != 0600 {
		t.Fatalf("secret file mode %v want 0600", st.Mode().Perm())
	}
	first := string(fileSecret())
	if len(first) < 32 {
		t.Fatalf("secret too short: %d", len(first))
	}
	// Restart: same secret read back from file.
	secretMu.Lock()
	resolvedSecret, secretSource = nil, ""
	secretMu.Unlock()
	if err := resolveFileSecret(); err != nil {
		t.Fatal(err)
	}
	if secretSource != "file" || string(fileSecret()) != first {
		t.Fatalf("persisted secret not reused: source=%q", secretSource)
	}
	// Env wins over file.
	t.Setenv("TASKBOARD_FILE_SECRET", "env-secret-at-least-32-bytes-long!!!")
	secretMu.Lock()
	resolvedSecret, secretSource = nil, ""
	secretMu.Unlock()
	if err := resolveFileSecret(); err != nil {
		t.Fatal(err)
	}
	if secretSource != "env" {
		t.Fatalf("source=%q want env", secretSource)
	}
}

func claimedTaskDB(t *testing.T) *Task {
	t.Helper()
	withTempDB(t)
	resetSecret(t)
	t.Setenv("TASKBOARD_FILE_SECRET", "test-secret-at-least-32-bytes-long!!")
	worker := "worker"
	task := &Task{ID: "task-1", Title: "t", Assignee: "worker", CreatedBy: "host",
		Status: "claimed", ClaimedBy: &worker, Epoch: 1,
		LeaseExpiresUnix: time.Now().Unix() + 900}
	if err := saveDB(&DB{Tasks: []*Task{task}}); err != nil {
		t.Fatal(err)
	}
	return task
}

func TestSubmitReceiptGates(t *testing.T) {
	task := claimedTaskDB(t)
	tok := fencingToken(task.ID, task.Epoch)
	base := map[string]interface{}{"task_id": "task-1", "status": "done",
		"result": "did it", "evidence": "output.txt"}
	// No fencing token: rejected.
	if _, err := callDelegationTool("submit_receipt", base, "worker"); err == nil {
		t.Fatal("submit_receipt without fencing_token accepted")
	}
	// Host (not owner) with token: rejected.
	withTok := map[string]interface{}{}
	for k, v := range base {
		withTok[k] = v
	}
	withTok["fencing_token"] = tok
	if _, err := callDelegationTool("submit_receipt", withTok, "host"); err == nil {
		t.Fatal("host receipted someone else's task")
	}
	// Owner + fencing: done routes to in_review, never done.
	out, err := callDelegationTool("submit_receipt", withTok, "worker")
	if err != nil {
		t.Fatal(err)
	}
	if out.(map[string]interface{})["status"] != "in_review" {
		t.Fatalf("done must route to in_review, got %v", out)
	}
	db, _ := loadDB()
	if db.Tasks[0].Status != "in_review" {
		t.Fatalf("ledger status %q want in_review", db.Tasks[0].Status)
	}
}

func TestSubmitResultRequiresResultAndEvidence(t *testing.T) {
	task := claimedTaskDB(t)
	tok := fencingToken(task.ID, task.Epoch)
	for _, args := range []map[string]interface{}{
		{"task_id": "task-1", "fencing_token": tok, "result": "", "evidence": "x"},
		{"task_id": "task-1", "fencing_token": tok, "result": "x", "evidence": "  "},
	} {
		if _, err := callDelegationTool("submit_result", args, "worker"); err == nil {
			t.Fatalf("empty result/evidence accepted: %v", args)
		}
	}
	out, err := callDelegationTool("submit_result", map[string]interface{}{
		"task_id": "task-1", "fencing_token": tok,
		"result": "done", "evidence": "file.txt sha256 abc",
	}, "worker")
	if err != nil {
		t.Fatal(err)
	}
	if out.(map[string]interface{})["status"] != "in_review" {
		t.Fatalf("status %v want in_review", out)
	}
}

// Ledger cache: unchanged file serves a deep copy (mutations do not
// leak into the cache); an external edit is noticed via stat.
func TestLedgerCacheCopyAndInvalidation(t *testing.T) {
	withTempDB(t)
	if err := saveDB(&DB{Tasks: []*Task{{ID: "a", Status: "pending", Title: "one"}}}); err != nil {
		t.Fatal(err)
	}
	db1, err := loadDB()
	if err != nil {
		t.Fatal(err)
	}
	db1.Tasks[0].Title = "mutated"
	db2, err := loadDB()
	if err != nil {
		t.Fatal(err)
	}
	if db2.Tasks[0].Title != "one" {
		t.Fatalf("cache leaked mutation: %q", db2.Tasks[0].Title)
	}
	// External edit (different size): cache must miss.
	raw, _ := json.Marshal(&DB{Tasks: []*Task{{ID: "b", Status: "pending", Title: "external edit, longer"}}})
	if err := os.WriteFile(dbPath, raw, 0600); err != nil {
		t.Fatal(err)
	}
	db3, err := loadDB()
	if err != nil {
		t.Fatal(err)
	}
	if db3.Tasks[0].ID != "b" {
		t.Fatalf("external edit not seen: %+v", db3.Tasks[0])
	}
}

// saveDB broadcasts; a waiter blocked on the channel wakes.
func TestLedgerBroadcastOnSave(t *testing.T) {
	withTempDB(t)
	ch := ledgerChanged()
	if err := saveDB(&DB{Tasks: []*Task{}}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-ch:
	default:
		t.Fatal("saveDB did not broadcast")
	}
}

// wait_tasks returns promptly on a new relevant event instead of
// waiting out the old 700ms poll (generous bound for CI).
func TestWaitTasksWakesOnEvent(t *testing.T) {
	withTempDB(t)
	if err := saveDB(&DB{Tasks: []*Task{}}); err != nil {
		t.Fatal(err)
	}
	done := make(chan interface{}, 1)
	go func() {
		out, err := waitTasks(map[string]interface{}{"cursor": float64(0), "timeout_seconds": float64(30)}, "worker")
		if err != nil {
			done <- err
			return
		}
		done <- out
	}()
	time.Sleep(150 * time.Millisecond) // let the waiter block
	mu.Lock()
	db, _ := loadDB()
	addEvent(db, "task-1", "delegated", "host", "worker", "pending", "go")
	saveDB(db)
	mu.Unlock()
	select {
	case out := <-done:
		m, ok := out.(map[string]interface{})
		if !ok {
			t.Fatalf("wait error: %v", out)
		}
		if ev, _ := m["events"].([]map[string]interface{}); len(ev) != 1 {
			t.Fatalf("events %v want 1", m["events"])
		}
	case <-time.After(3 * time.Second):
		t.Fatal("wait_tasks did not wake on event")
	}
}

func benchDB(b *testing.B, n int) {
	b.Helper()
	old := dbPath
	dbPath = filepath.Join(b.TempDir(), "tasks.json")
	b.Cleanup(func() { dbPath = old })
	tasks := make([]*Task, n)
	for i := range tasks {
		tasks[i] = &Task{ID: fmt.Sprintf("task-%d", i), Title: "benchmark task",
			Assignee: "worker", Status: "done",
			Instructions: strings.Repeat("do the thing. ", 20)}
	}
	if err := saveDB(&DB{Tasks: tasks}); err != nil {
		b.Fatal(err)
	}
}

// Cached loadDB (unchanged ledger): deep copy only, no file read,
// no checksum re-derivation.
func BenchmarkLoadDBCached1000(b *testing.B) {
	benchDB(b, 1000)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := loadDB(); err != nil {
			b.Fatal(err)
		}
	}
}

// Uncached loadDB (cache dropped each iteration): file read +
// parse + full checksum, the pre-0.4.5 wait_tasks poll cost.
func BenchmarkLoadDBUncached1000(b *testing.B) {
	benchDB(b, 1000)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		cacheDrop()
		if _, err := loadDB(); err != nil {
			b.Fatal(err)
		}
	}
}
