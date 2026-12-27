package main

import (
	"os"
	"path/filepath"
	"sync"
	"testing"
)

// withTempDB points the package-level dbPath at a temp ledger.
func withTempDB(t *testing.T) string {
	t.Helper()
	old := dbPath
	dbPath = filepath.Join(t.TempDir(), "tasks.json")
	t.Cleanup(func() { dbPath = old })
	return dbPath
}

func TestSaveLoadBackupRotation(t *testing.T) {
	withTempDB(t)
	if err := saveDB(&DB{Tasks: []*Task{{ID: "a", Status: "pending"}}}); err != nil {
		t.Fatal(err)
	}
	if err := saveDB(&DB{Tasks: []*Task{{ID: "b", Status: "pending"}}}); err != nil {
		t.Fatal(err)
	}
	db, err := loadDB()
	if err != nil || len(db.Tasks) != 1 || db.Tasks[0].ID != "b" {
		t.Fatalf("load: %v %+v", err, db)
	}
	bak, err := os.ReadFile(bakPath())
	if err != nil {
		t.Fatal("backup must exist after second save:", err)
	}
	bdb, err := parseDB(bak)
	if err != nil || bdb.Tasks[0].ID != "a" {
		t.Fatalf("backup must hold previous generation: %v %+v", err, bdb)
	}
}

// Fault injection: corrupt main ledger -> loadDB restores backup.
func TestCorruptLedgerFallsBackToBackup(t *testing.T) {
	withTempDB(t)
	saveDB(&DB{Tasks: []*Task{{ID: "good", Status: "pending"}}})
	saveDB(&DB{Tasks: []*Task{{ID: "newer", Status: "pending"}}})
	if err := os.WriteFile(dbPath, []byte("{torn write"), 0600); err != nil {
		t.Fatal(err)
	}
	db, err := loadDB()
	if err != nil || len(db.Tasks) != 1 || db.Tasks[0].ID != "good" {
		t.Fatalf("must restore backup generation: %v %+v", err, db)
	}
	// Restored main parses now; corrupt file quarantined.
	if _, err := loadDB(); err != nil {
		t.Fatal("restored ledger must load:", err)
	}
	matches, _ := filepath.Glob(dbPath + ".corrupt-*")
	if len(matches) != 1 {
		t.Fatalf("corrupt main must be quarantined once: %v", matches)
	}
}

// Fault injection: crash between renames (main missing, bak present).
func TestMissingMainRestoresBackup(t *testing.T) {
	withTempDB(t)
	saveDB(&DB{Tasks: []*Task{{ID: "x", Status: "pending"}}})
	saveDB(&DB{Tasks: []*Task{{ID: "y", Status: "pending"}}})
	os.Remove(dbPath)
	db, err := loadDB()
	if err != nil || db.Tasks[0].ID != "x" {
		t.Fatalf("missing main must restore backup: %v %+v", err, db)
	}
}

func TestBothCorruptErrors(t *testing.T) {
	withTempDB(t)
	os.WriteFile(dbPath, []byte("nope"), 0600)
	os.WriteFile(bakPath(), []byte("also nope"), 0600)
	if _, err := loadDB(); err == nil {
		t.Fatal("both corrupt must error, not silently start empty")
	}
}

// Concurrent saves are serialized: final ledger always parses and
// equals one of the writers, never a torn mix.
func TestConcurrentSavesSerialized(t *testing.T) {
	withTempDB(t)
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			id := string(rune('a' + i))
			if err := saveDB(&DB{Tasks: []*Task{{ID: id, Status: "pending"}}}); err != nil {
				t.Error(err)
			}
		}(i)
	}
	wg.Wait()
	db, err := loadDB()
	if err != nil || len(db.Tasks) != 1 {
		t.Fatalf("final ledger must parse: %v %+v", err, db)
	}
	if _, err := parseDB(mustRead(t, bakPath())); err != nil {
		t.Fatal("backup must parse:", err)
	}
}

func mustRead(t *testing.T, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return b
}
