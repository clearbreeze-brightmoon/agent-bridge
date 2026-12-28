// Ledger durability (0.4.1 atomic write, 0.4.2 two generations +
// embedded checksum).
//
// saveDB: marshal (+checksum, +generation) -> tmp file -> fsync ->
// rotate .bak -> .bak2, current -> .bak (renames only, zero extra
// bytes written) -> rename tmp into place -> fsync directory.
// Directory fsync is what makes the renames themselves durable on
// power cut; its error is propagated, not swallowed. A crash
// between renames leaves .bak/.bak2 as the last good ledgers;
// loadDB falls back newest-first and restores.
//
// Checksum: SHA-256 embedded as the DB's `_checksum` field, computed
// over the canonical marshal with the field empty. Embedded beats a
// sidecar file here: it rotates atomically with the ledger, costs
// zero extra writes, and old binaries ignore the unknown field (a
// rollback save simply drops it; a missing checksum is accepted as
// a legacy ledger). It detects torn/bit-rotted writes that still
// parse as JSON. It is NOT a MAC: anyone who can write the file can
// recompute it. Hand-editing tasks.json invalidates it and loadDB
// will fall back to a backup — edit via tools, or delete the field.
//
// Locking: saveMu serializes saveDB against itself AND loadDB
// (loadDB may restore, i.e. write), so the rotation window is never
// observable in-process. Callers hold mu for tool dispatch; lock
// order is mu -> saveMu, never the reverse. Cross-process safety is
// the instance lock (lock.go); doctor/health use the read-only
// checkLedger and never write.
package main

import (
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"time"
)

var saveMu sync.Mutex

// Ledger change broadcast + read cache (0.4.5). wait_tasks used to
// re-read + re-checksum the whole ledger every 700ms per waiter;
// now saveDB closes ledgerChangedCh (broadcast wake) and waiters
// select on it with a 5s safety tick (lease reaping / external
// edits). The raw-bytes cache lets loadDB skip the file read and
// checksum re-derivation when the ledger file is unchanged
// (inode+mtime+size match): a hit still returns a fresh deep copy
// (unmarshal of the cached bytes), so callers may mutate freely.
// Any save error or stat mismatch drops the cache — correctness
// never depends on it, only speed does.
var (
	notifyMu        sync.Mutex
	ledgerChangedCh = make(chan struct{})
	cacheMu         sync.Mutex
	cacheRaw        []byte
	cacheIno        uint64
	cacheMtimeNs    int64
	cacheSize       int64
)

// ledgerChanged returns the current broadcast channel; it is
// closed (and replaced) on every successful saveDB.
func ledgerChanged() <-chan struct{} {
	notifyMu.Lock()
	defer notifyMu.Unlock()
	return ledgerChangedCh
}

func broadcastLedgerChanged() {
	notifyMu.Lock()
	close(ledgerChangedCh)
	ledgerChangedCh = make(chan struct{})
	notifyMu.Unlock()
}

func ledgerStatKey() (ino uint64, mtimeNs, size int64, ok bool) {
	st, err := os.Stat(dbPath)
	if err != nil {
		return 0, 0, 0, false
	}
	if sys, isSys := st.Sys().(*syscall.Stat_t); isSys {
		ino = sys.Ino
	}
	return ino, st.ModTime().UnixNano(), st.Size(), true
}

func cacheStore(raw []byte) {
	ino, mtimeNs, size, ok := ledgerStatKey()
	cacheMu.Lock()
	defer cacheMu.Unlock()
	if !ok {
		cacheRaw = nil
		return
	}
	cacheRaw = append([]byte(nil), raw...)
	cacheIno, cacheMtimeNs, cacheSize = ino, mtimeNs, size
}

func cacheDrop() {
	cacheMu.Lock()
	cacheRaw = nil
	cacheMu.Unlock()
}

// cacheLoad returns a deep copy of the cached ledger if the file
// on disk is still exactly the cached generation.
func cacheLoad() (*DB, bool) {
	ino, mtimeNs, size, ok := ledgerStatKey()
	if !ok {
		return nil, false
	}
	cacheMu.Lock()
	raw := cacheRaw
	hit := raw != nil && ino == cacheIno && mtimeNs == cacheMtimeNs && size == cacheSize
	cacheMu.Unlock()
	if !hit {
		return nil, false
	}
	var db DB
	if err := json.Unmarshal(raw, &db); err != nil {
		cacheDrop()
		return nil, false
	}
	if db.Tasks == nil {
		db.Tasks = []*Task{}
	}
	return &db, true
}

func bakPath() string  { return dbPath + ".bak" }
func bak2Path() string { return dbPath + ".bak2" }

// ledgerChecksum hashes the canonical form: MarshalIndent of the DB
// with Checksum empty. Go's json is deterministic for a given value
// (map keys sorted), and loadDB re-derives it from the parsed value,
// so float formatting in receipts round-trips through float64 both
// ways.
func ledgerChecksum(db *DB) (string, error) {
	cp := *db
	cp.Checksum = ""
	b, err := json.MarshalIndent(&cp, "", "  ")
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:]), nil
}

// parseDB parses and, when a checksum is present, verifies it.
// A mismatch is corruption (torn write / bit rot / hand edit).
func parseDB(b []byte) (*DB, error) {
	var db DB
	if err := json.Unmarshal(b, &db); err != nil {
		return nil, err
	}
	if db.Checksum != "" {
		want, err := ledgerChecksum(&db)
		if err != nil {
			return nil, err
		}
		if subtle.ConstantTimeCompare([]byte(want), []byte(db.Checksum)) != 1 {
			return nil, fmt.Errorf("ledger checksum mismatch (torn write, bit rot, or hand edit)")
		}
	}
	if db.Tasks == nil {
		db.Tasks = []*Task{}
	}
	return &db, nil
}

// readLedgerFile returns (db, rawBytes, err) for one generation.
func readLedgerFile(path string) (*DB, []byte, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, nil, err
	}
	db, err := parseDB(b)
	if err != nil {
		return nil, nil, err
	}
	return db, b, nil
}

// checkLedger is the read-only health probe (health endpoint,
// doctor): newest generation that parses + verifies wins, nothing
// is written, no lock taken — atomic rename gives a consistent
// snapshot, and during the rotation window .bak is the answer.
// Returns (state, generation, tasks, error).
func checkLedger() (string, int64, int, error) {
	for _, gen := range []struct{ name, path string }{
		{"main", dbPath}, {"bak", bakPath()}, {"bak2", bak2Path()},
	} {
		db, _, err := readLedgerFile(gen.path)
		if err == nil {
			return gen.name, db.Gen, len(db.Tasks), nil
		}
		if !os.IsNotExist(err) {
			// Corrupt generation: keep looking, an older good one
			// means the board can still start.
			continue
		}
	}
	// Nothing readable: fresh board (no files at all) is healthy.
	if _, err := os.Stat(dbPath); os.IsNotExist(err) {
		if _, err := os.Stat(bakPath()); os.IsNotExist(err) {
			if _, err := os.Stat(bak2Path()); os.IsNotExist(err) {
				return "fresh", 0, 0, nil
			}
		}
	}
	return "corrupt", 0, 0, fmt.Errorf("no readable ledger generation (main/.bak/.bak2 all missing or corrupt)")
}

// loadDB reads the ledger, falling back main -> .bak -> .bak2.
// A fallback restores the good generation into place (corrupt main
// quarantined, old quarantines pruned so they cannot accumulate).
// All generations corrupt is an explicit error, never a silent
// empty board. Serialized with saveDB via saveMu.
func loadDB() (*DB, error) {
	saveMu.Lock()
	defer saveMu.Unlock()
	return loadDBLocked()
}

func loadDBLocked() (*DB, error) {
	if db, hit := cacheLoad(); hit {
		return db, nil
	}
	db, raw, err := readLedgerFile(dbPath)
	if err == nil {
		cacheStore(raw)
		return db, nil
	}
	mainErr := err
	for _, path := range []string{bakPath(), bak2Path()} {
		db, raw, berr := readLedgerFile(path)
		if berr != nil {
			continue
		}
		// Restore: quarantine corrupt main (if any), copy the good
		// generation back byte-for-byte (checksum/gen preserved).
		if _, serr := os.Stat(dbPath); serr == nil {
			pruneQuarantine()
			os.Rename(dbPath, fmt.Sprintf("%s.corrupt-%d-%s", dbPath, time.Now().Unix(), randomHex(6)))
			syncDir(filepath.Dir(dbPath))
		}
		if werr := writeFileAtomic(dbPath, raw); werr != nil {
			return nil, fmt.Errorf("restore %s: %w", filepath.Base(path), werr)
		}
		cacheStore(raw)
		return db, nil
	}
	if os.IsNotExist(mainErr) {
		if _, serr := os.Stat(bakPath()); os.IsNotExist(serr) {
			if _, serr := os.Stat(bak2Path()); os.IsNotExist(serr) {
				return &DB{Tasks: []*Task{}}, nil // fresh board
			}
		}
	}
	return nil, fmt.Errorf("ledger corrupt in all generations (main: %v); refusing to start empty", mainErr)
}

// pruneQuarantine removes previous corrupt-main quarantines; only
// the newest is kept as evidence.
func pruneQuarantine() {
	matches, _ := filepath.Glob(dbPath + ".corrupt-*")
	for _, m := range matches {
		os.Remove(m)
	}
}

// writeFileAtomic writes b to path via tmp+fsync+rename+dir fsync.
// The tmp name is fixed: callers serialize (saveMu for the ledger,
// eph.mu for steer.log) and the instance lock excludes other
// processes, so tmp collisions cannot happen.
func writeFileAtomic(path string, b []byte) error {
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	if _, err := f.Write(b); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	return syncDir(filepath.Dir(path))
}

// syncDir fsyncs a directory so renames/creations inside it survive
// power loss. Error is returned; on the router's ext4/overlay this
// is a real durability step, not decoration.
func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// saveDB stamps generation+checksum, then atomically replaces the
// ledger, rotating previous generations by rename (zero extra
// bytes written): .bak -> .bak2, current -> .bak, tmp -> current,
// then one directory fsync makes all three renames durable.
// A failure before the final rename leaves the previous ledger
// (or its backup) intact and is reported to the caller.
func saveDB(db *DB) error {
	err := saveDBInner(db)
	if err != nil {
		cacheDrop() // partial rotation: never serve stale bytes
		return err
	}
	return nil
}

func saveDBInner(db *DB) error {
	saveMu.Lock()
	defer saveMu.Unlock()
	db.Gen++
	sum, err := ledgerChecksum(db)
	if err != nil {
		return err
	}
	db.Checksum = sum
	b, err := json.MarshalIndent(db, "", "  ")
	if err != nil {
		return err
	}
	tmp := dbPath + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	if _, err := f.Write(b); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	// Rotate generations (renames only). Abort on unexpected errors
	// before replacing the ledger, so the last good copy is never
	// lost silently. Disk-full / read-only FS surface here or at
	// tmp write, with the old ledger untouched.
	if _, serr := os.Stat(bakPath()); serr == nil {
		if rerr := os.Rename(bakPath(), bak2Path()); rerr != nil {
			return fmt.Errorf("rotate backup2: %w", rerr)
		}
	}
	if _, serr := os.Stat(dbPath); serr == nil {
		if rerr := os.Rename(dbPath, bakPath()); rerr != nil {
			return fmt.Errorf("rotate backup: %w", rerr)
		}
	}
	if err := os.Rename(tmp, dbPath); err != nil {
		// Best effort: put the backup back so the board keeps a ledger.
		os.Rename(bakPath(), dbPath)
		syncDir(filepath.Dir(dbPath))
		return err
	}
	if err := syncDir(filepath.Dir(dbPath)); err != nil {
		return err
	}
	cacheStore(b)
	broadcastLedgerChanged()
	return nil
}
