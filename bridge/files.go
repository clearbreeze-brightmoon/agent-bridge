// File relay: MCP tools exchange metadata only; bytes move over HTTP
// PUT/GET on the same port with one-time HMAC-signed URLs.
//
// Router-first performance guardrails (user hard requirement):
//   - rate limit per transfer: LAN 100MB/s, tailnet 50MB/s (env
//     adjustable). LAN (5GHz WiFi / wired) does not consume the
//     broadband line, so its cap sits near practical WiFi throughput.
//     The tailnet cap (50MB/s = the full 400Mbps line) is effectively
//     "run at whatever the path allows" — router CPU/memory headroom
//     is ample, and the load circuit breaker below is the real guard:
//     it halves the rate, then pauses, if router load climbs, so a
//     transfer cannot drag down the router's day job.
//   - concurrency: max 8 uploads + 8 downloads at a time (env
//     TASKBOARD_UPLOAD_CONCURRENCY / TASKBOARD_DOWNLOAD_CONCURRENCY,
//     clamped 1-32), excess gets 429; per-transfer rate caps unchanged,
//     so aggregate throughput scales with concurrency while each
//     transfer stays paced and load-shed
//   - idle timeout: a transfer with no bytes moving for
//     TASKBOARD_FILE_IDLE_TIMEOUT_SECONDS (default 60) is cut, so a
//     slow/stuck peer cannot hold a concurrency slot forever
//   - load circuit breaker: during transfer, every second check both
//     /proc/loadavg (1-min load > 2.0 halves the rate, > 3.0 pauses) and
//     instantaneous CPU busy% from /proc/stat deltas (0.4.6: >85% halves,
//     >95% pauses). loadavg is a minute-scale average and reacts seconds
//     late when several streams saturate the dual-core SoC at once; the
//     CPU sample reacts within ~1s so the stall window stays short.
//     Pausing aborts with a resumable error if pressure stays high;
//     idle = no checks, no CPU
//   - streaming with fixed 32KB buffer, never whole file in memory
//
// Process-level guardrails (nice 10, ionice idle, GOMAXPROCS=1,
// GOMEMLIMIT=128MiB) live in the procd init script.
package main

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

type FileMeta struct {
	ID          string `json:"id"`
	TaskID      string `json:"task_id,omitempty"`
	Filename    string `json:"filename"`
	Size        int64  `json:"size"` // declared size before upload, actual after
	SHA256      string `json:"sha256,omitempty"`
	DeclaredSHA string `json:"declared_sha256,omitempty"`
	Uploader    string `json:"uploader"`
	Status      string `json:"status"` // pending | ready
	CreatedAt   string `json:"created_at"`
	ExpiresAt   string `json:"expires_at"`
	expiresUnix int64
}

var (
	filesDir       = envOr("TASKBOARD_FILES_DIR", filepath.Join(dataDir, "files"))
	fileMaxBytes   = envInt64("TASKBOARD_FILE_MAX_MB", 200) << 20
	fileQuotaBytes = quotaBytes()
	fileTTL        = ttlDuration()
	lanRateBps     = int64(envFloat("TASKBOARD_LAN_RATE_MB_S", 100) * 1024 * 1024)
	tailRateBps    = int64(envFloat("TASKBOARD_TAILNET_RATE_MB_S", 50) * 1024 * 1024)
	loadSlowAt     = envFloat("TASKBOARD_LOAD_SLOW", 2.0)
	loadPauseAt    = envFloat("TASKBOARD_LOAD_PAUSE", 3.0)
	cpuSlowPct     = envFloat("TASKBOARD_CPU_SLOW_PCT", 85)
	cpuPausePct    = envFloat("TASKBOARD_CPU_PAUSE_PCT", 95)
	pauseMaxSec    = envInt64("TASKBOARD_LOAD_PAUSE_MAX_SEC", 60)
	cleanupEvery   = time.Duration(envInt64("TASKBOARD_FILE_CLEANUP_SECONDS", 3600)) * time.Second

	uploadSem   = make(chan struct{}, concurrencyCap("TASKBOARD_UPLOAD_CONCURRENCY", 8))
	downloadSem = make(chan struct{}, concurrencyCap("TASKBOARD_DOWNLOAD_CONCURRENCY", 8))
	fileIdleTO  = time.Duration(envInt64("TASKBOARD_FILE_IDLE_TIMEOUT_SECONDS", 60)) * time.Second

	nonceMu sync.Mutex
	nonces  = map[string]int64{} // nonce -> expiry unix
)

func quotaBytes() int64 {
	if v := os.Getenv("TASKBOARD_FILE_QUOTA_MB"); v != "" {
		n, _ := strconv.ParseInt(v, 10, 64)
		return n << 20
	}
	return envInt64("TASKBOARD_FILE_QUOTA_GB", 10) << 30
}

func ttlDuration() time.Duration {
	if v := os.Getenv("TASKBOARD_FILE_TTL_SECONDS"); v != "" {
		n, _ := strconv.ParseInt(v, 10, 64)
		return time.Duration(n) * time.Second
	}
	return time.Duration(envInt64("TASKBOARD_FILE_TTL_DAYS", 7)) * 24 * time.Hour
}

func envInt64(key string, def int64) int64 {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil {
			return n
		}
	}
	return def
}

func envFloat(key string, def float64) float64 {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.ParseFloat(v, 64); err == nil {
			return n
		}
	}
	return def
}

// concurrencyCap reads a transfer-concurrency env var, clamped to
// [1,32]: 0/negative/garbage falls back to the default rather than
// deadlocking every transfer or removing the guardrail entirely.
func concurrencyCap(key string, def int64) int {
	n := envInt64(key, def)
	if n < 1 {
		n = def
	}
	if n > 32 {
		n = 32
	}
	return int(n)
}

// File-relay / fencing secret resolution (0.4.5): env
// TASKBOARD_FILE_SECRET wins; otherwise a random 32-byte secret is
// generated once and persisted 0600 at <data_dir>/file-secret
// (TASKBOARD_FILE_SECRET_FILE overrides the path), then reused
// across restarts. The pre-0.4.5 fallback derived the secret from
// the legacy tokens — with those removed it degenerated to a
// publicly computable constant, making signed URLs and fencing
// tokens forgeable by anyone who read the source. There is no
// derived fallback anymore: if the secret can neither be read nor
// generated, startup fails loudly (resolveFileSecret in main, and
// fileSecret log.Fatal as the backstop) instead of running weak.
var (
	secretMu       sync.Mutex
	resolvedSecret []byte
	secretSource   string // env | file | generated
)

func fileSecretPath() string {
	return envOr("TASKBOARD_FILE_SECRET_FILE", filepath.Join(dataDir, "file-secret"))
}

func resolveFileSecret() error {
	secretMu.Lock()
	defer secretMu.Unlock()
	if resolvedSecret != nil {
		return nil
	}
	if s := os.Getenv("TASKBOARD_FILE_SECRET"); s != "" {
		resolvedSecret = []byte(s)
		secretSource = "env"
		return nil
	}
	path := fileSecretPath()
	if b, err := os.ReadFile(path); err == nil {
		if s := strings.TrimSpace(string(b)); len(s) >= 32 {
			resolvedSecret = []byte(s)
			secretSource = "file"
			return nil
		}
		return fmt.Errorf("%s exists but is shorter than 32 bytes; replace it with a random secret or delete it to regenerate", path)
	} else if !os.IsNotExist(err) {
		return fmt.Errorf("read %s: %w", path, err)
	}
	raw := make([]byte, 32)
	if _, err := rand.Read(raw); err != nil {
		return fmt.Errorf("generate file secret: %w", err)
	}
	secret := hex.EncodeToString(raw)
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return err
	}
	// O_EXCL: two boards racing first start must not end up with
	// different secrets; the loser reads the winner's file.
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		if os.IsExist(err) {
			b, rerr := os.ReadFile(path)
			if rerr == nil && len(strings.TrimSpace(string(b))) >= 32 {
				resolvedSecret = []byte(strings.TrimSpace(string(b)))
				secretSource = "file"
				return nil
			}
		}
		return fmt.Errorf("create %s: %w", path, err)
	}
	if _, err := f.WriteString(secret + "\n"); err != nil {
		f.Close()
		os.Remove(path)
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		os.Remove(path)
		return err
	}
	if err := f.Close(); err != nil {
		os.Remove(path)
		return err
	}
	syncDir(filepath.Dir(path))
	resolvedSecret = []byte(secret)
	secretSource = "generated"
	return nil
}

func fileSecret() []byte {
	if err := resolveFileSecret(); err != nil {
		log.Fatalf("file secret: %v", err)
	}
	return resolvedSecret
}

// nonceCap bounds the one-time nonce table (S-09): expired entries are
// pruned on insert once past the soft cap, oldest-expiry entries are
// evicted at the hard cap, so repeated download_file calls cannot grow
// memory without bound between hourly cleanups.
const nonceSoftCap = 512
const nonceHardCap = 2048

func pruneNoncesLocked() {
	if len(nonces) <= nonceSoftCap {
		return
	}
	nowU := time.Now().Unix()
	for n, e := range nonces {
		if nowU > e {
			delete(nonces, n)
		}
	}
	for len(nonces) >= nonceHardCap {
		var oldest string
		var oldestExp int64
		for n, e := range nonces {
			if oldest == "" || e < oldestExp {
				oldest, oldestExp = n, e
			}
		}
		delete(nonces, oldest)
	}
}

func signURL(host, fileID, op string) string {
	exp := time.Now().Add(10 * time.Minute).Unix()
	nonce := randomHex(16)
	nonceMu.Lock()
	pruneNoncesLocked()
	nonces[nonce] = exp
	nonceMu.Unlock()
	mac := hmac.New(sha256.New, fileSecret())
	fmt.Fprintf(mac, "%s|%s|%d|%s", fileID, op, exp, nonce)
	sig := hex.EncodeToString(mac.Sum(nil))
	return fmt.Sprintf("http://%s/files/%s?op=%s&exp=%d&nonce=%s&sig=%s",
		host, fileID, op, exp, nonce, sig)
}

// checkSig verifies signature + expiry + nonce existence WITHOUT
// consuming the nonce. Handlers acquire a concurrency slot first
// and only then consumeNonce: a 429 (all slots busy) must not burn
// the one-time URL, or the client has to re-register for a fresh
// URL after every contention (0.4.5 fix).
func checkSig(r *http.Request, fileID, op string) bool {
	q := r.URL.Query()
	exp, err := strconv.ParseInt(q.Get("exp"), 10, 64)
	if err != nil || time.Now().Unix() > exp || q.Get("op") != op {
		return false
	}
	mac := hmac.New(sha256.New, fileSecret())
	fmt.Fprintf(mac, "%s|%s|%d|%s", fileID, op, exp, q.Get("nonce"))
	want := hex.EncodeToString(mac.Sum(nil))
	if !hmac.Equal([]byte(want), []byte(q.Get("sig"))) {
		return false
	}
	nonceMu.Lock()
	defer nonceMu.Unlock()
	e, ok := nonces[q.Get("nonce")]
	return ok && time.Now().Unix() <= e
}

// consumeNonce burns the one-time nonce. Call only after the
// transfer slot is held and the transfer is actually starting.
func consumeNonce(r *http.Request) bool {
	nonce := r.URL.Query().Get("nonce")
	nonceMu.Lock()
	defer nonceMu.Unlock()
	e, ok := nonces[nonce]
	if !ok || time.Now().Unix() > e {
		return false
	}
	delete(nonces, nonce)
	return true
}

func numArg(args map[string]interface{}, key string) int64 {
	if v, ok := args[key].(float64); ok {
		return int64(v)
	}
	return 0
}

func cleanupExpiredLocked(db *DB) bool {
	nowU := time.Now().Unix()
	changed := false
	kept := db.Files[:0]
	for _, f := range db.Files {
		exp := f.expiresUnix
		if exp == 0 {
			if t, err := time.Parse("2006-01-02T15:04:05-0700", f.ExpiresAt); err == nil {
				exp = t.Unix()
			}
		}
		stalePending := f.Status == "pending" && ttlDuration() > time.Hour && exp != 0 && nowU > exp-int64(ttlDuration().Seconds())+3600
		// exp==0 means ExpiresAt failed to parse: keep the file rather
		// than deleting on a metadata glitch (S-09).
		if (exp != 0 && nowU > exp) || stalePending {
			os.Remove(filepath.Join(filesDir, f.ID))
			changed = true
			continue
		}
		kept = append(kept, f)
	}
	db.Files = kept
	return changed
}

func startFileCleanup() {
	go func() {
		for {
			time.Sleep(cleanupEvery)
			mu.Lock()
			if db, err := loadDB(); err == nil && cleanupExpiredLocked(db) {
				saveDB(db)
			}
			mu.Unlock()
			nonceMu.Lock()
			nowU := time.Now().Unix()
			for n, e := range nonces {
				if nowU > e {
					delete(nonces, n)
				}
			}
			nonceMu.Unlock()
		}
	}()
}

// callFileTool runs with mu already held (see callTool).
func callFileTool(name string, args map[string]interface{}, role, host string) (interface{}, error) {
	db, err := loadDB()
	if err != nil {
		return nil, err
	}
	if cleanupExpiredLocked(db) {
		saveDB(db)
	}
	find := func(id string) *FileMeta {
		for _, f := range db.Files {
			if f.ID == id {
				return f
			}
		}
		return nil
	}
	switch name {
	case "upload_file":
		filename := filepath.Base(strArg(args, "filename"))
		size := numArg(args, "size")
		if filename == "" || filename == "." || filename == ".." || size <= 0 {
			return nil, fmt.Errorf("filename and positive size required")
		}
		if size > fileMaxBytes {
			return nil, fmt.Errorf("file too large: %d bytes, max %d", size, fileMaxBytes)
		}
		var used int64
		for _, f := range db.Files {
			used += f.Size
		}
		if used+size > fileQuotaBytes {
			return nil, fmt.Errorf("quota exceeded: used %d + %d > %d", used, size, fileQuotaBytes)
		}
		uploader := role // authenticated identity, never self-reported
		exp := time.Now().Add(fileTTL)
		f := &FileMeta{
			ID: "file-" + randomHex(16), TaskID: strArg(args, "task_id"),
			Filename: filename, Size: size, DeclaredSHA: strings.ToLower(strArg(args, "sha256")),
			Uploader: uploader, Status: "pending", CreatedAt: now(),
			ExpiresAt: exp.Format("2006-01-02T15:04:05-0700"), expiresUnix: exp.Unix(),
		}
		db.Files = append(db.Files, f)
		if err := saveDB(db); err != nil {
			return nil, err
		}
		return map[string]interface{}{
			"file_id": f.ID, "upload_url": signURL(host, f.ID, "upload"),
			"method": "PUT", "url_expires_in_seconds": 600,
			"note": "PUT raw bytes to upload_url (one-time). Rate limited; 429 means concurrency is full and the URL was NOT consumed — retry the same URL.",
		}, nil
	case "list_files":
		out := []map[string]interface{}{}
		for _, f := range db.Files {
			if t := strArg(args, "task_id"); t != "" && f.TaskID != t {
				continue
			}
			out = append(out, map[string]interface{}{
				"file_id": f.ID, "task_id": f.TaskID, "filename": f.Filename,
				"size": f.Size, "sha256": f.SHA256, "uploader": f.Uploader,
				"status": f.Status, "created_at": f.CreatedAt, "expires_at": f.ExpiresAt,
			})
		}
		return map[string]interface{}{"files": out}, nil
	case "download_file":
		f := find(strArg(args, "file_id"))
		if f == nil {
			return nil, fmt.Errorf("file not found")
		}
		if f.Status != "ready" {
			return nil, fmt.Errorf("file not ready (status %s)", f.Status)
		}
		return map[string]interface{}{
			"file_id": f.ID, "filename": f.Filename, "size": f.Size, "sha256": f.SHA256,
			"download_url": signURL(host, f.ID, "download"), "method": "GET",
			"url_expires_in_seconds": 600,
			"note":                   "GET download_url (one-time, Range resume supported; a resumed request needs a fresh URL). Verify sha256 after download.",
		}, nil
	case "delete_file":
		f := find(strArg(args, "file_id"))
		if f == nil {
			return nil, fmt.Errorf("file not found")
		}
		if role != "host" && role != f.Uploader {
			return nil, fmt.Errorf("only host or uploader (%s) can delete", f.Uploader)
		}
		os.Remove(filepath.Join(filesDir, f.ID))
		kept := db.Files[:0]
		for _, x := range db.Files {
			if x.ID != f.ID {
				kept = append(kept, x)
			}
		}
		db.Files = kept
		if err := saveDB(db); err != nil {
			return nil, err
		}
		return map[string]interface{}{"deleted": f.ID}, nil
	}
	return nil, fmt.Errorf("unknown tool: %s", name)
}

var fileTools = []map[string]interface{}{
	{"name": "upload_file", "description": "Register a file for relay upload (metadata only). Returns a one-time PUT upload_url valid 10 minutes. Max 200MB/file, 10GB total, files expire after 7 days. Do not relay secrets/keys.",
		"inputSchema": map[string]interface{}{"type": "object", "properties": map[string]interface{}{
			"filename": map[string]interface{}{"type": "string"}, "size": map[string]interface{}{"type": "integer"},
			"task_id": map[string]interface{}{"type": "string"}, "sha256": map[string]interface{}{"type": "string"},
			"agent": map[string]interface{}{"type": "string"}},
			"required": []string{"filename", "size"}}},
	{"name": "list_files", "description": "List relay files, optionally filtered by task_id.",
		"inputSchema": map[string]interface{}{"type": "object", "properties": map[string]interface{}{
			"task_id": map[string]interface{}{"type": "string"}}}},
	{"name": "download_file", "description": "Get a one-time GET download_url (10 min, Range resume supported) plus sha256 for verification.",
		"inputSchema": map[string]interface{}{"type": "object", "properties": map[string]interface{}{
			"file_id": map[string]interface{}{"type": "string"}}, "required": []string{"file_id"}}},
	{"name": "delete_file", "description": "Delete a relay file. Host or the uploader only.",
		"inputSchema": map[string]interface{}{"type": "object", "properties": map[string]interface{}{
			"file_id": map[string]interface{}{"type": "string"}, "agent": map[string]interface{}{"type": "string"}},
			"required": []string{"file_id"}}},
}

// --- transfer pacing + load circuit breaker ---

func loadAvg1() float64 {
	b, err := os.ReadFile("/proc/loadavg")
	if err != nil {
		return 0
	}
	f, _ := strconv.ParseFloat(strings.Fields(string(b))[0], 64)
	return f
}

// --- instantaneous CPU sampler (0.4.6) ---
// Busy% across all cores from /proc/stat jiffy deltas. One shared
// sampler for every pacer: at most one /proc read per 500ms no
// matter how many transfers run, and zero cost while idle (only
// called from pacer.wait during a transfer).

var cpuSample struct {
	sync.Mutex
	total, idle uint64
	at          time.Time
	pct         float64
	ok          bool
}

// parseCPUStat parses the aggregate "cpu" line of /proc/stat into
// (total, idle+iowait) jiffies.
func parseCPUStat(line string) (total, idle uint64, ok bool) {
	f := strings.Fields(line)
	if len(f) < 8 || f[0] != "cpu" {
		return 0, 0, false
	}
	for i, s := range f[1:] {
		v, err := strconv.ParseUint(s, 10, 64)
		if err != nil {
			return 0, 0, false
		}
		total += v
		if i == 3 || i == 4 { // idle, iowait
			idle += v
		}
	}
	return total, idle, true
}

func cpuBusyBetween(prevTotal, prevIdle, total, idle uint64) (float64, bool) {
	if total <= prevTotal {
		return 0, false
	}
	dt := float64(total - prevTotal)
	di := float64(idle - prevIdle)
	if di < 0 || di > dt {
		return 0, false
	}
	return (1 - di/dt) * 100, true
}

// cpuBusyPct returns busy% since the previous sample. ok=false on
// the first call (seeds the baseline) or when /proc/stat is absent
// (non-Linux dev machines): callers then rely on loadavg alone.
func cpuBusyPct() (float64, bool) {
	cpuSample.Lock()
	defer cpuSample.Unlock()
	if cpuSample.ok && time.Since(cpuSample.at) < 500*time.Millisecond {
		return cpuSample.pct, true
	}
	b, err := os.ReadFile("/proc/stat")
	if err != nil {
		return 0, false
	}
	line, _, _ := strings.Cut(string(b), "\n")
	total, idle, ok := parseCPUStat(line)
	if !ok {
		return 0, false
	}
	pct, ok := cpuBusyBetween(cpuSample.total, cpuSample.idle, total, idle)
	cpuSample.total, cpuSample.idle, cpuSample.at = total, idle, time.Now()
	if !ok {
		cpuSample.ok = false
		return 0, false
	}
	cpuSample.pct, cpuSample.ok = pct, true
	return pct, true
}

type pacer struct {
	rateBps   int64
	start     time.Time
	sent      int64
	lastCheck time.Time
	slow      bool
}

func newPacer(r *http.Request) *pacer {
	rate := lanRateBps
	if ip := net.ParseIP(strings.Split(r.RemoteAddr, ":")[0]); ip != nil {
		if ip4 := ip.To4(); ip4 != nil && ip4[0] == 100 && ip4[1] >= 64 && ip4[1] <= 127 {
			rate = tailRateBps // tailnet CGNAT range
		}
	}
	return &pacer{rateBps: rate, start: time.Now(), lastCheck: time.Now()}
}

// wait paces after n bytes moved; returns error if load stayed above the
// pause threshold too long (caller aborts with a resumable error).
func (p *pacer) wait(n int64) error {
	p.sent += n
	if time.Since(p.lastCheck) >= time.Second {
		p.lastCheck = time.Now()
		// Either signal trips the breaker: loadavg (sustained
		// pressure, slow to react) or instant CPU% (saturation
		// right now, ~1s reaction). Whichever clears last wins.
		pressured := func(slow bool) bool {
			load := loadAvg1()
			cpu, cpuOK := cpuBusyPct()
			if slow {
				return load > loadSlowAt || (cpuOK && cpu > cpuSlowPct)
			}
			return load > loadPauseAt || (cpuOK && cpu > cpuPausePct)
		}
		p.slow = pressured(true)
		if pressured(false) {
			paused := time.Now()
			for pressured(false) {
				if time.Since(paused) > time.Duration(pauseMaxSec)*time.Second {
					return fmt.Errorf("router load too high (load %.2f), transfer paused/aborted; retry later (download supports Range resume with a fresh URL)", loadAvg1())
				}
				time.Sleep(time.Second)
			}
			p.start = p.start.Add(time.Since(paused)) // don't burst after pause
		}
	}
	rate := p.rateBps
	if p.slow {
		rate /= 2
	}
	if rate <= 0 {
		return nil
	}
	target := time.Duration(float64(p.sent) / float64(rate) * float64(time.Second))
	if d := target - time.Since(p.start); d > 0 {
		time.Sleep(d)
	}
	return nil
}

func fileHandler(w http.ResponseWriter, r *http.Request) {
	fileID := strings.TrimPrefix(r.URL.Path, "/files/")
	if fileID == "" || strings.Contains(fileID, "/") || strings.Contains(fileID, "..") {
		writeJSON(w, 404, map[string]interface{}{"error": "not found"})
		return
	}
	switch r.Method {
	case http.MethodPut:
		handleUpload(w, r, fileID)
	case http.MethodGet:
		handleDownload(w, r, fileID)
	default:
		writeJSON(w, 405, map[string]interface{}{"error": "method not allowed"})
	}
}

// fileExpired reports whether the file's own ExpiresAt has passed.
// Unparseable timestamps are treated as not expired (never delete or
// block on a metadata glitch).
func fileExpired(f *FileMeta) bool {
	exp := f.expiresUnix
	if exp == 0 {
		if t, err := time.Parse("2006-01-02T15:04:05-0700", f.ExpiresAt); err == nil {
			exp = t.Unix()
		}
	}
	return exp != 0 && time.Now().Unix() > exp
}

func getMeta(fileID string) *FileMeta {
	mu.Lock()
	defer mu.Unlock()
	db, err := loadDB()
	if err != nil {
		return nil
	}
	for _, f := range db.Files {
		if f.ID == fileID {
			cp := *f
			return &cp
		}
	}
	return nil
}

func handleUpload(w http.ResponseWriter, r *http.Request, fileID string) {
	if !checkSig(r, fileID, "upload") {
		writeJSON(w, 403, map[string]interface{}{"error": "invalid or expired signature"})
		return
	}
	meta := getMeta(fileID)
	if meta == nil || meta.Status != "pending" {
		writeJSON(w, 404, map[string]interface{}{"error": "file not pending upload"})
		return
	}
	if fileExpired(meta) {
		writeJSON(w, 410, map[string]interface{}{"error": "file expired"})
		return
	}
	select {
	case uploadSem <- struct{}{}:
		defer func() { <-uploadSem }()
	default:
		// Nonce NOT consumed: the same URL may be retried.
		writeJSON(w, 429, map[string]interface{}{"error": "upload concurrency full, retry the same upload_url later"})
		return
	}
	if !consumeNonce(r) {
		writeJSON(w, 403, map[string]interface{}{"error": "invalid or expired signature"})
		return
	}
	if err := os.MkdirAll(filesDir, 0700); err != nil {
		writeJSON(w, 500, map[string]interface{}{"error": err.Error()})
		return
	}
	tmpPath := filepath.Join(filesDir, fileID+".part")
	out, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0600)
	if err != nil {
		writeJSON(w, 500, map[string]interface{}{"error": err.Error()})
		return
	}
	hash := sha256.New()
	p := newPacer(r)
	buf := make([]byte, 32*1024)
	var total int64
	var fail error
	rc := http.NewResponseController(w)
	for {
		// Idle timeout: no bytes for fileIdleTO cuts the transfer
		// and frees the slot (slow/stuck peer guard). Reset before
		// every Read; pacer sleeps happen after a successful read,
		// so rate limiting never trips it. Unsupported transports
		// (error) simply run without the deadline.
		if fileIdleTO > 0 {
			rc.SetReadDeadline(time.Now().Add(fileIdleTO))
		}
		n, rerr := r.Body.Read(buf)
		if n > 0 {
			total += int64(n)
			if total > fileMaxBytes || total > meta.Size {
				fail = fmt.Errorf("upload exceeds declared/max size")
				break
			}
			if _, werr := out.Write(buf[:n]); werr != nil {
				fail = werr
				break
			}
			hash.Write(buf[:n])
			if perr := p.wait(int64(n)); perr != nil {
				fail = perr
				break
			}
		}
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			fail = rerr
			break
		}
	}
	out.Close()
	if fail == nil && total != meta.Size {
		fail = fmt.Errorf("size mismatch: got %d, declared %d", total, meta.Size)
	}
	sum := hex.EncodeToString(hash.Sum(nil))
	if fail == nil && meta.DeclaredSHA != "" && meta.DeclaredSHA != sum {
		fail = fmt.Errorf("sha256 mismatch")
	}
	if fail != nil {
		os.Remove(tmpPath)
		code := 400
		if strings.Contains(fail.Error(), "load too high") {
			code = 503
		}
		writeJSON(w, code, map[string]interface{}{"error": fail.Error()})
		return
	}
	if err := os.Rename(tmpPath, filepath.Join(filesDir, fileID)); err != nil {
		os.Remove(tmpPath)
		writeJSON(w, 500, map[string]interface{}{"error": err.Error()})
		return
	}
	mu.Lock()
	db, err := loadDB()
	found := false
	if err == nil {
		for _, f := range db.Files {
			if f.ID == fileID && f.Status == "pending" {
				f.Status = "ready"
				f.SHA256 = sum
				f.Size = total
				found = true
			}
		}
		if found {
			err = saveDB(db)
		}
	}
	mu.Unlock()
	if err != nil {
		writeJSON(w, 500, map[string]interface{}{"error": err.Error()})
		return
	}
	if !found {
		// Deleted/expired while streaming (audit 0.4.2): do not
		// resurrect metadata or leave an unaccounted orphan file.
		os.Remove(filepath.Join(filesDir, fileID))
		writeJSON(w, 410, map[string]interface{}{"error": "file was deleted or expired during upload"})
		return
	}
	log.Printf("file uploaded %s (%s, %d bytes) by %s", fileID, meta.Filename, total, meta.Uploader)
	writeJSON(w, 200, map[string]interface{}{"ok": true, "file_id": fileID, "size": total, "sha256": sum})
}

func handleDownload(w http.ResponseWriter, r *http.Request, fileID string) {
	if !checkSig(r, fileID, "download") {
		writeJSON(w, 403, map[string]interface{}{"error": "invalid or expired signature"})
		return
	}
	meta := getMeta(fileID)
	if meta == nil || meta.Status != "ready" {
		writeJSON(w, 404, map[string]interface{}{"error": "file not ready"})
		return
	}
	// A pre-signed URL must not outlive the file itself (S-09).
	if fileExpired(meta) {
		writeJSON(w, 410, map[string]interface{}{"error": "file expired"})
		return
	}
	select {
	case downloadSem <- struct{}{}:
		defer func() { <-downloadSem }()
	default:
		// Nonce NOT consumed: the same URL may be retried.
		writeJSON(w, 429, map[string]interface{}{"error": "download concurrency full, retry the same download_url later"})
		return
	}
	if !consumeNonce(r) {
		writeJSON(w, 403, map[string]interface{}{"error": "invalid or expired signature"})
		return
	}
	f, err := os.Open(filepath.Join(filesDir, fileID))
	if err != nil {
		writeJSON(w, 404, map[string]interface{}{"error": "file data missing"})
		return
	}
	defer f.Close()
	start, end := int64(0), meta.Size-1
	status := 200
	if rng := r.Header.Get("Range"); strings.HasPrefix(rng, "bytes=") {
		parts := strings.SplitN(strings.TrimPrefix(rng, "bytes="), "-", 2)
		if s, err := strconv.ParseInt(parts[0], 10, 64); err == nil && s >= 0 && s < meta.Size {
			start = s
			status = 206
		}
		if len(parts) == 2 && parts[1] != "" {
			if e, err := strconv.ParseInt(parts[1], 10, 64); err == nil && e >= start && e < meta.Size {
				end = e
				status = 206
			}
		}
	}
	if _, err := f.Seek(start, io.SeekStart); err != nil {
		writeJSON(w, 500, map[string]interface{}{"error": err.Error()})
		return
	}
	safeName := strings.NewReplacer(`"`, "", "\r", "", "\n", "", "/", "_", "\\", "_").Replace(meta.Filename)
	h := w.Header()
	h.Set("Content-Type", "application/octet-stream")
	h.Set("Content-Disposition", fmt.Sprintf("attachment; filename=\"%s\"", safeName))
	h.Set("Accept-Ranges", "bytes")
	h.Set("X-File-SHA256", meta.SHA256)
	h.Set("Content-Length", strconv.FormatInt(end-start+1, 10))
	if status == 206 {
		h.Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, meta.Size))
	}
	w.WriteHeader(status)
	p := newPacer(r)
	buf := make([]byte, 32*1024)
	remaining := end - start + 1
	for remaining > 0 {
		want := int64(len(buf))
		if remaining < want {
			want = remaining
		}
		n, rerr := f.Read(buf[:want])
		if n > 0 {
			if fileIdleTO > 0 {
				// Idle timeout, reset per chunk (see handleUpload).
				http.NewResponseController(w).SetWriteDeadline(time.Now().Add(fileIdleTO))
			}
			if _, werr := w.Write(buf[:n]); werr != nil {
				return
			}
			remaining -= int64(n)
			if perr := p.wait(int64(n)); perr != nil {
				log.Printf("download %s aborted: %v", fileID, perr)
				return // connection cut; client resumes via Range + fresh URL
			}
		}
		if rerr != nil {
			return
		}
	}
}
