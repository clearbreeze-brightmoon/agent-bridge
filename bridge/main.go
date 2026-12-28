// Task board MCP server with embedded tsnet (Tailscale userspace netstack).
//
// Dual listen, same handler:
//   - LAN 0.0.0.0:<port>        agents claim tasks / submit receipts
//   - tsnet tcp :<port>         controller (Host) creates tasks / reads receipts
//
// TASKBOARD_NO_TSNET=1 disables tsnet (local testing only).
//
// Auth: Authorization: Bearer <per-agent token>.
// TASKBOARD_TOKEN_HOST/BRAIN/CODER/WORKER/SERVER;
// legacy TASKBOARD_ADMIN_TOKEN=host, TASKBOARD_AGENT_TOKEN=worker.
//
// Storage: tasks.json in data dir, mutex + atomic rename.
package main

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"tailscale.com/tsnet"
)

const version = "0.4.6"

// maxMCPBody caps /mcp request bodies (S-06): metadata only, file bytes
// move over /files/, so 1MiB is generous and stops DB-bloat DoS.
const maxMCPBody = 1 << 20

var (
	adminToken = os.Getenv("TASKBOARD_ADMIN_TOKEN")
	agentToken = os.Getenv("TASKBOARD_AGENT_TOKEN")
	port       = envOr("TASKBOARD_PORT", "8931")
	dataDir    = envOr("TASKBOARD_DATA_DIR", ".")
	dbPath     = envOr("TASKBOARD_DB", filepath.Join(dataDir, "tasks.json"))
	mu         sync.Mutex
)

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

type Task struct {
	ID           string                 `json:"id"`
	Title        string                 `json:"title"`
	Assignee     string                 `json:"assignee"`
	Instructions string                 `json:"instructions"`
	Constraints  string                 `json:"constraints"`
	Acceptance   string                 `json:"acceptance"`
	Status       string                 `json:"status"`
	CreatedAt    string                 `json:"created_at"`
	ClaimedBy    *string                `json:"claimed_by"`
	ClaimedAt    *string                `json:"claimed_at"`
	Receipt      map[string]interface{} `json:"receipt"`
	// delegation fields (all optional; older data loads unchanged)
	Kind             string                 `json:"kind,omitempty"` // delegate|ask
	CreatedBy        string                 `json:"created_by,omitempty"`
	ParentID         string                 `json:"parent_id,omitempty"`
	Depth            int                    `json:"depth,omitempty"`
	ExpectedOutput   string                 `json:"expected_output,omitempty"`
	Verify           []string               `json:"verify,omitempty"`
	VerifyResult     map[string]interface{} `json:"verify_result,omitempty"`
	Review           map[string]interface{} `json:"review,omitempty"`
	Result           map[string]interface{} `json:"result,omitempty"`
	Priority         string                 `json:"priority,omitempty"`
	HopCount         int                    `json:"hop_count,omitempty"`
	HandoffFrom      string                 `json:"handoff_from,omitempty"`
	HandoffTo        string                 `json:"handoff_to,omitempty"`
	HandoffNote      string                 `json:"handoff_note,omitempty"`
	PrevStatus       string                 `json:"prev_status,omitempty"`
	RejectCount      int                    `json:"reject_count,omitempty"`
	Escalated        bool                   `json:"escalated,omitempty"`
	Attempts         []Attempt              `json:"attempts,omitempty"`
	Epoch            int                    `json:"epoch,omitempty"`
	LeaseExpiresUnix int64                  `json:"lease_expires_unix,omitempty"`
	StatusMessage    string                 `json:"status_message,omitempty"`
	Question         string                 `json:"question,omitempty"`
	Answer           string                 `json:"answer,omitempty"`
}

type DB struct {
	Tasks  []*Task     `json:"tasks"`
	Files  []*FileMeta `json:"files,omitempty"`
	Events []*Event    `json:"events,omitempty"`
	Seq    int64       `json:"seq,omitempty"`
	// Gen increments on every save; Checksum is the embedded
	// SHA-256 over the canonical marshal with Checksum empty
	// (store.go). Old binaries ignore both fields.
	Gen      int64  `json:"_gen,omitempty"`
	Checksum string `json:"_checksum,omitempty"`
}

func now() string { return time.Now().Format("2006-01-02T15:04:05-0700") }

func strArg(args map[string]interface{}, key string) string {
	if v, ok := args[key].(string); ok {
		return v
	}
	return ""
}

// callTool dispatches by tool name. agent is the authenticated identity
// derived from the bearer token (never self-reported).
func callTool(name string, args map[string]interface{}, agent, host string) (interface{}, error) {
	if err := checkFieldLens(args); err != nil {
		return nil, err
	}
	if name == "wait_tasks" {
		return waitTasks(args, agent) // long-poll, must not hold mu
	}
	mu.Lock()
	defer mu.Unlock()
	switch name {
	case "upload_file", "list_files", "download_file", "delete_file":
		return callFileTool(name, args, agent, host)
	}
	return callDelegationTool(name, args, agent)
}

// randomHex returns n hex chars from crypto/rand (0.4.6; the old
// /dev/urandom read fell back to a timestamp that ignored n and was
// not random at all). Entropy failure is fatal: IDs, nonces and
// steer ids must never silently degrade to predictable values.
func randomHex(n int) string {
	b := make([]byte, (n+1)/2)
	if _, err := rand.Read(b); err != nil {
		log.Fatalf("crypto/rand unavailable, refusing to mint predictable ids: %v", err)
	}
	return hex.EncodeToString(b)[:n]
}

var tools = []map[string]interface{}{
	{"name": "list_tasks", "description": "List tasks. Filter by status (pending/claimed/working/in_review/input_required/auth_required/handoff_pending/done/failed/rejected/canceled/blocked/dead), assignee, created_by.",
		"inputSchema": map[string]interface{}{"type": "object", "properties": map[string]interface{}{
			"status": map[string]interface{}{"type": "string"}, "assignee": map[string]interface{}{"type": "string"}}}},
	{"name": "get_task", "description": "Get one task by id, including full instructions and receipt.",
		"inputSchema": map[string]interface{}{"type": "object", "properties": map[string]interface{}{
			"task_id": map[string]interface{}{"type": "string"}}, "required": []string{"task_id"}}},
	{"name": "claim_task", "description": "Atomically claim a pending task assigned to you. Returns fencing_token + 15-min lease; renew via heartbeat/renew_lease, submit via submit_result with fencing_token.",
		"inputSchema": map[string]interface{}{"type": "object", "properties": map[string]interface{}{
			"task_id": map[string]interface{}{"type": "string"}},
			"required": []string{"task_id"}}},
	{"name": "submit_receipt", "description": "legacy compat: owner submits receipt from claimed/working with fencing_token. status=done routes to in_review for creator acceptance (never directly done); blocked/failed are direct. result+evidence must be non-empty, evidence verifiable. Prefer submit_result.",
		"inputSchema": map[string]interface{}{"type": "object", "properties": map[string]interface{}{
			"task_id": map[string]interface{}{"type": "string"},
			"status":  map[string]interface{}{"type": "string", "enum": []string{"done", "blocked", "failed"}},
			"result":  map[string]interface{}{"type": "string"}, "evidence": map[string]interface{}{"type": "string"},
			"unfinished":    map[string]interface{}{"type": "string"},
			"fencing_token": map[string]interface{}{"type": "string"}},
			"required": []string{"task_id", "status", "result", "evidence", "fencing_token"}}},
	{"name": "create_task", "description": "Alias of delegate_task (legacy compat). Graded delegation by duty boundary; expected_output required (acceptance accepted as fallback).",
		"inputSchema": map[string]interface{}{"type": "object", "properties": map[string]interface{}{
			"title": map[string]interface{}{"type": "string"}, "assignee": map[string]interface{}{"type": "string", "enum": agentIDs},
			"instructions": map[string]interface{}{"type": "string"}, "constraints": map[string]interface{}{"type": "string"},
			"expected_output": map[string]interface{}{"type": "string"}, "acceptance": map[string]interface{}{"type": "string"},
			"verify":    map[string]interface{}{"type": "array", "items": map[string]interface{}{"type": "string"}},
			"parent_id": map[string]interface{}{"type": "string"}, "priority": map[string]interface{}{"type": "string"}},
			"required": []string{"title", "assignee", "instructions"}}},
}

func roleOf(r *http.Request) string {
	auth := r.Header.Get("Authorization")
	token := strings.TrimPrefix(auth, "Bearer ")
	if token == auth {
		return ""
	}
	return agentOfToken(token)
}

func writeJSON(w http.ResponseWriter, code int, v interface{}) {
	b, _ := json.Marshal(v)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	w.Write(b)
}

func handler(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/health" && r.Method == http.MethodGet {
		// DB readability is part of health (S-11): a corrupt ledger
		// must fail the upgrade health check, not report ok.
		// Read-only probe (0.4.2): no mu, no restore writes — health
		// must never mutate state or queue behind a tool call's fsync.
		state, gen, tasks, err := checkLedger()
		if err != nil {
			writeJSON(w, 503, map[string]interface{}{"ok": false, "service": "taskboard-mcp", "version": version, "db": "error: " + err.Error()})
			return
		}
		writeJSON(w, 200, map[string]interface{}{"ok": true, "service": "taskboard-mcp", "version": version,
			"db": "ok", "ledger": state, "gen": gen, "tasks": tasks})
		return
	}
	if strings.HasPrefix(r.URL.Path, "/files/") {
		fileHandler(w, r)
		return
	}
	if r.URL.Path != "/mcp" || r.Method != http.MethodPost {
		writeJSON(w, 404, map[string]interface{}{"error": "not found"})
		return
	}
	role := roleOf(r)
	if role == "" {
		writeJSON(w, 401, map[string]interface{}{"jsonrpc": "2.0", "id": nil,
			"error": map[string]interface{}{"code": -32001, "message": "unauthorized"}})
		return
	}
	var req struct {
		Method string          `json:"method"`
		ID     json.RawMessage `json:"id"`
		Params json.RawMessage `json:"params"`
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxMCPBody)
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		var mbe *http.MaxBytesError
		if errors.As(err, &mbe) {
			writeJSON(w, 413, map[string]interface{}{"jsonrpc": "2.0", "id": nil,
				"error": map[string]interface{}{"code": -32013, "message": "request body too large (max 1MiB); relay large content via upload_file"}})
			return
		}
		writeJSON(w, 400, map[string]interface{}{"jsonrpc": "2.0", "id": nil,
			"error": map[string]interface{}{"code": -32700, "message": err.Error()}})
		return
	}
	if len(req.ID) == 0 { // notification
		writeJSON(w, 202, map[string]interface{}{})
		return
	}
	var result interface{}
	switch req.Method {
	case "initialize":
		var params struct {
			ProtocolVersion string `json:"protocolVersion"`
		}
		json.Unmarshal(req.Params, &params)
		if params.ProtocolVersion == "" {
			params.ProtocolVersion = "2025-03-26"
		}
		result = map[string]interface{}{
			"protocolVersion": params.ProtocolVersion,
			"capabilities":    map[string]interface{}{"tools": map[string]interface{}{}},
			"serverInfo":      map[string]interface{}{"name": "taskboard", "version": version},
		}
	case "ping":
		result = map[string]interface{}{}
	case "tools/list":
		result = map[string]interface{}{"tools": append(append(append(append([]map[string]interface{}{}, tools...), delegationTools...), steerTools...), fileTools...)}
	case "tools/call":
		var params struct {
			Name      string                 `json:"name"`
			Arguments map[string]interface{} `json:"arguments"`
		}
		json.Unmarshal(req.Params, &params)
		if params.Arguments == nil {
			params.Arguments = map[string]interface{}{}
		}
		// wait_tasks concurrency cap (S-06): per agent 2, global 16.
		// Excess gets a real HTTP 429 instead of piling long-polls onto
		// the single router core.
		if params.Name == "wait_tasks" {
			if !acquireWait(role) {
				writeJSON(w, 429, map[string]interface{}{"jsonrpc": "2.0", "id": req.ID,
					"error": map[string]interface{}{"code": -32029, "message": "too many concurrent wait_tasks (per-agent max 2, global max 16); reuse one long-poll"}})
				return
			}
			defer releaseWait(role)
		}
		out, err := callTool(params.Name, params.Arguments, role, r.Host)
		if err != nil {
			result = map[string]interface{}{
				"content": []map[string]interface{}{{"type": "text", "text": "error: " + err.Error()}},
				"isError": true,
			}
		} else {
			b, _ := json.MarshalIndent(out, "", "  ")
			result = map[string]interface{}{
				"content": []map[string]interface{}{{"type": "text", "text": string(b)}},
				"isError": false,
			}
		}
	default:
		writeJSON(w, 200, map[string]interface{}{"jsonrpc": "2.0", "id": req.ID,
			"error": map[string]interface{}{"code": -32601, "message": "method not found: " + req.Method}})
		return
	}
	writeJSON(w, 200, map[string]interface{}{"jsonrpc": "2.0", "id": req.ID, "result": result})
}

func main() {
	log.SetFlags(log.LstdFlags)
	if len(os.Args) > 1 && os.Args[1] == "doctor" {
		os.Exit(runDoctor(os.Args[2:]))
	}
	if errs, warns := validateEnvConfig(os.LookupEnv, os.Environ()); len(errs) > 0 {
		for _, e := range errs {
			log.Printf("config error: %s", e)
		}
		log.Fatal("config validation failed; run `taskboard doctor` for details")
	} else {
		for _, w := range warns {
			log.Printf("config warning: %s", w)
		}
	}
	if agentConfigErr != nil {
		log.Fatalf("agent config error: %v", agentConfigErr)
	}
	if err := validateTokens(); err != nil {
		log.Fatalf("token config error: %v", err)
	}
	if len(agentTokens()) == 0 {
		log.Fatal("no agent tokens set: set TASKBOARD_TOKEN_HOST etc. (or legacy TASKBOARD_ADMIN_TOKEN/TASKBOARD_AGENT_TOKEN)")
	}
	if err := resolveFileSecret(); err != nil {
		log.Fatalf("file secret: %v", err)
	}
	log.Printf("file secret source: %s", secretSource)
	if !legacyTokensEnabled() {
		log.Printf("legacy token aliases disabled (TASKBOARD_LEGACY_TOKENS=0)")
	}
	log.Printf("agents with tokens: %v", func() []string {
		ids := []string{}
		for id := range agentTokens() {
			ids = append(ids, id)
		}
		return ids
	}())
	if err := os.MkdirAll(dataDir, 0700); err != nil {
		log.Fatalf("data dir: %v", err)
	}
	if err := os.MkdirAll(filesDir, 0700); err != nil {
		log.Fatalf("files dir: %v", err)
	}
	// Single-instance lock (0.4.2): two boards on one ledger would
	// interleave saves and silently lose tasks. Fail fast instead.
	if err := acquireInstanceLock(); err != nil {
		log.Fatalf("instance lock: %v", err)
	}
	if err := eph.loadSteerLog(); err != nil {
		// Refuse to start: empty/partial boxes + later log
		// compaction would erase unacked corrections on disk.
		log.Fatalf("steer log replay failed: %v", err)
	}
	startFileCleanup()
	mux := http.NewServeMux()
	mux.HandleFunc("/", handler)
	// Slow-loris guard without breaking long-poll (wait_tasks up
	// to 120s) or file relay (200MB at tailnet rate): bound only
	// header read + idle keep-alive + header size. Read/Write
	// timeouts stay unset deliberately — handler-level caps
	// (body size, wait concurrency, file rate limits) bound work.
	newHTTPServer := func() *http.Server {
		return &http.Server{
			Handler:           mux,
			ReadHeaderTimeout: 10 * time.Second,
			IdleTimeout:       120 * time.Second,
			MaxHeaderBytes:    16 << 10,
		}
	}

	if os.Getenv("TASKBOARD_NO_TSNET") != "1" {
		tsDir := filepath.Join(dataDir, "tsnet-state")
		srv := &tsnet.Server{
			Hostname:  envOr("TS_HOSTNAME", "taskboard"),
			Dir:       tsDir,
			AuthKey:   os.Getenv("TS_AUTHKEY"),
			Ephemeral: false,
			Logf:      func(format string, args ...interface{}) { log.Printf("tsnet: "+format, args...) },
			UserLogf:  func(format string, args ...interface{}) { log.Printf("tsnet: "+format, args...) },
		}
		go func() {
			ln, err := srv.Listen("tcp", ":"+port)
			if err != nil {
				log.Printf("tsnet listen failed: %v (LAN listener still running)", err)
				return
			}
			log.Printf("tsnet listener up on :%s (hostname %s)", port, srv.Hostname)
			if err := newHTTPServer().Serve(ln); err != nil {
				log.Printf("tsnet serve ended: %v", err)
			}
		}()
	} else {
		log.Printf("TASKBOARD_NO_TSNET=1, tsnet disabled")
	}

	log.Printf("taskboard MCP LAN listener on 0.0.0.0:%s, db %s", port, dbPath)
	srv := newHTTPServer()
	srv.Addr = "0.0.0.0:" + port
	log.Fatal(srv.ListenAndServe())
}
