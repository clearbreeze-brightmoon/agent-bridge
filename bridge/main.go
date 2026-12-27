// Task board MCP server with embedded tsnet (Tailscale userspace netstack).
//
// Dual listen, same handler:
//   - LAN 0.0.0.0:<port>        desktop agents claim tasks / submit receipts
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
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"tailscale.com/tsnet"
)

const version = "0.3.1"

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
}

func loadDB() (*DB, error) {
	b, err := os.ReadFile(dbPath)
	if os.IsNotExist(err) {
		return &DB{Tasks: []*Task{}}, nil
	}
	if err != nil {
		return nil, err
	}
	var db DB
	if err := json.Unmarshal(b, &db); err != nil {
		return nil, err
	}
	if db.Tasks == nil {
		db.Tasks = []*Task{}
	}
	return &db, nil
}

func saveDB(db *DB) error {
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
	// fsync file + directory so a power cut cannot lose the rename (S-11).
	// DB is small and writes are per-tool-call, cost is negligible.
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, dbPath); err != nil {
		return err
	}
	if d, err := os.Open(filepath.Dir(dbPath)); err == nil {
		d.Sync()
		d.Close()
	}
	return nil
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

func randomHex(n int) string {
	b := make([]byte, n/2)
	f, err := os.Open("/dev/urandom")
	if err == nil {
		defer f.Close()
		if _, err := io.ReadFull(f, b); err == nil {
			return fmt.Sprintf("%x", b)
		}
	}
	return fmt.Sprintf("%08x", time.Now().UnixNano()&0xffffffff)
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
	{"name": "submit_receipt", "description": "legacy compat: owner (or host) submits receipt directly as done/blocked/failed from a non-terminal status (skips in_review). Prefer submit_result + accept_task two-gate flow. evidence must be verifiable proof.",
		"inputSchema": map[string]interface{}{"type": "object", "properties": map[string]interface{}{
			"task_id": map[string]interface{}{"type": "string"},
			"status":  map[string]interface{}{"type": "string", "enum": []string{"done", "blocked", "failed"}},
			"result":  map[string]interface{}{"type": "string"}, "evidence": map[string]interface{}{"type": "string"},
			"unfinished": map[string]interface{}{"type": "string"}},
			"required": []string{"task_id", "status", "result", "evidence"}}},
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
		// DB readability is part of health (S-11): a corrupt tasks.json
		// must fail the upgrade health check, not report ok.
		mu.Lock()
		_, err := loadDB()
		mu.Unlock()
		if err != nil {
			writeJSON(w, 503, map[string]interface{}{"ok": false, "service": "taskboard-mcp", "version": version, "db": "error: " + err.Error()})
			return
		}
		writeJSON(w, 200, map[string]interface{}{"ok": true, "service": "taskboard-mcp", "version": version, "db": "ok"})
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
		result = map[string]interface{}{"tools": append(append(append([]map[string]interface{}{}, tools...), delegationTools...), fileTools...)}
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
	if err := validateTokens(); err != nil {
		log.Fatalf("token config error: %v", err)
	}
	if len(agentTokens()) == 0 {
		log.Fatal("no agent tokens set: set TASKBOARD_TOKEN_HOST etc. (or legacy TASKBOARD_ADMIN_TOKEN/TASKBOARD_AGENT_TOKEN)")
	}
	if os.Getenv("TASKBOARD_FILE_SECRET") == "" {
		// Keep the derived fallback so a live board never breaks on
		// upgrade (S-01), but make the weakness loud. upgrade.sh
		// generates a real secret on the router; this warning should
		// not appear in production.
		log.Printf("WARNING: TASKBOARD_FILE_SECRET not set; using token-derived fallback secret (weak if legacy tokens are removed). Set a random >=32-byte TASKBOARD_FILE_SECRET in env.")
	}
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
	startFileCleanup()
	mux := http.NewServeMux()
	mux.HandleFunc("/", handler)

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
			if err := http.Serve(ln, mux); err != nil {
				log.Printf("tsnet serve ended: %v", err)
			}
		}()
	} else {
		log.Printf("TASKBOARD_NO_TSNET=1, tsnet disabled")
	}

	log.Printf("taskboard MCP LAN listener on 0.0.0.0:%s, db %s", port, dbPath)
	log.Fatal(http.ListenAndServe("0.0.0.0:"+port, mux))
}
