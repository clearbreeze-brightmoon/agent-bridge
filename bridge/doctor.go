// Config schema validation + `taskboard doctor` self-check (0.4.1, read-only ledger probe 0.4.2).
//
// validateEnvConfig is the schema: known TASKBOARD_* variables are
// type/range checked, unknown ones are warnings (typo guard), agent
// roster/matrix/steer roles reuse loadAgentConfig, token collisions
// reuse validateTokens. main() refuses to start on errors; doctor
// prints the full picture (never token values) and exits nonzero
// on any error, so upgrade scripts can gate on it.
package main

import (
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
)

var knownEnv = map[string]string{
	"TASKBOARD_AGENTS":                    "comma list of extra agent ids",
	"TASKBOARD_STEER_AGENTS":              "comma list of steer-role agent ids",
	"TASKBOARD_PORT":                      "1-65535",
	"TASKBOARD_DATA_DIR":                  "path",
	"TASKBOARD_DB":                        "path to tasks.json",
	"TASKBOARD_FILES_DIR":                 "path",
	"TASKBOARD_STEER_LOG":                 "path or off",
	"TASKBOARD_INSTANCE_LOCK":             "on|off (single-instance flock)",
	"TASKBOARD_NO_TSNET":                  "0|1",
	"TASKBOARD_LEGACY_TOKENS":             "0|1",
	"TASKBOARD_ADMIN_TOKEN":               "legacy host token",
	"TASKBOARD_AGENT_TOKEN":               "legacy worker token",
	"TASKBOARD_FILE_SECRET":               ">=32 bytes; unset = auto-generated persisted secret",
	"TASKBOARD_FILE_SECRET_FILE":          "path to persisted file secret (0600)",
	"TASKBOARD_UPLOAD_CONCURRENCY":        "1-32, default 8",
	"TASKBOARD_DOWNLOAD_CONCURRENCY":      "1-32, default 8",
	"TASKBOARD_FILE_IDLE_TIMEOUT_SECONDS": "transfer idle timeout, default 60",
	"TASKBOARD_LAN_RATE_MB_S":             "per-transfer LAN rate cap MB/s, default 100",
	"TASKBOARD_TAILNET_RATE_MB_S":         "per-transfer tailnet rate cap MB/s, default 50",
	"TASKBOARD_FILE_MAX_MB":               "max relay file size MB",
	"TASKBOARD_FILE_QUOTA_GB":             "relay quota GB",
	"TASKBOARD_FILE_QUOTA_MB":             "relay quota MB (overrides GB)",
	"TASKBOARD_FILE_TTL_DAYS":             "relay file TTL days",
	"TASKBOARD_FILE_TTL_SECONDS":          "relay file TTL seconds (overrides days)",
	"TASKBOARD_FILE_CLEANUP_SECONDS":      "relay cleanup interval",
	"TASKBOARD_LOAD_SLOW":                 "loadavg halving rate",
	"TASKBOARD_LOAD_PAUSE":                "loadavg pausing transfers",
	"TASKBOARD_LOAD_PAUSE_MAX_SEC":        "max load pause seconds",
	"TASKBOARD_LEASE_SECONDS":             "claim lease seconds",
	"TASKBOARD_MAX_ATTEMPTS":              "claim attempts before dead, default 3",
	"TASKBOARD_MAX_DEPTH":                 "delegation depth cap, default 3",
	"TASKBOARD_MAX_HOPS":                  "handoff hop cap, default 5",
	"TASKBOARD_MAX_REJECTS":               "rejects before blocked, default 3",
	"TASKBOARD_CPU_SLOW_PCT":              "instant CPU%% halving transfer rate, default 85",
	"TASKBOARD_CPU_PAUSE_PCT":             "instant CPU%% pausing transfers, default 95",
	"TS_HOSTNAME":                         "tsnet hostname",
	"TS_AUTHKEY":                          "tsnet auth key",
}

// validateEnvConfig returns (errors, warnings). getenv/environ are
// injected for tests.
func validateEnvConfig(lookup func(string) (string, bool), environ []string) ([]string, []string) {
	getenv := func(k string) string { v, _ := lookup(k); return v }
	var errs, warns []string
	if p := getenv("TASKBOARD_PORT"); p != "" {
		if n, err := strconv.Atoi(p); err != nil || n < 1 || n > 65535 {
			errs = append(errs, fmt.Sprintf("TASKBOARD_PORT=%q: must be 1-65535", p))
		}
	}
	for _, k := range []string{"TASKBOARD_UPLOAD_CONCURRENCY", "TASKBOARD_DOWNLOAD_CONCURRENCY"} {
		if v := getenv(k); v != "" {
			if n, err := strconv.Atoi(v); err != nil || n < 1 || n > 32 {
				errs = append(errs, fmt.Sprintf("%s=%q: must be 1-32", k, v))
			}
		}
	}
	for _, k := range []string{"TASKBOARD_MAX_ATTEMPTS", "TASKBOARD_MAX_DEPTH", "TASKBOARD_MAX_HOPS", "TASKBOARD_MAX_REJECTS", "TASKBOARD_LEASE_SECONDS"} {
		if v := getenv(k); v != "" {
			if n, err := strconv.Atoi(v); err != nil || n < 1 {
				errs = append(errs, fmt.Sprintf("%s=%q: must be a positive integer", k, v))
			}
		}
	}
	for _, k := range []string{"TASKBOARD_CPU_SLOW_PCT", "TASKBOARD_CPU_PAUSE_PCT"} {
		if v := getenv(k); v != "" {
			if n, err := strconv.ParseFloat(v, 64); err != nil || n <= 0 || n > 100 {
				errs = append(errs, fmt.Sprintf("%s=%q: must be 1-100", k, v))
			}
		}
	}
	for _, k := range []string{"TASKBOARD_NO_TSNET", "TASKBOARD_LEGACY_TOKENS"} {
		if v := getenv(k); v != "" && v != "0" && v != "1" {
			errs = append(errs, fmt.Sprintf("%s=%q: must be 0 or 1", k, v))
		}
	}
	if _, _, _, err := loadAgentConfig(lookup); err != nil {
		errs = append(errs, "agent config: "+err.Error())
	}
	if s := getenv("TASKBOARD_FILE_SECRET"); s != "" && isPlaceholderToken(s) {
		errs = append(errs, "TASKBOARD_FILE_SECRET is still an example placeholder; generate a random secret (openssl rand -hex 32)")
	} else if s != "" && len(s) < 32 {
		warns = append(warns, "TASKBOARD_FILE_SECRET shorter than 32 bytes")
	}
	for _, kv := range environ {
		k, _, _ := strings.Cut(kv, "=")
		if !strings.HasPrefix(k, "TASKBOARD_") && !strings.HasPrefix(k, "TS_") {
			continue
		}
		if _, ok := knownEnv[k]; ok {
			continue
		}
		if strings.HasPrefix(k, "TASKBOARD_TOKEN_") || strings.HasPrefix(k, "TASKBOARD_DELEGATE_") {
			continue // per-agent, validated via roster
		}
		warns = append(warns, "unknown env var "+k+" (typo?)")
	}
	return errs, warns
}

// runDoctor prints config + health and returns a process exit code.
func runDoctor(args []string) int {
	jsonOut := len(args) > 0 && args[0] == "--json"
	errs, warns := validateEnvConfig(os.LookupEnv, os.Environ())
	if agentConfigErr != nil {
		errs = append(errs, "agent config: "+agentConfigErr.Error())
	}
	if err := validateTokens(); err != nil {
		errs = append(errs, "tokens: "+err.Error())
	}
	toks := agentTokens()
	if len(toks) == 0 {
		errs = append(errs, "no agent tokens set")
	}
	// Read-only (0.4.2): doctor runs as the upgrade gate while the
	// old instance is live; it must never restore/quarantine/write.
	ledgerState, ledgerGen, ledgerTasks, lerr := checkLedger()
	dbState := "ok (" + ledgerState + ")"
	if lerr != nil {
		dbState = "error: " + lerr.Error()
		errs = append(errs, "ledger: "+lerr.Error())
	} else if ledgerState != "main" && ledgerState != "fresh" {
		warns = append(warns, "main ledger unreadable; board will restore from "+ledgerState+" on next load")
	}
	genState := func(path string) string {
		b, err := os.ReadFile(path)
		if err != nil {
			return "absent"
		}
		db, perr := parseDB(b) // includes checksum verification
		if perr != nil {
			return "corrupt"
		}
		if db.Checksum == "" {
			return fmt.Sprintf("ok gen=%d (legacy, no checksum)", db.Gen)
		}
		return fmt.Sprintf("ok gen=%d checksum verified", db.Gen)
	}
	bakState := genState(bakPath())
	bak2State := genState(bak2Path())
	if bakState == "corrupt" {
		warns = append(warns, "backup ledger (.bak) corrupt")
	}
	if bak2State == "corrupt" {
		warns = append(warns, "backup ledger (.bak2) corrupt")
	}
	steerState := "off"
	if p := steerLogPath(); p != "" {
		if st, err := os.Stat(p); err == nil {
			steerState = fmt.Sprintf("%s (%d bytes, compacts >%d)", p, st.Size(), steerLogMax)
			// Read-only strict parse: a corrupt log refuses
			// startup (0.4.3), so the upgrade gate must catch
			// it here, before the binary is replaced.
			if data, rerr := os.ReadFile(p); rerr != nil {
				errs = append(errs, "steer log unreadable: "+rerr.Error())
			} else if torn, verr := validateSteerLog(data); verr != nil {
				errs = append(errs, "steer log corrupt: "+verr.Error())
			} else if torn {
				warns = append(warns, "steer log has a torn final line (cleaned on startup)")
			}
		} else {
			steerState = p + " (not created yet)"
		}
	}
	// Read-only secret state: doctor must not generate the secret
	// (it gates upgrades while the old board is live); report only
	// where it will come from. Never print the value.
	secretState := "env"
	if os.Getenv("TASKBOARD_FILE_SECRET") == "" {
		if st, err := os.Stat(fileSecretPath()); err == nil {
			secretState = fmt.Sprintf("persisted file %s (%d bytes)", fileSecretPath(), st.Size())
		} else {
			secretState = "will be auto-generated on first start at " + fileSecretPath()
		}
	}
	matrix := map[string][]string{}
	for from, targets := range delegateMatrix {
		matrix[from] = targets
	}
	report := map[string]interface{}{
		"version": version, "agents": agentIDs,
		"agents_with_tokens": func() []string {
			ids := []string{}
			for id := range toks {
				ids = append(ids, id)
			}
			sort.Strings(ids)
			return ids
		}(),
		"delegate_matrix": matrix, "steer_roles": steerRoleList(),
		"port": port, "data_dir": dataDir, "db": dbPath, "db_state": dbState,
		"backup_state": bakState, "backup2_state": bak2State,
		"ledger_gen": ledgerGen, "instance_lock": instanceLockState(),
		"steer_log": steerState, "file_secret": secretState,
		"errors": errs, "warnings": warns,
	}
	report["tasks"] = ledgerTasks
	if jsonOut {
		b, _ := json.MarshalIndent(report, "", "  ")
		fmt.Println(string(b))
	} else {
		fmt.Printf("taskboard doctor — version %s\n", version)
		fmt.Printf("agents: %v (with tokens: %v)\n", agentIDs, report["agents_with_tokens"])
		fmt.Printf("delegate matrix: %v\nsteer roles: %v\n", matrix, steerRoleList())
		fmt.Printf("port %s, data %s, db %s [%s gen=%d], backup [%s], backup2 [%s]\n", port, dataDir, dbPath, dbState, ledgerGen, bakState, bak2State)
		fmt.Printf("instance lock: %s\n", instanceLockState())
		fmt.Printf("steer log: %s\nfile secret: %s\n", steerState, secretState)
		for _, w := range warns {
			fmt.Println("warning:", w)
		}
		for _, e := range errs {
			fmt.Println("ERROR:", e)
		}
		if len(errs) == 0 {
			fmt.Println("doctor: OK")
		}
	}
	if len(errs) > 0 {
		return 1
	}
	return 0
}
