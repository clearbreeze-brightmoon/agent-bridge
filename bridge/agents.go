// Agent roster configuration (0.4.0): adding an agent is an env change,
// not a code change. The five seed roles keep their historical duty
// boundaries; extra agents are declared via env:
//
//	TASKBOARD_AGENTS=laptop,reviewer
//	TASKBOARD_TOKEN_LAPTOP=<random>          (one token per agent)
//	TASKBOARD_DELEGATE_LAPTOP=worker         (comma list, or * for anyone;
//	                                          unset = seed row / may not
//	                                          delegate; set-but-empty =
//	                                          row revoked, even for seeds)
//	TASKBOARD_STEER_AGENTS=host,brain,reviewer
//	                                          (who may steer any task;
//	                                          default host,brain. A task's
//	                                          creator may always steer it.)
//
// Agent IDs: lowercase letters, digits, underscore (no hyphen: the token
// env var is TASKBOARD_TOKEN_<UPPERCASE_ID>).
package main

import (
	"fmt"
	"os"
	"regexp"
	"strings"
)

var seedAgents = []string{"host", "brain", "coder", "worker", "server"}

// seed delegation matrix (duty boundaries, not hierarchy). host = anyone
// is represented by the "*" wildcard so extra agents are included.
var seedDelegate = map[string][]string{
	"host":  {"*"},
	"brain": {"coder", "worker"},
	"coder": {"worker"},
}

var agentIDRe = regexp.MustCompile(`^[a-z][a-z0-9_]{0,31}$`)

// parseAgentList parses TASKBOARD_AGENTS. Pure for tests.
func parseAgentList(extra string) ([]string, error) {
	ids := append([]string{}, seedAgents...)
	seen := map[string]bool{}
	for _, id := range ids {
		seen[id] = true
	}
	for _, raw := range strings.Split(extra, ",") {
		id := strings.TrimSpace(strings.ToLower(raw))
		if id == "" {
			continue
		}
		if !agentIDRe.MatchString(id) {
			return nil, fmt.Errorf("invalid agent id %q (lowercase letters/digits/underscore, start with a letter, max 32)", id)
		}
		if seen[id] {
			continue // seed or duplicate: ignore, not an error
		}
		seen[id] = true
		ids = append(ids, id)
	}
	return ids, nil
}

// parseDelegateTargets parses one TASKBOARD_DELEGATE_<ID> value.
// "*" alone means anyone. Unknown targets are an error (typo guard).
func parseDelegateTargets(id, raw string, known map[string]bool) ([]string, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, nil
	}
	if raw == "*" {
		return []string{"*"}, nil
	}
	out := []string{}
	for _, part := range strings.Split(raw, ",") {
		to := strings.TrimSpace(strings.ToLower(part))
		if to == "" {
			continue
		}
		if to == "*" {
			return nil, fmt.Errorf("TASKBOARD_DELEGATE_%s: * must be the only value", strings.ToUpper(id))
		}
		if !known[to] {
			return nil, fmt.Errorf("TASKBOARD_DELEGATE_%s: unknown target agent %q (declare it in TASKBOARD_AGENTS first)", strings.ToUpper(id), to)
		}
		if to == id {
			return nil, fmt.Errorf("TASKBOARD_DELEGATE_%s: an agent may not delegate to itself", strings.ToUpper(id))
		}
		out = append(out, to)
	}
	return out, nil
}

// loadAgentConfig reads env once at startup. lookup distinguishes
// unset from set-but-empty: TASKBOARD_DELEGATE_<ID>= (present,
// empty) revokes that agent's delegation row entirely — including
// seed rows (host/brain/coder) — while unset keeps the seed row.
// Same for TASKBOARD_STEER_AGENTS= (no steer roles). On error it
// returns the seed-only config plus the error; main() refuses to
// start so a typo never silently drops an agent or widens
// permissions.
func loadAgentConfig(lookup func(string) (string, bool)) ([]string, map[string][]string, map[string]bool, error) {
	getenv := func(k string) string { v, _ := lookup(k); return v }
	ids, err := parseAgentList(getenv("TASKBOARD_AGENTS"))
	if err != nil {
		return seedAgents, seedDelegate, map[string]bool{"host": true, "brain": true}, err
	}
	known := map[string]bool{}
	for _, id := range ids {
		known[id] = true
	}
	delegate := map[string][]string{}
	for from, targets := range seedDelegate {
		delegate[from] = append([]string{}, targets...)
	}
	for _, id := range ids {
		raw, present := lookup("TASKBOARD_DELEGATE_" + strings.ToUpper(id))
		if !present {
			continue // unset: seed default (or none for extra agents)
		}
		// Present (even empty) overrides the seed row; empty
		// parses to no targets = delegation revoked.
		targets, err := parseDelegateTargets(id, raw, known)
		if err != nil {
			return ids, delegate, nil, err
		}
		delegate[id] = targets
	}
	steer := map[string]bool{"host": true, "brain": true}
	if raw, present := lookup("TASKBOARD_STEER_AGENTS"); present {
		raw = strings.TrimSpace(raw)
		steer = map[string]bool{}
		for _, part := range strings.Split(raw, ",") {
			id := strings.TrimSpace(strings.ToLower(part))
			if id == "" {
				continue
			}
			if !known[id] {
				return ids, delegate, nil, fmt.Errorf("TASKBOARD_STEER_AGENTS: unknown agent %q", id)
			}
			steer[id] = true
		}
	}
	return ids, delegate, steer, nil
}

var (
	agentIDs, delegateMatrix, steerAgents, agentConfigErr = loadAgentConfig(os.LookupEnv)
)

func knownAgent(id string) bool {
	for _, a := range agentIDs {
		if a == id {
			return true
		}
	}
	return false
}

// canDelegate encodes duty boundaries, not hierarchy.
func canDelegate(from, to string) bool {
	if !knownAgent(to) {
		return false
	}
	for _, t := range delegateMatrix[from] {
		if t == "*" || t == to {
			return true
		}
	}
	return false
}

// canSteerAny: strong-model roles allowed to course-correct any task.
// A task's creator may always steer its own task (checked by caller).
func canSteerAny(agent string) bool { return steerAgents[agent] }
