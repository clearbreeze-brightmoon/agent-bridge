package main

import "testing"

func envFrom(m map[string]string) func(string) (string, bool) {
	return func(k string) (string, bool) { v, ok := m[k]; return v, ok }
}

func TestSeedConfigUnchanged(t *testing.T) {
	ids, delegate, steer, err := loadAgentConfig(envFrom(nil))
	if err != nil {
		t.Fatal(err)
	}
	if len(ids) != 5 {
		t.Fatalf("seed roster changed: %v", ids)
	}
	// Historical duty boundaries.
	cases := []struct {
		from, to string
		want     bool
	}{
		{"host", "worker", true}, {"host", "host", true},
		{"brain", "coder", true}, {"brain", "worker", true},
		{"brain", "host", false}, {"brain", "brain", false},
		{"coder", "worker", true}, {"coder", "coder", false},
		{"worker", "worker", false}, {"server", "worker", false},
		{"host", "nope", false},
	}
	// canDelegate reads the package-level matrix; swap in the loaded one.
	oldIDs, oldMatrix, oldSteer := agentIDs, delegateMatrix, steerAgents
	agentIDs, delegateMatrix, steerAgents = ids, delegate, steer
	defer func() { agentIDs, delegateMatrix, steerAgents = oldIDs, oldMatrix, oldSteer }()
	for _, c := range cases {
		if got := canDelegate(c.from, c.to); got != c.want {
			t.Errorf("canDelegate(%s,%s)=%v want %v", c.from, c.to, got, c.want)
		}
	}
	if !canSteerAny("host") || !canSteerAny("brain") || canSteerAny("worker") {
		t.Error("default steer roles must be host+brain")
	}
}

func TestExtraAgentFromEnv(t *testing.T) {
	ids, delegate, steer, err := loadAgentConfig(envFrom(map[string]string{
		"TASKBOARD_AGENTS":            "laptop, reviewer",
		"TASKBOARD_DELEGATE_LAPTOP":   "",
		"TASKBOARD_DELEGATE_BRAIN":    "coder,worker,laptop",
		"TASKBOARD_STEER_AGENTS":      "host,reviewer",
		"TASKBOARD_DELEGATE_CODER":    "worker,laptop",
		"TASKBOARD_DELEGATE_WORKER":   "",
		"TASKBOARD_DELEGATE_HOST":     "*",
		"TASKBOARD_DELEGATE_SERVER":   "",
		"TASKBOARD_DELEGATE_REVIEW":   "",
		"TASKBOARD_DELEGATE_REVIEWER": "laptop",
	}))
	if err != nil {
		t.Fatal(err)
	}
	if len(ids) != 7 || ids[5] != "laptop" || ids[6] != "reviewer" {
		t.Fatalf("roster: %v", ids)
	}
	oldIDs, oldMatrix, oldSteer := agentIDs, delegateMatrix, steerAgents
	agentIDs, delegateMatrix, steerAgents = ids, delegate, steer
	defer func() { agentIDs, delegateMatrix, steerAgents = oldIDs, oldMatrix, oldSteer }()
	if !canDelegate("host", "laptop") {
		t.Error("host wildcard must cover extra agents")
	}
	if !canDelegate("brain", "laptop") || !canDelegate("reviewer", "laptop") {
		t.Error("env delegate rows not applied")
	}
	if canDelegate("laptop", "worker") {
		t.Error("extra agent without delegate row must not delegate")
	}
	if canSteerAny("brain") || !canSteerAny("reviewer") {
		t.Error("TASKBOARD_STEER_AGENTS override not applied")
	}
}

func TestAgentConfigErrors(t *testing.T) {
	bad := []map[string]string{
		{"TASKBOARD_AGENTS": "bad-id"}, // hyphen
		{"TASKBOARD_AGENTS": "9lives"}, // leading digit
		{"TASKBOARD_AGENTS": "laptop", "TASKBOARD_DELEGATE_LAPTOP": "ghost"},
		{"TASKBOARD_AGENTS": "laptop", "TASKBOARD_DELEGATE_LAPTOP": "laptop"},
		{"TASKBOARD_AGENTS": "laptop", "TASKBOARD_DELEGATE_LAPTOP": "*,worker"},
		{"TASKBOARD_STEER_AGENTS": "ghost"},
	}
	for i, env := range bad {
		if _, _, _, err := loadAgentConfig(envFrom(env)); err == nil {
			t.Errorf("case %d: expected error, got nil (%v)", i, env)
		}
	}
	// Duplicates and seed repeats are ignored, not errors.
	ids, err := parseAgentList("host,laptop,laptop")
	if err != nil || len(ids) != 6 {
		t.Errorf("dup handling: %v %v", ids, err)
	}
}
