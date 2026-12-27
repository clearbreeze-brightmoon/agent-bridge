package main

import (
	"os"
	"strings"
	"testing"
)

func TestPlaceholderTokensRejected(t *testing.T) {
	for _, tok := range []string{
		"replace-with-random-token", "changeme", "your-token-here",
		"<insert-token>", "placeholder123", "example-token",
	} {
		if !isPlaceholderToken(tok) {
			t.Errorf("isPlaceholderToken(%q) = false, want true", tok)
		}
	}
	for _, tok := range []string{
		"9f2c1ab47e0d4c8a9b1e2f3a4b5c6d7e8f90a1b2c3d4e5f6a7b8c9d0e1f2a3b4c",
		"correct-horse-battery-staple-42",
	} {
		if isPlaceholderToken(tok) {
			t.Errorf("isPlaceholderToken(%q) = true, want false", tok)
		}
	}
}

func TestValidateTokensPlaceholderAndDuplicate(t *testing.T) {
	clear := func() {
		for _, id := range agentIDs {
			os.Unsetenv("TASKBOARD_TOKEN_" + strings.ToUpper(id))
		}
	}
	clear()
	defer clear()
	os.Setenv("TASKBOARD_LEGACY_TOKENS", "0")
	defer os.Unsetenv("TASKBOARD_LEGACY_TOKENS")

	os.Setenv("TASKBOARD_TOKEN_HOST", "replace-with-random-token")
	if err := validateTokens(); err == nil || !strings.Contains(err.Error(), "placeholder") {
		t.Fatalf("placeholder: err=%v", err)
	}
	os.Setenv("TASKBOARD_TOKEN_HOST", "host-secret-0123456789abcdef")
	os.Setenv("TASKBOARD_TOKEN_WORKER", "host-secret-0123456789abcdef")
	if err := validateTokens(); err == nil || !strings.Contains(err.Error(), "duplicate") {
		t.Fatalf("duplicate: err=%v", err)
	}
	os.Setenv("TASKBOARD_TOKEN_WORKER", "worker-secret-0123456789abcdef")
	if err := validateTokens(); err != nil {
		t.Fatalf("distinct real tokens: err=%v", err)
	}
}
