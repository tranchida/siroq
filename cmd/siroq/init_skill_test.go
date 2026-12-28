package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestCLIInitTestAndSkill(t *testing.T) {
	tmp := t.TempDir()
	projDir := filepath.Join(tmp, "payments-bridge")

	// Positional arg before flags must be parsed cleanly.
	if err := run([]string{"init", "payments-bridge", "--template", "http-bridge", "--dir", projDir}); err != nil {
		t.Fatalf("siroq init failed: %v", err)
	}

	// Run offline mediation tests on the freshly scaffolded directory via CLI.
	if err := run([]string{"test", projDir}); err != nil {
		t.Fatalf("siroq test on scaffolded bundle failed: %v", err)
	}

	// Verify list-templates succeeds.
	if err := run([]string{"init", "--list-templates"}); err != nil {
		t.Fatalf("siroq init --list-templates failed: %v", err)
	}

	// Install Claude skill into the same project dir.
	if err := run([]string{"skill", "install", "--target", "claude", "--dir", projDir}); err != nil {
		t.Fatalf("siroq skill install failed: %v", err)
	}
	claudeSkill := filepath.Join(projDir, ".claude", "skills", "siroq-mediation", "SKILL.md")
	if _, err := os.Stat(claudeSkill); err != nil {
		t.Fatalf("expected claude SKILL.md at %s: %v", claudeSkill, err)
	}

	// Export skill to a standalone file.
	exported := filepath.Join(tmp, "exported-skill.md")
	if err := run([]string{"skill", "export", "--out", exported}); err != nil {
		t.Fatalf("siroq skill export failed: %v", err)
	}
	raw, err := os.ReadFile(exported)
	if err != nil {
		t.Fatalf("reading exported skill: %v", err)
	}
	if !strings.Contains(string(raw), "name: siroq-mediation") {
		t.Fatalf("exported skill missing frontmatter")
	}

	// Targets listing succeeds.
	if err := run([]string{"skill", "targets"}); err != nil {
		t.Fatalf("siroq skill targets failed: %v", err)
	}
}
