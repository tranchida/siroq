package scaffold_test

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/tranchida/siroq/internal/broker"
	"github.com/tranchida/siroq/internal/bundle"
	"github.com/tranchida/siroq/internal/crypto"
	"github.com/tranchida/siroq/internal/engine"
	"github.com/tranchida/siroq/internal/scaffold"
	"github.com/tranchida/siroq/internal/testrunner"
)

type staticConfigLookup map[string]broker.ConfigRecord

func (m staticConfigLookup) Lookup(scope, key string) (broker.ConfigRecord, bool) {
	rec, ok := m[scope+":"+key]
	return rec, ok
}

func TestInitAllTemplatesValidateAndPassOfflineTests(t *testing.T) {
	keyHex, err := crypto.GenerateKey()
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	seal, err := crypto.NewSealFromString(keyHex)
	if err != nil {
		t.Fatalf("NewSealFromString: %v", err)
	}

	for _, tmpl := range scaffold.Templates() {
		t.Run(tmpl.Name, func(t *testing.T) {
			medName := "demo-" + strings.ReplaceAll(tmpl.Name, "_", "-")
			dir := filepath.Join(t.TempDir(), medName)

			res, err := scaffold.Init(scaffold.InitOptions{
				Name:         medName,
				Dir:          dir,
				Template:     tmpl.Name,
				TargetGroup:  "edge",
				Description:  `Handles "quoted" & standard events`,
				IncludeSkill: true,
			})
			if err != nil {
				t.Fatalf("Init(%s) error = %v", tmpl.Name, err)
			}
			if res.Name != medName || res.Template != tmpl.Name {
				t.Fatalf("unexpected InitResult: %+v", res)
			}
			if len(res.SkillPaths) != 1 || res.SkillPaths[0] != ".agents/skills/siroq-mediation/SKILL.md" {
				t.Fatalf("SkillPaths = %v, want [.agents/skills/siroq-mediation/SKILL.md]", res.SkillPaths)
			}

			// Verify skill file exists on disk with Agent Skills frontmatter.
			skillBytes, err := os.ReadFile(filepath.Join(dir, ".agents", "skills", "siroq-mediation", "SKILL.md"))
			if err != nil {
				t.Fatalf("reading scaffolded SKILL.md: %v", err)
			}
			if !strings.Contains(string(skillBytes), "name: siroq-mediation") {
				t.Fatalf("SKILL.md missing frontmatter name")
			}

			// Pack directory and verify hidden files (.agents, .gitignore) are excluded from the ZIP bundle.
			b, err := bundle.PackDirectory(dir)
			if err != nil {
				t.Fatalf("PackDirectory(%s) error = %v", tmpl.Name, err)
			}
			if b.Manifest.Metadata.Name != medName {
				t.Fatalf("manifest name = %q, want %q", b.Manifest.Metadata.Name, medName)
			}
			if b.Manifest.Spec.TargetGroup != "edge" {
				t.Fatalf("targetGroup = %q, want edge", b.Manifest.Spec.TargetGroup)
			}
			for rel := range b.Resources {
				if strings.HasPrefix(rel, ".") || strings.Contains(rel, ".agents") {
					t.Fatalf("hidden file %q leaked into packed bundle", rel)
				}
			}

			// Build config lookup with sample values for all declared properties & secrets.
			lookup := staticConfigLookup{}
			for _, prop := range b.Manifest.Spec.RequiredProperties {
				val := "sample-value"
				if prop == "api.url" {
					val = "https://api.example.com/v1/items"
				}
				lookup[medName+":"+prop] = broker.ConfigRecord{
					Scope:    medName,
					Key:      prop,
					ValueEnc: val,
				}
			}
			for _, sec := range b.Manifest.Spec.RequiredSecrets {
				enc, encErr := seal.Encrypt("super-secret-value", medName+":"+sec)
				if encErr != nil {
					t.Fatalf("Encrypt secret %s: %v", sec, encErr)
				}
				lookup[medName+":"+sec] = broker.ConfigRecord{
					Scope:    medName,
					Key:      sec,
					ValueEnc: enc,
					IsSecret: true,
				}
			}

			// Dry-run validate with Siroq engine (GoCamel YAML + JS scripts + placeholders).
			routes, err := engine.ValidateBundle(b, lookup, seal, engine.ComponentPolicy{})
			if err != nil {
				t.Fatalf("ValidateBundle(%s) error = %v", tmpl.Name, err)
			}
			if len(routes) == 0 {
				t.Fatalf("ValidateBundle(%s) returned no routes", tmpl.Name)
			}

			// Execute all offline integration tests with siroq test runner.
			report, err := testrunner.RunPath(context.Background(), dir, testrunner.RunOptions{})
			if err != nil {
				t.Fatalf("testrunner.RunPath(%s) error = %v", tmpl.Name, err)
			}
			if !report.OK() || report.Failed != 0 || report.Passed == 0 {
				t.Fatalf("template %s tests did not pass: passed=%d failed=%d suites=%+v",
					tmpl.Name, report.Passed, report.Failed, report.Suites)
			}
		})
	}
}

func TestInitNoSkillAndConflictHandling(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "my-service")

	res, err := scaffold.Init(scaffold.InitOptions{
		Name:         "my-service",
		Dir:          dir,
		Template:     scaffold.TemplateMinimal,
		IncludeSkill: false,
	})
	if err != nil {
		t.Fatalf("Init without skill failed: %v", err)
	}
	if len(res.SkillPaths) != 0 {
		t.Fatalf("expected no skill paths, got %v", res.SkillPaths)
	}
	if _, err := os.Stat(filepath.Join(dir, ".agents")); !os.IsNotExist(err) {
		t.Fatalf("expected no .agents directory when IncludeSkill=false")
	}

	// Second init without Force must fail cleanly.
	if _, err := scaffold.Init(scaffold.InitOptions{
		Name:     "my-service",
		Dir:      dir,
		Template: scaffold.TemplateMinimal,
	}); err == nil || !strings.Contains(err.Error(), "--force") {
		t.Fatalf("expected conflict error mentioning --force, got %v", err)
	}

	// With Force=true it should succeed.
	if _, err := scaffold.Init(scaffold.InitOptions{
		Name:     "my-service",
		Dir:      dir,
		Template: scaffold.TemplateMinimal,
		Force:    true,
	}); err != nil {
		t.Fatalf("Init with Force=true failed: %v", err)
	}
}

func TestInitValidationErrors(t *testing.T) {
	base := t.TempDir()
	cases := []struct {
		name string
		opts scaffold.InitOptions
		want string
	}{
		{
			name: "invalid mediation name",
			opts: scaffold.InitOptions{Name: "Bad Name!", Dir: filepath.Join(base, "a")},
			want: "invalid mediation name",
		},
		{
			name: "invalid target group",
			opts: scaffold.InitOptions{Name: "good-name", TargetGroup: "INVALID", Dir: filepath.Join(base, "b")},
			want: "invalid target group",
		},
		{
			name: "unknown template",
			opts: scaffold.InitOptions{Name: "good-name", Template: "does-not-exist", Dir: filepath.Join(base, "c")},
			want: "unknown template",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := scaffold.Init(tc.opts)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("Init() error = %v, want substring %q", err, tc.want)
			}
		})
	}
}

func TestSanitizeMediationName(t *testing.T) {
	tests := []struct {
		in   string
		want string
	}{
		{"Orders Sync!", "orders-sync"},
		{"  My_App 2026  ", "my_app-2026"},
		{"---", "my-mediation"},
		{"already-valid_1", "already-valid_1"},
	}
	for _, tc := range tests {
		if got := scaffold.SanitizeMediationName(tc.in); got != tc.want {
			t.Errorf("SanitizeMediationName(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestInstallSkillTargets(t *testing.T) {
	projectDir := t.TempDir()
	homeDir := t.TempDir()

	// Project-local install for "all" writes .agents, .claude, and .cursor.
	res, err := scaffold.InstallSkill(scaffold.SkillInstallOptions{
		Target: scaffold.SkillTargetAll,
		Dir:    projectDir,
	})
	if err != nil {
		t.Fatalf("InstallSkill(local, all) error = %v", err)
	}
	if len(res.Written) != 3 {
		t.Fatalf("expected 3 local skill paths, got %v", res.Written)
	}
	for _, p := range res.Written {
		if _, err := os.Stat(p); err != nil {
			t.Fatalf("expected skill file at %s: %v", p, err)
		}
	}

	// Re-installing without Force fails.
	if _, err := scaffold.InstallSkill(scaffold.SkillInstallOptions{
		Target: scaffold.SkillTargetClaude,
		Dir:    projectDir,
	}); err == nil || !strings.Contains(err.Error(), "--force") {
		t.Fatalf("expected overwrite protection error, got %v", err)
	}

	// Global install for "all" writes ~/.agents, ~/.gemini/config, ~/.claude, ~/.cursor.
	gRes, err := scaffold.InstallSkill(scaffold.SkillInstallOptions{
		Target:  scaffold.SkillTargetAll,
		Global:  true,
		HomeDir: homeDir,
	})
	if err != nil {
		t.Fatalf("InstallSkill(global, all) error = %v", err)
	}
	if len(gRes.Written) != 4 {
		t.Fatalf("expected 4 global skill paths, got %v", gRes.Written)
	}
	wantAgy := filepath.Join(homeDir, ".gemini", "config", "skills", "siroq-mediation", "SKILL.md")
	if _, err := os.Stat(wantAgy); err != nil {
		t.Fatalf("expected global antigravity skill at %s: %v", wantAgy, err)
	}
}
