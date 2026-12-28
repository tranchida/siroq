package scaffold

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/tranchida/siroq/skills"
)

const (
	// SkillName is the canonical Agent Skills identifier for Siroq mediations.
	SkillName = "siroq-mediation"

	SkillTargetAgents      = "agents"
	SkillTargetClaude      = "claude"
	SkillTargetCursor      = "cursor"
	SkillTargetCodex       = "codex"
	SkillTargetAntigravity = "antigravity"
	SkillTargetAll         = "all"
)

// SkillTargetInfo describes a supported AI agent target for skill installation.
type SkillTargetInfo struct {
	Name        string
	LocalPath   string
	GlobalPath  string
	Description string
}

// SkillTargets returns supported --target values for `siroq skill install`.
func SkillTargets() []SkillTargetInfo {
	return []SkillTargetInfo{
		{
			Name:        SkillTargetAgents,
			LocalPath:   ".agents/skills/siroq-mediation/SKILL.md",
			GlobalPath:  "~/.agents/skills/siroq-mediation/SKILL.md",
			Description: "Cross-agent standard (Antigravity workspace, Codex, Agent Skills)",
		},
		{
			Name:        SkillTargetClaude,
			LocalPath:   ".claude/skills/siroq-mediation/SKILL.md",
			GlobalPath:  "~/.claude/skills/siroq-mediation/SKILL.md",
			Description: "Claude Code",
		},
		{
			Name:        SkillTargetCursor,
			LocalPath:   ".cursor/skills/siroq-mediation/SKILL.md",
			GlobalPath:  "~/.cursor/skills/siroq-mediation/SKILL.md",
			Description: "Cursor",
		},
		{
			Name:        SkillTargetCodex,
			LocalPath:   ".agents/skills/siroq-mediation/SKILL.md",
			GlobalPath:  "~/.agents/skills/siroq-mediation/SKILL.md",
			Description: "OpenAI Codex",
		},
		{
			Name:        SkillTargetAntigravity,
			LocalPath:   ".agents/skills/siroq-mediation/SKILL.md",
			GlobalPath:  "~/.gemini/config/skills/siroq-mediation/SKILL.md",
			Description: "Google Antigravity",
		},
		{
			Name:        SkillTargetAll,
			LocalPath:   ".agents + .claude + .cursor",
			GlobalPath:  "~/.agents + ~/.gemini/config + ~/.claude + ~/.cursor",
			Description: "Install into all supported agent skill directories",
		},
	}
}

// SkillContent returns the embedded SKILL.md bytes for siroq-mediation.
func SkillContent() ([]byte, error) {
	return skills.FS.ReadFile(SkillName + "/SKILL.md")
}

// SkillInstallOptions configures installing the siroq-mediation AI skill.
type SkillInstallOptions struct {
	Target  string
	Global  bool
	Dir     string
	HomeDir string
	Force   bool
}

// SkillInstallResult reports the files written by InstallSkill.
type SkillInstallResult struct {
	Written []string
}

// ResolveSkillPaths computes the deduplicated destination SKILL.md paths for opts.
func ResolveSkillPaths(opts SkillInstallOptions) ([]string, error) {
	target := strings.ToLower(strings.TrimSpace(opts.Target))
	if target == "" {
		target = SkillTargetAgents
	}

	var baseDir string
	if opts.Global {
		baseDir = strings.TrimSpace(opts.HomeDir)
		if baseDir == "" {
			home, err := os.UserHomeDir()
			if err != nil {
				return nil, fmt.Errorf("resolving user home directory: %w", err)
			}
			baseDir = home
		}
	} else {
		baseDir = strings.TrimSpace(opts.Dir)
		if baseDir == "" {
			baseDir = "."
		}
	}

	skillSub := filepath.Join("skills", SkillName, "SKILL.md")

	var raw []string
	if opts.Global {
		switch target {
		case SkillTargetAgents, SkillTargetCodex:
			raw = []string{filepath.Join(baseDir, ".agents", skillSub)}
		case SkillTargetAntigravity:
			raw = []string{filepath.Join(baseDir, ".gemini", "config", skillSub)}
		case SkillTargetClaude:
			raw = []string{filepath.Join(baseDir, ".claude", skillSub)}
		case SkillTargetCursor:
			raw = []string{filepath.Join(baseDir, ".cursor", skillSub)}
		case SkillTargetAll:
			raw = []string{
				filepath.Join(baseDir, ".agents", skillSub),
				filepath.Join(baseDir, ".gemini", "config", skillSub),
				filepath.Join(baseDir, ".claude", skillSub),
				filepath.Join(baseDir, ".cursor", skillSub),
			}
		default:
			return nil, fmt.Errorf("unknown skill target %q (expected: agents, claude, cursor, codex, antigravity, all)", target)
		}
	} else {
		switch target {
		case SkillTargetAgents, SkillTargetCodex, SkillTargetAntigravity:
			raw = []string{filepath.Join(baseDir, ".agents", skillSub)}
		case SkillTargetClaude:
			raw = []string{filepath.Join(baseDir, ".claude", skillSub)}
		case SkillTargetCursor:
			raw = []string{filepath.Join(baseDir, ".cursor", skillSub)}
		case SkillTargetAll:
			raw = []string{
				filepath.Join(baseDir, ".agents", skillSub),
				filepath.Join(baseDir, ".claude", skillSub),
				filepath.Join(baseDir, ".cursor", skillSub),
			}
		default:
			return nil, fmt.Errorf("unknown skill target %q (expected: agents, claude, cursor, codex, antigravity, all)", target)
		}
	}

	seen := make(map[string]struct{}, len(raw))
	out := make([]string, 0, len(raw))
	for _, p := range raw {
		cleaned := filepath.Clean(p)
		if _, ok := seen[cleaned]; ok {
			continue
		}
		seen[cleaned] = struct{}{}
		out = append(out, cleaned)
	}
	return out, nil
}

// InstallSkill writes the embedded siroq-mediation SKILL.md to the target path(s).
func InstallSkill(opts SkillInstallOptions) (*SkillInstallResult, error) {
	content, err := SkillContent()
	if err != nil {
		return nil, fmt.Errorf("reading embedded skill: %w", err)
	}

	paths, err := ResolveSkillPaths(opts)
	if err != nil {
		return nil, err
	}

	if !opts.Force {
		var existing []string
		for _, p := range paths {
			if _, err := os.Stat(p); err == nil {
				existing = append(existing, p)
			} else if !errors.Is(err, os.ErrNotExist) {
				return nil, fmt.Errorf("checking %s: %w", p, err)
			}
		}
		if len(existing) > 0 {
			return nil, fmt.Errorf("skill already exists at %s; pass --force to overwrite", strings.Join(existing, ", "))
		}
	}

	written := make([]string, 0, len(paths))
	for _, p := range paths {
		if err := os.MkdirAll(filepath.Dir(p), 0o750); err != nil {
			return nil, fmt.Errorf("creating directory for %s: %w", p, err)
		}
		if err := os.WriteFile(p, content, 0o644); err != nil { // #nosec G306 -- skill markdown file.
			return nil, fmt.Errorf("writing %s: %w", p, err)
		}
		written = append(written, p)
	}

	return &SkillInstallResult{Written: written}, nil
}
