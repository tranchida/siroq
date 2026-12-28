package scaffold

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"text/template"
)

const (
	// TemplateNATSJS is the default event-driven template with JS processor and tests.
	TemplateNATSJS = "nats-js"
	// TemplateMinimal is a pure YAML NATS JetStream mediation without JS scripts.
	TemplateMinimal = "minimal"
	// TemplateTimer is a polling singleton mediation demonstrating NATS KV leader election.
	TemplateTimer = "timer"
	// TemplateHTTPBridge calls an external HTTP API using scoped properties and secrets.
	TemplateHTTPBridge = "http-bridge"
)

var namePattern = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,62}$`)

// TemplateInfo describes a built-in mediation scaffold template.
type TemplateInfo struct {
	Name               string
	Description        string
	DefaultDescription string
	RequiredProperties []string
	RequiredSecrets    []string
	HasJS              bool
}

// Templates returns all built-in mediation templates in display order.
func Templates() []TemplateInfo {
	return []TemplateInfo{
		{
			Name:               TemplateNATSJS,
			Description:        "NATS JetStream + embedded JS processor + siroq.d.ts + offline & Node tests (default)",
			DefaultDescription: "Event-driven mediation with embedded JS business logic",
			RequiredProperties: []string{"env.name"},
			HasJS:              true,
		},
		{
			Name:               TemplateMinimal,
			Description:        "Minimal pure-YAML NATS JetStream mediation with DLQ wiring and offline tests",
			DefaultDescription: "Minimal YAML mediation forwarding and enriching messages",
			HasJS:              false,
		},
		{
			Name:               TemplateTimer,
			Description:        "Polling singleton timer mediation demonstrating NATS KV leader election and properties",
			DefaultDescription: "Scheduled singleton timer mediation",
			RequiredProperties: []string{"greeting.target"},
			HasJS:              false,
		},
		{
			Name:               TemplateHTTPBridge,
			Description:        "External HTTP API bridge with encrypted secrets, response mapping JS, and mocked HTTP tests",
			DefaultDescription: "HTTP API bridge mediation with response mapping",
			RequiredProperties: []string{"api.url"},
			RequiredSecrets:    []string{"api.token"},
			HasJS:              true,
		},
	}
}

// LookupTemplate returns metadata for a named template.
func LookupTemplate(name string) (TemplateInfo, bool) {
	normalized := strings.ToLower(strings.TrimSpace(name))
	for _, t := range Templates() {
		if t.Name == normalized {
			return t, true
		}
	}
	return TemplateInfo{}, false
}

// SanitizeMediationName converts an arbitrary directory or display name into a
// valid Siroq mediation identifier matching ^[a-z0-9][a-z0-9_-]{0,62}$.
func SanitizeMediationName(raw string) string {
	lower := strings.ToLower(strings.TrimSpace(raw))
	var b strings.Builder
	prevDash := false
	for _, r := range lower {
		switch {
		case (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9'):
			b.WriteRune(r)
			prevDash = false
		case r == '-' || r == '_':
			if b.Len() > 0 && !prevDash {
				b.WriteRune(r)
				prevDash = true
			}
		default:
			if b.Len() > 0 && !prevDash {
				b.WriteByte('-')
				prevDash = true
			}
		}
		if b.Len() >= 63 {
			break
		}
	}
	res := strings.TrimRight(b.String(), "-_")
	if res == "" {
		return "my-mediation"
	}
	return res
}

// InitOptions configures scaffolding of a new Siroq mediation workspace.
type InitOptions struct {
	Name         string
	Dir          string
	Template     string
	TargetGroup  string
	Description  string
	IncludeSkill bool
	SkillTarget  string
	Force        bool
}

// InitResult reports the files created by Init.
type InitResult struct {
	Name               string
	Dir                string
	Template           string
	CreatedFiles       []string
	SkillPaths         []string
	HasJS              bool
	RequiredProperties []string
	RequiredSecrets    []string
}

type templateData struct {
	Name        string
	TargetGroup string
	Description string
}

// Init scaffolds a new mediation project directory on disk.
func Init(opts InitOptions) (*InitResult, error) {
	name := strings.TrimSpace(opts.Name)
	if !namePattern.MatchString(name) {
		return nil, fmt.Errorf("invalid mediation name %q (must match %s, e.g. 'orders-sync')", name, namePattern.String())
	}

	group := strings.TrimSpace(opts.TargetGroup)
	if group == "" {
		group = "default"
	}
	if !namePattern.MatchString(group) {
		return nil, fmt.Errorf("invalid target group %q (must match %s)", group, namePattern.String())
	}

	tmplName := strings.TrimSpace(opts.Template)
	if tmplName == "" {
		tmplName = TemplateNATSJS
	}
	tmplInfo, ok := LookupTemplate(tmplName)
	if !ok {
		return nil, fmt.Errorf("unknown template %q (available: %s)", tmplName, strings.Join(templateNames(), ", "))
	}

	targetDir := strings.TrimSpace(opts.Dir)
	if targetDir == "" {
		targetDir = name
	}

	desc := strings.TrimSpace(opts.Description)
	if desc == "" {
		desc = tmplInfo.DefaultDescription
	}

	data := templateData{
		Name:        name,
		TargetGroup: group,
		Description: desc,
	}

	rendered, err := renderTemplateFiles(tmplInfo.Name, data)
	if err != nil {
		return nil, err
	}

	var skillRelPaths []string
	if opts.IncludeSkill {
		skillTarget := strings.TrimSpace(opts.SkillTarget)
		if skillTarget == "" {
			skillTarget = SkillTargetAgents
		}
		skillContent, err := SkillContent()
		if err != nil {
			return nil, fmt.Errorf("loading embedded AI skill: %w", err)
		}
		absPaths, err := ResolveSkillPaths(SkillInstallOptions{
			Target: skillTarget,
			Global: false,
			Dir:    targetDir,
		})
		if err != nil {
			return nil, err
		}
		for _, p := range absPaths {
			rel, relErr := filepath.Rel(targetDir, p)
			if relErr != nil {
				return nil, relErr
			}
			relSlash := filepath.ToSlash(rel)
			rendered[relSlash] = skillContent
			skillRelPaths = append(skillRelPaths, relSlash)
		}
	}

	// Pre-flight check so a conflict never leaves partially written files.
	relPaths := make([]string, 0, len(rendered))
	for rel := range rendered {
		relPaths = append(relPaths, rel)
	}
	sort.Strings(relPaths)

	if !opts.Force {
		var conflicts []string
		for _, rel := range relPaths {
			fullPath := filepath.Join(targetDir, filepath.FromSlash(rel))
			if _, err := os.Stat(fullPath); err == nil {
				conflicts = append(conflicts, rel)
			} else if !errors.Is(err, os.ErrNotExist) {
				return nil, fmt.Errorf("checking %s: %w", fullPath, err)
			}
		}
		if len(conflicts) > 0 {
			return nil, fmt.Errorf("refusing to overwrite existing files in %s (%s); pass --force to overwrite",
				targetDir, strings.Join(conflicts, ", "))
		}
	}

	if err := os.MkdirAll(targetDir, 0o750); err != nil {
		return nil, fmt.Errorf("creating directory %s: %w", targetDir, err)
	}

	for _, rel := range relPaths {
		fullPath := filepath.Join(targetDir, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(fullPath), 0o750); err != nil {
			return nil, fmt.Errorf("creating parent directory for %s: %w", rel, err)
		}
		if err := os.WriteFile(fullPath, rendered[rel], 0o644); err != nil { // #nosec G306 -- developer workspace scaffold files.
			return nil, fmt.Errorf("writing %s: %w", rel, err)
		}
	}

	return &InitResult{
		Name:               name,
		Dir:                targetDir,
		Template:           tmplInfo.Name,
		CreatedFiles:       relPaths,
		SkillPaths:         skillRelPaths,
		HasJS:              tmplInfo.HasJS,
		RequiredProperties: append([]string{}, tmplInfo.RequiredProperties...),
		RequiredSecrets:    append([]string{}, tmplInfo.RequiredSecrets...),
	}, nil
}

func renderTemplateFiles(tmplName string, data templateData) (map[string][]byte, error) {
	rawFiles := templateFileMap(tmplName)
	funcs := template.FuncMap{
		"yamlQuote": strconv.Quote,
	}
	out := make(map[string][]byte, len(rawFiles))
	for rel, src := range rawFiles {
		t, err := template.New(rel).Delims("[[", "]]").Funcs(funcs).Parse(src)
		if err != nil {
			return nil, fmt.Errorf("parsing internal template %s/%s: %w", tmplName, rel, err)
		}
		var buf bytes.Buffer
		if err := t.Execute(&buf, data); err != nil {
			return nil, fmt.Errorf("rendering internal template %s/%s: %w", tmplName, rel, err)
		}
		out[rel] = buf.Bytes()
	}
	return out, nil
}

func templateNames() []string {
	list := Templates()
	out := make([]string, 0, len(list))
	for _, t := range list {
		out = append(out, t.Name)
	}
	return out
}
