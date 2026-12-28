package skills

import "embed"

// FS embeds the official Siroq AI Agent Skills (SKILL.md) directly into the
// single Go binary so `siroq init` and `siroq skill` work completely offline.
//
//go:embed all:siroq-mediation
var FS embed.FS
