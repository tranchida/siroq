package ui

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"
)

// DiffLine represents a single line in a server-rendered unified diff.
type DiffLine struct {
	Kind    string // "ctx" | "add" | "del"
	OldLine int
	NewLine int
	Text    string
}

const maxDiffLines = 400

// ComputeLineDiff computes a clean line-by-line diff between before and after.
// Inputs exceeding maxDiffLines are bounded so UI diff rendering stays fast.
func ComputeLineDiff(before, after string) []DiffLine {
	a := splitLines(before)
	b := splitLines(after)

	if len(a) > maxDiffLines {
		a = a[:maxDiffLines]
	}
	if len(b) > maxDiffLines {
		b = b[:maxDiffLines]
	}

	m, n := len(a), len(b)
	lcs := make([][]int, m+1)
	for i := range lcs {
		lcs[i] = make([]int, n+1)
	}
	for i := m - 1; i >= 0; i-- {
		for j := n - 1; j >= 0; j-- {
			if a[i] == b[j] {
				lcs[i][j] = lcs[i+1][j+1] + 1
			} else if lcs[i+1][j] >= lcs[i][j+1] {
				lcs[i][j] = lcs[i+1][j]
			} else {
				lcs[i][j] = lcs[i][j+1]
			}
		}
	}

	var out []DiffLine
	i, j := 0, 0
	for i < m && j < n {
		if a[i] == b[j] {
			out = append(out, DiffLine{Kind: "ctx", OldLine: i + 1, NewLine: j + 1, Text: a[i]})
			i++
			j++
		} else if lcs[i+1][j] >= lcs[i][j+1] {
			out = append(out, DiffLine{Kind: "del", OldLine: i + 1, Text: a[i]})
			i++
		} else {
			out = append(out, DiffLine{Kind: "add", NewLine: j + 1, Text: b[j]})
			j++
		}
	}
	for i < m {
		out = append(out, DiffLine{Kind: "del", OldLine: i + 1, Text: a[i]})
		i++
	}
	for j < n {
		out = append(out, DiffLine{Kind: "add", NewLine: j + 1, Text: b[j]})
		j++
	}
	return out
}

func splitLines(s string) []string {
	if s == "" {
		return nil
	}
	s = strings.ReplaceAll(s, "\r\n", "\n")
	return strings.Split(s, "\n")
}

// HasDiffChanges reports whether a computed diff contains any additions or deletions.
func HasDiffChanges(lines []DiffLine) bool {
	for _, l := range lines {
		if l.Kind != "ctx" {
			return true
		}
	}
	return false
}

// FormatPayloadForDisplay pretty-prints JSON or detects XML/text/binary payloads.
func FormatPayloadForDisplay(raw []byte) (formatted string, kind string) {
	if len(raw) == 0 {
		return "", "empty"
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) > 0 && (trimmed[0] == '{' || trimmed[0] == '[') && json.Valid(trimmed) {
		var buf bytes.Buffer
		if err := json.Indent(&buf, trimmed, "", "  "); err == nil {
			return buf.String(), "json"
		}
	}
	if !utf8.Valid(raw) {
		previewLen := min(len(raw), 512)
		return fmt.Sprintf("Binary payload (%s)\n\n%s", FormatBytes(uint64(len(raw))), hex.Dump(raw[:previewLen])), "binary"
	}
	text := string(raw)
	if len(trimmed) > 0 && trimmed[0] == '<' {
		return text, "xml"
	}
	return text, "text"
}

// FormatBytes renders a byte count in human-readable IEC units.
func FormatBytes(n uint64) string {
	switch {
	case n >= 1<<30:
		return fmt.Sprintf("%.1f Gio", float64(n)/float64(1<<30))
	case n >= 1<<20:
		return fmt.Sprintf("%.1f Mio", float64(n)/float64(1<<20))
	case n >= 1<<10:
		return fmt.Sprintf("%.1f Kio", float64(n)/float64(1<<10))
	default:
		return fmt.Sprintf("%d o", n)
	}
}

// FormatTimestamp renders a UTC timestamp in concise tabular operator format.
func FormatTimestamp(t time.Time) string {
	if t.IsZero() {
		return "—"
	}
	return t.UTC().Format("2006-01-02 15:04:05")
}

// RelativeTime renders a compact French relative duration from now.
func RelativeTime(t time.Time) string {
	if t.IsZero() {
		return "jamais"
	}
	d := time.Since(t)
	if d < 0 {
		d = 0
	}
	switch {
	case d < 5*time.Second:
		return "à l'instant"
	case d < time.Minute:
		return fmt.Sprintf("il y a %ds", int(d.Seconds()))
	case d < time.Hour:
		return fmt.Sprintf("il y a %d min", int(d.Minutes()))
	case d < 24*time.Hour:
		return fmt.Sprintf("il y a %dh", int(d.Hours()))
	default:
		return fmt.Sprintf("il y a %dj", int(d.Hours()/24))
	}
}
