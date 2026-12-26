package audit

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"strconv"
	"strings"
	"unicode"

	"github.com/tranchida/siroq/internal/bundle"
)

// RedactedValue is the replacement marker used for masked headers, JSON fields,
// and scrubbed secrets.
const RedactedValue = "[REDACTED]"

const minScrubSecretLen = 4

var defaultMaskedHeaderKeys = []string{
	"authorization",
	"proxy-authorization",
	"cookie",
	"set-cookie",
	"x-api-key",
}

// Masker applies PII redaction on headers, JSON payloads, and free-form strings
// (URIs, error messages) according to a mediation's AuditConfig and resolved secrets.
type Masker struct {
	maskedHeaders map[string]struct{}
	jsonPaths     []compiledJSONPath
	secrets       []string
	replacer      *strings.Replacer
}

// NewMasker validates and compiles header rules, JSONPath expressions, and
// secret scrubbing patterns.
func NewMasker(cfg bundle.AuditConfig, resolvedSecrets []string) (*Masker, error) {
	maskedHeaders := make(map[string]struct{}, len(defaultMaskedHeaderKeys)+len(cfg.MaskHeaders))
	for _, k := range defaultMaskedHeaderKeys {
		maskedHeaders[k] = struct{}{}
	}
	for _, k := range cfg.MaskHeaders {
		norm := strings.ToLower(strings.TrimSpace(k))
		if norm != "" {
			maskedHeaders[norm] = struct{}{}
		}
	}

	jsonPaths := make([]compiledJSONPath, 0, len(cfg.MaskJSONPaths))
	for _, raw := range cfg.MaskJSONPaths {
		p, err := compileJSONPath(raw)
		if err != nil {
			return nil, fmt.Errorf("invalid maskJsonPaths entry %q: %w", raw, err)
		}
		jsonPaths = append(jsonPaths, p)
	}

	seenSecrets := make(map[string]struct{}, len(resolvedSecrets))
	secrets := make([]string, 0, len(resolvedSecrets))
	for _, s := range resolvedSecrets {
		if len(s) < minScrubSecretLen {
			continue
		}
		if _, exists := seenSecrets[s]; exists {
			continue
		}
		seenSecrets[s] = struct{}{}
		secrets = append(secrets, s)
	}
	sort.Slice(secrets, func(i, j int) bool {
		if len(secrets[i]) != len(secrets[j]) {
			return len(secrets[i]) > len(secrets[j])
		}
		return secrets[i] < secrets[j]
	})

	var replacer *strings.Replacer
	if len(secrets) > 0 {
		pairs := make([]string, 0, len(secrets)*2)
		for _, s := range secrets {
			pairs = append(pairs, s, RedactedValue)
		}
		replacer = strings.NewReplacer(pairs...)
	}

	return &Masker{
		maskedHeaders: maskedHeaders,
		jsonPaths:     jsonPaths,
		secrets:       secrets,
		replacer:      replacer,
	}, nil
}

// ScrubString replaces any resolved secret of length >= 4 (longest match first)
// with RedactedValue.
func (m *Masker) ScrubString(s string) string {
	if m == nil || s == "" || m.replacer == nil {
		return s
	}
	return m.replacer.Replace(s)
}

// MaskHeaders returns a copy of headers with sensitive header keys redacted
// (case-insensitively) and remaining header values scrubbed of resolved secrets.
func (m *Masker) MaskHeaders(headers map[string]string) map[string]string {
	if len(headers) == 0 {
		return map[string]string{}
	}
	out := make(map[string]string, len(headers))
	for k, v := range headers {
		if m != nil {
			if _, masked := m.maskedHeaders[strings.ToLower(strings.TrimSpace(k))]; masked {
				out[k] = RedactedValue
				continue
			}
		}
		out[k] = m.ScrubString(v)
	}
	return out
}

// MaskPayload masks configured JSONPath targets inside valid JSON payloads with
// RedactedValue while preserving large integer precision via json.Number.
// Non-JSON or empty payloads are returned unmodified.
func (m *Masker) MaskPayload(body []byte) []byte {
	if m == nil || len(body) == 0 || len(m.jsonPaths) == 0 {
		return body
	}
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 || !json.Valid(trimmed) {
		return body
	}

	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()

	var root any
	if err := dec.Decode(&root); err != nil {
		return body
	}
	// Ensure only a single JSON document was present.
	var trailing any
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		return body
	}

	for _, jp := range m.jsonPaths {
		applySteps(root, jp.steps, 0)
	}

	masked, err := json.Marshal(root)
	if err != nil {
		return body
	}
	return masked
}

type stepKind int

const (
	stepField stepKind = iota
	stepWildcard
	stepIndex
)

type pathStep struct {
	kind       stepKind
	name       string
	index      int
	descendant bool
}

type compiledJSONPath struct {
	raw   string
	steps []pathStep
}

func compileJSONPath(raw string) (compiledJSONPath, error) {
	s := strings.TrimSpace(raw)
	if s == "" || s[0] != '$' {
		return compiledJSONPath{}, errors.New("JSONPath must start with '$'")
	}
	pos := 1
	var steps []pathStep

	for pos < len(s) {
		descendant := false
		if s[pos] == '.' {
			if pos+1 < len(s) && s[pos+1] == '.' {
				descendant = true
				pos += 2
				if pos >= len(s) {
					return compiledJSONPath{}, errors.New("trailing '..' in JSONPath")
				}
			} else {
				pos++
				if pos >= len(s) {
					return compiledJSONPath{}, errors.New("trailing '.' in JSONPath")
				}
			}

			if s[pos] == '[' {
				step, nextPos, err := parseBracketStep(s, pos, descendant)
				if err != nil {
					return compiledJSONPath{}, err
				}
				steps = append(steps, step)
				pos = nextPos
				continue
			}

			if s[pos] == '*' {
				steps = append(steps, pathStep{kind: stepWildcard, descendant: descendant})
				pos++
				continue
			}

			start := pos
			for pos < len(s) && s[pos] != '.' && s[pos] != '[' {
				if unicode.IsSpace(rune(s[pos])) {
					return compiledJSONPath{}, fmt.Errorf("unexpected whitespace in field name at position %d", pos)
				}
				pos++
			}
			if pos == start {
				return compiledJSONPath{}, fmt.Errorf("empty field name at position %d", pos)
			}
			steps = append(steps, pathStep{
				kind:       stepField,
				name:       s[start:pos],
				descendant: descendant,
			})
			continue
		}

		if s[pos] == '[' {
			step, nextPos, err := parseBracketStep(s, pos, false)
			if err != nil {
				return compiledJSONPath{}, err
			}
			steps = append(steps, step)
			pos = nextPos
			continue
		}

		return compiledJSONPath{}, fmt.Errorf("unexpected character %q at position %d", s[pos], pos)
	}

	if len(steps) == 0 {
		return compiledJSONPath{}, errors.New("JSONPath must select at least one field or element")
	}
	return compiledJSONPath{raw: raw, steps: steps}, nil
}

func parseBracketStep(s string, pos int, descendant bool) (pathStep, int, error) {
	if pos >= len(s) || s[pos] != '[' {
		return pathStep{}, pos, fmt.Errorf("expected '[' at position %d", pos)
	}
	pos++
	if pos >= len(s) {
		return pathStep{}, pos, errors.New("unterminated '[' in JSONPath")
	}

	if s[pos] == '\'' || s[pos] == '"' {
		quote := s[pos]
		pos++
		var b strings.Builder
		escaped := false
		closed := false
		for pos < len(s) {
			ch := s[pos]
			pos++
			if escaped {
				b.WriteByte(ch)
				escaped = false
				continue
			}
			if ch == '\\' {
				escaped = true
				continue
			}
			if ch == quote {
				closed = true
				break
			}
			b.WriteByte(ch)
		}
		if !closed || pos >= len(s) || s[pos] != ']' {
			return pathStep{}, pos, errors.New("unterminated quoted key in JSONPath bracket")
		}
		name := b.String()
		if name == "" {
			return pathStep{}, pos, errors.New("empty quoted key in JSONPath bracket")
		}
		return pathStep{kind: stepField, name: name, descendant: descendant}, pos + 1, nil
	}

	closeIdx := strings.IndexByte(s[pos:], ']')
	if closeIdx < 0 {
		return pathStep{}, pos, errors.New("unterminated '[' in JSONPath")
	}
	inner := strings.TrimSpace(s[pos : pos+closeIdx])
	nextPos := pos + closeIdx + 1

	if inner == "*" {
		return pathStep{kind: stepWildcard, descendant: descendant}, nextPos, nil
	}
	if inner == "" {
		return pathStep{}, pos, errors.New("empty '[]' in JSONPath")
	}
	idx, err := strconv.Atoi(inner)
	if err != nil || idx < 0 {
		return pathStep{}, pos, fmt.Errorf("invalid array index %q in JSONPath", inner)
	}
	return pathStep{kind: stepIndex, index: idx, descendant: descendant}, nextPos, nil
}

func applySteps(node any, steps []pathStep, idx int) {
	if node == nil || idx >= len(steps) {
		return
	}

	step := steps[idx]
	isLast := idx == len(steps)-1

	switch container := node.(type) {
	case map[string]any:
		switch step.kind {
		case stepField:
			if val, exists := container[step.name]; exists {
				if isLast {
					container[step.name] = RedactedValue
				} else {
					applySteps(val, steps, idx+1)
				}
			}
			if step.descendant {
				for k, v := range container {
					if isLast && k == step.name {
						continue
					}
					applySteps(v, steps, idx)
				}
			}
		case stepWildcard:
			for k, v := range container {
				if isLast {
					container[k] = RedactedValue
				} else {
					applySteps(v, steps, idx+1)
					if step.descendant {
						applySteps(v, steps, idx)
					}
				}
			}
		case stepIndex:
			if step.descendant {
				for _, v := range container {
					applySteps(v, steps, idx)
				}
			}
		}

	case []any:
		switch step.kind {
		case stepWildcard:
			for i, elem := range container {
				if isLast {
					container[i] = RedactedValue
				} else {
					applySteps(elem, steps, idx+1)
					if step.descendant {
						applySteps(elem, steps, idx)
					}
				}
			}
		case stepIndex:
			if step.index >= 0 && step.index < len(container) {
				if isLast {
					container[step.index] = RedactedValue
				} else {
					applySteps(container[step.index], steps, idx+1)
				}
			}
			if step.descendant {
				for i, elem := range container {
					if isLast && i == step.index {
						continue
					}
					applySteps(elem, steps, idx)
				}
			}
		case stepField:
			if step.descendant {
				for _, elem := range container {
					applySteps(elem, steps, idx)
				}
			}
		}
	}
}
