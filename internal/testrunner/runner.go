package testrunner

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/tranchida/gocamel"
	yamldsl "github.com/tranchida/gocamel/dsl/yaml"
	"github.com/tranchida/siroq/internal/broker"
	"github.com/tranchida/siroq/internal/bundle"
	"github.com/tranchida/siroq/internal/crypto"
	"github.com/tranchida/siroq/internal/engine"
	"go.yaml.in/yaml/v3"
)

// Suite represents a single YAML mediation test file under tests/*.yaml.
type Suite struct {
	Props   map[string]string   `yaml:"props,omitempty"`
	Secrets map[string]string   `yaml:"secrets,omitempty"`
	Mocks   map[string]MockSpec `yaml:"mocks,omitempty"`
	Cases   []TestCase          `yaml:"cases"`
}

// TestCase defines one input/assertion scenario executed against a route.
type TestCase struct {
	Name   string              `yaml:"name"`
	Route  string              `yaml:"route,omitempty"`
	Input  CaseInput           `yaml:"input"`
	Mocks  map[string]MockSpec `yaml:"mocks,omitempty"`
	Expect CaseExpect          `yaml:"expect"`
}

// CaseInput holds the initial message injected into the target route.
type CaseInput struct {
	Headers    map[string]string `yaml:"headers,omitempty"`
	Properties map[string]any    `yaml:"properties,omitempty"`
	Body       string            `yaml:"body,omitempty"`
}

// CaseExpect describes expected outcome, final exchange state, and mocked outputs.
type CaseExpect struct {
	Status        string            `yaml:"status,omitempty"` // OK (default) | ERROR | STOPPED
	ErrorContains string            `yaml:"errorContains,omitempty"`
	Headers       map[string]string `yaml:"headers,omitempty"`
	BodyEquals    *string           `yaml:"bodyEquals,omitempty"`
	BodyContains  string            `yaml:"bodyContains,omitempty"`
	JSON          map[string]any    `yaml:"json,omitempty"`
	Outputs       []OutputExpect    `yaml:"outputs,omitempty"`
}

// OutputExpect asserts messages captured by a mocked outbound endpoint.
type OutputExpect struct {
	Endpoint     string            `yaml:"endpoint"`
	Count        *int              `yaml:"count,omitempty"`
	Headers      map[string]string `yaml:"headers,omitempty"`
	BodyEquals   *string           `yaml:"bodyEquals,omitempty"`
	BodyContains string            `yaml:"bodyContains,omitempty"`
	JSON         map[string]any    `yaml:"json,omitempty"`
}

// RunOptions controls local mediation test execution.
type RunOptions struct {
	FileFilter string
	Policy     engine.ComponentPolicy
	Logger     *slog.Logger
}

// Report aggregates results across all test suites in a bundle.
type Report struct {
	Mediation string        `json:"mediation"`
	Version   string        `json:"version"`
	Passed    int           `json:"passed"`
	Failed    int           `json:"failed"`
	Duration  time.Duration `json:"duration"`
	Suites    []SuiteResult `json:"suites"`
}

// OK reports whether every test case succeeded and at least one case ran.
func (r *Report) OK() bool { return r != nil && r.Failed == 0 && r.Passed > 0 }

// SuiteResult summarizes a single test file's execution.
type SuiteResult struct {
	File     string        `json:"file"`
	Passed   int           `json:"passed"`
	Failed   int           `json:"failed"`
	Duration time.Duration `json:"duration"`
	Cases    []CaseResult  `json:"cases"`
}

// CaseResult holds the outcome of a single test case.
type CaseResult struct {
	Name     string        `json:"name"`
	Route    string        `json:"route"`
	Passed   bool          `json:"passed"`
	Duration time.Duration `json:"duration"`
	Failures []string      `json:"failures,omitempty"`
}

// RunPath loads a bundle from a directory or .zip archive and runs all its test suites offline.
func RunPath(ctx context.Context, targetPath string, opts RunOptions) (*Report, error) {
	info, err := os.Stat(targetPath)
	if err != nil {
		return nil, fmt.Errorf("stat %s: %w", targetPath, err)
	}
	var b *bundle.Bundle
	if info.IsDir() {
		b, err = bundle.PackDirectory(targetPath)
	} else {
		raw, rErr := os.ReadFile(targetPath) // #nosec G304 -- user-provided local bundle path
		if rErr != nil {
			return nil, fmt.Errorf("reading %s: %w", targetPath, rErr)
		}
		b, err = bundle.ParseArchive(raw)
	}
	if err != nil {
		return nil, err
	}
	return RunBundle(ctx, b, opts)
}

// RunBundle executes all tests/*.yaml suites contained in b in-memory without NATS or external infra.
func RunBundle(ctx context.Context, b *bundle.Bundle, opts RunOptions) (*Report, error) {
	if b == nil {
		return nil, errors.New("bundle must not be nil")
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}

	testNames := b.SortedTestNames()
	if opts.FileFilter != "" {
		filtered := make([]string, 0, len(testNames))
		for _, n := range testNames {
			if n == opts.FileFilter || strings.HasSuffix(n, "/"+opts.FileFilter) || strings.Contains(n, opts.FileFilter) {
				filtered = append(filtered, n)
			}
		}
		testNames = filtered
	}
	if len(testNames) == 0 {
		return nil, fmt.Errorf("no test suites found under tests/*.yaml in bundle %s", b.Manifest.Metadata.Name)
	}

	start := time.Now()
	report := &Report{
		Mediation: b.Manifest.Metadata.Name,
		Version:   b.Manifest.Metadata.Version,
		Suites:    make([]SuiteResult, 0, len(testNames)),
	}

	testFiles := b.TestFiles()
	for _, fileName := range testNames {
		suiteStart := time.Now()
		var suite Suite
		if err := yaml.Unmarshal(testFiles[fileName], &suite); err != nil {
			return nil, fmt.Errorf("parsing test suite %s: %w", fileName, err)
		}
		if len(suite.Cases) == 0 {
			return nil, fmt.Errorf("test suite %s defines no cases", fileName)
		}

		sr := SuiteResult{
			File:  fileName,
			Cases: make([]CaseResult, 0, len(suite.Cases)),
		}
		for i, tc := range suite.Cases {
			if strings.TrimSpace(tc.Name) == "" {
				tc.Name = fmt.Sprintf("case-%d", i+1)
			}
			cr := runCase(ctx, b, suite, tc, opts.Policy, logger)
			sr.Cases = append(sr.Cases, cr)
			if cr.Passed {
				sr.Passed++
				report.Passed++
			} else {
				sr.Failed++
				report.Failed++
			}
		}
		sr.Duration = time.Since(suiteStart)
		report.Suites = append(report.Suites, sr)
	}

	report.Duration = time.Since(start)
	return report, nil
}

type mapConfigLookup map[string]broker.ConfigRecord

func (m mapConfigLookup) Lookup(scope, key string) (broker.ConfigRecord, bool) {
	rec, ok := m[scope+":"+key]
	return rec, ok
}

func runCase(
	ctx context.Context,
	b *bundle.Bundle,
	suite Suite,
	tc TestCase,
	policy engine.ComponentPolicy,
	logger *slog.Logger,
) CaseResult {
	start := time.Now()
	res := CaseResult{
		Name:  tc.Name,
		Route: tc.Route,
	}

	fail := func(msg string) CaseResult {
		res.Failures = append(res.Failures, msg)
		res.Passed = false
		res.Duration = time.Since(start)
		return res
	}

	// 1. Build ephemeral seal & config lookup from suite props + secrets.
	keyHex, err := crypto.GenerateKey()
	if err != nil {
		return fail(fmt.Sprintf("generating test seal key: %v", err))
	}
	seal, err := crypto.NewSealFromString(keyHex)
	if err != nil {
		return fail(fmt.Sprintf("initializing test seal: %v", err))
	}

	lookup := make(mapConfigLookup, len(suite.Props)+len(suite.Secrets))
	medName := b.Manifest.Metadata.Name
	for k, v := range suite.Props {
		lookup[medName+":"+k] = broker.ConfigRecord{Scope: medName, Key: k, ValueEnc: v, IsSecret: false}
		lookup["global:"+k] = broker.ConfigRecord{Scope: "global", Key: k, ValueEnc: v, IsSecret: false}
	}
	for k, v := range suite.Secrets {
		enc, encErr := seal.Encrypt(v, medName+":"+k)
		if encErr != nil {
			return fail(fmt.Sprintf("encrypting test secret %s: %v", k, encErr))
		}
		lookup[medName+":"+k] = broker.ConfigRecord{Scope: medName, Key: k, ValueEnc: enc, IsSecret: true}
	}

	// 2. Merge suite-level mocks with case-level overrides.
	mergedMocks := make(map[string]MockSpec, len(suite.Mocks)+len(tc.Mocks))
	for k, v := range suite.Mocks {
		mergedMocks[k] = v
	}
	for k, v := range tc.Mocks {
		mergedMocks[k] = v
	}

	// Assign deterministic mock IDs per declared mock endpoint.
	mockKeys := make([]string, 0, len(mergedMocks))
	for k := range mergedMocks {
		mockKeys = append(mockKeys, k)
	}
	sort.Strings(mockKeys)

	mockReg := newMockRegistry()
	endpointToMockID := make(map[string]string, len(mockKeys))
	for idx, ep := range mockKeys {
		mockID := fmt.Sprintf("m%d", idx+1)
		endpointToMockID[ep] = mockID
		mockReg.register(mockID, ep, mergedMocks[ep])
	}

	// 3. Prepare isolated temp workDir for bundle resources.
	workDir, err := os.MkdirTemp("", "siroq-test-*")
	if err != nil {
		return fail(fmt.Sprintf("creating temp workDir: %v", err))
	}
	defer func() { _ = os.RemoveAll(workDir) }()

	// 4. Construct CamelContext with components, siroqmock, and compiled JS scripts.
	camelCtx := gocamel.NewCamelContext()
	engine.RegisterComponents(camelCtx, policy)
	camelCtx.AddComponent(mockScheme, mockReg)
	if err := engine.RegisterDefaultRepositories(camelCtx, medName, nil); err != nil {
		return fail(fmt.Sprintf("registering default repositories: %v", err))
	}
	if err := engine.RegisterBundleScripts(camelCtx, b, lookup, seal, logger); err != nil {
		return fail(fmt.Sprintf("compiling bundle scripts: %v", err))
	}

	// 5. Resolve placeholders and rewrite route YAML AST (from -> direct, mocked outbound -> siroqmock).
	routeCounter := 0
	for _, routeFile := range b.SortedRouteNames() {
		resolved, err := engine.ResolveBundlePlaceholders(medName, workDir, b.Routes[routeFile], lookup, seal)
		if err != nil {
			return fail(fmt.Sprintf("%s: %v", routeFile, err))
		}
		rewritten, err := rewriteRouteYAMLForTest(resolved, endpointToMockID, &routeCounter)
		if err != nil {
			return fail(fmt.Sprintf("rewriting %s for test: %v", routeFile, err))
		}
		routes, err := yamldsl.LoadRoutesFromBytes(camelCtx, rewritten)
		if err != nil {
			return fail(fmt.Sprintf("loading %s: %v", routeFile, err))
		}
		for _, r := range routes {
			if err := r.Validate(); err != nil {
				return fail(fmt.Sprintf("validating route %s: %v", r.ID, err))
			}
		}
	}

	if err := camelCtx.Start(); err != nil {
		return fail(fmt.Sprintf("starting test CamelContext: %v", err))
	}
	defer func() { _ = camelCtx.Stop() }()

	// 6. Locate target route.
	targetRoute, err := findTargetRoute(camelCtx.GetRoutes(), tc.Route)
	if err != nil {
		return fail(err.Error())
	}
	res.Route = targetRoute.ID

	// 7. Build input Exchange and execute the route directly.
	ex := gocamel.NewExchange(ctx)
	for k, v := range tc.Input.Headers {
		ex.GetIn().SetHeader(k, v)
	}
	for k, v := range tc.Input.Properties {
		ex.SetProperty(k, v)
	}
	ex.GetIn().SetBody(tc.Input.Body)

	procErr := targetRoute.Process(ex)

	// 8. Evaluate assertions.
	res.Failures = evaluateExpectations(ex, procErr, tc.Expect, endpointToMockID, mockReg)
	res.Passed = len(res.Failures) == 0
	res.Duration = time.Since(start)
	return res
}

func findTargetRoute(routes []*gocamel.Route, wantedID string) (*gocamel.Route, error) {
	if len(routes) == 0 {
		return nil, errors.New("bundle contains no routes")
	}
	if strings.TrimSpace(wantedID) == "" {
		if len(routes) == 1 {
			return routes[0], nil
		}
		ids := make([]string, 0, len(routes))
		for _, r := range routes {
			ids = append(ids, r.ID)
		}
		return nil, fmt.Errorf("test case must specify 'route' when bundle defines multiple routes (%s)", strings.Join(ids, ", "))
	}
	for _, r := range routes {
		if r.ID == wantedID {
			return r, nil
		}
	}
	return nil, fmt.Errorf("route %q not found in bundle", wantedID)
}

func evaluateExpectations(
	ex *gocamel.Exchange,
	procErr error,
	expect CaseExpect,
	endpointToMockID map[string]string,
	mockReg *mockRegistry,
) []string {
	var failures []string

	wantStatus := strings.ToUpper(strings.TrimSpace(expect.Status))
	if wantStatus == "" {
		wantStatus = "OK"
	}

	gotStatus := "OK"
	if errors.Is(procErr, gocamel.ErrStopRouting) {
		gotStatus = "STOPPED"
	} else if procErr != nil {
		gotStatus = "ERROR"
	}

	if gotStatus != wantStatus {
		if procErr != nil {
			failures = append(failures, fmt.Sprintf("status = %s (%v), want %s", gotStatus, procErr, wantStatus))
		} else {
			failures = append(failures, fmt.Sprintf("status = %s, want %s", gotStatus, wantStatus))
		}
	}

	if expect.ErrorContains != "" {
		if procErr == nil || !strings.Contains(procErr.Error(), expect.ErrorContains) {
			failures = append(failures, fmt.Sprintf("error = %v, want substring %q", procErr, expect.ErrorContains))
		}
	}

	msg := ex.GetIn()
	finalBody := ""
	if msg != nil {
		finalBody = stringifyBody(msg.GetBody())
		for k, wantVal := range expect.Headers {
			gotVal, ok := msg.GetHeaderAsString(k)
			if !ok {
				if raw, exists := msg.GetHeader(k); exists {
					gotVal = fmt.Sprint(raw)
					ok = true
				}
			}
			if !ok || gotVal != wantVal {
				failures = append(failures, fmt.Sprintf("header %q = %q (present=%v), want %q", k, gotVal, ok, wantVal))
			}
		}
	}

	if expect.BodyEquals != nil && finalBody != *expect.BodyEquals {
		failures = append(failures, fmt.Sprintf("body = %q, want %q", finalBody, *expect.BodyEquals))
	}
	if expect.BodyContains != "" && !strings.Contains(finalBody, expect.BodyContains) {
		failures = append(failures, fmt.Sprintf("body %q does not contain %q", finalBody, expect.BodyContains))
	}
	if len(expect.JSON) > 0 {
		failures = append(failures, assertJSONSubset("body", finalBody, expect.JSON)...)
	}

	for _, out := range expect.Outputs {
		mockID, ok := matchMockID(out.Endpoint, endpointToMockID)
		if !ok {
			failures = append(failures, fmt.Sprintf("output expectation references unmocked endpoint %q (add it under mocks:)", out.Endpoint))
			continue
		}
		msgs := mockReg.getCaptured(mockID)
		if out.Count != nil {
			if len(msgs) != *out.Count {
				failures = append(failures, fmt.Sprintf("output %q captured %d message(s), want %d", out.Endpoint, len(msgs), *out.Count))
				continue
			}
			if *out.Count == 0 {
				continue
			}
		} else if len(msgs) == 0 {
			failures = append(failures, fmt.Sprintf("output %q captured 0 messages, want >= 1", out.Endpoint))
			continue
		}

		last := msgs[len(msgs)-1]
		for k, wantVal := range out.Headers {
			if gotVal, exists := last.Headers[k]; !exists || gotVal != wantVal {
				failures = append(failures, fmt.Sprintf("output %q header %q = %q (present=%v), want %q", out.Endpoint, k, gotVal, exists, wantVal))
			}
		}
		if out.BodyEquals != nil && last.Body != *out.BodyEquals {
			failures = append(failures, fmt.Sprintf("output %q body = %q, want %q", out.Endpoint, last.Body, *out.BodyEquals))
		}
		if out.BodyContains != "" && !strings.Contains(last.Body, out.BodyContains) {
			failures = append(failures, fmt.Sprintf("output %q body %q does not contain %q", out.Endpoint, last.Body, out.BodyContains))
		}
		if len(out.JSON) > 0 {
			failures = append(failures, assertJSONSubset("output "+out.Endpoint, last.Body, out.JSON)...)
		}
	}

	return failures
}

func assertJSONSubset(label, rawBody string, expected map[string]any) []string {
	var actual any
	if err := json.Unmarshal([]byte(rawBody), &actual); err != nil {
		return []string{fmt.Sprintf("%s is not valid JSON (%v): %q", label, err, rawBody)}
	}
	actualMap, ok := actual.(map[string]any)
	if !ok {
		return []string{fmt.Sprintf("%s JSON root is %T, want object", label, actual)}
	}
	return compareJSONMap(label, actualMap, expected)
}

func compareJSONMap(prefix string, actual, expected map[string]any) []string {
	var failures []string
	keys := make([]string, 0, len(expected))
	for k := range expected {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	for _, k := range keys {
		want := expected[k]
		got, exists := actual[k]
		pathLabel := prefix + "." + k
		if !exists {
			failures = append(failures, fmt.Sprintf("%s missing (want %v)", pathLabel, want))
			continue
		}
		if wantMap, ok := toStringAnyMap(want); ok {
			gotMap, gOK := got.(map[string]any)
			if !gOK {
				failures = append(failures, fmt.Sprintf("%s = %v (%T), want object", pathLabel, got, got))
				continue
			}
			failures = append(failures, compareJSONMap(pathLabel, gotMap, wantMap)...)
			continue
		}
		if !jsonValueEqual(got, want) {
			failures = append(failures, fmt.Sprintf("%s = %v, want %v", pathLabel, got, want))
		}
	}
	return failures
}

func toStringAnyMap(v any) (map[string]any, bool) {
	if m, ok := v.(map[string]any); ok {
		return m, true
	}
	return nil, false
}

func jsonValueEqual(got, want any) bool {
	if gf, gOK := toFloat64(got); gOK {
		if wf, wOK := toFloat64(want); wOK {
			return math.Abs(gf-wf) < 1e-9
		}
	}
	gb, gErr := json.Marshal(got)
	wb, wErr := json.Marshal(want)
	if gErr == nil && wErr == nil {
		return string(gb) == string(wb)
	}
	return fmt.Sprint(got) == fmt.Sprint(want)
}

func toFloat64(v any) (float64, bool) {
	switch n := v.(type) {
	case float64:
		return n, true
	case float32:
		return float64(n), true
	case int:
		return float64(n), true
	case int64:
		return float64(n), true
	case uint64:
		return float64(n), true
	case json.Number:
		f, err := n.Float64()
		return f, err == nil
	default:
		return 0, false
	}
}

func rewriteRouteYAMLForTest(raw []byte, endpointToMockID map[string]string, routeCounter *int) ([]byte, error) {
	var doc yaml.Node
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		return nil, err
	}
	rewriteNode(&doc, endpointToMockID, routeCounter)
	return yaml.Marshal(&doc)
}

func rewriteNode(node *yaml.Node, endpointToMockID map[string]string, routeCounter *int) {
	if node == nil {
		return
	}
	if node.Kind == yaml.MappingNode {
		for i := 0; i+1 < len(node.Content); i += 2 {
			k := node.Content[i].Value
			v := node.Content[i+1]

			switch k {
			case "from":
				rewriteFromNode(v, endpointToMockID, routeCounter)
				continue
			case "to", "toD", "wireTap", "enrich", "pollEnrich", "deadLetterUri":
				if rewriteEndpointTarget(v, endpointToMockID) {
					continue
				}
			}
			rewriteNode(v, endpointToMockID, routeCounter)
		}
		return
	}
	for _, child := range node.Content {
		rewriteNode(child, endpointToMockID, routeCounter)
	}
}

func rewriteFromNode(fromNode *yaml.Node, endpointToMockID map[string]string, routeCounter *int) {
	if fromNode == nil || fromNode.Kind != yaml.MappingNode {
		return
	}
	*routeCounter++
	directURI := "direct:siroq-test-in-" + strconv.Itoa(*routeCounter)

	filtered := make([]*yaml.Node, 0, len(fromNode.Content))
	for i := 0; i+1 < len(fromNode.Content); i += 2 {
		kNode, vNode := fromNode.Content[i], fromNode.Content[i+1]
		switch kNode.Value {
		case "uri":
			if vNode.Kind == yaml.ScalarNode && !isInMemoryFromURI(vNode.Value) {
				vNode.Value = directURI
			}
			filtered = append(filtered, kNode, vNode)
		case "parameters":
			// Strip external transport parameters when rewriting from.uri to direct:.
			continue
		default:
			rewriteNode(vNode, endpointToMockID, routeCounter)
			filtered = append(filtered, kNode, vNode)
		}
	}
	fromNode.Content = filtered
}

func isInMemoryFromURI(uri string) bool {
	lower := strings.ToLower(strings.TrimSpace(uri))
	return strings.HasPrefix(lower, "direct:") || strings.HasPrefix(lower, "seda:")
}

func rewriteEndpointTarget(valNode *yaml.Node, endpointToMockID map[string]string) bool {
	if valNode == nil {
		return false
	}
	if valNode.Kind == yaml.ScalarNode {
		if mockID, ok := matchMockID(valNode.Value, endpointToMockID); ok {
			valNode.Value = mockScheme + ":" + mockID
			return true
		}
		return false
	}
	if valNode.Kind == yaml.MappingNode {
		matched := false
		filtered := make([]*yaml.Node, 0, len(valNode.Content))
		for i := 0; i+1 < len(valNode.Content); i += 2 {
			kNode, vNode := valNode.Content[i], valNode.Content[i+1]
			if kNode.Value == "uri" && vNode.Kind == yaml.ScalarNode {
				if mockID, ok := matchMockID(vNode.Value, endpointToMockID); ok {
					vNode.Value = mockScheme + ":" + mockID
					matched = true
				}
			}
			filtered = append(filtered, kNode, vNode)
		}
		if matched {
			// Drop parameters when redirecting to siroqmock so query parameters don't interfere.
			noParams := make([]*yaml.Node, 0, len(filtered))
			for i := 0; i+1 < len(filtered); i += 2 {
				if filtered[i].Value == "parameters" {
					continue
				}
				noParams = append(noParams, filtered[i], filtered[i+1])
			}
			valNode.Content = noParams
			return true
		}
	}
	return false
}

func matchMockID(uri string, endpointToMockID map[string]string) (string, bool) {
	trimmed := strings.TrimSpace(uri)
	if id, ok := endpointToMockID[trimmed]; ok {
		return id, true
	}
	base, _, _ := strings.Cut(trimmed, "?")
	if id, ok := endpointToMockID[base]; ok {
		return id, true
	}
	for pattern, id := range endpointToMockID {
		pBase, _, _ := strings.Cut(strings.TrimSpace(pattern), "?")
		if pBase == base {
			return id, true
		}
	}
	return "", false
}
