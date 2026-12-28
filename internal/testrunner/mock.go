package testrunner

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"

	"github.com/tranchida/gocamel"
	"go.yaml.in/yaml/v3"
)

const mockScheme = "siroqmock"

// MockSpec configures how a mocked outbound endpoint behaves during `siroq test`.
// In YAML it can be written either as a scalar ("capture") or a mapping.
type MockSpec struct {
	Mode    string            `yaml:"mode,omitempty"` // capture (default) | reply
	Status  int               `yaml:"status,omitempty"`
	Headers map[string]string `yaml:"headers,omitempty"`
	Body    *string           `yaml:"body,omitempty"`
	Error   string            `yaml:"error,omitempty"`
}

// UnmarshalYAML allows both `"nats-js:foo": capture` and full mapping specs.
func (m *MockSpec) UnmarshalYAML(node *yaml.Node) error {
	if node.Kind == yaml.ScalarNode {
		m.Mode = strings.TrimSpace(node.Value)
		return nil
	}
	type rawMockSpec MockSpec
	var raw rawMockSpec
	if err := node.Decode(&raw); err != nil {
		return err
	}
	*m = MockSpec(raw)
	return nil
}

// CapturedMessage stores one exchange sent to a mocked endpoint.
type CapturedMessage struct {
	Endpoint string            `json:"endpoint"`
	Body     string            `json:"body"`
	Headers  map[string]string `json:"headers"`
}

// mockRegistry holds configured mocks and captured outbound messages for a single test case.
type mockRegistry struct {
	mu       sync.Mutex
	specs    map[string]MockSpec          // mockID -> MockSpec
	origURI  map[string]string            // mockID -> original endpoint key
	captured map[string][]CapturedMessage // mockID -> messages sent to it
}

func newMockRegistry() *mockRegistry {
	return &mockRegistry{
		specs:    make(map[string]MockSpec),
		origURI:  make(map[string]string),
		captured: make(map[string][]CapturedMessage),
	}
}

func (r *mockRegistry) register(mockID, originalURI string, spec MockSpec) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.specs[mockID] = spec
	r.origURI[mockID] = originalURI
}

func (r *mockRegistry) record(mockID string, msg CapturedMessage) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.captured[mockID] = append(r.captured[mockID], msg)
}

func (r *mockRegistry) getCaptured(mockID string) []CapturedMessage {
	r.mu.Lock()
	defer r.mu.Unlock()
	src := r.captured[mockID]
	cp := make([]CapturedMessage, len(src))
	copy(cp, src)
	return cp
}

func (r *mockRegistry) getSpec(mockID string) (MockSpec, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	sp, ok := r.specs[mockID]
	return sp, ok
}

// CreateEndpoint implements gocamel.Component.
func (r *mockRegistry) CreateEndpoint(uri string) (gocamel.Endpoint, error) {
	mockID := strings.TrimPrefix(uri, mockScheme+":")
	if idx := strings.IndexByte(mockID, '?'); idx >= 0 {
		mockID = mockID[:idx]
	}
	mockID = strings.TrimLeft(mockID, "/")
	if mockID == "" {
		return nil, fmt.Errorf("siroqmock endpoint missing mock ID (%q)", uri)
	}
	return &mockEndpoint{uri: uri, mockID: mockID, reg: r}, nil
}

type mockEndpoint struct {
	uri    string
	mockID string
	reg    *mockRegistry
}

func (e *mockEndpoint) URI() string { return e.uri }

func (e *mockEndpoint) CreateProducer() (gocamel.Producer, error) {
	return &mockProducer{mockID: e.mockID, reg: e.reg}, nil
}

func (e *mockEndpoint) CreateConsumer(_ gocamel.Processor) (gocamel.Consumer, error) {
	return &noopConsumer{}, nil
}

type mockProducer struct {
	mockID string
	reg    *mockRegistry
}

func (p *mockProducer) Start(_ context.Context) error { return nil }
func (p *mockProducer) Stop() error                   { return nil }

func (p *mockProducer) Send(exchange *gocamel.Exchange) error {
	if exchange == nil {
		return nil
	}
	msg := exchange.GetIn()
	captured := CapturedMessage{
		Endpoint: p.reg.origURI[p.mockID],
		Headers:  map[string]string{},
	}
	if msg != nil {
		captured.Body = stringifyBody(msg.GetBody())
		for k, v := range msg.GetHeaders() {
			captured.Headers[k] = fmt.Sprint(v)
		}
	}
	p.reg.record(p.mockID, captured)

	spec, ok := p.reg.getSpec(p.mockID)
	if !ok {
		return nil
	}
	if spec.Error != "" {
		return errors.New(spec.Error)
	}
	if msg != nil {
		if spec.Status > 0 {
			msg.SetHeader("CamelHttpResponseCode", spec.Status)
		}
		for k, v := range spec.Headers {
			msg.SetHeader(k, v)
		}
		if spec.Body != nil {
			msg.SetBody(*spec.Body)
		}
	}
	return nil
}

type noopConsumer struct{}

func (c *noopConsumer) Start(_ context.Context) error { return nil }
func (c *noopConsumer) Stop() error                   { return nil }

func stringifyBody(body any) string {
	switch v := body.(type) {
	case nil:
		return ""
	case string:
		return v
	case []byte:
		return string(v)
	default:
		if raw, err := json.Marshal(v); err == nil {
			return string(raw)
		}
		return fmt.Sprint(v)
	}
}
