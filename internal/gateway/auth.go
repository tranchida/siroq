package gateway

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
)

const (
	// APIKeyPrefix prefixes every generated Siroq API key.
	APIKeyPrefix = "srq_"
	// KVKeyPrefix namespaces SDK API key policies inside NATS KV siroq_config.
	KVKeyPrefix = "sdkkey."
)

var (
	// ErrUnauthenticated indicates missing or invalid client credentials.
	ErrUnauthenticated = errors.New("unauthenticated")
	// ErrPermissionDenied indicates the authenticated client is not permitted for the target destination/source.
	ErrPermissionDenied = errors.New("permission denied")
)

// KeyPolicy describes a scoped SDK API key (hashed) synchronized via NATS KV or static config.
type KeyPolicy struct {
	ID               string    `json:"id"`
	Name             string    `json:"name"`
	KeyHash          string    `json:"keyHash"`
	SourceApp        string    `json:"sourceApp,omitempty"`        // When set, Envelope.source must match
	AllowedPublish   []string  `json:"allowedPublish,omitempty"`   // NATS subject patterns (e.g. "orders.>" or ">")
	AllowedSubscribe []string  `json:"allowedSubscribe,omitempty"` // NATS subject patterns
	Enabled          bool      `json:"enabled"`
	ExpiresAt        time.Time `json:"expiresAt,omitempty"`
}

// Principal represents an authenticated SDK client (via API Key, mTLS cert, or dev anonymous mode).
type Principal struct {
	ID               string
	Name             string
	SourceApp        string
	AllowedPublish   []string
	AllowedSubscribe []string
	AllowAll         bool
}

// CanPublish reports whether principal p is allowed to publish/request to destination.
func (p *Principal) CanPublish(destination string) bool {
	if p == nil {
		return false
	}
	if p.AllowAll {
		return true
	}
	dest := NormalizeDestination(destination)
	for _, pat := range p.AllowedPublish {
		if matchDestinationPattern(pat, dest) {
			return true
		}
	}
	return false
}

// CanSubscribe reports whether principal p is allowed to subscribe to destination.
func (p *Principal) CanSubscribe(destination string) bool {
	if p == nil {
		return false
	}
	if p.AllowAll {
		return true
	}
	dest := NormalizeDestination(destination)
	for _, pat := range p.AllowedSubscribe {
		if matchDestinationPattern(pat, dest) {
			return true
		}
	}
	return false
}

// CanUseSource reports whether principal p is permitted to emit messages with Envelope.source.
func (p *Principal) CanUseSource(source string) bool {
	if p == nil {
		return false
	}
	if p.AllowAll || p.SourceApp == "" {
		return true
	}
	return p.SourceApp == source
}

// GenerateAPIKey creates a new cryptographically random "srq_..." API key and its SHA-256 hash.
func GenerateAPIKey() (rawKey string, keyHash string, err error) {
	buf := make([]byte, 24)
	if _, err := rand.Read(buf); err != nil {
		return "", "", fmt.Errorf("generating random API key: %w", err)
	}
	rawKey = APIKeyPrefix + hex.EncodeToString(buf)
	return rawKey, HashAPIKey(rawKey), nil
}

// HashAPIKey computes the hex SHA-256 hash of a raw API key.
func HashAPIKey(rawKey string) string {
	sum := sha256.Sum256([]byte(strings.TrimSpace(rawKey)))
	return hex.EncodeToString(sum[:])
}

// Authenticator validates API Keys (static + live NATS KV) and optional mTLS client certs.
type Authenticator struct {
	allowAnonymous bool
	allowMTLS      bool

	mu       sync.RWMutex
	policies map[string]KeyPolicy // keyHash -> KeyPolicy
}

// AuthOptions configures Gateway authentication and ACLs.
type AuthOptions struct {
	AllowAnonymous bool
	AllowMTLS      bool
	StaticPolicies []KeyPolicy
}

// NewAuthenticator creates an Authenticator with optional static key policies.
func NewAuthenticator(opts AuthOptions) *Authenticator {
	a := &Authenticator{
		allowAnonymous: opts.AllowAnonymous,
		allowMTLS:      opts.AllowMTLS,
		policies:       make(map[string]KeyPolicy, len(opts.StaticPolicies)),
	}
	for _, p := range opts.StaticPolicies {
		if p.KeyHash != "" {
			a.policies[p.KeyHash] = p
		}
	}
	return a
}

// UpsertPolicy installs or updates a key policy in memory.
func (a *Authenticator) UpsertPolicy(p KeyPolicy) {
	if p.KeyHash == "" {
		return
	}
	a.mu.Lock()
	a.policies[p.KeyHash] = p
	a.mu.Unlock()
}

// DeletePolicy removes a key policy by hash.
func (a *Authenticator) DeletePolicy(keyHash string) {
	a.mu.Lock()
	delete(a.policies, keyHash)
	a.mu.Unlock()
}

// SyncFromKV loads existing SDK key policies from NATS KV and watches for live updates.
func (a *Authenticator) SyncFromKV(ctx context.Context, kv jetstream.KeyValue) (jetstream.KeyWatcher, error) {
	if kv == nil {
		return nil, nil
	}
	if keys, err := kv.Keys(ctx); err == nil {
		for _, k := range keys {
			if !strings.HasPrefix(k, KVKeyPrefix) {
				continue
			}
			entry, err := kv.Get(ctx, k)
			if err != nil {
				continue
			}
			var pol KeyPolicy
			if json.Unmarshal(entry.Value(), &pol) == nil && pol.KeyHash != "" {
				a.UpsertPolicy(pol)
			}
		}
	}
	watcher, err := kv.Watch(ctx, KVKeyPrefix+"*", jetstream.UpdatesOnly())
	if err != nil {
		return nil, err
	}
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case entry, ok := <-watcher.Updates():
				if !ok {
					return
				}
				if entry == nil {
					continue
				}
				hash := strings.TrimPrefix(entry.Key(), KVKeyPrefix)
				if entry.Operation() == jetstream.KeyValueDelete || entry.Operation() == jetstream.KeyValuePurge {
					a.DeletePolicy(hash)
					continue
				}
				var pol KeyPolicy
				if json.Unmarshal(entry.Value(), &pol) == nil && pol.KeyHash != "" {
					a.UpsertPolicy(pol)
				}
			}
		}
	}()
	return watcher, nil
}

// AuthenticateGRPC authenticates an incoming gRPC call via API Key metadata or mTLS peer certificate.
func (a *Authenticator) AuthenticateGRPC(ctx context.Context) (*Principal, error) {
	var rawKey string
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		if vals := md.Get("x-api-key"); len(vals) > 0 {
			rawKey = strings.TrimSpace(vals[0])
		} else if vals := md.Get("authorization"); len(vals) > 0 {
			rawKey = extractBearer(vals[0])
		}
	}
	if rawKey != "" {
		return a.authenticateAPIKey(rawKey)
	}

	if a.allowMTLS {
		if p, ok := peer.FromContext(ctx); ok && p.AuthInfo != nil {
			if tlsInfo, ok := p.AuthInfo.(credentials.TLSInfo); ok && len(tlsInfo.State.VerifiedChains) > 0 {
				cert := tlsInfo.State.VerifiedChains[0][0]
				cn := strings.TrimSpace(cert.Subject.CommonName)
				if cn != "" {
					return &Principal{
						ID:        "mtls:" + cn,
						Name:      cn,
						SourceApp: cn,
						AllowAll:  true,
					}, nil
				}
			}
		}
	}

	if a.allowAnonymous {
		return &Principal{
			ID:       "anonymous",
			Name:     "anonymous",
			AllowAll: true,
		}, nil
	}
	return nil, fmt.Errorf("%w: missing API key or client certificate", ErrUnauthenticated)
}

// AuthenticateHTTP authenticates an incoming HTTP fallback request via headers or mTLS.
func (a *Authenticator) AuthenticateHTTP(r *http.Request) (*Principal, error) {
	rawKey := strings.TrimSpace(r.Header.Get("X-Api-Key"))
	if rawKey == "" {
		rawKey = extractBearer(r.Header.Get("Authorization"))
	}
	if rawKey != "" {
		return a.authenticateAPIKey(rawKey)
	}
	if a.allowMTLS && r.TLS != nil && len(r.TLS.VerifiedChains) > 0 {
		cn := strings.TrimSpace(r.TLS.VerifiedChains[0][0].Subject.CommonName)
		if cn != "" {
			return &Principal{
				ID:        "mtls:" + cn,
				Name:      cn,
				SourceApp: cn,
				AllowAll:  true,
			}, nil
		}
	}
	if a.allowAnonymous {
		return &Principal{
			ID:       "anonymous",
			Name:     "anonymous",
			AllowAll: true,
		}, nil
	}
	return nil, fmt.Errorf("%w: missing API key", ErrUnauthenticated)
}

func (a *Authenticator) authenticateAPIKey(rawKey string) (*Principal, error) {
	hash := HashAPIKey(rawKey)

	a.mu.RLock()
	pol, found := a.policies[hash]
	a.mu.RUnlock()

	if !found || subtle.ConstantTimeCompare([]byte(pol.KeyHash), []byte(hash)) != 1 {
		return nil, fmt.Errorf("%w: invalid API key", ErrUnauthenticated)
	}
	if !pol.Enabled {
		return nil, fmt.Errorf("%w: API key is disabled", ErrUnauthenticated)
	}
	if !pol.ExpiresAt.IsZero() && time.Now().UTC().After(pol.ExpiresAt) {
		return nil, fmt.Errorf("%w: API key has expired", ErrUnauthenticated)
	}

	return &Principal{
		ID:               pol.ID,
		Name:             pol.Name,
		SourceApp:        pol.SourceApp,
		AllowedPublish:   append([]string(nil), pol.AllowedPublish...),
		AllowedSubscribe: append([]string(nil), pol.AllowedSubscribe...),
		AllowAll:         len(pol.AllowedPublish) == 0 && len(pol.AllowedSubscribe) == 0 && pol.SourceApp == "",
	}, nil
}

func extractBearer(val string) string {
	val = strings.TrimSpace(val)
	if len(val) >= 7 && strings.EqualFold(val[:7], "Bearer ") {
		return strings.TrimSpace(val[7:])
	}
	return val
}

func matchDestinationPattern(pattern, dest string) bool {
	pattern = NormalizeDestination(pattern)
	if pattern == "" {
		return false
	}
	if pattern == ">" || pattern == "**" {
		return true
	}
	patTokens := strings.Split(pattern, ".")
	destTokens := strings.Split(dest, ".")
	for i := 0; i < len(destTokens); i++ {
		if i >= len(patTokens) {
			return false
		}
		if patTokens[i] == ">" {
			return i == len(patTokens)-1
		}
		if patTokens[i] != "*" && patTokens[i] != destTokens[i] {
			return false
		}
	}
	return len(patTokens) == len(destTokens)
}
