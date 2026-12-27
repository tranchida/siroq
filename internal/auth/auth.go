package auth

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/tranchida/siroq/internal/gateway"
	"github.com/tranchida/siroq/internal/store"
	"golang.org/x/crypto/argon2"
)

// Role defines the 3-tier Siroq RBAC hierarchy.
type Role string

const (
	RoleViewer   Role = "Viewer"
	RoleOperator Role = "Operator"
	RoleAdmin    Role = "Admin"

	SessionCookieName = "siroq_session"
	CSRFCookieName    = "siroq_csrf"
	CSRFHeaderName    = "X-Siroq-CSRF"
)

var (
	ErrInvalidCredentials = errors.New("invalid credentials")
	ErrInvalidToken       = errors.New("invalid or expired token")
	ErrForbidden          = errors.New("insufficient role permissions")
)

// NormalizeRole validates and normalizes a role string to Viewer, Operator, or Admin.
func NormalizeRole(raw string) (Role, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "viewer":
		return RoleViewer, nil
	case "operator":
		return RoleOperator, nil
	case "admin":
		return RoleAdmin, nil
	default:
		return "", fmt.Errorf("invalid role %q (expected Viewer, Operator, or Admin)", raw)
	}
}

// RoleRank orders roles monotonically: Viewer(1) < Operator(2) < Admin(3).
func RoleRank(r Role) int {
	switch r {
	case RoleAdmin:
		return 3
	case RoleOperator:
		return 2
	case RoleViewer:
		return 1
	default:
		return 0
	}
}

// HasAtLeast reports whether r satisfies required role level.
func (r Role) HasAtLeast(required Role) bool {
	return RoleRank(r) >= RoleRank(required)
}

// HashPassword hashes a plaintext password with Argon2id (64 MiB, 3 iterations, 2 threads).
func HashPassword(password string) (string, error) {
	if len(password) < 6 {
		return "", errors.New("password must be at least 6 characters")
	}
	salt := make([]byte, 16)
	if _, err := rand.Read(salt); err != nil {
		return "", fmt.Errorf("generating argon2 salt: %w", err)
	}
	const (
		memory      uint32 = 64 * 1024
		iterations  uint32 = 3
		parallelism uint8  = 2
		keyLen      uint32 = 32
	)
	hash := argon2.IDKey([]byte(password), salt, iterations, memory, parallelism, keyLen)
	return fmt.Sprintf("$argon2id$v=%d$m=%d,t=%d,p=%d$%s$%s",
		argon2.Version,
		memory,
		iterations,
		parallelism,
		base64.RawStdEncoding.EncodeToString(salt),
		base64.RawStdEncoding.EncodeToString(hash),
	), nil
}

// VerifyPassword compares a plaintext password against a PHC-encoded Argon2id hash in constant time.
func VerifyPassword(password, encoded string) bool {
	parts := strings.Split(encoded, "$")
	if len(parts) != 6 || parts[1] != "argon2id" {
		return false
	}
	var version int
	if _, err := fmt.Sscanf(parts[2], "v=%d", &version); err != nil || version != argon2.Version {
		return false
	}
	var memory, iterations uint32
	var parallelism uint8
	if _, err := fmt.Sscanf(parts[3], "m=%d,t=%d,p=%d", &memory, &iterations, &parallelism); err != nil {
		return false
	}
	salt, err := base64.RawStdEncoding.DecodeString(parts[4])
	if err != nil {
		return false
	}
	expected, err := base64.RawStdEncoding.DecodeString(parts[5])
	if err != nil || len(expected) == 0 {
		return false
	}
	derived := argon2.IDKey([]byte(password), salt, iterations, memory, parallelism, uint32(len(expected)))
	return subtle.ConstantTimeCompare(derived, expected) == 1
}

// Claims represents a signed Siroq session JWT payload.
type Claims struct {
	Subject  string `json:"sub"`
	Username string `json:"username"`
	Role     Role   `json:"role"`
	CSRF     string `json:"csrf,omitempty"`
	IssuedAt int64  `json:"iat"`
	Expires  int64  `json:"exp"`
}

// AdminAPIKey holds an in-memory or configured static API key bound to an RBAC role.
type AdminAPIKey struct {
	Name    string
	KeyHash string
	Role    Role
}

// Config configures the Siroq authentication & RBAC manager.
type Config struct {
	Enabled       bool
	JWTSecret     []byte
	SessionTTL    time.Duration
	SecureCookies bool
	Store         store.Store
	StaticAPIKeys []AdminAPIKey
	OIDC          *OIDCConfig
}

// Manager issues and verifies JWT sessions, Argon2id logins, API keys, and optional OIDC SSO.
type Manager struct {
	cfg    Config
	secret []byte
	oidc   *OIDCClient

	mu      sync.RWMutex
	apiKeys map[string]AdminAPIKey // sha256 -> AdminAPIKey
}

// NewManager creates an auth Manager. When cfg.Enabled is false, RBAC middleware allows requests as anonymous Admin.
func NewManager(cfg Config) (*Manager, error) {
	if cfg.SessionTTL <= 0 {
		cfg.SessionTTL = 12 * time.Hour
	}
	secret := cfg.JWTSecret
	if len(secret) < 16 {
		secret = make([]byte, 32)
		if _, err := rand.Read(secret); err != nil {
			return nil, fmt.Errorf("generating JWT secret: %w", err)
		}
	}

	m := &Manager{
		cfg:     cfg,
		secret:  secret,
		apiKeys: make(map[string]AdminAPIKey, len(cfg.StaticAPIKeys)),
	}
	for _, k := range cfg.StaticAPIKeys {
		if k.KeyHash != "" {
			m.apiKeys[k.KeyHash] = k
		}
	}
	if cfg.OIDC != nil && cfg.OIDC.IssuerURL != "" {
		m.oidc = NewOIDCClient(*cfg.OIDC)
	}
	return m, nil
}

// Enabled reports whether authentication & RBAC enforcement is active.
func (m *Manager) Enabled() bool { return m != nil && m.cfg.Enabled }

// OIDC returns the configured OIDC client, or nil if OIDC SSO is disabled.
func (m *Manager) OIDC() *OIDCClient { return m.oidc }

// RegisterAPIKey adds an admin/operator/viewer API key at runtime (returns raw srq_... key).
func (m *Manager) RegisterAPIKey(name string, role Role) (rawKey string, hash string, err error) {
	rawKey, hash, err = gateway.GenerateAPIKey()
	if err != nil {
		return "", "", err
	}
	m.mu.Lock()
	m.apiKeys[hash] = AdminAPIKey{Name: name, KeyHash: hash, Role: role}
	m.mu.Unlock()
	return rawKey, hash, nil
}

// RegisterStaticKeyHash installs a pre-hashed API key for a role.
func (m *Manager) RegisterStaticKeyHash(name, keyHash string, role Role) {
	m.mu.Lock()
	m.apiKeys[keyHash] = AdminAPIKey{Name: name, KeyHash: keyHash, Role: role}
	m.mu.Unlock()
}

// EnsureBootstrapAdmin creates an initial Admin user in Store if no admin user exists yet.
func (m *Manager) EnsureBootstrapAdmin(ctx context.Context, username, password string) error {
	if m.cfg.Store == nil || strings.TrimSpace(password) == "" {
		return nil
	}
	if strings.TrimSpace(username) == "" {
		username = "admin"
	}
	if _, err := m.cfg.Store.GetUserByUsername(ctx, username); err == nil {
		return nil // already exists
	}
	hash, err := HashPassword(password)
	if err != nil {
		return err
	}
	_, err = m.cfg.Store.UpsertUser(ctx, store.User{
		Username:     username,
		Email:        username + "@siroq.local",
		PasswordHash: hash,
		Role:         string(RoleAdmin),
		Enabled:      true,
	})
	return err
}

// AuthenticateLocal verifies username + Argon2id password against Store and mints a JWT + CSRF token.
func (m *Manager) AuthenticateLocal(ctx context.Context, username, password string) (token string, csrf string, user *store.User, err error) {
	if m.cfg.Store == nil {
		return "", "", nil, ErrInvalidCredentials
	}
	u, err := m.cfg.Store.GetUserByUsername(ctx, strings.TrimSpace(username))
	if err != nil || !u.Enabled {
		return "", "", nil, ErrInvalidCredentials
	}
	if !VerifyPassword(password, u.PasswordHash) {
		return "", "", nil, ErrInvalidCredentials
	}
	role, err := NormalizeRole(u.Role)
	if err != nil {
		role = RoleViewer
	}
	token, csrf, err = m.IssueToken(u.ID, u.Username, role)
	if err != nil {
		return "", "", nil, err
	}
	return token, csrf, u, nil
}

// AuthenticateAPIKey verifies a raw "srq_..." bearer/header API key and returns its Claims.
func (m *Manager) AuthenticateAPIKey(rawKey string) (*Claims, error) {
	hash := gateway.HashAPIKey(rawKey)
	m.mu.RLock()
	k, ok := m.apiKeys[hash]
	m.mu.RUnlock()
	if !ok || subtle.ConstantTimeCompare([]byte(k.KeyHash), []byte(hash)) != 1 {
		return nil, ErrInvalidToken
	}
	return &Claims{
		Subject:  "apikey:" + k.Name,
		Username: k.Name,
		Role:     k.Role,
	}, nil
}

// IssueToken signs an HS256 JWT carrying user identity, RBAC role, and a random CSRF nonce.
func (m *Manager) IssueToken(subject, username string, role Role) (token string, csrf string, err error) {
	csrfBytes := make([]byte, 16)
	if _, err := rand.Read(csrfBytes); err != nil {
		return "", "", err
	}
	csrf = base64.RawURLEncoding.EncodeToString(csrfBytes)
	now := time.Now().UTC()
	claims := Claims{
		Subject:  subject,
		Username: username,
		Role:     role,
		CSRF:     csrf,
		IssuedAt: now.Unix(),
		Expires:  now.Add(m.cfg.SessionTTL).Unix(),
	}

	headerJSON := `{"alg":"HS256","typ":"JWT"}`
	payloadBytes, err := json.Marshal(claims)
	if err != nil {
		return "", "", err
	}
	signingInput := base64.RawURLEncoding.EncodeToString([]byte(headerJSON)) + "." +
		base64.RawURLEncoding.EncodeToString(payloadBytes)

	mac := hmac.New(sha256.New, m.secret)
	_, _ = mac.Write([]byte(signingInput))
	sig := base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
	return signingInput + "." + sig, csrf, nil
}

// VerifyToken validates an HS256 JWT signature and expiration.
func (m *Manager) VerifyToken(token string) (*Claims, error) {
	parts := strings.Split(strings.TrimSpace(token), ".")
	if len(parts) != 3 {
		return nil, ErrInvalidToken
	}
	signingInput := parts[0] + "." + parts[1]
	mac := hmac.New(sha256.New, m.secret)
	_, _ = mac.Write([]byte(signingInput))
	expectedSig := mac.Sum(nil)

	gotSig, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil || subtle.ConstantTimeCompare(gotSig, expectedSig) != 1 {
		return nil, ErrInvalidToken
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return nil, ErrInvalidToken
	}
	var claims Claims
	if err := json.Unmarshal(payload, &claims); err != nil {
		return nil, ErrInvalidToken
	}
	if claims.Expires > 0 && time.Now().UTC().Unix() > claims.Expires {
		return nil, ErrInvalidToken
	}
	if _, err := NormalizeRole(string(claims.Role)); err != nil {
		return nil, ErrInvalidToken
	}
	return &claims, nil
}
