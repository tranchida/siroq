package auth_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/tranchida/siroq/internal/auth"
	"github.com/tranchida/siroq/internal/store"
	"github.com/tranchida/siroq/internal/store/sqlite"
)

func TestArgon2idPasswordAndJWTAndRBAC(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	st, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "auth.db"))
	if err != nil {
		t.Fatalf("sqlite.Open() error = %v", err)
	}
	defer func() { _ = st.Close() }()

	mgr, err := auth.NewManager(auth.Config{
		Enabled:    true,
		JWTSecret:  []byte("0123456789abcdef0123456789abcdef"),
		SessionTTL: time.Hour,
		Store:      st,
	})
	if err != nil {
		t.Fatalf("NewManager() error = %v", err)
	}

	// Bootstrap admin & create Viewer + Operator users.
	if err := mgr.EnsureBootstrapAdmin(ctx, "admin", "AdminPass123!"); err != nil {
		t.Fatalf("EnsureBootstrapAdmin() error = %v", err)
	}
	opHash, _ := auth.HashPassword("OpPass123!")
	vwHash, _ := auth.HashPassword("VwPass123!")
	_, _ = st.UpsertUser(ctx, store.User{Username: "ops", Role: "Operator", PasswordHash: opHash, Enabled: true})
	_, _ = st.UpsertUser(ctx, store.User{Username: "viewer", Role: "Viewer", PasswordHash: vwHash, Enabled: true})

	// Reject bad password.
	if _, _, _, err := mgr.AuthenticateLocal(ctx, "admin", "wrong-password"); err == nil {
		t.Fatal("expected error for wrong password")
	}

	adminTok, _, _, err := mgr.AuthenticateLocal(ctx, "admin", "AdminPass123!")
	if err != nil {
		t.Fatalf("admin login failed: %v", err)
	}
	opTok, _, _, err := mgr.AuthenticateLocal(ctx, "ops", "OpPass123!")
	if err != nil {
		t.Fatalf("operator login failed: %v", err)
	}
	vwTok, _, _, err := mgr.AuthenticateLocal(ctx, "viewer", "VwPass123!")
	if err != nil {
		t.Fatalf("viewer login failed: %v", err)
	}

	okHandler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	protected := auth.Middleware(mgr, okHandler)

	cases := []struct {
		name   string
		token  string
		method string
		path   string
		want   int
	}{
		{"public healthz", "", "GET", "/healthz", http.StatusOK},
		{"public metrics", "", "GET", "/metrics", http.StatusOK},
		{"unauth api rejected", "", "GET", "/api/v1/status", http.StatusUnauthorized},
		{"unauth ui redirects to login", "", "GET", "/ui/", http.StatusFound},
		{"viewer reads audit", vwTok, "GET", "/api/v1/audit", http.StatusOK},
		{"viewer cannot replay", vwTok, "POST", "/api/v1/audit/ex-1/replay", http.StatusForbidden},
		{"viewer cannot deploy", vwTok, "POST", "/api/v1/mediations/deploy", http.StatusForbidden},
		{"operator can replay", opTok, "POST", "/api/v1/audit/ex-1/replay", http.StatusOK},
		{"operator can stop mediation", opTok, "POST", "/api/v1/mediations/orders/stop", http.StatusOK},
		{"operator cannot deploy", opTok, "POST", "/api/v1/mediations/deploy", http.StatusForbidden},
		{"operator cannot set config", opTok, "PUT", "/api/v1/config", http.StatusForbidden},
		{"admin can deploy", adminTok, "POST", "/api/v1/mediations/deploy", http.StatusOK},
		{"admin can set config", adminTok, "PUT", "/api/v1/config", http.StatusOK},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(tc.method, tc.path, nil)
			if tc.token != "" {
				req.Header.Set("Authorization", "Bearer "+tc.token)
			}
			rec := httptest.NewRecorder()
			protected.ServeHTTP(rec, req)
			if rec.Code != tc.want {
				t.Fatalf("%s %s (role token): got %d, want %d (body=%s)", tc.method, tc.path, rec.Code, tc.want, rec.Body.String())
			}
		})
	}

	// Test Admin API key authentication.
	apiKey, _, err := mgr.RegisterAPIKey("ci-bot", auth.RoleAdmin)
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest("POST", "/api/v1/mediations/deploy", nil)
	req.Header.Set("X-Api-Key", apiKey)
	rec := httptest.NewRecorder()
	protected.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("API key auth failed: got %d", rec.Code)
	}
}

func TestOIDCDiscoveryAndGroupRoleMapping(t *testing.T) {
	t.Parallel()

	var idp *httptest.Server
	idp = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/.well-known/openid-configuration":
			_ = json.NewEncoder(w).Encode(map[string]string{
				"authorization_endpoint": idp.URL + "/authorize",
				"token_endpoint":         idp.URL + "/token",
				"userinfo_endpoint":      idp.URL + "/userinfo",
			})
		case "/token":
			_ = json.NewEncoder(w).Encode(map[string]string{
				"access_token": "mock-access-token",
			})
		case "/userinfo":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"sub":                "oidc-sub-42",
				"preferred_username": "alice",
				"email":              "alice@example.com",
				"groups":             []string{"siroq-operators"},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer idp.Close()

	oidc := auth.NewOIDCClient(auth.OIDCConfig{
		IssuerURL:      idp.URL,
		ClientID:       "siroq-web",
		ClientSecret:   "secret",
		RedirectURL:    "http://localhost:8080/auth/oidc/callback",
		AdminGroups:    []string{"siroq-admins"},
		OperatorGroups: []string{"siroq-operators"},
	})

	ctx := context.Background()
	authURL, state, err := oidc.AuthCodeURL(ctx)
	if err != nil || authURL == "" || state == "" {
		t.Fatalf("AuthCodeURL() err=%v url=%q", err, authURL)
	}
	ident, err := oidc.Exchange(ctx, state, "mock-code")
	if err != nil {
		t.Fatalf("Exchange() err=%v", err)
	}
	if ident.Subject != "oidc-sub-42" || ident.Username != "alice" || ident.Role != auth.RoleOperator {
		t.Fatalf("unexpected OIDC identity: %+v", ident)
	}
}
