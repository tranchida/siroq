package auth

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"net/http"
	"strings"
)

type ctxClaimsKey struct{}

// ContextWithClaims stores authenticated Claims in ctx.
func ContextWithClaims(ctx context.Context, c *Claims) context.Context {
	return context.WithValue(ctx, ctxClaimsKey{}, c)
}

// ClaimsFromContext retrieves authenticated Claims from ctx.
func ClaimsFromContext(ctx context.Context) *Claims {
	if ctx == nil {
		return nil
	}
	c, _ := ctx.Value(ctxClaimsKey{}).(*Claims)
	return c
}

// Middleware wraps an HTTP handler with Siroq authentication, CSRF protection, and 3-role RBAC.
// When m == nil or !m.Enabled(), requests pass through as an anonymous Admin principal.
func Middleware(m *Manager, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if m == nil || !m.Enabled() {
			next.ServeHTTP(w, r.WithContext(ContextWithClaims(r.Context(), &Claims{
				Subject:  "local",
				Username: "local-admin",
				Role:     RoleAdmin,
			})))
			return
		}

		if isPublicPath(r.Method, r.URL.Path) {
			next.ServeHTTP(w, r)
			return
		}

		claims, usedCookie, err := m.authenticateRequest(r)
		if err != nil {
			if strings.HasPrefix(r.URL.Path, "/ui") || r.URL.Path == "/" {
				http.Redirect(w, r, "/ui/login", http.StatusFound)
				return
			}
			writeAuthJSONError(w, http.StatusUnauthorized, "authentication required")
			return
		}

		// Enforce CSRF token on state-changing browser cookie sessions.
		if usedCookie && isMutatingMethod(r.Method) {
			csrfHeader := strings.TrimSpace(r.Header.Get(CSRFHeaderName))
			if csrfHeader == "" {
				csrfHeader = strings.TrimSpace(r.FormValue("csrf_token"))
			}
			if claims.CSRF != "" && subtle.ConstantTimeCompare([]byte(csrfHeader), []byte(claims.CSRF)) != 1 {
				// Also accept double-submit cookie matching for HTMX forms where cookie + header align.
				csrfCookie, cErr := r.Cookie(CSRFCookieName)
				if cErr != nil || subtle.ConstantTimeCompare([]byte(csrfCookie.Value), []byte(claims.CSRF)) != 1 {
					writeAuthJSONError(w, http.StatusForbidden, "invalid CSRF token")
					return
				}
			}
		}

		required := RequiredRole(r.Method, r.URL.Path)
		if !claims.Role.HasAtLeast(required) {
			writeAuthJSONError(w, http.StatusForbidden, "insufficient role permissions (requires "+string(required)+")")
			return
		}

		next.ServeHTTP(w, r.WithContext(ContextWithClaims(r.Context(), claims)))
	})
}

// RequiredRole maps an HTTP method + path to Siroq's 3-role RBAC matrix (Viewer < Operator < Admin).
func RequiredRole(method, path string) Role {
	// Read-only GET/HEAD routes are accessible to Viewer (except admin user/key management).
	if method == http.MethodGet || method == http.MethodHead {
		if strings.HasPrefix(path, "/api/v1/users") || strings.HasPrefix(path, "/api/v1/api-keys") {
			return RoleAdmin
		}
		return RoleViewer
	}

	// Operator capabilities: start/stop mediations, replay audit/DLQ, copy/move/delete queue messages, purge DLQ.
	if method == http.MethodPost {
		if strings.HasSuffix(path, "/start") || strings.HasSuffix(path, "/stop") {
			return RoleOperator
		}
		if strings.HasSuffix(path, "/replay") || strings.HasSuffix(path, "/replay-batch") || strings.HasSuffix(path, "/purge") {
			return RoleOperator
		}
		if strings.HasSuffix(path, "/copy") || strings.HasSuffix(path, "/move") {
			return RoleOperator
		}
		if strings.HasSuffix(path, "/validate") {
			return RoleOperator
		}
	}
	if method == http.MethodDelete && (strings.HasPrefix(path, "/api/v1/dlq/") || strings.HasPrefix(path, "/ui/dlq/") ||
		strings.HasPrefix(path, "/api/v1/streams/") || strings.HasPrefix(path, "/ui/streams/")) {
		return RoleOperator
	}

	// Everything else mutating (deploy, rollback, delete mediation, config/secrets, users, API keys, alert rules) requires Admin.
	return RoleAdmin
}

func (m *Manager) authenticateRequest(r *http.Request) (*Claims, bool, error) {
	// 1. Check X-Api-Key or Authorization Bearer (API key or JWT).
	rawKey := strings.TrimSpace(r.Header.Get("X-Api-Key"))
	if rawKey != "" {
		c, err := m.AuthenticateAPIKey(rawKey)
		return c, false, err
	}
	if authz := strings.TrimSpace(r.Header.Get("Authorization")); authz != "" {
		token := authz
		if len(authz) >= 7 && strings.EqualFold(authz[:7], "Bearer ") {
			token = strings.TrimSpace(authz[7:])
		}
		if strings.HasPrefix(token, "srq_") {
			c, err := m.AuthenticateAPIKey(token)
			return c, false, err
		}
		c, err := m.VerifyToken(token)
		return c, false, err
	}

	// 2. Check HttpOnly session cookie.
	if cookie, err := r.Cookie(SessionCookieName); err == nil && cookie.Value != "" {
		c, err := m.VerifyToken(cookie.Value)
		return c, true, err
	}

	return nil, false, ErrInvalidToken
}

func isPublicPath(method, path string) bool {
	switch {
	case path == "/healthz", path == "/metrics":
		return true
	case strings.HasPrefix(path, "/static/"):
		return true
	case strings.HasPrefix(path, "/gateway/"):
		return true // Gateway performs its own SDK API key / mTLS auth
	case path == "/api/v1/auth/login" && method == http.MethodPost:
		return true
	case path == "/api/v1/auth/logout" && method == http.MethodPost:
		return true
	case path == "/ui/login" || path == "/ui/logout":
		return true
	case strings.HasPrefix(path, "/auth/oidc/"):
		return true
	default:
		return false
	}
}

func isMutatingMethod(method string) bool {
	return method == http.MethodPost || method == http.MethodPut || method == http.MethodPatch || method == http.MethodDelete
}

func writeAuthJSONError(w http.ResponseWriter, code int, msg string) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": msg})
}

// SetSessionCookies writes HttpOnly session JWT + readable CSRF cookie onto w.
func (m *Manager) SetSessionCookies(w http.ResponseWriter, token, csrf string) {
	maxAge := int(m.cfg.SessionTTL.Seconds())
	http.SetCookie(w, &http.Cookie{
		Name:     SessionCookieName,
		Value:    token,
		Path:     "/",
		MaxAge:   maxAge,
		HttpOnly: true,
		Secure:   m.cfg.SecureCookies,
		SameSite: http.SameSiteLaxMode,
	})
	http.SetCookie(w, &http.Cookie{
		Name:     CSRFCookieName,
		Value:    csrf,
		Path:     "/",
		MaxAge:   maxAge,
		HttpOnly: false,
		Secure:   m.cfg.SecureCookies,
		SameSite: http.SameSiteLaxMode,
	})
}

// ClearSessionCookies expires session & CSRF cookies.
func ClearSessionCookies(w http.ResponseWriter) {
	for _, name := range []string{SessionCookieName, CSRFCookieName} {
		http.SetCookie(w, &http.Cookie{
			Name:     name,
			Value:    "",
			Path:     "/",
			MaxAge:   -1,
			HttpOnly: name == SessionCookieName,
			SameSite: http.SameSiteLaxMode,
		})
	}
}
