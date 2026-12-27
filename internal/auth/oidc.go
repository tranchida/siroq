package auth

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

// OIDCConfig configures optional OpenID Connect SSO (Keycloak, Entra ID, Authentik).
type OIDCConfig struct {
	IssuerURL      string
	ClientID       string
	ClientSecret   string
	RedirectURL    string
	Scopes         []string
	AdminGroups    []string
	OperatorGroups []string
	ViewerGroups   []string
	HTTPClient     *http.Client
}

type oidcDiscovery struct {
	AuthorizationEndpoint string `json:"authorization_endpoint"`
	TokenEndpoint         string `json:"token_endpoint"`
	UserInfoEndpoint      string `json:"userinfo_endpoint"`
}

// OIDCIdentity is the normalized identity returned after an OIDC code exchange.
type OIDCIdentity struct {
	Subject  string
	Username string
	Email    string
	Groups   []string
	Role     Role
}

// OIDCClient handles OIDC discovery, authorization URLs, state verification, and code exchange.
type OIDCClient struct {
	cfg        OIDCConfig
	httpClient *http.Client

	mu        sync.Mutex
	discovery *oidcDiscovery
	states    map[string]time.Time
}

// NewOIDCClient creates an OIDC client for optional SSO integration.
func NewOIDCClient(cfg OIDCConfig) *OIDCClient {
	if len(cfg.Scopes) == 0 {
		cfg.Scopes = []string{"openid", "profile", "email", "groups"}
	}
	hc := cfg.HTTPClient
	if hc == nil {
		hc = &http.Client{Timeout: 10 * time.Second}
	}
	return &OIDCClient{
		cfg:        cfg,
		httpClient: hc,
		states:     make(map[string]time.Time),
	}
}

func (c *OIDCClient) discover(ctx context.Context) (*oidcDiscovery, error) {
	c.mu.Lock()
	if c.discovery != nil {
		d := c.discovery
		c.mu.Unlock()
		return d, nil
	}
	c.mu.Unlock()

	wellKnown := strings.TrimRight(c.cfg.IssuerURL, "/") + "/.well-known/openid-configuration"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, wellKnown, nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("fetching OIDC discovery: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("OIDC discovery returned HTTP %d", resp.StatusCode)
	}
	var doc oidcDiscovery
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&doc); err != nil {
		return nil, fmt.Errorf("decoding OIDC discovery: %w", err)
	}
	if doc.AuthorizationEndpoint == "" || doc.TokenEndpoint == "" {
		return nil, errors.New("OIDC discovery missing authorization or token endpoint")
	}

	c.mu.Lock()
	c.discovery = &doc
	c.mu.Unlock()
	return &doc, nil
}

// AuthCodeURL builds the IdP redirect URL with a fresh anti-CSRF state nonce.
func (c *OIDCClient) AuthCodeURL(ctx context.Context) (string, string, error) {
	doc, err := c.discover(ctx)
	if err != nil {
		return "", "", err
	}
	buf := make([]byte, 16)
	if _, err := rand.Read(buf); err != nil {
		return "", "", err
	}
	state := base64.RawURLEncoding.EncodeToString(buf)

	c.mu.Lock()
	c.states[state] = time.Now().UTC().Add(10 * time.Minute)
	c.mu.Unlock()

	q := url.Values{
		"response_type": {"code"},
		"client_id":     {c.cfg.ClientID},
		"redirect_uri":  {c.cfg.RedirectURL},
		"scope":         {strings.Join(c.cfg.Scopes, " ")},
		"state":         {state},
	}
	return doc.AuthorizationEndpoint + "?" + q.Encode(), state, nil
}

// Exchange validates state, exchanges code for tokens, fetches userinfo, and maps OIDC groups to a Siroq Role.
func (c *OIDCClient) Exchange(ctx context.Context, state, code string) (*OIDCIdentity, error) {
	c.mu.Lock()
	exp, ok := c.states[state]
	delete(c.states, state)
	c.mu.Unlock()
	if !ok || time.Now().UTC().After(exp) {
		return nil, errors.New("invalid or expired OIDC state")
	}

	doc, err := c.discover(ctx)
	if err != nil {
		return nil, err
	}

	form := url.Values{
		"grant_type":    {"authorization_code"},
		"code":          {code},
		"redirect_uri":  {c.cfg.RedirectURL},
		"client_id":     {c.cfg.ClientID},
		"client_secret": {c.cfg.ClientSecret},
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, doc.TokenEndpoint, strings.NewReader(form.Encode()))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("exchanging OIDC code: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("OIDC token endpoint returned HTTP %d", resp.StatusCode)
	}

	var tokenResp struct {
		AccessToken string `json:"access_token"`
		IDToken     string `json:"id_token"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&tokenResp); err != nil {
		return nil, fmt.Errorf("decoding OIDC token response: %w", err)
	}

	var userInfo map[string]any
	if doc.UserInfoEndpoint != "" && tokenResp.AccessToken != "" {
		uReq, err := http.NewRequestWithContext(ctx, http.MethodGet, doc.UserInfoEndpoint, nil)
		if err == nil {
			uReq.Header.Set("Authorization", "Bearer "+tokenResp.AccessToken)
			if uResp, err := c.httpClient.Do(uReq); err == nil {
				defer uResp.Body.Close()
				if uResp.StatusCode == http.StatusOK {
					_ = json.NewDecoder(io.LimitReader(uResp.Body, 1<<20)).Decode(&userInfo)
				}
			}
		}
	}
	if len(userInfo) == 0 && tokenResp.IDToken != "" {
		userInfo = decodeJWTPayloadUnverified(tokenResp.IDToken)
	}

	sub, _ := userInfo["sub"].(string)
	if sub == "" {
		return nil, errors.New("OIDC identity missing 'sub' claim")
	}
	username, _ := userInfo["preferred_username"].(string)
	email, _ := userInfo["email"].(string)
	if username == "" {
		username = email
	}
	if username == "" {
		username = sub
	}

	var groups []string
	if rawGroups, ok := userInfo["groups"].([]any); ok {
		for _, g := range rawGroups {
			if s, ok := g.(string); ok && s != "" {
				groups = append(groups, s)
			}
		}
	}

	return &OIDCIdentity{
		Subject:  sub,
		Username: username,
		Email:    email,
		Groups:   groups,
		Role:     c.MapGroupsToRole(groups),
	}, nil
}

// MapGroupsToRole maps OIDC group claims to Siroq's 3-tier RBAC role (highest privilege wins).
func (c *OIDCClient) MapGroupsToRole(groups []string) Role {
	if hasAnyGroup(groups, c.cfg.AdminGroups) {
		return RoleAdmin
	}
	if hasAnyGroup(groups, c.cfg.OperatorGroups) {
		return RoleOperator
	}
	return RoleViewer
}

func hasAnyGroup(userGroups, targetGroups []string) bool {
	for _, ug := range userGroups {
		for _, tg := range targetGroups {
			if strings.EqualFold(strings.TrimSpace(ug), strings.TrimSpace(tg)) {
				return true
			}
		}
	}
	return false
}

func decodeJWTPayloadUnverified(jwt string) map[string]any {
	parts := strings.Split(jwt, ".")
	if len(parts) < 2 {
		return nil
	}
	raw, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return nil
	}
	var out map[string]any
	if json.Unmarshal(raw, &out) != nil {
		return nil
	}
	return out
}
