package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/tranchida/siroq/internal/store"
)

// UpsertUser creates or updates a local or OIDC user account.
func (s *Store) UpsertUser(ctx context.Context, u store.User) (*store.User, error) {
	if u.ID == "" {
		u.ID = uuid.NewString()
	}
	if u.Role == "" {
		u.Role = "Viewer"
	}
	if u.CreatedAt.IsZero() {
		u.CreatedAt = time.Now().UTC()
	}
	_, err := s.pool.Exec(ctx,
		`INSERT INTO users(id, username, email, password_hash, role, oidc_subject, enabled, created_at)
		 VALUES($1, $2, $3, $4, $5, $6, $7, $8)
		 ON CONFLICT(username) DO UPDATE SET
			email = EXCLUDED.email,
			password_hash = CASE WHEN EXCLUDED.password_hash != '' THEN EXCLUDED.password_hash ELSE users.password_hash END,
			role = EXCLUDED.role,
			oidc_subject = CASE WHEN EXCLUDED.oidc_subject != '' THEN EXCLUDED.oidc_subject ELSE users.oidc_subject END,
			enabled = EXCLUDED.enabled`,
		u.ID, u.Username, u.Email, u.PasswordHash, u.Role, u.OIDCSubject, u.Enabled, u.CreatedAt.UTC(),
	)
	if err != nil {
		return nil, fmt.Errorf("upserting user %s: %w", u.Username, err)
	}
	return s.GetUserByUsername(ctx, u.Username)
}

// GetUserByUsername loads a user account by username.
func (s *Store) GetUserByUsername(ctx context.Context, username string) (*store.User, error) {
	var u store.User
	err := s.pool.QueryRow(ctx,
		`SELECT id, username, email, password_hash, role, oidc_subject, enabled, created_at
		 FROM users WHERE username = $1`,
		username,
	).Scan(&u.ID, &u.Username, &u.Email, &u.PasswordHash, &u.Role, &u.OIDCSubject, &u.Enabled, &u.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, fmt.Errorf("user %s: %w", username, store.ErrNotFound)
	}
	if err != nil {
		return nil, fmt.Errorf("getting user %s: %w", username, err)
	}
	u.CreatedAt = u.CreatedAt.UTC()
	return &u, nil
}

// GetUserByOIDCSubject loads a user account mapped to an OIDC subject identifier.
func (s *Store) GetUserByOIDCSubject(ctx context.Context, subject string) (*store.User, error) {
	var u store.User
	err := s.pool.QueryRow(ctx,
		`SELECT id, username, email, password_hash, role, oidc_subject, enabled, created_at
		 FROM users WHERE oidc_subject = $1`,
		subject,
	).Scan(&u.ID, &u.Username, &u.Email, &u.PasswordHash, &u.Role, &u.OIDCSubject, &u.Enabled, &u.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, fmt.Errorf("oidc user %s: %w", subject, store.ErrNotFound)
	}
	if err != nil {
		return nil, fmt.Errorf("getting oidc user %s: %w", subject, err)
	}
	u.CreatedAt = u.CreatedAt.UTC()
	return &u, nil
}

// ListUsers returns all users ordered by username.
func (s *Store) ListUsers(ctx context.Context) ([]store.User, error) {
	rows, err := s.pool.Query(ctx,
		`SELECT id, username, email, password_hash, role, oidc_subject, enabled, created_at
		 FROM users ORDER BY username ASC`,
	)
	if err != nil {
		return nil, fmt.Errorf("listing users: %w", err)
	}
	defer rows.Close()

	out := []store.User{}
	for rows.Next() {
		var u store.User
		if err := rows.Scan(&u.ID, &u.Username, &u.Email, &u.PasswordHash, &u.Role, &u.OIDCSubject, &u.Enabled, &u.CreatedAt); err != nil {
			return nil, err
		}
		u.CreatedAt = u.CreatedAt.UTC()
		out = append(out, u)
	}
	return out, rows.Err()
}

// DeleteUser removes a user account by username.
func (s *Store) DeleteUser(ctx context.Context, username string) error {
	tag, err := s.pool.Exec(ctx, `DELETE FROM users WHERE username = $1`, username)
	if err != nil {
		return fmt.Errorf("deleting user %s: %w", username, err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("user %s: %w", username, store.ErrNotFound)
	}
	return nil
}

// UpsertAlertRule creates or updates an alerting rule by name.
func (s *Store) UpsertAlertRule(ctx context.Context, r store.AlertRule) (*store.AlertRule, error) {
	now := time.Now().UTC()
	if r.ID == "" {
		r.ID = uuid.NewString()
	}
	if r.ThresholdJSON == "" {
		r.ThresholdJSON = "{}"
	}
	if r.ChannelsJSON == "" {
		r.ChannelsJSON = "[]"
	}
	if r.CooldownSec <= 0 {
		r.CooldownSec = 300
	}
	if r.CreatedAt.IsZero() {
		r.CreatedAt = now
	}
	r.UpdatedAt = now

	var saved store.AlertRule
	err := s.pool.QueryRow(ctx,
		`INSERT INTO alert_rules(id, name, condition_type, threshold_json, channels_json, enabled, cooldown_sec, created_at, updated_at)
		 VALUES($1, $2, $3, $4::jsonb, $5::jsonb, $6, $7, $8, $9)
		 ON CONFLICT(name) DO UPDATE SET
			condition_type = EXCLUDED.condition_type,
			threshold_json = EXCLUDED.threshold_json,
			channels_json = EXCLUDED.channels_json,
			enabled = EXCLUDED.enabled,
			cooldown_sec = EXCLUDED.cooldown_sec,
			updated_at = EXCLUDED.updated_at
		 RETURNING id, name, condition_type, threshold_json::text, channels_json::text, enabled, cooldown_sec, created_at, updated_at`,
		r.ID, r.Name, r.ConditionType, r.ThresholdJSON, r.ChannelsJSON, r.Enabled, r.CooldownSec, r.CreatedAt.UTC(), r.UpdatedAt.UTC(),
	).Scan(&saved.ID, &saved.Name, &saved.ConditionType, &saved.ThresholdJSON, &saved.ChannelsJSON, &saved.Enabled, &saved.CooldownSec, &saved.CreatedAt, &saved.UpdatedAt)
	if err != nil {
		return nil, fmt.Errorf("upserting alert rule %s: %w", r.Name, err)
	}
	saved.CreatedAt = saved.CreatedAt.UTC()
	saved.UpdatedAt = saved.UpdatedAt.UTC()
	return &saved, nil
}

// ListAlertRules lists all configured alert rules sorted by name.
func (s *Store) ListAlertRules(ctx context.Context) ([]store.AlertRule, error) {
	rows, err := s.pool.Query(ctx,
		`SELECT id, name, condition_type, threshold_json::text, channels_json::text, enabled, cooldown_sec, created_at, updated_at
		 FROM alert_rules ORDER BY name ASC`,
	)
	if err != nil {
		return nil, fmt.Errorf("listing alert rules: %w", err)
	}
	defer rows.Close()

	out := []store.AlertRule{}
	for rows.Next() {
		var r store.AlertRule
		if err := rows.Scan(&r.ID, &r.Name, &r.ConditionType, &r.ThresholdJSON, &r.ChannelsJSON, &r.Enabled, &r.CooldownSec, &r.CreatedAt, &r.UpdatedAt); err != nil {
			return nil, err
		}
		r.CreatedAt = r.CreatedAt.UTC()
		r.UpdatedAt = r.UpdatedAt.UTC()
		out = append(out, r)
	}
	return out, rows.Err()
}

// DeleteAlertRule removes an alert rule by ID.
func (s *Store) DeleteAlertRule(ctx context.Context, id string) error {
	tag, err := s.pool.Exec(ctx, `DELETE FROM alert_rules WHERE id = $1`, id)
	if err != nil {
		return fmt.Errorf("deleting alert rule %s: %w", id, err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("alert rule %s: %w", id, store.ErrNotFound)
	}
	return nil
}

// InsertAlertEvent records a triggered alert event.
func (s *Store) InsertAlertEvent(ctx context.Context, evt store.AlertEvent) (*store.AlertEvent, error) {
	if evt.ID == "" {
		evt.ID = uuid.NewString()
	}
	if evt.Severity == "" {
		evt.Severity = "warning"
	}
	if evt.PayloadJSON == "" {
		evt.PayloadJSON = "{}"
	}
	if evt.TriggeredAt.IsZero() {
		evt.TriggeredAt = time.Now().UTC()
	}
	_, err := s.pool.Exec(ctx,
		`INSERT INTO alert_events(id, rule_id, severity, summary, payload_json, triggered_at, resolved_at)
		 VALUES($1, $2, $3, $4, $5::jsonb, $6, $7)`,
		evt.ID, evt.RuleID, evt.Severity, evt.Summary, evt.PayloadJSON, evt.TriggeredAt.UTC(), evt.ResolvedAt,
	)
	if err != nil {
		return nil, fmt.Errorf("inserting alert event: %w", err)
	}
	return &evt, nil
}

// ListAlertEvents returns recent alert events ordered newest-first.
func (s *Store) ListAlertEvents(ctx context.Context, limit int) ([]store.AlertEvent, error) {
	if limit <= 0 || limit > 500 {
		limit = 50
	}
	rows, err := s.pool.Query(ctx,
		`SELECT id, rule_id, severity, summary, payload_json::text, triggered_at, resolved_at
		 FROM alert_events ORDER BY triggered_at DESC LIMIT $1`,
		limit,
	)
	if err != nil {
		return nil, fmt.Errorf("listing alert events: %w", err)
	}
	defer rows.Close()

	out := []store.AlertEvent{}
	for rows.Next() {
		var e store.AlertEvent
		if err := rows.Scan(&e.ID, &e.RuleID, &e.Severity, &e.Summary, &e.PayloadJSON, &e.TriggeredAt, &e.ResolvedAt); err != nil {
			return nil, err
		}
		e.TriggeredAt = e.TriggeredAt.UTC()
		if e.ResolvedAt != nil {
			t := e.ResolvedAt.UTC()
			e.ResolvedAt = &t
		}
		out = append(out, e)
	}
	return out, rows.Err()
}
