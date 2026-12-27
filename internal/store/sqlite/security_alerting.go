package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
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
	enabledInt := 0
	if u.Enabled {
		enabledInt = 1
	}

	_, err := s.db.ExecContext(ctx,
		`INSERT INTO users(id, username, email, password_hash, role, oidc_subject, enabled, created_at)
		 VALUES(?, ?, ?, ?, ?, ?, ?, ?)
		 ON CONFLICT(username) DO UPDATE SET
			email = excluded.email,
			password_hash = CASE WHEN excluded.password_hash != '' THEN excluded.password_hash ELSE users.password_hash END,
			role = excluded.role,
			oidc_subject = CASE WHEN excluded.oidc_subject != '' THEN excluded.oidc_subject ELSE users.oidc_subject END,
			enabled = excluded.enabled`,
		u.ID, u.Username, u.Email, u.PasswordHash, u.Role, u.OIDCSubject, enabledInt, u.CreatedAt.UTC().Format(time.RFC3339Nano),
	)
	if err != nil {
		return nil, fmt.Errorf("upserting user %s: %w", u.Username, err)
	}
	return s.GetUserByUsername(ctx, u.Username)
}

// GetUserByUsername loads a user account by username.
func (s *Store) GetUserByUsername(ctx context.Context, username string) (*store.User, error) {
	var u store.User
	var enabledInt int
	var createdStr string
	err := s.db.QueryRowContext(ctx,
		`SELECT id, username, email, password_hash, role, oidc_subject, enabled, created_at
		 FROM users WHERE username = ?`,
		username,
	).Scan(&u.ID, &u.Username, &u.Email, &u.PasswordHash, &u.Role, &u.OIDCSubject, &enabledInt, &createdStr)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("user %s: %w", username, store.ErrNotFound)
	}
	if err != nil {
		return nil, fmt.Errorf("getting user %s: %w", username, err)
	}
	u.Enabled = enabledInt != 0
	u.CreatedAt, _ = time.Parse(time.RFC3339Nano, createdStr)
	return &u, nil
}

// GetUserByOIDCSubject loads a user account mapped to an OIDC subject identifier.
func (s *Store) GetUserByOIDCSubject(ctx context.Context, subject string) (*store.User, error) {
	var u store.User
	var enabledInt int
	var createdStr string
	err := s.db.QueryRowContext(ctx,
		`SELECT id, username, email, password_hash, role, oidc_subject, enabled, created_at
		 FROM users WHERE oidc_subject = ?`,
		subject,
	).Scan(&u.ID, &u.Username, &u.Email, &u.PasswordHash, &u.Role, &u.OIDCSubject, &enabledInt, &createdStr)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("oidc user %s: %w", subject, store.ErrNotFound)
	}
	if err != nil {
		return nil, fmt.Errorf("getting oidc user %s: %w", subject, err)
	}
	u.Enabled = enabledInt != 0
	u.CreatedAt, _ = time.Parse(time.RFC3339Nano, createdStr)
	return &u, nil
}

// ListUsers returns all users ordered by username.
func (s *Store) ListUsers(ctx context.Context) ([]store.User, error) {
	rows, err := s.db.QueryContext(ctx,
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
		var enabledInt int
		var createdStr string
		if err := rows.Scan(&u.ID, &u.Username, &u.Email, &u.PasswordHash, &u.Role, &u.OIDCSubject, &enabledInt, &createdStr); err != nil {
			return nil, err
		}
		u.Enabled = enabledInt != 0
		u.CreatedAt, _ = time.Parse(time.RFC3339Nano, createdStr)
		out = append(out, u)
	}
	return out, rows.Err()
}

// DeleteUser removes a user account by username.
func (s *Store) DeleteUser(ctx context.Context, username string) error {
	res, err := s.db.ExecContext(ctx, `DELETE FROM users WHERE username = ?`, username)
	if err != nil {
		return fmt.Errorf("deleting user %s: %w", username, err)
	}
	if n, _ := res.RowsAffected(); n == 0 {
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
	enabledInt := 0
	if r.Enabled {
		enabledInt = 1
	}

	_, err := s.db.ExecContext(ctx,
		`INSERT INTO alert_rules(id, name, condition_type, threshold_json, channels_json, enabled, cooldown_sec, created_at, updated_at)
		 VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?)
		 ON CONFLICT(name) DO UPDATE SET
			condition_type = excluded.condition_type,
			threshold_json = excluded.threshold_json,
			channels_json = excluded.channels_json,
			enabled = excluded.enabled,
			cooldown_sec = excluded.cooldown_sec,
			updated_at = excluded.updated_at`,
		r.ID, r.Name, r.ConditionType, r.ThresholdJSON, r.ChannelsJSON, enabledInt, r.CooldownSec,
		r.CreatedAt.UTC().Format(time.RFC3339Nano), r.UpdatedAt.UTC().Format(time.RFC3339Nano),
	)
	if err != nil {
		return nil, fmt.Errorf("upserting alert rule %s: %w", r.Name, err)
	}

	var saved store.AlertRule
	var enInt int
	var cStr, uStr string
	err = s.db.QueryRowContext(ctx,
		`SELECT id, name, condition_type, threshold_json, channels_json, enabled, cooldown_sec, created_at, updated_at
		 FROM alert_rules WHERE name = ?`,
		r.Name,
	).Scan(&saved.ID, &saved.Name, &saved.ConditionType, &saved.ThresholdJSON, &saved.ChannelsJSON, &enInt, &saved.CooldownSec, &cStr, &uStr)
	if err != nil {
		return nil, err
	}
	saved.Enabled = enInt != 0
	saved.CreatedAt, _ = time.Parse(time.RFC3339Nano, cStr)
	saved.UpdatedAt, _ = time.Parse(time.RFC3339Nano, uStr)
	return &saved, nil
}

// ListAlertRules lists all configured alert rules sorted by name.
func (s *Store) ListAlertRules(ctx context.Context) ([]store.AlertRule, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT id, name, condition_type, threshold_json, channels_json, enabled, cooldown_sec, created_at, updated_at
		 FROM alert_rules ORDER BY name ASC`,
	)
	if err != nil {
		return nil, fmt.Errorf("listing alert rules: %w", err)
	}
	defer rows.Close()

	out := []store.AlertRule{}
	for rows.Next() {
		var r store.AlertRule
		var enInt int
		var cStr, uStr string
		if err := rows.Scan(&r.ID, &r.Name, &r.ConditionType, &r.ThresholdJSON, &r.ChannelsJSON, &enInt, &r.CooldownSec, &cStr, &uStr); err != nil {
			return nil, err
		}
		r.Enabled = enInt != 0
		r.CreatedAt, _ = time.Parse(time.RFC3339Nano, cStr)
		r.UpdatedAt, _ = time.Parse(time.RFC3339Nano, uStr)
		out = append(out, r)
	}
	return out, rows.Err()
}

// DeleteAlertRule removes an alert rule by ID.
func (s *Store) DeleteAlertRule(ctx context.Context, id string) error {
	res, err := s.db.ExecContext(ctx, `DELETE FROM alert_rules WHERE id = ?`, id)
	if err != nil {
		return fmt.Errorf("deleting alert rule %s: %w", id, err)
	}
	if n, _ := res.RowsAffected(); n == 0 {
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
	resolvedStr := ""
	if evt.ResolvedAt != nil && !evt.ResolvedAt.IsZero() {
		resolvedStr = evt.ResolvedAt.UTC().Format(time.RFC3339Nano)
	}
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO alert_events(id, rule_id, severity, summary, payload_json, triggered_at, resolved_at)
		 VALUES(?, ?, ?, ?, ?, ?, ?)`,
		evt.ID, evt.RuleID, evt.Severity, evt.Summary, evt.PayloadJSON,
		evt.TriggeredAt.UTC().Format(time.RFC3339Nano), resolvedStr,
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
	rows, err := s.db.QueryContext(ctx,
		`SELECT id, rule_id, severity, summary, payload_json, triggered_at, resolved_at
		 FROM alert_events ORDER BY triggered_at DESC LIMIT ?`,
		limit,
	)
	if err != nil {
		return nil, fmt.Errorf("listing alert events: %w", err)
	}
	defer rows.Close()

	out := []store.AlertEvent{}
	for rows.Next() {
		var e store.AlertEvent
		var tStr, rStr string
		if err := rows.Scan(&e.ID, &e.RuleID, &e.Severity, &e.Summary, &e.PayloadJSON, &tStr, &rStr); err != nil {
			return nil, err
		}
		e.TriggeredAt, _ = time.Parse(time.RFC3339Nano, tStr)
		if rStr != "" {
			if rt, err := time.Parse(time.RFC3339Nano, rStr); err == nil {
				e.ResolvedAt = &rt
			}
		}
		out = append(out, e)
	}
	return out, rows.Err()
}
