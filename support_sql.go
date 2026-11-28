package veritystream

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

// SQLSupportStoreConfig configures SQL-backed support audit, SLA, and notification stores.
type SQLSupportStoreConfig struct {
	DB               SQLExecutor
	Dialect          SQLDialect
	AuditTable       string
	SLAPoliciesTable string
	OutboxTable      string
}

// SQLSupportStore implements SupportAuditStore, SupportSLAPolicyStore, and
// SupportOutboxStore over a standard database/sql connection.
type SQLSupportStore struct {
	db               SQLExecutor
	dialect          SQLDialect
	auditTable       string
	slaPoliciesTable string
	outboxTable      string
	clock            SupportClock
}

// NewSQLSupportStore creates a SQL support store with fixed, validated table names.
func NewSQLSupportStore(cfg SQLSupportStoreConfig) (*SQLSupportStore, error) {
	if cfg.DB == nil {
		return nil, errors.New("veritystream: SQLSupportStoreConfig.DB is required")
	}
	if cfg.Dialect == "" {
		cfg.Dialect = DialectPostgres
	}
	switch cfg.Dialect {
	case DialectPostgres, DialectMySQL, DialectSQLite:
	default:
		return nil, fmt.Errorf("veritystream: unsupported SQL dialect %q", cfg.Dialect)
	}
	if cfg.AuditTable == "" {
		cfg.AuditTable = "veritystream_support_audit_events"
	}
	if cfg.SLAPoliciesTable == "" {
		cfg.SLAPoliciesTable = "veritystream_support_sla_policies"
	}
	if cfg.OutboxTable == "" {
		cfg.OutboxTable = "veritystream_support_outbox"
	}
	for name, table := range map[string]string{
		"AuditTable": cfg.AuditTable, "SLAPoliciesTable": cfg.SLAPoliciesTable, "OutboxTable": cfg.OutboxTable,
	} {
		if err := validateID(table); err != nil {
			return nil, fmt.Errorf("veritystream: invalid %s identifier: %w", name, err)
		}
	}
	return &SQLSupportStore{
		db:               cfg.DB,
		dialect:          cfg.Dialect,
		auditTable:       cfg.AuditTable,
		slaPoliciesTable: cfg.SLAPoliciesTable,
		outboxTable:      cfg.OutboxTable,
		clock:            SupportSystemClock{},
	}, nil
}

// EnsureSchema creates all support tables and indexes if they do not exist.
func (s *SQLSupportStore) EnsureSchema(ctx context.Context) error {
	statements := []string{
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
			id VARCHAR(128) PRIMARY KEY,
			ticket_id VARCHAR(128) NOT NULL,
			tenant_id VARCHAR(128) NOT NULL,
			actor_id VARCHAR(128) NOT NULL,
			action VARCHAR(64) NOT NULL,
			from_value VARCHAR(512) NOT NULL,
			to_value VARCHAR(512) NOT NULL,
			created_at_ns BIGINT NOT NULL
		)`, s.auditTable),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
			tenant_id VARCHAR(128) NOT NULL,
			priority VARCHAR(32) NOT NULL,
			first_response_due_ns BIGINT NOT NULL,
			resolution_due_ns BIGINT NOT NULL,
			escalation_target_ids TEXT NOT NULL,
			updated_at_ns BIGINT NOT NULL,
			PRIMARY KEY (tenant_id, priority)
		)`, s.slaPoliciesTable),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
			id VARCHAR(128) PRIMARY KEY,
			ticket_id VARCHAR(128) NOT NULL,
			tenant_id VARCHAR(128) NOT NULL,
			channel VARCHAR(32) NOT NULL,
			recipient VARCHAR(512) NOT NULL,
			template VARCHAR(128) NOT NULL,
			idempotency_key VARCHAR(128) NOT NULL UNIQUE,
			payload TEXT NOT NULL,
			status VARCHAR(32) NOT NULL,
			attempts INT NOT NULL,
			last_error VARCHAR(2048) NOT NULL,
			lease_owner VARCHAR(128) NOT NULL,
			lease_until_ns BIGINT NOT NULL,
			delivery_log TEXT NOT NULL,
			created_at_ns BIGINT NOT NULL,
			updated_at_ns BIGINT NOT NULL
		)`, s.outboxTable),
		fmt.Sprintf(`CREATE INDEX IF NOT EXISTS %s ON %s (ticket_id, created_at_ns)`, s.auditTable+"_ticket", s.auditTable),
		fmt.Sprintf(`CREATE INDEX IF NOT EXISTS %s ON %s (status, created_at_ns)`, s.outboxTable+"_status", s.outboxTable),
	}
	for _, statement := range statements {
		if s.dialect == DialectMySQL && strings.HasPrefix(statement, "CREATE INDEX IF NOT EXISTS") {
			statement = strings.Replace(statement, "CREATE INDEX IF NOT EXISTS", "CREATE INDEX", 1)
		}
		if _, err := s.db.ExecContext(ctx, statement); err != nil && !isIndexExistsError(err) {
			return fmt.Errorf("veritystream: ensure support schema: %w", err)
		}
	}
	return nil
}

// AppendSupportAuditEvent stores an immutable support audit event.
func (s *SQLSupportStore) AppendSupportAuditEvent(ctx context.Context, event SupportAuditEvent) (SupportAuditEvent, error) {
	stored, err := normalizeSupportAuditEvent(event, s.clock.Now())
	if err != nil {
		return SupportAuditEvent{}, err
	}
	query := fmt.Sprintf(
		`INSERT INTO %s (id, ticket_id, tenant_id, actor_id, action, from_value, to_value, created_at_ns) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)`,
		s.auditTable, s.placeholder(1), s.placeholder(2), s.placeholder(3), s.placeholder(4),
		s.placeholder(5), s.placeholder(6), s.placeholder(7), s.placeholder(8),
	)
	_, err = s.db.ExecContext(ctx, query,
		stored.ID, stored.TicketID, stored.TenantID, stored.ActorID, string(stored.Action),
		stored.From, stored.To, unixNanoOrZero(stored.At),
	)
	if err != nil {
		return SupportAuditEvent{}, err
	}
	return stored, nil
}

// ListSupportAuditEvents returns audit events for a ticket in creation order.
func (s *SQLSupportStore) ListSupportAuditEvents(ctx context.Context, ticketID string) ([]SupportAuditEvent, error) {
	ticketID = strings.TrimSpace(ticketID)
	if err := validateID(ticketID); err != nil {
		return nil, ErrSupportTicketNotFound
	}
	query := fmt.Sprintf(
		`SELECT id, ticket_id, tenant_id, actor_id, action, from_value, to_value, created_at_ns FROM %s WHERE ticket_id = %s ORDER BY created_at_ns, id`,
		s.auditTable, s.placeholder(1),
	)
	rows, err := s.db.QueryContext(ctx, query, ticketID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	events := make([]SupportAuditEvent, 0, 8)
	for rows.Next() {
		var (
			event    SupportAuditEvent
			action   string
			created  int64
			from, to string
		)
		if err := rows.Scan(&event.ID, &event.TicketID, &event.TenantID, &event.ActorID, &action, &from, &to, &created); err != nil {
			return nil, err
		}
		event.Action = SupportTicketAction(action)
		event.From = from
		event.To = to
		event.At = timeFromUnixNano(created)
		events = append(events, event)
	}
	return events, rows.Err()
}

// UpsertSupportSLAPolicy creates or replaces a policy for its tenant/priority pair.
func (s *SQLSupportStore) UpsertSupportSLAPolicy(ctx context.Context, policy SupportSLAPolicy) (SupportSLAPolicy, error) {
	stored, err := validateSupportSLAPolicy(policy, s.clock.Now())
	if err != nil {
		return SupportSLAPolicy{}, err
	}
	targets, err := json.Marshal(stored.EscalationTargetIDs)
	if err != nil {
		return SupportSLAPolicy{}, err
	}
	args := []any{
		stored.TenantID, string(stored.Priority), int64(stored.FirstResponseDue),
		int64(stored.ResolutionDue), string(targets), unixNanoOrZero(stored.UpdatedAt),
	}
	columns := "tenant_id, priority, first_response_due_ns, resolution_due_ns, escalation_target_ids, updated_at_ns"
	var query string
	switch s.dialect {
	case DialectPostgres:
		query = fmt.Sprintf(`INSERT INTO %s (%s) VALUES (%s, %s, %s, %s, %s, %s)
			ON CONFLICT (tenant_id, priority) DO UPDATE SET first_response_due_ns = EXCLUDED.first_response_due_ns,
			resolution_due_ns = EXCLUDED.resolution_due_ns, escalation_target_ids = EXCLUDED.escalation_target_ids,
			updated_at_ns = EXCLUDED.updated_at_ns`,
			s.slaPoliciesTable, columns, s.placeholder(1), s.placeholder(2), s.placeholder(3), s.placeholder(4), s.placeholder(5), s.placeholder(6))
	case DialectMySQL:
		query = fmt.Sprintf(`INSERT INTO %s (%s) VALUES (%s, %s, %s, %s, %s, %s)
			ON DUPLICATE KEY UPDATE first_response_due_ns = VALUES(first_response_due_ns),
			resolution_due_ns = VALUES(resolution_due_ns), escalation_target_ids = VALUES(escalation_target_ids),
			updated_at_ns = VALUES(updated_at_ns)`,
			s.slaPoliciesTable, columns, s.placeholder(1), s.placeholder(2), s.placeholder(3), s.placeholder(4), s.placeholder(5), s.placeholder(6))
	default:
		query = fmt.Sprintf(`INSERT INTO %s (%s) VALUES (%s, %s, %s, %s, %s, %s)
			ON CONFLICT (tenant_id, priority) DO UPDATE SET first_response_due_ns = excluded.first_response_due_ns,
			resolution_due_ns = excluded.resolution_due_ns, escalation_target_ids = excluded.escalation_target_ids,
			updated_at_ns = excluded.updated_at_ns`,
			s.slaPoliciesTable, columns, s.placeholder(1), s.placeholder(2), s.placeholder(3), s.placeholder(4), s.placeholder(5), s.placeholder(6))
	}
	if _, err := s.db.ExecContext(ctx, query, args...); err != nil {
		return SupportSLAPolicy{}, err
	}
	return stored, nil
}

// GetSupportSLAPolicy returns the policy for a tenant/priority pair.
func (s *SQLSupportStore) GetSupportSLAPolicy(ctx context.Context, tenantID string, priority SupportTicketPriority) (SupportSLAPolicy, error) {
	if priority == "" {
		priority = SupportTicketPriorityNormal
	}
	query := fmt.Sprintf(
		`SELECT tenant_id, priority, first_response_due_ns, resolution_due_ns, escalation_target_ids, updated_at_ns FROM %s WHERE tenant_id = %s AND priority = %s`,
		s.slaPoliciesTable, s.placeholder(1), s.placeholder(2),
	)
	policy, err := scanSupportSLAPolicy(s.db.QueryRowContext(ctx, query, strings.TrimSpace(tenantID), string(priority)))
	if errors.Is(err, sql.ErrNoRows) {
		return SupportSLAPolicy{}, ErrSupportSLAPolicyNotFound
	}
	return policy, err
}

// ListSupportSLAPolicies returns policies for a tenant, or all policies when tenantID is empty.
func (s *SQLSupportStore) ListSupportSLAPolicies(ctx context.Context, tenantID string) ([]SupportSLAPolicy, error) {
	query := fmt.Sprintf(
		`SELECT tenant_id, priority, first_response_due_ns, resolution_due_ns, escalation_target_ids, updated_at_ns FROM %s`,
		s.slaPoliciesTable,
	)
	args := make([]any, 0, 1)
	if tenantID = strings.TrimSpace(tenantID); tenantID != "" {
		query += fmt.Sprintf(` WHERE tenant_id = %s`, s.placeholder(1))
		args = append(args, tenantID)
	}
	query += ` ORDER BY tenant_id, priority`
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	policies := make([]SupportSLAPolicy, 0, 8)
	for rows.Next() {
		policy, err := scanSupportSLAPolicy(rows)
		if err != nil {
			return nil, err
		}
		policies = append(policies, policy)
	}
	return policies, rows.Err()
}

type supportSLAScanner interface {
	Scan(dest ...any) error
}

func scanSupportSLAPolicy(row supportSLAScanner) (SupportSLAPolicy, error) {
	var (
		policy                       SupportSLAPolicy
		priority                     string
		firstResponseDue, resolution int64
		targets                      string
		updated                      int64
	)
	if err := row.Scan(&policy.TenantID, &priority, &firstResponseDue, &resolution, &targets, &updated); err != nil {
		return SupportSLAPolicy{}, err
	}
	policy.Priority = SupportTicketPriority(priority)
	policy.FirstResponseDue = time.Duration(firstResponseDue)
	policy.ResolutionDue = time.Duration(resolution)
	policy.UpdatedAt = timeFromUnixNano(updated)
	if targets != "" && targets != "null" {
		if err := json.Unmarshal([]byte(targets), &policy.EscalationTargetIDs); err != nil {
			return SupportSLAPolicy{}, fmt.Errorf("veritystream: decode SLA escalation targets: %w", err)
		}
	}
	return policy, nil
}

// EnqueueSupportOutbox stores a notification delivery request.
func (s *SQLSupportStore) EnqueueSupportOutbox(ctx context.Context, message SupportOutboxMessage) (SupportOutboxMessage, error) {
	stored, err := validateSupportOutboxMessage(message, s.clock.Now())
	if err != nil {
		return SupportOutboxMessage{}, err
	}
	payload, err := json.Marshal(stored.Payload)
	if err != nil {
		return SupportOutboxMessage{}, err
	}
	log, err := json.Marshal(stored.DeliveryLog)
	if err != nil {
		return SupportOutboxMessage{}, err
	}
	query := fmt.Sprintf(`INSERT INTO %s (
		id, ticket_id, tenant_id, channel, recipient, template, idempotency_key, payload, status,
		attempts, last_error, lease_owner, lease_until_ns, delivery_log, created_at_ns, updated_at_ns
	) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)`,
		s.outboxTable, s.placeholder(1), s.placeholder(2), s.placeholder(3), s.placeholder(4),
		s.placeholder(5), s.placeholder(6), s.placeholder(7), s.placeholder(8), s.placeholder(9),
		s.placeholder(10), s.placeholder(11), s.placeholder(12), s.placeholder(13), s.placeholder(14), s.placeholder(15), s.placeholder(16),
	)
	_, err = s.db.ExecContext(ctx, query,
		stored.ID, stored.TicketID, stored.TenantID, stored.Channel, stored.Recipient, stored.Template,
		stored.IdempotencyKey, string(payload), string(stored.Status), stored.Attempts, stored.LastError,
		stored.LeaseOwner, unixNanoOrZero(stored.LeaseUntil), string(log),
		unixNanoOrZero(stored.CreatedAt), unixNanoOrZero(stored.UpdatedAt),
	)
	if err != nil {
		if isUniqueViolation(err) {
			return SupportOutboxMessage{}, ErrSupportOutboxConflict
		}
		return SupportOutboxMessage{}, err
	}
	return stored, nil
}

// ListSupportOutbox returns outbox messages for a tenant, newest first.
func (s *SQLSupportStore) ListSupportOutbox(ctx context.Context, tenantID string, limit int) ([]SupportOutboxMessage, error) {
	if limit < 0 || limit > MaxSupportTicketPageSize {
		return nil, fmt.Errorf("%w: limit must be between 0 and %d", ErrInvalidSupportTicketQuery, MaxSupportTicketPageSize)
	}
	query := fmt.Sprintf(`SELECT id, ticket_id, tenant_id, channel, recipient, template, idempotency_key,
		payload, status, attempts, last_error, lease_owner, lease_until_ns, delivery_log, created_at_ns, updated_at_ns
		FROM %s`, s.outboxTable)
	args := make([]any, 0, 2)
	if tenantID = strings.TrimSpace(tenantID); tenantID != "" {
		query += fmt.Sprintf(` WHERE tenant_id = %s`, s.placeholder(1))
		args = append(args, tenantID)
	}
	query += ` ORDER BY created_at_ns DESC, id DESC`
	if limit > 0 {
		query += fmt.Sprintf(` LIMIT %s`, s.placeholder(len(args)+1))
		args = append(args, limit)
	}
	return s.querySupportOutbox(ctx, query, args...)
}

// ListPendingSupportOutbox returns pending messages ready for delivery.
func (s *SQLSupportStore) ListPendingSupportOutbox(ctx context.Context, limit int) ([]SupportOutboxMessage, error) {
	if limit <= 0 || limit > MaxSupportTicketPageSize {
		return nil, fmt.Errorf("%w: limit must be between 1 and %d", ErrInvalidSupportTicketQuery, MaxSupportTicketPageSize)
	}
	query := fmt.Sprintf(`SELECT id, ticket_id, tenant_id, channel, recipient, template, idempotency_key,
		payload, status, attempts, last_error, lease_owner, lease_until_ns, delivery_log, created_at_ns, updated_at_ns
		FROM %s WHERE status = %s AND (lease_until_ns = 0 OR lease_until_ns <= %s)
		ORDER BY created_at_ns, id LIMIT %s`,
		s.outboxTable, s.placeholder(1), s.placeholder(2), s.placeholder(3),
	)
	return s.querySupportOutbox(ctx, query, string(SupportOutboxStatusPending), s.clock.Now().UTC().UnixNano(), limit)
}

// LeaseSupportOutbox claims pending messages for a worker until leaseUntil.
func (s *SQLSupportStore) LeaseSupportOutbox(ctx context.Context, owner string, leaseUntil time.Time, limit int) ([]SupportOutboxMessage, error) {
	owner = strings.TrimSpace(owner)
	if owner == "" {
		return nil, fmt.Errorf("%w: owner is required", ErrInvalidSupportOutboxMessage)
	}
	if leaseUntil.IsZero() || !leaseUntil.After(s.clock.Now()) {
		return nil, fmt.Errorf("%w: leaseUntil must be in the future", ErrInvalidSupportOutboxMessage)
	}
	if limit <= 0 || limit > MaxSupportTicketPageSize {
		return nil, fmt.Errorf("%w: limit must be between 1 and %d", ErrInvalidSupportTicketQuery, MaxSupportTicketPageSize)
	}
	now := s.clock.Now().UTC().UnixNano()
	candidates, err := s.ListPendingSupportOutbox(ctx, limit)
	if err != nil {
		return nil, err
	}
	leased := make([]SupportOutboxMessage, 0, len(candidates))
	for _, candidate := range candidates {
		query := fmt.Sprintf(`UPDATE %s SET lease_owner = %s, lease_until_ns = %s, updated_at_ns = %s
			WHERE id = %s AND status = %s AND (lease_until_ns = 0 OR lease_until_ns <= %s)`,
			s.outboxTable, s.placeholder(1), s.placeholder(2), s.placeholder(3), s.placeholder(4), s.placeholder(5), s.placeholder(6),
		)
		result, err := s.db.ExecContext(ctx, query, owner, leaseUntil.UTC().UnixNano(), now, candidate.ID, string(SupportOutboxStatusPending), now)
		if err != nil {
			return nil, err
		}
		affected, err := result.RowsAffected()
		if err != nil {
			return nil, err
		}
		if affected == 0 {
			continue
		}
		candidate.LeaseOwner = owner
		candidate.LeaseUntil = leaseUntil.UTC()
		candidate.UpdatedAt = timeFromUnixNano(now)
		leased = append(leased, candidate)
	}
	return leased, nil
}

// RequeueSupportOutbox releases a lease and makes the message eligible again after delay.
func (s *SQLSupportStore) RequeueSupportOutbox(ctx context.Context, id, owner string, delay time.Duration, reason string) error {
	id = strings.TrimSpace(id)
	owner = strings.TrimSpace(owner)
	if err := validateID(id); err != nil {
		return err
	}
	if owner == "" || delay < 0 {
		return ErrSupportOutboxNotLeased
	}
	message, err := s.getSupportOutbox(ctx, id)
	if err != nil {
		return err
	}
	if message.LeaseOwner != owner {
		return ErrSupportOutboxNotLeased
	}
	now := s.clock.Now().UTC()
	message.Status = SupportOutboxStatusPending
	message.LastError = strings.TrimSpace(reason)
	message.LeaseOwner = ""
	message.LeaseUntil = now.Add(delay)
	message.Attempts++
	entry := now.Format(time.RFC3339Nano) + " retry"
	if message.LastError != "" {
		entry += ": " + message.LastError
	}
	message.DeliveryLog = append(message.DeliveryLog, entry)
	log, err := json.Marshal(message.DeliveryLog)
	if err != nil {
		return err
	}
	query := fmt.Sprintf(`UPDATE %s SET status = %s, attempts = %s, last_error = %s, lease_owner = %s,
		lease_until_ns = %s, delivery_log = %s, updated_at_ns = %s WHERE id = %s AND lease_owner = %s`,
		s.outboxTable, s.placeholder(1), s.placeholder(2), s.placeholder(3), s.placeholder(4),
		s.placeholder(5), s.placeholder(6), s.placeholder(7), s.placeholder(8), s.placeholder(9),
	)
	_, err = s.db.ExecContext(ctx, query, string(message.Status), message.Attempts, message.LastError, "",
		unixNanoOrZero(message.LeaseUntil), string(log), now.UnixNano(), id, owner)
	return err
}

// MarkSupportOutboxSent marks a leased message as successfully delivered.
func (s *SQLSupportStore) MarkSupportOutboxSent(ctx context.Context, id, owner string) error {
	return s.updateSupportOutboxStatus(ctx, id, owner, SupportOutboxStatusSent, "")
}

// MarkSupportOutboxFailed marks a leased message as permanently failed.
func (s *SQLSupportStore) MarkSupportOutboxFailed(ctx context.Context, id, owner, reason string) error {
	return s.updateSupportOutboxStatus(ctx, id, owner, SupportOutboxStatusFailed, reason)
}

func (s *SQLSupportStore) updateSupportOutboxStatus(ctx context.Context, id, owner string, status SupportOutboxStatus, reason string) error {
	id = strings.TrimSpace(id)
	owner = strings.TrimSpace(owner)
	if err := validateID(id); err != nil {
		return err
	}
	if owner == "" {
		return ErrSupportOutboxNotLeased
	}
	message, err := s.getSupportOutbox(ctx, id)
	if err != nil {
		return err
	}
	if message.LeaseOwner != owner {
		return ErrSupportOutboxNotLeased
	}
	log, err := json.Marshal(message.DeliveryLog)
	if err != nil {
		return err
	}
	now := s.clock.Now().UTC()
	entry := now.Format(time.RFC3339Nano) + " " + string(status)
	if reason = strings.TrimSpace(reason); reason != "" {
		entry += ": " + reason
	}
	message.DeliveryLog = append(message.DeliveryLog, entry)
	log, err = json.Marshal(message.DeliveryLog)
	if err != nil {
		return err
	}
	attempts := message.Attempts
	if status == SupportOutboxStatusSent {
		attempts++
	}
	query := fmt.Sprintf(`UPDATE %s SET status = %s, attempts = %s, last_error = %s, lease_owner = %s,
		lease_until_ns = 0, delivery_log = %s, updated_at_ns = %s WHERE id = %s AND lease_owner = %s`,
		s.outboxTable, s.placeholder(1), s.placeholder(2), s.placeholder(3), s.placeholder(4),
		s.placeholder(5), s.placeholder(6), s.placeholder(7), s.placeholder(8),
	)
	_, err = s.db.ExecContext(ctx, query, string(status), attempts, reason, "", string(log), now.UnixNano(), id, owner)
	return err
}

func (s *SQLSupportStore) getSupportOutbox(ctx context.Context, id string) (SupportOutboxMessage, error) {
	query := fmt.Sprintf(`SELECT id, ticket_id, tenant_id, channel, recipient, template, idempotency_key,
		payload, status, attempts, last_error, lease_owner, lease_until_ns, delivery_log, created_at_ns, updated_at_ns
		FROM %s WHERE id = %s`, s.outboxTable, s.placeholder(1))
	messages, err := s.querySupportOutbox(ctx, query, id)
	if err != nil {
		return SupportOutboxMessage{}, err
	}
	if len(messages) == 0 {
		return SupportOutboxMessage{}, errors.New("veritystream: support outbox message not found")
	}
	return messages[0], nil
}

func (s *SQLSupportStore) querySupportOutbox(ctx context.Context, query string, args ...any) ([]SupportOutboxMessage, error) {
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	messages := make([]SupportOutboxMessage, 0, 8)
	for rows.Next() {
		var (
			message                      SupportOutboxMessage
			payload, log, status         string
			leaseUntil, created, updated int64
			attempts                     int
			lastError, leaseOwner        string
		)
		if err := rows.Scan(
			&message.ID, &message.TicketID, &message.TenantID, &message.Channel, &message.Recipient,
			&message.Template, &message.IdempotencyKey, &payload, &status, &attempts, &lastError,
			&leaseOwner, &leaseUntil, &log, &created, &updated,
		); err != nil {
			return nil, err
		}
		if payload != "" && payload != "null" {
			if err := json.Unmarshal([]byte(payload), &message.Payload); err != nil {
				return nil, fmt.Errorf("veritystream: decode outbox payload: %w", err)
			}
		}
		if log != "" && log != "null" {
			if err := json.Unmarshal([]byte(log), &message.DeliveryLog); err != nil {
				return nil, fmt.Errorf("veritystream: decode outbox delivery log: %w", err)
			}
		}
		message.Status = SupportOutboxStatus(status)
		message.Attempts = attempts
		message.LastError = lastError
		message.LeaseOwner = leaseOwner
		message.LeaseUntil = timeFromUnixNano(leaseUntil)
		message.CreatedAt = timeFromUnixNano(created)
		message.UpdatedAt = timeFromUnixNano(updated)
		messages = append(messages, message)
	}
	return messages, rows.Err()
}

func (s *SQLSupportStore) placeholder(index int) string {
	return sqlPlaceholder(s.dialect, index)
}
