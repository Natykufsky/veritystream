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

const supportTicketColumns = "id, room_id, tenant_id, subject, requester_id, assignee_id, status, priority, custom_meta, created_at_ns, updated_at_ns, closed_at_ns, sla_policy_id, first_response_due_at_ns, resolution_due_at_ns, first_responded_at_ns, escalation_level, breached_at_ns, version"

var supportTicketSetColumns = []string{
	"room_id", "tenant_id", "subject", "requester_id", "assignee_id",
	"status", "priority", "custom_meta", "created_at_ns", "updated_at_ns", "closed_at_ns",
	"sla_policy_id", "first_response_due_at_ns", "resolution_due_at_ns", "first_responded_at_ns",
	"escalation_level", "breached_at_ns", "version",
}

// SQLSupportTicketStoreConfig configures a SQL-backed support ticket store.
type SQLSupportTicketStoreConfig struct {
	// DB is any *sql.DB, *sql.Tx, or compatible SQLExecutor.
	DB SQLExecutor
	// Dialect selects placeholder syntax (DialectPostgres, DialectMySQL, DialectSQLite). Defaults to DialectPostgres.
	Dialect SQLDialect
	// Table is the ticket table name (defaults to "veritystream_support_tickets").
	Table string
}

// Deprecated: use SQLSupportTicketStoreConfig.
type SQLTicketStoreConfig = SQLSupportTicketStoreConfig

// SQLSupportTicketStore implements SupportTicketStore over any standard database/sql database.
type SQLSupportTicketStore struct {
	db      SQLExecutor
	dialect SQLDialect
	table   string
}

// Deprecated: use SQLSupportTicketStore.
type SQLTicketStore = SQLSupportTicketStore

// NewSQLSupportTicketStore creates a ticket store for PostgreSQL, MySQL/MariaDB, SQLite, or CockroachDB.
func NewSQLSupportTicketStore(cfg SQLSupportTicketStoreConfig) (*SQLSupportTicketStore, error) {
	if cfg.DB == nil {
		return nil, errors.New("veritystream: SQLSupportTicketStoreConfig.DB is required")
	}
	if cfg.Dialect == "" {
		cfg.Dialect = DialectPostgres
	}
	switch cfg.Dialect {
	case DialectPostgres, DialectMySQL, DialectSQLite:
	default:
		return nil, fmt.Errorf("veritystream: unsupported SQL dialect %q", cfg.Dialect)
	}
	if cfg.Table == "" {
		cfg.Table = "veritystream_support_tickets"
	}
	if err := validateID(cfg.Table); err != nil {
		return nil, fmt.Errorf("invalid Table identifier: %w", err)
	}
	return &SQLSupportTicketStore{db: cfg.DB, dialect: cfg.Dialect, table: cfg.Table}, nil
}

// Deprecated: use NewSQLSupportTicketStore.
func NewSQLTicketStore(cfg SQLSupportTicketStoreConfig) (*SQLSupportTicketStore, error) {
	return NewSQLSupportTicketStore(cfg)
}

// EnsureSchema creates the ticket table and supporting indexes if they do not exist.
func (s *SQLSupportTicketStore) EnsureSchema(ctx context.Context) error {
	ddl := fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
		id VARCHAR(128) PRIMARY KEY,
		room_id VARCHAR(256) NOT NULL,
		tenant_id VARCHAR(128) NOT NULL,
		subject VARCHAR(2048) NOT NULL,
		requester_id VARCHAR(128) NOT NULL,
		assignee_id VARCHAR(128) NOT NULL,
		status VARCHAR(32) NOT NULL,
		priority VARCHAR(32) NOT NULL,
		custom_meta TEXT NOT NULL,
		created_at_ns BIGINT NOT NULL,
		updated_at_ns BIGINT NOT NULL,
		closed_at_ns BIGINT NOT NULL,
		sla_policy_id VARCHAR(128) NOT NULL DEFAULT '',
		first_response_due_at_ns BIGINT NOT NULL DEFAULT 0,
		resolution_due_at_ns BIGINT NOT NULL DEFAULT 0,
		first_responded_at_ns BIGINT NOT NULL DEFAULT 0,
		escalation_level INT NOT NULL DEFAULT 0,
		breached_at_ns BIGINT NOT NULL DEFAULT 0,
		version BIGINT NOT NULL DEFAULT 1
	)`, s.table)
	if _, err := s.db.ExecContext(ctx, ddl); err != nil {
		return err
	}
	if err := s.ensureSLAColumns(ctx); err != nil {
		return err
	}
	return s.ensureIndexes(ctx)
}

// ensureSLAColumns upgrades pre-Phase-10 tables without dropping existing data.
func (s *SQLSupportTicketStore) ensureSLAColumns(ctx context.Context) error {
	columns := []struct {
		name string
		ddl  string
	}{
		{"sla_policy_id", "VARCHAR(128) NOT NULL DEFAULT ''"},
		{"first_response_due_at_ns", "BIGINT NOT NULL DEFAULT 0"},
		{"resolution_due_at_ns", "BIGINT NOT NULL DEFAULT 0"},
		{"first_responded_at_ns", "BIGINT NOT NULL DEFAULT 0"},
		{"escalation_level", "INT NOT NULL DEFAULT 0"},
		{"breached_at_ns", "BIGINT NOT NULL DEFAULT 0"},
		{"version", "BIGINT NOT NULL DEFAULT 1"},
	}
	for _, column := range columns {
		stmt := fmt.Sprintf(`ALTER TABLE %s ADD COLUMN %s %s`, s.table, column.name, column.ddl)
		if _, err := s.db.ExecContext(ctx, stmt); err != nil && !isDuplicateColumnError(err) {
			return fmt.Errorf("veritystream: add ticket column %s: %w", column.name, err)
		}
	}
	return nil
}

func isDuplicateColumnError(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	for _, marker := range []string{"duplicate column", "column already exists", "already exists"} {
		if strings.Contains(msg, marker) {
			return true
		}
	}
	return false
}

func (s *SQLSupportTicketStore) ensureIndexes(ctx context.Context) error {
	indexes := []struct {
		suffix  string
		columns string
	}{
		{"tenant_updated", "tenant_id, updated_at_ns"},
		{"requester", "requester_id"},
		{"assignee_status", "assignee_id, status"},
	}
	for _, idx := range indexes {
		name := s.indexName(idx.suffix)
		stmt := fmt.Sprintf(`CREATE INDEX IF NOT EXISTS %s ON %s (%s)`, name, s.table, idx.columns)
		if s.dialect == DialectMySQL {
			// MySQL has no CREATE INDEX IF NOT EXISTS; a duplicate-index error is the success case.
			stmt = fmt.Sprintf(`CREATE INDEX %s ON %s (%s)`, name, s.table, idx.columns)
		}
		if _, err := s.db.ExecContext(ctx, stmt); err != nil && !isIndexExistsError(err) {
			return fmt.Errorf("veritystream: create ticket index %s: %w", name, err)
		}
	}
	if s.dialect == DialectPostgres {
		name := s.indexName("fts")
		stmt := fmt.Sprintf(
			`CREATE INDEX IF NOT EXISTS %s ON %s USING GIN (to_tsvector('simple', coalesce(id, '') || ' ' || coalesce(subject, '') || ' ' || coalesce(requester_id, '')))`,
			name, s.table,
		)
		if _, err := s.db.ExecContext(ctx, stmt); err != nil && !isIndexExistsError(err) {
			return fmt.Errorf("veritystream: create ticket index %s: %w", name, err)
		}
	}
	return nil
}

func (s *SQLSupportTicketStore) indexName(suffix string) string {
	name := s.table + "_" + suffix
	if len(name) > 60 {
		name = name[:60]
	}
	return name
}

func isIndexExistsError(err error) bool {
	msg := strings.ToLower(err.Error())
	for _, marker := range []string{"already exists", "duplicate key name", "duplicate key"} {
		if strings.Contains(msg, marker) {
			return true
		}
	}
	return false
}

// isUniqueViolation reports whether err is a unique-constraint violation across supported drivers.
func isUniqueViolation(err error) bool {
	if err == nil {
		return false
	}
	var state interface{ SQLState() string }
	if errors.As(err, &state) {
		switch state.SQLState() {
		case "23505", "23000": // PostgreSQL unique_violation, MySQL duplicate entry
			return true
		}
	}
	msg := strings.ToLower(err.Error())
	for _, marker := range []string{"duplicate key", "unique constraint", "duplicate entry", "unique violation"} {
		if strings.Contains(msg, marker) {
			return true
		}
	}
	return false
}

// CreateTicket inserts a new ticket, assigning an ID when absent.
func (s *SQLSupportTicketStore) CreateTicket(ctx context.Context, ticket Ticket) (Ticket, error) {
	stored, err := normalizeSupportTicket(ticket, Ticket{}, time.Now().UTC())
	if err != nil {
		return Ticket{}, err
	}
	args, err := supportTicketArgs(stored)
	if err != nil {
		return Ticket{}, err
	}
	query := fmt.Sprintf(
		`INSERT INTO %s (%s) VALUES (%s)`,
		s.table, supportTicketColumns, s.placeholders(len(args)),
	)
	if _, err := s.db.ExecContext(ctx, query, args...); err != nil {
		if isUniqueViolation(err) {
			return Ticket{}, fmt.Errorf("%w: %s", ErrSupportTicketConflict, stored.ID)
		}
		return Ticket{}, err
	}
	return stored, nil
}

// GetTicket retrieves a ticket by ID.
func (s *SQLSupportTicketStore) GetTicket(ctx context.Context, id string) (Ticket, error) {
	id = strings.TrimSpace(id)
	if err := validateID(id); err != nil {
		return Ticket{}, ErrSupportTicketNotFound
	}
	query := fmt.Sprintf(
		`SELECT %s FROM %s WHERE id = %s`,
		supportTicketColumns, s.table, sqlPlaceholder(s.dialect, 1),
	)
	rows, err := s.db.QueryContext(ctx, query, id)
	if err != nil {
		return Ticket{}, err
	}
	tickets, err := s.scanSupportTickets(rows)
	if err != nil {
		return Ticket{}, err
	}
	if len(tickets) == 0 {
		return Ticket{}, ErrSupportTicketNotFound
	}
	return tickets[0], nil
}

// ListTickets returns tickets matching the query, newest first. All filters, ordering,
// and pagination are pushed into the database.
func (s *SQLSupportTicketStore) ListTickets(ctx context.Context, q TicketQuery) ([]Ticket, error) {
	query, args, err := s.supportTicketListQuery(q, false)
	if err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	return s.scanSupportTickets(rows)
}

// SearchSupportTickets implements SupportSearchBackend. PostgreSQL uses a parameterized
// full-text query backed by a GIN expression index; other dialects keep bounded substring
// matching so the same store remains portable.
func (s *SQLSupportTicketStore) SearchSupportTickets(ctx context.Context, q TicketQuery) ([]Ticket, error) {
	query, args, err := s.supportTicketListQuery(q, true)
	if err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	return s.scanSupportTickets(rows)
}

func (s *SQLSupportTicketStore) supportTicketListQuery(q TicketQuery, fullText bool) (string, []any, error) {
	if err := validateSupportTicketQuery(q); err != nil {
		return "", nil, err
	}
	conditions := make([]string, 0, 6)
	args := make([]any, 0, 8)
	addFilter := func(column, operator string, value any) {
		conditions = append(conditions, fmt.Sprintf(`%s %s %s`, column, operator, sqlPlaceholder(s.dialect, len(args)+1)))
		args = append(args, value)
	}
	if q.TenantID != "" {
		addFilter("tenant_id", "=", q.TenantID)
	}
	if q.RequesterID != "" {
		addFilter("requester_id", "=", q.RequesterID)
	}
	if q.AssigneeID != "" {
		addFilter("assignee_id", "=", q.AssigneeID)
	}
	if q.Status != "" {
		addFilter("status", "=", string(q.Status))
	}
	if q.Priority != "" {
		addFilter("priority", "=", string(q.Priority))
	}
	if term := strings.TrimSpace(q.Q); term != "" {
		if fullText && s.dialect == DialectPostgres {
			conditions = append(conditions, fmt.Sprintf(
				`(to_tsvector('simple', coalesce(id, '') || ' ' || coalesce(subject, '') || ' ' || coalesce(requester_id, '')) @@ websearch_to_tsquery('simple', %s))`,
				sqlPlaceholder(s.dialect, len(args)+1),
			))
			args = append(args, term)
		} else {
			pattern := "%" + strings.ToLower(term) + "%"
			conditions = append(conditions, fmt.Sprintf(
				`(LOWER(id) LIKE %s OR LOWER(subject) LIKE %s OR LOWER(requester_id) LIKE %s)`,
				sqlPlaceholder(s.dialect, len(args)+1), sqlPlaceholder(s.dialect, len(args)+2), sqlPlaceholder(s.dialect, len(args)+3),
			))
			args = append(args, pattern, pattern, pattern)
		}
	}
	if !q.After.IsZero() {
		addFilter("updated_at_ns", ">", unixNanoOrZero(q.After))
	}

	query := fmt.Sprintf(`SELECT %s FROM %s`, supportTicketColumns, s.table)
	if len(conditions) > 0 {
		query += ` WHERE ` + strings.Join(conditions, ` AND `)
	}
	query += ` ORDER BY updated_at_ns DESC, id DESC`
	if q.Limit > 0 {
		query += fmt.Sprintf(` LIMIT %s`, sqlPlaceholder(s.dialect, len(args)+1))
		args = append(args, q.Limit)
	}
	if q.Offset > 0 {
		query += fmt.Sprintf(` OFFSET %s`, sqlPlaceholder(s.dialect, len(args)+1))
		args = append(args, q.Offset)
	}
	return query, args, nil
}

// UpdateTicket replaces an existing ticket, preserving its creation time, identity fields,
// and service-owned SLA state that were omitted by the caller.
func (s *SQLSupportTicketStore) UpdateTicket(ctx context.Context, ticket Ticket) (Ticket, error) {
	return s.updateTicket(ctx, ticket, normalizeSupportTicket)
}

// UpdateSupportTicketSLA persists service-owned SLA fields with optimistic concurrency.
func (s *SQLSupportTicketStore) UpdateSupportTicketSLA(ctx context.Context, ticket Ticket) (Ticket, error) {
	return s.updateTicket(ctx, ticket, normalizeSupportTicketSLAUpdate)
}

func (s *SQLSupportTicketStore) updateTicket(
	ctx context.Context,
	ticket Ticket,
	normalize func(Ticket, Ticket, time.Time) (Ticket, error),
) (Ticket, error) {
	ticket.ID = strings.TrimSpace(ticket.ID)
	if err := validateID(ticket.ID); err != nil {
		return Ticket{}, ErrSupportTicketNotFound
	}
	existing, err := s.GetTicket(ctx, ticket.ID)
	if err != nil {
		return Ticket{}, err
	}
	stored, err := normalize(ticket, existing, time.Now().UTC())
	if err != nil {
		return Ticket{}, err
	}
	args, err := supportTicketArgs(stored)
	if err != nil {
		return Ticket{}, err
	}
	setParts := make([]string, len(supportTicketSetColumns))
	for i, col := range supportTicketSetColumns {
		setParts[i] = fmt.Sprintf(`%s = %s`, col, sqlPlaceholder(s.dialect, i+1))
	}
	query := fmt.Sprintf(
		`UPDATE %s SET %s WHERE id = %s AND version = %s`,
		s.table, strings.Join(setParts, ", "),
		sqlPlaceholder(s.dialect, len(supportTicketSetColumns)+1),
		sqlPlaceholder(s.dialect, len(supportTicketSetColumns)+2),
	)
	updateArgs := append(args[1:], stored.ID, existing.Version)
	result, err := s.db.ExecContext(ctx, query, updateArgs...)
	if err != nil {
		return Ticket{}, err
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return Ticket{}, err
	}
	if affected == 0 {
		return Ticket{}, ErrSupportTicketConflict
	}
	return stored, nil
}

// DeleteTicket removes a ticket by ID.
func (s *SQLSupportTicketStore) DeleteTicket(ctx context.Context, id string) error {
	id = strings.TrimSpace(id)
	if err := validateID(id); err != nil {
		return ErrSupportTicketNotFound
	}
	query := fmt.Sprintf(`DELETE FROM %s WHERE id = %s`, s.table, sqlPlaceholder(s.dialect, 1))
	result, err := s.db.ExecContext(ctx, query, id)
	if err != nil {
		return err
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if affected == 0 {
		return ErrSupportTicketNotFound
	}
	return nil
}

func (s *SQLSupportTicketStore) placeholders(n int) string {
	parts := make([]string, n)
	for i := range parts {
		parts[i] = sqlPlaceholder(s.dialect, i+1)
	}
	return strings.Join(parts, ", ")
}

func (s *SQLSupportTicketStore) scanSupportTickets(rows *sql.Rows) ([]Ticket, error) {
	defer rows.Close()
	tickets := make([]Ticket, 0, 8)
	for rows.Next() {
		var (
			t                                         Ticket
			status, priority, customMeta, slaPolicyID string
			createdNs, updatedNs, closedNs            int64
			firstResponseDueNs, resolutionDueNs       int64
			firstRespondedNs, breachedNs              int64
			escalationLevel                           int
			version                                   int64
		)
		if err := rows.Scan(
			&t.ID, &t.RoomID, &t.TenantID, &t.Subject, &t.RequesterID, &t.AssigneeID,
			&status, &priority, &customMeta, &createdNs, &updatedNs, &closedNs,
			&slaPolicyID, &firstResponseDueNs, &resolutionDueNs, &firstRespondedNs,
			&escalationLevel, &breachedNs, &version,
		); err != nil {
			return nil, err
		}
		t.Status = TicketStatus(status)
		t.Priority = TicketPriority(priority)
		if customMeta != "" && customMeta != "null" {
			if err := json.Unmarshal([]byte(customMeta), &t.CustomMeta); err != nil {
				return nil, fmt.Errorf("veritystream: decode ticket %q custom_meta: %w", t.ID, err)
			}
		}
		t.CreatedAt = timeFromUnixNano(createdNs)
		t.UpdatedAt = timeFromUnixNano(updatedNs)
		t.ClosedAt = timeFromUnixNano(closedNs)
		t.SLAPolicyID = slaPolicyID
		t.FirstResponseDueAt = timeFromUnixNano(firstResponseDueNs)
		t.ResolutionDueAt = timeFromUnixNano(resolutionDueNs)
		t.FirstRespondedAt = timeFromUnixNano(firstRespondedNs)
		t.EscalationLevel = escalationLevel
		t.BreachedAt = timeFromUnixNano(breachedNs)
		t.Version = version
		tickets = append(tickets, t)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return tickets, nil
}

func supportTicketArgs(t Ticket) ([]any, error) {
	meta := t.CustomMeta
	if meta == nil {
		meta = map[string]string{}
	}
	customMeta, err := json.Marshal(meta)
	if err != nil {
		return nil, err
	}
	return []any{
		t.ID,
		t.RoomID,
		t.TenantID,
		t.Subject,
		t.RequesterID,
		t.AssigneeID,
		string(t.Status),
		string(t.Priority),
		string(customMeta),
		unixNanoOrZero(t.CreatedAt),
		unixNanoOrZero(t.UpdatedAt),
		unixNanoOrZero(t.ClosedAt),
		t.SLAPolicyID,
		unixNanoOrZero(t.FirstResponseDueAt),
		unixNanoOrZero(t.ResolutionDueAt),
		unixNanoOrZero(t.FirstRespondedAt),
		t.EscalationLevel,
		unixNanoOrZero(t.BreachedAt),
		t.Version,
	}, nil
}

func timeFromUnixNano(ns int64) time.Time {
	if ns == 0 {
		return time.Time{}
	}
	return time.Unix(0, ns).UTC()
}

func unixNanoOrZero(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.UTC().UnixNano()
}
