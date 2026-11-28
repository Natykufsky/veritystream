package veritystream

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
)

var (
	// ErrSupportTicketNotFound is returned when a ticket ID has no stored record.
	ErrSupportTicketNotFound = errors.New("veritystream: support ticket not found")
	// ErrSupportTicketConflict is returned when creating a ticket with an existing ID.
	ErrSupportTicketConflict = errors.New("veritystream: support ticket already exists")
	// ErrInvalidSupportTicketStatus is returned for unsupported ticket statuses.
	ErrInvalidSupportTicketStatus = errors.New("veritystream: invalid support ticket status")
	// ErrInvalidSupportTicketPriority is returned for unsupported ticket priorities.
	ErrInvalidSupportTicketPriority = errors.New("veritystream: invalid support ticket priority")
	// ErrSupportTicketIDMismatch is returned when an update targets a different ticket ID.
	ErrSupportTicketIDMismatch = errors.New("veritystream: support ticket id mismatch")
	// ErrSupportTicketSubjectRequired is returned when a ticket has no subject.
	ErrSupportTicketSubjectRequired = errors.New("veritystream: support ticket subject is required")
	// ErrSupportTicketSubjectTooLong is returned when a subject exceeds MaxSupportTicketSubjectLength runes.
	ErrSupportTicketSubjectTooLong = fmt.Errorf("veritystream: support ticket subject exceeds %d characters", MaxSupportTicketSubjectLength)
	// ErrSupportTicketRequesterRequired is returned when a ticket has no requester.
	ErrSupportTicketRequesterRequired = errors.New("veritystream: support ticket requester_id is required")
	// ErrInvalidSupportTicketQuery is returned for invalid pagination or filter values.
	ErrInvalidSupportTicketQuery = errors.New("veritystream: invalid support ticket query")
	// ErrInvalidSupportTicketSLA is returned for invalid SLA state on a support ticket.
	ErrInvalidSupportTicketSLA = errors.New("veritystream: invalid support ticket SLA state")
	// ErrSupportSLANotUpdatable is returned when a store cannot persist service-owned SLA state.
	ErrSupportSLANotUpdatable = errors.New("veritystream: support ticket store does not support SLA updates")
)

// Deprecated: use the ErrSupportTicket* values. These aliases keep older integrations compiling.
var (
	ErrTicketNotFound          = ErrSupportTicketNotFound
	ErrTicketConflict          = ErrSupportTicketConflict
	ErrInvalidTicketStatus     = ErrInvalidSupportTicketStatus
	ErrInvalidTicketPriority   = ErrInvalidSupportTicketPriority
	ErrTicketIDMismatch        = ErrSupportTicketIDMismatch
	ErrTicketSubjectRequired   = ErrSupportTicketSubjectRequired
	ErrTicketSubjectTooLong    = ErrSupportTicketSubjectTooLong
	ErrTicketRequesterRequired = ErrSupportTicketRequesterRequired
	ErrInvalidTicketQuery      = ErrInvalidSupportTicketQuery
)

const (
	// MaxSupportTicketSubjectLength is the maximum ticket subject length in runes.
	MaxSupportTicketSubjectLength = 512
	// MaxSupportTicketPageSize caps SupportTicketQuery.Limit to keep listings bounded.
	MaxSupportTicketPageSize = 500
	// MaxSupportTicketSearchLength caps substring search terms.
	MaxSupportTicketSearchLength = 256
)

// Deprecated: use MaxSupportTicketSubjectLength and MaxSupportTicketPageSize.
const (
	MaxTicketSubjectLength = MaxSupportTicketSubjectLength
	MaxTicketPageSize      = MaxSupportTicketPageSize
)

// SupportTicketStatus is the lifecycle state of a support ticket.
type SupportTicketStatus string

// Deprecated: use SupportTicketStatus.
type TicketStatus = SupportTicketStatus

const (
	SupportTicketStatusOpen     SupportTicketStatus = "open"
	SupportTicketStatusPending  SupportTicketStatus = "pending"
	SupportTicketStatusResolved SupportTicketStatus = "resolved"
	SupportTicketStatusClosed   SupportTicketStatus = "closed"
)

// Deprecated: use the SupportTicketStatus* constants.
const (
	TicketStatusOpen     = SupportTicketStatusOpen
	TicketStatusPending  = SupportTicketStatusPending
	TicketStatusResolved = SupportTicketStatusResolved
	TicketStatusClosed   = SupportTicketStatusClosed
)

func (s SupportTicketStatus) valid() bool {
	switch s {
	case SupportTicketStatusOpen, SupportTicketStatusPending, SupportTicketStatusResolved, SupportTicketStatusClosed:
		return true
	default:
		return false
	}
}

// ParseSupportTicketStatus normalizes raw into a SupportTicketStatus, returning
// ErrInvalidSupportTicketStatus when unknown.
func ParseSupportTicketStatus(raw string) (SupportTicketStatus, error) {
	status := SupportTicketStatus(strings.ToLower(strings.TrimSpace(raw)))
	if !status.valid() {
		return "", fmt.Errorf("%w: %q", ErrInvalidSupportTicketStatus, raw)
	}
	return status, nil
}

// Deprecated: use ParseSupportTicketStatus.
func ParseTicketStatus(raw string) (SupportTicketStatus, error) {
	return ParseSupportTicketStatus(raw)
}

// SupportTicketPriority is the urgency of a support ticket.
type SupportTicketPriority string

// Deprecated: use SupportTicketPriority.
type TicketPriority = SupportTicketPriority

const (
	SupportTicketPriorityLow    SupportTicketPriority = "low"
	SupportTicketPriorityNormal SupportTicketPriority = "normal"
	SupportTicketPriorityHigh   SupportTicketPriority = "high"
	SupportTicketPriorityUrgent SupportTicketPriority = "urgent"
)

// Deprecated: use the SupportTicketPriority* constants.
const (
	TicketPriorityLow    = SupportTicketPriorityLow
	TicketPriorityNormal = SupportTicketPriorityNormal
	TicketPriorityHigh   = SupportTicketPriorityHigh
	TicketPriorityUrgent = SupportTicketPriorityUrgent
)

func (p SupportTicketPriority) valid() bool {
	switch p {
	case SupportTicketPriorityLow, SupportTicketPriorityNormal, SupportTicketPriorityHigh, SupportTicketPriorityUrgent:
		return true
	default:
		return false
	}
}

// ParseSupportTicketPriority normalizes raw into a SupportTicketPriority, returning
// ErrInvalidSupportTicketPriority when unknown.
func ParseSupportTicketPriority(raw string) (SupportTicketPriority, error) {
	priority := SupportTicketPriority(strings.ToLower(strings.TrimSpace(raw)))
	if !priority.valid() {
		return "", fmt.Errorf("%w: %q", ErrInvalidSupportTicketPriority, raw)
	}
	return priority, nil
}

// Deprecated: use ParseSupportTicketPriority.
func ParseTicketPriority(raw string) (SupportTicketPriority, error) {
	return ParseSupportTicketPriority(raw)
}

// SupportTicket is a support request. Chat for a ticket is carried in the room named by
// SupportTicketRoom. RoomID is always derived from ID and is never taken from caller input.
type SupportTicket struct {
	ID                 string                `json:"id"`
	RoomID             string                `json:"room_id"`
	TenantID           string                `json:"tenant_id,omitempty"`
	Subject            string                `json:"subject"`
	RequesterID        string                `json:"requester_id"`
	AssigneeID         string                `json:"assignee_id,omitempty"`
	Status             SupportTicketStatus   `json:"status"`
	Priority           SupportTicketPriority `json:"priority"`
	CustomMeta         map[string]string     `json:"custom_meta,omitempty"`
	CreatedAt          time.Time             `json:"created_at"`
	UpdatedAt          time.Time             `json:"updated_at"`
	ClosedAt           time.Time             `json:"closed_at,omitempty"`
	SLAPolicyID        string                `json:"sla_policy_id,omitempty"`
	FirstResponseDueAt time.Time             `json:"first_response_due_at,omitempty"`
	ResolutionDueAt    time.Time             `json:"resolution_due_at,omitempty"`
	FirstRespondedAt   time.Time             `json:"first_responded_at,omitempty"`
	EscalationLevel    int                   `json:"escalation_level"`
	BreachedAt         time.Time             `json:"breached_at,omitempty"`
	Version            int64                 `json:"version"`
}

// Deprecated: use SupportTicket.
type Ticket = SupportTicket

// SupportTicketQuery filters and paginates tickets when listing. Empty fields are ignored.
type SupportTicketQuery struct {
	TenantID    string                `json:"tenant_id,omitempty"`
	RequesterID string                `json:"requester_id,omitempty"`
	AssigneeID  string                `json:"assignee_id,omitempty"`
	Status      SupportTicketStatus   `json:"status,omitempty"`
	Priority    SupportTicketPriority `json:"priority,omitempty"`
	// Q matches a case-insensitive substring in ticket ID, subject, or requester ID.
	Q string `json:"q,omitempty"`
	// After returns only tickets updated strictly after the given timestamp.
	After time.Time `json:"after,omitempty"`
	// Limit caps the returned tickets (0 = no limit, max MaxSupportTicketPageSize).
	Limit int `json:"limit,omitempty"`
	// Offset skips the first N matches; requires Limit.
	Offset int `json:"offset,omitempty"`
}

// Deprecated: use SupportTicketQuery.
type TicketQuery = SupportTicketQuery

// SupportTicketStore persists support tickets independently of chat messages.
type SupportTicketStore interface {
	CreateTicket(ctx context.Context, ticket SupportTicket) (SupportTicket, error)
	GetTicket(ctx context.Context, id string) (SupportTicket, error)
	ListTickets(ctx context.Context, q SupportTicketQuery) ([]SupportTicket, error)
	UpdateTicket(ctx context.Context, ticket SupportTicket) (SupportTicket, error)
	DeleteTicket(ctx context.Context, id string) error
}

// SupportSLATicketUpdater is an optional store capability used by SLA workers to
// persist service-owned deadline and escalation fields. SupportTicketStore.UpdateTicket
// deliberately ignores those fields so callers cannot overwrite them.
type SupportSLATicketUpdater interface {
	UpdateSupportTicketSLA(ctx context.Context, ticket SupportTicket) (SupportTicket, error)
}

// Deprecated: use SupportTicketStore.
type TicketStore = SupportTicketStore

// SupportTicketRoom returns the canonical real-time room for a support ticket.
func SupportTicketRoom(ticketID string) string {
	return "ticket:" + strings.TrimSpace(ticketID)
}

// Deprecated: use SupportTicketRoom.
func TicketRoom(ticketID string) string {
	return SupportTicketRoom(ticketID)
}

// SupportTicketIDFromRoom extracts a ticket ID from a room name.
func SupportTicketIDFromRoom(room string) (string, bool) {
	const prefix = "ticket:"
	room = strings.TrimSpace(room)
	if !strings.HasPrefix(room, prefix) {
		return "", false
	}
	id := strings.TrimSpace(strings.TrimPrefix(room, prefix))
	return id, id != ""
}

// Deprecated: use SupportTicketIDFromRoom.
func TicketIDFromRoom(room string) (string, bool) {
	return SupportTicketIDFromRoom(room)
}

// SupportChatRoom returns a room for non-ticket support chat, defaulting to "chat:general".
func SupportChatRoom(scope string) string {
	scope = strings.TrimSpace(scope)
	if scope == "" {
		scope = "general"
	}
	return "chat:" + scope
}

// Deprecated: use SupportChatRoom.
func GeneralChatRoom(scope string) string {
	return SupportChatRoom(scope)
}

func cloneSupportTicket(t SupportTicket) SupportTicket {
	if t.CustomMeta != nil {
		meta := make(map[string]string, len(t.CustomMeta))
		for k, v := range t.CustomMeta {
			meta[k] = v
		}
		t.CustomMeta = meta
	}
	return t
}

func normalizeSupportTicket(t SupportTicket, existing SupportTicket, now time.Time) (SupportTicket, error) {
	t.ID = strings.TrimSpace(t.ID)
	t.TenantID = strings.TrimSpace(t.TenantID)
	t.Subject = strings.TrimSpace(t.Subject)
	t.RequesterID = strings.TrimSpace(t.RequesterID)
	t.AssigneeID = strings.TrimSpace(t.AssigneeID)

	if existing.ID != "" {
		if t.ID != existing.ID {
			return SupportTicket{}, ErrSupportTicketIDMismatch
		}
		if t.Version != 0 && t.Version != existing.Version {
			return SupportTicket{}, ErrSupportTicketConflict
		}
		// Tenant, requester, room, and creation time are immutable after creation.
		t.CreatedAt = existing.CreatedAt
		t.TenantID = existing.TenantID
		t.RequesterID = existing.RequesterID
		t.Version = existing.Version + 1
		if t.Status == "" {
			t.Status = existing.Status
		}
		if t.Priority == "" {
			t.Priority = existing.Priority
		}
		if t.Subject == "" {
			t.Subject = existing.Subject
		}
		// SLA state is owned by SupportService and workers; callers cannot overwrite it.
		t.SLAPolicyID = existing.SLAPolicyID
		t.FirstResponseDueAt = existing.FirstResponseDueAt
		t.ResolutionDueAt = existing.ResolutionDueAt
		t.FirstRespondedAt = existing.FirstRespondedAt
		t.EscalationLevel = existing.EscalationLevel
		t.BreachedAt = existing.BreachedAt
	} else {
		if t.ID == "" {
			t.ID = uuid.NewString()
		}
		if now.IsZero() {
			now = time.Now().UTC()
		}
		t.CreatedAt = now
		t.Version = 1
	}

	if err := validateID(t.ID); err != nil {
		return SupportTicket{}, err
	}
	if t.Subject == "" {
		return SupportTicket{}, ErrSupportTicketSubjectRequired
	}
	if utf8.RuneCountInString(t.Subject) > MaxSupportTicketSubjectLength {
		return SupportTicket{}, ErrSupportTicketSubjectTooLong
	}
	if t.RequesterID == "" {
		return SupportTicket{}, ErrSupportTicketRequesterRequired
	}
	for _, id := range []string{t.RequesterID, t.TenantID, t.AssigneeID, t.SLAPolicyID} {
		if id == "" {
			continue
		}
		if err := validateID(id); err != nil {
			return SupportTicket{}, err
		}
	}
	if t.EscalationLevel < 0 {
		return SupportTicket{}, fmt.Errorf("%w: escalation_level must be >= 0", ErrInvalidSupportTicketSLA)
	}
	if t.Version < 0 {
		return SupportTicket{}, fmt.Errorf("%w: version must be >= 0", ErrSupportTicketConflict)
	}
	if t.Status == "" {
		t.Status = SupportTicketStatusOpen
	}
	if !t.Status.valid() {
		return SupportTicket{}, fmt.Errorf("%w: %q", ErrInvalidSupportTicketStatus, t.Status)
	}
	if t.Priority == "" {
		t.Priority = SupportTicketPriorityNormal
	}
	if !t.Priority.valid() {
		return SupportTicket{}, fmt.Errorf("%w: %q", ErrInvalidSupportTicketPriority, t.Priority)
	}

	// RoomID is always derived so a caller cannot route ticket chat into an ungated room.
	t.RoomID = SupportTicketRoom(t.ID)

	if now.IsZero() {
		now = time.Now().UTC()
	}
	if t.Status == SupportTicketStatusClosed {
		if t.ClosedAt.IsZero() {
			t.ClosedAt = now
		}
	} else {
		t.ClosedAt = time.Time{}
	}
	t.UpdatedAt = now

	return cloneSupportTicket(t), nil
}

func normalizeSupportTicketSLAUpdate(t SupportTicket, existing SupportTicket, now time.Time) (SupportTicket, error) {
	stored, err := normalizeSupportTicket(t, existing, now)
	if err != nil {
		return SupportTicket{}, err
	}
	stored.SLAPolicyID = t.SLAPolicyID
	stored.FirstResponseDueAt = t.FirstResponseDueAt
	stored.ResolutionDueAt = t.ResolutionDueAt
	stored.FirstRespondedAt = t.FirstRespondedAt
	stored.EscalationLevel = t.EscalationLevel
	stored.BreachedAt = t.BreachedAt
	return stored, nil
}

func validateSupportTicketQuery(q SupportTicketQuery) error {
	if q.Limit < 0 || q.Limit > MaxSupportTicketPageSize {
		return fmt.Errorf("%w: limit must be between 0 and %d", ErrInvalidSupportTicketQuery, MaxSupportTicketPageSize)
	}
	if q.Offset < 0 {
		return fmt.Errorf("%w: offset must be >= 0", ErrInvalidSupportTicketQuery)
	}
	if q.Offset > 0 && q.Limit == 0 {
		return fmt.Errorf("%w: offset requires a limit", ErrInvalidSupportTicketQuery)
	}
	if q.Status != "" && !q.Status.valid() {
		return fmt.Errorf("%w: %q", ErrInvalidSupportTicketStatus, q.Status)
	}
	if q.Priority != "" && !q.Priority.valid() {
		return fmt.Errorf("%w: %q", ErrInvalidSupportTicketPriority, q.Priority)
	}
	if utf8.RuneCountInString(q.Q) > MaxSupportTicketSearchLength {
		return fmt.Errorf("%w: q exceeds %d characters", ErrInvalidSupportTicketQuery, MaxSupportTicketSearchLength)
	}
	return nil
}

func supportTicketMatches(t SupportTicket, q SupportTicketQuery) bool {
	if q.TenantID != "" && t.TenantID != q.TenantID {
		return false
	}
	if q.RequesterID != "" && t.RequesterID != q.RequesterID {
		return false
	}
	if q.AssigneeID != "" && t.AssigneeID != q.AssigneeID {
		return false
	}
	if q.Status != "" && t.Status != q.Status {
		return false
	}
	if q.Priority != "" && t.Priority != q.Priority {
		return false
	}
	if !q.After.IsZero() && !t.UpdatedAt.After(q.After) {
		return false
	}
	if q.Q != "" {
		term := strings.ToLower(strings.TrimSpace(q.Q))
		if !strings.Contains(strings.ToLower(t.ID), term) &&
			!strings.Contains(strings.ToLower(t.Subject), term) &&
			!strings.Contains(strings.ToLower(t.RequesterID), term) {
			return false
		}
	}
	return true
}

func filterSupportTickets(tickets []SupportTicket, q SupportTicketQuery) []SupportTicket {
	filtered := make([]SupportTicket, 0, len(tickets))
	for _, t := range tickets {
		if supportTicketMatches(t, q) {
			filtered = append(filtered, t)
		}
	}
	return paginateSupportTickets(filtered, q)
}

func paginateSupportTickets(filtered []SupportTicket, q SupportTicketQuery) []SupportTicket {
	sort.Slice(filtered, func(i, j int) bool {
		if filtered[i].UpdatedAt.Equal(filtered[j].UpdatedAt) {
			return filtered[i].ID > filtered[j].ID
		}
		return filtered[i].UpdatedAt.After(filtered[j].UpdatedAt)
	})
	if q.Offset > 0 {
		if q.Offset >= len(filtered) {
			return []SupportTicket{}
		}
		filtered = filtered[q.Offset:]
	}
	if q.Limit > 0 && len(filtered) > q.Limit {
		filtered = filtered[:q.Limit]
	}
	return filtered
}

// MemorySupportTicketStore is a thread-safe in-memory SupportTicketStore for embedded use and tests.
type MemorySupportTicketStore struct {
	mu      sync.RWMutex
	tickets map[string]SupportTicket
}

// Deprecated: use MemorySupportTicketStore.
type MemoryTicketStore = MemorySupportTicketStore

// NewMemorySupportTicketStore creates an empty in-memory ticket store.
func NewMemorySupportTicketStore() *MemorySupportTicketStore {
	return &MemorySupportTicketStore{tickets: make(map[string]SupportTicket)}
}

// Deprecated: use NewMemorySupportTicketStore.
func NewMemoryTicketStore() *MemorySupportTicketStore {
	return NewMemorySupportTicketStore()
}

// CreateTicket stores a new ticket, assigning an ID when absent.
func (s *MemorySupportTicketStore) CreateTicket(ctx context.Context, ticket SupportTicket) (SupportTicket, error) {
	if err := ctx.Err(); err != nil {
		return SupportTicket{}, err
	}
	stored, err := normalizeSupportTicket(ticket, SupportTicket{}, time.Now().UTC())
	if err != nil {
		return SupportTicket{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.tickets[stored.ID]; exists {
		return SupportTicket{}, fmt.Errorf("%w: %s", ErrSupportTicketConflict, stored.ID)
	}
	s.tickets[stored.ID] = cloneSupportTicket(stored)
	return cloneSupportTicket(stored), nil
}

// GetTicket returns a ticket by ID.
func (s *MemorySupportTicketStore) GetTicket(ctx context.Context, id string) (SupportTicket, error) {
	if err := ctx.Err(); err != nil {
		return SupportTicket{}, err
	}
	id = strings.TrimSpace(id)
	if err := validateID(id); err != nil {
		return SupportTicket{}, ErrSupportTicketNotFound
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	t, ok := s.tickets[id]
	if !ok {
		return SupportTicket{}, ErrSupportTicketNotFound
	}
	return cloneSupportTicket(t), nil
}

// ListTickets returns tickets matching the query, newest first.
func (s *MemorySupportTicketStore) ListTickets(ctx context.Context, q SupportTicketQuery) ([]SupportTicket, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := validateSupportTicketQuery(q); err != nil {
		return nil, err
	}
	s.mu.RLock()
	matched := make([]SupportTicket, 0, len(s.tickets))
	for _, t := range s.tickets {
		if supportTicketMatches(t, q) {
			matched = append(matched, cloneSupportTicket(t))
		}
	}
	s.mu.RUnlock()
	return paginateSupportTickets(matched, q), nil
}

// SearchSupportTickets implements SupportSearchBackend. The in-memory backend uses the
// same normalized matching as ListTickets and is intended for tests and small datasets.
func (s *MemorySupportTicketStore) SearchSupportTickets(ctx context.Context, q SupportTicketQuery) ([]SupportTicket, error) {
	return s.ListTickets(ctx, q)
}

// UpdateTicket replaces an existing ticket, preserving its creation time, identity fields,
// and service-owned SLA state that were omitted by the caller.
func (s *MemorySupportTicketStore) UpdateTicket(ctx context.Context, ticket SupportTicket) (SupportTicket, error) {
	return s.updateTicket(ctx, ticket, normalizeSupportTicket)
}

// UpdateSupportTicketSLA persists service-owned SLA fields with optimistic concurrency.
func (s *MemorySupportTicketStore) UpdateSupportTicketSLA(ctx context.Context, ticket SupportTicket) (SupportTicket, error) {
	return s.updateTicket(ctx, ticket, normalizeSupportTicketSLAUpdate)
}

func (s *MemorySupportTicketStore) updateTicket(
	ctx context.Context,
	ticket SupportTicket,
	normalize func(SupportTicket, SupportTicket, time.Time) (SupportTicket, error),
) (SupportTicket, error) {
	if err := ctx.Err(); err != nil {
		return SupportTicket{}, err
	}
	ticket.ID = strings.TrimSpace(ticket.ID)
	if err := validateID(ticket.ID); err != nil {
		return SupportTicket{}, ErrSupportTicketNotFound
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	existing, ok := s.tickets[ticket.ID]
	if !ok {
		return SupportTicket{}, ErrSupportTicketNotFound
	}
	stored, err := normalize(ticket, existing, time.Now().UTC())
	if err != nil {
		return SupportTicket{}, err
	}
	s.tickets[stored.ID] = cloneSupportTicket(stored)
	return cloneSupportTicket(stored), nil
}

// DeleteTicket removes a ticket by ID.
func (s *MemorySupportTicketStore) DeleteTicket(ctx context.Context, id string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	id = strings.TrimSpace(id)
	if err := validateID(id); err != nil {
		return ErrSupportTicketNotFound
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.tickets[id]; !ok {
		return ErrSupportTicketNotFound
	}
	delete(s.tickets, id)
	return nil
}
