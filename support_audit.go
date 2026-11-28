package veritystream

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
)

// SupportAuditEvent is one auditable support mutation. Hosts forward these to
// verity-ledger (or any audit store) through a SupportAuditSink.
type SupportAuditEvent struct {
	ID       string              `json:"id"`
	TicketID string              `json:"ticket_id"`
	TenantID string              `json:"tenant_id,omitempty"`
	Action   SupportTicketAction `json:"action"`
	ActorID  string              `json:"actor_id,omitempty"`
	From     string              `json:"from,omitempty"`
	To       string              `json:"to,omitempty"`
	At       time.Time           `json:"at"`
}

// SupportAuditSink records support audit events. Implement it to bridge into
// verity-ledger; the built-in outbox is the fallback when no ledger is present.
type SupportAuditSink interface {
	RecordSupportAudit(ctx context.Context, event SupportAuditEvent) error
}

// MemorySupportAuditOutbox buffers audit events in memory until the host drains them.
// It is safe for concurrent use and drops the oldest events once capacity is reached.
type MemorySupportAuditOutbox struct {
	mu       sync.Mutex
	capacity int
	events   []SupportAuditEvent
}

// NewMemorySupportAuditOutbox creates an outbox; capacity <= 0 keeps it unbounded.
func NewMemorySupportAuditOutbox(capacity int) *MemorySupportAuditOutbox {
	return &MemorySupportAuditOutbox{capacity: capacity}
}

// RecordSupportAudit appends an event, evicting the oldest when full.
func (o *MemorySupportAuditOutbox) RecordSupportAudit(ctx context.Context, event SupportAuditEvent) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	stored, err := normalizeSupportAuditEvent(event, time.Now().UTC())
	if err != nil {
		return err
	}
	event = stored
	o.mu.Lock()
	defer o.mu.Unlock()
	o.events = append(o.events, event)
	if o.capacity > 0 && len(o.events) > o.capacity {
		o.events = o.events[len(o.events)-o.capacity:]
	}
	return nil
}

// Drain returns buffered events in order and clears the outbox.
func (o *MemorySupportAuditOutbox) Drain() []SupportAuditEvent {
	o.mu.Lock()
	defer o.mu.Unlock()
	if len(o.events) == 0 {
		return nil
	}
	drained := o.events
	o.events = nil
	return drained
}

// Events returns a copy of buffered events without clearing them.
func (o *MemorySupportAuditOutbox) Events() []SupportAuditEvent {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]SupportAuditEvent(nil), o.events...)
}

// Len returns the number of buffered events.
func (o *MemorySupportAuditOutbox) Len() int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return len(o.events)
}

// SupportServiceOption configures optional SupportService collaborators.
type SupportServiceOption func(*SupportService)

// WithSupportAuditSink records every support mutation into sink (for example a
// verity-ledger adapter). Without this option the service buffers events in an
// unbounded MemorySupportAuditOutbox, retrievable via AuditOutbox.
func WithSupportAuditSink(sink SupportAuditSink) SupportServiceOption {
	return func(s *SupportService) {
		if sink != nil {
			s.audit = sink
			s.auditOutbox = nil
		}
	}
}

func newSupportAuditEvent(actor Identity, ticket SupportTicket, action SupportTicketAction, from, to string) SupportAuditEvent {
	return SupportAuditEvent{
		ID:       uuid.NewString(),
		TicketID: ticket.ID,
		TenantID: ticket.TenantID,
		Action:   action,
		ActorID:  strings.TrimSpace(actor.ClientID),
		From:     strings.TrimSpace(from),
		To:       strings.TrimSpace(to),
		At:       time.Now().UTC(),
	}
}

func normalizeSupportAuditEvent(event SupportAuditEvent, now time.Time) (SupportAuditEvent, error) {
	event.ID = strings.TrimSpace(event.ID)
	event.TicketID = strings.TrimSpace(event.TicketID)
	event.TenantID = strings.TrimSpace(event.TenantID)
	event.ActorID = strings.TrimSpace(event.ActorID)
	event.From = strings.TrimSpace(event.From)
	event.To = strings.TrimSpace(event.To)
	if event.ID == "" {
		event.ID = uuid.NewString()
	}
	if err := validateID(event.ID); err != nil {
		return SupportAuditEvent{}, fmt.Errorf("veritystream: invalid audit event id: %w", err)
	}
	if err := validateID(event.TicketID); err != nil {
		return SupportAuditEvent{}, fmt.Errorf("veritystream: invalid audit event ticket_id: %w", err)
	}
	if event.TenantID != "" {
		if err := validateID(event.TenantID); err != nil {
			return SupportAuditEvent{}, fmt.Errorf("veritystream: invalid audit event tenant_id: %w", err)
		}
	}
	if !event.Action.valid() {
		return SupportAuditEvent{}, fmt.Errorf("veritystream: invalid audit event action %q", event.Action)
	}
	if event.At.IsZero() {
		event.At = now.UTC()
	}
	return event, nil
}
