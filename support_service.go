package veritystream

import (
	"context"
	"errors"
	"fmt"
	"strings"
)

// ErrInvalidSupportTicketTransition is returned when a status change is not allowed.
var ErrInvalidSupportTicketTransition = errors.New("veritystream: invalid support ticket status transition")

type supportContextKey uint8

const supportExpectedVersionKey supportContextKey = iota

type supportExpectedVersion struct {
	version int64
	set     bool
}

// WithSupportExpectedVersion binds an optimistic-concurrency version to a request context.
// SupportService mutations reject stale versions with ErrSupportTicketConflict.
func WithSupportExpectedVersion(ctx context.Context, version int64) context.Context {
	return context.WithValue(ctx, supportExpectedVersionKey, supportExpectedVersion{version: version, set: true})
}

func requireSupportVersion(ctx context.Context, ticket SupportTicket) error {
	expected, ok := ctx.Value(supportExpectedVersionKey).(supportExpectedVersion)
	if !ok || !expected.set {
		return nil
	}
	if expected.version != ticket.Version {
		return ErrSupportTicketConflict
	}
	return nil
}

// SupportSearchBackend provides full-text or externally indexed ticket search. Implementations
// must honor every filter in SupportTicketQuery, including tenant_id and requester_id, and must
// never widen visibility granted to the caller by SupportService.
type SupportSearchBackend interface {
	SearchSupportTickets(ctx context.Context, q SupportTicketQuery) ([]SupportTicket, error)
}

// SupportService coordinates a SupportTicketStore with a Hub so ticket lifecycle changes are
// persisted first and then broadcast to the ticket room. Hosts that need the guarantee
// "every ticket mutation emits an event" should use this instead of calling the store
// and hub separately.
type SupportService struct {
	store              SupportTicketStore
	search             SupportSearchBackend
	hub                *Hub
	policy             SupportPolicy
	clock              SupportClock
	audit              SupportAuditSink
	auditOutbox        *MemorySupportAuditOutbox
	notificationOutbox SupportOutboxStore
	slaPolicies        SupportSLAPolicyStore
	metrics            *SupportMetrics
}

// WithSupportClock injects a clock for deterministic SLA calculations.
func WithSupportClock(clock SupportClock) SupportServiceOption {
	return func(s *SupportService) {
		if clock != nil {
			s.clock = clock
		}
	}
}

// WithSupportOutbox enables durable notification enqueue helpers.
func WithSupportOutbox(store SupportOutboxStore) SupportServiceOption {
	return func(s *SupportService) { s.notificationOutbox = store }
}

// WithSupportSLAPolicies enables automatic SLA deadline calculation on ticket creation.
func WithSupportSLAPolicies(store SupportSLAPolicyStore) SupportServiceOption {
	return func(s *SupportService) { s.slaPolicies = store }
}

// WithSupportSearchBackend enables a host-supplied full-text search backend for q queries.
func WithSupportSearchBackend(backend SupportSearchBackend) SupportServiceOption {
	return func(s *SupportService) { s.search = backend }
}

// WithSupportMetrics enables opt-in support counters.
func WithSupportMetrics(metrics *SupportMetrics) SupportServiceOption {
	return func(s *SupportService) { s.metrics = metrics }
}

// NewSupportService creates a support service. Hub may be nil for persistence-only use,
// in which case no lifecycle events are broadcast.
func NewSupportService(store SupportTicketStore, hub *Hub, policy SupportPolicy, opts ...SupportServiceOption) (*SupportService, error) {
	if store == nil {
		return nil, errors.New("veritystream: support service requires a SupportTicketStore")
	}
	if policy == nil {
		policy = DefaultSupportPolicy
	}
	service := &SupportService{
		store:       store,
		hub:         hub,
		policy:      policy,
		clock:       SupportSystemClock{},
		auditOutbox: NewMemorySupportAuditOutbox(0),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(service)
		}
	}
	service.clock = supportClockOrDefault(service.clock)
	return service, nil
}

// Store returns the underlying ticket store.
func (s *SupportService) Store() SupportTicketStore { return s.store }

// SearchBackend returns the configured full-text search backend, when present.
func (s *SupportService) SearchBackend() SupportSearchBackend { return s.search }

// Hub returns the real-time hub, when configured.
func (s *SupportService) Hub() *Hub { return s.hub }

// Policy returns the active support policy.
func (s *SupportService) Policy() SupportPolicy { return s.policy }

// Clock returns the configured clock.
func (s *SupportService) Clock() SupportClock { return s.clock }

// AuditSink returns the configured audit sink, when present.
func (s *SupportService) AuditSink() SupportAuditSink { return s.audit }

// AuditOutbox returns the in-memory audit fallback, when present.
func (s *SupportService) AuditOutbox() *MemorySupportAuditOutbox { return s.auditOutbox }

// Outbox returns the configured notification outbox, when present.
func (s *SupportService) Outbox() SupportOutboxStore { return s.notificationOutbox }

// SLAPolicies returns the configured SLA policy store, when present.
func (s *SupportService) SLAPolicies() SupportSLAPolicyStore { return s.slaPolicies }

// Metrics returns the configured metrics collector, when present.
func (s *SupportService) Metrics() *SupportMetrics { return s.metrics }

// List returns tickets visible to the actor. Customers are restricted to their own tickets
// and agents to their tenant; admins see everything.
func (s *SupportService) List(ctx context.Context, actor Identity, q SupportTicketQuery) ([]SupportTicket, error) {
	if strings.TrimSpace(actor.ClientID) == "" {
		return nil, ErrSupportAccessDenied
	}
	role := IdentityRole(actor)
	tenant := IdentityTenant(actor)
	switch role {
	case RoleAdmin:
	case RoleAgent:
		if tenant == "" {
			return nil, ErrSupportAccessDenied
		}
		q.TenantID = tenant
	default:
		q.TenantID = tenant
		q.RequesterID = actor.ClientID
	}
	if strings.TrimSpace(q.Q) != "" && s.search != nil {
		tickets, err := s.search.SearchSupportTickets(ctx, q)
		if err != nil {
			return nil, fmt.Errorf("search support tickets: %w", err)
		}
		filtered := make([]SupportTicket, 0, len(tickets))
		for _, ticket := range tickets {
			if AuthorizeSupportTicket(actor, ticket, SupportActionRead, s.policy) {
				filtered = append(filtered, ticket)
			}
		}
		return filtered, nil
	}
	return s.store.ListTickets(ctx, q)
}

// Get returns a single ticket the actor may read.
func (s *SupportService) Get(ctx context.Context, actor Identity, ticketID string) (SupportTicket, error) {
	ticket, err := s.store.GetTicket(ctx, ticketID)
	if err != nil {
		return SupportTicket{}, err
	}
	if !AuthorizeSupportTicket(actor, ticket, SupportActionRead, s.policy) {
		return SupportTicket{}, ErrSupportAccessDenied
	}
	return ticket, nil
}

// Create persists a ticket owned by the actor (or by an explicit requester for agents/admins)
// and broadcasts a created event.
func (s *SupportService) Create(ctx context.Context, actor Identity, ticket SupportTicket) (SupportTicket, error) {
	if strings.TrimSpace(actor.ClientID) == "" {
		return SupportTicket{}, ErrSupportAccessDenied
	}
	role := IdentityRole(actor)
	tenant := IdentityTenant(actor)
	if role == RoleAgent && tenant == "" {
		return SupportTicket{}, ErrSupportAccessDenied
	}
	ticket.RequesterID = strings.TrimSpace(ticket.RequesterID)
	if ticket.RequesterID == "" {
		ticket.RequesterID = actor.ClientID
	}
	if ticket.Priority == "" {
		ticket.Priority = SupportTicketPriorityNormal
	}
	if role != RoleAgent && role != RoleAdmin {
		if ticket.RequesterID != actor.ClientID {
			return SupportTicket{}, ErrSupportAccessDenied
		}
		if tenant != "" && ticket.TenantID != "" && ticket.TenantID != tenant {
			return SupportTicket{}, ErrSupportAccessDenied
		}
		if ticket.TenantID == "" {
			ticket.TenantID = tenant
		}
	} else if ticket.TenantID == "" {
		ticket.TenantID = tenant
	} else if role != RoleAdmin && tenant != "" && ticket.TenantID != tenant {
		return SupportTicket{}, ErrSupportAccessDenied
	}

	ticket, err := s.applySupportSLA(ctx, ticket)
	if err != nil {
		return SupportTicket{}, err
	}
	created, err := s.store.CreateTicket(ctx, ticket)
	if err != nil {
		return SupportTicket{}, err
	}
	s.metrics.recordTicketCreated()
	if err := s.recordAudit(ctx, actor, created, SupportTicketActionCreated, "", string(created.Status)); err != nil {
		return SupportTicket{}, err
	}
	s.publish(actor, created, SupportTicketActionCreated, "", string(created.Status))
	return created, nil
}

// Update replaces a ticket under manage policy, keeping the tenant immutable, and broadcasts
// either an updated or a status_changed event.
func (s *SupportService) Update(ctx context.Context, actor Identity, ticket SupportTicket) (SupportTicket, error) {
	current, err := s.store.GetTicket(ctx, ticket.ID)
	if err != nil {
		return SupportTicket{}, err
	}
	if !AuthorizeSupportTicket(actor, current, SupportActionManage, s.policy) {
		return SupportTicket{}, ErrSupportAccessDenied
	}
	if err := requireSupportVersion(ctx, current); err != nil {
		return SupportTicket{}, err
	}
	ticket.TenantID = current.TenantID
	updated, err := s.store.UpdateTicket(ctx, ticket)
	if err != nil {
		return SupportTicket{}, err
	}
	s.metrics.recordTicketUpdated()
	if err := s.recordAudit(ctx, actor, updated, SupportTicketActionUpdated, "", ""); err != nil {
		return SupportTicket{}, err
	}
	s.publishStatusOrUpdate(actor, current, updated)
	return updated, nil
}

// SetStatus transitions a ticket under manage policy and broadcasts the matching event.
func (s *SupportService) SetStatus(ctx context.Context, actor Identity, ticketID string, status SupportTicketStatus) (SupportTicket, error) {
	if !status.valid() {
		return SupportTicket{}, fmt.Errorf("%w: %q", ErrInvalidSupportTicketStatus, status)
	}
	current, err := s.store.GetTicket(ctx, ticketID)
	if err != nil {
		return SupportTicket{}, err
	}
	if !AuthorizeSupportTicket(actor, current, SupportActionManage, s.policy) {
		return SupportTicket{}, ErrSupportAccessDenied
	}
	if !validSupportTicketTransition(current.Status, status) {
		return SupportTicket{}, fmt.Errorf("%w: %s -> %s", ErrInvalidSupportTicketTransition, current.Status, status)
	}
	if err := requireSupportVersion(ctx, current); err != nil {
		return SupportTicket{}, err
	}
	previous := current
	current.Status = status
	updated, err := s.store.UpdateTicket(ctx, current)
	if err != nil {
		return SupportTicket{}, err
	}
	s.metrics.recordTicketUpdated()
	if updated.Status == SupportTicketStatusClosed {
		s.metrics.recordTicketClosed()
	}
	action := SupportTicketActionStatusChanged
	if updated.Status == SupportTicketStatusClosed {
		action = SupportTicketActionClosed
	} else if previous.Status == SupportTicketStatusClosed {
		action = SupportTicketActionReopened
	}
	if err := s.recordAudit(ctx, actor, updated, action, string(previous.Status), string(updated.Status)); err != nil {
		return SupportTicket{}, err
	}
	s.publishStatusOrUpdate(actor, previous, updated)
	return updated, nil
}

func validSupportTicketTransition(from, to SupportTicketStatus) bool {
	if from == to {
		return false
	}
	switch from {
	case SupportTicketStatusOpen:
		return to == SupportTicketStatusPending || to == SupportTicketStatusResolved || to == SupportTicketStatusClosed
	case SupportTicketStatusPending:
		return to == SupportTicketStatusOpen || to == SupportTicketStatusResolved || to == SupportTicketStatusClosed
	case SupportTicketStatusResolved:
		return to == SupportTicketStatusClosed || to == SupportTicketStatusOpen
	case SupportTicketStatusClosed:
		return to == SupportTicketStatusOpen
	default:
		return false
	}
}

// Assign sets the assignee under manage policy and broadcasts an assigned event.
func (s *SupportService) Assign(ctx context.Context, actor Identity, ticketID, assigneeID string) (SupportTicket, error) {
	current, err := s.store.GetTicket(ctx, ticketID)
	if err != nil {
		return SupportTicket{}, err
	}
	if !AuthorizeSupportTicket(actor, current, SupportActionManage, s.policy) {
		return SupportTicket{}, ErrSupportAccessDenied
	}
	assigneeID = strings.TrimSpace(assigneeID)
	if assigneeID != "" {
		if err := validateID(assigneeID); err != nil {
			return SupportTicket{}, err
		}
	}
	if err := requireSupportVersion(ctx, current); err != nil {
		return SupportTicket{}, err
	}
	previous := current.AssigneeID
	current.AssigneeID = assigneeID
	updated, err := s.store.UpdateTicket(ctx, current)
	if err != nil {
		return SupportTicket{}, err
	}
	s.metrics.recordTicketUpdated()
	if err := s.recordAudit(ctx, actor, updated, SupportTicketActionAssigned, previous, updated.AssigneeID); err != nil {
		return SupportTicket{}, err
	}
	s.publish(actor, updated, SupportTicketActionAssigned, previous, updated.AssigneeID)
	return updated, nil
}

// Reply posts a chat message on a ticket under reply policy. Customers may only post public
// messages; agents and admins may also post internal notes.
func (s *SupportService) Reply(ctx context.Context, actor Identity, ticketID, body string, visibility ChatVisibility) error {
	ticket, err := s.store.GetTicket(ctx, ticketID)
	if err != nil {
		return err
	}
	if !AuthorizeSupportTicket(actor, ticket, SupportActionReply, s.policy) {
		return ErrSupportAccessDenied
	}
	if err := requireSupportVersion(ctx, ticket); err != nil {
		return err
	}
	if visibility == "" {
		visibility = ChatVisibilityPublic
	}
	if visibility == ChatVisibilityInternal && IdentityRole(actor) == RoleCustomer {
		return ErrSupportAccessDenied
	}
	if s.hub == nil {
		return ErrSupportHubUnavailable
	}
	if visibility == ChatVisibilityPublic && ticket.FirstRespondedAt.IsZero() {
		ticket.FirstRespondedAt = s.clock.Now().UTC()
		if _, err := s.updateTicketSLA(ctx, ticket); err != nil {
			return err
		}
	}
	if err := s.hub.PublishChatMessage(ticket.RoomID, actor.ClientID, actor.SenderName, ChatMessagePayload{
		TicketID:   ticket.ID,
		Body:       body,
		Visibility: visibility,
	}); err != nil {
		return err
	}
	s.metrics.recordReply()
	return s.recordAudit(ctx, actor, ticket, SupportTicketActionReplied, string(visibility), "")
}

// Delete removes a ticket under manage policy and broadcasts a deleted event.
func (s *SupportService) Delete(ctx context.Context, actor Identity, ticketID string) error {
	current, err := s.store.GetTicket(ctx, ticketID)
	if err != nil {
		return err
	}
	if !AuthorizeSupportTicket(actor, current, SupportActionManage, s.policy) {
		return ErrSupportAccessDenied
	}
	if err := requireSupportVersion(ctx, current); err != nil {
		return err
	}
	if err := s.store.DeleteTicket(ctx, ticketID); err != nil {
		return err
	}
	if err := s.recordAudit(ctx, actor, current, SupportTicketActionDeleted, string(current.Status), ""); err != nil {
		return err
	}
	s.publish(actor, current, SupportTicketActionDeleted, string(current.Status), "")
	return nil
}

func (s *SupportService) updateTicketSLA(ctx context.Context, ticket SupportTicket) (SupportTicket, error) {
	updater, ok := s.store.(SupportSLATicketUpdater)
	if !ok {
		return SupportTicket{}, ErrSupportSLANotUpdatable
	}
	return updater.UpdateSupportTicketSLA(ctx, ticket)
}

// EnqueueNotification writes a notification request to the configured outbox.
func (s *SupportService) EnqueueNotification(ctx context.Context, message SupportOutboxMessage) (SupportOutboxMessage, error) {
	if s.notificationOutbox == nil {
		return SupportOutboxMessage{}, errors.New("veritystream: support service has no notification outbox")
	}
	return s.notificationOutbox.EnqueueSupportOutbox(ctx, message)
}

// EscalateForSLA records an idempotent SLA breach at the requested level and notifies
// the escalation targets configured for the ticket's tenant and priority. Repeated calls
// for the same or a lower level are no-ops, so workers can retry safely.
func (s *SupportService) EscalateForSLA(ctx context.Context, ticketID string, level int, reason string) (SupportTicket, error) {
	if level < 1 || level > 2 {
		return SupportTicket{}, fmt.Errorf("%w: escalation level must be 1 or 2", ErrInvalidSupportTicketSLA)
	}
	current, err := s.store.GetTicket(ctx, ticketID)
	if err != nil {
		return SupportTicket{}, err
	}
	if current.Status == SupportTicketStatusClosed || current.EscalationLevel >= level {
		return current, nil
	}
	firstBreach := current.BreachedAt.IsZero()
	previousLevel := current.EscalationLevel
	current.EscalationLevel = level
	if firstBreach {
		current.BreachedAt = s.clock.Now().UTC()
	}
	updated, err := s.updateTicketSLA(ctx, current)
	if err != nil {
		return SupportTicket{}, err
	}
	if firstBreach {
		s.metrics.recordSLABreach()
	}
	s.metrics.recordEscalation()

	action := SupportTicketActionEscalated
	if level == 1 {
		action = SupportTicketActionSLABreached
	}
	actor := Identity{ClientID: "veritystream-sla", SenderName: "veritystream-sla"}
	if err := s.recordAudit(ctx, actor, updated, action, fmt.Sprint(previousLevel), fmt.Sprint(level)); err != nil {
		return updated, err
	}
	s.publish(actor, updated, action, fmt.Sprint(previousLevel), fmt.Sprint(level))

	if err := s.notifySLATargets(ctx, updated, level, reason); err != nil {
		return updated, err
	}
	return updated, nil
}

func (s *SupportService) notifySLATargets(ctx context.Context, ticket SupportTicket, level int, reason string) error {
	if s.notificationOutbox == nil || s.slaPolicies == nil {
		return nil
	}
	policy, err := s.slaPolicies.GetSupportSLAPolicy(ctx, ticket.TenantID, ticket.Priority)
	if err != nil {
		if errors.Is(err, ErrSupportSLAPolicyNotFound) {
			return nil
		}
		return err
	}
	if len(policy.EscalationTargetIDs) == 0 {
		return nil
	}
	payload := map[string]string{
		"ticket_id":        ticket.ID,
		"subject":          ticket.Subject,
		"status":           string(ticket.Status),
		"priority":         string(ticket.Priority),
		"escalation_level": fmt.Sprint(level),
		"reason":           strings.TrimSpace(reason),
	}
	var errs []error
	for _, target := range policy.EscalationTargetIDs {
		_, err := s.notificationOutbox.EnqueueSupportOutbox(ctx, SupportOutboxMessage{
			TicketID:       ticket.ID,
			TenantID:       ticket.TenantID,
			Channel:        "inapp",
			Recipient:      target,
			Template:       "sla_escalated",
			IdempotencyKey: supportStableKey("sla", ticket.ID, fmt.Sprint(level), target),
			Payload:        payload,
		})
		if err != nil && !errors.Is(err, ErrSupportOutboxConflict) {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (s *SupportService) applySupportSLA(ctx context.Context, ticket SupportTicket) (SupportTicket, error) {
	if s.slaPolicies == nil || !ticket.FirstResponseDueAt.IsZero() || !ticket.ResolutionDueAt.IsZero() {
		return ticket, nil
	}
	policy, err := s.slaPolicies.GetSupportSLAPolicy(ctx, ticket.TenantID, ticket.Priority)
	if errors.Is(err, ErrSupportSLAPolicyNotFound) {
		return ticket, nil
	}
	if err != nil {
		return SupportTicket{}, err
	}
	now := s.clock.Now().UTC()
	key := strings.TrimPrefix(ticket.TenantID+"-"+string(ticket.Priority), "-")
	if err := validateID(key); err == nil {
		ticket.SLAPolicyID = key
	}
	ticket.FirstResponseDueAt = now.Add(policy.FirstResponseDue)
	ticket.ResolutionDueAt = now.Add(policy.ResolutionDue)
	return ticket, nil
}

func (s *SupportService) recordAudit(ctx context.Context, actor Identity, ticket SupportTicket, action SupportTicketAction, from, to string) error {
	event := newSupportAuditEvent(actor, ticket, action, from, to)
	event.At = s.clock.Now().UTC()
	if s.audit != nil {
		return s.audit.RecordSupportAudit(ctx, event)
	}
	if s.auditOutbox == nil {
		return nil
	}
	return s.auditOutbox.RecordSupportAudit(ctx, event)
}

func (s *SupportService) publishStatusOrUpdate(actor Identity, previous, updated Ticket) {
	switch {
	case updated.Status != previous.Status:
		action := SupportTicketActionStatusChanged
		if updated.Status == SupportTicketStatusClosed {
			action = SupportTicketActionClosed
		} else if previous.Status == SupportTicketStatusClosed {
			action = SupportTicketActionReopened
		}
		s.publish(actor, updated, action, string(previous.Status), string(updated.Status))
	case updated.AssigneeID != previous.AssigneeID:
		s.publish(actor, updated, SupportTicketActionAssigned, previous.AssigneeID, updated.AssigneeID)
	default:
		s.publish(actor, updated, SupportTicketActionUpdated, "", "")
	}
}

// publish broadcasts a lifecycle event best-effort: the store mutation has already committed,
// so a broadcast failure must not turn a successful write into an error for the host.
func (s *SupportService) publish(actor Identity, ticket Ticket, action TicketEventAction, from, to string) {
	if s.hub == nil {
		return
	}
	_ = s.hub.PublishSupportTicketEvent(actor.ClientID, SupportTicketEventPayload{
		TicketID: ticket.ID,
		Action:   action,
		From:     from,
		To:       to,
		ActorID:  actor.ClientID,
	})
}
