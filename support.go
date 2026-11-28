package veritystream

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"unicode/utf8"
)

const (
	// IdentityRoleKey is the Identity.Metadata key holding the caller's support role.
	IdentityRoleKey = "role"
	// IdentityTenantKey is the Identity.Metadata key holding the caller's tenant ID.
	IdentityTenantKey = "tenant_id"
)

// Support roles resolved from Identity.Metadata[IdentityRoleKey].
const (
	RoleCustomer = "customer"
	RoleAgent    = "agent"
	RoleAdmin    = "admin"
	RoleBot      = "bot"
)

// Chat payload limits enforced for both client-originated and server-published messages.
const (
	// MaxSupportChatBodyLength is the maximum chat body length in runes.
	MaxSupportChatBodyLength = 8192
	// MaxSupportChatAttachments caps the number of attachments per chat message.
	MaxSupportChatAttachments = 16
	// MaxSupportChatAttachmentLength caps a single attachment reference in runes.
	MaxSupportChatAttachmentLength = 2048
)

var (
	// ErrInvalidSupportChatMessage is returned for malformed support chat payloads.
	ErrInvalidSupportChatMessage = errors.New("veritystream: invalid support chat message")
	// ErrClientInternalVisibility is returned when a client attempts to publish an agent-only note.
	ErrClientInternalVisibility = errors.New("veritystream: clients may not publish internal-visibility chat messages")
	// ErrSupportAccessDenied is returned when a support policy rejects an operation.
	ErrSupportAccessDenied = errors.New("veritystream: support access denied")
	// ErrSupportHubUnavailable is returned when a support operation needs a Hub but none is configured.
	ErrSupportHubUnavailable = errors.New("veritystream: support service has no hub for chat delivery")
	// ErrSupportWebhookVerificationFailed is returned when a channel webhook fails signature verification.
	ErrSupportWebhookVerificationFailed = errors.New("veritystream: channel webhook verification failed")
	// ErrInvalidSupportInboundMessage is returned when a verified channel payload is invalid.
	ErrInvalidSupportInboundMessage = errors.New("veritystream: invalid support inbound message")
)

// SupportAction is the operation a caller wants to perform on a ticket.
type SupportAction string

const (
	// SupportActionJoin lets a caller subscribe to the ticket room.
	SupportActionJoin SupportAction = "join"
	// SupportActionRead lets a caller read ticket content.
	SupportActionRead SupportAction = "read"
	// SupportActionReply lets a caller post chat on the ticket.
	SupportActionReply SupportAction = "reply"
	// SupportActionManage lets a caller update, assign, and close the ticket.
	SupportActionManage SupportAction = "manage"
)

// SupportPolicy decides whether an identity may perform an action on a support ticket.
type SupportPolicy func(ident Identity, ticket SupportTicket, action SupportAction) bool

// IdentityRole returns the caller's normalized support role, defaulting to customer.
func IdentityRole(ident Identity) string {
	role := strings.ToLower(strings.TrimSpace(ident.Metadata[IdentityRoleKey]))
	if role == "" {
		return RoleCustomer
	}
	return role
}

// IdentityTenant returns the caller's tenant ID from Identity.Metadata.
func IdentityTenant(ident Identity) string {
	return strings.TrimSpace(ident.Metadata[IdentityTenantKey])
}

// DefaultSupportPolicy enforces tenant isolation and basic customer/agent/admin/bot rules.
// Missing role metadata is treated as customer. Tenants are compared whenever the ticket is
// scoped; admins are the only role allowed to cross tenants. An identity without tenant
// metadata is denied access to tenant-scoped tickets.
func DefaultSupportPolicy(ident Identity, ticket SupportTicket, action SupportAction) bool {
	if ident.ClientID == "" {
		return false
	}
	role := IdentityRole(ident)
	if ticket.TenantID != "" && role != RoleAdmin && IdentityTenant(ident) != ticket.TenantID {
		return false
	}

	switch role {
	case RoleAdmin, RoleAgent:
		return true
	case RoleBot:
		return action == SupportActionReply || action == SupportActionJoin
	default:
		if ticket.RequesterID != "" && ticket.RequesterID != ident.ClientID {
			return false
		}
		switch action {
		case SupportActionJoin, SupportActionRead, SupportActionReply:
			return true
		default:
			return false
		}
	}
}

// AuthorizeSupportTicket applies a support policy, falling back to DefaultSupportPolicy.
func AuthorizeSupportTicket(ident Identity, ticket SupportTicket, action SupportAction, policy SupportPolicy) bool {
	if policy == nil {
		policy = DefaultSupportPolicy
	}
	return policy(ident, ticket, action)
}

// Deprecated: use AuthorizeSupportTicket.
func AuthorizeTicket(ident Identity, ticket SupportTicket, action SupportAction, policy SupportPolicy) bool {
	return AuthorizeSupportTicket(ident, ticket, action, policy)
}

// SupportTicketAuthorizer wraps a base AuthorizerFunc with ticket-room policy checks.
// Non-ticket rooms pass through unchanged. Ticket lookup errors are reported as denial.
// The optional action defaults to SupportActionJoin (enough for customers and bots to
// connect); pass SupportActionRead to also require read access at connect time.
func SupportTicketAuthorizer(base AuthorizerFunc, store SupportTicketStore, policy SupportPolicy, action ...SupportAction) AuthorizerFunc {
	required := SupportActionJoin
	if len(action) > 0 && action[0] != "" {
		required = action[0]
	}
	return func(r *http.Request, targetRoom string) (Identity, bool, error) {
		authorize := base
		if authorize == nil {
			authorize = DefaultAuthorizer
		}
		ident, allowed, err := authorize(r, targetRoom)
		if err != nil || !allowed {
			return Identity{}, false, err
		}
		room := strings.TrimSpace(targetRoom)
		if room == "" {
			room = strings.TrimSpace(ident.RoomID)
		}
		ticketID, ok := SupportTicketIDFromRoom(room)
		if !ok {
			return ident, true, nil
		}
		if store == nil {
			return Identity{}, false, nil
		}
		ticket, err := store.GetTicket(r.Context(), ticketID)
		if err != nil {
			return Identity{}, false, nil
		}
		if !AuthorizeSupportTicket(ident, ticket, required, policy) {
			return Identity{}, false, nil
		}
		return ident, true, nil
	}
}

// Deprecated: use SupportTicketAuthorizer.
func TicketAuthorizer(base AuthorizerFunc, store SupportTicketStore, policy SupportPolicy, action ...SupportAction) AuthorizerFunc {
	return SupportTicketAuthorizer(base, store, policy, action...)
}

// SupportTicketRoomContext resolves the ticket for a room using the supplied store.
func SupportTicketRoomContext(ctx context.Context, store SupportTicketStore, room string) (SupportTicket, error) {
	if store == nil {
		return SupportTicket{}, ErrSupportTicketNotFound
	}
	ticketID, ok := SupportTicketIDFromRoom(room)
	if !ok {
		return SupportTicket{}, ErrSupportTicketNotFound
	}
	return store.GetTicket(ctx, ticketID)
}

// Deprecated: use SupportTicketRoomContext.
func TicketRoomContext(ctx context.Context, store SupportTicketStore, room string) (SupportTicket, error) {
	return SupportTicketRoomContext(ctx, store, room)
}

// validateSupportChatMessage normalizes and validates a support chat payload against its room.
func validateSupportChatMessage(roomID string, payload *ChatMessagePayload) error {
	roomID = strings.TrimSpace(roomID)
	if roomID == "" {
		return fmt.Errorf("%w: room is required", ErrInvalidSupportChatMessage)
	}
	payload.Body = strings.TrimSpace(payload.Body)
	if payload.Body == "" {
		return fmt.Errorf("%w: body is required", ErrInvalidSupportChatMessage)
	}
	if utf8.RuneCountInString(payload.Body) > MaxSupportChatBodyLength {
		return fmt.Errorf("%w: body exceeds %d characters", ErrInvalidSupportChatMessage, MaxSupportChatBodyLength)
	}
	if len(payload.Attachments) > MaxSupportChatAttachments {
		return fmt.Errorf("%w: at most %d attachments are allowed", ErrInvalidSupportChatMessage, MaxSupportChatAttachments)
	}
	for i, ref := range payload.Attachments {
		ref = strings.TrimSpace(ref)
		if ref == "" || utf8.RuneCountInString(ref) > MaxSupportChatAttachmentLength {
			return fmt.Errorf("%w: attachment %d is invalid", ErrInvalidSupportChatMessage, i)
		}
		payload.Attachments[i] = ref
	}
	if payload.Visibility == "" {
		payload.Visibility = ChatVisibilityPublic
	}
	if payload.Visibility != ChatVisibilityPublic && payload.Visibility != ChatVisibilityInternal {
		return fmt.Errorf("%w: invalid visibility %q", ErrInvalidSupportChatMessage, payload.Visibility)
	}

	ticketID := strings.TrimSpace(payload.TicketID)
	if roomTicketID, ok := SupportTicketIDFromRoom(roomID); ok {
		if ticketID != "" && ticketID != roomTicketID {
			return fmt.Errorf("%w: ticket_id %q does not match room %q", ErrInvalidSupportChatMessage, ticketID, roomID)
		}
		payload.TicketID = roomTicketID
	} else if ticketID != "" {
		return fmt.Errorf("%w: ticket_id is not allowed in general chat room %q", ErrInvalidSupportChatMessage, roomID)
	}
	return nil
}

// DefaultClientPayloadValidator validates and normalizes client-originated payloads before
// broadcast. It rejects malformed chat messages and agent-only notes; internal notes must be
// published server-side via Hub.PublishChatMessage. Chat payloads are returned normalized
// (trimmed body, default visibility, ticket_id derived from the room).
func DefaultClientPayloadValidator(msgType MessageType, payload json.RawMessage, roomID string) (json.RawMessage, error) {
	if msgType != MsgChatMessage {
		return payload, nil
	}
	if len(payload) == 0 {
		return nil, fmt.Errorf("%w: payload is required", ErrInvalidSupportChatMessage)
	}
	var chat ChatMessagePayload
	if err := json.Unmarshal(payload, &chat); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidSupportChatMessage, err)
	}
	if chat.Visibility == ChatVisibilityInternal {
		return nil, ErrClientInternalVisibility
	}
	if err := validateSupportChatMessage(roomID, &chat); err != nil {
		return nil, err
	}
	normalized, err := json.Marshal(chat)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidSupportChatMessage, err)
	}
	return normalized, nil
}

// PublishChatMessage publishes a typed support chat message to a room.
func (h *Hub) PublishChatMessage(roomID, senderID, senderName string, payload ChatMessagePayload) error {
	if h == nil {
		return ErrHubClosed
	}
	if err := validateSupportChatMessage(roomID, &payload); err != nil {
		return err
	}
	encoded, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	h.Publish(Message{
		RoomID:     strings.TrimSpace(roomID),
		SenderID:   senderID,
		SenderName: senderName,
		Type:       MsgChatMessage,
		Payload:    encoded,
	})
	return nil
}

// PublishSupportTicketEvent publishes a lifecycle event to its ticket room.
func (h *Hub) PublishSupportTicketEvent(senderID string, payload SupportTicketEventPayload) error {
	if h == nil {
		return ErrHubClosed
	}
	if err := validateSupportTicketEventPayload(&payload); err != nil {
		return err
	}
	encoded, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	h.Publish(Message{
		RoomID:   SupportTicketRoom(payload.TicketID),
		SenderID: senderID,
		Type:     MsgTicketEvent,
		Payload:  encoded,
	})
	return nil
}

// Deprecated: use PublishSupportTicketEvent.
func (h *Hub) PublishTicketEvent(senderID string, payload SupportTicketEventPayload) error {
	return h.PublishSupportTicketEvent(senderID, payload)
}

func validateSupportTicketEventPayload(payload *SupportTicketEventPayload) error {
	payload.TicketID = strings.TrimSpace(payload.TicketID)
	if payload.TicketID == "" {
		return errors.New("veritystream: support ticket event ticket_id is required")
	}
	if err := validateID(payload.TicketID); err != nil {
		return fmt.Errorf("veritystream: support ticket event ticket_id: %w", err)
	}
	if payload.Action == "" {
		return errors.New("veritystream: support ticket event action is required")
	}
	if !payload.Action.valid() {
		return fmt.Errorf("veritystream: invalid support ticket event action %q", payload.Action)
	}
	payload.From = strings.TrimSpace(payload.From)
	payload.To = strings.TrimSpace(payload.To)
	payload.ActorID = strings.TrimSpace(payload.ActorID)
	// Assigned events carry assignee IDs in From/To; every other event carries statuses.
	if payload.Action == SupportTicketActionAssigned {
		return nil
	}
	if payload.From != "" {
		if _, err := ParseSupportTicketStatus(payload.From); err != nil {
			return err
		}
	}
	if payload.To != "" {
		if _, err := ParseSupportTicketStatus(payload.To); err != nil {
			return err
		}
	}
	return nil
}
