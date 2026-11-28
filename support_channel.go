package veritystream

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"unicode/utf8"
)

// SupportInboundMessage is the verified, transport-neutral form of a message received
// from an external channel such as WhatsApp or a signed webhook.
type SupportInboundMessage struct {
	Channel        string
	TicketID       string
	TenantID       string
	SenderID       string
	Body           string
	IdempotencyKey string
	Metadata       map[string]string
}

// SupportChannelAdapter verifies and parses inbound messages for one channel. Verify must
// validate signatures before any payload is parsed; Parse must reject unexpected fields.
type SupportChannelAdapter interface {
	Verify(r *http.Request) ([]byte, error)
	Parse(body []byte) (SupportInboundMessage, error)
}

func validateSupportInboundMessage(message SupportInboundMessage) (SupportInboundMessage, error) {
	message.Channel = strings.ToLower(strings.TrimSpace(message.Channel))
	message.TicketID = strings.TrimSpace(message.TicketID)
	message.TenantID = strings.TrimSpace(message.TenantID)
	message.SenderID = strings.TrimSpace(message.SenderID)
	message.Body = strings.TrimSpace(message.Body)
	message.IdempotencyKey = strings.TrimSpace(message.IdempotencyKey)
	for _, id := range []string{message.TicketID, message.TenantID, message.SenderID, message.IdempotencyKey} {
		if id == "" {
			continue
		}
		if err := validateID(id); err != nil {
			return SupportInboundMessage{}, fmt.Errorf("%w: %v", ErrInvalidSupportInboundMessage, err)
		}
	}
	if message.TicketID == "" || message.SenderID == "" || message.IdempotencyKey == "" {
		return SupportInboundMessage{}, fmt.Errorf("%w: ticket_id, sender_id and idempotency_key are required", ErrInvalidSupportInboundMessage)
	}
	if message.Body == "" || utf8.RuneCountInString(message.Body) > MaxSupportChatBodyLength {
		return SupportInboundMessage{}, fmt.Errorf("%w: invalid body", ErrInvalidSupportInboundMessage)
	}
	if len(message.Metadata) > 32 {
		return SupportInboundMessage{}, fmt.Errorf("%w: metadata exceeds 32 entries", ErrInvalidSupportInboundMessage)
	}
	for key, value := range message.Metadata {
		if key == "" || len(key) > 64 || !validSupportFieldKey(key) || len(value) > 4096 {
			return SupportInboundMessage{}, fmt.Errorf("%w: invalid metadata key %q", ErrInvalidSupportInboundMessage, key)
		}
	}
	return message, nil
}

func supportInboundIdentity(message SupportInboundMessage, ticket SupportTicket) Identity {
	metadata := map[string]string{
		IdentityRoleKey:   RoleBot,
		IdentityTenantKey: ticket.TenantID,
		"channel":         message.Channel,
		"external_id":     message.SenderID,
	}
	for key, value := range message.Metadata {
		switch key {
		case "", IdentityRoleKey, IdentityTenantKey, "channel", "external_id":
			continue
		}
		metadata[key] = value
	}
	return Identity{ClientID: message.SenderID, SenderName: message.SenderID, Metadata: metadata}
}

func supportInboundContext(ctx context.Context, identity Identity) context.Context {
	return WithSupportIdentity(ctx, identity)
}

func cloneSupportChannelAdapters(adapters map[string]SupportChannelAdapter) map[string]SupportChannelAdapter {
	if len(adapters) == 0 {
		return nil
	}
	cloned := make(map[string]SupportChannelAdapter, len(adapters))
	for channel, adapter := range adapters {
		key := strings.ToLower(strings.TrimSpace(channel))
		if key == "" || adapter == nil {
			continue
		}
		cloned[key] = adapter
	}
	return cloned
}
