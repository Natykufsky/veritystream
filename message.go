package veritystream

import (
	"encoding/json"
	"time"
)

// MessageType distinguishes normal chat messages, token streams (AI / logs), presence, and file notifications.
type MessageType string

const (
	// MsgText represents a standard text message.
	MsgText MessageType = "text"
	// MsgStreamToken represents an incremental token for LLM answers or deployment stdout/stderr lines.
	MsgStreamToken MessageType = "stream_token"
	// MsgStreamEnd marks the completion of a stream sequence.
	MsgStreamEnd MessageType = "stream_end"
	// MsgFileShare notifies participants of an uploaded or available file.
	MsgFileShare MessageType = "file_share"
	// MsgPresence indicates user join/leave/status events.
	MsgPresence MessageType = "presence"
	// MsgTyping represents active typing indicators.
	MsgTyping MessageType = "typing"
	// MsgSystem represents internal room/system notices.
	MsgSystem MessageType = "system"
	// MsgChatMessage represents a support chat message, optionally scoped to a ticket.
	MsgChatMessage MessageType = "chat_message"
	// MsgTicketEvent represents a ticket lifecycle event (created, assigned, status changed).
	MsgTicketEvent MessageType = "ticket_event"
	// MsgMeetingEvent represents a meeting lifecycle, moderation, or recording event.
	MsgMeetingEvent MessageType = "meeting_event"
)

// Message is the universal real-time payload flowing through VerityStream.
type Message struct {
	ID         string          `json:"id"`
	RoomID     string          `json:"room_id"`
	SenderID   string          `json:"sender_id"`
	SenderName string          `json:"sender_name,omitempty"`
	Type       MessageType     `json:"type"`
	Payload    json.RawMessage `json:"payload"`
	CreatedAt  time.Time       `json:"created_at"`
}

// StreamTokenPayload defines the payload for live token or log line streams.
type StreamTokenPayload struct {
	StreamID string `json:"stream_id"`
	Index    int    `json:"index"`
	Chunk    string `json:"chunk"`
	Done     bool   `json:"done"`
}

// PresencePayload defines user presence changes.
type PresencePayload struct {
	UserID string `json:"user_id"`
	Status string `json:"status"` // e.g. "online", "offline", "idle"
}

// TypingPayload defines typing indicator events.
type TypingPayload struct {
	UserID   string `json:"user_id"`
	IsTyping bool   `json:"is_typing"`
}

// ChatVisibility controls whether a support chat message is customer-visible or agent-only.
type ChatVisibility string

const (
	ChatVisibilityPublic   ChatVisibility = "public"
	ChatVisibilityInternal ChatVisibility = "internal"
)

// ChatMessagePayload defines support chat messages in ticket and general chat rooms.
type ChatMessagePayload struct {
	TicketID    string         `json:"ticket_id,omitempty"`
	Body        string         `json:"body"`
	Visibility  ChatVisibility `json:"visibility,omitempty"`
	Attachments []string       `json:"attachments,omitempty"`
}

// SupportTicketAction is the lifecycle change carried by a ticket_event message.
type SupportTicketAction string

// Deprecated: use SupportTicketAction.
type TicketEventAction = SupportTicketAction

const (
	// SupportTicketActionCreated marks a new ticket.
	SupportTicketActionCreated SupportTicketAction = "created"
	// SupportTicketActionUpdated marks a non-status ticket update.
	SupportTicketActionUpdated SupportTicketAction = "updated"
	// SupportTicketActionAssigned marks an assignee change.
	SupportTicketActionAssigned SupportTicketAction = "assigned"
	// SupportTicketActionStatusChanged marks a status transition.
	SupportTicketActionStatusChanged SupportTicketAction = "status_changed"
	// SupportTicketActionClosed marks a transition into the closed status.
	SupportTicketActionClosed SupportTicketAction = "closed"
	// SupportTicketActionReopened marks a transition out of the closed status.
	SupportTicketActionReopened SupportTicketAction = "reopened"
	// SupportTicketActionDeleted marks ticket deletion.
	SupportTicketActionDeleted SupportTicketAction = "deleted"
	// SupportTicketActionReplied marks a public reply on a ticket.
	SupportTicketActionReplied SupportTicketAction = "replied"
	// SupportTicketActionSLABreached marks an SLA target breach.
	SupportTicketActionSLABreached SupportTicketAction = "sla_breached"
	// SupportTicketActionEscalated marks an SLA escalation.
	SupportTicketActionEscalated SupportTicketAction = "escalated"
)

// Deprecated: use the SupportTicketAction* constants.
const (
	TicketActionCreated       = SupportTicketActionCreated
	TicketActionUpdated       = SupportTicketActionUpdated
	TicketActionAssigned      = SupportTicketActionAssigned
	TicketActionStatusChanged = SupportTicketActionStatusChanged
	TicketActionClosed        = SupportTicketActionClosed
	TicketActionReopened      = SupportTicketActionReopened
	TicketActionDeleted       = SupportTicketActionDeleted
	TicketActionReplied       = SupportTicketActionReplied
	TicketActionSLABreached   = SupportTicketActionSLABreached
	TicketActionEscalated     = SupportTicketActionEscalated
)

func (a SupportTicketAction) valid() bool {
	switch a {
	case SupportTicketActionCreated, SupportTicketActionUpdated, SupportTicketActionAssigned,
		SupportTicketActionStatusChanged, SupportTicketActionClosed, SupportTicketActionReopened,
		SupportTicketActionDeleted, SupportTicketActionReplied, SupportTicketActionSLABreached,
		SupportTicketActionEscalated:
		return true
	default:
		return false
	}
}

// SupportTicketEventPayload defines ticket lifecycle events published to ticket rooms.
type SupportTicketEventPayload struct {
	TicketID string              `json:"ticket_id"`
	Action   SupportTicketAction `json:"action"`
	From     string              `json:"from,omitempty"`
	To       string              `json:"to,omitempty"`
	ActorID  string              `json:"actor_id,omitempty"`
}

// Deprecated: use SupportTicketEventPayload.
type TicketEventPayload = SupportTicketEventPayload
