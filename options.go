package veritystream

import (
	"encoding/json"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// HubConfig contains all runtime tuning and security parameters for Hub and WebSockets.
type HubConfig struct {
	// WriteWait is the time allowed to write a message to the peer.
	WriteWait time.Duration
	// PongWait is the time allowed to read the next pong message from the peer.
	PongWait time.Duration
	// PingPeriod is the interval to send pings to peer. Must be less than PongWait.
	PingPeriod time.Duration
	// MaxMessageSize is the maximum message size in bytes allowed from peer.
	MaxMessageSize int64
	// BroadcastBufferSize is the buffer capacity for the hub's incoming message queue.
	BroadcastBufferSize int
	// ClientSendBufferSize is the buffer capacity for per-client outbound channels.
	ClientSendBufferSize int
	// CheckOrigin checks the request origin for WebSocket connections.
	CheckOrigin func(r *http.Request) bool
	// OnDrop is invoked when a client's send buffer is saturated and a message is dropped.
	OnDrop func(client *Client, msg Message)
	// MaxChunkSize is the maximum allowed size in bytes for a single uploaded chunk.
	MaxChunkSize int64
	// MaxUploadSize is the maximum allowed size in bytes for a single direct upload request.
	MaxUploadSize int64
	// AllowedClientMessageTypes restricts which MessageType values clients may send over WebSocket.
	AllowedClientMessageTypes map[MessageType]bool
	// ValidateClientPayload inspects and optionally rewrites a client-originated payload before
	// broadcast. A non-nil error drops the message; a non-nil payload replaces the original.
	// Defaults to DefaultClientPayloadValidator.
	ValidateClientPayload func(msgType MessageType, payload json.RawMessage, roomID string) (json.RawMessage, error)
	// HistoryBufferSize sets the async buffer capacity for OnMessage hooks.
	HistoryBufferSize int
	// ChunkCleanupInterval specifies how often abandoned chunk directories are scanned and purged (0 disables).
	ChunkCleanupInterval time.Duration
	// ChunkMaxAge specifies the maximum age of an inactive chunk upload directory before cleanup.
	ChunkMaxAge time.Duration
	// RoomHistorySize sets the per-room in-memory message ring buffer capacity for Last-Event-ID / since_id replay (0 disables).
	RoomHistorySize int
	// ClientRateLimit sets the maximum sustained inbound WebSocket messages per second per client (0 disables).
	ClientRateLimit float64
	// ClientRateBurst sets the maximum token bucket burst size for inbound WebSocket messages per client.
	ClientRateBurst int
	// MaxClientsPerRoom caps how many concurrent clients may connect to a single room (0 = unlimited).
	MaxClientsPerRoom int
	// MaxRooms caps how many active rooms the Hub may host concurrently (0 = unlimited).
	MaxRooms int
	// Broker enables horizontal multi-node message fan-out across Hub instances.
	Broker Broker
	// MessageStore persists room messages and consolidated token streams into SQL or NoSQL databases.
	MessageStore MessageStore
	// MetadataStore persists uploaded FileMetadata records into SQL or NoSQL databases.
	MetadataStore MetadataStore
	// ConsolidateStreams controls whether incremental MsgStreamToken chunks are accumulated and saved
	// as a single database record when MsgStreamEnd arrives (defaults to true).
	ConsolidateStreams bool
}

func sameOriginCheck(r *http.Request) bool {
	origin := r.Header.Get("Origin")
	if origin == "" {
		return true
	}
	u, err := url.Parse(origin)
	if err != nil || u.Host == "" {
		return false
	}
	return strings.EqualFold(u.Host, r.Host)
}

func normalizeOrigin(raw string) (string, bool) {
	trimmed := strings.TrimRight(strings.TrimSpace(raw), "/")
	if trimmed == "*" {
		return "*", true
	}
	u, err := url.Parse(trimmed)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return "", false
	}
	return strings.ToLower(u.Scheme) + "://" + strings.ToLower(u.Host), true
}

// DefaultHubConfig returns a production-ready baseline configuration.
func DefaultHubConfig() HubConfig {
	pongWait := 60 * time.Second
	return HubConfig{
		WriteWait:            10 * time.Second,
		PongWait:             pongWait,
		PingPeriod:           (pongWait * 9) / 10,
		MaxMessageSize:       1024 * 1024, // 1MB
		BroadcastBufferSize:  2048,
		ClientSendBufferSize: 256,
		CheckOrigin:          sameOriginCheck,
		OnDrop:               nil,
		MaxChunkSize:         32 * 1024 * 1024, // 32MB
		MaxUploadSize:        64 * 1024 * 1024, // 64MB
		AllowedClientMessageTypes: map[MessageType]bool{
			MsgText:        true,
			MsgTyping:      true,
			MsgChatMessage: true,
		},
		ValidateClientPayload: DefaultClientPayloadValidator,
		HistoryBufferSize:     1024,
		ChunkCleanupInterval:  0,
		ChunkMaxAge:           24 * time.Hour,
		ConsolidateStreams:    true,
	}
}

// HubOption configures a Hub during instantiation.
type HubOption func(*HubConfig)

// WithWriteWait sets the network write deadline.
func WithWriteWait(d time.Duration) HubOption {
	return func(c *HubConfig) {
		if d > 0 {
			c.WriteWait = d
		}
	}
}

// WithHeartbeat sets the PongWait and calculates PingPeriod accordingly.
func WithHeartbeat(pongWait time.Duration) HubOption {
	return func(c *HubConfig) {
		if pongWait > 0 {
			c.PongWait = pongWait
			c.PingPeriod = (pongWait * 9) / 10
		}
	}
}

// WithMaxMessageSize sets the maximum inbound WebSocket message size.
func WithMaxMessageSize(bytes int64) HubOption {
	return func(c *HubConfig) {
		if bytes > 0 {
			c.MaxMessageSize = bytes
		}
	}
}

// WithBroadcastBufferSize sets the capacity of the hub's central broadcast channel.
func WithBroadcastBufferSize(size int) HubOption {
	return func(c *HubConfig) {
		if size > 0 {
			c.BroadcastBufferSize = size
		}
	}
}

// WithClientSendBufferSize sets the capacity of per-client outbound channels.
func WithClientSendBufferSize(size int) HubOption {
	return func(c *HubConfig) {
		if size > 0 {
			c.ClientSendBufferSize = size
		}
	}
}

// WithCheckOrigin configures a custom origin validation function for WebSocket upgrades.
func WithCheckOrigin(check func(r *http.Request) bool) HubOption {
	return func(c *HubConfig) {
		if check != nil {
			c.CheckOrigin = check
		}
	}
}

// WithOnDrop registers a callback for telemetry/metrics when a slow consumer drops a message.
func WithOnDrop(fn func(client *Client, msg Message)) HubOption {
	return func(c *HubConfig) {
		c.OnDrop = fn
	}
}

// WithMaxChunkSize sets the maximum size allowed for file chunk uploads.
func WithMaxChunkSize(bytes int64) HubOption {
	return func(c *HubConfig) {
		if bytes > 0 {
			c.MaxChunkSize = bytes
		}
	}
}

// WithMaxUploadSize sets the maximum request body size allowed for direct file uploads.
func WithMaxUploadSize(bytes int64) HubOption {
	return func(c *HubConfig) {
		if bytes > 0 {
			c.MaxUploadSize = bytes
		}
	}
}

// WithAllowedOrigins restricts WebSocket upgrades to requests matching the given origins (or "*" for any).
func WithAllowedOrigins(origins ...string) HubOption {
	return func(c *HubConfig) {
		allowAll := false
		allowed := make(map[string]bool, len(origins))
		for _, o := range origins {
			norm, ok := normalizeOrigin(o)
			if !ok {
				continue
			}
			if norm == "*" {
				allowAll = true
				continue
			}
			allowed[norm] = true
		}

		c.CheckOrigin = func(r *http.Request) bool {
			if allowAll {
				return true
			}
			origin := r.Header.Get("Origin")
			if origin == "" {
				return true
			}
			norm, ok := normalizeOrigin(origin)
			return ok && allowed[norm]
		}
	}
}

// WithAllowedClientMessageTypes sets which MessageType values WebSocket clients may publish.
// Passing no types disables all inbound client WebSocket messages (read-only).
func WithAllowedClientMessageTypes(types ...MessageType) HubOption {
	return func(c *HubConfig) {
		allowed := make(map[MessageType]bool, len(types))
		for _, t := range types {
			if t != "" {
				allowed[t] = true
			}
		}
		c.AllowedClientMessageTypes = allowed
	}
}

// WithHistoryBufferSize configures the capacity of the asynchronous OnMessage hook queue.
func WithHistoryBufferSize(size int) HubOption {
	return func(c *HubConfig) {
		if size > 0 {
			c.HistoryBufferSize = size
		}
	}
}

// WithChunkCleanup configures periodic garbage collection of abandoned multi-part chunk uploads.
func WithChunkCleanup(interval, maxAge time.Duration) HubOption {
	return func(c *HubConfig) {
		if interval > 0 {
			c.ChunkCleanupInterval = interval
		}
		if maxAge > 0 {
			c.ChunkMaxAge = maxAge
		}
	}
}

// WithRoomHistorySize enables a per-room in-memory ring buffer of size n for SSE Last-Event-ID and WebSocket since_id replay.
func WithRoomHistorySize(size int) HubOption {
	return func(c *HubConfig) {
		if size > 0 {
			c.RoomHistorySize = size
		}
	}
}

// WithClientRateLimit enforces a token-bucket rate limit on inbound WebSocket messages per client.
func WithClientRateLimit(msgsPerSecond float64, burst int) HubOption {
	return func(c *HubConfig) {
		if msgsPerSecond > 0 {
			c.ClientRateLimit = msgsPerSecond
			if burst <= 0 {
				burst = 1
			}
			c.ClientRateBurst = burst
		}
	}
}

// WithMaxClientsPerRoom sets the maximum concurrent connections permitted in any single room.
func WithMaxClientsPerRoom(max int) HubOption {
	return func(c *HubConfig) {
		if max > 0 {
			c.MaxClientsPerRoom = max
		}
	}
}

// WithMaxRooms sets the maximum concurrent active rooms permitted on the Hub.
func WithMaxRooms(max int) HubOption {
	return func(c *HubConfig) {
		if max > 0 {
			c.MaxRooms = max
		}
	}
}

// WithBroker attaches a distributed PubSub Broker for horizontal scaling across multiple Hub nodes.
func WithBroker(broker Broker) HubOption {
	return func(c *HubConfig) {
		c.Broker = broker
	}
}

// WithMessageStore configures a universal database MessageStore (e.g. SQLStore, KVStore, FuncMessageStore)
// for durable chat & stream history persistence and replay. If the provided store also implements
// MetadataStore and no MetadataStore was set yet, it is automatically attached as well.
func WithMessageStore(store MessageStore) HubOption {
	return func(c *HubConfig) {
		c.MessageStore = store
		if c.MetadataStore == nil {
			if ms, ok := store.(MetadataStore); ok {
				c.MetadataStore = ms
			}
		}
	}
}

// WithMetadataStore configures a database MetadataStore for persisting and querying uploaded FileMetadata.
func WithMetadataStore(store MetadataStore) HubOption {
	return func(c *HubConfig) {
		c.MetadataStore = store
	}
}

// WithStreamConsolidation controls whether incremental MsgStreamToken chunks are consolidated into a
// single database row upon MsgStreamEnd (default: true).
func WithStreamConsolidation(consolidate bool) HubOption {
	return func(c *HubConfig) {
		c.ConsolidateStreams = consolidate
	}
}

// WithClientPayloadValidator installs a validator for client-originated payloads. Returning an
// error drops the offending message; returning a payload replaces the original. Pass nil to
// disable validation entirely.
func WithClientPayloadValidator(validate func(msgType MessageType, payload json.RawMessage, roomID string) (json.RawMessage, error)) HubOption {
	return func(c *HubConfig) {
		c.ValidateClientPayload = validate
	}
}
