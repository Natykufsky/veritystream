package veritystream

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"time"
)

// Identity represents the authenticated client context extracted from an incoming request.
type Identity struct {
	ClientID   string
	SenderName string
	RoomID     string
	Metadata   map[string]string
}

// AuthorizerFunc inspects the incoming HTTP handshake request and determines
// if the connection is permitted, returning the resolved identity.
// If allowed is false, the connection is rejected with 401/403.
type AuthorizerFunc func(r *http.Request, targetRoom string) (identity Identity, allowed bool, err error)

// DefaultAuthorizer provides a simple fallback reading "room", "user", and "name" from query parameters.
func DefaultAuthorizer(r *http.Request, targetRoom string) (Identity, bool, error) {
	q := r.URL.Query()
	room := targetRoom
	if room == "" {
		room = q.Get("room")
	}
	user := q.Get("user")
	if user == "" {
		user = "anonymous"
	}
	name := q.Get("name")
	if name == "" {
		name = user
	}

	return Identity{
		ClientID:   user,
		SenderName: name,
		RoomID:     room,
	}, true, nil
}

func authorizeRequest(auth AuthorizerFunc, r *http.Request, targetRoom string) (Identity, bool) {
	if auth == nil {
		auth = DefaultAuthorizer
	}
	ident, allowed, err := auth(r, targetRoom)
	if err != nil || !allowed {
		return Identity{}, false
	}
	return ident, true
}

// WebSocketHandler returns an http.Handler that authenticates and attaches WebSocket clients.
// Can be mounted directly to any router (chi, gin, echo, gorilla/mux, http.DefaultServeMux).
func (h *Hub) WebSocketHandler(auth AuthorizerFunc) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		room := r.URL.Query().Get("room")
		ident, ok := authorizeRequest(auth, r, room)
		if !ok {
			http.Error(w, "Unauthorized", http.StatusUnauthorized)
			return
		}

		if ident.RoomID == "" {
			http.Error(w, "room required", http.StatusBadRequest)
			return
		}

		_ = h.HandleWebSocket(w, r, ident.RoomID, ident.ClientID, ident.SenderName)
	})
}

// SSEHandler returns an http.Handler that authenticates and streams SSE events to clients.
func (h *Hub) SSEHandler(auth AuthorizerFunc) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		room := r.URL.Query().Get("room")
		ident, ok := authorizeRequest(auth, r, room)
		if !ok {
			http.Error(w, "Unauthorized", http.StatusUnauthorized)
			return
		}

		if ident.RoomID == "" {
			http.Error(w, "room required", http.StatusBadRequest)
			return
		}

		h.HandleSSE(w, r, ident.RoomID, ident.ClientID)
	})
}

// Handler mounts all authenticated file server endpoints into a standard http.Handler sub-router.
// This allows host services to mount it under any prefix, e.g. router.Mount("/files", fs.Handler(auth)).
func (fs *FileServer) Handler(auth AuthorizerFunc) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/chunk", func(w http.ResponseWriter, r *http.Request) {
		fs.handleUploadChunk(w, r, auth)
	})
	mux.HandleFunc("/complete", func(w http.ResponseWriter, r *http.Request) {
		fs.handleCompleteChunkUpload(w, r, auth)
	})
	mux.HandleFunc("/upload", func(w http.ResponseWriter, r *http.Request) {
		fs.handleDirectUpload(w, r, auth)
	})
	mux.HandleFunc("/download", func(w http.ResponseWriter, r *http.Request) {
		fs.handleDownload(w, r, auth)
	})
	mux.HandleFunc("/delete", func(w http.ResponseWriter, r *http.Request) {
		fs.handleDelete(w, r, auth)
	})
	return mux
}

// RoomStats holds snapshot statistics for active rooms.
type RoomStats struct {
	TotalRooms             int            `json:"total_rooms"`
	TotalClients           int            `json:"total_clients"`
	RoomClients            map[string]int `json:"room_clients"`
	MessagesPublishedTotal uint64         `json:"messages_published_total"`
	MessagesDroppedTotal   uint64         `json:"messages_dropped_total"`
	RateLimitedTotal       uint64         `json:"rate_limited_total"`
}

// Stats returns a safe read-only snapshot of active room counts and connection counts.
func (h *Hub) Stats(ctx context.Context) RoomStats {
	h.mu.RLock()
	defer h.mu.RUnlock()

	stats := RoomStats{
		TotalRooms:             len(h.rooms),
		RoomClients:            make(map[string]int, len(h.rooms)),
		MessagesPublishedTotal: h.messagesPublishedTotal.Load(),
		MessagesDroppedTotal:   h.messagesDroppedTotal.Load(),
		RateLimitedTotal:       h.rateLimitedTotal.Load(),
	}

	for roomID, clients := range h.rooms {
		count := len(clients)
		stats.RoomClients[roomID] = count
		stats.TotalClients += count
	}

	return stats
}

// MetricsHandler returns an http.Handler exporting Prometheus-compatible text metrics
// for active rooms, connected clients, published messages, dropped messages, and rate-limited events.
func (h *Hub) MetricsHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		stats := h.Stats(r.Context())
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		fmt.Fprintf(w, "# HELP veritystream_active_rooms Current number of active streaming rooms.\n")
		fmt.Fprintf(w, "# TYPE veritystream_active_rooms gauge\n")
		fmt.Fprintf(w, "veritystream_active_rooms %d\n", stats.TotalRooms)
		fmt.Fprintf(w, "# HELP veritystream_connected_clients Current number of connected WS and SSE clients.\n")
		fmt.Fprintf(w, "# TYPE veritystream_connected_clients gauge\n")
		fmt.Fprintf(w, "veritystream_connected_clients %d\n", stats.TotalClients)
		fmt.Fprintf(w, "# HELP veritystream_messages_published_total Total number of messages published to the hub.\n")
		fmt.Fprintf(w, "# TYPE veritystream_messages_published_total counter\n")
		fmt.Fprintf(w, "veritystream_messages_published_total %d\n", stats.MessagesPublishedTotal)
		fmt.Fprintf(w, "# HELP veritystream_messages_dropped_total Total number of messages dropped due to backpressure or rate limiting.\n")
		fmt.Fprintf(w, "# TYPE veritystream_messages_dropped_total counter\n")
		fmt.Fprintf(w, "veritystream_messages_dropped_total %d\n", stats.MessagesDroppedTotal)
		fmt.Fprintf(w, "# HELP veritystream_rate_limited_total Total number of inbound client messages rejected by rate limiter.\n")
		fmt.Fprintf(w, "# TYPE veritystream_rate_limited_total counter\n")
		fmt.Fprintf(w, "veritystream_rate_limited_total %d\n", stats.RateLimitedTotal)
	})
}

// HistoryHandler returns an authenticated http.Handler serving room message history from MessageStore
// (falling back to the in-memory ring buffer if no MessageStore is configured).
// Supports GET ?room=<room>&since_id=<id>&before=<RFC3339>&limit=<n> and DELETE ?room=<room>.
func (h *Hub) HistoryHandler(auth AuthorizerFunc) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		targetRoom := r.URL.Query().Get("room")
		ident, ok := authorizeRequest(auth, r, targetRoom)
		if !ok {
			writeJSONError(w, http.StatusUnauthorized, "unauthorized")
			return
		}
		if ident.RoomID != "" && targetRoom != "" && ident.RoomID != targetRoom {
			writeJSONError(w, http.StatusForbidden, "forbidden: room mismatch")
			return
		}
		roomID := ident.RoomID
		if roomID == "" {
			roomID = targetRoom
		}
		if roomID == "" {
			writeJSONError(w, http.StatusBadRequest, "room required")
			return
		}

		switch r.Method {
		case http.MethodGet:
			q := r.URL.Query()
			limit := 50
			if lStr := q.Get("limit"); lStr != "" {
				if parsed, err := strconv.Atoi(lStr); err == nil && parsed > 0 {
					if parsed > 500 {
						parsed = 500
					}
					limit = parsed
				}
			}
			var before time.Time
			if bStr := q.Get("before"); bStr != "" {
				if t, err := time.Parse(time.RFC3339Nano, bStr); err == nil {
					before = t
				}
			}

			var messages []Message
			if h.config.MessageStore != nil {
				var err error
				messages, err = h.config.MessageStore.ListMessages(r.Context(), HistoryQuery{
					RoomID:  roomID,
					SinceID: q.Get("since_id"),
					Before:  before,
					Limit:   limit,
				})
				if err != nil {
					writeJSONError(w, http.StatusInternalServerError, "failed to load message history")
					return
				}
			} else {
				messages = filterAndPaginateMessages(h.RoomHistory(roomID, ""), HistoryQuery{
					RoomID:  roomID,
					SinceID: q.Get("since_id"),
					Before:  before,
					Limit:   limit,
				})
			}
			if messages == nil {
				messages = []Message{}
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(messages)

		case http.MethodDelete:
			if h.config.MessageStore != nil {
				if err := h.config.MessageStore.DeleteRoomHistory(r.Context(), roomID); err != nil {
					writeJSONError(w, http.StatusInternalServerError, "failed to delete room history")
					return
				}
			}
			h.mu.Lock()
			delete(h.roomHistory, roomID)
			h.mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"status":"history_deleted"}`))

		default:
			writeJSONError(w, http.StatusMethodNotAllowed, "method not allowed")
		}
	})
}
