package veritystream

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
)

// MeetingSignalConfig configures the WebRTC signalling WebSocket handler.
type MeetingSignalConfig struct {
	Service *MeetingService
	// IdentityResolver defaults to SupportIdentityFromContext. Never defaults to
	// the anonymous DefaultAuthorizer.
	IdentityResolver SupportIdentityResolver
	// RoomQueryKey names the query parameter carrying the room ID. Defaults to "room".
	RoomQueryKey string
	// MaxRequestBodyBytes caps a single signalling frame (default MaxMeetingSignalBytes).
	MaxRequestBodyBytes int64
	RateLimiter         SupportRateLimiter
	CheckOrigin         func(*http.Request) bool
}

type meetingSignalServer struct {
	service     *MeetingService
	resolver    SupportIdentityResolver
	roomKey     string
	maxBytes    int64
	limiter     SupportRateLimiter
	upgrader    websocket.Upgrader
	mu          sync.RWMutex
	rooms       map[string]map[string]*meetingSignalConn
	readTimeout time.Duration
}

type meetingSignalConn struct {
	server      *meetingSignalServer
	ws          *websocket.Conn
	ctx         context.Context
	roomID      string
	participant MeetingParticipant
	writeMu     sync.Mutex
	done        chan struct{}
	closeOnce   sync.Once
	closed      atomic.Bool
}

type meetingSignalMessage struct {
	Type          string `json:"type"`
	To            string `json:"to,omitempty"`
	SDP           string `json:"sdp,omitempty"`
	Candidate     string `json:"candidate,omitempty"`
	SDPMID        string `json:"sdp_mid,omitempty"`
	SDPMLineIndex *int   `json:"sdp_mline_index,omitempty"`
	ParticipantID string `json:"participant_id,omitempty"`
	Raised        *bool  `json:"raised,omitempty"`
	Muted         *bool  `json:"muted,omitempty"`
	RecordingID   string `json:"recording_id,omitempty"`
	FileID        string `json:"file_id,omitempty"`
	ContentType   string `json:"content_type,omitempty"`
	DurationMS    int64  `json:"duration_ms,omitempty"`
}

type meetingSignalEnvelope struct {
	Type          string                  `json:"type"`
	From          string                  `json:"from,omitempty"`
	To            string                  `json:"to,omitempty"`
	SDP           string                  `json:"sdp,omitempty"`
	Candidate     string                  `json:"candidate,omitempty"`
	SDPMID        string                  `json:"sdp_mid,omitempty"`
	SDPMLineIndex *int                    `json:"sdp_mline_index,omitempty"`
	Room          *MeetingRoom            `json:"room,omitempty"`
	Participant   *MeetingParticipant     `json:"participant,omitempty"`
	Participants  []MeetingParticipant    `json:"participants,omitempty"`
	Code          string                  `json:"code,omitempty"`
	Message       string                  `json:"message,omitempty"`
	Error         *meetingSignalErrorBody `json:"error,omitempty"`
}

type meetingSignalErrorBody struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// MeetingSignalHandler returns a mountable WebSocket handler for WebRTC signalling.
// It performs no route registration and never trusts client-supplied identity.
func MeetingSignalHandler(cfg MeetingSignalConfig) (http.Handler, error) {
	if cfg.Service == nil {
		return nil, errors.New("veritystream: MeetingSignalHandler requires a MeetingService")
	}
	resolver := cfg.IdentityResolver
	if resolver == nil {
		resolver = func(r *http.Request) (Identity, error) { return SupportIdentityFromContext(r.Context()) }
	}
	roomKey := strings.TrimSpace(cfg.RoomQueryKey)
	if roomKey == "" {
		roomKey = "room"
	}
	maxBytes := cfg.MaxRequestBodyBytes
	if maxBytes <= 0 || maxBytes > MaxMeetingSignalBytes {
		maxBytes = MaxMeetingSignalBytes
	}
	checkOrigin := cfg.CheckOrigin
	if checkOrigin == nil {
		checkOrigin = DefaultHubConfig().CheckOrigin
	}
	limiter := cfg.RateLimiter
	if limiter == nil {
		limiter = NewMemorySupportRateLimiter(120, time.Minute)
	}
	return &meetingSignalServer{
		service:     cfg.Service,
		resolver:    resolver,
		roomKey:     roomKey,
		maxBytes:    maxBytes,
		limiter:     limiter,
		upgrader:    websocket.Upgrader{CheckOrigin: checkOrigin},
		rooms:       make(map[string]map[string]*meetingSignalConn),
		readTimeout: 90 * time.Second,
	}, nil
}

func (s *meetingSignalServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	roomID := normalizeMeetingIdentifier(r.URL.Query().Get(s.roomKey))
	if !validMeetingIdentifier(roomID) {
		writeMeetingError(w, r, http.StatusBadRequest, "INVALID_REQUEST", "A valid meeting room is required.")
		return
	}
	ident, err := s.resolver(r)
	if err != nil || normalizeMeetingIdentifier(ident.ClientID) == "" || ident.ClientID == "anonymous" {
		writeMeetingError(w, r, http.StatusUnauthorized, "UNAUTHORIZED", "Sign in to join this meeting.")
		return
	}
	if !s.limiter.Allow(r.Context(), ident.ClientID+"|signal|"+roomID) {
		writeMeetingError(w, r, http.StatusTooManyRequests, "RATE_LIMITED", "Too many signalling requests. Slow down and retry shortly.")
		return
	}
	displayName := strings.TrimSpace(r.URL.Query().Get("name"))
	if displayName == "" {
		displayName = strings.TrimSpace(ident.SenderName)
	}
	if displayName == "" {
		displayName = ident.ClientID
	}
	requestPresenter := false
	if raw := strings.TrimSpace(r.URL.Query().Get("presenter")); raw != "" {
		requestPresenter, err = strconv.ParseBool(raw)
		if err != nil {
			writeMeetingError(w, r, http.StatusBadRequest, "INVALID_REQUEST", "The presenter flag must be true or false.")
			return
		}
	}
	if _, err := s.service.AuthorizeRoom(r.Context(), ident, roomID, MeetingActionJoin); err != nil {
		writeMeetingDomainError(w, r, err)
		return
	}
	ws, err := s.upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	participant, room, err := s.service.Join(r.Context(), ident, roomID, displayName, requestPresenter)
	if err != nil {
		_, code, message := meetingErrorMapping(err)
		data, marshalErr := json.Marshal(meetingSignalEnvelope{
			Type:  "error",
			Error: &meetingSignalErrorBody{Code: code, Message: message},
		})
		if marshalErr == nil {
			_ = ws.WriteMessage(websocket.TextMessage, data)
		}
		_ = ws.Close()
		return
	}
	conn := &meetingSignalConn{
		server:      s,
		ws:          ws,
		ctx:         r.Context(),
		roomID:      room.ID,
		participant: participant,
		done:        make(chan struct{}),
	}
	s.register(conn)
	conn.writeJSON(meetingSignalEnvelope{
		Type:         "joined",
		Room:         &room,
		Participant:  &participant,
		Participants: s.participants(room.ID),
	})
	s.broadcast(room.ID, participant.ID, meetingSignalEnvelope{
		Type:        "participant_joined",
		Participant: &participant,
	})
	conn.readLoop(ident)
}

func (s *meetingSignalServer) register(conn *meetingSignalConn) {
	s.mu.Lock()
	defer s.mu.Unlock()
	participants := s.rooms[conn.roomID]
	if participants == nil {
		participants = make(map[string]*meetingSignalConn)
		s.rooms[conn.roomID] = participants
	}
	participants[conn.participant.ID] = conn
}

func (s *meetingSignalServer) unregister(conn *meetingSignalConn) {
	s.mu.Lock()
	defer s.mu.Unlock()
	participants := s.rooms[conn.roomID]
	if participants == nil {
		return
	}
	if current, ok := participants[conn.participant.ID]; ok && current == conn {
		delete(participants, conn.participant.ID)
	}
	if len(participants) == 0 {
		delete(s.rooms, conn.roomID)
	}
}

func (s *meetingSignalServer) connections(roomID string) []*meetingSignalConn {
	s.mu.RLock()
	defer s.mu.RUnlock()
	participants := s.rooms[roomID]
	connections := make([]*meetingSignalConn, 0, len(participants))
	for _, conn := range participants {
		connections = append(connections, conn)
	}
	return connections
}

func (s *meetingSignalServer) find(roomID, participantID string) *meetingSignalConn {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.rooms[roomID][participantID]
}

func (s *meetingSignalServer) participants(roomID string) []MeetingParticipant {
	connections := s.connections(roomID)
	participants := make([]MeetingParticipant, 0, len(connections))
	for _, conn := range connections {
		participants = append(participants, conn.participant)
	}
	return participants
}

func (s *meetingSignalServer) broadcast(roomID, excludeID string, envelope meetingSignalEnvelope) {
	for _, conn := range s.connections(roomID) {
		if conn.participant.ID == excludeID {
			continue
		}
		conn.writeJSON(envelope)
	}
}

func (s *meetingSignalServer) sendTo(roomID, participantID string, envelope meetingSignalEnvelope) bool {
	conn := s.find(roomID, participantID)
	if conn == nil {
		return false
	}
	return conn.writeJSON(envelope)
}

func (c *meetingSignalConn) readLoop(ident Identity) {
	defer func() {
		c.close()
		c.server.unregister(c)
		room, err := c.server.service.Leave(c.ctx, ident, c.roomID, c.participant.ID)
		if err == nil {
			c.server.broadcast(c.roomID, c.participant.ID, meetingSignalEnvelope{
				Type:        "participant_left",
				Participant: &c.participant,
				Room:        &room,
			})
		}
	}()
	c.ws.SetReadLimit(c.server.maxBytes)
	_ = c.ws.SetReadDeadline(time.Now().Add(c.server.readTimeout))
	c.ws.SetPongHandler(func(string) error {
		return c.ws.SetReadDeadline(time.Now().Add(c.server.readTimeout))
	})
	done := make(chan struct{})
	defer close(done)
	go c.keepAlive(done)
	for {
		messageType, data, err := c.ws.ReadMessage()
		if err != nil {
			return
		}
		if messageType != websocket.TextMessage {
			c.writeError("INVALID_SIGNAL", "Signalling frames must be JSON text messages.")
			continue
		}
		if !c.server.limiter.Allow(c.ctx, ident.ClientID+"|frame|"+c.roomID) {
			c.writeError("RATE_LIMITED", "Too many signalling frames. Slow down and retry shortly.")
			continue
		}
		var msg meetingSignalMessage
		decoder := json.NewDecoder(bytes.NewReader(data))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&msg); err != nil {
			c.writeError("INVALID_SIGNAL", "The signalling frame must be a single JSON object with known fields.")
			continue
		}
		var trailing struct{}
		if err := decoder.Decode(&trailing); err != io.EOF {
			c.writeError("INVALID_SIGNAL", "The signalling frame must contain a single JSON object.")
			continue
		}
		if c.handle(ident, msg) {
			return
		}
	}
}

func (c *meetingSignalConn) keepAlive(done <-chan struct{}) {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-done:
			return
		case <-ticker.C:
			if !c.writeControl(websocket.PingMessage, nil) {
				return
			}
		}
	}
}

func (c *meetingSignalConn) handle(ident Identity, msg meetingSignalMessage) bool {
	ctx := c.ctx
	signalType := strings.ToLower(strings.TrimSpace(msg.Type))
	switch signalType {
	case "offer", "answer":
		if !validMeetingIdentifier(msg.To) || strings.TrimSpace(msg.SDP) == "" || len(msg.SDP) > MaxMeetingSDPLength {
			c.writeError("INVALID_SIGNAL", "A valid target and session description are required.")
			return false
		}
		c.relaySignal(ident, meetingSignalEnvelope{Type: signalType, From: c.participant.ID, To: msg.To, SDP: msg.SDP})
	case "ice":
		if !validMeetingIdentifier(msg.To) || (strings.TrimSpace(msg.Candidate) == "" && strings.TrimSpace(msg.SDPMID) == "") ||
			len(msg.Candidate) > MaxMeetingCandidateLength {
			c.writeError("INVALID_SIGNAL", "A valid target and ICE candidate are required.")
			return false
		}
		c.relaySignal(ident, meetingSignalEnvelope{
			Type:          "ice",
			From:          c.participant.ID,
			To:            msg.To,
			Candidate:     msg.Candidate,
			SDPMID:        msg.SDPMID,
			SDPMLineIndex: msg.SDPMLineIndex,
		})
	case "present_start", "present_stop":
		room, err := c.server.service.GetRoom(ctx, ident, c.roomID)
		if err != nil || room.PresenterID != c.participant.ID {
			c.writeError("FORBIDDEN", "Only the current presenter can change presentation state.")
			return false
		}
		eventType := "presentation_stopped"
		if signalType == "present_start" {
			eventType = "presentation_started"
			c.server.service.metricsRecord(func(m *MeetingMetrics) { m.presentations.Add(1) })
		}
		c.server.service.appendEvent(ctx, c.roomID, ident.ClientID, eventType, map[string]any{"participant_id": c.participant.ID})
		c.server.service.publishMeetingEvent(c.roomID, ident.ClientID, eventType, map[string]any{"participant_id": c.participant.ID})
		c.server.broadcast(c.roomID, "", meetingSignalEnvelope{Type: eventType, Participant: &c.participant})
	case "mute":
		if !validMeetingIdentifier(msg.ParticipantID) || msg.Muted == nil {
			c.writeError("INVALID_SIGNAL", "A participant and mute state are required.")
			return false
		}
		participant, err := c.server.service.Mute(ctx, ident, c.roomID, msg.ParticipantID, *msg.Muted)
		if err != nil {
			c.writeDomainError(err)
			return false
		}
		c.server.broadcast(c.roomID, "", meetingSignalEnvelope{Type: "participant_muted", Participant: &participant})
	case "raise_hand":
		if !validMeetingIdentifier(msg.ParticipantID) || msg.Raised == nil {
			c.writeError("INVALID_SIGNAL", "A participant and hand state are required.")
			return false
		}
		participant, err := c.server.service.RaiseHand(ctx, ident, c.roomID, msg.ParticipantID, *msg.Raised)
		if err != nil {
			c.writeDomainError(err)
			return false
		}
		c.server.broadcast(c.roomID, "", meetingSignalEnvelope{Type: "hand_raised", Participant: &participant})
	case "kick":
		if !validMeetingIdentifier(msg.ParticipantID) {
			c.writeError("INVALID_SIGNAL", "A valid participant is required.")
			return false
		}
		if err := c.server.service.Kick(ctx, ident, c.roomID, msg.ParticipantID); err != nil {
			c.writeDomainError(err)
			return false
		}
		if target := c.server.find(c.roomID, msg.ParticipantID); target != nil {
			target.writeJSON(meetingSignalEnvelope{Type: "kicked", Code: "KICKED", Message: "A meeting moderator removed you from the room."})
			target.close()
		}
		c.server.broadcast(c.roomID, "", meetingSignalEnvelope{Type: "participant_kicked"})
	case "recording_start":
		if _, err := c.server.service.StartRecording(ctx, ident, c.roomID); err != nil {
			c.writeDomainError(err)
			return false
		}
		c.writeJSON(meetingSignalEnvelope{Type: "recording_started"})
		c.server.broadcast(c.roomID, c.participant.ID, meetingSignalEnvelope{Type: "recording_started"})
	case "recording_stop":
		if !validMeetingIdentifier(msg.RecordingID) {
			c.writeError("INVALID_SIGNAL", "A valid recording ID is required.")
			return false
		}
		if _, err := c.server.service.StopRecording(ctx, ident, c.roomID, msg.RecordingID); err != nil {
			c.writeDomainError(err)
			return false
		}
		c.writeJSON(meetingSignalEnvelope{Type: "recording_stopped"})
		c.server.broadcast(c.roomID, c.participant.ID, meetingSignalEnvelope{Type: "recording_stopped"})
	case "segment":
		if !validMeetingIdentifier(msg.RecordingID) || !validMeetingIdentifier(msg.FileID) {
			c.writeError("INVALID_SIGNAL", "A valid recording and uploaded file are required.")
			return false
		}
		if _, err := c.server.service.AddRecordingSegment(ctx, ident, c.roomID, msg.RecordingID, msg.FileID, msg.ContentType, msg.DurationMS); err != nil {
			c.writeDomainError(err)
			return false
		}
		c.writeJSON(meetingSignalEnvelope{Type: "recording_segment"})
		c.server.broadcast(c.roomID, c.participant.ID, meetingSignalEnvelope{Type: "recording_segment"})
	case "leave":
		c.writeJSON(meetingSignalEnvelope{Type: "left"})
		return true
	default:
		c.writeError("INVALID_SIGNAL", "Unsupported signalling message type.")
	}
	return false
}

// relaySignal enforces single-presenter fan-out: media signalling is allowed
// only between the current presenter and a viewer, never viewer-to-viewer.
func (c *meetingSignalConn) relaySignal(ident Identity, envelope meetingSignalEnvelope) {
	target := c.server.find(c.roomID, envelope.To)
	if target == nil {
		c.writeError("PARTICIPANT_NOT_FOUND", "The requested participant is no longer in this meeting.")
		return
	}
	room, err := c.server.service.GetRoom(c.ctx, ident, c.roomID)
	if err != nil {
		c.writeDomainError(err)
		return
	}
	senderIsPresenter := room.PresenterID == c.participant.ID
	targetIsPresenter := room.PresenterID == target.participant.ID
	if room.Status != MeetingRoomActive || room.PresenterID == "" || senderIsPresenter == targetIsPresenter {
		c.writeError("FORBIDDEN", "Media signalling is limited to the current presenter and viewers.")
		return
	}
	if !target.writeJSON(envelope) {
		c.writeError("PARTICIPANT_NOT_FOUND", "The requested participant is no longer in this meeting.")
		return
	}
	c.server.service.metricsRecord(func(m *MeetingMetrics) { m.signalsRelayed.Add(1) })
}

func (c *meetingSignalConn) writeJSON(envelope meetingSignalEnvelope) bool {
	data, err := json.Marshal(envelope)
	if err != nil {
		return false
	}
	return c.writeControl(websocket.TextMessage, data)
}

func (c *meetingSignalConn) writeControl(messageType int, data []byte) bool {
	if c.closed.Load() {
		return false
	}
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if c.closed.Load() {
		return false
	}
	_ = c.ws.SetWriteDeadline(time.Now().Add(10 * time.Second))
	if err := c.ws.WriteMessage(messageType, data); err != nil {
		return false
	}
	return true
}

func (c *meetingSignalConn) writeError(code, message string) {
	c.writeJSON(meetingSignalEnvelope{Type: "error", Error: &meetingSignalErrorBody{Code: code, Message: message}})
}

func (c *meetingSignalConn) writeDomainError(err error) {
	_, code, message := meetingErrorMapping(err)
	c.writeError(code, message)
}

func (c *meetingSignalConn) close() {
	c.closeOnce.Do(func() {
		c.closed.Store(true)
		_ = c.ws.Close()
	})
}
