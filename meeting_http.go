package veritystream

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
)

// MeetingHandlerConfig configures the mountable meeting REST handler.
type MeetingHandlerConfig struct {
	Service *MeetingService
	// IdentityResolver defaults to SupportIdentityFromContext. Never defaults to
	// the anonymous DefaultAuthorizer.
	IdentityResolver SupportIdentityResolver
	// BasePath is stripped before routing when non-empty (for example "/api/v1/meetings").
	BasePath            string
	MaxRequestBodyBytes int64
	RateLimiter         SupportRateLimiter
}

type meetingHTTPHandler struct {
	service     *MeetingService
	resolver    SupportIdentityResolver
	mux         *http.ServeMux
	maxBody     int64
	rateLimiter SupportRateLimiter
}

// MeetingHandler returns an HTTP handler exposing meeting room lifecycle,
// moderation, recording, and playback metadata routes.
func MeetingHandler(cfg MeetingHandlerConfig) (http.Handler, error) {
	if cfg.Service == nil {
		return nil, errors.New("veritystream: MeetingHandler requires a MeetingService")
	}
	resolver := cfg.IdentityResolver
	if resolver == nil {
		resolver = func(r *http.Request) (Identity, error) { return SupportIdentityFromContext(r.Context()) }
	}
	maxBody := cfg.MaxRequestBodyBytes
	if maxBody <= 0 {
		maxBody = 1 << 20
	}
	limiter := cfg.RateLimiter
	if limiter == nil {
		limiter = NewMemorySupportRateLimiter(300, time.Minute)
	}
	handler := &meetingHTTPHandler{
		service:     cfg.Service,
		resolver:    resolver,
		mux:         http.NewServeMux(),
		maxBody:     maxBody,
		rateLimiter: limiter,
	}
	handler.routes()
	var mounted http.Handler = handler
	if base := strings.TrimRight(strings.TrimSpace(cfg.BasePath), "/"); base != "" {
		if !strings.HasPrefix(base, "/") {
			return nil, errors.New("veritystream: MeetingHandlerConfig.BasePath must start with '/'")
		}
		mounted = http.StripPrefix(base, handler)
	}
	return mounted, nil
}

func (h *meetingHTTPHandler) routes() {
	h.mux.HandleFunc("POST /rooms", h.createRoom)
	h.mux.HandleFunc("GET /rooms", h.listRooms)
	h.mux.HandleFunc("GET /rooms/{id}", h.getRoom)
	h.mux.HandleFunc("DELETE /rooms/{id}", h.endRoom)
	h.mux.HandleFunc("GET /rooms/{id}/participants", h.participants)
	h.mux.HandleFunc("POST /rooms/{id}/presenter", h.setPresenter)
	h.mux.HandleFunc("POST /rooms/{id}/mute", h.mute)
	h.mux.HandleFunc("POST /rooms/{id}/kick", h.kick)
	h.mux.HandleFunc("POST /rooms/{id}/hand", h.raiseHand)
	h.mux.HandleFunc("POST /rooms/{id}/recordings", h.startRecording)
	h.mux.HandleFunc("GET /rooms/{id}/recordings", h.listRecordings)
	h.mux.HandleFunc("GET /rooms/{id}/recordings/{recordingID}", h.getRecording)
	h.mux.HandleFunc("POST /rooms/{id}/recordings/{recordingID}/stop", h.stopRecording)
	h.mux.HandleFunc("POST /rooms/{id}/recordings/{recordingID}/segments", h.addSegment)
	h.mux.HandleFunc("GET /rooms/{id}/recordings/{recordingID}/segments", h.listSegments)
	h.mux.HandleFunc("GET /rooms/{id}/events", h.events)
	h.mux.HandleFunc("GET /metrics", h.metrics)
	h.mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		writeMeetingError(w, r, http.StatusNotFound, "NOT_FOUND", "The requested meeting route was not found.")
	})
}

func (h *meetingHTTPHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	requestID := strings.TrimSpace(r.Header.Get("X-Request-ID"))
	if requestID == "" {
		requestID = uuid.NewString()
	}
	w.Header().Set("X-Request-ID", requestID)
	r.Header.Set("X-Request-ID", requestID)
	ident, err := h.resolver(r)
	if err != nil || normalizeMeetingIdentifier(ident.ClientID) == "" || ident.ClientID == "anonymous" {
		writeMeetingError(w, r, http.StatusUnauthorized, "UNAUTHORIZED", "Sign in to continue.")
		return
	}
	key := ident.ClientID + "|" + r.Method + "|" + r.URL.Path
	if !h.rateLimiter.Allow(r.Context(), key) {
		writeMeetingError(w, r, http.StatusTooManyRequests, "RATE_LIMITED", "Too many requests. Slow down and retry shortly.")
		return
	}
	r = r.WithContext(WithSupportIdentity(r.Context(), ident))
	h.mux.ServeHTTP(w, r)
}

type meetingAPIErrorBody struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

type meetingAPIResponse struct {
	Data      json.RawMessage      `json:"data,omitempty"`
	Error     *meetingAPIErrorBody `json:"error,omitempty"`
	RequestID string               `json:"request_id,omitempty"`
}

func writeMeetingData[T any](w http.ResponseWriter, r *http.Request, status int, data T) {
	encoded, err := json.Marshal(data)
	if err != nil {
		writeMeetingError(w, r, http.StatusInternalServerError, "INTERNAL_ERROR", "The response could not be generated. Retry or contact support with the request ID.")
		return
	}
	writeMeetingRaw(w, r, status, encoded)
}

func writeMeetingRaw(w http.ResponseWriter, r *http.Request, status int, data json.RawMessage) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(meetingAPIResponse{Data: data, RequestID: r.Header.Get("X-Request-ID")})
}

func writeMeetingError(w http.ResponseWriter, r *http.Request, status int, code, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(meetingAPIResponse{
		Error:     &meetingAPIErrorBody{Code: code, Message: message},
		RequestID: r.Header.Get("X-Request-ID"),
	})
}

func writeMeetingDomainError(w http.ResponseWriter, r *http.Request, err error) {
	status, code, message := meetingErrorMapping(err)
	writeMeetingError(w, r, status, code, message)
}

func meetingErrorMapping(err error) (int, string, string) {
	status, code, fallback := meetingErrorStatusAndCode(err)
	return status, code, supportMessage(err, fallback)
}

func meetingErrorStatusAndCode(err error) (int, string, string) {
	switch {
	case errors.Is(err, ErrMeetingIdentityRequired):
		return http.StatusUnauthorized, "UNAUTHORIZED", "Sign in to continue."
	case errors.Is(err, ErrMeetingAccessDenied):
		return http.StatusForbidden, "FORBIDDEN", "You do not have permission to perform this action in this meeting."
	case errors.Is(err, ErrMeetingRoomNotFound):
		return http.StatusNotFound, "NOT_FOUND", "The requested meeting was not found."
	case errors.Is(err, ErrMeetingParticipantNotFound):
		return http.StatusNotFound, "NOT_FOUND", "That participant is no longer in this meeting."
	case errors.Is(err, ErrMeetingRecordingNotFound):
		return http.StatusNotFound, "NOT_FOUND", "The requested recording was not found."
	case errors.Is(err, ErrMeetingConflict):
		return http.StatusConflict, "CONFLICT", "The meeting changed since you loaded it. Reload and try again."
	case errors.Is(err, ErrMeetingRoomEnded):
		return http.StatusConflict, "ROOM_ENDED", "This meeting has ended and no longer accepts changes."
	case errors.Is(err, ErrMeetingPresenterRequired):
		return http.StatusConflict, "PRESENTER_REQUIRED", "A presenter must be assigned before this action is available."
	case errors.Is(err, ErrMeetingInvalidRequest), errors.Is(err, ErrMeetingSignalTarget), errors.Is(err, ErrInvalidSupportJSON):
		return http.StatusBadRequest, "INVALID_REQUEST", "One or more request fields are invalid. Check the identifiers and values and retry."
	default:
		return http.StatusInternalServerError, "INTERNAL_ERROR", "Something went wrong. Include the request ID when contacting support."
	}
}

func decodeMeetingJSON[T any](w http.ResponseWriter, r *http.Request, maxBytes int64) (T, error) {
	var value T
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBytes))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&value); err != nil {
		return value, fmt.Errorf("%w: %v", ErrInvalidSupportJSON, err)
	}
	var trailing struct{}
	if err := decoder.Decode(&trailing); err != io.EOF {
		return value, fmt.Errorf("%w: request body must contain a single JSON object", ErrInvalidSupportJSON)
	}
	return value, nil
}

func meetingPaging(r *http.Request) (int, int, error) {
	limit := 50
	if raw := strings.TrimSpace(r.URL.Query().Get("limit")); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil || parsed < 0 {
			return 0, 0, fmt.Errorf("%w: invalid limit", ErrMeetingInvalidRequest)
		}
		limit = parsed
	}
	offset := 0
	if raw := strings.TrimSpace(r.URL.Query().Get("offset")); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil || parsed < 0 {
			return 0, 0, fmt.Errorf("%w: invalid offset", ErrMeetingInvalidRequest)
		}
		offset = parsed
	}
	return limit, offset, nil
}

type createMeetingRoomRequest struct {
	Name string `json:"name"`
}

type meetingParticipantRequest struct {
	ParticipantID string `json:"participant_id"`
}

type meetingMuteRequest struct {
	ParticipantID string `json:"participant_id"`
	Muted         bool   `json:"muted"`
}

type meetingHandRequest struct {
	ParticipantID string `json:"participant_id"`
	Raised        bool   `json:"raised"`
}

type meetingSegmentRequest struct {
	FileID      string `json:"file_id"`
	ContentType string `json:"content_type"`
	DurationMS  int64  `json:"duration_ms"`
}

func (h *meetingHTTPHandler) identity(r *http.Request) Identity {
	ident, _ := SupportIdentityFromContext(r.Context())
	return ident
}

func (h *meetingHTTPHandler) createRoom(w http.ResponseWriter, r *http.Request) {
	body, err := decodeMeetingJSON[createMeetingRoomRequest](w, r, h.maxBody)
	if err != nil {
		writeMeetingDomainError(w, r, err)
		return
	}
	room, err := h.service.CreateRoom(r.Context(), h.identity(r), body.Name)
	if err != nil {
		writeMeetingDomainError(w, r, err)
		return
	}
	writeMeetingData(w, r, http.StatusCreated, room)
}

func (h *meetingHTTPHandler) listRooms(w http.ResponseWriter, r *http.Request) {
	limit, offset, err := meetingPaging(r)
	if err != nil {
		writeMeetingDomainError(w, r, err)
		return
	}
	rooms, err := h.service.ListRooms(r.Context(), h.identity(r), MeetingRoomQuery{
		Status: MeetingRoomStatus(strings.TrimSpace(r.URL.Query().Get("status"))),
		Limit:  limit,
		Offset: offset,
	})
	if err != nil {
		writeMeetingDomainError(w, r, err)
		return
	}
	writeMeetingData(w, r, http.StatusOK, rooms)
}

func (h *meetingHTTPHandler) getRoom(w http.ResponseWriter, r *http.Request) {
	room, err := h.service.GetRoom(r.Context(), h.identity(r), r.PathValue("id"))
	if err != nil {
		writeMeetingDomainError(w, r, err)
		return
	}
	writeMeetingData(w, r, http.StatusOK, room)
}

func (h *meetingHTTPHandler) endRoom(w http.ResponseWriter, r *http.Request) {
	room, err := h.service.EndRoom(r.Context(), h.identity(r), r.PathValue("id"))
	if err != nil {
		writeMeetingDomainError(w, r, err)
		return
	}
	writeMeetingData(w, r, http.StatusOK, room)
}

func (h *meetingHTTPHandler) participants(w http.ResponseWriter, r *http.Request) {
	participants, err := h.service.Participants(r.Context(), h.identity(r), r.PathValue("id"))
	if err != nil {
		writeMeetingDomainError(w, r, err)
		return
	}
	writeMeetingData(w, r, http.StatusOK, participants)
}

func (h *meetingHTTPHandler) setPresenter(w http.ResponseWriter, r *http.Request) {
	body, err := decodeMeetingJSON[meetingParticipantRequest](w, r, h.maxBody)
	if err != nil {
		writeMeetingDomainError(w, r, err)
		return
	}
	room, err := h.service.SetPresenter(r.Context(), h.identity(r), r.PathValue("id"), body.ParticipantID)
	if err != nil {
		writeMeetingDomainError(w, r, err)
		return
	}
	writeMeetingData(w, r, http.StatusOK, room)
}

func (h *meetingHTTPHandler) mute(w http.ResponseWriter, r *http.Request) {
	body, err := decodeMeetingJSON[meetingMuteRequest](w, r, h.maxBody)
	if err != nil {
		writeMeetingDomainError(w, r, err)
		return
	}
	participant, err := h.service.Mute(r.Context(), h.identity(r), r.PathValue("id"), body.ParticipantID, body.Muted)
	if err != nil {
		writeMeetingDomainError(w, r, err)
		return
	}
	writeMeetingData(w, r, http.StatusOK, participant)
}

func (h *meetingHTTPHandler) kick(w http.ResponseWriter, r *http.Request) {
	body, err := decodeMeetingJSON[meetingParticipantRequest](w, r, h.maxBody)
	if err != nil {
		writeMeetingDomainError(w, r, err)
		return
	}
	if err := h.service.Kick(r.Context(), h.identity(r), r.PathValue("id"), body.ParticipantID); err != nil {
		writeMeetingDomainError(w, r, err)
		return
	}
	writeMeetingData(w, r, http.StatusOK, map[string]string{"status": "removed"})
}

func (h *meetingHTTPHandler) raiseHand(w http.ResponseWriter, r *http.Request) {
	body, err := decodeMeetingJSON[meetingHandRequest](w, r, h.maxBody)
	if err != nil {
		writeMeetingDomainError(w, r, err)
		return
	}
	participant, err := h.service.RaiseHand(r.Context(), h.identity(r), r.PathValue("id"), body.ParticipantID, body.Raised)
	if err != nil {
		writeMeetingDomainError(w, r, err)
		return
	}
	writeMeetingData(w, r, http.StatusOK, participant)
}

func (h *meetingHTTPHandler) startRecording(w http.ResponseWriter, r *http.Request) {
	recording, err := h.service.StartRecording(r.Context(), h.identity(r), r.PathValue("id"))
	if err != nil {
		writeMeetingDomainError(w, r, err)
		return
	}
	writeMeetingData(w, r, http.StatusCreated, recording)
}

func (h *meetingHTTPHandler) listRecordings(w http.ResponseWriter, r *http.Request) {
	recordings, err := h.service.Recordings(r.Context(), h.identity(r), r.PathValue("id"))
	if err != nil {
		writeMeetingDomainError(w, r, err)
		return
	}
	writeMeetingData(w, r, http.StatusOK, recordings)
}

func (h *meetingHTTPHandler) getRecording(w http.ResponseWriter, r *http.Request) {
	recording, err := h.service.Recording(r.Context(), h.identity(r), r.PathValue("id"), r.PathValue("recordingID"))
	if err != nil {
		writeMeetingDomainError(w, r, err)
		return
	}
	writeMeetingData(w, r, http.StatusOK, recording)
}

func (h *meetingHTTPHandler) stopRecording(w http.ResponseWriter, r *http.Request) {
	recording, err := h.service.StopRecording(r.Context(), h.identity(r), r.PathValue("id"), r.PathValue("recordingID"))
	if err != nil {
		writeMeetingDomainError(w, r, err)
		return
	}
	writeMeetingData(w, r, http.StatusOK, recording)
}

func (h *meetingHTTPHandler) addSegment(w http.ResponseWriter, r *http.Request) {
	body, err := decodeMeetingJSON[meetingSegmentRequest](w, r, h.maxBody)
	if err != nil {
		writeMeetingDomainError(w, r, err)
		return
	}
	segment, err := h.service.AddRecordingSegment(r.Context(), h.identity(r), r.PathValue("id"), r.PathValue("recordingID"), body.FileID, body.ContentType, body.DurationMS)
	if err != nil {
		writeMeetingDomainError(w, r, err)
		return
	}
	writeMeetingData(w, r, http.StatusCreated, segment)
}

func (h *meetingHTTPHandler) listSegments(w http.ResponseWriter, r *http.Request) {
	segments, err := h.service.RecordingSegments(r.Context(), h.identity(r), r.PathValue("id"), r.PathValue("recordingID"))
	if err != nil {
		writeMeetingDomainError(w, r, err)
		return
	}
	writeMeetingData(w, r, http.StatusOK, segments)
}

func (h *meetingHTTPHandler) events(w http.ResponseWriter, r *http.Request) {
	limit, offset, err := meetingPaging(r)
	if err != nil {
		writeMeetingDomainError(w, r, err)
		return
	}
	events, err := h.service.Events(r.Context(), h.identity(r), r.PathValue("id"), limit, offset)
	if err != nil {
		writeMeetingDomainError(w, r, err)
		return
	}
	writeMeetingData(w, r, http.StatusOK, events)
}

func (h *meetingHTTPHandler) metrics(w http.ResponseWriter, r *http.Request) {
	if IdentityRole(h.identity(r)) != RoleAdmin {
		writeMeetingError(w, r, http.StatusForbidden, "FORBIDDEN", "Only administrators can read meeting metrics.")
		return
	}
	writeMeetingData(w, r, http.StatusOK, h.service.Metrics().Snapshot())
}
