package veritystream

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
)

// SupportHandlerConfig configures the mountable support REST handler.
type SupportHandlerConfig struct {
	// Service is the authoritative support service. When nil, one is built from Store, Hub, and Policy.
	Service *SupportService
	Store   SupportTicketStore
	Hub     *Hub
	Policy  SupportPolicy
	// IdentityResolver defaults to SupportIdentityFromContext. Never defaults to DefaultAuthorizer.
	IdentityResolver SupportIdentityResolver
	// BasePath is stripped before routing when non-empty (for example "/api/v1/support").
	BasePath string
	// MaxRequestBodyBytes caps JSON request bodies (default 1 MiB).
	MaxRequestBodyBytes int64
	RateLimiter         SupportRateLimiter
	IdempotencyStore    SupportIdempotencyStore
	// FileServer enables POST /tickets/{id}/attachments.
	FileServer *FileServer
	// ChannelAdapters enable verified POST /webhooks/{channel} ingestion, keyed by channel.
	ChannelAdapters map[string]SupportChannelAdapter
}

type supportHTTPHandler struct {
	service         *SupportService
	resolver        SupportIdentityResolver
	mux             *http.ServeMux
	maxBody         int64
	rateLimiter     SupportRateLimiter
	idempotency     SupportIdempotencyStore
	fileServer      *FileServer
	channelAdapters map[string]SupportChannelAdapter
}

// SupportHandler returns an HTTP handler exposing the support REST API.
func SupportHandler(cfg SupportHandlerConfig) (http.Handler, error) {
	service := cfg.Service
	if service == nil {
		var err error
		service, err = NewSupportService(cfg.Store, cfg.Hub, cfg.Policy)
		if err != nil {
			return nil, err
		}
	}
	resolver := cfg.IdentityResolver
	if resolver == nil {
		resolver = func(r *http.Request) (Identity, error) {
			return SupportIdentityFromContext(r.Context())
		}
	}
	maxBody := cfg.MaxRequestBodyBytes
	if maxBody <= 0 {
		maxBody = 1 << 20
	}
	rateLimiter := cfg.RateLimiter
	if rateLimiter == nil {
		rateLimiter = NewMemorySupportRateLimiter(300, time.Minute)
	}
	h := &supportHTTPHandler{
		service:         service,
		resolver:        resolver,
		mux:             http.NewServeMux(),
		maxBody:         maxBody,
		rateLimiter:     rateLimiter,
		idempotency:     cfg.IdempotencyStore,
		fileServer:      cfg.FileServer,
		channelAdapters: cloneSupportChannelAdapters(cfg.ChannelAdapters),
	}
	h.routes()
	var handler http.Handler = h
	if base := strings.TrimRight(strings.TrimSpace(cfg.BasePath), "/"); base != "" {
		if !strings.HasPrefix(base, "/") {
			return nil, errors.New("veritystream: SupportHandlerConfig.BasePath must start with '/'")
		}
		handler = http.StripPrefix(base, h)
	}
	return handler, nil
}

func (h *supportHTTPHandler) routes() {
	h.mux.HandleFunc("POST /tickets", h.createTicket)
	h.mux.HandleFunc("GET /tickets", h.listTickets)
	h.mux.HandleFunc("GET /tickets/search", h.searchTickets)
	h.mux.HandleFunc("GET /tickets/{id}", h.getTicket)
	h.mux.HandleFunc("PATCH /tickets/{id}", h.updateTicket)
	h.mux.HandleFunc("DELETE /tickets/{id}", h.deleteTicket)
	h.mux.HandleFunc("POST /tickets/{id}/status", h.setTicketStatus)
	h.mux.HandleFunc("POST /tickets/{id}/assign", h.assignTicket)
	h.mux.HandleFunc("POST /tickets/{id}/replies", h.replyToTicket)
	h.mux.HandleFunc("GET /tickets/{id}/messages", h.ticketMessages)
	h.mux.HandleFunc("GET /tickets/{id}/events", h.ticketEvents)
	h.mux.HandleFunc("POST /tickets/{id}/attachments", h.uploadAttachment)
	h.mux.HandleFunc("GET /sla/policies", h.listSLAPolicies)
	h.mux.HandleFunc("POST /sla/policies", h.upsertSLAPolicy)
	h.mux.HandleFunc("GET /notifications/outbox", h.listOutbox)
	h.mux.HandleFunc("GET /metrics", h.getMetrics)
	h.mux.HandleFunc("POST /webhooks/{channel}", h.webhookNotConfigured)
	h.mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		writeSupportError(w, r, http.StatusNotFound, "NOT_FOUND", "The requested support route was not found.")
	})
}

func (h *supportHTTPHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	requestID := strings.TrimSpace(r.Header.Get("X-Request-ID"))
	if requestID == "" {
		requestID = uuid.NewString()
	}
	w.Header().Set("X-Request-ID", requestID)
	r.Header.Set("X-Request-ID", requestID)

	if channel, ok := supportWebhookChannel(r); ok {
		h.handleWebhook(w, r, channel)
		return
	}
	identity, err := h.resolver(r)
	if err != nil || strings.TrimSpace(identity.ClientID) == "" || identity.ClientID == "anonymous" {
		writeSupportDomainError(w, r, ErrSupportIdentityRequired)
		return
	}
	rateKey := identity.ClientID + "|" + r.Method + "|" + r.URL.Path
	if !h.rateLimiter.Allow(r.Context(), rateKey) {
		writeSupportError(w, r, http.StatusTooManyRequests, "RATE_LIMITED", "Too many requests. Slow down and retry shortly.")
		return
	}
	ctx := WithSupportIdentity(r.Context(), identity)
	if r.Method == http.MethodPost || r.Method == http.MethodPatch || r.Method == http.MethodDelete {
		version, supplied, err := parseSupportIfMatch(r.Header.Get("If-Match"))
		if err != nil {
			writeSupportError(w, r, http.StatusBadRequest, "INVALID_REQUEST", "invalid If-Match header")
			return
		}
		if supplied {
			ctx = WithSupportExpectedVersion(ctx, version)
		}
	}
	r = r.WithContext(ctx)
	h.mux.ServeHTTP(w, r)
}

func (h *supportHTTPHandler) webhookNotConfigured(w http.ResponseWriter, r *http.Request) {
	writeSupportError(w, r, http.StatusNotFound, "NOT_FOUND", "The requested webhook channel is not configured.")
}

func supportWebhookChannel(r *http.Request) (string, bool) {
	if r == nil || r.Method != http.MethodPost {
		return "", false
	}
	const prefix = "/webhooks/"
	if !strings.HasPrefix(r.URL.Path, prefix) {
		return "", false
	}
	channel := strings.ToLower(strings.TrimSpace(strings.TrimPrefix(r.URL.Path, prefix)))
	if channel == "" || strings.Contains(channel, "/") {
		return "", false
	}
	return channel, true
}

func parseSupportIfMatch(raw string) (int64, bool, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0, false, nil
	}
	if strings.HasPrefix(strings.ToLower(raw), "w/") {
		raw = strings.TrimSpace(raw[2:])
	}
	raw = strings.Trim(raw, `"`)
	version, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || version < 0 {
		return 0, false, errors.New("veritystream: invalid If-Match version")
	}
	return version, true, nil
}

func (h *supportHTTPHandler) handleWebhook(w http.ResponseWriter, r *http.Request, channel string) {
	adapter, ok := h.channelAdapters[channel]
	if !ok {
		writeSupportError(w, r, http.StatusNotFound, "NOT_FOUND", "The requested webhook channel is not configured.")
		return
	}
	rateKey := "webhook|" + channel + "|" + r.RemoteAddr
	if !h.rateLimiter.Allow(r.Context(), rateKey) {
		writeSupportError(w, r, http.StatusTooManyRequests, "RATE_LIMITED", "Too many requests. Slow down and retry shortly.")
		return
	}
	body, err := adapter.Verify(r)
	if err != nil {
		if errors.Is(err, ErrSupportWebhookVerificationFailed) {
			writeSupportDomainError(w, r, err)
			return
		}
		writeSupportError(w, r, http.StatusBadRequest, "INVALID_SIGNATURE", "The webhook request could not be verified. Check the signature headers and body.")
		return
	}
	message, err := adapter.Parse(body)
	if err != nil {
		writeSupportDomainError(w, r, err)
		return
	}
	message.Channel = channel
	message, err = validateSupportInboundMessage(message)
	if err != nil {
		writeSupportDomainError(w, r, err)
		return
	}
	ticket, err := h.service.Store().GetTicket(r.Context(), message.TicketID)
	if err != nil {
		writeSupportDomainError(w, r, err)
		return
	}
	if message.TenantID != "" && ticket.TenantID != "" && message.TenantID != ticket.TenantID {
		writeSupportDomainError(w, r, ErrSupportAccessDenied)
		return
	}
	identity := supportInboundIdentity(message, ticket)
	ctx := supportInboundContext(r.Context(), identity)
	clone := r.Clone(ctx)
	clone.Header.Set("Idempotency-Key", message.IdempotencyKey)
	h.idempotent(w, clone, "POST /webhooks/"+channel, func(recorder http.ResponseWriter) {
		if err := h.service.Reply(ctx, identity, ticket.ID, message.Body, ChatVisibilityPublic); err != nil {
			writeSupportDomainError(recorder, clone, err)
			return
		}
		writeSupportData(recorder, clone, http.StatusAccepted, struct {
			Status string `json:"status"`
		}{Status: "published"})
	})
}

type supportAPIErrorBody struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

type supportAPIResponse struct {
	Data      json.RawMessage      `json:"data,omitempty"`
	Error     *supportAPIErrorBody `json:"error,omitempty"`
	RequestID string               `json:"request_id,omitempty"`
}

func supportRequestID(r *http.Request) string {
	return r.Header.Get("X-Request-ID")
}

func writeSupportData[T any](w http.ResponseWriter, r *http.Request, status int, data T) {
	encoded, err := json.Marshal(data)
	if err != nil {
		writeSupportError(w, r, http.StatusInternalServerError, "INTERNAL_ERROR", "The response could not be generated. Retry or contact support with the request ID.")
		return
	}
	writeSupportRaw(w, r, status, encoded)
}

func writeSupportRaw(w http.ResponseWriter, r *http.Request, status int, data json.RawMessage) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(supportAPIResponse{Data: data, RequestID: supportRequestID(r)})
}

func writeSupportError(w http.ResponseWriter, r *http.Request, status int, code, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(supportAPIResponse{
		Error:     &supportAPIErrorBody{Code: code, Message: message},
		RequestID: supportRequestID(r),
	})
}

func writeSupportDomainError(w http.ResponseWriter, r *http.Request, err error) {
	status, code, message := supportErrorMapping(err)
	writeSupportError(w, r, status, code, message)
}

func supportErrorMapping(err error) (int, string, string) {
	status, code, fallback := supportErrorStatusAndCode(err)
	return status, code, supportMessage(err, fallback)
}

func supportErrorStatusAndCode(err error) (int, string, string) {
	switch {
	case errors.Is(err, ErrSupportWebhookVerificationFailed):
		return http.StatusUnauthorized, "INVALID_SIGNATURE", "The webhook signature is invalid or missing. Verify the channel secret and timestamp."
	case errors.Is(err, ErrSupportIdentityRequired):
		return http.StatusUnauthorized, "UNAUTHORIZED", "Sign in to continue."
	case errors.Is(err, ErrSupportAccessDenied):
		return http.StatusForbidden, "FORBIDDEN", "You do not have permission to perform this action."
	case errors.Is(err, ErrSupportTicketNotFound):
		return http.StatusNotFound, "NOT_FOUND", "The requested ticket was not found."
	case errors.Is(err, ErrSupportSLAPolicyNotFound):
		return http.StatusNotFound, "NOT_FOUND", "The requested SLA policy was not found."
	case errors.Is(err, ErrInvalidSupportTicketTransition):
		return http.StatusConflict, "INVALID_TRANSITION", "That status change is not allowed from the ticket's current status."
	case errors.Is(err, ErrSupportTicketConflict), errors.Is(err, ErrSupportOutboxConflict):
		return http.StatusConflict, "CONFLICT", "The resource changed since you loaded it. Reload it and try again."
	case errors.Is(err, ErrSupportOutboxNotLeased):
		return http.StatusConflict, "CONFLICT", "This delivery is currently owned by another worker. Retry shortly."
	case errors.Is(err, ErrInvalidSupportJSON):
		return http.StatusBadRequest, "INVALID_REQUEST", "The request body must be a single valid JSON object with known fields."
	case errors.Is(err, ErrInvalidSupportTicketQuery), errors.Is(err, ErrInvalidSupportIdempotencyKey):
		return http.StatusBadRequest, "INVALID_REQUEST", "One or more request parameters are invalid. Check the filters, pagination, or idempotency key."
	case errors.Is(err, ErrSupportTicketSubjectRequired):
		return http.StatusUnprocessableEntity, "VALIDATION_ERROR", "A subject is required."
	case errors.Is(err, ErrSupportTicketSubjectTooLong):
		return http.StatusUnprocessableEntity, "VALIDATION_ERROR", fmt.Sprintf("The subject is too long. Use at most %d characters.", MaxSupportTicketSubjectLength)
	case errors.Is(err, ErrSupportTicketRequesterRequired):
		return http.StatusUnprocessableEntity, "VALIDATION_ERROR", "A requester is required."
	case errors.Is(err, ErrInvalidSupportTicketStatus):
		return http.StatusUnprocessableEntity, "VALIDATION_ERROR", "The status is not supported. Use open, pending, resolved, or closed."
	case errors.Is(err, ErrInvalidSupportTicketPriority):
		return http.StatusUnprocessableEntity, "VALIDATION_ERROR", "The priority is not supported. Use low, normal, high, or urgent."
	case errors.Is(err, ErrSupportTicketIDMismatch):
		return http.StatusUnprocessableEntity, "VALIDATION_ERROR", "The ticket ID in the body must match the ID in the URL."
	case errors.Is(err, ErrInvalidSupportTicketSLA), errors.Is(err, ErrInvalidSupportSLAPolicy):
		return http.StatusUnprocessableEntity, "VALIDATION_ERROR", "The SLA values are invalid. Check deadlines and escalation levels."
	case errors.Is(err, ErrInvalidSupportOutboxMessage):
		return http.StatusUnprocessableEntity, "VALIDATION_ERROR", "The notification request is incomplete or invalid."
	case errors.Is(err, ErrInvalidSupportChatMessage), errors.Is(err, ErrClientInternalVisibility):
		return http.StatusUnprocessableEntity, "VALIDATION_ERROR", "The reply is invalid. Internal notes must be created by an agent."
	case errors.Is(err, ErrInvalidSupportInboundMessage), errors.Is(err, ErrInvalidIdentifier):
		return http.StatusUnprocessableEntity, "VALIDATION_ERROR", "The webhook payload is invalid or contains unsafe identifiers."
	case errors.Is(err, ErrSupportHubUnavailable):
		return http.StatusServiceUnavailable, "HUB_UNAVAILABLE", "Real-time delivery is not configured. Retry later or contact support."
	case errors.Is(err, ErrSupportSLANotUpdatable):
		return http.StatusServiceUnavailable, "SLA_UNAVAILABLE", "The configured ticket store cannot persist SLA updates. Configure an SLA-capable store."
	case errors.Is(err, ErrSupportMetricsUnavailable):
		return http.StatusServiceUnavailable, "METRICS_UNAVAILABLE", "Metrics are not enabled for this deployment."
	case errors.Is(err, ErrSupportOutboxUnavailable):
		return http.StatusServiceUnavailable, "OUTBOX_UNAVAILABLE", "The notification outbox is not configured for this deployment."
	case errors.Is(err, ErrSupportSLAPoliciesUnavailable):
		return http.StatusServiceUnavailable, "SLA_UNAVAILABLE", "SLA policies are not configured for this deployment."
	case errors.Is(err, ErrSupportIdempotencyUnavailable):
		return http.StatusServiceUnavailable, "IDEMPOTENCY_UNAVAILABLE", "Idempotency storage is not configured. Configure it before accepting webhooks."
	case errors.Is(err, ErrSupportFileServerUnavailable):
		return http.StatusServiceUnavailable, "FILE_SERVER_UNAVAILABLE", "Attachment uploads are not configured for this deployment."
	default:
		return http.StatusInternalServerError, "INTERNAL_ERROR", "Something went wrong. Include the request ID when contacting support."
	}
}

func decodeSupportJSON[T any](w http.ResponseWriter, r *http.Request, maxBytes int64) (T, error) {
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

func supportIdentity(r *http.Request) (Identity, error) {
	return SupportIdentityFromContext(r.Context())
}

func supportLimit(r *http.Request, defaultValue, maxValue int) (int, error) {
	raw := strings.TrimSpace(r.URL.Query().Get("limit"))
	if raw == "" {
		return defaultValue, nil
	}
	parsed, err := strconv.Atoi(raw)
	if err != nil || parsed < 0 || parsed > maxValue {
		return 0, ErrInvalidSupportTicketQuery
	}
	return parsed, nil
}

func supportOffset(r *http.Request) (int, error) {
	raw := strings.TrimSpace(r.URL.Query().Get("offset"))
	if raw == "" {
		return 0, nil
	}
	parsed, err := strconv.Atoi(raw)
	if err != nil || parsed < 0 {
		return 0, ErrInvalidSupportTicketQuery
	}
	return parsed, nil
}

func parseSupportTicketQuery(r *http.Request) (SupportTicketQuery, error) {
	q := SupportTicketQuery{
		TenantID:    strings.TrimSpace(r.URL.Query().Get("tenant_id")),
		RequesterID: strings.TrimSpace(r.URL.Query().Get("requester_id")),
		AssigneeID:  strings.TrimSpace(r.URL.Query().Get("assignee_id")),
		Q:           strings.TrimSpace(r.URL.Query().Get("q")),
	}
	if raw := strings.TrimSpace(r.URL.Query().Get("status")); raw != "" {
		status, err := ParseSupportTicketStatus(raw)
		if err != nil {
			return SupportTicketQuery{}, err
		}
		q.Status = status
	}
	if raw := strings.TrimSpace(r.URL.Query().Get("priority")); raw != "" {
		priority, err := ParseSupportTicketPriority(raw)
		if err != nil {
			return SupportTicketQuery{}, err
		}
		q.Priority = priority
	}
	if raw := strings.TrimSpace(r.URL.Query().Get("after")); raw != "" {
		after, err := time.Parse(time.RFC3339Nano, raw)
		if err != nil {
			return SupportTicketQuery{}, ErrInvalidSupportTicketQuery
		}
		q.After = after.UTC()
	}
	var err error
	if q.Limit, err = supportLimit(r, 50, MaxSupportTicketPageSize); err != nil {
		return SupportTicketQuery{}, err
	}
	if q.Offset, err = supportOffset(r); err != nil {
		return SupportTicketQuery{}, err
	}
	if err := validateSupportTicketQuery(q); err != nil {
		return SupportTicketQuery{}, err
	}
	return q, nil
}

func validateSupportCustomMeta(meta map[string]string) error {
	if len(meta) > 32 {
		return fmt.Errorf("%w: custom_meta exceeds 32 entries", ErrInvalidIdentifier)
	}
	for key, value := range meta {
		if strings.TrimSpace(key) == "" || utf8.RuneCountInString(key) > 128 || utf8.RuneCountInString(value) > 512 {
			return ErrInvalidIdentifier
		}
	}
	return nil
}

func (h *supportHTTPHandler) idempotent(w http.ResponseWriter, r *http.Request, scope string, next func(http.ResponseWriter)) {
	key := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	if key == "" {
		next(w)
		return
	}
	if err := validateID(key); err != nil {
		writeSupportDomainError(w, r, ErrInvalidSupportIdempotencyKey)
		return
	}
	if h.idempotency == nil {
		writeSupportDomainError(w, r, ErrSupportIdempotencyUnavailable)
		return
	}
	identity, err := supportIdentity(r)
	if err != nil {
		writeSupportDomainError(w, r, err)
		return
	}
	fullScope := identity.ClientID + "|" + scope
	record, ok, err := h.idempotency.LoadSupportIdempotency(r.Context(), fullScope, key)
	if err != nil {
		writeSupportDomainError(w, r, err)
		return
	}
	if ok {
		copySupportRecorder(w, nil, record.Status, record.Body)
		return
	}
	recorder := newSupportRecorder()
	next(recorder)
	if recorder.status >= 200 && recorder.status < 300 {
		if err := h.idempotency.SaveSupportIdempotency(r.Context(), fullScope, key, SupportIdempotencyRecord{
			Status: recorder.status,
			Body:   recorder.body.Bytes(),
		}); err != nil {
			writeSupportDomainError(w, r, err)
			return
		}
	}
	copySupportRecorder(w, recorder.header, recorder.status, recorder.body.Bytes())
}

type supportRecorder struct {
	header http.Header
	body   bytes.Buffer
	status int
}

func newSupportRecorder() *supportRecorder {
	return &supportRecorder{header: make(http.Header), status: http.StatusOK}
}

func (r *supportRecorder) Header() http.Header { return r.header }

func (r *supportRecorder) Write(data []byte) (int, error) { return r.body.Write(data) }

func (r *supportRecorder) WriteHeader(status int) { r.status = status }

func copySupportRecorder(w http.ResponseWriter, header http.Header, status int, body []byte) {
	for key, values := range header {
		for _, value := range values {
			w.Header().Add(key, value)
		}
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(body)
}

type createSupportTicketRequest struct {
	Subject     string            `json:"subject"`
	TenantID    string            `json:"tenant_id,omitempty"`
	RequesterID string            `json:"requester_id,omitempty"`
	AssigneeID  string            `json:"assignee_id,omitempty"`
	Priority    string            `json:"priority,omitempty"`
	CustomMeta  map[string]string `json:"custom_meta,omitempty"`
}

func (h *supportHTTPHandler) createTicket(w http.ResponseWriter, r *http.Request) {
	identity, err := supportIdentity(r)
	if err != nil {
		writeSupportDomainError(w, r, err)
		return
	}
	input, err := decodeSupportJSON[createSupportTicketRequest](w, r, h.maxBody)
	if err != nil {
		writeSupportDomainError(w, r, err)
		return
	}
	priority := SupportTicketPriorityNormal
	if input.Priority != "" {
		priority, err = ParseSupportTicketPriority(input.Priority)
		if err != nil {
			writeSupportDomainError(w, r, err)
			return
		}
	}
	if err := validateSupportCustomMeta(input.CustomMeta); err != nil {
		writeSupportDomainError(w, r, err)
		return
	}
	role := IdentityRole(identity)
	tenant := IdentityTenant(identity)
	ticket := SupportTicket{
		TenantID:    input.TenantID,
		Subject:     input.Subject,
		RequesterID: input.RequesterID,
		AssigneeID:  input.AssigneeID,
		Priority:    priority,
		CustomMeta:  input.CustomMeta,
	}
	if role != RoleAgent && role != RoleAdmin {
		ticket.TenantID = tenant
		ticket.RequesterID = identity.ClientID
		ticket.AssigneeID = ""
	} else if role == RoleAgent {
		if tenant == "" {
			writeSupportDomainError(w, r, ErrSupportAccessDenied)
			return
		}
		if ticket.TenantID != "" && ticket.TenantID != tenant {
			writeSupportDomainError(w, r, ErrSupportAccessDenied)
			return
		}
		ticket.TenantID = tenant
	}
	h.idempotent(w, r, "POST /tickets", func(recorder http.ResponseWriter) {
		created, err := h.service.Create(r.Context(), identity, ticket)
		if err != nil {
			writeSupportDomainError(recorder, r, err)
			return
		}
		writeSupportData(recorder, r, http.StatusCreated, created)
	})
}

func (h *supportHTTPHandler) listTickets(w http.ResponseWriter, r *http.Request) {
	identity, err := supportIdentity(r)
	if err != nil {
		writeSupportDomainError(w, r, err)
		return
	}
	q, err := parseSupportTicketQuery(r)
	if err != nil {
		writeSupportDomainError(w, r, err)
		return
	}
	tickets, err := h.service.List(r.Context(), identity, q)
	if err != nil {
		writeSupportDomainError(w, r, err)
		return
	}
	writeSupportData(w, r, http.StatusOK, tickets)
}

func (h *supportHTTPHandler) searchTickets(w http.ResponseWriter, r *http.Request) {
	if strings.TrimSpace(r.URL.Query().Get("q")) == "" {
		writeSupportError(w, r, http.StatusBadRequest, "INVALID_REQUEST", "q is required")
		return
	}
	started := time.Now()
	h.listTickets(w, r)
	h.service.Metrics().RecordSearch(time.Since(started))
}

func (h *supportHTTPHandler) getTicket(w http.ResponseWriter, r *http.Request) {
	identity, err := supportIdentity(r)
	if err != nil {
		writeSupportDomainError(w, r, err)
		return
	}
	ticket, err := h.service.Get(r.Context(), identity, r.PathValue("id"))
	if err != nil {
		writeSupportDomainError(w, r, err)
		return
	}
	writeSupportData(w, r, http.StatusOK, ticket)
}

type updateSupportTicketRequest struct {
	Subject    *string            `json:"subject,omitempty"`
	Priority   *string            `json:"priority,omitempty"`
	AssigneeID *string            `json:"assignee_id,omitempty"`
	CustomMeta *map[string]string `json:"custom_meta,omitempty"`
}

func (h *supportHTTPHandler) updateTicket(w http.ResponseWriter, r *http.Request) {
	identity, err := supportIdentity(r)
	if err != nil {
		writeSupportDomainError(w, r, err)
		return
	}
	input, err := decodeSupportJSON[updateSupportTicketRequest](w, r, h.maxBody)
	if err != nil {
		writeSupportDomainError(w, r, err)
		return
	}
	current, err := h.service.Get(r.Context(), identity, r.PathValue("id"))
	if err != nil {
		writeSupportDomainError(w, r, err)
		return
	}
	if input.Subject != nil {
		current.Subject = *input.Subject
	}
	if input.Priority != nil {
		current.Priority, err = ParseSupportTicketPriority(*input.Priority)
		if err != nil {
			writeSupportDomainError(w, r, err)
			return
		}
	}
	if input.AssigneeID != nil {
		current.AssigneeID = strings.TrimSpace(*input.AssigneeID)
		if current.AssigneeID != "" {
			if err := validateID(current.AssigneeID); err != nil {
				writeSupportDomainError(w, r, err)
				return
			}
		}
	}
	if input.CustomMeta != nil {
		if err := validateSupportCustomMeta(*input.CustomMeta); err != nil {
			writeSupportDomainError(w, r, err)
			return
		}
		current.CustomMeta = *input.CustomMeta
	}
	h.idempotent(w, r, "PATCH /tickets/"+current.ID, func(recorder http.ResponseWriter) {
		updated, err := h.service.Update(r.Context(), identity, current)
		if err != nil {
			writeSupportDomainError(recorder, r, err)
			return
		}
		writeSupportData(recorder, r, http.StatusOK, updated)
	})
}

func (h *supportHTTPHandler) deleteTicket(w http.ResponseWriter, r *http.Request) {
	identity, err := supportIdentity(r)
	if err != nil {
		writeSupportDomainError(w, r, err)
		return
	}
	h.idempotent(w, r, "DELETE /tickets/"+r.PathValue("id"), func(recorder http.ResponseWriter) {
		if err := h.service.Delete(r.Context(), identity, r.PathValue("id")); err != nil {
			writeSupportDomainError(recorder, r, err)
			return
		}
		writeSupportData(recorder, r, http.StatusOK, struct {
			Status string `json:"status"`
		}{Status: "deleted"})
	})
}

type supportStatusRequest struct {
	Status string `json:"status"`
}

func (h *supportHTTPHandler) setTicketStatus(w http.ResponseWriter, r *http.Request) {
	identity, err := supportIdentity(r)
	if err != nil {
		writeSupportDomainError(w, r, err)
		return
	}
	input, err := decodeSupportJSON[supportStatusRequest](w, r, h.maxBody)
	if err != nil {
		writeSupportDomainError(w, r, err)
		return
	}
	status, err := ParseSupportTicketStatus(input.Status)
	if err != nil {
		writeSupportDomainError(w, r, err)
		return
	}
	h.idempotent(w, r, "POST /tickets/"+r.PathValue("id")+"/status", func(recorder http.ResponseWriter) {
		updated, err := h.service.SetStatus(r.Context(), identity, r.PathValue("id"), status)
		if err != nil {
			writeSupportDomainError(recorder, r, err)
			return
		}
		writeSupportData(recorder, r, http.StatusOK, updated)
	})
}

type supportAssignRequest struct {
	AssigneeID string `json:"assignee_id"`
}

func (h *supportHTTPHandler) assignTicket(w http.ResponseWriter, r *http.Request) {
	identity, err := supportIdentity(r)
	if err != nil {
		writeSupportDomainError(w, r, err)
		return
	}
	input, err := decodeSupportJSON[supportAssignRequest](w, r, h.maxBody)
	if err != nil {
		writeSupportDomainError(w, r, err)
		return
	}
	h.idempotent(w, r, "POST /tickets/"+r.PathValue("id")+"/assign", func(recorder http.ResponseWriter) {
		updated, err := h.service.Assign(r.Context(), identity, r.PathValue("id"), input.AssigneeID)
		if err != nil {
			writeSupportDomainError(recorder, r, err)
			return
		}
		writeSupportData(recorder, r, http.StatusOK, updated)
	})
}

type supportReplyRequest struct {
	Body        string   `json:"body"`
	Visibility  string   `json:"visibility,omitempty"`
	Attachments []string `json:"attachments,omitempty"`
}

func (h *supportHTTPHandler) replyToTicket(w http.ResponseWriter, r *http.Request) {
	identity, err := supportIdentity(r)
	if err != nil {
		writeSupportDomainError(w, r, err)
		return
	}
	input, err := decodeSupportJSON[supportReplyRequest](w, r, h.maxBody)
	if err != nil {
		writeSupportDomainError(w, r, err)
		return
	}
	visibility := ChatVisibility(strings.ToLower(strings.TrimSpace(input.Visibility)))
	if visibility == "" {
		visibility = ChatVisibilityPublic
	}
	if visibility != ChatVisibilityPublic && visibility != ChatVisibilityInternal {
		writeSupportError(w, r, http.StatusUnprocessableEntity, "VALIDATION_ERROR", "invalid visibility")
		return
	}
	if utf8.RuneCountInString(input.Body) > MaxSupportChatBodyLength {
		writeSupportError(w, r, http.StatusUnprocessableEntity, "VALIDATION_ERROR", "reply body is too long")
		return
	}
	if len(input.Attachments) > MaxSupportChatAttachments {
		writeSupportError(w, r, http.StatusUnprocessableEntity, "VALIDATION_ERROR", "too many attachments")
		return
	}
	h.idempotent(w, r, "POST /tickets/"+r.PathValue("id")+"/replies", func(recorder http.ResponseWriter) {
		if err := h.service.Reply(r.Context(), identity, r.PathValue("id"), input.Body, visibility); err != nil {
			writeSupportDomainError(recorder, r, err)
			return
		}
		writeSupportData(recorder, r, http.StatusAccepted, struct {
			Status string `json:"status"`
		}{Status: "published"})
	})
}

func (h *supportHTTPHandler) ticketMessages(w http.ResponseWriter, r *http.Request) {
	identity, err := supportIdentity(r)
	if err != nil {
		writeSupportDomainError(w, r, err)
		return
	}
	ticket, err := h.service.Get(r.Context(), identity, r.PathValue("id"))
	if err != nil {
		writeSupportDomainError(w, r, err)
		return
	}
	limit, err := supportLimit(r, 50, 500)
	if err != nil {
		writeSupportDomainError(w, r, err)
		return
	}
	query := HistoryQuery{
		RoomID:  ticket.RoomID,
		SinceID: strings.TrimSpace(r.URL.Query().Get("since_id")),
		Limit:   limit,
		Types:   []MessageType{MsgChatMessage},
	}
	if raw := strings.TrimSpace(r.URL.Query().Get("before")); raw != "" {
		before, err := time.Parse(time.RFC3339Nano, raw)
		if err != nil {
			writeSupportError(w, r, http.StatusBadRequest, "INVALID_REQUEST", "invalid before timestamp")
			return
		}
		query.Before = before.UTC()
	}
	hub := h.service.Hub()
	messages := make([]Message, 0)
	if hub != nil {
		if hub.config.MessageStore != nil {
			messages, err = hub.config.MessageStore.ListMessages(r.Context(), query)
			if err != nil {
				writeSupportDomainError(w, r, err)
				return
			}
		} else {
			messages = filterAndPaginateMessages(hub.RoomHistory(ticket.RoomID, query.SinceID), query)
		}
	}
	writeSupportData(w, r, http.StatusOK, filterSupportChatMessages(messages, identity))
}

func filterSupportChatMessages(messages []Message, identity Identity) []Message {
	role := IdentityRole(identity)
	visible := make([]Message, 0, len(messages))
	for _, message := range messages {
		if message.Type != MsgChatMessage {
			continue
		}
		if role == RoleAdmin || role == RoleAgent {
			visible = append(visible, message)
			continue
		}
		var payload ChatMessagePayload
		if err := json.Unmarshal(message.Payload, &payload); err != nil {
			continue
		}
		if payload.Visibility == ChatVisibilityInternal {
			continue
		}
		visible = append(visible, message)
	}
	return visible
}

func (h *supportHTTPHandler) ticketEvents(w http.ResponseWriter, r *http.Request) {
	identity, err := supportIdentity(r)
	if err != nil {
		writeSupportDomainError(w, r, err)
		return
	}
	ticket, err := h.service.Get(r.Context(), identity, r.PathValue("id"))
	if err != nil {
		writeSupportDomainError(w, r, err)
		return
	}
	store := h.service.AuditOutbox()
	if store == nil {
		writeSupportData(w, r, http.StatusOK, []SupportAuditEvent{})
		return
	}
	events := store.Events()
	filtered := make([]SupportAuditEvent, 0, len(events))
	for _, event := range events {
		if event.TicketID == ticket.ID {
			filtered = append(filtered, event)
		}
	}
	writeSupportData(w, r, http.StatusOK, filtered)
}

func (h *supportHTTPHandler) uploadAttachment(w http.ResponseWriter, r *http.Request) {
	identity, err := supportIdentity(r)
	if err != nil {
		writeSupportDomainError(w, r, err)
		return
	}
	ticket, err := h.service.Get(r.Context(), identity, r.PathValue("id"))
	if err != nil {
		writeSupportDomainError(w, r, err)
		return
	}
	if !AuthorizeSupportTicket(identity, ticket, SupportActionReply, h.service.Policy()) {
		writeSupportDomainError(w, r, ErrSupportAccessDenied)
		return
	}
	if h.fileServer == nil {
		writeSupportDomainError(w, r, ErrSupportFileServerUnavailable)
		return
	}
	clone := r.Clone(r.Context())
	query := clone.URL.Query()
	query.Set("room", ticket.RoomID)
	clone.URL.RawQuery = query.Encode()
	auth := func(*http.Request, string) (Identity, bool, error) { return identity, true, nil }
	h.fileServer.handleDirectUpload(w, clone, auth)
}

type supportSLAPolicyRequest struct {
	TenantID            string   `json:"tenant_id,omitempty"`
	Priority            string   `json:"priority,omitempty"`
	FirstResponseDue    string   `json:"first_response_due"`
	ResolutionDue       string   `json:"resolution_due"`
	EscalationTargetIDs []string `json:"escalation_target_ids,omitempty"`
}

func (h *supportHTTPHandler) listSLAPolicies(w http.ResponseWriter, r *http.Request) {
	identity, err := requireSupportManager(r)
	if err != nil {
		writeSupportDomainError(w, r, err)
		return
	}
	store := h.service.SLAPolicies()
	if store == nil {
		writeSupportDomainError(w, r, ErrSupportSLAPoliciesUnavailable)
		return
	}
	tenant := IdentityTenant(identity)
	if IdentityRole(identity) == RoleAgent && tenant == "" {
		writeSupportDomainError(w, r, ErrSupportAccessDenied)
		return
	}
	policies, err := store.ListSupportSLAPolicies(r.Context(), tenant)
	if err != nil {
		writeSupportDomainError(w, r, err)
		return
	}
	writeSupportData(w, r, http.StatusOK, policies)
}

func (h *supportHTTPHandler) upsertSLAPolicy(w http.ResponseWriter, r *http.Request) {
	_, err := requireSupportAdmin(r)
	if err != nil {
		writeSupportDomainError(w, r, err)
		return
	}
	store := h.service.SLAPolicies()
	if store == nil {
		writeSupportDomainError(w, r, ErrSupportSLAPoliciesUnavailable)
		return
	}
	input, err := decodeSupportJSON[supportSLAPolicyRequest](w, r, h.maxBody)
	if err != nil {
		writeSupportDomainError(w, r, err)
		return
	}
	priority := SupportTicketPriorityNormal
	if input.Priority != "" {
		priority, err = ParseSupportTicketPriority(input.Priority)
		if err != nil {
			writeSupportDomainError(w, r, err)
			return
		}
	}
	firstResponse, err := time.ParseDuration(input.FirstResponseDue)
	if err != nil {
		writeSupportDomainError(w, r, ErrInvalidSupportSLAPolicy)
		return
	}
	resolution, err := time.ParseDuration(input.ResolutionDue)
	if err != nil {
		writeSupportDomainError(w, r, ErrInvalidSupportSLAPolicy)
		return
	}
	policy, err := store.UpsertSupportSLAPolicy(r.Context(), SupportSLAPolicy{
		TenantID:            input.TenantID,
		Priority:            priority,
		FirstResponseDue:    firstResponse,
		ResolutionDue:       resolution,
		EscalationTargetIDs: input.EscalationTargetIDs,
	})
	if err != nil {
		writeSupportDomainError(w, r, err)
		return
	}
	writeSupportData(w, r, http.StatusOK, policy)
}

func (h *supportHTTPHandler) listOutbox(w http.ResponseWriter, r *http.Request) {
	identity, err := requireSupportAdmin(r)
	if err != nil {
		writeSupportDomainError(w, r, err)
		return
	}
	store := h.service.Outbox()
	if store == nil {
		writeSupportDomainError(w, r, ErrSupportOutboxUnavailable)
		return
	}
	limit, err := supportLimit(r, 50, MaxSupportTicketPageSize)
	if err != nil {
		writeSupportDomainError(w, r, err)
		return
	}
	messages, err := store.ListSupportOutbox(r.Context(), IdentityTenant(identity), limit)
	if err != nil {
		writeSupportDomainError(w, r, err)
		return
	}
	writeSupportData(w, r, http.StatusOK, messages)
}

func (h *supportHTTPHandler) getMetrics(w http.ResponseWriter, r *http.Request) {
	if _, err := requireSupportAdmin(r); err != nil {
		writeSupportDomainError(w, r, err)
		return
	}
	metrics := h.service.Metrics()
	if metrics == nil {
		writeSupportDomainError(w, r, ErrSupportMetricsUnavailable)
		return
	}
	writeSupportData(w, r, http.StatusOK, metrics.Snapshot())
}

func requireSupportManager(r *http.Request) (Identity, error) {
	identity, err := supportIdentity(r)
	if err != nil {
		return Identity{}, err
	}
	role := IdentityRole(identity)
	if role != RoleAdmin && role != RoleAgent {
		return Identity{}, ErrSupportAccessDenied
	}
	return identity, nil
}

func requireSupportAdmin(r *http.Request) (Identity, error) {
	identity, err := supportIdentity(r)
	if err != nil {
		return Identity{}, err
	}
	if IdentityRole(identity) != RoleAdmin {
		return Identity{}, ErrSupportAccessDenied
	}
	return identity, nil
}
