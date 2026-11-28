package veritystream_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/Natykufsky/veritystream"
	testiam "github.com/Natykufsky/veritystream/adapters/verityiam"
)

type fixedSupportClock struct{ at time.Time }

func (c fixedSupportClock) Now() time.Time { return c.at }

type supportEnvelope struct {
	Data  json.RawMessage `json:"data"`
	Error *struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
	RequestID string `json:"request_id"`
}

func supportTestIdentity(userID, role, tenant string) veritystream.Identity {
	return veritystream.Identity{
		ClientID:   userID,
		SenderName: userID,
		Metadata: map[string]string{
			veritystream.IdentityRoleKey:   role,
			veritystream.IdentityTenantKey: tenant,
		},
	}
}

func supportRequest(t *testing.T, handler http.Handler, method, path string, identity veritystream.Identity, body any, headers map[string]string) *httptest.ResponseRecorder {
	t.Helper()
	var payload []byte
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("marshal request: %v", err)
		}
		payload = encoded
	}
	req := httptest.NewRequest(method, path, bytes.NewReader(payload))
	for key, value := range headers {
		req.Header.Set(key, value)
	}
	currentTestIdentity = identity
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	return rec
}

var currentTestIdentity veritystream.Identity

func decodeSupportEnvelope(t *testing.T, rec *httptest.ResponseRecorder) supportEnvelope {
	t.Helper()
	var envelope supportEnvelope
	if err := json.Unmarshal(rec.Body.Bytes(), &envelope); err != nil {
		t.Fatalf("decode envelope: %v", err)
	}
	if rec.Header().Get("X-Request-ID") == "" {
		t.Fatal("missing X-Request-ID header")
	}
	return envelope
}

func decodeSupportTicket(t *testing.T, rec *httptest.ResponseRecorder) veritystream.SupportTicket {
	t.Helper()
	envelope := decodeSupportEnvelope(t, rec)
	var ticket veritystream.SupportTicket
	if err := json.Unmarshal(envelope.Data, &ticket); err != nil {
		t.Fatalf("decode ticket: %v", err)
	}
	return ticket
}

func supportStatus(t *testing.T, rec *httptest.ResponseRecorder, want int) {
	t.Helper()
	if rec.Code != want {
		t.Fatalf("status = %d, want %d; body=%s", rec.Code, want, rec.Body.String())
	}
}

func newSupportTestHandler(t *testing.T) (http.Handler, *veritystream.SupportService) {
	t.Helper()
	store := veritystream.NewMemorySupportTicketStore()
	sla := veritystream.NewMemorySupportSLAPolicyStore(fixedSupportClock{at: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)})
	outbox := veritystream.NewMemorySupportOutboxStore()
	service, err := veritystream.NewSupportService(store, nil, veritystream.DefaultSupportPolicy,
		veritystream.WithSupportClock(fixedSupportClock{at: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}),
		veritystream.WithSupportSLAPolicies(sla),
		veritystream.WithSupportOutbox(outbox),
	)
	if err != nil {
		t.Fatalf("new service: %v", err)
	}
	handler, err := veritystream.SupportHandler(veritystream.SupportHandlerConfig{
		Service:          service,
		IdentityResolver: func(*http.Request) (veritystream.Identity, error) { return currentTestIdentity, nil },
		IdempotencyStore: veritystream.NewMemorySupportIdempotencyStore(time.Minute),
	})
	if err != nil {
		t.Fatalf("new handler: %v", err)
	}
	return handler, service
}

func TestSupportHTTP_TicketLifecycleAndIDOR(t *testing.T) {
	customer := supportTestIdentity("u-1", veritystream.RoleCustomer, "acme")
	foreign := supportTestIdentity("u-2", veritystream.RoleCustomer, "beta")
	agent := supportTestIdentity("a-1", veritystream.RoleAgent, "acme")
	admin := supportTestIdentity("root", veritystream.RoleAdmin, "")

	handler, service := newSupportTestHandler(t)
	supportStatus(t, supportRequest(t, handler, http.MethodPost, "/tickets", customer, map[string]string{}, nil), http.StatusUnprocessableEntity)
	supportStatus(t, supportRequest(t, handler, http.MethodPost, "/tickets", customer, map[string]any{"subject": "x", "unexpected": true}, nil), http.StatusBadRequest)

	idempotencyHeaders := map[string]string{"Idempotency-Key": "create-ticket-1"}
	createdRec := supportRequest(t, handler, http.MethodPost, "/tickets", customer, map[string]string{
		"subject": "Cannot export", "tenant_id": "beta", "priority": "high",
	}, idempotencyHeaders)
	supportStatus(t, createdRec, http.StatusCreated)
	created := decodeSupportTicket(t, createdRec)
	if created.TenantID != "acme" || created.RequesterID != "u-1" || created.Priority != veritystream.SupportTicketPriorityHigh {
		t.Fatalf("unexpected created ticket: %+v", created)
	}

	replay := supportRequest(t, handler, http.MethodPost, "/tickets", customer, map[string]string{"subject": "Cannot export"}, idempotencyHeaders)
	supportStatus(t, replay, http.StatusCreated)
	if replayed := decodeSupportTicket(t, replay); replayed.ID != created.ID {
		t.Fatalf("idempotent replay created %s, want %s", replayed.ID, created.ID)
	}

	supportStatus(t, supportRequest(t, handler, http.MethodGet, "/tickets/"+created.ID, foreign, nil, nil), http.StatusForbidden)
	supportStatus(t, supportRequest(t, handler, http.MethodGet, "/tickets/"+created.ID, agent, nil, nil), http.StatusOK)
	supportStatus(t, supportRequest(t, handler, http.MethodPatch, "/tickets/"+created.ID, customer, map[string]string{"subject": "hacked"}, nil), http.StatusForbidden)

	patchRec := supportRequest(t, handler, http.MethodPatch, "/tickets/"+created.ID, agent, map[string]string{"subject": "Cannot export CSV"}, nil)
	supportStatus(t, patchRec, http.StatusOK)
	if updated := decodeSupportTicket(t, patchRec); updated.Subject != "Cannot export CSV" {
		t.Fatalf("patch did not apply: %+v", updated)
	}

	statusRec := supportRequest(t, handler, http.MethodPost, "/tickets/"+created.ID+"/status", agent, map[string]string{"status": "resolved"}, nil)
	supportStatus(t, statusRec, http.StatusOK)
	supportStatus(t, supportRequest(t, handler, http.MethodPost, "/tickets/"+created.ID+"/status", agent, map[string]string{"status": "pending"}, nil), http.StatusConflict)

	assignRec := supportRequest(t, handler, http.MethodPost, "/tickets/"+created.ID+"/assign", agent, map[string]string{"assignee_id": "a-1"}, nil)
	supportStatus(t, assignRec, http.StatusOK)
	if assigned := decodeSupportTicket(t, assignRec); assigned.AssigneeID != "a-1" {
		t.Fatalf("assign did not apply: %+v", assigned)
	}

	listRec := supportRequest(t, handler, http.MethodGet, "/tickets?q=Cannot", customer, nil, nil)
	supportStatus(t, listRec, http.StatusOK)
	var listed []veritystream.SupportTicket
	if err := json.Unmarshal(decodeSupportEnvelope(t, listRec).Data, &listed); err != nil {
		t.Fatalf("decode list: %v", err)
	}
	if len(listed) != 1 || listed[0].ID != created.ID {
		t.Fatalf("unexpected list: %+v", listed)
	}

	eventsRec := supportRequest(t, handler, http.MethodGet, "/tickets/"+created.ID+"/events", agent, nil, nil)
	supportStatus(t, eventsRec, http.StatusOK)
	var events []veritystream.SupportAuditEvent
	if err := json.Unmarshal(decodeSupportEnvelope(t, eventsRec).Data, &events); err != nil {
		t.Fatalf("decode events: %v", err)
	}
	if len(events) < 4 {
		t.Fatalf("expected audit events, got %d", len(events))
	}

	supportStatus(t, supportRequest(t, handler, http.MethodDelete, "/tickets/"+created.ID, admin, nil, nil), http.StatusOK)
	supportStatus(t, supportRequest(t, handler, http.MethodGet, "/tickets/"+created.ID, agent, nil, nil), http.StatusNotFound)
	if len(service.AuditOutbox().Events()) == 0 {
		t.Fatal("expected audit events in outbox")
	}
}

func TestSupportHTTP_RepliesAndInternalNotes(t *testing.T) {
	customer := supportTestIdentity("u-1", veritystream.RoleCustomer, "acme")
	agent := supportTestIdentity("a-1", veritystream.RoleAgent, "acme")
	store := veritystream.NewMemorySupportTicketStore()
	service, err := veritystream.NewSupportService(store, nil, veritystream.DefaultSupportPolicy)
	if err != nil {
		t.Fatalf("new service: %v", err)
	}
	ticket, err := service.Create(context.Background(), customer, veritystream.SupportTicket{Subject: "Chat", TenantID: "acme"})
	if err != nil {
		t.Fatalf("create ticket: %v", err)
	}
	handler, err := veritystream.SupportHandler(veritystream.SupportHandlerConfig{
		Service:          service,
		IdentityResolver: func(r *http.Request) (veritystream.Identity, error) { return identityFromTest(r), nil },
	})
	if err != nil {
		t.Fatalf("new handler: %v", err)
	}
	supportStatus(t, supportRequest(t, handler, http.MethodPost, "/tickets/"+ticket.ID+"/replies", customer, map[string]string{
		"body": "public reply", "visibility": "internal",
	}, nil), http.StatusForbidden)
	supportStatus(t, supportRequest(t, handler, http.MethodPost, "/tickets/"+ticket.ID+"/replies", customer, map[string]string{
		"body": "public reply",
	}, nil), http.StatusServiceUnavailable)
	supportStatus(t, supportRequest(t, handler, http.MethodPost, "/tickets/"+ticket.ID+"/replies", agent, map[string]string{
		"body": "internal note", "visibility": "internal",
	}, nil), http.StatusServiceUnavailable)
}

func identityFromTest(*http.Request) veritystream.Identity {
	return currentTestIdentity
}

func TestSupportHTTP_AuthenticationValidationAndRateLimit(t *testing.T) {
	identity := supportTestIdentity("u-1", veritystream.RoleCustomer, "acme")
	store := veritystream.NewMemorySupportTicketStore()
	service, err := veritystream.NewSupportService(store, nil, veritystream.DefaultSupportPolicy)
	if err != nil {
		t.Fatalf("new service: %v", err)
	}
	handler, err := veritystream.SupportHandler(veritystream.SupportHandlerConfig{
		Service: service,
		IdentityResolver: func(*http.Request) (veritystream.Identity, error) {
			return veritystream.Identity{}, errors.New("no session")
		},
	})
	if err != nil {
		t.Fatalf("new handler: %v", err)
	}
	supportStatus(t, supportRequest(t, handler, http.MethodGet, "/tickets", identity, nil, nil), http.StatusUnauthorized)

	handler, err = veritystream.SupportHandler(veritystream.SupportHandlerConfig{
		Service:          service,
		IdentityResolver: func(*http.Request) (veritystream.Identity, error) { return identity, nil },
		RateLimiter:      veritystream.NewMemorySupportRateLimiter(1, time.Minute),
	})
	if err != nil {
		t.Fatalf("new rate-limited handler: %v", err)
	}
	supportStatus(t, supportRequest(t, handler, http.MethodGet, "/tickets", identity, nil, nil), http.StatusOK)
	supportStatus(t, supportRequest(t, handler, http.MethodGet, "/tickets", identity, nil, nil), http.StatusTooManyRequests)
}

func TestSupportHTTP_SLAAndOutboxAdministration(t *testing.T) {
	clock := fixedSupportClock{at: time.Date(2026, 2, 1, 10, 0, 0, 0, time.UTC)}
	customer := supportTestIdentity("u-1", veritystream.RoleCustomer, "acme")
	admin := supportTestIdentity("root", veritystream.RoleAdmin, "acme")
	store := veritystream.NewMemorySupportTicketStore()
	sla := veritystream.NewMemorySupportSLAPolicyStore(clock)
	outbox := veritystream.NewMemorySupportOutboxStore(clock)
	service, err := veritystream.NewSupportService(store, nil, veritystream.DefaultSupportPolicy,
		veritystream.WithSupportClock(clock), veritystream.WithSupportSLAPolicies(sla), veritystream.WithSupportOutbox(outbox))
	if err != nil {
		t.Fatalf("new service: %v", err)
	}
	handler, err := veritystream.SupportHandler(veritystream.SupportHandlerConfig{
		Service:          service,
		IdentityResolver: func(r *http.Request) (veritystream.Identity, error) { return identityFromTest(r), nil },
	})
	if err != nil {
		t.Fatalf("new handler: %v", err)
	}
	supportStatus(t, supportRequest(t, handler, http.MethodGet, "/sla/policies", customer, nil, nil), http.StatusForbidden)
	policyRec := supportRequest(t, handler, http.MethodPost, "/sla/policies", admin, map[string]string{
		"tenant_id": "acme", "priority": "high", "first_response_due": "1h", "resolution_due": "4h",
	}, nil)
	supportStatus(t, policyRec, http.StatusOK)

	ticketRec := supportRequest(t, handler, http.MethodPost, "/tickets", customer, map[string]string{
		"subject": "Urgent", "priority": "high",
	}, nil)
	supportStatus(t, ticketRec, http.StatusCreated)
	ticket := decodeSupportTicket(t, ticketRec)
	if !ticket.FirstResponseDueAt.Equal(clock.Now().Add(time.Hour)) || !ticket.ResolutionDueAt.Equal(clock.Now().Add(4*time.Hour)) {
		t.Fatalf("SLA deadlines not applied: %+v", ticket)
	}

	_, err = service.EnqueueNotification(context.Background(), veritystream.SupportOutboxMessage{
		TicketID: ticket.ID, TenantID: "acme", Channel: "email", Recipient: "u@example.com",
		Template: "ticket_created", IdempotencyKey: "notif-1",
	})
	if err != nil {
		t.Fatalf("enqueue notification: %v", err)
	}
	outboxRec := supportRequest(t, handler, http.MethodGet, "/notifications/outbox", admin, nil, nil)
	supportStatus(t, outboxRec, http.StatusOK)
	var messages []veritystream.SupportOutboxMessage
	if err := json.Unmarshal(decodeSupportEnvelope(t, outboxRec).Data, &messages); err != nil {
		t.Fatalf("decode outbox: %v", err)
	}
	if len(messages) != 1 || messages[0].Channel != "email" {
		t.Fatalf("unexpected outbox: %+v", messages)
	}
}

func TestSupportHandler_BasePath(t *testing.T) {
	identity := supportTestIdentity("u-1", veritystream.RoleCustomer, "acme")
	service, err := veritystream.NewSupportService(veritystream.NewMemorySupportTicketStore(), nil, veritystream.DefaultSupportPolicy)
	if err != nil {
		t.Fatalf("new service: %v", err)
	}
	handler, err := veritystream.SupportHandler(veritystream.SupportHandlerConfig{
		Service:          service,
		IdentityResolver: func(*http.Request) (veritystream.Identity, error) { return identity, nil },
		BasePath:         "/api/v1/support",
	})
	if err != nil {
		t.Fatalf("new handler: %v", err)
	}
	req := httptest.NewRequest(http.MethodGet, "/api/v1/support/tickets", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	supportStatus(t, rec, http.StatusOK)
}

func TestVerityIAMAdapter_IdentityMapping(t *testing.T) {
	session := testiam.Session{
		UserID:          "user-1",
		Email:           "user@example.com",
		TenantID:        "tenant-1",
		RoleKey:         "support_agent",
		Permissions:     []string{"tickets.read", "tickets.write"},
		IsPlatformAdmin: false,
	}
	identity, err := testiam.IdentityFromSession(session)
	if err != nil {
		t.Fatalf("IdentityFromSession: %v", err)
	}
	if veritystream.IdentityRole(identity) != veritystream.RoleAgent || veritystream.IdentityTenant(identity) != "tenant-1" {
		t.Fatalf("unexpected identity: %+v", identity)
	}
	session.IsPlatformAdmin = true
	session.RoleKey = "customer"
	identity, err = testiam.IdentityFromSession(session)
	if err != nil {
		t.Fatalf("IdentityFromSession admin: %v", err)
	}
	if veritystream.IdentityRole(identity) != veritystream.RoleAdmin {
		t.Fatalf("platform admin role = %q", veritystream.IdentityRole(identity))
	}
	if _, err := testiam.IdentityFromSession(testiam.Session{}); !errors.Is(err, testiam.ErrSessionUnavailable) {
		t.Fatalf("empty session error = %v", err)
	}
}
