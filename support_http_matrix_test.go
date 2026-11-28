package veritystream_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Natykufsky/veritystream"
)

func supportRequestRaw(t *testing.T, handler http.Handler, method, path string, identity veritystream.Identity, payload []byte, headers map[string]string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, path, bytes.NewReader(payload))
	for key, value := range headers {
		req.Header.Set(key, value)
	}
	currentTestIdentity = identity
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	return rec
}

func TestSupportHTTP_OptimisticConcurrency(t *testing.T) {
	customer := supportTestIdentity("u-1", veritystream.RoleCustomer, "acme")
	agent := supportTestIdentity("a-1", veritystream.RoleAgent, "acme")
	handler, _ := newSupportTestHandler(t)
	created := decodeSupportTicket(t, supportRequest(t, handler, http.MethodPost, "/tickets", customer, map[string]string{
		"subject": "Concurrency",
	}, nil))
	if created.Version != 1 {
		t.Fatalf("initial version = %d, want 1", created.Version)
	}
	headers := map[string]string{"If-Match": `"1"`}
	updated := supportRequest(t, handler, http.MethodPatch, "/tickets/"+created.ID, agent, map[string]string{
		"subject": "Concurrency updated",
	}, headers)
	supportStatus(t, updated, http.StatusOK)
	if decodeSupportTicket(t, updated).Version != 2 {
		t.Fatalf("updated ticket version = %d, want 2", decodeSupportTicket(t, updated).Version)
	}
	supportStatus(t, supportRequest(t, handler, http.MethodPatch, "/tickets/"+created.ID, agent, map[string]string{
		"subject": "Stale write",
	}, headers), http.StatusConflict)
	supportStatus(t, supportRequest(t, handler, http.MethodPatch, "/tickets/"+created.ID, agent, map[string]string{
		"subject": "Bad ETag",
	}, map[string]string{"If-Match": "abc"}), http.StatusBadRequest)
	supportStatus(t, supportRequest(t, handler, http.MethodPatch, "/tickets/"+created.ID, agent, map[string]string{
		"subject": "Zero version",
	}, map[string]string{"If-Match": "0"}), http.StatusConflict)
	current := decodeSupportTicket(t, supportRequest(t, handler, http.MethodGet, "/tickets/"+created.ID, customer, nil, nil))
	if current.Subject != "Concurrency updated" || current.Version != 2 {
		t.Fatalf("stale write changed ticket: %+v", current)
	}
}

func TestSupportHTTP_AttachmentUpload(t *testing.T) {
	storage, err := veritystream.NewLocalStorage(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	hub := veritystream.NewHub(storage)
	customer := supportTestIdentity("u-1", veritystream.RoleCustomer, "acme")
	foreign := supportTestIdentity("u-2", veritystream.RoleCustomer, "beta")
	service, err := veritystream.NewSupportService(veritystream.NewMemorySupportTicketStore(), hub, veritystream.DefaultSupportPolicy)
	if err != nil {
		t.Fatal(err)
	}
	ticket, err := service.Create(t.Context(), customer, veritystream.SupportTicket{Subject: "Attachment ticket"})
	if err != nil {
		t.Fatal(err)
	}
	handler, err := veritystream.SupportHandler(veritystream.SupportHandlerConfig{
		Service:          service,
		IdentityResolver: func(*http.Request) (veritystream.Identity, error) { return currentTestIdentity, nil },
		FileServer:       veritystream.NewFileServer(hub),
	})
	if err != nil {
		t.Fatal(err)
	}
	body, contentType := supportMultipartBody(t, "invoice.txt", "invoice contents")
	headers := map[string]string{"Content-Type": contentType}
	rec := supportRequestRaw(t, handler, http.MethodPost,
		"/tickets/"+ticket.ID+"/attachments?room=chat%3Aevil", customer, body, headers)
	supportStatus(t, rec, http.StatusCreated)
	var metadata veritystream.FileMetadata
	if err := json.Unmarshal(rec.Body.Bytes(), &metadata); err != nil {
		t.Fatalf("decode upload: %v", err)
	}
	if metadata.RoomID != ticket.RoomID {
		t.Fatalf("upload room = %q, want %q", metadata.RoomID, ticket.RoomID)
	}
	supportStatus(t, supportRequestRaw(t, handler, http.MethodPost,
		"/tickets/"+ticket.ID+"/attachments", foreign, body, headers), http.StatusForbidden)

	withoutFiles, err := veritystream.SupportHandler(veritystream.SupportHandlerConfig{
		Service:          service,
		IdentityResolver: func(*http.Request) (veritystream.Identity, error) { return currentTestIdentity, nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	supportStatus(t, supportRequestRaw(t, withoutFiles, http.MethodPost,
		"/tickets/"+ticket.ID+"/attachments", customer, body, headers), http.StatusServiceUnavailable)
}

func supportMultipartBody(t *testing.T, filename, content string) ([]byte, string) {
	t.Helper()
	var buffer bytes.Buffer
	writer := multipart.NewWriter(&buffer)
	part, err := writer.CreateFormFile("file", filename)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.WriteString(part, content); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	return buffer.Bytes(), writer.FormDataContentType()
}

type supportTestChannelAdapter struct {
	secret string
}

func (a supportTestChannelAdapter) Verify(r *http.Request) ([]byte, error) {
	if r.Header.Get("X-Signature") != a.secret {
		return nil, fmt.Errorf("%w: bad signature", veritystream.ErrSupportWebhookVerificationFailed)
	}
	return io.ReadAll(io.LimitReader(r.Body, 1<<20))
}

func (a supportTestChannelAdapter) Parse(body []byte) (veritystream.SupportInboundMessage, error) {
	var payload struct {
		TicketID       string `json:"ticket_id"`
		TenantID       string `json:"tenant_id"`
		SenderID       string `json:"sender_id"`
		Body           string `json:"body"`
		IdempotencyKey string `json:"idempotency_key"`
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&payload); err != nil {
		return veritystream.SupportInboundMessage{}, fmt.Errorf("%w: %v", veritystream.ErrInvalidSupportInboundMessage, err)
	}
	return veritystream.SupportInboundMessage{
		TicketID:       payload.TicketID,
		TenantID:       payload.TenantID,
		SenderID:       payload.SenderID,
		Body:           payload.Body,
		IdempotencyKey: payload.IdempotencyKey,
	}, nil
}

func TestSupportHTTP_WebhookInboundVerificationAndIdempotency(t *testing.T) {
	storage, err := veritystream.NewLocalStorage(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	hub := veritystream.NewHub(storage)
	customer := supportTestIdentity("u-1", veritystream.RoleCustomer, "acme")
	service, err := veritystream.NewSupportService(veritystream.NewMemorySupportTicketStore(), hub, veritystream.DefaultSupportPolicy)
	if err != nil {
		t.Fatal(err)
	}
	ticket, err := service.Create(t.Context(), customer, veritystream.SupportTicket{Subject: "Webhook ticket"})
	if err != nil {
		t.Fatal(err)
	}
	handler, err := veritystream.SupportHandler(veritystream.SupportHandlerConfig{
		Service:          service,
		IdentityResolver: func(*http.Request) (veritystream.Identity, error) { return currentTestIdentity, nil },
		IdempotencyStore: veritystream.NewMemorySupportIdempotencyStore(time.Minute),
		ChannelAdapters: map[string]veritystream.SupportChannelAdapter{
			"webhook": supportTestChannelAdapter{secret: "valid-signature"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	anonymous := veritystream.Identity{}
	payload, err := json.Marshal(map[string]string{
		"ticket_id": ticket.ID, "tenant_id": "acme", "sender_id": "external-1",
		"body": "Gateway reply", "idempotency_key": "delivery-1",
	})
	if err != nil {
		t.Fatal(err)
	}
	headers := map[string]string{"X-Signature": "valid-signature"}
	rec := supportRequestRaw(t, handler, http.MethodPost, "/webhooks/webhook", anonymous, payload, headers)
	supportStatus(t, rec, http.StatusAccepted)
	replay := supportRequestRaw(t, handler, http.MethodPost, "/webhooks/webhook", anonymous, payload, headers)
	supportStatus(t, replay, http.StatusAccepted)
	if !bytes.Equal(rec.Body.Bytes(), replay.Body.Bytes()) {
		t.Fatalf("idempotent replay differed: %q vs %q", rec.Body.String(), replay.Body.String())
	}

	events := service.AuditOutbox().Events()
	replies := 0
	for _, event := range events {
		if event.TicketID == ticket.ID && event.Action == veritystream.SupportTicketActionReplied {
			replies++
		}
	}
	if replies != 1 {
		t.Fatalf("reply audit events = %d, want 1", replies)
	}
	noSignature := supportRequestRaw(t, handler, http.MethodPost, "/webhooks/webhook", anonymous, payload, nil)
	supportStatus(t, noSignature, http.StatusUnauthorized)
	if message := decodeSupportEnvelope(t, noSignature).Error; message == nil || !strings.Contains(message.Message, "signature is invalid") {
		t.Fatalf("bad signature error = %+v", message)
	}
	unknown := supportRequestRaw(t, handler, http.MethodPost, "/webhooks/unknown", anonymous, payload, headers)
	supportStatus(t, unknown, http.StatusNotFound)
	foreignPayload, err := json.Marshal(map[string]string{
		"ticket_id": ticket.ID, "tenant_id": "beta", "sender_id": "external-1",
		"body": "Cross-tenant", "idempotency_key": "delivery-2",
	})
	if err != nil {
		t.Fatal(err)
	}
	supportStatus(t, supportRequestRaw(t, handler, http.MethodPost, "/webhooks/webhook", anonymous, foreignPayload, headers), http.StatusForbidden)
	badPayload, err := json.Marshal(map[string]string{"ticket_id": ticket.ID, "body": "Missing ids"})
	if err != nil {
		t.Fatal(err)
	}
	supportStatus(t, supportRequestRaw(t, handler, http.MethodPost, "/webhooks/webhook", anonymous, badPayload, headers), http.StatusUnprocessableEntity)
}

func TestSupportHTTP_ValidationNotFoundAndIsolation(t *testing.T) {
	customer := supportTestIdentity("u-1", veritystream.RoleCustomer, "acme")
	foreign := supportTestIdentity("u-2", veritystream.RoleCustomer, "beta")
	handler, _ := newSupportTestHandler(t)
	created := decodeSupportTicket(t, supportRequest(t, handler, http.MethodPost, "/tickets", customer, map[string]string{
		"subject": "Isolation",
	}, nil))
	supportStatus(t, supportRequest(t, handler, http.MethodGet, "/tickets/missing-ticket", customer, nil, nil), http.StatusNotFound)
	supportStatus(t, supportRequest(t, handler, http.MethodGet, "/tickets/"+created.ID, foreign, nil, nil), http.StatusForbidden)
	supportStatus(t, supportRequest(t, handler, http.MethodPost, "/tickets/"+created.ID+"/status", customer, map[string]string{
		"status": "invalid",
	}, nil), http.StatusUnprocessableEntity)
	supportStatus(t, supportRequest(t, handler, http.MethodGet, "/tickets?limit=501", customer, nil, nil), http.StatusBadRequest)
	supportStatus(t, supportRequestRaw(t, handler, http.MethodPost, "/tickets", customer,
		[]byte(`{"subject":"x"} {"subject":"y"}`), map[string]string{"Content-Type": "application/json"}), http.StatusBadRequest)

	list := supportRequest(t, handler, http.MethodGet, "/tickets?tenant_id=acme", foreign, nil, nil)
	supportStatus(t, list, http.StatusOK)
	if data := strings.TrimSpace(string(decodeSupportEnvelope(t, list).Data)); data != "[]" {
		t.Fatalf("cross-tenant list leaked data: %s", data)
	}
}
