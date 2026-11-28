package veritystream_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/Natykufsky/veritystream"
)

type mutableSupportClock struct{ at time.Time }

func (c *mutableSupportClock) Now() time.Time { return c.at }

func TestSupportSLAWorker_BreachEscalateAndIdempotency(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	clock := &mutableSupportClock{at: now}
	slaPolicies := veritystream.NewMemorySupportSLAPolicyStore(clock)
	outbox := veritystream.NewMemorySupportOutboxStore(clock)
	metrics := &veritystream.SupportMetrics{}
	service, err := veritystream.NewSupportService(
		veritystream.NewMemorySupportTicketStore(), nil, veritystream.DefaultSupportPolicy,
		veritystream.WithSupportClock(clock),
		veritystream.WithSupportSLAPolicies(slaPolicies),
		veritystream.WithSupportOutbox(outbox),
		veritystream.WithSupportMetrics(metrics),
	)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := slaPolicies.UpsertSupportSLAPolicy(ctx, veritystream.SupportSLAPolicy{
		TenantID: "acme", Priority: veritystream.SupportTicketPriorityNormal,
		FirstResponseDue: time.Hour, ResolutionDue: 2 * time.Hour,
		EscalationTargetIDs: []string{"agent-1"},
	}); err != nil {
		t.Fatal(err)
	}
	admin := veritystream.Identity{
		ClientID: "root",
		Metadata: map[string]string{veritystream.IdentityRoleKey: veritystream.RoleAdmin},
	}
	ticket, err := service.Create(ctx, admin, veritystream.SupportTicket{TenantID: "acme", Subject: "Login failed"})
	if err != nil {
		t.Fatal(err)
	}
	if ticket.FirstResponseDueAt.IsZero() || ticket.ResolutionDueAt.IsZero() {
		t.Fatalf("SLA deadlines were not applied: %+v", ticket)
	}
	worker, err := veritystream.NewSupportSLAWorker(veritystream.SupportSLAWorkerConfig{
		Service: service, Clock: clock, BatchSize: 10,
	})
	if err != nil {
		t.Fatal(err)
	}

	clock.at = now.Add(30 * time.Minute)
	report, err := worker.Sweep(ctx)
	if err != nil || report.Breached != 0 || report.Escalated != 0 || report.Scanned != 1 {
		t.Fatalf("early sweep = %+v, %v", report, err)
	}

	clock.at = now.Add(90 * time.Minute)
	report, err = worker.Sweep(ctx)
	if err != nil || report.Breached != 1 || report.Escalated != 0 {
		t.Fatalf("first-response sweep = %+v, %v", report, err)
	}
	breached, err := service.Get(ctx, admin, ticket.ID)
	if err != nil {
		t.Fatal(err)
	}
	if breached.EscalationLevel != 1 || breached.BreachedAt.IsZero() {
		t.Fatalf("ticket was not breached: %+v", breached)
	}
	messages, err := outbox.ListSupportOutbox(ctx, "acme", 10)
	if err != nil || len(messages) != 1 || messages[0].Template != "sla_escalated" {
		t.Fatalf("escalation outbox = %+v, %v", messages, err)
	}

	clock.at = now.Add(150 * time.Minute)
	report, err = worker.Sweep(ctx)
	if err != nil || report.Breached != 0 || report.Escalated != 1 {
		t.Fatalf("resolution sweep = %+v, %v", report, err)
	}
	escalated, err := service.Get(ctx, admin, ticket.ID)
	if err != nil || escalated.EscalationLevel != 2 {
		t.Fatalf("ticket was not escalated: %+v, %v", escalated, err)
	}
	snapshot := metrics.Snapshot()
	if snapshot.SLABreaches != 1 || snapshot.Escalations != 2 {
		t.Fatalf("metrics = %+v", snapshot)
	}

	report, err = worker.Sweep(ctx)
	if err != nil || report.Breached != 0 || report.Escalated != 0 {
		t.Fatalf("repeat sweep = %+v, %v", report, err)
	}
	messages, err = outbox.ListSupportOutbox(ctx, "acme", 10)
	if err != nil || len(messages) != 2 {
		t.Fatalf("repeat escalation enqueued duplicates: %+v, %v", messages, err)
	}
	events := service.AuditOutbox().Events()
	found := false
	for _, event := range events {
		if event.TicketID == ticket.ID && event.Action == veritystream.SupportTicketActionSLABreached {
			found = true
		}
	}
	if !found {
		t.Fatalf("missing SLA audit event: %+v", events)
	}
}

func TestSupportService_ReplyRecordsFirstResponse(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 4, 1, 9, 0, 0, 0, time.UTC)
	clock := &mutableSupportClock{at: now}
	storage, err := veritystream.NewLocalStorage(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	hub := veritystream.NewHub(storage)
	slaPolicies := veritystream.NewMemorySupportSLAPolicyStore(clock)
	if _, err := slaPolicies.UpsertSupportSLAPolicy(ctx, veritystream.SupportSLAPolicy{
		TenantID: "acme", Priority: veritystream.SupportTicketPriorityNormal,
		FirstResponseDue: time.Hour, ResolutionDue: 2 * time.Hour,
	}); err != nil {
		t.Fatal(err)
	}
	service, err := veritystream.NewSupportService(
		veritystream.NewMemorySupportTicketStore(), hub, veritystream.DefaultSupportPolicy,
		veritystream.WithSupportClock(clock), veritystream.WithSupportSLAPolicies(slaPolicies),
	)
	if err != nil {
		t.Fatal(err)
	}
	customer := supportTestIdentity("u-1", veritystream.RoleCustomer, "acme")
	agent := supportTestIdentity("a-1", veritystream.RoleAgent, "acme")
	ticket, err := service.Create(ctx, customer, veritystream.SupportTicket{Subject: "First response"})
	if err != nil {
		t.Fatal(err)
	}
	if err := service.Reply(ctx, agent, ticket.ID, "We are investigating", veritystream.ChatVisibilityPublic); err != nil {
		t.Fatal(err)
	}
	updated, err := service.Get(ctx, customer, ticket.ID)
	if err != nil {
		t.Fatal(err)
	}
	if !updated.FirstRespondedAt.Equal(now) {
		t.Fatalf("first_responded_at = %v, want %v", updated.FirstRespondedAt, now)
	}
}

func TestSupportNotifierWorker_RetryThenDeliver(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	clock := &mutableSupportClock{at: now}
	outbox := veritystream.NewMemorySupportOutboxStore(clock)
	metrics := &veritystream.SupportMetrics{}
	calls := 0
	worker, err := veritystream.NewSupportNotifierWorker(veritystream.SupportNotifierWorkerConfig{
		Store: outbox, Clock: clock, Owner: "worker-1", LeaseTTL: time.Minute,
		BatchSize: 5, MaxAttempts: 3, RetryBase: 10 * time.Millisecond, Metrics: metrics,
		Notifier: veritystream.SupportNotifierFunc(func(_ context.Context, notification veritystream.SupportNotification) error {
			calls++
			if calls == 1 {
				return errors.New("temporary failure")
			}
			if notification.DeliveryID == "" || notification.Attempt != calls {
				t.Errorf("unexpected notification: %+v", notification)
			}
			return nil
		}),
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := outbox.EnqueueSupportOutbox(ctx, veritystream.SupportOutboxMessage{
		TicketID: "ticket-1", TenantID: "acme", Channel: "email",
		Recipient: "user@example.com", Template: "ticket_created",
	}); err != nil {
		t.Fatal(err)
	}

	report, err := worker.DeliverPending(ctx)
	if err != nil || report.Retried != 1 || report.Sent != 0 {
		t.Fatalf("first delivery = %+v, %v", report, err)
	}
	messages, err := outbox.ListPendingSupportOutbox(ctx, 10)
	if err != nil || len(messages) != 0 {
		t.Fatalf("message should be delayed: %+v, %v", messages, err)
	}
	clock.at = now.Add(11 * time.Millisecond)
	report, err = worker.DeliverPending(ctx)
	if err != nil || report.Sent != 1 {
		t.Fatalf("second delivery = %+v, %v", report, err)
	}
	messages, err = outbox.ListSupportOutbox(ctx, "acme", 10)
	if err != nil || len(messages) != 1 || messages[0].Status != veritystream.SupportOutboxStatusSent || messages[0].Attempts != 2 {
		t.Fatalf("final outbox state = %+v, %v", messages, err)
	}
	if snapshot := metrics.Snapshot(); snapshot.NotificationsSent != 1 || snapshot.NotificationsFailed != 0 {
		t.Fatalf("metrics = %+v", snapshot)
	}
}

func TestSupportHTTP_MetricsAndSearchInstrumentation(t *testing.T) {
	metrics := &veritystream.SupportMetrics{}
	store := veritystream.NewMemorySupportTicketStore()
	service, err := veritystream.NewSupportService(store, nil, veritystream.DefaultSupportPolicy, veritystream.WithSupportMetrics(metrics))
	if err != nil {
		t.Fatal(err)
	}
	handler, err := veritystream.SupportHandler(veritystream.SupportHandlerConfig{
		Service:          service,
		IdentityResolver: func(*http.Request) (veritystream.Identity, error) { return currentTestIdentity, nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	admin := supportTestIdentity("root", veritystream.RoleAdmin, "")
	customer := supportTestIdentity("u-1", veritystream.RoleCustomer, "acme")

	created := supportRequest(t, handler, http.MethodPost, "/tickets", admin, map[string]string{
		"subject": "Searchable invoice issue", "tenant_id": "acme",
	}, nil)
	supportStatus(t, created, http.StatusCreated)
	supportStatus(t, supportRequest(t, handler, http.MethodGet, "/tickets/search?q=invoice", admin, nil, nil), http.StatusOK)
	supportStatus(t, supportRequest(t, handler, http.MethodGet, "/metrics", customer, nil, nil), http.StatusForbidden)

	rec := supportRequest(t, handler, http.MethodGet, "/metrics", admin, nil, nil)
	supportStatus(t, rec, http.StatusOK)
	var snapshot veritystream.SupportMetricsSnapshot
	envelope := decodeSupportEnvelope(t, rec)
	if err := json.Unmarshal(envelope.Data, &snapshot); err != nil {
		t.Fatal(err)
	}
	if snapshot.TicketsCreated != 1 || snapshot.Searches != 1 {
		t.Fatalf("metrics = %+v", snapshot)
	}
}
