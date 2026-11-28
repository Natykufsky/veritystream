package veritystream_test

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/Natykufsky/veritystream"
)

type fixedClock struct{ at time.Time }

func (c fixedClock) Now() time.Time { return c.at }

func TestSupportTicket_VersionAndImmutability(t *testing.T) {
	ctx := context.Background()
	store := veritystream.NewMemorySupportTicketStore()
	created, err := store.CreateTicket(ctx, veritystream.SupportTicket{
		ID: "ticket-1", TenantID: "acme", Subject: "Subject", RequesterID: "user-1",
	})
	if err != nil {
		t.Fatalf("CreateTicket: %v", err)
	}
	if created.Version != 1 || created.RoomID != veritystream.SupportTicketRoom(created.ID) {
		t.Fatalf("unexpected created ticket: %+v", created)
	}

	created.TenantID = "other"
	created.RequesterID = "user-2"
	created.RoomID = "ticket:evil"
	created.Subject = "Updated"
	updated, err := store.UpdateTicket(ctx, created)
	if err != nil {
		t.Fatalf("UpdateTicket: %v", err)
	}
	if updated.TenantID != "acme" || updated.RequesterID != "user-1" ||
		updated.RoomID != veritystream.SupportTicketRoom(created.ID) || updated.Subject != "Updated" {
		t.Fatalf("immutable fields changed: %+v", updated)
	}
	if updated.Version != 2 {
		t.Fatalf("version = %d, want 2", updated.Version)
	}

	stale := updated
	stale.Version = 1
	if _, err := store.UpdateTicket(ctx, stale); !errors.Is(err, veritystream.ErrSupportTicketConflict) {
		t.Fatalf("stale update error = %v, want conflict", err)
	}
}

func TestSupportOutbox_LeaseAndDeliveryLog(t *testing.T) {
	ctx := context.Background()
	clock := fixedClock{at: time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)}
	store := veritystream.NewMemorySupportOutboxStore(clock)
	message, err := store.EnqueueSupportOutbox(ctx, veritystream.SupportOutboxMessage{
		TicketID: "ticket-1", TenantID: "acme", Channel: "email", Recipient: "user@example.com",
		Template: "ticket_created", IdempotencyKey: "idem-1",
	})
	if err != nil {
		t.Fatalf("EnqueueSupportOutbox: %v", err)
	}
	duplicate := message
	duplicate.ID = "outbox-2"
	if _, err := store.EnqueueSupportOutbox(ctx, duplicate); !errors.Is(err, veritystream.ErrSupportOutboxConflict) {
		t.Fatalf("duplicate idempotency error = %v, want conflict", err)
	}

	leaseUntil := clock.Now().Add(time.Minute)
	leased, err := store.LeaseSupportOutbox(ctx, "worker-1", leaseUntil, 10)
	if err != nil || len(leased) != 1 || leased[0].ID != message.ID {
		t.Fatalf("LeaseSupportOutbox = %+v, %v", leased, err)
	}
	again, err := store.LeaseSupportOutbox(ctx, "worker-2", leaseUntil, 10)
	if err != nil || len(again) != 0 {
		t.Fatalf("second lease = %+v, %v", again, err)
	}
	if err := store.MarkSupportOutboxSent(ctx, message.ID, "worker-2"); !errors.Is(err, veritystream.ErrSupportOutboxNotLeased) {
		t.Fatalf("mark with wrong owner error = %v", err)
	}
	if err := store.MarkSupportOutboxSent(ctx, message.ID, "worker-1"); err != nil {
		t.Fatalf("MarkSupportOutboxSent: %v", err)
	}
	listed, err := store.ListSupportOutbox(ctx, "acme", 10)
	if err != nil || len(listed) != 1 {
		t.Fatalf("ListSupportOutbox = %+v, %v", listed, err)
	}
	if listed[0].Status != veritystream.SupportOutboxStatusSent || listed[0].Attempts != 1 || len(listed[0].DeliveryLog) != 1 {
		t.Fatalf("unexpected delivered message: %+v", listed[0])
	}
}

func TestSQLSupportStore_SchemaAndDialects(t *testing.T) {
	state := &mockSQLState{}
	sql.Register("verity_mock_support_sql", &mockSQLDriver{state: state})
	db, err := sql.Open("verity_mock_support_sql", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()

	for _, dialect := range []veritystream.SQLDialect{
		veritystream.DialectPostgres, veritystream.DialectMySQL, veritystream.DialectSQLite,
	} {
		store, err := veritystream.NewSQLSupportStore(veritystream.SQLSupportStoreConfig{DB: db, Dialect: dialect})
		if err != nil {
			t.Fatalf("NewSQLSupportStore(%s): %v", dialect, err)
		}
		if err := store.EnsureSchema(ctx); err != nil {
			t.Fatalf("EnsureSchema(%s): %v", dialect, err)
		}
		state.mu.Lock()
		state.queries = state.queries[:0]
		state.mu.Unlock()

		if _, err := store.UpsertSupportSLAPolicy(ctx, veritystream.SupportSLAPolicy{
			TenantID: "acme", Priority: veritystream.SupportTicketPriorityHigh,
			FirstResponseDue: time.Hour, ResolutionDue: 4 * time.Hour,
		}); err != nil {
			t.Fatalf("UpsertSupportSLAPolicy(%s): %v", dialect, err)
		}
		if _, err := store.AppendSupportAuditEvent(ctx, veritystream.SupportAuditEvent{
			TicketID: "ticket-1", ActorID: "user-1", Action: veritystream.SupportTicketActionCreated,
		}); err != nil {
			t.Fatalf("AppendSupportAuditEvent(%s): %v", dialect, err)
		}
		if _, err := store.EnqueueSupportOutbox(ctx, veritystream.SupportOutboxMessage{
			TicketID: "ticket-1", Channel: "email", Recipient: "user@example.com", Template: "ticket_created",
		}); err != nil {
			t.Fatalf("EnqueueSupportOutbox(%s): %v", dialect, err)
		}

		state.mu.RLock()
		queries := strings.Join(state.queries, "\n")
		state.mu.RUnlock()
		for _, table := range []string{"veritystream_support_audit_events", "veritystream_support_sla_policies", "veritystream_support_outbox"} {
			if !strings.Contains(queries, table) {
				t.Fatalf("dialect %s did not use %s", dialect, table)
			}
		}
		var expected string
		switch dialect {
		case veritystream.DialectPostgres:
			expected = "ON CONFLICT (tenant_id, priority) DO UPDATE SET first_response_due_ns = EXCLUDED.first_response_due_ns"
		case veritystream.DialectMySQL:
			expected = "ON DUPLICATE KEY UPDATE first_response_due_ns = VALUES(first_response_due_ns)"
		default:
			expected = "ON CONFLICT (tenant_id, priority) DO UPDATE SET first_response_due_ns = excluded.first_response_due_ns"
		}
		if !strings.Contains(queries, expected) {
			t.Fatalf("dialect %s upsert clause missing: %s", dialect, queries)
		}
	}
}
