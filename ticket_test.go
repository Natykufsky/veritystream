package veritystream_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Natykufsky/veritystream"
	"github.com/gorilla/websocket"
)

func TestTicket_MemoryStoreCRUDAndFilters(t *testing.T) {
	ctx := context.Background()
	store := veritystream.NewMemoryTicketStore()

	first, err := store.CreateTicket(ctx, veritystream.Ticket{
		ID:          "t-1",
		TenantID:    "acme",
		Subject:     " Login broken ",
		RequesterID: "u-1",
		Priority:    veritystream.TicketPriorityHigh,
	})
	if err != nil {
		t.Fatalf("CreateTicket failed: %v", err)
	}
	if first.Subject != "Login broken" || first.Status != veritystream.TicketStatusOpen {
		t.Fatalf("Unexpected normalized ticket: %+v", first)
	}
	if first.RoomID != veritystream.TicketRoom("t-1") {
		t.Fatalf("Expected room %q, got %q", veritystream.TicketRoom("t-1"), first.RoomID)
	}

	if _, err := store.CreateTicket(ctx, veritystream.Ticket{ID: "t-1", Subject: "duplicate", RequesterID: "u-1"}); !errors.Is(err, veritystream.ErrTicketConflict) {
		t.Fatalf("Expected ErrTicketConflict, got %v", err)
	}
	if _, err := store.CreateTicket(ctx, veritystream.Ticket{ID: "t-2", TenantID: "beta", Subject: "Other", RequesterID: "u-2"}); err != nil {
		t.Fatalf("CreateTicket(t-2) failed: %v", err)
	}

	byTenant, err := store.ListTickets(ctx, veritystream.TicketQuery{TenantID: "acme"})
	if err != nil || len(byTenant) != 1 || byTenant[0].ID != "t-1" {
		t.Fatalf("ListTickets(tenant) returned %+v (err=%v)", byTenant, err)
	}
	byPriority, err := store.ListTickets(ctx, veritystream.TicketQuery{RequesterID: "u-1", Priority: veritystream.TicketPriorityHigh})
	if err != nil || len(byPriority) != 1 || byPriority[0].ID != "t-1" {
		t.Fatalf("ListTickets(requester+priority) returned %+v (err=%v)", byPriority, err)
	}

	update := first
	update.Subject = "Login broken (resolved)"
	update.Status = veritystream.TicketStatusResolved
	update.AssigneeID = "agent-1"
	updated, err := store.UpdateTicket(ctx, update)
	if err != nil {
		t.Fatalf("UpdateTicket failed: %v", err)
	}
	if updated.Status != veritystream.TicketStatusResolved || updated.AssigneeID != "agent-1" || updated.RoomID != first.RoomID {
		t.Fatalf("Unexpected updated ticket: %+v", updated)
	}
	if !updated.CreatedAt.Equal(first.CreatedAt) || updated.UpdatedAt.Before(first.UpdatedAt) {
		t.Fatalf("UpdateTicket timestamps are invalid: %+v", updated)
	}

	got, err := store.GetTicket(ctx, "t-1")
	if err != nil || got.Subject != "Login broken (resolved)" {
		t.Fatalf("GetTicket returned %+v (err=%v)", got, err)
	}
	if err := store.DeleteTicket(ctx, "t-1"); err != nil {
		t.Fatalf("DeleteTicket failed: %v", err)
	}
	if _, err := store.GetTicket(ctx, "t-1"); !errors.Is(err, veritystream.ErrTicketNotFound) {
		t.Fatalf("Expected ErrTicketNotFound after delete, got %v", err)
	}

	if _, err := store.CreateTicket(ctx, veritystream.Ticket{Subject: "missing requester"}); err == nil {
		t.Fatal("Expected validation error for missing requester")
	}
	if _, err := store.CreateTicket(ctx, veritystream.Ticket{ID: "bad/id", Subject: "bad", RequesterID: "u-1"}); err == nil {
		t.Fatal("Expected validation error for invalid ID")
	}
	if _, err := store.CreateTicket(ctx, veritystream.Ticket{ID: "t-3", Subject: "bad status", RequesterID: "u-1", Status: "unknown"}); !errors.Is(err, veritystream.ErrInvalidTicketStatus) {
		t.Fatalf("Expected ErrInvalidTicketStatus, got %v", err)
	}
}

func TestTicket_SQLStoreAcrossDialects(t *testing.T) {
	state := &mockSQLState{}
	sql.Register("verity_ticket_mock", &mockSQLDriver{state: state})
	db, err := sql.Open("verity_ticket_mock", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	ctx := context.Background()
	for _, dialect := range []veritystream.SQLDialect{
		veritystream.DialectPostgres,
		veritystream.DialectMySQL,
		veritystream.DialectSQLite,
	} {
		queryStart := len(state.queries)
		store, err := veritystream.NewSQLTicketStore(veritystream.SQLTicketStoreConfig{DB: db, Dialect: dialect})
		if err != nil {
			t.Fatalf("NewSQLTicketStore(%s) failed: %v", dialect, err)
		}
		if err := store.EnsureSchema(ctx); err != nil {
			t.Fatalf("EnsureSchema(%s) failed: %v", dialect, err)
		}

		id := "sql-ticket-" + string(dialect)
		tenant := "tenant-" + string(dialect)
		created, err := store.CreateTicket(ctx, veritystream.Ticket{
			ID: id, TenantID: tenant, Subject: "SQL ticket", RequesterID: "u-sql", Priority: veritystream.TicketPriorityUrgent,
		})
		if err != nil {
			t.Fatalf("CreateTicket(%s) failed: %v", dialect, err)
		}
		if created.RoomID != veritystream.TicketRoom(id) {
			t.Fatalf("Unexpected SQL ticket room: %q", created.RoomID)
		}

		listed, err := store.ListTickets(ctx, veritystream.TicketQuery{TenantID: tenant, Priority: veritystream.TicketPriorityUrgent})
		if err != nil || len(listed) != 1 || listed[0].ID != id {
			t.Fatalf("ListTickets(%s) returned %+v (err=%v)", dialect, listed, err)
		}

		update := created
		update.Status = veritystream.TicketStatusClosed
		update.AssigneeID = "agent-sql"
		update.ClosedAt = time.Now().UTC()
		if _, err := store.UpdateTicket(ctx, update); err != nil {
			t.Fatalf("UpdateTicket(%s) failed: %v", dialect, err)
		}
		got, err := store.GetTicket(ctx, id)
		if err != nil || got.Status != veritystream.TicketStatusClosed || got.AssigneeID != "agent-sql" || got.ClosedAt.IsZero() {
			t.Fatalf("GetTicket(%s) returned %+v (err=%v)", dialect, got, err)
		}
		if !got.CreatedAt.Equal(created.CreatedAt) {
			t.Fatalf("UpdateTicket(%s) changed created_at", dialect)
		}

		if err := store.DeleteTicket(ctx, id); err != nil {
			t.Fatalf("DeleteTicket(%s) failed: %v", dialect, err)
		}
		if _, err := store.GetTicket(ctx, id); !errors.Is(err, veritystream.ErrTicketNotFound) {
			t.Fatalf("Expected ErrTicketNotFound for %s, got %v", dialect, err)
		}

		expectedPlaceholder := "?"
		if dialect == veritystream.DialectPostgres {
			expectedPlaceholder = "$1"
		}
		checked := false
		for _, query := range state.queries[queryStart:] {
			if strings.HasPrefix(query, "INSERT INTO veritystream_support_tickets") {
				checked = strings.Contains(query, expectedPlaceholder)
				break
			}
		}
		if !checked {
			t.Fatalf("Expected %s placeholders in INSERT for %s", expectedPlaceholder, dialect)
		}
	}
}

func TestSupport_RoomHelpersAndPolicy(t *testing.T) {
	if room := veritystream.TicketRoom("t-1"); room != "ticket:t-1" {
		t.Fatalf("Unexpected ticket room: %q", room)
	}
	if id, ok := veritystream.TicketIDFromRoom("ticket:t-1"); !ok || id != "t-1" {
		t.Fatalf("TicketIDFromRoom returned %q, %v", id, ok)
	}
	if _, ok := veritystream.TicketIDFromRoom(veritystream.GeneralChatRoom("team")); ok {
		t.Fatal("General chat room must not resolve to a ticket")
	}
	if room := veritystream.GeneralChatRoom(""); room != "chat:general" {
		t.Fatalf("Unexpected default chat room: %q", room)
	}

	ticket := veritystream.Ticket{ID: "t-1", TenantID: "acme", Subject: "Broken export", RequesterID: "u-1"}
	identity := func(id, role, tenant string) veritystream.Identity {
		return veritystream.Identity{
			ClientID: id,
			Metadata: map[string]string{
				veritystream.IdentityRoleKey:   role,
				veritystream.IdentityTenantKey: tenant,
			},
		}
	}

	requester := identity("u-1", veritystream.RoleCustomer, "acme")
	stranger := identity("u-2", veritystream.RoleCustomer, "acme")
	agent := identity("a-1", veritystream.RoleAgent, "acme")
	admin := identity("adm-1", veritystream.RoleAdmin, "acme")
	bot := identity("bot-1", veritystream.RoleBot, "acme")
	crossTenant := identity("a-2", veritystream.RoleAgent, "other")

	if !veritystream.AuthorizeTicket(requester, ticket, veritystream.SupportActionRead, nil) ||
		!veritystream.AuthorizeTicket(requester, ticket, veritystream.SupportActionReply, nil) {
		t.Fatal("Requester should be able to read and reply")
	}
	if veritystream.AuthorizeTicket(requester, ticket, veritystream.SupportActionManage, nil) {
		t.Fatal("Requester must not manage tickets")
	}
	if veritystream.AuthorizeTicket(stranger, ticket, veritystream.SupportActionRead, nil) {
		t.Fatal("Other customers must not read a ticket")
	}
	if !veritystream.AuthorizeTicket(agent, ticket, veritystream.SupportActionManage, nil) ||
		!veritystream.AuthorizeTicket(admin, ticket, veritystream.SupportActionManage, nil) {
		t.Fatal("Agents and admins should manage tickets")
	}
	if !veritystream.AuthorizeTicket(bot, ticket, veritystream.SupportActionReply, nil) ||
		veritystream.AuthorizeTicket(bot, ticket, veritystream.SupportActionRead, nil) {
		t.Fatal("Bots should only reply")
	}
	if veritystream.AuthorizeTicket(crossTenant, ticket, veritystream.SupportActionRead, nil) {
		t.Fatal("Cross-tenant access must be denied")
	}
	if veritystream.AuthorizeTicket(veritystream.Identity{}, ticket, veritystream.SupportActionRead, nil) {
		t.Fatal("Anonymous identity must be denied")
	}

	store := veritystream.NewMemoryTicketStore()
	if _, err := store.CreateTicket(context.Background(), ticket); err != nil {
		t.Fatal(err)
	}
	base := func(r *http.Request, room string) (veritystream.Identity, bool, error) {
		return identity(r.URL.Query().Get("user"), veritystream.RoleCustomer, "acme"), true, nil
	}
	auth := veritystream.TicketAuthorizer(base, store, nil)

	req := httptest.NewRequest(http.MethodGet, "/ws?room=ticket:t-1&user=u-1", nil)
	if _, ok, err := auth(req, "ticket:t-1"); err != nil || !ok {
		t.Fatalf("Ticket authorizer denied requester: ok=%v err=%v", ok, err)
	}
	otherReq := httptest.NewRequest(http.MethodGet, "/ws?room=ticket:t-1&user=u-2", nil)
	if _, ok, _ := auth(otherReq, "ticket:t-1"); ok {
		t.Fatal("Ticket authorizer must deny other customers")
	}
	chatReq := httptest.NewRequest(http.MethodGet, "/ws?room=chat:general&user=u-2", nil)
	if _, ok, err := auth(chatReq, "chat:general"); err != nil || !ok {
		t.Fatalf("General chat must pass through: ok=%v err=%v", ok, err)
	}
}

func TestSupport_ChatMessageDefaultsAndPublish(t *testing.T) {
	hub := veritystream.NewHub(nil)
	cfg := hub.Config()
	if !cfg.AllowedClientMessageTypes[veritystream.MsgChatMessage] {
		t.Fatal("chat_message must be allowed from clients by default")
	}
	if cfg.AllowedClientMessageTypes[veritystream.MsgTicketEvent] {
		t.Fatal("ticket_event must remain server-originated by default")
	}

	if err := hub.PublishChatMessage("ticket:t-1", "u-1", "Alice", veritystream.ChatMessagePayload{
		TicketID: "t-1", Body: "Need help",
	}); err != nil {
		t.Fatalf("PublishChatMessage failed: %v", err)
	}
	if err := hub.PublishChatMessage("ticket:t-1", "u-1", "Alice", veritystream.ChatMessagePayload{}); err == nil {
		t.Fatal("Expected validation error for empty chat body")
	}
	if err := hub.PublishTicketEvent("agent-1", veritystream.TicketEventPayload{
		TicketID: "t-1", Action: "status_changed", From: "open", To: "resolved",
	}); err != nil {
		t.Fatalf("PublishTicketEvent failed: %v", err)
	}
	if err := hub.PublishTicketEvent("agent-1", veritystream.TicketEventPayload{}); err == nil {
		t.Fatal("Expected validation error for missing ticket ID")
	}
}

func TestTicket_ValidationAndLifecycle(t *testing.T) {
	ctx := context.Background()
	store := veritystream.NewMemoryTicketStore()

	created, err := store.CreateTicket(ctx, veritystream.Ticket{
		ID: "t-1", Subject: "subject", RequesterID: "u-1", RoomID: "chat:evil",
	})
	if err != nil {
		t.Fatalf("CreateTicket failed: %v", err)
	}
	if created.RoomID != veritystream.TicketRoom("t-1") {
		t.Fatalf("RoomID must be derived from the ticket ID, got %q", created.RoomID)
	}

	if _, err := store.CreateTicket(ctx, veritystream.Ticket{RequesterID: "u-1"}); !errors.Is(err, veritystream.ErrTicketSubjectRequired) {
		t.Fatalf("Expected ErrTicketSubjectRequired, got %v", err)
	}
	if _, err := store.CreateTicket(ctx, veritystream.Ticket{
		Subject: strings.Repeat("🙂", veritystream.MaxTicketSubjectLength+1), RequesterID: "u-1",
	}); !errors.Is(err, veritystream.ErrTicketSubjectTooLong) {
		t.Fatalf("Expected ErrTicketSubjectTooLong, got %v", err)
	}
	if _, err := store.CreateTicket(ctx, veritystream.Ticket{
		Subject: strings.Repeat("🙂", veritystream.MaxTicketSubjectLength), RequesterID: "u-1",
	}); err != nil {
		t.Fatalf("Multi-byte subject within rune limit must be accepted, got %v", err)
	}

	if _, err := store.UpdateTicket(ctx, veritystream.Ticket{ID: "t-1", Status: veritystream.TicketStatusResolved}); err != nil {
		t.Fatalf("UpdateTicket(status) failed: %v", err)
	}
	partial, err := store.UpdateTicket(ctx, veritystream.Ticket{ID: "t-1", AssigneeID: "agent-1"})
	if err != nil {
		t.Fatalf("UpdateTicket(partial) failed: %v", err)
	}
	if partial.Status != veritystream.TicketStatusResolved || partial.Subject != "subject" || partial.RequesterID != "u-1" {
		t.Fatalf("Partial update must preserve omitted fields, got %+v", partial)
	}

	closed, err := store.UpdateTicket(ctx, veritystream.Ticket{ID: "t-1", Status: veritystream.TicketStatusClosed})
	if err != nil {
		t.Fatalf("UpdateTicket(closed) failed: %v", err)
	}
	if closed.ClosedAt.IsZero() {
		t.Fatal("Closing a ticket must set ClosedAt")
	}
	reopened, err := store.UpdateTicket(ctx, veritystream.Ticket{ID: "t-1", Status: veritystream.TicketStatusOpen})
	if err != nil {
		t.Fatalf("UpdateTicket(open) failed: %v", err)
	}
	if !reopened.ClosedAt.IsZero() {
		t.Fatalf("Reopening a ticket must clear ClosedAt, got %v", reopened.ClosedAt)
	}

	if status, err := veritystream.ParseTicketStatus(" Resolved "); err != nil || status != veritystream.TicketStatusResolved {
		t.Fatalf("ParseTicketStatus returned %q, %v", status, err)
	}
	if _, err := veritystream.ParseTicketStatus("nope"); !errors.Is(err, veritystream.ErrInvalidTicketStatus) {
		t.Fatalf("Expected ErrInvalidTicketStatus, got %v", err)
	}
	if priority, err := veritystream.ParseTicketPriority("URGENT"); err != nil || priority != veritystream.TicketPriorityUrgent {
		t.Fatalf("ParseTicketPriority returned %q, %v", priority, err)
	}
	if _, err := veritystream.ParseTicketPriority("nope"); !errors.Is(err, veritystream.ErrInvalidTicketPriority) {
		t.Fatalf("Expected ErrInvalidTicketPriority, got %v", err)
	}
}

func TestTicket_QueryValidationAndPagination(t *testing.T) {
	ctx := context.Background()
	store := veritystream.NewMemoryTicketStore()

	ids := []string{"t-a", "t-b", "t-c"}
	for i, id := range ids {
		if _, err := store.CreateTicket(ctx, veritystream.Ticket{
			ID: id, Subject: "subject", RequesterID: "u-1", TenantID: "acme",
			Status: []veritystream.TicketStatus{veritystream.TicketStatusOpen, veritystream.TicketStatusPending, veritystream.TicketStatusResolved}[i],
		}); err != nil {
			t.Fatalf("CreateTicket(%s) failed: %v", id, err)
		}
		time.Sleep(2 * time.Millisecond)
	}

	page1, err := store.ListTickets(ctx, veritystream.TicketQuery{Limit: 2})
	if err != nil || len(page1) != 2 || page1[0].ID != "t-c" {
		t.Fatalf("First page returned %+v (err=%v)", page1, err)
	}
	page2, err := store.ListTickets(ctx, veritystream.TicketQuery{Limit: 2, Offset: 2})
	if err != nil || len(page2) != 1 || page2[0].ID != "t-a" {
		t.Fatalf("Second page returned %+v (err=%v)", page2, err)
	}
	after, err := store.ListTickets(ctx, veritystream.TicketQuery{After: page1[1].UpdatedAt})
	if err != nil || len(after) != 1 || after[0].ID != "t-c" {
		t.Fatalf("After cursor returned %+v (err=%v)", after, err)
	}

	if _, err := store.ListTickets(ctx, veritystream.TicketQuery{Limit: veritystream.MaxTicketPageSize + 1}); !errors.Is(err, veritystream.ErrInvalidTicketQuery) {
		t.Fatalf("Expected ErrInvalidTicketQuery for oversized limit, got %v", err)
	}
	if _, err := store.ListTickets(ctx, veritystream.TicketQuery{Offset: 1}); !errors.Is(err, veritystream.ErrInvalidTicketQuery) {
		t.Fatalf("Expected ErrInvalidTicketQuery for offset without limit, got %v", err)
	}
	if _, err := store.ListTickets(ctx, veritystream.TicketQuery{Status: "bogus"}); !errors.Is(err, veritystream.ErrInvalidTicketStatus) {
		t.Fatalf("Expected ErrInvalidTicketStatus for query, got %v", err)
	}
}

func TestTicket_SQLStoreErrorContract(t *testing.T) {
	state := &mockSQLState{}
	sql.Register("verity_ticket_contract_mock", &mockSQLDriver{state: state})
	db, err := sql.Open("verity_ticket_contract_mock", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	ctx := context.Background()
	store, err := veritystream.NewSQLTicketStore(veritystream.SQLTicketStoreConfig{DB: db, Dialect: veritystream.DialectPostgres})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.EnsureSchema(ctx); err != nil {
		t.Fatalf("EnsureSchema failed: %v", err)
	}

	base := veritystream.Ticket{
		ID: "t-sql", TenantID: "acme", Subject: "SQL ticket", RequesterID: "u-1",
		Status: veritystream.TicketStatusOpen, Priority: veritystream.TicketPriorityLow,
	}
	if _, err := store.CreateTicket(ctx, base); err != nil {
		t.Fatalf("CreateTicket failed: %v", err)
	}
	if _, err := store.CreateTicket(ctx, base); !errors.Is(err, veritystream.ErrTicketConflict) {
		t.Fatalf("Expected ErrTicketConflict for duplicate insert, got %v", err)
	}
	if _, err := store.UpdateTicket(ctx, veritystream.Ticket{ID: "missing", Subject: "x", RequesterID: "u-1"}); !errors.Is(err, veritystream.ErrTicketNotFound) {
		t.Fatalf("Expected ErrTicketNotFound for missing update, got %v", err)
	}
	if err := store.DeleteTicket(ctx, "missing"); !errors.Is(err, veritystream.ErrTicketNotFound) {
		t.Fatalf("Expected ErrTicketNotFound for missing delete, got %v", err)
	}

	others := []veritystream.Ticket{
		{ID: "t-sql-2", TenantID: "acme", Subject: "second", RequesterID: "u-1", Status: veritystream.TicketStatusClosed, Priority: veritystream.TicketPriorityHigh},
		{ID: "t-sql-3", TenantID: "beta", Subject: "third", RequesterID: "u-2", Status: veritystream.TicketStatusOpen, Priority: veritystream.TicketPriorityLow},
	}
	for _, ticket := range others {
		if _, err := store.CreateTicket(ctx, ticket); err != nil {
			t.Fatalf("CreateTicket(%s) failed: %v", ticket.ID, err)
		}
	}

	cases := []struct {
		name  string
		query veritystream.TicketQuery
		want  []string
	}{
		{"tenant", veritystream.TicketQuery{TenantID: "acme"}, []string{"t-sql-2", "t-sql"}},
		{"status", veritystream.TicketQuery{Status: veritystream.TicketStatusClosed}, []string{"t-sql-2"}},
		{"priority", veritystream.TicketQuery{Priority: veritystream.TicketPriorityHigh}, []string{"t-sql-2"}},
		{"requester", veritystream.TicketQuery{RequesterID: "u-2"}, []string{"t-sql-3"}},
		{"limit", veritystream.TicketQuery{TenantID: "acme", Limit: 1}, []string{"t-sql-2"}},
		{"page", veritystream.TicketQuery{Limit: 1, Offset: 1}, []string{"t-sql-2"}},
		{"empty page", veritystream.TicketQuery{Limit: 1, Offset: 9}, nil},
	}
	for _, tc := range cases {
		got, err := store.ListTickets(ctx, tc.query)
		if err != nil {
			t.Fatalf("ListTickets(%s) failed: %v", tc.name, err)
		}
		if len(got) != len(tc.want) {
			t.Fatalf("ListTickets(%s) returned %d tickets, want %d (%+v)", tc.name, len(got), len(tc.want), got)
		}
	}

	state.mu.Lock()
	for i, row := range state.tickets {
		if fmt.Sprint(row[0]) == "t-sql-3" {
			state.tickets[i][8] = "not-json"
		}
	}
	state.mu.Unlock()
	if _, err := store.GetTicket(ctx, "t-sql-3"); err == nil || !strings.Contains(err.Error(), "custom_meta") {
		t.Fatalf("Expected custom_meta decode error, got %v", err)
	}
}

func TestSupport_AuthorizerActionsAndTenancy(t *testing.T) {
	identity := func(id, role, tenant string) veritystream.Identity {
		return veritystream.Identity{ClientID: id, Metadata: map[string]string{
			veritystream.IdentityRoleKey:   role,
			veritystream.IdentityTenantKey: tenant,
		}}
	}
	ticket := veritystream.SupportTicket{ID: "t-1", TenantID: "acme", Subject: "s", RequesterID: "u-1"}
	bot := identity("bot-1", veritystream.RoleBot, "acme")
	agent := identity("a-1", veritystream.RoleAgent, "acme")
	agentNoTenant := veritystream.Identity{ClientID: "a-2", Metadata: map[string]string{
		veritystream.IdentityRoleKey: veritystream.RoleAgent,
	}}
	adminNoTenant := veritystream.Identity{ClientID: "adm-1", Metadata: map[string]string{
		veritystream.IdentityRoleKey: veritystream.RoleAdmin,
	}}
	otherTenant := identity("a-3", veritystream.RoleAgent, "beta")

	if !veritystream.AuthorizeSupportTicket(bot, ticket, veritystream.SupportActionJoin, nil) {
		t.Fatal("Bots must be able to join ticket rooms to reply")
	}
	if veritystream.AuthorizeSupportTicket(bot, ticket, veritystream.SupportActionRead, nil) {
		t.Fatal("Bots must not read ticket content")
	}
	if veritystream.AuthorizeSupportTicket(agentNoTenant, ticket, veritystream.SupportActionRead, nil) {
		t.Fatal("Agents without tenant metadata must not access tenant-scoped tickets")
	}
	if !veritystream.AuthorizeSupportTicket(adminNoTenant, ticket, veritystream.SupportActionManage, nil) {
		t.Fatal("Admins may cross tenants")
	}
	if veritystream.AuthorizeSupportTicket(otherTenant, ticket, veritystream.SupportActionManage, nil) {
		t.Fatal("Cross-tenant agents must be denied")
	}

	ctx := context.Background()
	store := veritystream.NewMemorySupportTicketStore()
	if _, err := store.CreateTicket(ctx, ticket); err != nil {
		t.Fatal(err)
	}
	base := func(r *http.Request, _ string) (veritystream.Identity, bool, error) {
		switch r.URL.Query().Get("user") {
		case "bot":
			return bot, true, nil
		case "agent":
			return agent, true, nil
		default:
			return veritystream.Identity{}, false, nil
		}
	}
	joinAuth := veritystream.SupportTicketAuthorizer(base, store, nil)
	botReq := httptest.NewRequest(http.MethodGet, "/ws?user=bot", nil)
	if _, ok, err := joinAuth(botReq, veritystream.SupportTicketRoom("t-1")); err != nil || !ok {
		t.Fatalf("Bot must join via default join action: ok=%v err=%v", ok, err)
	}
	readAuth := veritystream.SupportTicketAuthorizer(base, store, nil, veritystream.SupportActionRead)
	if _, ok, _ := readAuth(botReq, veritystream.SupportTicketRoom("t-1")); ok {
		t.Fatal("Bot must be denied when read access is required")
	}
	if _, ok, _ := veritystream.SupportTicketAuthorizer(base, nil, nil)(botReq, veritystream.SupportTicketRoom("t-1")); ok {
		t.Fatal("Ticket rooms must be denied without a store")
	}
	chatReq := httptest.NewRequest(http.MethodGet, "/ws?user=agent", nil)
	if _, ok, _ := veritystream.SupportTicketAuthorizer(base, store, nil)(chatReq, veritystream.SupportChatRoom("general")); !ok {
		t.Fatal("Non-ticket rooms must pass through")
	}
}

func TestSupport_ClientPayloadValidation(t *testing.T) {
	cfg := veritystream.DefaultHubConfig()
	if cfg.ValidateClientPayload == nil {
		t.Fatal("Default config must install a client payload validator")
	}
	hub := veritystream.NewHub(nil)
	if hub.Config().ValidateClientPayload == nil {
		t.Fatal("Hub must expose the default client payload validator")
	}

	cases := []struct {
		name        string
		payload     string
		room        string
		wantErr     error
		wantInvalid bool
	}{
		{"valid", `{"body":"hello"}`, "ticket:t-1", nil, false},
		{"internal spoof", `{"body":"hello","visibility":"internal"}`, "ticket:t-1", veritystream.ErrClientInternalVisibility, false},
		{"empty body", `{"body":"  "}`, "ticket:t-1", nil, true},
		{"ticket mismatch", `{"body":"hello","ticket_id":"t-2"}`, "ticket:t-1", nil, true},
		{"ticket in chat room", `{"body":"hello","ticket_id":"t-1"}`, "chat:general", nil, true},
		{"malformed json", `{"body":`, "ticket:t-1", nil, true},
		{"oversized body", `{"body":"` + strings.Repeat("a", veritystream.MaxSupportChatBodyLength+1) + `"}`, "ticket:t-1", nil, true},
	}
	for _, tc := range cases {
		_, err := veritystream.DefaultClientPayloadValidator(veritystream.MsgChatMessage, json.RawMessage(tc.payload), tc.room)
		if tc.wantErr != nil && !errors.Is(err, tc.wantErr) {
			t.Fatalf("%s: expected %v, got %v", tc.name, tc.wantErr, err)
		}
		if tc.wantInvalid && (err == nil || !errors.Is(err, veritystream.ErrInvalidSupportChatMessage)) {
			t.Fatalf("%s: expected ErrInvalidSupportChatMessage, got %v", tc.name, err)
		}
		if tc.wantErr == nil && !tc.wantInvalid && err != nil {
			t.Fatalf("%s: unexpected error %v", tc.name, err)
		}
	}

	if _, err := veritystream.DefaultClientPayloadValidator(veritystream.MsgText, json.RawMessage(`"hi"`), "chat:general"); err != nil {
		t.Fatalf("Non-chat message types must pass validation, got %v", err)
	}

	normalized, err := veritystream.DefaultClientPayloadValidator(veritystream.MsgChatMessage,
		json.RawMessage(`{"body":"  hello  "}`), "ticket:t-1")
	if err != nil {
		t.Fatalf("Valid payload must normalize without error, got %v", err)
	}
	var chat veritystream.ChatMessagePayload
	if err := json.Unmarshal(normalized, &chat); err != nil {
		t.Fatal(err)
	}
	if chat.Body != "hello" || chat.TicketID != "t-1" || chat.Visibility != veritystream.ChatVisibilityPublic {
		t.Fatalf("Payload must be normalized, got %+v", chat)
	}

	// Internal notes remain available to trusted server-side publishers.
	if err := hub.PublishChatMessage("ticket:t-1", "agent-1", "Agent", veritystream.ChatMessagePayload{
		Body: "internal note", Visibility: veritystream.ChatVisibilityInternal,
	}); err != nil {
		t.Fatalf("Server-side internal note must be allowed, got %v", err)
	}
}

func TestSupport_ServiceLifecycle(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	store := veritystream.NewMemorySupportTicketStore()
	hub := veritystream.NewHub(nil)
	go hub.Run(ctx)
	server := httptest.NewServer(hub.WebSocketHandler(nil))
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + "?room=ticket:t-9&user=agent-1"
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("WebSocket dial failed: %v", err)
	}
	defer conn.Close()
	time.Sleep(40 * time.Millisecond)

	service, err := veritystream.NewSupportService(store, hub, nil)
	if err != nil {
		t.Fatal(err)
	}

	customer := veritystream.Identity{ClientID: "u-1", SenderName: "Alice", Metadata: map[string]string{
		veritystream.IdentityRoleKey:   veritystream.RoleCustomer,
		veritystream.IdentityTenantKey: "acme",
	}}
	agent := veritystream.Identity{ClientID: "agent-1", Metadata: map[string]string{
		veritystream.IdentityRoleKey:   veritystream.RoleAgent,
		veritystream.IdentityTenantKey: "acme",
	}}
	foreignAgent := veritystream.Identity{ClientID: "agent-2", Metadata: map[string]string{
		veritystream.IdentityRoleKey:   veritystream.RoleAgent,
		veritystream.IdentityTenantKey: "beta",
	}}

	created, err := service.Create(ctx, customer, veritystream.SupportTicket{ID: "t-9", Subject: "Cannot export"})
	if err != nil {
		t.Fatalf("Create failed: %v", err)
	}
	if created.RequesterID != "u-1" || created.TenantID != "acme" || created.Status != veritystream.SupportTicketStatusOpen {
		t.Fatalf("Unexpected created ticket: %+v", created)
	}
	event := readSupportEvent(t, conn, veritystream.SupportTicketActionCreated)
	if event.TicketID != "t-9" || event.To != string(veritystream.SupportTicketStatusOpen) || event.ActorID != "u-1" {
		t.Fatalf("Unexpected created event: %+v", event)
	}

	if _, err := service.SetStatus(ctx, customer, "t-9", veritystream.SupportTicketStatusResolved); !errors.Is(err, veritystream.ErrSupportAccessDenied) {
		t.Fatalf("Customers must not manage tickets, got %v", err)
	}
	tenantlessAgent := veritystream.Identity{ClientID: "agent-3", Metadata: map[string]string{
		veritystream.IdentityRoleKey: veritystream.RoleAgent,
	}}
	if _, err := service.Create(ctx, tenantlessAgent, veritystream.SupportTicket{ID: "t-x", Subject: "x", TenantID: "acme"}); !errors.Is(err, veritystream.ErrSupportAccessDenied) {
		t.Fatalf("Tenant-less identities must not create tenant-scoped tickets, got %v", err)
	}
	if _, err := service.SetStatus(ctx, foreignAgent, "t-9", veritystream.SupportTicketStatusResolved); !errors.Is(err, veritystream.ErrSupportAccessDenied) {
		t.Fatalf("Cross-tenant agents must be denied, got %v", err)
	}

	if _, err := service.Assign(ctx, agent, "t-9", "agent-2"); err != nil {
		t.Fatalf("Assign failed: %v", err)
	}
	assigned := readSupportEvent(t, conn, veritystream.SupportTicketActionAssigned)
	if assigned.To != "agent-2" {
		t.Fatalf("Unexpected assigned event: %+v", assigned)
	}

	closed, err := service.SetStatus(ctx, agent, "t-9", veritystream.SupportTicketStatusClosed)
	if err != nil {
		t.Fatalf("SetStatus(closed) failed: %v", err)
	}
	if closed.ClosedAt.IsZero() {
		t.Fatal("Closing via the service must set ClosedAt")
	}
	closeEvent := readSupportEvent(t, conn, veritystream.SupportTicketActionClosed)
	if closeEvent.From != string(veritystream.SupportTicketStatusOpen) || closeEvent.To != string(veritystream.SupportTicketStatusClosed) {
		t.Fatalf("Unexpected closed event: %+v", closeEvent)
	}

	if err := service.Reply(ctx, customer, "t-9", "  any update?  ", ""); err != nil {
		t.Fatalf("Customer reply failed: %v", err)
	}
	chat := readMessageOfType(t, conn, veritystream.MsgChatMessage)
	var chatPayload veritystream.ChatMessagePayload
	if err := json.Unmarshal(chat.Payload, &chatPayload); err != nil {
		t.Fatal(err)
	}
	if chatPayload.Body != "any update?" || chatPayload.TicketID != "t-9" || chatPayload.Visibility != veritystream.ChatVisibilityPublic {
		t.Fatalf("Unexpected chat payload: %+v", chatPayload)
	}
	if err := service.Reply(ctx, customer, "t-9", "secret", veritystream.ChatVisibilityInternal); !errors.Is(err, veritystream.ErrSupportAccessDenied) {
		t.Fatalf("Customers must not post internal notes, got %v", err)
	}
	if err := service.Reply(ctx, agent, "t-9", "internal note", veritystream.ChatVisibilityInternal); err != nil {
		t.Fatalf("Agents must be able to post internal notes, got %v", err)
	}
	readMessageOfType(t, conn, veritystream.MsgChatMessage)

	list, err := service.List(ctx, customer, veritystream.SupportTicketQuery{})
	if err != nil || len(list) != 1 {
		t.Fatalf("Customer list returned %+v (err=%v)", list, err)
	}

	if err := service.Delete(ctx, agent, "t-9"); err != nil {
		t.Fatalf("Delete failed: %v", err)
	}
	readSupportEvent(t, conn, veritystream.SupportTicketActionDeleted)
	if _, err := store.GetTicket(ctx, "t-9"); !errors.Is(err, veritystream.ErrSupportTicketNotFound) {
		t.Fatalf("Expected ticket to be deleted, got %v", err)
	}
}

func readMessageOfType(t *testing.T, conn *websocket.Conn, want veritystream.MessageType) veritystream.Message {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		_ = conn.SetReadDeadline(deadline)
		var msg veritystream.Message
		if err := conn.ReadJSON(&msg); err != nil {
			t.Fatalf("ReadJSON failed: %v", err)
		}
		if msg.Type == want {
			return msg
		}
	}
	t.Fatalf("Did not receive message type %q", want)
	return veritystream.Message{}
}

func readSupportEvent(t *testing.T, conn *websocket.Conn, want veritystream.SupportTicketAction) veritystream.SupportTicketEventPayload {
	t.Helper()
	msg := readMessageOfType(t, conn, veritystream.MsgTicketEvent)
	var payload veritystream.SupportTicketEventPayload
	if err := json.Unmarshal(msg.Payload, &payload); err != nil {
		t.Fatalf("Decode ticket event failed: %v", err)
	}
	if payload.Action != want {
		t.Fatalf("Expected event %q, got %q", want, payload.Action)
	}
	return payload
}

type recordingSupportAuditSink struct {
	mu     sync.Mutex
	events []veritystream.SupportAuditEvent
}

func (r *recordingSupportAuditSink) RecordSupportAudit(_ context.Context, event veritystream.SupportAuditEvent) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = append(r.events, event)
	return nil
}

func TestSupport_AuditSink(t *testing.T) {
	ctx := context.Background()
	store := veritystream.NewMemorySupportTicketStore()
	sink := &recordingSupportAuditSink{}
	service, err := veritystream.NewSupportService(store, nil, nil, veritystream.WithSupportAuditSink(sink))
	if err != nil {
		t.Fatal(err)
	}
	if service.AuditOutbox() != nil {
		t.Fatal("A custom sink must replace the default outbox")
	}

	customer := veritystream.Identity{ClientID: "u-1", Metadata: map[string]string{
		veritystream.IdentityRoleKey:   veritystream.RoleCustomer,
		veritystream.IdentityTenantKey: "acme",
	}}
	agent := veritystream.Identity{ClientID: "a-1", Metadata: map[string]string{
		veritystream.IdentityRoleKey:   veritystream.RoleAgent,
		veritystream.IdentityTenantKey: "acme",
	}}
	if _, err := service.Create(ctx, customer, veritystream.SupportTicket{ID: "t-1", Subject: "help"}); err != nil {
		t.Fatal(err)
	}
	if _, err := service.SetStatus(ctx, agent, "t-1", veritystream.SupportTicketStatusClosed); err != nil {
		t.Fatal(err)
	}

	sink.mu.Lock()
	events := append([]veritystream.SupportAuditEvent(nil), sink.events...)
	sink.mu.Unlock()
	if len(events) != 2 {
		t.Fatalf("Expected 2 audit events, got %d (%+v)", len(events), events)
	}
	if events[0].Action != veritystream.SupportTicketActionCreated || events[0].TenantID != "acme" || events[0].ID == "" {
		t.Fatalf("Unexpected created audit event: %+v", events[0])
	}
	if events[1].Action != veritystream.SupportTicketActionClosed ||
		events[1].From != string(veritystream.SupportTicketStatusOpen) ||
		events[1].To != string(veritystream.SupportTicketStatusClosed) {
		t.Fatalf("Unexpected closed audit event: %+v", events[1])
	}
}

func TestSupport_AuditOutboxDefault(t *testing.T) {
	ctx := context.Background()
	store := veritystream.NewMemorySupportTicketStore()
	service, err := veritystream.NewSupportService(store, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if service.AuditOutbox() == nil {
		t.Fatal("Default service must expose an audit outbox")
	}
	customer := veritystream.Identity{ClientID: "u-1", Metadata: map[string]string{
		veritystream.IdentityRoleKey: veritystream.RoleCustomer,
	}}
	if _, err := service.Create(ctx, customer, veritystream.SupportTicket{ID: "t-1", Subject: "help"}); err != nil {
		t.Fatal(err)
	}
	drained := service.AuditOutbox().Drain()
	if len(drained) != 1 || drained[0].Action != veritystream.SupportTicketActionCreated {
		t.Fatalf("Unexpected outbox contents: %+v", drained)
	}
	if service.AuditOutbox().Len() != 0 {
		t.Fatal("Drain must clear the outbox")
	}
}
