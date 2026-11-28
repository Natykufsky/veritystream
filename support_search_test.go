package veritystream_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/Natykufsky/veritystream"
)

var (
	_ veritystream.SupportSearchBackend = (*veritystream.MemorySupportTicketStore)(nil)
	_ veritystream.SupportSearchBackend = (*veritystream.SQLSupportTicketStore)(nil)
)

type supportCountingSearchBackend struct {
	calls   int
	query   veritystream.SupportTicketQuery
	tickets []veritystream.SupportTicket
}

func (b *supportCountingSearchBackend) SearchSupportTickets(_ context.Context, q veritystream.SupportTicketQuery) ([]veritystream.SupportTicket, error) {
	b.calls++
	b.query = q
	return append([]veritystream.SupportTicket(nil), b.tickets...), nil
}

func TestSupportService_UsesSearchBackendWithVisibilityChecks(t *testing.T) {
	ctx := context.Background()
	store := veritystream.NewMemorySupportTicketStore()
	service, err := veritystream.NewSupportService(store, nil, veritystream.DefaultSupportPolicy)
	if err != nil {
		t.Fatal(err)
	}
	customer := supportTestIdentity("u-1", veritystream.RoleCustomer, "acme")
	other := supportTestIdentity("u-2", veritystream.RoleCustomer, "acme")
	own, err := service.Create(ctx, customer, veritystream.SupportTicket{Subject: "Invoice question"})
	if err != nil {
		t.Fatal(err)
	}
	foreign, err := service.Create(ctx, other, veritystream.SupportTicket{Subject: "Invoice for someone else"})
	if err != nil {
		t.Fatal(err)
	}
	backend := &supportCountingSearchBackend{tickets: []veritystream.SupportTicket{own, foreign}}
	service, err = veritystream.NewSupportService(store, nil, veritystream.DefaultSupportPolicy,
		veritystream.WithSupportSearchBackend(backend),
	)
	if err != nil {
		t.Fatal(err)
	}
	tickets, err := service.List(ctx, customer, veritystream.SupportTicketQuery{Q: "invoice", Limit: 10})
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if backend.calls != 1 || backend.query.Q != "invoice" {
		t.Fatalf("backend calls = %d, query = %+v", backend.calls, backend.query)
	}
	if backend.query.TenantID != "acme" || backend.query.RequesterID != "u-1" {
		t.Fatalf("backend query was not tenant/requester scoped: %+v", backend.query)
	}
	if len(tickets) != 1 || tickets[0].ID != own.ID {
		t.Fatalf("search results = %+v, want only %s", tickets, own.ID)
	}
}

func TestSQLSupportTicketStore_FullTextAndFallbackQueries(t *testing.T) {
	ctx := context.Background()
	registerAndOpen := func(name string) (*sql.DB, *mockSQLState) {
		state := &mockSQLState{}
		sql.Register(name, &mockSQLDriver{state: state})
		db, err := sql.Open(name, "")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		return db, state
	}

	postgres, pgState := registerAndOpen("verity_mock_search_pg")
	pgStore, err := veritystream.NewSQLSupportTicketStore(veritystream.SQLSupportTicketStoreConfig{
		DB: postgres, Dialect: veritystream.DialectPostgres,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pgStore.SearchSupportTickets(ctx, veritystream.SupportTicketQuery{Q: "billing invoice", Limit: 5}); err != nil {
		t.Fatalf("postgres search: %v", err)
	}
	pgState.mu.RLock()
	pgQueries := append([]string(nil), pgState.queries...)
	pgState.mu.RUnlock()
	if len(pgQueries) == 0 || !strings.Contains(pgQueries[len(pgQueries)-1], "websearch_to_tsquery('simple', $1)") {
		t.Fatalf("postgres query did not use full-text search: %v", pgQueries)
	}

	sqlite, sqliteState := registerAndOpen("verity_mock_search_sqlite")
	sqliteStore, err := veritystream.NewSQLSupportTicketStore(veritystream.SQLSupportTicketStoreConfig{
		DB: sqlite, Dialect: veritystream.DialectSQLite,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sqliteStore.SearchSupportTickets(ctx, veritystream.SupportTicketQuery{Q: "billing invoice", Limit: 5}); err != nil {
		t.Fatalf("sqlite search: %v", err)
	}
	sqliteState.mu.RLock()
	sqliteQueries := append([]string(nil), sqliteState.queries...)
	sqliteState.mu.RUnlock()
	if len(sqliteQueries) == 0 || !strings.Contains(sqliteQueries[len(sqliteQueries)-1], "LOWER(subject) LIKE ?") {
		t.Fatalf("sqlite query did not use substring fallback: %v", sqliteQueries)
	}
}

func TestSupportHTTP_HumanReadableErrors(t *testing.T) {
	customer := supportTestIdentity("u-1", veritystream.RoleCustomer, "acme")
	admin := supportTestIdentity("a-1", veritystream.RoleAdmin, "acme")
	handler, _ := newSupportTestHandler(t)
	ticket := decodeSupportTicket(t, supportRequest(t, handler, http.MethodPost, "/tickets", customer, map[string]string{
		"subject": "Human readable errors",
	}, nil))
	cases := []struct {
		name     string
		method   string
		path     string
		identity veritystream.Identity
		body     []byte
		status   int
		code     string
		contains string
	}{
		{"not found", http.MethodGet, "/tickets/missing-ticket", customer, nil, http.StatusNotFound, "NOT_FOUND", "ticket was not found"},
		{"missing identity", http.MethodGet, "/tickets", veritystream.Identity{}, nil, http.StatusUnauthorized, "UNAUTHORIZED", "Sign in to continue."},
		{"bad json", http.MethodPost, "/tickets", customer, []byte(`{"subject":`), http.StatusBadRequest, "INVALID_REQUEST", "single valid JSON object"},
		{"bad status", http.MethodPost, "/tickets/" + ticket.ID + "/status", customer, []byte(`{"status":"invalid"}`), http.StatusUnprocessableEntity, "VALIDATION_ERROR", "status is not supported"},
		{"long subject", http.MethodPost, "/tickets", customer, []byte(`{"subject":"` + strings.Repeat("x", veritystream.MaxSupportTicketSubjectLength+1) + `"}`), http.StatusUnprocessableEntity, "VALIDATION_ERROR", "at most 512 characters"},
		{"metrics disabled", http.MethodGet, "/metrics", admin, nil, http.StatusServiceUnavailable, "METRICS_UNAVAILABLE", "Metrics are not enabled"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			headers := map[string]string{"Content-Type": "application/json"}
			rec := supportRequestRaw(t, handler, tc.method, tc.path, tc.identity, tc.body, headers)
			supportStatus(t, rec, tc.status)
			envelope := decodeSupportEnvelope(t, rec)
			if envelope.Error == nil || envelope.Error.Code != tc.code {
				t.Fatalf("error = %+v, want code %s", envelope.Error, tc.code)
			}
			if !strings.Contains(envelope.Error.Message, tc.contains) {
				t.Fatalf("message %q does not contain %q", envelope.Error.Message, tc.contains)
			}
		})
	}
}

func TestSupportPublicMessagePreservesCause(t *testing.T) {
	base := errors.New("secret database detail")
	wrapped := veritystream.WithSupportPublicMessage(base, "The ticket could not be saved. Retry.")
	if !errors.Is(wrapped, base) {
		t.Fatal("wrapped error lost its cause")
	}
	if got := veritystream.SupportPublicMessage(wrapped); got != "The ticket could not be saved. Retry." {
		t.Fatalf("public message = %q", got)
	}
}

type supportErrorStore struct {
	veritystream.SupportTicketStore
	err error
}

func (s supportErrorStore) GetTicket(context.Context, string) (veritystream.SupportTicket, error) {
	return veritystream.SupportTicket{}, s.err
}

func TestSupportHTTP_PrefersPublicErrorMessage(t *testing.T) {
	cause := errors.New("internal row detail that must not be exposed")
	err := veritystream.WithSupportPublicMessage(
		fmt.Errorf("load ticket: %w (%v)", veritystream.ErrSupportTicketNotFound, cause),
		"This ticket is temporarily unavailable. Retry shortly.",
	)
	store := supportErrorStore{SupportTicketStore: veritystream.NewMemorySupportTicketStore(), err: err}
	service, err := veritystream.NewSupportService(store, nil, veritystream.DefaultSupportPolicy)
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
	currentTestIdentity = supportTestIdentity("u-1", veritystream.RoleCustomer, "acme")
	rec := supportRequest(t, handler, http.MethodGet, "/tickets/t-1", currentTestIdentity, nil, nil)
	supportStatus(t, rec, http.StatusNotFound)
	envelope := decodeSupportEnvelope(t, rec)
	if envelope.Error == nil || envelope.Error.Message != "This ticket is temporarily unavailable. Retry shortly." {
		t.Fatalf("error = %+v", envelope.Error)
	}
}
