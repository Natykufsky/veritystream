# VerityStream Support, Notifications & UI Production Plan

Status: **implemented — Phase 10 complete with explicit host-side follow-ups** (see §7)

## 1. Scope and principles

VerityStream becomes the **communication and support engine** for the Verity Go ecosystem while remaining an embeddable library.

- No standalone server, no `http.DefaultServeMux` mounts, no ambient globals, no background workers started by `NewHub`.
- Everything is opt-in: handlers are mounted by the host; workers are started explicitly via `Run(ctx)` (`Sweep(ctx)` / `DeliverPending(ctx)` are the single-pass variants).
- Identity, tenants, sessions, and RBAC come from `verity-iam` through host middleware and `adapters/verityiam`, or an explicit host `SupportIdentityResolver`. VerityStream owns no user/tenant/session tables or second auth model.
- All references are limited to **Go Verity libraries**: `verity-iam`, `verity-governance`, `verity-csm`, `verity-docs`, `verity-cloud`, `verity-ledger`, plus the new Go module `veritynotify`.
- Avoid collisions: `SupportTicket` not `Ticket`, `/api/v1/support/*`, `veritystream_*` tables, `VERITYSTREAM_*` env vars, `--vs-*` CSS tokens.
- Core stays dependency-light; channel transports and framework adapters live in isolated packages/modules.
- Existing generic `Ticket*` exports remain as deprecated aliases; all new APIs use `Support*`.

## 2. Target architecture

```text
verity-iam ──(SessionContext)──> adapters/verityiam ──> Identity.Metadata
                                      │
                                      ▼
                         SupportService (core domain)
                         ├── SupportTicketStore (memory / SQL)
                         ├── SupportPolicy + tenant/IDOR enforcement
                         ├── SupportAuditSink + SupportOutboxStore
                         └── Hub (ticket rooms, WS/SSE, chat, token streams)
                                      │
            ┌─────────────────────────┼─────────────────────────┐
            ▼                         ▼                         ▼
   /api/v1/support/* REST     SupportSLAWorker          SupportNotifier
   (mountable handler)        (opt-in, Clock-driven)     (outbox first)
            │                         │                         │
            ▼                         ▼                         ▼
   agent + customer UI        audit/escalation events    veritynotify transports
   (injectable/themable)      + notification events      email/sms/webhook/whatsapp/inapp

verity-cloud / verity-csm / verity-docs / other Go hosts mount only what they need.
```

Boundary notes:

- `verity-iam`: canonical identity and permissions. Core accepts an `IdentityResolver`; `adapters/verityiam` maps `SessionContext` to `Identity` with `role` and `tenant_id`.
- `verity-governance`: reuse its `Clock`, outbox, idempotency, and cursor-pagination **patterns**; never its `Ticket` type or `/requests` routes.
- `verity-csm`: reuse webhook signature/BSP adapter patterns for inbound channels; do not duplicate its auth or conversation storage.
- `verity-docs`: mailer patterns are extracted into `veritynotify`; migrating that service is a deferred host-side follow-up. VerityStream owns notification orchestration, not a copy of mail code or credentials.
- `verity-ledger`: a host audit sink may forward support audit events to it; otherwise events stay in the VerityStream in-memory fallback or host store. No second generic ledger is introduced.
- `verity-cloud`: primary integration target. It mounts handlers at a host-chosen prefix.

## 3. REST surface

Mount via `SupportHandler(config)` under a host-chosen prefix, recommended `/api/v1/support`.

| Method | Path | Purpose | Authorization |
|---|---|---|---|
| `POST` | `/tickets` | Create ticket | IAM-authenticated; tenant from session |
| `GET` | `/tickets` | List tickets with filters and offset pagination | Tenant-scoped; customers see own tickets |
| `GET` | `/tickets/search` | Filter search via configured backend (substring by default) | Tenant-scoped; `q` required; same visibility rules |
| `GET` | `/tickets/{id}` | Ticket detail | `SupportActionRead` |
| `PATCH` | `/tickets/{id}` | Update subject/priority/custom meta | `SupportActionManage` |
| `DELETE` | `/tickets/{id}` | Delete ticket | `SupportActionManage` |
| `POST` | `/tickets/{id}/status` | Status transition | `SupportActionManage`; validated graph |
| `POST` | `/tickets/{id}/assign` | Assign/reassign | `SupportActionManage` |
| `POST` | `/tickets/{id}/replies` | Public reply or agent internal note | `SupportActionReply`; internal note server-gated |
| `GET` | `/tickets/{id}/messages` | Filtered room history | Internal notes removed for customers |
| `GET` | `/tickets/{id}/events` | Ticket lifecycle audit events | `SupportActionRead`; tenant-scoped |
| `POST` | `/tickets/{id}/attachments` | Attachment upload via existing `FileServer` | Scoped to ticket room; size/type caps |
| `GET` | `/sla/policies` | List SLA policies | Admin/agent, tenant-scoped |
| `POST` | `/sla/policies` | Upsert SLA policy | Admin only |
| `GET` | `/notifications/outbox` | Inspect delivery state | Admin only; `503` when outbox not configured |
| `GET` | `/metrics` | Support metrics snapshot | Admin only; `503` when metrics not configured |
| `POST` | `/webhooks/{channel}` | Inbound channel webhook | HMAC verified; idempotency key in payload; no IAM session |

Transport endpoints already provided by the Hub (`/ws`, `/sse`, `/history`, `/files`) are mounted separately by the host and must use `SupportTicketAuthorizer` for ticket rooms.

## 4. Implementation phases

### Phase 10A — Guardrails and naming

- [x] Project agent rules record the Go-only Verity boundary and collision rules.
- [x] New exports use `Support*`; `Ticket*` names remain deprecated aliases.
- [ ] A lint/test check that rejects new generic exports and non-`veritystream_*` table names is not implemented. SQL tests assert table prefixes, but no lint rule rejects new generic exports.
- [x] README and roadmap reflect the expanded scope.

Verify: `go vet ./...`.

### Phase 10B — Domain, persistence, and service hardening

Files: `ticket.go`, `ticket_store_sql.go`, `support_service.go`, `support_audit.go`, `support_sla.go`, `support_domain.go`, `support_sql.go`.

- [x] `SupportClock` is injected into `SupportService` and workers.
- [x] Ticket state includes `sla_policy_id`, `first_response_due_at`, `resolution_due_at`, `first_responded_at`, `escalation_level`, `breached_at`, and `version`.
- [x] `SupportAuditEvent` and a `SupportAuditSink` are persisted to `veritystream_support_audit_events` via `SQLSupportStore.AppendSupportAuditEvent`. There is no exported generic `SupportAuditStore` interface.
- [x] `SupportOutboxStore` persists `veritystream_support_outbox` rows with status, attempts, lease, idempotency key, and delivery log.
- [x] Status transitions are validated and mutations support optimistic concurrency via `version` / `If-Match`.
- [x] Tenant, requester, room ID, and creation time are immutable; stores derive `RoomID` from the immutable ID.
- [x] Create/update/status/assign/reply/delete/SLA escalation emit audit events.
- [x] Internal notes are rejected at the chat validator and reply handler, and filtered from customer/bot message reads.

Verify: `go test -run 'TestSupport|TestTicket|TestSQLStore' ./...`.

### Phase 10C — REST handlers and IAM adapter

Files: `support_http.go`, `adapters/verityiam/identity.go`, `support_http_test.go`, `support_http_matrix_test.go`.

- [x] `SupportIdentityResolver` is a host-supplied `func(*http.Request) (Identity, error)`; core never imports IAM.
- [x] `adapters/verityiam.IdentityResolver` maps a host `SessionLookup` into `Identity.Metadata` (`role`, `tenant_id`, `user_id`, `iam_role_key`, optional `email`/`permissions`); platform admins map to `RoleAdmin`.
- [x] Anonymous identities are rejected by default; the handler never falls back to `DefaultAuthorizer`.
- [x] Bodies are decoded with `DisallowUnknownFields`, capped at 1 MiB by default, and query values are strictly typed/bounded.
- [x] Domain errors map to `400/401/403/404/409/422/429/503` with stable `error.code` values, human-readable/actionable `error.message` text, and `request_id`; raw DB errors and stack traces are not returned. Adapters can attach client-safe text with `WithSupportPublicMessage(err, message)` / `SupportPublicMessage(err)` via the `SupportPublicError` interface, and unconfigured optional services return the `ErrSupportMetricsUnavailable`, `ErrSupportOutboxUnavailable`, `ErrSupportSLAPoliciesUnavailable`, `ErrSupportIdempotencyUnavailable`, or `ErrSupportFileServerUnavailable` `503` sentinels.
- [x] A token-bucket limiter applies to all routes; optional per-identity/per-route idempotency caches 2xx responses on mutating routes.
- [x] `SupportTicketAuthorizer(base, store, policy, SupportActionRead)` binds ticket rooms for host-mounted `/ws` and `/sse`.
- [ ] The exhaustive matrix for every endpoint is still partial. Current tests cover lifecycle/IDOR, optimistic concurrency, validation, auth/rate limits, attachments, webhook verification/idempotency, SLA/outbox administration, and base-path routing; metrics and some negative branches are not fully matrix-tested.

Verify: `go test -run 'TestSupport|TestTicket|TestVerityIAM|TestSQLStore' ./...`.

### Phase 10D — Notifications and channel adapters

New Go module: `/data/development/go/verity-notify` (`github.com/Natykufsky/verity-notify`).

- [x] `veritynotify/email` provides SMTP and Zepto transports with no embedded credentials.
- [x] `veritynotify/webhook` provides HMAC signing/verification and delivery-log patterns. `webhook.Deliverer` signs outbound requests with `VERITYNOTIFY_WEBHOOK_SECRET` (`X-Veritynotify-Signature` / `X-Veritynotify-Timestamp`), accepts only HTTPS endpoints (plus loopback HTTP), rejects redirects, and bounds response reads. Register it on a `notify.Dispatcher` for `notify.ChannelWebhook`; `verity-cloud/internal/supportnotify.Notifier` plus `SupportNotifierWorker` deliver queued webhook rows. VerityStream core gains no outbound HTTP endpoint.
- [x] `veritynotify/whatsapp` provides BSP transport and inbound signature verification.
- [x] `veritynotify/sms` defines a provider-only interface; implementations remain in host services.
- [x] `veritynotify/inapp` defines a `Publisher` interface. A host adapter publishes into a VerityStream `Hub`; the Hub does not implement that interface directly.
- [ ] **Deferred / out-of-scope:** migrate `verity-docs` to import `veritynotify` and remove its internal mailer. No `verity-docs` code was changed, and VerityStream core has no dependency on it.
- [x] `SupportNotifierWorker` leases outbox rows, dispatches via a `SupportNotifier`, records delivery state, and retries with bounded backoff.
- [x] `SupportChannelAdapter` has `Verify(r)` and `Parse(body)`; inbound verification happens before parsing. The veritynotify inbound adapter wraps bad-signature and invalid-payload failures with public messages so handlers return `401 INVALID_SIGNATURE` / `422 VALIDATION_ERROR` without leaking verification detail.
- [x] Inbound webhooks require a payload idempotency key so retries cannot create duplicate replies.
- [x] Transport secrets are read from `VERITYNOTIFY_*` environment variables by veritynotify constructors; VerityStream core reads no secrets.

Verify: veritynotify `go vet ./... && go test ./...` passes, including fake-transport tests for delivery, retry, dedupe, and invalid HMAC rejection.

### Phase 10E — SLA, escalation, and search

- [x] `SupportSLAPolicyStore` persists `veritystream_support_sla_policies` keyed by tenant/priority.
- [x] `SupportSLAWorker` scans active tickets, emits breach/escalation events, writes audit rows, and enqueues notifications.
- [x] Level/version guards and outbox idempotency keys prevent duplicate escalations on repeated scans.
- [x] `SupportTicketQuery` adds tenant-scoped `q` search plus tenant/status/priority/assignee/requester filters, `after`, `limit`, and `offset`. There is no separate `SupportSearchQuery` export.
- [x] `SupportSearchBackend` (`SearchSupportTickets(ctx, SupportTicketQuery)`) is opted in with `WithSupportSearchBackend(backend)` on `NewSupportService`. `SupportService.List` uses it only for a non-empty `q`: it passes the tenant/requester-scoped query to the backend and re-authorizes every returned ticket via `AuthorizeSupportTicket`. Without the option, the existing substring listing is unchanged. `SearchBackend()` exposes the configured backend.
- [x] `SQLSupportTicketStore` and `MemorySupportTicketStore` implement `SupportSearchBackend`. Postgres uses parameterized `to_tsvector('simple', ...) @@ websearch_to_tsquery('simple', $n)` with a GIN expression index created by `EnsureSchema`; MySQL/SQLite keep bounded substring matching; memory uses its normal `ListTickets` matching for tests and small data.
- [x] Metrics cover SLA breaches, escalations, notifications sent/failed, searches, and search latency.

Verify: targeted Go tests with fake clocks, tenant isolation checks, and SQL dialect tests pass.

### Phase 10F — Injectable agent/customer UI

- [x] React components under `client/src/support/` are exported as `@veritystream/client/support`.
- [x] `SupportUIConfig` exposes `apiBase`, `wsBase`, `sseBase`, `authTokenProvider`, `tenantId`, `locale`, `theme`, `featureFlags`, `slots`, `onEvent`, `client`, and `protocol`.
- [x] `SupportUIHandler(config)` is an opt-in Go asset server: it serves a minimal HTML shell plus host-provided built `@veritystream/client/support` bundles from any `fs.FS`, with path validation, extension allow-list, cached immutable assets, and a per-response CSP nonce. It mounts no routes and performs no authentication; hosts supply the built bundle and IAM middleware.
- [x] Agent console includes queues, detail, public reply vs internal note, assign/status/priority, attachments, SLA badges, and audit timeline.
- [x] Customer widget includes create ticket, own-ticket list, thread, status, and attachments.
- [x] Theming uses CSS custom properties only (`--vs-*` defaults with host tokens first), a `vs-` class prefix, and no global reset.
- [x] Support assets contain no CDN fonts; CSP guidance is documented in `docs/support-host-integration.md`.
- [x] Slots cover host branding, header/footer, extra queue columns, and custom detail panels.

Verify: `npm run typecheck`, `npm run build`, `npm test`.

### Phase 10G — SDK, docs, and rollout

- [x] Namespaced TS SDK methods cover ticket CRUD, search, status/assign/reply, messages/events/metrics/outbox, attachments, and subscriptions; mutations accept `ifMatch`.
- [x] OpenAPI document is at `docs/api/support-openapi.yaml`.
- [x] README documents `net/http` mounting plus chi/Gin/Fiber notes.
- [x] `docs/support-host-integration.md` documents verity-iam mapping and the no-built-in-IAM guarantee.
- [x] `docs/veritynotify-migration.md` documents transport extraction; the `verity-docs` migration is a deferred host-side follow-up.
- [x] Phase 10 completion is recorded in `docs/records/production-roadmap-plan.md`.

Verify: README examples use exported APIs; SDK dist rebuilt; targeted Go and JS tests pass (§7).

## 5. Security acceptance criteria

- Every REST/WS/SSE route resolves identity through IAM or an explicit host resolver; anonymous default authorizer is never sufficient.
- Tenant and requester come from authenticated context, never from client body/query.
- Every ticket query is tenant-scoped; cross-tenant access returns `403` or `404` without revealing existence.
- Internal notes are filtered server-side for customers and bots.
- All inputs are strictly typed and bounded; SQL is parameterized; table names are fixed/validated identifiers.
- Webhooks require HMAC/signature verification and idempotency keys before parsing.
- Secrets come from env vars only; no credentials or tokens in source, fixtures, or UI bundles.
- Uploads are size/type capped, stored via `StorageBackend`, and rendered in a sandboxed context.
- Lifecycle changes produce audit events; SLA escalations enqueue durable notification outbox rows.
- Rate limits apply to every handler route, including webhook ingestion.

## 6. Done when

A Go host can mount `/api/v1/support/*` with IAM-derived identity, create/search/update tickets, stream live ticket chat over WS/SSE, receive verified channel inbound messages, see SLA breaches/escalations with audit history, deliver notifications through extracted `veritynotify` transports, and optionally mount themeable agent/customer UI — without VerityStream owning users, login, or any route/table that conflicts with another Verity Go library.

## 7. Verification and status

Implemented in the current working tree: Phase 10A–G core handler, domain hardening, IAM adapter, veritynotify extraction/adapters (including signed outbound webhook delivery), SLA and notifier workers, opt-in `SupportSearchBackend` full-text search, human-readable error messages with public-message adapters, opt-in React SDK/UI plus opt-in Go `SupportUIHandler` asset server, OpenAPI contract, and host-integration docs.

Known passing checks:

- `go vet ./...` in `verity-stream`.
- `go test -run 'TestSupport|TestTicket|TestVerityIAM|TestSQLStore' ./...` in `verity-stream`.
- `npm run typecheck && npm run build && npm test` in `client`.
- `go vet ./... && go test ./...` in `/data/development/go/verity-notify`.

Deferred or host-side follow-ups (not claimed as implemented):

- Lint rule rejecting generic exports and non-`veritystream_*` table names.
- Exhaustive negative-case matrix for every REST endpoint.
- `verity-docs` migration to `veritynotify` (out of scope; no `verity-docs` files changed).
- Host wiring into `verity-cloud` (routes, IAM mapping, and workers) is still pending; the new UI handler is exported but not mounted by the host.

Operational caveats:

- `/tickets/search` uses the configured `SupportSearchBackend` only when `q` is non-empty; `/tickets` always uses the store. Postgres needs `EnsureSchema` to create the GIN expression index before full-text queries are indexed; other dialects use bounded substring matching.
- `error.code` is the stable branch key; `error.message` is client-safe human-readable text. Adapters should wrap internal errors with `WithSupportPublicMessage` rather than exposing them.
- `GET /tickets/{id}/events` reads `SupportService.AuditOutbox()`. With `WithSupportAuditSink`, that fallback is nil and the endpoint returns `[]`; hosts should read audit rows from their sink.
- Webhook routes skip handler-side identity resolution but not host IAM middleware. Exempt `POST /webhooks/*` from host IAM and rely on adapter signature verification.
- `GET /metrics`, `GET /notifications/outbox`, and SLA policy routes return `503` when their corresponding service options are not configured.
