# Agent Guidelines — VerityStream

Applies to OpenCode, Claude Code, Cursor, Gemini CLI, and any other coding agent working in this repo.

## Scope: embeddable library, not a product

- VerityStream is an embeddable Go library plus an optional TypeScript SDK. Do not turn it into a standalone app or default-running server.
- No ambient globals, no routes mounted on `http.DefaultServeMux`, and no background services required by `NewHub`. Every capability is opt-in via options or explicit handlers.
- Core stays dependency-light. New dependencies must be justified and isolated in an adapter package.
- Identity and tenancy come from `verity-iam`. SLA policy, notification delivery, and UI are opt-in VerityStream capabilities configured by the host.
- Default tests must run offline with in-memory or mock stores. No external DB/broker required.

## Boundaries with other Verity libraries

- `verity-iam` is canonical for users, tenants, memberships, sessions, JWT, and RBAC. Never add user/tenant/session tables, login routes, or a second permission model. Map IAM `SessionContext` into `Identity.Metadata` (`role`, `tenant_id`).
- `verity-governance` owns maker-checker approval tickets. The support domain must use `SupportTicket` / `SupportTicketStore`, never generic `Ticket` in new exported APIs. Reuse its `Clock`, outbox, idempotency, and `ListFilter` patterns only.
- `verity-csm` owns conversations, leads, and WhatsApp BSP webhooks. Reuse its signature validation and connector patterns; do not duplicate `/api/v1/auth` or `/webhook/*` routes.
- `verity-docs` owns documentation workflows; its internal mailer is extracted into the Go `veritynotify` module. VerityStream owns ticket-notification orchestration only. Never duplicate transports or credentials.
- `verity-cloud` is the primary host and integration target. Mount VerityStream handlers explicitly; never auto-register routes.
- `verity-ledger` is the ledger/audit boundary. Publish support audit events through its interfaces when present; otherwise use the VerityStream support audit outbox.
- Reference only Go Verity libraries (`verity-iam`, `verity-governance`, `verity-csm`, `verity-docs`, `verity-cloud`, `verity-ledger`) and `veritynotify`. Non-Go projects are out of scope and must not be cited as patterns or dependencies.

## Naming and collision rules

- HTTP: mount only under a host-chosen prefix; recommended `/api/v1/support/*`. Never claim `/`, `/api/v1/auth`, `/requests`, or `/webhook/*`.
- SQL: prefix every table with `veritystream_` (for example `veritystream_support_tickets`). No bare `tickets`, `messages`, or `users` tables.
- Go exports: use domain-qualified names (`SupportTicket`, `SupportTicketStore`, `SupportNotification`, `SupportHandler`). New generic exports named `Ticket`, `Store`, `Handler`, `Client`, `Event`, or `Message` are prohibited.
- Existing `Ticket` / `TicketStore` identifiers are legacy. Keep compatibility aliases, but do not build new APIs on them; rename fully in the next major version.
- Environment variables use `VERITYSTREAM_*`. Config keys use `veritystream.*`. CSS custom properties use `--vs-*`.
- UI assets must be opt-in, mounted under a host-chosen path, namespaced with `vs-` classes, and themed only through CSS variables. No global CSS resets or third-party CDN dependencies by default.

## Security baseline (non-negotiable)

- Authenticate and authorize every REST, WebSocket, and SSE route through injected IAM middleware and `SupportPolicy`.
- Tenant-scope every query and enforce IDOR checks. Never trust client-supplied tenant, role, assignee, or visibility.
- Validate all bodies, query parameters, and headers with strict schemas. Use parameterized SQL only.
- Require HMAC/signature verification and idempotency keys on inbound webhooks. Read all secrets from environment variables.
- Filter internal notes and cross-tenant data server-side, not only in the UI.
- Emit audit events for ticket lifecycle changes, cap uploads, rate-limit endpoints, and never return stack traces or raw DB errors.

## Change rules

- Public API changes require matching `README.md`, TypeScript SDK types, and tests in the same change.
- Rebuild the SDK after any `client/src/**` edit: `cd client && npm run build`.
- Update `support-ticketing.md` and `docs/records/production-roadmap-plan.md` when feature phases change.
- Run targeted `go test -run ...`, `go vet`, and `npm test` before finishing.
