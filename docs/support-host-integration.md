# Support Host Integration

VerityStream ships support primitives, not a user system. The host owns login, sessions, HTTP mounting, asset delivery, and transport credentials. Core never imports `verity-iam` or `veritynotify`; IAM mapping lives in `adapters/verityiam`, and the notification bridge lives in the host at `internal/supportnotify`. Neither core module depends on the other; only the host imports both.

## Identity mapping

Install host IAM middleware that puts a `verity-iam` `SessionContext` in the request context, then adapt it once:

```go
func sessionLookup(ctx context.Context) (iamadapter.Session, bool) {
	session, ok := iam.SessionFromContext(ctx)
	if !ok {
		return iamadapter.Session{}, false
	}
	tenantID := ""
	if session.TenantID != uuid.Nil { // avoid turning a nil UUID into a tenant scope
		tenantID = session.TenantID.String()
	}
	return iamadapter.Session{
		UserID:          session.UserID.String(),
		Email:           session.Email,
		TenantID:        tenantID,
		RoleKey:         session.RoleKey,
		Permissions:     session.Permissions,
		IsPlatformAdmin: session.IsPlatformAdmin,
	}, true
}

handler, err := veritystream.SupportHandler(veritystream.SupportHandlerConfig{
	Service:          service,
	IdentityResolver: iamadapter.IdentityResolver(sessionLookup),
	BasePath:         "/api/v1/support",
})
```

`IdentityFromSession` sets `Identity.ClientID` from `UserID` and metadata keys `role`, `tenant_id`, `user_id`, `iam_role_key`, plus optional `email` and comma-joined `permissions`. Role mapping: platform admin → `admin`; role keys containing `admin`, `owner`, `agent`, or `support` (plus `support`/`staff`) map to `admin`/`agent`; `bot` maps to `bot`; empty or unknown keys default to `customer`.

When no resolver is configured, `SupportHandler` falls back to `SupportIdentityFromContext(r.Context())`. Missing, anonymous, or resolver-error identities return `401 UNAUTHORIZED`. The handler never falls back to the permissive default chat authorizer.

## HTTP mounting

`BasePath` must start with `/`; the handler strips it before routing. Mount the returned `http.Handler` as a catch-all under that prefix. With `net/http`:

```go
guarded := iamMiddleware(supportHandler)
mux.Handle("/api/v1/support/", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/api/v1/support/webhooks/") {
		supportHandler.ServeHTTP(w, r)
		return
	}
	guarded.ServeHTTP(w, r)
}))
```

For chi, Gin, or Fiber, mount the same handler as a catch-all (`r.Handle("/api/v1/support/*", h)`, `r.Any("/api/v1/support/*path", gin.WrapH(h))`, or `app.All("/api/v1/support/*", adaptor.HTTPHandler(h))`) and apply the same webhook exemption. Do not rely on `http.DefaultServeMux` registration.

`POST /webhooks/{channel}` has no IAM session: `SupportHandler` skips identity resolution for those requests and the configured `SupportChannelAdapter` verifies the signature before parsing. If host IAM middleware wraps the whole mount, it will reject webhooks first; exempt the path as shown. Payloads must include `idempotency_key`, so configure `SupportHandlerConfig.IdempotencyStore` or the route returns `503 IDEMPOTENCY_UNAVAILABLE`.

Optional handler guards:

- `MaxRequestBodyBytes` (default 1 MiB) caps JSON bodies; uploads are capped by `FileServer`/`StorageBackend`.
- `RateLimiter` (default 300 requests/minute per identity, route, and method) applies to all routes.
- `If-Match` on mutations carries `SupportTicket.version`; stale versions return `409 CONFLICT`.
- `WithSupportMetrics`, `WithSupportOutbox`, and `WithSupportSLAPolicies` must be present on the service used by the handler or `/metrics`, `/notifications/outbox`, and `/sla/policies` return `503` (`ErrSupportMetricsUnavailable`, `ErrSupportOutboxUnavailable`, `ErrSupportSLAPoliciesUnavailable`). Uploads without a `FileServer` return `503 ErrSupportFileServerUnavailable`; webhooks with an idempotency key but no store return `503 ErrSupportIdempotencyUnavailable`.

## Error responses

`error.code` is a stable machine code; `error.message` is a human-readable, actionable sentence and never leaks internal detail (for example `Sign in to continue.`, `The requested ticket was not found.`, `The resource changed since you loaded it. Reload it and try again.`, or `Something went wrong. Include the request ID when contacting support.`). Host adapters can attach client-safe text with `veritystream.WithSupportPublicMessage(err, message)` and inspect it with `veritystream.SupportPublicMessage(err)` (any error implementing `SupportPublicError`); the HTTP layer prefers that text over the per-code fallback. Keep SQL, secrets, stack traces, and internal IDs out of public messages, and log `request_id` for support requests. For inbound webhooks the veritynotify adapter attaches public messages for bad signatures (`401 INVALID_SIGNATURE`) and invalid payloads (`422 VALIDATION_ERROR`).

## Signed outbound webhooks

Outbound webhooks are sent by `veritynotify/webhook.Deliverer` on the dispatcher used by `verity-cloud/internal/supportnotify.Notifier` and driven by `SupportNotifierWorker`. No new outbound HTTP route is added to VerityStream; the `/webhooks/{channel}` route is inbound only.

```go
webhookCfg, err := webhook.ConfigFromEnv() // VERITYNOTIFY_WEBHOOK_SECRET (>= 16 bytes)
if err != nil {
	return err
}
deliverer, err := webhook.NewDeliverer("https://hooks.example.com/veritystream", webhookCfg, nil)
if err != nil {
	return err
}
if err := dispatcher.Register(notify.ChannelWebhook, deliverer); err != nil {
	return err
}
notifier, err := vsnotify.NewNotifier(dispatcher)
if err != nil {
	return err
}
worker, err := veritystream.NewSupportNotifierWorker(veritystream.SupportNotifierWorkerConfig{
	Store: outboxStore, Notifier: notifier, Owner: "host-1", Metrics: metrics,
})
if err != nil {
	return err
}
// start worker.Run(ctx) explicitly; worker.DeliverPending(ctx) runs one pass.
```

`NewDeliverer` accepts HTTPS endpoints (or HTTP only for `localhost`/loopback IPs), rejects credentials, query strings, fragments, and redirects, and signs each JSON POST as HMAC-SHA256 over `<unix timestamp>.<body>` with `VERITYNOTIFY_WEBHOOK_SECRET`. It sends `X-Veritynotify-Signature` (`sha256=...`) and `X-Veritynotify-Timestamp`; receivers should verify with `webhook.ConfigFromEnv()` + `webhook.NewVerifier(cfg)` and its `VerifyRequest(r)` (or `VerifyBodyRequest`), which enforce the timestamp tolerance and bounded replay protection.

## Real-time rooms

Hub `/ws`, `/sse`, `/history`, and `/files` routes are mounted separately by the host and use `AuthorizerFunc`, not the REST resolver. Bind ticket rooms with:

```go
auth := veritystream.SupportTicketAuthorizer(hostAuth, tickets, nil, veritystream.SupportActionRead)
mux.Handle("/ws", hub.WebSocketHandler(auth))
mux.Handle("/sse", hub.SSEHandler(auth))
```

Register `WithClientPayloadValidator(veritystream.DefaultClientPayloadValidator)` so clients cannot publish `internal` notes or mismatched `ticket_id` values. Server-side internal notes use `SupportService.Reply` / `hub.PublishChatMessage`; message history is filtered again for customers and bots by `GET /tickets/{id}/messages`.

## UI delivery and CSP

The React entry points are opt-in imports from `@veritystream/client/support` (`SupportAgentConsole`, `SupportCustomerWidget`, `SupportProvider`, `useSupportSdk`). There is no fixed embedded app: the host bundles and serves assets at its chosen path. `SupportUIHandler(SupportUIConfig{Assets: builtBundleFS, BasePath: "/support-ui", Props: json.RawMessage(...)})` is an opt-in Go asset server that reads the built bundle from any `fs.FS` (for example an `embed.FS` subdirectory or `os.DirFS`) and serves a minimal HTML shell plus validated static assets. Keep the handler mounted with its prefix intact (do not `StripPrefix` before it) and apply host IAM middleware to the mount; it performs no authentication. The default response CSP is strict (`script-src 'self'`, `style-src 'self'`, no external sources) with a per-response nonce for the config bootstrap; if `CSP` is overridden, the host must supply compatible inline-script/style permissions. The React `SupportUIConfig` (serialized into the Go handler's `Props`) accepts `apiBase` (default `/api/v1/support`), `wsBase`, `sseBase`, `authTokenProvider`, `tenantId`, `locale`, `theme`, `featureFlags`, `slots`, `onEvent`, `client`, and `protocol` (`ws` or `sse`). The SDK sends a Bearer token from the provider on REST calls and places the token in the stream URL query string for WebSocket/SSE; terminate TLS and avoid logging query strings.

Theme through `--vs-*` custom properties (`--vs-bg`, `--vs-surface`, `--vs-border`, `--vs-text`, `--vs-accent`, `--vs-radius`, etc.) or host tokens such as `--background`/`--primary`. Support CSS uses a `vs-` class prefix, inline style objects, and no global reset. It contains no CDN font imports.

A starting CSP for a same-origin host (adjust host-specific sources):

```text
default-src 'self';
script-src 'self';
style-src 'self' 'unsafe-inline';
connect-src 'self' wss: https:;
img-src 'self' blob: data:;
font-src 'self';
object-src 'none';
base-uri 'self'
```

`style-src 'unsafe-inline'` is required only for component inline style objects; remove it if the host transforms those styles into classes or nonces them. Restrict `connect-src` to the exact support API and stream origins rather than wildcards in production.

See `docs/api/support-openapi.yaml` for the REST contract and `docs/veritynotify-migration.md` for transport credentials and webhook verification.
