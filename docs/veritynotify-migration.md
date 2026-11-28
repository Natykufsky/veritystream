# veritynotify Migration and Wiring

`veritynotify` is a separate Go module (`github.com/Natykufsky/verity-notify`, source at `/data/development/go/verity-notify`) that owns outbound notification transports and verified inbound webhook parsing. VerityStream core keeps notification **orchestration** (`SupportOutboxStore`, `SupportNotifierWorker`, `SupportChannelAdapter`) and has no IAM, `verity-docs`, or transport-secret dependency. The bridge that joins the two lives in the host at `verity-cloud/internal/supportnotify` (imported as `vsnotify` below); neither core module depends on the other, so installing one never pulls the other in.

Mailer patterns were extracted from `verity-docs` and webhook/BSP patterns from `verity-csm`. Migrating `verity-docs` itself to import `veritynotify` is a deferred host-side follow-up; no `verity-docs` code or credentials were changed here.

## Transports

| Package | Constructor | Purpose |
|---|---|---|
| `email` | `SMTPConfigFromEnv()` + `NewSMTPTransport(cfg)` | SMTP with `starttls` or `tls`. |
| `email` | `ZeptoConfigFromEnv()` + `NewZeptoTransport(cfg, nil)` | ZeptoMail HTTPS API. |
| `webhook` | `ConfigFromEnv()` + `NewVerifier(cfg)` | HMAC-SHA256 signature/timestamp verification for inbound requests. |
| `webhook` | `NewDeliverer(endpoint, cfg, client)` | Signed outbound delivery (`Transport` for `notify.ChannelWebhook`). |
| `whatsapp` | `ConfigFromEnv()` + `NewHTTPBSP(cfg, nil)` + `NewTransport(bsp)`; `NewInboundVerifier(nil)` | WhatsApp BSP outbound and signed inbound webhooks. |
| `sms` | `NewTransport(provider)` | Provider interface only; host implements `Send(ctx, notify.Message) error`. |
| `inapp` | `NewTransport(publisher, clock)` | Host `Publisher` interface; a host adapter publishes into a VerityStream `Hub`. |

Register transports on one dispatcher per host process:

```go
emailCfg, err := email.SMTPConfigFromEnv()
if err != nil {
	return err
}
transport, err := email.NewSMTPTransport(emailCfg)
if err != nil {
	return err
}
dispatcher, err := notify.NewDispatcher(notify.DispatcherConfig{})
if err != nil {
	return err
}
if err := dispatcher.Register(notify.ChannelEmail, transport); err != nil {
	return err
}
notifier, err := vsnotify.NewNotifier(dispatcher)
if err != nil {
	return err
}
```

`vsnotify.Notifier` implements `veritystream.SupportNotifier`; pass it to `NewSupportNotifierWorker`. The worker leases outbox rows, maps each row to a `notify.Message`, retries with bounded backoff, and records `sent`/`failed` state. Dispatcher defaults: 3 attempts and 50 ms initial backoff; notifier worker defaults: 5 attempts (1–10 allowed), 1-minute lease, 5-second interval, batch 50.

## Signed outbound webhooks

The supported outbound webhook path is `veritynotify/webhook.Deliverer` registered as the `notify.ChannelWebhook` transport on the same dispatcher that `vsnotify.Notifier` uses; `SupportNotifierWorker` feeds it from the support outbox. VerityStream core does not expose a new outbound webhook HTTP endpoint.

```go
webhookCfg, err := webhook.ConfigFromEnv() // VERITYNOTIFY_WEBHOOK_SECRET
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
notifier, err := vsnotify.NewNotifier(dispatcher) // implements veritystream.SupportNotifier
if err != nil {
	return err
}
worker, err := veritystream.NewSupportNotifierWorker(veritystream.SupportNotifierWorkerConfig{
	Store: outboxStore, Notifier: notifier, Owner: "host-1", Metrics: metrics,
})
if err != nil {
	return err
}
// start worker.Run(ctx) explicitly; use worker.DeliverPending(ctx) for one pass.
```

`NewDeliverer` requires HTTPS endpoints; plain HTTP is accepted only for loopback hosts (`localhost` or a loopback IP). Endpoints must not include credentials, a query string, or a fragment. The client rejects redirects (`http.ErrUseLastResponse`), bounds response reads, and treats non-2xx responses as transport failures. Each POST is JSON with `Content-Type: application/json` and is signed with HMAC-SHA256 over `<unix timestamp>.<body>` using `VERITYNOTIFY_WEBHOOK_SECRET`; the signature is sent in `X-Veritynotify-Signature` (`sha256=...`) with the timestamp in `X-Veritynotify-Timestamp`. Defaults: 5-minute tolerance, 1 MiB max inbound body for the verifier, and a bounded in-memory replay guard (override with `Config.ReplayGuard` or disable only when a fronting proxy performs the same check). The secret must be at least 16 bytes.

## Environment

Secrets are read only from these variables by veritynotify constructors. No credential values belong in source, fixtures, or UI bundles.

| Variable | Used by | Notes |
|---|---|---|
| `VERITYNOTIFY_SMTP_HOST` | email/SMTP | Required for SMTP; no whitespace. |
| `VERITYNOTIFY_SMTP_PORT` | email/SMTP | Optional; default `587`, range 1–65535. |
| `VERITYNOTIFY_SMTP_USERNAME` | email/SMTP | Required for SMTP. |
| `VERITYNOTIFY_SMTP_PASSWORD` | email/SMTP | Required for SMTP. |
| `VERITYNOTIFY_SMTP_SECURITY` | email/SMTP | `starttls` or `tls`. |
| `VERITYNOTIFY_SMTP_TIMEOUT_SECONDS` | email/SMTP | Optional; 1–60, default 15. |
| `VERITYNOTIFY_ZEPTO_API_KEY` | email/Zepto | Required for Zepto. |
| `VERITYNOTIFY_ZEPTO_API_URL` | email/Zepto | Optional HTTPS URL; default ZeptoMail v1.1 endpoint. |
| `VERITYNOTIFY_FROM` | email | Preferred sender; valid email required. |
| `VERITYNOTIFY_SMTP_FROM` | email | Fallback sender for SMTP. |
| `VERITYNOTIFY_ZEPTO_FROM` | email | Fallback sender for Zepto. |
| `VERITYNOTIFY_WEBHOOK_SECRET` | webhook | Required; at least 16 bytes. |
| `VERITYNOTIFY_WEBHOOK_TOLERANCE_SECONDS` | webhook | Optional positive seconds; default 300. |
| `VERITYNOTIFY_WHATSAPP_BASE_URL` | whatsapp | Required HTTPS endpoint. |
| `VERITYNOTIFY_WHATSAPP_TOKEN` | whatsapp | Required BSP token. |
| `VERITYNOTIFY_WHATSAPP_WEBHOOK_SECRET` | whatsapp inbound | Required for `NewInboundVerifier`. |

`email.ConfigFromEnv()` accepts either a complete SMTP or complete Zepto configuration; use the transport-specific constructors when the host enables exactly one provider. VerityStream core reads no environment secrets.

## Inbound webhooks

Build a verifier once, wrap it in a `SupportChannelAdapter`, and register it under the same key used in the webhook path:

```go
verifierCfg, err := webhook.ConfigFromEnv()
if err != nil {
	return err
}
verifier, err := webhook.NewVerifier(verifierCfg)
if err != nil {
	return err
}
inbound, err := vsnotify.NewInboundAdapter(vsnotify.InboundAdapterConfig{
	Channel: notify.ChannelWebhook,
	Verifier: verifier,
})
if err != nil {
	return err
}
```

`Verify(r)` validates `X-Veritynotify-Signature` and `X-Veritynotify-Timestamp` before `Parse(body)` reads the JSON object. Parsed payload fields: `ticket_id`, `sender_id`, `body`, `idempotency_key` (all required), optional `tenant_id` and string `metadata`. Unknown fields are rejected; mismatched tenant IDs return `403`. Because the payload idempotency key is mandatory, hosts must configure a `SupportIdempotencyStore` or webhooks return `503 IDEMPOTENCY_UNAVAILABLE`. Exempt `POST /webhooks/*` from host IAM middleware; signature verification replaces a session for these routes.

## Error messages seen by API clients

VerityStream keeps stable machine-readable `error.code` values but returns human-readable, actionable `error.message` text (for example `Sign in to continue.`, `The requested ticket was not found.`, `The resource changed since you loaded it. Reload it and try again.`, `The request body must be a single valid JSON object with known fields.`, and `Something went wrong. Include the request ID when contacting support.`). Clients should branch on `code` and include `request_id` when reporting failures.

Adapters such as `vsnotify.Notifier` and `vsnotify.InboundAdapter` wrap internal errors with `veritystream.WithSupportPublicMessage(err, message)`. The wrapper preserves `errors.Is`/`errors.As` of the original cause but exposes only the supplied text through `SupportPublicMessage(err)`; any error implementing `SupportPublicError` is preferred by the HTTP layer, otherwise a per-code fallback message is used. Do not put secrets, SQL, stack traces, or tenant/row identifiers in the public message. Unconfigured optional services return `503` with the exported sentinels `ErrSupportMetricsUnavailable`, `ErrSupportOutboxUnavailable`, `ErrSupportSLAPoliciesUnavailable`, `ErrSupportIdempotencyUnavailable`, and `ErrSupportFileServerUnavailable` (mapped to codes such as `METRICS_UNAVAILABLE`, `OUTBOX_UNAVAILABLE`, `SLA_UNAVAILABLE`, `IDEMPOTENCY_UNAVAILABLE`, and `FILE_SERVER_UNAVAILABLE`).

For inbound webhooks, a bad signature returns `401 INVALID_SIGNATURE` with `The webhook signature is invalid or missing. Verify the channel secret and timestamp.`, and an invalid payload returns `422 VALIDATION_ERROR` with `The webhook payload is invalid or contains unsafe identifiers.`; neither response exposes verifier or parser internals.

## Migration checklist for a host

1. Add `github.com/Natykufsky/verity-notify` and the host-side bridge `verity-cloud/internal/supportnotify`; keep both core modules free of the other's SDKs.
2. Move provider credentials from host-specific variables into `VERITYNOTIFY_*` names above; load them at startup and fail fast on invalid config.
3. Register only the channels the host permits; register in-app transports through a host publisher that forwards to a VerityStream `Hub`.
4. Replace direct mail/webhook calls with outbox enqueues and `SupportNotifierWorker.Run(ctx)`; register `webhook.NewDeliverer` for signed outbound `notify.ChannelWebhook` delivery and keep secrets in `VERITYNOTIFY_WEBHOOK_SECRET`.
5. Register verified inbound adapters in `SupportHandlerConfig.ChannelAdapters` and update provider webhook URLs to `/api/v1/support/webhooks/{channel}`.
6. Keep `verity-docs` unchanged until its own migration is scheduled; VerityStream does not depend on it.

Verification in this working tree: `go vet ./... && go test ./...` passes in `/data/development/go/verity-notify`.
