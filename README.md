# veritystream

A high-performance, modular Go library for **real-time chat**, **log & LLM token streaming (SSE / WebSockets)**, and **chunked file sharing** with zero runtime bloat.

Designed to be embedded into any Go backend service across the **Verity ecosystem** (`verity-cloud`, `go-apidocs`) or standalone microservices.

---

## Features

- ⚡ **Dual Real-Time Transports**:
  - **WebSockets**: Bi-directional messages, active typing indicators, presence tracking.
  - **Server-Sent Events (SSE)**: HTTP/2-friendly event streaming (`id:` + `event:` + `data:`) for process logs and AI tokens.
- 🤖 **AI Token & Process Output Streaming**: Dedicated `StreamToken` API tailored for LLM chat responses and command stdout/stderr pipelines.
- 🔄 **Stream Replay & Universal Database Persistence**:
  - Configurable per-room ring buffer (`WithRoomHistorySize`) automatically replays missed messages and tokens via SSE `Last-Event-ID` or WebSocket `?since_id=`.
  - Universal `MessageStore` & `MetadataStore` interfaces (`WithMessageStore`, `WithMetadataStore`, `hub.HistoryHandler(auth)`) with automatic LLM/log token stream consolidation (`WithStreamConsolidation`).
  - **`SQLStore`**: Built-in `database/sql` adapter supporting **PostgreSQL, CockroachDB, MySQL, MariaDB, TiDB, and SQLite** (`DialectPostgres`, `DialectMySQL`, `DialectSQLite`) with `EnsureSchema(ctx)` auto-DDL.
  - **`KVStore` & `FuncMessageStore`**: Built-in adapters for any NoSQL / Key-Value / Document store (**Redis, MongoDB, DynamoDB, BadgerDB, BoltDB, Firestore**).
- 🌐 **Horizontal Multi-Node Scaling (`Broker`)**: Pluggable PubSub `Broker` interface (`WithBroker`, `MemoryBroker` included; extensible to Redis/NATS) with automatic node-ID loop deduplication.
- 📦 **Chunked File Streaming & 3 Pluggable Storage Backends**:
  - Resumable chunk upload handler (`/chunk` + `/complete`), single-pass upload (`/upload`), HTTP Range streaming (`/download`), and authenticated deletion (`/delete`) with SHA-256 verification.
  - **`LocalStorage`**: Atomic filesystem persistence with stale-chunk garbage collection (`CleanupStaleUploads`, `WithChunkCleanup`).
  - **`S3Storage`**: Zero-dependency AWS Signature V4 object storage backend compatible with AWS S3, MinIO, and Cloudflare R2.
  - **`IPFSStorage`**: Zero-dependency IPFS / Kubo RPC & MFS storage backend that pins files, stages chunks in MFS, and enriches `FileMetadata.CustomMeta` with `ipfs_cid` and `ipfs_gateway_url`.
- 🛡️ **Production Security & Rate Limiting**:
  - End-to-end `AuthorizerFunc` enforcement across WebSocket, SSE, and all file endpoints with cross-room IDOR protection.
  - Strict path traversal prevention (`validateID`), XSS-safe download headers (`Content-Security-Policy: sandbox`, `X-Content-Type-Options: nosniff`), and `http.MaxBytesReader` upload limits (`WithMaxChunkSize`, `WithMaxUploadSize`).
  - WebSocket origin validation (`sameOriginCheck` by default, `WithAllowedOrigins`), inbound message type allowlisting (`WithAllowedClientMessageTypes`), per-client token-bucket rate limiting (`WithClientRateLimit`), and room/connection quotas (`WithMaxClientsPerRoom`, `WithMaxRooms`).
  - Non-blocking asynchronous `OnMessage` persistence hooks (`WithHistoryBufferSize`).
- 🎨 **Embedded Web Console & TypeScript/React SDK**:
  - Built-in adaptive dark/light web console (`veritystream.ConsoleHandler()`) embedded via `//go:embed`.
  - Official `@veritystream/client` TypeScript SDK and `useVerityStream` React hook in [`./client`](./client).

---

## Installation

```bash
go get github.com/Natykufsky/veritystream@v0.4.0
```

---

## Quick Start

### 1. Initialize Hub and Mount Routes

```go
package main

import (
	"context"
	"net/http"
	"time"

	"github.com/Natykufsky/veritystream"
)

func main() {
	ctx := context.Background()

	// 1. Initialize storage (LocalStorage, S3Storage, or IPFSStorage)
	storage, err := veritystream.NewLocalStorage("./data/streams")
	if err != nil {
		panic(err)
	}

	// 2. Initialize Hub with production tuning
	hub := veritystream.NewHub(
		storage,
		veritystream.WithHeartbeat(30*time.Second),
		veritystream.WithClientSendBufferSize(512),
		veritystream.WithRoomHistorySize(100),                // Replay last 100 events on reconnect
		veritystream.WithClientRateLimit(20, 40),             // 20 msgs/sec per client, burst 40
		veritystream.WithChunkCleanup(15*time.Minute, time.Hour), // Auto-GC abandoned chunk uploads
	)
	go hub.Run(ctx)

	fileServer := veritystream.NewFileServer(hub)

	// 3. Mount directly to your router (chi, gin, standard mux, etc.)
	mux := http.NewServeMux()
	mux.Handle("/ws", hub.WebSocketHandler(nil))
	mux.Handle("/sse", hub.SSEHandler(nil))
	mux.Handle("/api/files/", http.StripPrefix("/api/files", fileServer.Handler(nil)))

	// Mount the embedded web console UI
	mux.Handle("/console", veritystream.ConsoleHandler())

	http.ListenAndServe(":8080", mux)
}
```

---

### 2. Storage Backends: Local, S3 / MinIO / R2, and IPFS

```go
// Option A: Local Filesystem
localStore, err := veritystream.NewLocalStorage("./data/streams")

// Option B: S3 / MinIO / Cloudflare R2 (Zero external SDK dependencies, AWS SigV4)
s3Store, err := veritystream.NewS3Storage(veritystream.S3Config{
	Endpoint:        "https://s3.us-east-1.amazonaws.com",
	Region:          "us-east-1",
	Bucket:          "my-verity-bucket",
	AccessKeyID:     os.Getenv("AWS_ACCESS_KEY_ID"),
	SecretAccessKey: os.Getenv("AWS_SECRET_ACCESS_KEY"),
	KeyPrefix:       "veritystream",
})

// Option C: IPFS / Kubo RPC (Content-addressed CIDs + MFS chunk staging)
ipfsStore, err := veritystream.NewIPFSStorage(veritystream.IPFSConfig{
	RPCEndpoint: "http://127.0.0.1:5001",
	GatewayURL:  "https://ipfs.io",
	BearerToken: os.Getenv("IPFS_RPC_TOKEN"), // optional for Pinata/Infura/QuickNode/cluster
})
```

When using `IPFSStorage`, every completed file upload automatically populates:
- `meta.CustomMeta["ipfs_cid"]` (e.g. `bafybeig...`)
- `meta.CustomMeta["ipfs_gateway_url"]` (e.g. `https://ipfs.io/ipfs/bafybeig...`)

---

### 3. Stream AI Tokens or Process Logs

```go
hub.StreamToken("deployer:job-42", "stream-01", "daemon", 0, "Pulling container image...\n", false)
hub.StreamToken("deployer:job-42", "stream-01", "daemon", 1, "Compiling Go binary...\n", false)
hub.StreamToken("deployer:job-42", "stream-01", "daemon", 2, "Deploy finished successfully.", true)
```

---

### 4. Custom Authentication & Room Authorization

Pass a custom `AuthorizerFunc` to inspect JWT tokens, sessions, or headers across WebSocket, SSE, and File endpoints:

```go
auth := func(r *http.Request, targetRoom string) (veritystream.Identity, bool, error) {
	token := r.Header.Get("Authorization")
	if token == "" {
		return veritystream.Identity{}, false, nil
	}

	return veritystream.Identity{
		ClientID:   "user_123",
		SenderName: "Alice",
		RoomID:     targetRoom,
	}, true, nil
}

mux.Handle("/ws", hub.WebSocketHandler(auth))
mux.Handle("/sse", hub.SSEHandler(auth))
mux.Handle("/api/files/", http.StripPrefix("/api/files", fileServer.Handler(auth)))
```

---

### 5. Multi-Node Clustering (`Broker`)

Scale horizontally across multiple Go instances by passing any implementation of `veritystream.Broker`:

```go
broker := veritystream.NewMemoryBroker() // or Redis/NATS Broker implementation
hub := veritystream.NewHub(storage, veritystream.WithBroker(broker))
```

---

### 6. Universal Database Persistence (SQL & NoSQL)

Persist chat messages, consolidated LLM token streams, and uploaded file metadata into **any SQL or NoSQL database**:

```go
// Option A: Any SQL Database (PostgreSQL, CockroachDB, MySQL/MariaDB, SQLite) via standard *sql.DB
sqlStore, err := veritystream.NewSQLStore(veritystream.SQLStoreConfig{
	DB:      db,                           // your *sql.DB connection pool
	Dialect: veritystream.DialectPostgres, // DialectPostgres ($1), DialectMySQL (?), or DialectSQLite (?)
})
_ = sqlStore.EnsureSchema(ctx)

// Option B: Any Key-Value / Document / NoSQL DB (Redis, BadgerDB, BoltDB, DynamoDB)
kvStore := veritystream.NewKVStore(myKVBackend, "veritystream")

// Option C: Custom ORM / MongoDB / Firestore callbacks
customStore := veritystream.FuncMessageStore{
	SaveFunc: func(ctx context.Context, msg veritystream.Message) error {
		return mongoColl.InsertOne(ctx, msg)
	},
	ListFunc: func(ctx context.Context, q veritystream.HistoryQuery) ([]veritystream.Message, error) {
		return queryMongoHistory(ctx, q)
	},
}

hub := veritystream.NewHub(
	storage,
	veritystream.WithMessageStore(sqlStore), // also auto-registers MetadataStore!
)

// Mount authenticated GET/DELETE /history endpoint
mux.Handle("/history", hub.HistoryHandler(auth))
```

---

### 7. Support, Ticketing & Notifications (Production)

VerityStream is not a standalone ticketing product. The host owns authentication, authorization, HTTP mounting, UI delivery, and notification credentials. The library supplies the ticket domain, a mountable REST handler, real-time ticket rooms, opt-in SLA/outbox workers, and an opt-in TypeScript SDK/UI.

- REST contract: [`docs/api/support-openapi.yaml`](docs/api/support-openapi.yaml)
- Notification transport extraction and env vars: [`docs/veritynotify-migration.md`](docs/veritynotify-migration.md)
- IAM mapping and UI/CSP notes: [`docs/support-host-integration.md`](docs/support-host-integration.md)

#### Mount the REST API (`net/http`)

The example below wires SQL persistence, opt-in full-text ticket search, IAM-derived identity, notifications, SLA, audit, idempotency, rate limiting, attachments, and verified inbound webhooks. `db`, `hub`, and `hostIAMMiddleware` are host-owned. VerityStream core has no IAM or `veritynotify` dependency; IAM mapping lives in `adapters/verityiam`, and the notification bridge lives in the host at `verity-cloud/internal/supportnotify` (shown as `vsnotify` below). Neither core module pulls the other in; only the host imports both.

```go
package main

import (
	"context"
	"database/sql"
	"log"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"
	iam "github.com/Natykufsky/verity-iam"
	notify "github.com/Natykufsky/verity-notify"
	vsnotify "github.com/Natykufsky/verity-cloud/internal/supportnotify"
	"github.com/Natykufsky/verity-notify/email"
	"github.com/Natykufsky/verity-notify/webhook"
	"github.com/Natykufsky/veritystream"
	iamadapter "github.com/Natykufsky/veritystream/adapters/verityiam"
)

const supportBasePath = "/api/v1/support"

func mountSupport(ctx context.Context, db *sql.DB, hub *veritystream.Hub) (http.Handler, error) {
	sqlTickets, err := veritystream.NewSQLSupportTicketStore(veritystream.SQLSupportTicketStoreConfig{
		DB: db, Dialect: veritystream.DialectPostgres,
	})
	if err != nil {
		return nil, err
	}
	if err := sqlTickets.EnsureSchema(ctx); err != nil {
		return nil, err
	}

	// One SQLSupportStore backs audit, SLA policy, and notification outbox tables.
	supportData, err := veritystream.NewSQLSupportStore(veritystream.SQLSupportStoreConfig{
		DB: db, Dialect: veritystream.DialectPostgres,
	})
	if err != nil {
		return nil, err
	}
	if err := supportData.EnsureSchema(ctx); err != nil {
		return nil, err
	}

	metrics := &veritystream.SupportMetrics{}
	service, err := veritystream.NewSupportService(sqlTickets, hub, nil,
		veritystream.WithSupportClock(veritystream.SupportSystemClock{}),
		veritystream.WithSupportAuditSink(sqlAuditSink{store: supportData}),
		veritystream.WithSupportSLAPolicies(supportData),
		veritystream.WithSupportOutbox(supportData),
		veritystream.WithSupportMetrics(metrics),
		veritystream.WithSupportSearchBackend(sqlTickets), // opt-in full-text search for q
	)
	if err != nil {
		return nil, err
	}

	// Outbound delivery: veritynotify owns transports and credentials.
	emailCfg, err := email.SMTPConfigFromEnv() // or email.ZeptoConfigFromEnv() + NewZeptoTransport(cfg, nil)
	if err != nil {
		return nil, err
	}
	emailTransport, err := email.NewSMTPTransport(emailCfg)
	if err != nil {
		return nil, err
	}
	dispatcher, err := notify.NewDispatcher(notify.DispatcherConfig{})
	if err != nil {
		return nil, err
	}
	if err := dispatcher.Register(notify.ChannelEmail, emailTransport); err != nil {
		return nil, err
	}
	notifier, err := vsnotify.NewNotifier(dispatcher)
	if err != nil {
		return nil, err
	}
	notifierWorker, err := veritystream.NewSupportNotifierWorker(veritystream.SupportNotifierWorkerConfig{
		Store: supportData, Notifier: notifier, Owner: "host-1", Metrics: metrics,
	})
	if err != nil {
		return nil, err
	}
	slaWorker, err := veritystream.NewSupportSLAWorker(veritystream.SupportSLAWorkerConfig{
		Service: service, Interval: time.Minute,
	})
	if err != nil {
		return nil, err
	}
	start := func(name string, run func(context.Context) error) {
		go func() {
			if err := run(ctx); err != nil {
				log.Printf("support %s worker: %v", name, err)
			}
		}()
	}
	start("notifier", notifierWorker.Run)
	start("sla", slaWorker.Run)

	// Inbound webhook: verify signature before parsing; no IAM session required.
	verifierCfg, err := webhook.ConfigFromEnv() // VERITYNOTIFY_WEBHOOK_SECRET
	if err != nil {
		return nil, err
	}
	verifier, err := webhook.NewVerifier(verifierCfg)
	if err != nil {
		return nil, err
	}
	inbound, err := vsnotify.NewInboundAdapter(vsnotify.InboundAdapterConfig{
		Channel: notify.ChannelWebhook, Verifier: verifier,
	})
	if err != nil {
		return nil, err
	}

	handler, err := veritystream.SupportHandler(veritystream.SupportHandlerConfig{
		Service:             service,
		IdentityResolver:    iamadapter.IdentityResolver(sessionLookup),
		BasePath:            supportBasePath,
		MaxRequestBodyBytes: 1 << 20,
		RateLimiter:         veritystream.NewMemorySupportRateLimiter(300, time.Minute),
		IdempotencyStore:    veritystream.NewMemorySupportIdempotencyStore(10 * time.Minute),
		FileServer:          veritystream.NewFileServer(hub),
		ChannelAdapters: map[string]veritystream.SupportChannelAdapter{
			"webhook": inbound,
		},
	})
	if err != nil {
		return nil, err
	}
	return handler, nil
}

// SupportHandler skips identity resolution for /webhooks/*, so host IAM must
// skip those requests too (signature verification is performed by the adapter).
func mountSupportRoutes(mux *http.ServeMux, support http.Handler, iamMiddleware func(http.Handler) http.Handler) {
	guarded := iamMiddleware(support)
	mux.Handle(supportBasePath+"/", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, supportBasePath+"/webhooks/") {
			support.ServeHTTP(w, r)
			return
		}
		guarded.ServeHTTP(w, r)
	}))
}

type sqlAuditSink struct{ store *veritystream.SQLSupportStore }

func (s sqlAuditSink) RecordSupportAudit(ctx context.Context, event veritystream.SupportAuditEvent) error {
	_, err := s.store.AppendSupportAuditEvent(ctx, event)
	return err
}

func sessionLookup(ctx context.Context) (iamadapter.Session, bool) {
	session, ok := iam.SessionFromContext(ctx) // installed by host IAM middleware
	if !ok {
		return iamadapter.Session{}, false
	}
	tenantID := ""
	if session.TenantID != uuid.Nil {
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
```

Mount with `mountSupportRoutes(mux, support, hostIAMMiddleware)`; leave `BasePath` empty if the framework already strips the prefix. Host IAM must cover all support routes except `POST /webhooks/{channel}`; `SupportHandler` skips identity resolution for webhook paths, but it cannot bypass IAM middleware installed ahead of the mount. With chi/Gin/Fiber, mount the same `http.Handler` as a catch-all under `/api/v1/support` (for example `r.Handle("/api/v1/support/*", h)`, `r.Any("/api/v1/support/*path", gin.WrapH(h))`, or `app.All("/api/v1/support/*", adaptor.HTTPHandler(h))`), applying the same webhook exemption. Do not register on `http.DefaultServeMux` implicitly.

#### Workers and operational notes

- `SupportSLAWorker.Run(ctx)` sweeps immediately then every `Interval`; `Sweep(ctx)` is the single-pass variant. Escalation levels are `1` (first response breach) and `2` (resolution breach/outstanding). Level/version guards and outbox idempotency keys prevent duplicate escalations or notifications.
- `SupportNotifierWorker.Run(ctx)` leases outbox rows, dispatches via `veritynotify`, requeues with exponential backoff (max 1h), and marks rows `sent`/`failed`; `DeliverPending(ctx)` is the single-pass variant. `MaxAttempts` defaults to 5 (max 10).
- `GET /metrics` is admin-only and returns a `SupportMetricsSnapshot` (`tickets_created`, `tickets_updated`, `tickets_closed`, `replies_published`, `sla_breaches`, `escalations`, `notifications_sent`, `notifications_failed`, `searches`, `search_latency_ns`). It returns `503` when metrics were not enabled via `WithSupportMetrics` on the service used by the handler.
- `GET /notifications/outbox` is admin-only and reads the configured `SupportOutboxStore`; it returns `503` without `WithSupportOutbox`. `GET /sla/policies` is agent/admin and `POST /sla/policies` is admin-only; both return `503` without `WithSupportSLAPolicies`.
- `POST /webhooks/{channel}` uses the configured `SupportChannelAdapter` for HMAC/signature verification and parses the idempotency key from the JSON payload (`ticket_id`, `sender_id`, `body`, `idempotency_key`, optional `tenant_id`/`metadata`). Invalid signatures return `401`, unknown channels `404`, cross-tenant payloads `403`, invalid payloads `422`, rate-limited requests `429`. If a key is present but no `IdempotencyStore` is configured, the handler returns `503`.
- Ticket mutations accept an optional `If-Match` header containing `SupportTicket.version` (numeric or quoted ETag). A stale version returns `409 CONFLICT`; a malformed header returns `400`. Optional `Idempotency-Key` is scoped per identity and route and replays the cached 2xx response.
- All JSON API responses use `{data, error, request_id}` and set `X-Request-ID`. Exception: attachment upload delegates to `FileServer`, so it returns raw `FileMetadata` with `X-Request-ID` rather than the support envelope.
- `error.code` values are stable machine codes for clients to branch on; `error.message` is a human-readable, actionable sentence (for example `Sign in to continue.`, `The requested ticket was not found.`, or `The resource changed since you loaded it. Reload it and try again.`). Adapters can attach their own client-safe text with `WithSupportPublicMessage(err, message)` and read it with `SupportPublicMessage(err)`; internal causes are never serialized. Unconfigured optional services return `503` with `ErrSupportMetricsUnavailable`, `ErrSupportOutboxUnavailable`, `ErrSupportSLAPoliciesUnavailable`, `ErrSupportIdempotencyUnavailable`, or `ErrSupportFileServerUnavailable`.
- Signed outbound webhooks are delivered by `veritynotify/webhook.Deliverer`, registered on the dispatcher used by `verity-cloud/internal/supportnotify.Notifier` and driven by `SupportNotifierWorker`; no separate outbound webhook endpoint is added to VerityStream core. See [`docs/veritynotify-migration.md`](docs/veritynotify-migration.md).
- `503` also covers replies without a configured `Hub` and attachments without a configured `FileServer`. `404` on `/events` means the ticket was not found; with `WithSupportAuditSink` the memory fallback is disabled and `/events` returns an empty array, so hosts should read audit rows from their sink instead.

#### Domain and SDK essentials

`SupportService` persists first, then publishes `ticket_event` messages to the derived room (`ticket:<id>`). `TenantID`, `RequesterID`, `RoomID`, and `CreatedAt` are immutable; `version` increments on every update. Status transitions are `open ↔ pending`, `open/pending → resolved/closed`, `resolved → closed/open`, `closed → open`. `DefaultSupportPolicy` applies tenant isolation (admins cross tenants, agents match tenant, customers own tickets), and internal notes are server-gated to agents/admins and filtered from customer message reads. Wire `SupportTicketAuthorizer(hostAuth, tickets, nil, SupportActionRead)` on `/ws` and `/sse` for ticket rooms; client payloads are validated by `WithClientPayloadValidator(veritystream.DefaultClientPayloadValidator)`.

`SupportTicketQuery` supports `q`, tenant/status/priority/assignee/requester filters, `after` (RFC3339Nano), `limit` (0–500, default 50) and `offset` (requires limit). By default `q` is a case-insensitive substring of ID/subject/requester. With `WithSupportSearchBackend(backend)`, `SupportService.List` routes non-empty `q` through the configured `SupportSearchBackend` instead: `SQLSupportTicketStore` uses a parameterized Postgres `websearch_to_tsquery('simple', $n)` over a GIN expression index (MySQL/SQLite keep bounded substring matching), and `MemorySupportTicketStore` uses the same matching as `ListTickets` for tests and small datasets. The service still applies tenant/requester scoping and re-authorizes every returned ticket; without the option, listing behaviour is unchanged. The TypeScript SDK exposes namespaced `createSupportTicket`, `listSupportTickets`, `searchSupportTickets`, `getSupportTicket`, `updateSupportTicket`, `setSupportTicketStatus`, `assignSupportTicket`, `sendSupportReply`, `getSupportMessages`, `getSupportEvents`, `getSupportMetrics`, and attachment methods; mutations accept `ifMatch`. React components are opt-in via `@veritystream/client/support` with `--vs-*` tokens and host `slots`; there is no embedded fixed app. Hosts that want Go-hosted assets can opt into `SupportUIHandler(SupportUIConfig{Assets: ..., BasePath: ..., Entry: ..., Props: ...})`, which serves a minimal HTML shell and the host-built bundle from any `fs.FS` with strict path/extension validation, cache headers, and a restrictive CSP with per-response nonces. It mounts no routes and performs no authentication; apply host IAM middleware to the mount.

Use `veritystream.SupportChatRoom("acme")` (`chat:acme`) for non-ticket chat. Closing a ticket sets `ClosedAt`, reopening clears it. Legacy names (`Ticket`, `TicketStatus`, `TicketStore`, `NewSQLTicketStore`, `TicketAuthorizer`, `PublishTicketEvent`) remain as deprecated aliases and will be removed in the next major version.

---

### 8. Meetings & Screen Sharing (Production)

VerityStream provides the meeting **control plane**: tenant-scoped rooms, a single presenter with viewer fan-out, WebRTC signalling, moderation, recording metadata, and auditable events. It does **not** terminate or transcode media. The browser uses standard WebRTC; hosts supply STUN/TURN and a `StorageBackend` if recordings are enabled. For large audiences, connect an SFU adapter at the host layer rather than opening one peer connection per viewer indefinitely.

- REST contract: [`docs/api/meeting-openapi.yaml`](docs/api/meeting-openapi.yaml)
- Store: `MeetingStore` with `MemoryMeetingStore` for offline/tests; hosts can supply a SQL implementation using `veritystream_meeting_*` tables.
- Policy: `MeetingPolicy` / `DefaultMeetingPolicy` reuse `Identity.Metadata["tenant_id"]` and `["role"]`; admin/agent roles and the room host may moderate, record, and manage.

```go
store := veritystream.NewMemoryMeetingStore()
metrics := &veritystream.MeetingMetrics{}
service, err := veritystream.NewMeetingService(store, nil,
    veritystream.WithMeetingHub(hub), // chat + control events on the same room
    veritystream.WithMeetingMetrics(metrics),
)
if err != nil { return err }

rest, err := veritystream.MeetingHandler(veritystream.MeetingHandlerConfig{
    Service:          service,
    IdentityResolver: iamadapter.IdentityResolver(lookupSession),
    BasePath:         "/api/v1/meetings",
})
if err != nil { return err }

signal, err := veritystream.MeetingSignalHandler(veritystream.MeetingSignalConfig{
    Service:          service,
    IdentityResolver: iamadapter.IdentityResolver(lookupSession),
})
if err != nil { return err }

mux.Handle("/api/v1/meetings/", rest)
mux.Handle("/api/v1/meetings/signal", signal)
```

The signalling WebSocket accepts `?room=<id>&name=<display>&presenter=true`; identity comes from the injected resolver, never query parameters. Clients exchange `offer`, `answer`, and `ice` frames targeted by participant ID; core validates frame shape, size, rate, room membership, tenant scope, and single-presenter fan-out before relaying, so viewer-to-viewer media paths are rejected. Only the current presenter may publish `present_start`/`present_stop`. `mute`, `kick`, and `raise_hand` are policy-checked and broadcast as `meeting_event` messages on the Hub, so the same room carries chat and moderation history.

Recordings are metadata plus uploaded segment references: `POST /rooms/{id}/recordings` starts one, clients upload media through the existing `FileServer` / `StorageBackend`, `POST .../segments` registers each file, and `GET .../segments` returns playback metadata. Core never invents a media format or stores credentials. All REST responses use `{data, error, request_id}` with stable `error.code` values and human-readable messages; `GET /metrics` is admin-only.

The TypeScript SDK exposes the same operations through `MeetingClient` (also delegated from `VerityStreamClient`) and `MeetingSignalClient` for validated offer/answer/ICE, presentation, moderation, and recording frames. WebSockets use the same token from the configured provider via the `token` query parameter; terminate TLS and avoid logging stream URLs.
