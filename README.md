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

