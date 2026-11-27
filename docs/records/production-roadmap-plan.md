# VerityStream Production Roadmap & Execution Plan

## Status Ledger
- [x] **Phase 0: Plan & Discovery** — Baseline audit of `v0.2.0` + uncommitted working tree changes.
- [x] **Phase 1: Security Hardening, Endpoint Auth, & SDK Sync**
  - Updated `examples/chat_and_logs/main.go:66` and `README.md` for `fileServer.Handler(auth)`.
  - Updated TypeScript SDK (`client/src/index.ts`, `client/src/react.ts`) with Bearer `Authorization` header support, `deleteFile(fileId)`, `getDownloadUrl(fileId)`, `sendTyping(isTyping)`, and automatic `since_id` reconnect replay.
  - Verified with `TestFileServer_HandlerAuthIDORAndDelete` and `TestHub_WebSocketOriginAndAllowedMessageTypes` in `stream_test.go`.
- [x] **Phase 2: Non-Blocking History Hooks & Stale Chunk Garbage Collector**
  - Added asynchronous `historyQueue` worker (`WithHistoryBufferSize`) in `hub.go` so slow `OnMessage` hooks never stall room broadcasts.
  - Added `StaleUploadCleaner` interface (`storage.go`), `LocalStorage.CleanupStaleUploads` (`storage_local.go`), and `WithChunkCleanup(interval, maxAge)` background worker (`options.go`, `hub.go`).
  - Verified with `TestHub_AsyncHistoryHooksNonBlocking` and `TestLocalStorage_CleanupStaleUploads` in `stream_test.go`.
- [x] **Phase 3: Stream Replay Ring Buffer & `Last-Event-ID` Catch-Up**
  - Added per-room circular buffer (`WithRoomHistorySize(n)`, `Hub.RoomHistory(roomID, sinceID)`) in `hub.go`.
  - Added automatic reconnect replay via SSE `Last-Event-ID` header / `?since_id=` query parameter and `id: <msg.ID>` SSE frame emission.
  - Verified with `TestHub_RoomHistoryReplayAndLastEventID` in `stream_test.go`.
- [x] **Phase 4: Per-Client Rate Limiting & Connection Quotas**
  - Added zero-dependency token-bucket rate limiter (`WithClientRateLimit(msgsPerSec, burst)`) and capacity quotas (`WithMaxClientsPerRoom(n)`, `WithMaxRooms(n)`) in `hub.go` and `options.go`.
  - Verified with `TestHub_ClientRateLimitAndQuotas` in `stream_test.go`.
- [x] **Phase 5: Multi-Node Distributed `Broker` (PubSub Adapter)**
  - Added `Broker` interface, `BrokerEnvelope` with node-ID loop prevention, `MemoryBroker` reference implementation (`broker.go`), and `WithBroker(broker)` option.
  - Verified multi-node chat and AI token propagation across two independent `Hub` servers with `TestHub_DistributedBrokerMultiNode` in `stream_test.go`.
- [x] **Phase 6: Pluggable Object Storage (`S3Storage` / S3-Compatible Backend)**
  - Implemented zero-dependency AWS Signature V4 S3-compatible `StorageBackend` (`storage_s3.go`) supporting AWS S3, MinIO, and Cloudflare R2 (`SaveChunk`, `Assemble`, `SaveDirect`, `OpenStream`, `Delete`).
  - Verified with `TestS3Storage_ChunkAssembleDirectAndDelete` in `stream_test.go`.
- [x] **Phase 7: Decentralized IPFS Storage (`IPFSStorage` / Kubo RPC & MFS Backend)**
  - Implemented zero-dependency IPFS Kubo RPC & MFS `StorageBackend` (`storage_ipfs.go`) with MFS chunk staging, content pinning (`/api/v0/add`), streaming (`/api/v0/cat`), unpinning (`/api/v0/pin/rm`), and automatic `CustomMeta["ipfs_cid"]` + `CustomMeta["ipfs_gateway_url"]` enrichment.
  - Updated embedded console (`web/console.html`) with IPFS CID link badge, authenticated room query parameters, and file deletion button.
  - Verified with `TestIPFSStorage_ChunkAssembleDirectAndDelete` in `stream_test.go`.
