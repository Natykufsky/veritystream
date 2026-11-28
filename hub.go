package veritystream

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/websocket"
)

var (
	// ErrHubClosed is returned or indicated when the hub has been shut down.
	ErrHubClosed = errors.New("veritystream: hub is closed")
	// ErrQuotaExceeded is returned when a room or hub capacity limit is reached.
	ErrQuotaExceeded = errors.New("veritystream: connection quota exceeded")
)

type tokenBucket struct {
	mu         sync.Mutex
	rate       float64
	burst      float64
	tokens     float64
	lastRefill time.Time
}

func newTokenBucket(rate float64, burst int) *tokenBucket {
	if rate <= 0 {
		return nil
	}
	if burst <= 0 {
		burst = 1
	}
	return &tokenBucket{
		rate:       rate,
		burst:      float64(burst),
		tokens:     float64(burst),
		lastRefill: time.Now(),
	}
}

func (tb *tokenBucket) allow() bool {
	if tb == nil {
		return true
	}
	tb.mu.Lock()
	defer tb.mu.Unlock()

	now := time.Now()
	elapsed := now.Sub(tb.lastRefill).Seconds()
	tb.lastRefill = now
	tb.tokens += elapsed * tb.rate
	if tb.tokens > tb.burst {
		tb.tokens = tb.burst
	}
	if tb.tokens < 1.0 {
		return false
	}
	tb.tokens -= 1.0
	return true
}

// Client represents a connected user/agent session in a room.
type Client struct {
	ID         string
	RoomID     string
	SenderName string
	hub        *Hub
	ws         *websocket.Conn
	isSSE      bool
	send       chan Message
	closed     chan struct{}
	closeOnce  sync.Once
	isClosed   atomic.Bool
	limiter    *tokenBucket
}

// IsClosed returns whether the client has been closed.
func (c *Client) IsClosed() bool {
	return c.isClosed.Load()
}

type roomRingBuffer struct {
	items []Message
	head  int
	count int
	cap   int
}

func newRoomRingBuffer(capacity int) *roomRingBuffer {
	return &roomRingBuffer{
		items: make([]Message, capacity),
		cap:   capacity,
	}
}

func (rb *roomRingBuffer) append(msg Message) {
	if rb == nil || rb.cap <= 0 {
		return
	}
	idx := (rb.head + rb.count) % rb.cap
	if rb.count < rb.cap {
		rb.items[idx] = msg
		rb.count++
	} else {
		rb.items[rb.head] = msg
		rb.head = (rb.head + 1) % rb.cap
	}
}

func (rb *roomRingBuffer) sliceSince(sinceID string) []Message {
	if rb == nil || rb.count == 0 {
		return nil
	}
	all := make([]Message, rb.count)
	for i := 0; i < rb.count; i++ {
		all[i] = rb.items[(rb.head+i)%rb.cap]
	}
	if sinceID == "" {
		return all
	}
	for i, m := range all {
		if m.ID == sinceID {
			if i+1 < len(all) {
				return all[i+1:]
			}
			return nil
		}
	}
	return all
}

// Hub manages active rooms, participant connections, and message dispatch.
type Hub struct {
	mu           sync.RWMutex
	nodeID       string
	rooms        map[string]map[*Client]bool
	roomHistory  map[string]*roomRingBuffer
	broadcast    chan Message
	register     chan *Client
	unregister   chan *Client
	historyQueue chan Message
	storage      StorageBackend
	historyHooks []func(msg Message)
	config       HubConfig
	upgrader     websocket.Upgrader

	closed   chan struct{}
	shutdown atomic.Bool
	wg       sync.WaitGroup

	messagesPublishedTotal atomic.Uint64
	messagesDroppedTotal   atomic.Uint64
	rateLimitedTotal       atomic.Uint64
}

// NewHub creates a new streaming Hub with optional configurations.
func NewHub(storage StorageBackend, opts ...HubOption) *Hub {
	cfg := DefaultHubConfig()
	for _, opt := range opts {
		opt(&cfg)
	}

	if storage == nil {
		ls, _ := NewLocalStorage("./data/veritystream")
		storage = ls
	}

	histBuf := cfg.HistoryBufferSize
	if histBuf <= 0 {
		histBuf = 1024
	}

	h := &Hub{
		nodeID:       uuid.NewString(),
		rooms:        make(map[string]map[*Client]bool),
		roomHistory:  make(map[string]*roomRingBuffer),
		broadcast:    make(chan Message, cfg.BroadcastBufferSize),
		register:     make(chan *Client, 256),
		unregister:   make(chan *Client, 256),
		historyQueue: make(chan Message, histBuf),
		storage:      storage,
		config:       cfg,
		closed:       make(chan struct{}),
	}

	h.upgrader = websocket.Upgrader{
		ReadBufferSize:  4096,
		WriteBufferSize: 4096,
		CheckOrigin:     cfg.CheckOrigin,
	}

	return h
}

// Config returns the active HubConfig.
func (h *Hub) Config() HubConfig {
	return h.config
}

// Storage returns the configured storage backend.
func (h *Hub) Storage() StorageBackend {
	return h.storage
}

// OnMessage appends a hook callback whenever any message is broadcasted (useful for DB persistence).
func (h *Hub) OnMessage(fn func(msg Message)) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.historyHooks = append(h.historyHooks, fn)
}

func (h *Hub) persistToMessageStore(msg Message, streamAccum map[string]string) {
	store := h.config.MessageStore
	if store == nil {
		return
	}
	if msg.Type == MsgPresence || msg.Type == MsgTyping {
		return
	}
	if h.config.ConsolidateStreams && (msg.Type == MsgStreamToken || msg.Type == MsgStreamEnd) {
		var tp StreamTokenPayload
		if err := json.Unmarshal(msg.Payload, &tp); err == nil && tp.StreamID != "" {
			key := msg.RoomID + "\x00" + tp.StreamID
			acc := streamAccum[key] + tp.Chunk
			if msg.Type == MsgStreamToken && !tp.Done {
				streamAccum[key] = acc
				return
			}
			delete(streamAccum, key)
			tp.Chunk = acc
			tp.Done = true
			if merged, err := json.Marshal(tp); err == nil {
				msg.Payload = merged
			}
			msg.Type = MsgStreamEnd
		}
	}
	_ = store.SaveMessage(context.Background(), msg)
}

func (h *Hub) dispatchHistoryHooks(msg Message, streamAccum map[string]string) {
	h.persistToMessageStore(msg, streamAccum)

	h.mu.RLock()
	hooks := append([]func(msg Message){}, h.historyHooks...)
	h.mu.RUnlock()
	for _, hook := range hooks {
		hook(msg)
	}
}

func (h *Hub) runHistoryWorker() {
	defer h.wg.Done()
	streamAccum := make(map[string]string)
	for {
		select {
		case msg := <-h.historyQueue:
			h.dispatchHistoryHooks(msg, streamAccum)
		case <-h.closed:
			for {
				select {
				case msg := <-h.historyQueue:
					h.dispatchHistoryHooks(msg, streamAccum)
				default:
					return
				}
			}
		}
	}
}

func (h *Hub) runChunkCleaner(ctx context.Context) {
	defer h.wg.Done()
	cleaner, ok := h.storage.(StaleUploadCleaner)
	if !ok || h.config.ChunkCleanupInterval <= 0 {
		return
	}
	ticker := time.NewTicker(h.config.ChunkCleanupInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-h.closed:
			return
		case <-ticker.C:
			_, _ = cleaner.CleanupStaleUploads(ctx, h.config.ChunkMaxAge)
		}
	}
}

func (h *Hub) runBrokerSubscriber(ctx context.Context) {
	defer h.wg.Done()
	if h.config.Broker == nil {
		return
	}
	subCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		select {
		case <-h.closed:
			cancel()
		case <-subCtx.Done():
		}
	}()
	_ = h.config.Broker.Subscribe(subCtx, func(env BrokerEnvelope) {
		if env.NodeID == h.nodeID {
			return
		}
		h.publishLocal(env.Message)
	})
}

// Run executes the core event routing loop until ctx is cancelled or Shutdown is called.
func (h *Hub) Run(ctx context.Context) {
	h.wg.Add(1)
	go h.runHistoryWorker()

	if h.config.ChunkCleanupInterval > 0 {
		h.wg.Add(1)
		go h.runChunkCleaner(ctx)
	}

	if h.config.Broker != nil {
		h.wg.Add(1)
		go h.runBrokerSubscriber(ctx)
	}

	for {
		select {
		case <-ctx.Done():
			_ = h.Shutdown(context.Background())
			return
		case <-h.closed:
			return
		case client, ok := <-h.register:
			if !ok {
				return
			}
			h.mu.Lock()
			clients := h.rooms[client.RoomID]
			if clients == nil {
				clients = make(map[*Client]bool)
				h.rooms[client.RoomID] = clients
			}
			clients[client] = true
			h.mu.Unlock()

			// Broadcast presence join
			_ = h.BroadcastPresence(client.RoomID, client.ID, "online")

		case client, ok := <-h.unregister:
			if !ok {
				return
			}
			h.mu.Lock()
			if clients, exists := h.rooms[client.RoomID]; exists {
				if _, ok := clients[client]; ok {
					delete(clients, client)
					client.Close()
					if len(clients) == 0 {
						delete(h.rooms, client.RoomID)
					}
				}
			}
			h.mu.Unlock()

			// Broadcast presence leave
			_ = h.BroadcastPresence(client.RoomID, client.ID, "offline")

		case msg, ok := <-h.broadcast:
			if !ok {
				return
			}
			if h.config.RoomHistorySize > 0 && msg.Type != MsgPresence && msg.Type != MsgTyping {
				h.mu.Lock()
				rb := h.roomHistory[msg.RoomID]
				if rb == nil {
					rb = newRoomRingBuffer(h.config.RoomHistorySize)
					h.roomHistory[msg.RoomID] = rb
				}
				rb.append(msg)
				h.mu.Unlock()
			}
			h.mu.RLock()
			clients := h.rooms[msg.RoomID]
			for client := range clients {
				if client.IsClosed() {
					continue
				}
				select {
				case client.send <- msg:
				default:
					// Backpressure: client send buffer is full
					h.messagesDroppedTotal.Add(1)
					if h.config.OnDrop != nil {
						h.config.OnDrop(client, msg)
					}
				}
			}
			hasHooks := len(h.historyHooks) > 0 || h.config.MessageStore != nil
			h.mu.RUnlock()

			if hasHooks {
				select {
				case h.historyQueue <- msg:
				default:
				}
			}
		}
	}
}

// Shutdown gracefully terminates the hub, unregistering and closing all connections.
func (h *Hub) Shutdown(ctx context.Context) error {
	if !h.shutdown.CompareAndSwap(false, true) {
		return nil // already shut down
	}

	close(h.closed)

	// Collect and close all connected clients
	h.mu.Lock()
	var allClients []*Client
	for _, clients := range h.rooms {
		for client := range clients {
			allClients = append(allClients, client)
		}
	}
	h.rooms = make(map[string]map[*Client]bool)
	h.mu.Unlock()

	for _, client := range allClients {
		client.Close()
	}

	return nil
}

func (h *Hub) publishLocal(msg Message) {
	if h.shutdown.Load() {
		return
	}
	if msg.ID == "" {
		msg.ID = uuid.NewString()
	}
	if msg.CreatedAt.IsZero() {
		msg.CreatedAt = time.Now().UTC()
	}

	select {
	case <-h.closed:
		return
	case h.broadcast <- msg:
		h.messagesPublishedTotal.Add(1)
	default:
		// Broadcast channel full; drop or log
		h.messagesDroppedTotal.Add(1)
	}
}

// Publish enqueues a message to be broadcasted to its room across this Hub and any configured Broker.
func (h *Hub) Publish(msg Message) {
	if h.shutdown.Load() {
		return
	}
	if msg.ID == "" {
		msg.ID = uuid.NewString()
	}
	if msg.CreatedAt.IsZero() {
		msg.CreatedAt = time.Now().UTC()
	}

	h.publishLocal(msg)

	if h.config.Broker != nil {
		_ = h.config.Broker.Publish(context.Background(), BrokerEnvelope{
			NodeID:  h.nodeID,
			Message: msg,
		})
	}
}

// StreamToken sends a single token or log chunk to a room.
func (h *Hub) StreamToken(roomID, streamID, senderID string, index int, chunk string, done bool) {
	payload, _ := json.Marshal(StreamTokenPayload{
		StreamID: streamID,
		Index:    index,
		Chunk:    chunk,
		Done:     done,
	})
	mType := MsgStreamToken
	if done {
		mType = MsgStreamEnd
	}
	h.Publish(Message{
		RoomID:    roomID,
		SenderID:  senderID,
		Type:      mType,
		Payload:   payload,
		CreatedAt: time.Now().UTC(),
	})
}

// StreamWriter implements io.WriteCloser so callers can pipe exec.Cmd stdout/stderr,
// io.Copy, or LLM token streams directly into a VerityStream room.
type StreamWriter struct {
	mu       sync.Mutex
	hub      *Hub
	roomID   string
	streamID string
	senderID string
	index    int
	closed   bool
}

// NewStreamWriter creates an io.WriteCloser that emits each Write call as an incremental
// MsgStreamToken event and emits a terminal MsgStreamEnd event on Close().
func (h *Hub) NewStreamWriter(roomID, streamID, senderID string) *StreamWriter {
	return &StreamWriter{
		hub:      h,
		roomID:   roomID,
		streamID: streamID,
		senderID: senderID,
	}
}

// Write publishes p as a non-terminal MsgStreamToken chunk and increments the token index.
func (sw *StreamWriter) Write(p []byte) (int, error) {
	sw.mu.Lock()
	defer sw.mu.Unlock()
	if sw.closed {
		return 0, ErrHubClosed
	}
	if len(p) == 0 {
		return 0, nil
	}
	idx := sw.index
	sw.index++
	sw.hub.StreamToken(sw.roomID, sw.streamID, sw.senderID, idx, string(p), false)
	return len(p), nil
}

// Close emits a terminal MsgStreamEnd frame with done=true.
func (sw *StreamWriter) Close() error {
	sw.mu.Lock()
	defer sw.mu.Unlock()
	if sw.closed {
		return nil
	}
	sw.closed = true
	idx := sw.index
	sw.index++
	sw.hub.StreamToken(sw.roomID, sw.streamID, sw.senderID, idx, "", true)
	return nil
}

// BroadcastPresence sends an online/offline or custom status update.
func (h *Hub) BroadcastPresence(roomID, userID, status string) error {
	payload, _ := json.Marshal(PresencePayload{
		UserID: userID,
		Status: status,
	})
	h.Publish(Message{
		RoomID:    roomID,
		SenderID:  userID,
		Type:      MsgPresence,
		Payload:   payload,
		CreatedAt: time.Now().UTC(),
	})
	return nil
}

// Close cleanly stops the client connection and resources.
func (c *Client) Close() {
	c.closeOnce.Do(func() {
		c.isClosed.Store(true)
		close(c.closed)
		if c.ws != nil {
			_ = c.ws.Close()
		}
	})
}

// RoomHistory returns buffered messages for a room since sinceID (or all buffered messages if sinceID is empty),
// automatically falling back to MessageStore if configured and the ring buffer does not have the requested history.
func (h *Hub) RoomHistory(roomID, sinceID string) []Message {
	h.mu.RLock()
	rb := h.roomHistory[roomID]
	var memSlice []Message
	if rb != nil {
		memSlice = rb.sliceSince(sinceID)
	}
	h.mu.RUnlock()

	if len(memSlice) > 0 {
		return memSlice
	}
	if h.config.MessageStore != nil {
		dbMsgs, err := h.config.MessageStore.ListMessages(context.Background(), HistoryQuery{
			RoomID:  roomID,
			SinceID: sinceID,
			Limit:   100,
		})
		if err == nil {
			return dbMsgs
		}
	}
	return nil
}

func (h *Hub) enqueueReplay(client *Client, r *http.Request) {
	if h.config.RoomHistorySize <= 0 && h.config.MessageStore == nil {
		return
	}
	sinceID := r.Header.Get("Last-Event-ID")
	if sinceID == "" {
		sinceID = r.URL.Query().Get("since_id")
	}
	if sinceID == "" && r.URL.Query().Get("replay") != "1" && r.URL.Query().Get("replay") != "true" {
		return
	}
	for _, msg := range h.RoomHistory(client.RoomID, sinceID) {
		select {
		case client.send <- msg:
		default:
			return
		}
	}
}

func (h *Hub) canAdmitClient(roomID string) bool {
	if h.config.MaxRooms <= 0 && h.config.MaxClientsPerRoom <= 0 {
		return true
	}
	h.mu.RLock()
	defer h.mu.RUnlock()

	clients, roomExists := h.rooms[roomID]
	if !roomExists && h.config.MaxRooms > 0 && len(h.rooms) >= h.config.MaxRooms {
		return false
	}
	if roomExists && h.config.MaxClientsPerRoom > 0 && len(clients) >= h.config.MaxClientsPerRoom {
		return false
	}
	return true
}

// HandleWebSocket upgrades and attaches a WebSocket client to a room.
func (h *Hub) HandleWebSocket(w http.ResponseWriter, r *http.Request, roomID, clientID, senderName string) error {
	if h.shutdown.Load() {
		http.Error(w, "Service Unavailable", http.StatusServiceUnavailable)
		return ErrHubClosed
	}
	if !h.canAdmitClient(roomID) {
		http.Error(w, "Too Many Requests: capacity quota exceeded", http.StatusTooManyRequests)
		return ErrQuotaExceeded
	}

	conn, err := h.upgrader.Upgrade(w, r, nil)
	if err != nil {
		return err
	}

	client := &Client{
		ID:         clientID,
		RoomID:     roomID,
		SenderName: senderName,
		hub:        h,
		ws:         conn,
		send:       make(chan Message, h.config.ClientSendBufferSize),
		closed:     make(chan struct{}),
		limiter:    newTokenBucket(h.config.ClientRateLimit, h.config.ClientRateBurst),
	}

	h.enqueueReplay(client, r)

	select {
	case <-h.closed:
		client.Close()
		return ErrHubClosed
	case h.register <- client:
	}

	h.wg.Add(2)
	go func() {
		defer h.wg.Done()
		client.wsWritePump()
	}()
	go func() {
		defer h.wg.Done()
		client.wsReadPump()
	}()

	return nil
}

// HandleSSE attaches a client receiving server-sent events for a room.
func (h *Hub) HandleSSE(w http.ResponseWriter, r *http.Request, roomID, clientID string) {
	if h.shutdown.Load() {
		http.Error(w, "Service Unavailable", http.StatusServiceUnavailable)
		return
	}
	if !h.canAdmitClient(roomID) {
		http.Error(w, "Too Many Requests: capacity quota exceeded", http.StatusTooManyRequests)
		return
	}

	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "Streaming unsupported", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")

	client := &Client{
		ID:     clientID,
		RoomID: roomID,
		hub:    h,
		isSSE:  true,
		send:   make(chan Message, h.config.ClientSendBufferSize),
		closed: make(chan struct{}),
	}

	h.enqueueReplay(client, r)

	select {
	case <-h.closed:
		return
	case h.register <- client:
	}

	defer func() {
		select {
		case <-h.closed:
		case h.unregister <- client:
		}
		client.Close()
	}()

	notify := r.Context().Done()
	for {
		select {
		case <-notify:
			return
		case <-h.closed:
			return
		case <-client.closed:
			return
		case msg, ok := <-client.send:
			if !ok {
				return
			}
			data, err := json.Marshal(msg)
			if err != nil {
				continue
			}
			fmt.Fprintf(w, "id: %s\nevent: %s\ndata: %s\n\n", msg.ID, msg.Type, data)
			flusher.Flush()
		}
	}
}

func (c *Client) wsWritePump() {
	ticker := time.NewTicker(c.hub.config.PingPeriod)
	defer func() {
		ticker.Stop()
		c.Close()
	}()

	for {
		select {
		case msg, ok := <-c.send:
			_ = c.ws.SetWriteDeadline(time.Now().Add(c.hub.config.WriteWait))
			if !ok {
				_ = c.ws.WriteMessage(websocket.CloseMessage, []byte{})
				return
			}
			if err := c.ws.WriteJSON(msg); err != nil {
				return
			}
		case <-ticker.C:
			_ = c.ws.SetWriteDeadline(time.Now().Add(c.hub.config.WriteWait))
			if err := c.ws.WriteMessage(websocket.PingMessage, nil); err != nil {
				return
			}
		case <-c.closed:
			return
		}
	}
}

func (h *Hub) isClientMessageTypeAllowed(t MessageType) bool {
	if h.config.AllowedClientMessageTypes == nil {
		return t == MsgText || t == MsgTyping || t == MsgChatMessage
	}
	return h.config.AllowedClientMessageTypes[t]
}

func (c *Client) wsReadPump() {
	defer func() {
		select {
		case <-c.hub.closed:
		case c.hub.unregister <- c:
		}
		c.Close()
	}()

	c.ws.SetReadLimit(c.hub.config.MaxMessageSize)
	_ = c.ws.SetReadDeadline(time.Now().Add(c.hub.config.PongWait))
	c.ws.SetPongHandler(func(string) error {
		_ = c.ws.SetReadDeadline(time.Now().Add(c.hub.config.PongWait))
		return nil
	})

	for {
		var incoming Message
		if err := c.ws.ReadJSON(&incoming); err != nil {
			break
		}
		if !c.hub.isClientMessageTypeAllowed(incoming.Type) {
			continue
		}
		if validate := c.hub.config.ValidateClientPayload; validate != nil {
			normalized, err := validate(incoming.Type, incoming.Payload, c.RoomID)
			if err != nil {
				c.hub.messagesDroppedTotal.Add(1)
				if c.hub.config.OnDrop != nil {
					c.hub.config.OnDrop(c, incoming)
				}
				continue
			}
			if normalized != nil {
				incoming.Payload = normalized
			}
		}
		if !c.limiter.allow() {
			c.hub.rateLimitedTotal.Add(1)
			c.hub.messagesDroppedTotal.Add(1)
			if c.hub.config.OnDrop != nil {
				c.hub.config.OnDrop(c, incoming)
			}
			continue
		}
		incoming.ID = ""
		incoming.CreatedAt = time.Time{}
		incoming.RoomID = c.RoomID
		incoming.SenderID = c.ID
		incoming.SenderName = c.SenderName
		c.hub.Publish(incoming)
	}
}
