package veritystream_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Natykufsky/veritystream"
	"github.com/gorilla/websocket"
)

func TestHub_MessageBroadcast(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "veritystream_test_*")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(tmpDir)

	storage, err := veritystream.NewLocalStorage(tmpDir)
	if err != nil {
		t.Fatal(err)
	}

	hub := veritystream.NewHub(storage)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go hub.Run(ctx)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		room := r.URL.Query().Get("room")
		user := r.URL.Query().Get("user")
		_ = hub.HandleWebSocket(w, r, room, user, user)
	}))
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + "?room=dev-chat&user=alice"
	wsAlice, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("Alice dial failed: %v", err)
	}
	defer wsAlice.Close()

	wsURLBob := "ws" + strings.TrimPrefix(server.URL, "http") + "?room=dev-chat&user=bob"
	wsBob, _, err := websocket.DefaultDialer.Dial(wsURLBob, nil)
	if err != nil {
		t.Fatalf("Bob dial failed: %v", err)
	}
	defer wsBob.Close()

	// Wait briefly for join events
	time.Sleep(50 * time.Millisecond)

	// Alice sends a message
	testMsg := veritystream.Message{
		Type:    veritystream.MsgText,
		Payload: json.RawMessage(`"Hello from deployer dev room!"`),
	}
	if err := wsAlice.WriteJSON(testMsg); err != nil {
		t.Fatalf("Alice write failed: %v", err)
	}

	// Bob should receive Alice's message
	_ = wsBob.SetReadDeadline(time.Now().Add(2 * time.Second))
	for {
		var received veritystream.Message
		if err := wsBob.ReadJSON(&received); err != nil {
			t.Fatalf("Bob read failed: %v", err)
		}
		if received.Type == veritystream.MsgText {
			if string(received.Payload) != `"Hello from deployer dev room!"` {
				t.Fatalf("Unexpected payload: %s", string(received.Payload))
			}
			break
		}
	}
}

func TestHub_TokenStreaming(t *testing.T) {
	tmpDir, _ := os.MkdirTemp("", "veritystream_token_*")
	defer os.RemoveAll(tmpDir)

	storage, _ := veritystream.NewLocalStorage(tmpDir)
	hub := veritystream.NewHub(storage)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go hub.Run(ctx)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = hub.HandleWebSocket(w, r, "qa-room", "qa-bot", "QABot")
	}))
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	time.Sleep(50 * time.Millisecond)

	// Stream 3 incremental tokens
	hub.StreamToken("qa-room", "job-1", "runner", 0, "Building binary...", false)
	hub.StreamToken("qa-room", "job-1", "runner", 1, "Running unit tests...", false)
	hub.StreamToken("qa-room", "job-1", "runner", 2, "Done.", true)

	receivedCount := 0
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	for receivedCount < 3 {
		var msg veritystream.Message
		if err := conn.ReadJSON(&msg); err != nil {
			t.Fatalf("Token read error: %v", err)
		}
		if msg.Type == veritystream.MsgStreamToken || msg.Type == veritystream.MsgStreamEnd {
			receivedCount++
		}
	}
}

func TestHub_GracefulShutdown(t *testing.T) {
	tmpDir, _ := os.MkdirTemp("", "veritystream_shutdown_*")
	defer os.RemoveAll(tmpDir)

	storage, _ := veritystream.NewLocalStorage(tmpDir)
	hub := veritystream.NewHub(storage)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go hub.Run(ctx)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = hub.HandleWebSocket(w, r, "room-x", "user-1", "User One")
	}))
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("Dial failed: %v", err)
	}
	defer conn.Close()

	// Shutdown hub
	shutCtx, shutCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer shutCancel()

	if err := hub.Shutdown(shutCtx); err != nil {
		t.Fatalf("Shutdown failed: %v", err)
	}

	// Connection should receive close error or message
	_ = conn.SetReadDeadline(time.Now().Add(1 * time.Second))
	for {
		_, _, err := conn.ReadMessage()
		if err != nil {
			// Expected normal close or EOF
			break
		}
	}
}

func TestStorage_PathTraversalProtection(t *testing.T) {
	tmpDir, _ := os.MkdirTemp("", "veritystream_security_*")
	defer os.RemoveAll(tmpDir)

	storage, err := veritystream.NewLocalStorage(tmpDir)
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()

	// Malicious upload IDs
	maliciousIDs := []string{
		"../../etc/passwd",
		"../hack",
		"/root/owned",
		"foo/bar",
		"test;rm -rf",
		"id\x00null",
	}

	for _, malID := range maliciousIDs {
		err := storage.SaveChunk(ctx, malID, 0, strings.NewReader("bad data"))
		if err != veritystream.ErrInvalidIdentifier {
			t.Errorf("Expected ErrInvalidIdentifier for uploadID '%s', got: %v", malID, err)
		}

		_, _, err = storage.Assemble(ctx, malID, 1, veritystream.FileMetadata{})
		if err != veritystream.ErrInvalidIdentifier {
			t.Errorf("Expected ErrInvalidIdentifier for Assemble uploadID '%s', got: %v", malID, err)
		}

		_, _, err = storage.OpenStream(ctx, malID)
		if err != veritystream.ErrFileNotFound {
			t.Errorf("Expected ErrFileNotFound for malicious fileID '%s', got: %v", malID, err)
		}
	}
}

func TestStorage_ConcurrentMetadataSave(t *testing.T) {
	tmpDir, _ := os.MkdirTemp("", "veritystream_atomic_*")
	defer os.RemoveAll(tmpDir)

	storage, err := veritystream.NewLocalStorage(tmpDir)
	if err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	workers := 10
	ctx := context.Background()

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			meta := veritystream.FileMetadata{
				ID:       fmt.Sprintf("file-worker-%d", workerID),
				FileName: fmt.Sprintf("test-%d.txt", workerID),
			}
			_, _, saveErr := storage.SaveDirect(ctx, meta, strings.NewReader("worker payload data"))
			if saveErr != nil {
				t.Errorf("Worker %d failed: %v", workerID, saveErr)
			}
		}(i)
	}

	wg.Wait()

	// Verify all items are retrievable
	for i := 0; i < workers; i++ {
		rc, meta, err := storage.OpenStream(ctx, fmt.Sprintf("file-worker-%d", i))
		if err != nil {
			t.Fatalf("Failed to open file %d: %v", i, err)
		}
		data, _ := io.ReadAll(rc)
		rc.Close()
		if string(data) != "worker payload data" {
			t.Errorf("Corrupted data in worker %d", i)
		}
		if meta.FileName != fmt.Sprintf("test-%d.txt", i) {
			t.Errorf("Unexpected metadata for worker %d: %+v", i, meta)
		}
	}
}

func TestHub_BackpressureDropHook(t *testing.T) {
	var droppedCount atomic.Int32

	hub := veritystream.NewHub(nil,
		veritystream.WithClientSendBufferSize(2),
		veritystream.WithOnDrop(func(client *veritystream.Client, msg veritystream.Message) {
			droppedCount.Add(1)
		}),
	)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go hub.Run(ctx)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = hub.HandleWebSocket(w, r, "overflow-room", "slow-consumer", "Slow")
	}))
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	time.Sleep(50 * time.Millisecond)

	// Publish more messages than the buffer size (2) without reading
	for i := 0; i < 20; i++ {
		hub.Publish(veritystream.Message{
			RoomID:  "overflow-room",
			Type:    veritystream.MsgText,
			Payload: json.RawMessage(fmt.Sprintf(`"message-%d"`, i)),
		})
	}

	time.Sleep(100 * time.Millisecond)

	if droppedCount.Load() == 0 {
		t.Fatalf("Expected dropped messages for saturated client buffer, got 0")
	}
}

func TestFileServer_ChunkedUploadAndAssemble(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "veritystream_chunk_*")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(tmpDir)

	storage, _ := veritystream.NewLocalStorage(tmpDir)
	hub := veritystream.NewHub(storage)
	fs := veritystream.NewFileServer(hub)

	chunk1 := []byte("Hello, ")
	chunk2 := []byte("VerityStream ")
	chunk3 := []byte("world!")
	fullData := append(append(chunk1, chunk2...), chunk3...)

	hasher := sha256.New()
	hasher.Write(fullData)
	expectedSHA := hex.EncodeToString(hasher.Sum(nil))

	uploadID := "upload-test-123"

	// Upload Chunk 0
	req0 := httptest.NewRequest(http.MethodPost, "/api/files/chunk?upload_id="+uploadID+"&chunk_index=0", bytes.NewReader(chunk1))
	w0 := httptest.NewRecorder()
	fs.HandleUploadChunk(w0, req0)
	if w0.Code != http.StatusOK {
		t.Fatalf("Upload chunk 0 failed: %d: %s", w0.Code, w0.Body.String())
	}

	// Upload Chunk 1
	req1 := httptest.NewRequest(http.MethodPost, "/api/files/chunk?upload_id="+uploadID+"&chunk_index=1", bytes.NewReader(chunk2))
	w1 := httptest.NewRecorder()
	fs.HandleUploadChunk(w1, req1)
	if w1.Code != http.StatusOK {
		t.Fatalf("Upload chunk 1 failed: %d", w1.Code)
	}

	// Upload Chunk 2
	req2 := httptest.NewRequest(http.MethodPost, "/api/files/chunk?upload_id="+uploadID+"&chunk_index=2", bytes.NewReader(chunk3))
	w2 := httptest.NewRecorder()
	fs.HandleUploadChunk(w2, req2)
	if w2.Code != http.StatusOK {
		t.Fatalf("Upload chunk 2 failed: %d", w2.Code)
	}

	// Complete & Assemble
	completeReq := veritystream.CompleteUploadRequest{
		UploadID:    uploadID,
		RoomID:      "dev-room",
		UploaderID:  "agent-smith",
		FileName:    "greeting.txt",
		ContentType: "text/plain",
		TotalChunks: 3,
		ExpectedSHA: expectedSHA,
	}
	body, _ := json.Marshal(completeReq)
	reqComp := httptest.NewRequest(http.MethodPost, "/api/files/complete", bytes.NewReader(body))
	wComp := httptest.NewRecorder()
	fs.HandleCompleteChunkUpload(wComp, reqComp)

	if wComp.Code != http.StatusCreated {
		t.Fatalf("Complete upload failed: %d body: %s", wComp.Code, wComp.Body.String())
	}

	var meta veritystream.FileMetadata
	if err := json.Unmarshal(wComp.Body.Bytes(), &meta); err != nil {
		t.Fatal(err)
	}

	if meta.SHA256 != expectedSHA {
		t.Fatalf("Expected SHA %s, got %s", expectedSHA, meta.SHA256)
	}
	if meta.Size != int64(len(fullData)) {
		t.Fatalf("Expected size %d, got %d", len(fullData), meta.Size)
	}

	// Download & verify content
	reqDown := httptest.NewRequest(http.MethodGet, "/api/files/download?file_id="+meta.ID, nil)
	wDown := httptest.NewRecorder()
	fs.HandleDownload(wDown, reqDown)

	if wDown.Code != http.StatusOK {
		t.Fatalf("Download failed: %d", wDown.Code)
	}
	if !bytes.Equal(wDown.Body.Bytes(), fullData) {
		t.Fatalf("Downloaded content mismatch: got %s, expected %s", wDown.Body.String(), string(fullData))
	}
}

func TestFileServer_DirectUpload(t *testing.T) {
	tmpDir, _ := os.MkdirTemp("", "veritystream_direct_*")
	defer os.RemoveAll(tmpDir)

	storage, _ := veritystream.NewLocalStorage(tmpDir)
	hub := veritystream.NewHub(storage)
	fs := veritystream.NewFileServer(hub)

	var b bytes.Buffer
	w := multipart.NewWriter(&b)
	_ = w.WriteField("room_id", "direct-room")
	_ = w.WriteField("uploader_id", "direct-user")

	fw, err := w.CreateFormFile("file", "direct.txt\r\nInjected: True")
	if err != nil {
		t.Fatal(err)
	}
	_, _ = fw.Write([]byte("Direct upload test content"))
	w.Close()

	req := httptest.NewRequest(http.MethodPost, "/api/files/upload", &b)
	req.Header.Set("Content-Type", w.FormDataContentType())
	rec := httptest.NewRecorder()

	fs.HandleDirectUpload(rec, req)
	if rec.Code != http.StatusCreated {
		t.Fatalf("Direct upload failed: %d body: %s", rec.Code, rec.Body.String())
	}

	var meta veritystream.FileMetadata
	_ = json.Unmarshal(rec.Body.Bytes(), &meta)

	// Ensure header injection was sanitized
	if strings.Contains(meta.FileName, "\r") || strings.Contains(meta.FileName, "\n") {
		t.Fatalf("Unsanitized filename: %s", meta.FileName)
	}
}

func TestFileServer_HandlerAuthIDORAndDelete(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "veritystream_auth_*")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(tmpDir)

	storage, err := veritystream.NewLocalStorage(tmpDir)
	if err != nil {
		t.Fatal(err)
	}
	hub := veritystream.NewHub(storage,
		veritystream.WithMaxChunkSize(16),
		veritystream.WithMaxUploadSize(512),
	)
	fs := veritystream.NewFileServer(hub)

	auth := func(r *http.Request, targetRoom string) (veritystream.Identity, bool, error) {
		tok := r.Header.Get("Authorization")
		switch tok {
		case "Bearer token-room-a":
			return veritystream.Identity{
				ClientID:   "user-a",
				SenderName: "Alice",
				RoomID:     "room-a",
			}, true, nil
		case "Bearer token-room-b":
			return veritystream.Identity{
				ClientID:   "user-b",
				SenderName: "Bob",
				RoomID:     "room-b",
			}, true, nil
		default:
			return veritystream.Identity{}, false, nil
		}
	}

	handler := fs.Handler(auth)

	// 1. Auth (401): Missing token on chunk upload
	reqUnauth := httptest.NewRequest(http.MethodPost, "/chunk?upload_id=up1&chunk_index=0", strings.NewReader("hello"))
	recUnauth := httptest.NewRecorder()
	handler.ServeHTTP(recUnauth, reqUnauth)
	if recUnauth.Code != http.StatusUnauthorized {
		t.Fatalf("Expected 401 for unauthenticated chunk upload, got %d", recUnauth.Code)
	}

	// 2. Method Not Allowed (405)
	reqMethod := httptest.NewRequest(http.MethodGet, "/chunk?upload_id=up1&chunk_index=0", nil)
	recMethod := httptest.NewRecorder()
	handler.ServeHTTP(recMethod, reqMethod)
	if recMethod.Code != http.StatusMethodNotAllowed {
		t.Fatalf("Expected 405 for GET /chunk, got %d", recMethod.Code)
	}

	// 3. Validation (413): Chunk exceeds MaxChunkSize (16 bytes)
	reqTooBig := httptest.NewRequest(http.MethodPost, "/chunk?upload_id=up1&chunk_index=0", strings.NewReader("01234567890123456789"))
	reqTooBig.Header.Set("Authorization", "Bearer token-room-a")
	recTooBig := httptest.NewRecorder()
	handler.ServeHTTP(recTooBig, reqTooBig)
	if recTooBig.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("Expected 413 for oversized chunk, got %d: %s", recTooBig.Code, recTooBig.Body.String())
	}

	// 4. Happy path chunk + IDOR room mismatch (403) on complete
	reqChunk := httptest.NewRequest(http.MethodPost, "/chunk?upload_id=up1&chunk_index=0", strings.NewReader("safe-payload"))
	reqChunk.Header.Set("Authorization", "Bearer token-room-a")
	recChunk := httptest.NewRecorder()
	handler.ServeHTTP(recChunk, reqChunk)
	if recChunk.Code != http.StatusOK {
		t.Fatalf("Expected 200 for valid chunk, got %d", recChunk.Code)
	}

	// Cross-room attempt: token is for room-a, payload asks for room-b
	idorBody, _ := json.Marshal(veritystream.CompleteUploadRequest{
		UploadID:    "up1",
		RoomID:      "room-b",
		FileName:    "exploit.html",
		ContentType: "text/html",
		TotalChunks: 1,
	})
	reqIDOR := httptest.NewRequest(http.MethodPost, "/complete", bytes.NewReader(idorBody))
	reqIDOR.Header.Set("Authorization", "Bearer token-room-a")
	recIDOR := httptest.NewRecorder()
	handler.ServeHTTP(recIDOR, reqIDOR)
	if recIDOR.Code != http.StatusForbidden {
		t.Fatalf("Expected 403 for cross-room complete, got %d", recIDOR.Code)
	}

	// Valid complete in room-a with text/html (to test XSS download headers)
	validBody, _ := json.Marshal(veritystream.CompleteUploadRequest{
		UploadID:    "up1",
		RoomID:      "room-a",
		UploaderID:  "spoofed-user",
		FileName:    "exploit.html",
		ContentType: "text/html",
		TotalChunks: 1,
	})
	reqComp := httptest.NewRequest(http.MethodPost, "/complete", bytes.NewReader(validBody))
	reqComp.Header.Set("Authorization", "Bearer token-room-a")
	recComp := httptest.NewRecorder()
	handler.ServeHTTP(recComp, reqComp)
	if recComp.Code != http.StatusCreated {
		t.Fatalf("Expected 201 for valid complete, got %d: %s", recComp.Code, recComp.Body.String())
	}

	var meta veritystream.FileMetadata
	if err := json.Unmarshal(recComp.Body.Bytes(), &meta); err != nil {
		t.Fatal(err)
	}
	if meta.UploaderID != "user-a" || meta.RoomID != "room-a" {
		t.Fatalf("Expected identity override user-a/room-a, got %s/%s", meta.UploaderID, meta.RoomID)
	}

	// 5. Cross-room download attempt by user-b (403)
	reqDownIDOR := httptest.NewRequest(http.MethodGet, "/download?file_id="+meta.ID, nil)
	reqDownIDOR.Header.Set("Authorization", "Bearer token-room-b")
	recDownIDOR := httptest.NewRecorder()
	handler.ServeHTTP(recDownIDOR, reqDownIDOR)
	if recDownIDOR.Code != http.StatusForbidden {
		t.Fatalf("Expected 403 for cross-room download, got %d", recDownIDOR.Code)
	}

	// 6. Valid download by user-a + verify XSS protection headers for text/html
	reqDown := httptest.NewRequest(http.MethodGet, "/download?file_id="+meta.ID, nil)
	reqDown.Header.Set("Authorization", "Bearer token-room-a")
	recDown := httptest.NewRecorder()
	handler.ServeHTTP(recDown, reqDown)
	if recDown.Code != http.StatusOK {
		t.Fatalf("Expected 200 for authorized download, got %d", recDown.Code)
	}
	if recDown.Header().Get("Content-Security-Policy") != "sandbox" {
		t.Fatalf("Expected Content-Security-Policy: sandbox, got %q", recDown.Header().Get("Content-Security-Policy"))
	}
	if recDown.Header().Get("X-Content-Type-Options") != "nosniff" {
		t.Fatalf("Expected X-Content-Type-Options: nosniff, got %q", recDown.Header().Get("X-Content-Type-Options"))
	}
	if !strings.HasPrefix(recDown.Header().Get("Content-Disposition"), "attachment;") {
		t.Fatalf("Expected attachment Content-Disposition for text/html, got %q", recDown.Header().Get("Content-Disposition"))
	}

	// 7. Cross-room delete attempt by user-b (403)
	reqDelIDOR := httptest.NewRequest(http.MethodDelete, "/delete?file_id="+meta.ID, nil)
	reqDelIDOR.Header.Set("Authorization", "Bearer token-room-b")
	recDelIDOR := httptest.NewRecorder()
	handler.ServeHTTP(recDelIDOR, reqDelIDOR)
	if recDelIDOR.Code != http.StatusForbidden {
		t.Fatalf("Expected 403 for cross-room delete, got %d", recDelIDOR.Code)
	}

	// 8. Valid delete by user-a (200) + verify subsequent 404
	reqDel := httptest.NewRequest(http.MethodDelete, "/delete?file_id="+meta.ID, nil)
	reqDel.Header.Set("Authorization", "Bearer token-room-a")
	recDel := httptest.NewRecorder()
	handler.ServeHTTP(recDel, reqDel)
	if recDel.Code != http.StatusOK {
		t.Fatalf("Expected 200 for authorized delete, got %d: %s", recDel.Code, recDel.Body.String())
	}

	reqDelAgain := httptest.NewRequest(http.MethodDelete, "/delete?file_id="+meta.ID, nil)
	reqDelAgain.Header.Set("Authorization", "Bearer token-room-a")
	recDelAgain := httptest.NewRecorder()
	handler.ServeHTTP(recDelAgain, reqDelAgain)
	if recDelAgain.Code != http.StatusNotFound {
		t.Fatalf("Expected 404 for deleting already removed file, got %d", recDelAgain.Code)
	}
}

func TestHub_WebSocketOriginAndAllowedMessageTypes(t *testing.T) {
	tmpDir, _ := os.MkdirTemp("", "veritystream_ws_sec_*")
	defer os.RemoveAll(tmpDir)

	storage, _ := veritystream.NewLocalStorage(tmpDir)
	hub := veritystream.NewHub(
		storage,
		veritystream.WithAllowedOrigins("https://trusted.example.com"),
		veritystream.WithAllowedClientMessageTypes(veritystream.MsgText),
	)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go hub.Run(ctx)

	server := httptest.NewServer(hub.WebSocketHandler(nil))
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + "?room=sec-room&user=alice"

	// 1. Disallowed origin should fail handshake
	badHeaders := http.Header{"Origin": []string{"https://evil.example.com"}}
	_, resp, err := websocket.DefaultDialer.Dial(wsURL, badHeaders)
	if err == nil {
		t.Fatalf("Expected WebSocket dial with disallowed Origin to fail")
	}
	if resp != nil && resp.StatusCode != http.StatusForbidden {
		t.Fatalf("Expected 403 Forbidden for bad Origin, got %d", resp.StatusCode)
	}

	// 2. Trusted origin succeeds
	goodHeaders := http.Header{"Origin": []string{"https://trusted.example.com"}}
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, goodHeaders)
	if err != nil {
		t.Fatalf("Expected WebSocket dial with trusted Origin to succeed, got: %v", err)
	}
	defer conn.Close()

	time.Sleep(40 * time.Millisecond)

	// 3. Disallowed message type (MsgSystem) sent by client must be dropped; allowed MsgText must pass and have server-generated ID
	_ = conn.WriteJSON(veritystream.Message{
		ID:      "spoofed-system-id",
		Type:    veritystream.MsgSystem,
		Payload: json.RawMessage(`"spoofed system alert"`),
	})
	_ = conn.WriteJSON(veritystream.Message{
		ID:      "client-supplied-id",
		Type:    veritystream.MsgText,
		Payload: json.RawMessage(`"legit text"`),
	})

	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	for {
		var msg veritystream.Message
		if err := conn.ReadJSON(&msg); err != nil {
			t.Fatalf("ReadJSON failed: %v", err)
		}
		if msg.Type == veritystream.MsgSystem {
			t.Fatalf("Client should not be able to broadcast disallowed MsgSystem messages")
		}
		if msg.Type == veritystream.MsgText {
			if msg.ID == "client-supplied-id" || msg.ID == "" {
				t.Fatalf("Expected server to overwrite client-supplied message ID, got %q", msg.ID)
			}
			break
		}
	}
}

func TestHub_AsyncHistoryHooksNonBlocking(t *testing.T) {
	tmpDir, _ := os.MkdirTemp("", "veritystream_async_hook_*")
	defer os.RemoveAll(tmpDir)

	storage, _ := veritystream.NewLocalStorage(tmpDir)
	hub := veritystream.NewHub(storage, veritystream.WithHistoryBufferSize(64))

	hookBlocked := make(chan struct{})
	releaseHook := make(chan struct{})
	var hookOnce sync.Once
	var processedCount atomic.Int32

	hub.OnMessage(func(msg veritystream.Message) {
		if msg.Type == veritystream.MsgText {
			hookOnce.Do(func() {
				close(hookBlocked)
				<-releaseHook
			})
			processedCount.Add(1)
		}
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go hub.Run(ctx)

	server := httptest.NewServer(hub.WebSocketHandler(nil))
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + "?room=fast-room&user=bob"
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	time.Sleep(40 * time.Millisecond)

	// Publish msg 1 which blocks the history hook worker
	hub.Publish(veritystream.Message{
		RoomID:  "fast-room",
		Type:    veritystream.MsgText,
		Payload: json.RawMessage(`"msg-1"`),
	})
	<-hookBlocked

	// Publish msg 2 while hook is still blocked; client should receive msg 2 immediately without waiting for hook
	hub.Publish(veritystream.Message{
		RoomID:  "fast-room",
		Type:    veritystream.MsgText,
		Payload: json.RawMessage(`"msg-2"`),
	})

	receivedText := 0
	_ = conn.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
	for receivedText < 2 {
		var msg veritystream.Message
		if err := conn.ReadJSON(&msg); err != nil {
			t.Fatalf("Broadcast blocked by slow history hook: %v", err)
		}
		if msg.Type == veritystream.MsgText {
			receivedText++
		}
	}

	close(releaseHook)
	time.Sleep(40 * time.Millisecond)
	if processedCount.Load() != 2 {
		t.Fatalf("Expected 2 hook executions after release, got %d", processedCount.Load())
	}
}

func TestLocalStorage_CleanupStaleUploads(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "veritystream_gc_*")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(tmpDir)

	storage, err := veritystream.NewLocalStorage(tmpDir)
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	if err := storage.SaveChunk(ctx, "stale-upload-1", 0, strings.NewReader("stale chunk")); err != nil {
		t.Fatal(err)
	}
	if err := storage.SaveChunk(ctx, "fresh-upload-2", 0, strings.NewReader("fresh chunk")); err != nil {
		t.Fatal(err)
	}

	// Backdate stale-upload-1 directory and chunk file timestamps by 2 hours
	staleDir := tmpDir + "/chunks/stale-upload-1"
	stalePart := staleDir + "/00000000.part"
	oldTime := time.Now().Add(-2 * time.Hour)
	_ = os.Chtimes(stalePart, oldTime, oldTime)
	_ = os.Chtimes(staleDir, oldTime, oldTime)

	removed, err := storage.CleanupStaleUploads(ctx, 30*time.Minute)
	if err != nil {
		t.Fatalf("CleanupStaleUploads failed: %v", err)
	}
	if removed != 1 {
		t.Fatalf("Expected 1 stale upload removed, got %d", removed)
	}

	if _, err := os.Stat(staleDir); !os.IsNotExist(err) {
		t.Fatalf("Expected stale upload dir to be deleted")
	}

	// Fresh upload should still assemble cleanly
	_, _, err = storage.Assemble(ctx, "fresh-upload-2", 1, veritystream.FileMetadata{
		FileName: "fresh.txt",
	})
	if err != nil {
		t.Fatalf("Expected fresh upload to assemble after GC, got: %v", err)
	}
}

func TestHub_RoomHistoryReplayAndLastEventID(t *testing.T) {
	tmpDir, _ := os.MkdirTemp("", "veritystream_replay_*")
	defer os.RemoveAll(tmpDir)

	storage, _ := veritystream.NewLocalStorage(tmpDir)
	hub := veritystream.NewHub(storage, veritystream.WithRoomHistorySize(3))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go hub.Run(ctx)

	// Publish 4 messages into a room with ring buffer size 3 (msg-1 should be evicted)
	for i := 1; i <= 4; i++ {
		hub.Publish(veritystream.Message{
			ID:      fmt.Sprintf("msg-%d", i),
			RoomID:  "replay-room",
			Type:    veritystream.MsgText,
			Payload: json.RawMessage(fmt.Sprintf(`"hello-%d"`, i)),
		})
	}
	time.Sleep(40 * time.Millisecond)

	// 1. Verify RoomHistory since msg-2 returns msg-3 and msg-4
	hist := hub.RoomHistory("replay-room", "msg-2")
	if len(hist) != 2 || hist[0].ID != "msg-3" || hist[1].ID != "msg-4" {
		t.Fatalf("Expected [msg-3, msg-4] from RoomHistory, got %+v", hist)
	}

	// 2. Connect WebSocket with ?since_id=msg-2 and verify it immediately receives msg-3 and msg-4
	wsServer := httptest.NewServer(hub.WebSocketHandler(nil))
	defer wsServer.Close()

	wsURL := "ws" + strings.TrimPrefix(wsServer.URL, "http") + "?room=replay-room&user=late-joiner&since_id=msg-2"
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	var replayedIDs []string
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	for len(replayedIDs) < 2 {
		var m veritystream.Message
		if err := conn.ReadJSON(&m); err != nil {
			t.Fatalf("WS replay read failed: %v", err)
		}
		if m.Type == veritystream.MsgText {
			replayedIDs = append(replayedIDs, m.ID)
		}
	}
	if replayedIDs[0] != "msg-3" || replayedIDs[1] != "msg-4" {
		t.Fatalf("Expected WS replay [msg-3, msg-4], got %v", replayedIDs)
	}

	// 3. Connect SSE with Last-Event-ID: msg-3 and verify it receives id: msg-4
	sseServer := httptest.NewServer(hub.SSEHandler(nil))
	defer sseServer.Close()

	sseCtx, sseCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer sseCancel()
	req, _ := http.NewRequestWithContext(sseCtx, http.MethodGet, sseServer.URL+"?room=replay-room&user=sse-user", nil)
	req.Header.Set("Last-Event-ID", "msg-3")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("SSE request failed: %v", err)
	}
	defer resp.Body.Close()

	buf := make([]byte, 2048)
	n, _ := resp.Body.Read(buf)
	sseOutput := string(buf[:n])
	if !strings.Contains(sseOutput, "id: msg-4") {
		t.Fatalf("Expected SSE output to contain 'id: msg-4', got:\n%s", sseOutput)
	}
}

func TestHub_ClientRateLimitAndQuotas(t *testing.T) {
	tmpDir, _ := os.MkdirTemp("", "veritystream_quota_*")
	defer os.RemoveAll(tmpDir)

	var droppedRate atomic.Int32
	storage, _ := veritystream.NewLocalStorage(tmpDir)
	hub := veritystream.NewHub(
		storage,
		veritystream.WithClientRateLimit(1, 2), // 1 msg/sec, burst of 2
		veritystream.WithMaxClientsPerRoom(1),
		veritystream.WithMaxRooms(1),
		veritystream.WithOnDrop(func(c *veritystream.Client, m veritystream.Message) {
			droppedRate.Add(1)
		}),
	)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go hub.Run(ctx)

	server := httptest.NewServer(hub.WebSocketHandler(nil))
	defer server.Close()

	wsBase := "ws" + strings.TrimPrefix(server.URL, "http")

	// 1. First client joins room-1
	conn1, _, err := websocket.DefaultDialer.Dial(wsBase+"?room=room-1&user=u1", nil)
	if err != nil {
		t.Fatalf("First client failed to join room-1: %v", err)
	}
	defer conn1.Close()
	time.Sleep(40 * time.Millisecond)

	// 2. Second client in room-1 should be rejected with 429 (MaxClientsPerRoom = 1)
	_, resp2, err := websocket.DefaultDialer.Dial(wsBase+"?room=room-1&user=u2", nil)
	if err == nil {
		t.Fatalf("Expected second client in room-1 to be rejected by MaxClientsPerRoom")
	}
	if resp2 == nil || resp2.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("Expected 429 Too Many Requests for MaxClientsPerRoom, got %v", resp2)
	}

	// 3. Client trying to open room-2 should be rejected with 429 (MaxRooms = 1)
	_, resp3, err := websocket.DefaultDialer.Dial(wsBase+"?room=room-2&user=u3", nil)
	if err == nil {
		t.Fatalf("Expected room-2 to be rejected by MaxRooms")
	}
	if resp3 == nil || resp3.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("Expected 429 Too Many Requests for MaxRooms, got %v", resp3)
	}

	// 4. Send 5 rapid messages from conn1; burst=2 means at least 2 should be rate-limited/dropped
	for i := 0; i < 5; i++ {
		_ = conn1.WriteJSON(veritystream.Message{
			Type:    veritystream.MsgText,
			Payload: json.RawMessage(fmt.Sprintf(`"burst-%d"`, i)),
		})
	}
	time.Sleep(60 * time.Millisecond)

	if droppedRate.Load() < 2 {
		t.Fatalf("Expected rate limiter to drop excess burst messages, dropped=%d", droppedRate.Load())
	}
}

func TestHub_DistributedBrokerMultiNode(t *testing.T) {
	tmpDir1, _ := os.MkdirTemp("", "veritystream_node1_*")
	tmpDir2, _ := os.MkdirTemp("", "veritystream_node2_*")
	defer os.RemoveAll(tmpDir1)
	defer os.RemoveAll(tmpDir2)

	broker := veritystream.NewMemoryBroker()
	defer broker.Close()

	storage1, _ := veritystream.NewLocalStorage(tmpDir1)
	storage2, _ := veritystream.NewLocalStorage(tmpDir2)

	hub1 := veritystream.NewHub(storage1, veritystream.WithBroker(broker))
	hub2 := veritystream.NewHub(storage2, veritystream.WithBroker(broker))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go hub1.Run(ctx)
	go hub2.Run(ctx)

	srv1 := httptest.NewServer(hub1.WebSocketHandler(nil))
	defer srv1.Close()
	srv2 := httptest.NewServer(hub2.WebSocketHandler(nil))
	defer srv2.Close()

	// Alice connects to Node 1; Bob connects to Node 2 in the same logical room "cluster-room"
	ws1 := "ws" + strings.TrimPrefix(srv1.URL, "http") + "?room=cluster-room&user=alice"
	connAlice, _, err := websocket.DefaultDialer.Dial(ws1, nil)
	if err != nil {
		t.Fatalf("Alice dial node1 failed: %v", err)
	}
	defer connAlice.Close()

	ws2 := "ws" + strings.TrimPrefix(srv2.URL, "http") + "?room=cluster-room&user=bob"
	connBob, _, err := websocket.DefaultDialer.Dial(ws2, nil)
	if err != nil {
		t.Fatalf("Bob dial node2 failed: %v", err)
	}
	defer connBob.Close()

	time.Sleep(50 * time.Millisecond)

	// Alice publishes a text message on Node 1
	if err := connAlice.WriteJSON(veritystream.Message{
		Type:    veritystream.MsgText,
		Payload: json.RawMessage(`"hello across cluster nodes!"`),
	}); err != nil {
		t.Fatal(err)
	}

	// Also stream an AI token directly on Node 1
	hub1.StreamToken("cluster-room", "llm-stream-1", "ai-worker", 0, "clustered-token", true)

	// Bob on Node 2 must receive both the chat message and the token stream
	gotText := false
	gotToken := false
	_ = connBob.SetReadDeadline(time.Now().Add(2 * time.Second))
	for !gotText || !gotToken {
		var msg veritystream.Message
		if err := connBob.ReadJSON(&msg); err != nil {
			t.Fatalf("Bob on node2 failed waiting for clustered messages: %v", err)
		}
		if msg.Type == veritystream.MsgText && string(msg.Payload) == `"hello across cluster nodes!"` {
			gotText = true
		}
		if msg.Type == veritystream.MsgStreamEnd {
			gotToken = true
		}
	}
}

func TestS3Storage_ChunkAssembleDirectAndDelete(t *testing.T) {
	var mu sync.RWMutex
	objects := make(map[string][]byte)

	mockS3 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Verify AWS Signature V4 header is present on every S3 request
		auth := r.Header.Get("Authorization")
		if !strings.HasPrefix(auth, "AWS4-HMAC-SHA256 Credential=test-access/") {
			http.Error(w, "missing or invalid SigV4 header", http.StatusForbidden)
			return
		}

		key := r.URL.Path
		switch r.Method {
		case http.MethodPut:
			body, _ := io.ReadAll(r.Body)
			mu.Lock()
			objects[key] = body
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			mu.RLock()
			data, ok := objects[key]
			mu.RUnlock()
			if !ok {
				http.NotFound(w, r)
				return
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(data)
		case http.MethodDelete:
			mu.Lock()
			_, ok := objects[key]
			delete(objects, key)
			mu.Unlock()
			if !ok {
				http.NotFound(w, r)
				return
			}
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer mockS3.Close()

	s3Store, err := veritystream.NewS3Storage(veritystream.S3Config{
		Endpoint:        mockS3.URL,
		Region:          "eu-west-1",
		Bucket:          "verity-bucket",
		AccessKeyID:     "test-access",
		SecretAccessKey: "test-secret",
		KeyPrefix:       "streams",
	})
	if err != nil {
		t.Fatalf("NewS3Storage failed: %v", err)
	}

	ctx := context.Background()

	// 1. Chunked upload + Assemble via S3Storage
	if err := s3Store.SaveChunk(ctx, "s3-up-1", 0, strings.NewReader("Hello ")); err != nil {
		t.Fatalf("S3 SaveChunk 0 failed: %v", err)
	}
	if err := s3Store.SaveChunk(ctx, "s3-up-1", 1, strings.NewReader("S3 World!")); err != nil {
		t.Fatalf("S3 SaveChunk 1 failed: %v", err)
	}

	meta, _, err := s3Store.Assemble(ctx, "s3-up-1", 2, veritystream.FileMetadata{
		ID:          "s3-file-1",
		RoomID:      "cloud-room",
		UploaderID:  "alice",
		FileName:    "cloud.txt",
		ContentType: "text/plain",
	})
	if err != nil {
		t.Fatalf("S3 Assemble failed: %v", err)
	}
	if meta.Size != 15 {
		t.Fatalf("Expected assembled size 15, got %d", meta.Size)
	}

	// 2. OpenStream & verify contents
	rc, loadedMeta, err := s3Store.OpenStream(ctx, "s3-file-1")
	if err != nil {
		t.Fatalf("S3 OpenStream failed: %v", err)
	}
	content, _ := io.ReadAll(rc)
	_ = rc.Close()
	if string(content) != "Hello S3 World!" || loadedMeta.FileName != "cloud.txt" {
		t.Fatalf("Unexpected S3 stream content %q or meta %+v", string(content), loadedMeta)
	}

	// 3. Delete & verify 404 on subsequent OpenStream
	if err := s3Store.Delete(ctx, "s3-file-1"); err != nil {
		t.Fatalf("S3 Delete failed: %v", err)
	}
	if _, _, err := s3Store.OpenStream(ctx, "s3-file-1"); !errors.Is(err, veritystream.ErrFileNotFound) {
		t.Fatalf("Expected ErrFileNotFound after S3 delete, got %v", err)
	}
}

func TestIPFSStorage_ChunkAssembleDirectAndDelete(t *testing.T) {
	var mu sync.RWMutex
	mfsFiles := make(map[string][]byte)
	pinnedCIDs := make(map[string][]byte)

	mockKubo := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer ipfs-secret-token" {
			http.Error(w, "unauthorized ipfs rpc", http.StatusUnauthorized)
			return
		}

		switch r.URL.Path {
		case "/api/v0/files/write":
			arg := r.URL.Query().Get("arg")
			if err := r.ParseMultipartForm(10 << 20); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			f, _, err := r.FormFile("file")
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			data, _ := io.ReadAll(f)
			_ = f.Close()
			mu.Lock()
			mfsFiles[arg] = data
			mu.Unlock()
			w.WriteHeader(http.StatusOK)

		case "/api/v0/files/read":
			arg := r.URL.Query().Get("arg")
			mu.RLock()
			data, ok := mfsFiles[arg]
			mu.RUnlock()
			if !ok {
				http.NotFound(w, r)
				return
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(data)

		case "/api/v0/files/rm":
			arg := r.URL.Query().Get("arg")
			recursive := r.URL.Query().Get("recursive") == "true"
			mu.Lock()
			if recursive {
				for k := range mfsFiles {
					if strings.HasPrefix(k, arg) {
						delete(mfsFiles, k)
					}
				}
			} else {
				delete(mfsFiles, arg)
			}
			mu.Unlock()
			w.WriteHeader(http.StatusOK)

		case "/api/v0/add":
			if err := r.ParseMultipartForm(10 << 20); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			f, header, err := r.FormFile("file")
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			data, _ := io.ReadAll(f)
			_ = f.Close()

			sum := sha256.Sum256(data)
			cid := "bafybeig" + hex.EncodeToString(sum[:16])
			mu.Lock()
			pinnedCIDs[cid] = data
			mu.Unlock()

			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]string{
				"Name": header.Filename,
				"Hash": cid,
				"Size": fmt.Sprintf("%d", len(data)),
			})

		case "/api/v0/cat":
			cid := r.URL.Query().Get("arg")
			mu.RLock()
			data, ok := pinnedCIDs[cid]
			mu.RUnlock()
			if !ok {
				http.NotFound(w, r)
				return
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(data)

		case "/api/v0/pin/rm":
			cid := r.URL.Query().Get("arg")
			mu.Lock()
			_, ok := pinnedCIDs[cid]
			delete(pinnedCIDs, cid)
			mu.Unlock()
			if !ok {
				http.NotFound(w, r)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"Pins":["` + cid + `"]}`))

		default:
			http.NotFound(w, r)
		}
	}))
	defer mockKubo.Close()

	ipfsStore, err := veritystream.NewIPFSStorage(veritystream.IPFSConfig{
		RPCEndpoint: mockKubo.URL,
		GatewayURL:  "https://dweb.link",
		BearerToken: "ipfs-secret-token",
	})
	if err != nil {
		t.Fatalf("NewIPFSStorage failed: %v", err)
	}

	ctx := context.Background()

	// 1. Save chunks into IPFS MFS & assemble into pinned CID
	if err := ipfsStore.SaveChunk(ctx, "ipfs-up-1", 0, strings.NewReader("Decentralized ")); err != nil {
		t.Fatalf("IPFS SaveChunk 0 failed: %v", err)
	}
	if err := ipfsStore.SaveChunk(ctx, "ipfs-up-1", 1, strings.NewReader("VerityStream!")); err != nil {
		t.Fatalf("IPFS SaveChunk 1 failed: %v", err)
	}

	meta, cid, err := ipfsStore.Assemble(ctx, "ipfs-up-1", 2, veritystream.FileMetadata{
		ID:          "ipfs-file-1",
		RoomID:      "web3-room",
		UploaderID:  "satoshi",
		FileName:    "whitepaper.txt",
		ContentType: "text/plain",
	})
	if err != nil {
		t.Fatalf("IPFS Assemble failed: %v", err)
	}
	if cid == "" || meta.CustomMeta["ipfs_cid"] != cid {
		t.Fatalf("Expected CustomMeta[ipfs_cid]=%q, got %+v", cid, meta.CustomMeta)
	}
	if !strings.HasPrefix(meta.CustomMeta["ipfs_gateway_url"], "https://dweb.link/ipfs/bafybeig") {
		t.Fatalf("Unexpected ipfs_gateway_url: %q", meta.CustomMeta["ipfs_gateway_url"])
	}

	// 2. OpenStream & verify content via /api/v0/cat
	rc, loadedMeta, err := ipfsStore.OpenStream(ctx, "ipfs-file-1")
	if err != nil {
		t.Fatalf("IPFS OpenStream failed: %v", err)
	}
	content, _ := io.ReadAll(rc)
	_ = rc.Close()
	if string(content) != "Decentralized VerityStream!" || loadedMeta.CustomMeta["ipfs_cid"] != cid {
		t.Fatalf("Unexpected IPFS content %q or meta %+v", string(content), loadedMeta)
	}

	// 3. Delete (unpin + MFS meta removal) & verify 404
	if err := ipfsStore.Delete(ctx, "ipfs-file-1"); err != nil {
		t.Fatalf("IPFS Delete failed: %v", err)
	}
	if _, _, err := ipfsStore.OpenStream(ctx, "ipfs-file-1"); !errors.Is(err, veritystream.ErrFileNotFound) {
		t.Fatalf("Expected ErrFileNotFound after IPFS unpin/delete, got %v", err)
	}
}

func TestHub_StreamWriterAndPrometheusMetrics(t *testing.T) {
	tmpDir, _ := os.MkdirTemp("", "veritystream_metrics_*")
	defer os.RemoveAll(tmpDir)

	storage, _ := veritystream.NewLocalStorage(tmpDir)
	hub := veritystream.NewHub(storage, veritystream.WithRoomHistorySize(10))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go hub.Run(ctx)

	// 1. Pipe data into StreamWriter using standard io.Copy
	sw := hub.NewStreamWriter("build-room", "stream-writer-1", "ci-runner")
	if _, err := io.Copy(sw, strings.NewReader("Step 1: Compiling...\n")); err != nil {
		t.Fatalf("StreamWriter io.Copy failed: %v", err)
	}
	if _, err := sw.Write([]byte("Step 2: Linking...\n")); err != nil {
		t.Fatalf("StreamWriter Write failed: %v", err)
	}
	if err := sw.Close(); err != nil {
		t.Fatalf("StreamWriter Close failed: %v", err)
	}

	time.Sleep(40 * time.Millisecond)

	hist := hub.RoomHistory("build-room", "")
	if len(hist) != 3 {
		t.Fatalf("Expected 3 stream events in room history (2 tokens + 1 end), got %d", len(hist))
	}
	if hist[0].Type != veritystream.MsgStreamToken || hist[2].Type != veritystream.MsgStreamEnd {
		t.Fatalf("Unexpected event types from StreamWriter: %v, %v", hist[0].Type, hist[2].Type)
	}

	// 2. Verify Prometheus MetricsHandler output
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	rec := httptest.NewRecorder()
	hub.MetricsHandler().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("Expected 200 from MetricsHandler, got %d", rec.Code)
	}
	body := rec.Body.String()
	if !strings.Contains(body, "veritystream_messages_published_total 3") {
		t.Fatalf("Expected veritystream_messages_published_total 3 in metrics output, got:\n%s", body)
	}
}

func TestHub_KVStoreAndHistoryHandler(t *testing.T) {
	tmpDir, _ := os.MkdirTemp("", "veritystream_kvstore_*")
	defer os.RemoveAll(tmpDir)

	storage, _ := veritystream.NewLocalStorage(tmpDir)
	kvStore := veritystream.NewKVStore(veritystream.NewMemoryKVBackend(), "testkv")

	hub := veritystream.NewHub(
		storage,
		veritystream.WithMessageStore(kvStore),
	)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go hub.Run(ctx)

	// 1. Publish a chat message + a 3-chunk LLM stream (which should consolidate into 1 DB row)
	hub.Publish(veritystream.Message{
		ID:         "m-chat-1",
		RoomID:     "db-room",
		SenderID:   "alice",
		SenderName: "Alice",
		Type:       veritystream.MsgText,
		Payload:    json.RawMessage(`"Persisted hello!"`),
	})
	hub.StreamToken("db-room", "llm-99", "assistant", 0, "Part A ", false)
	hub.StreamToken("db-room", "llm-99", "assistant", 1, "Part B ", false)
	hub.StreamToken("db-room", "llm-99", "assistant", 2, "Part C", true)

	time.Sleep(60 * time.Millisecond)

	// 2. Test HistoryHandler GET /history (happy path, auth, IDOR, validation)
	auth := func(r *http.Request, targetRoom string) (veritystream.Identity, bool, error) {
		switch r.Header.Get("Authorization") {
		case "Bearer token-db-room":
			return veritystream.Identity{ClientID: "alice", RoomID: "db-room"}, true, nil
		case "Bearer token-other-room":
			return veritystream.Identity{ClientID: "bob", RoomID: "other-room"}, true, nil
		default:
			return veritystream.Identity{}, false, nil
		}
	}
	histHandler := hub.HistoryHandler(auth)

	// 401 Unauthorized
	req401 := httptest.NewRequest(http.MethodGet, "/history?room=db-room", nil)
	rec401 := httptest.NewRecorder()
	histHandler.ServeHTTP(rec401, req401)
	if rec401.Code != http.StatusUnauthorized {
		t.Fatalf("Expected 401 from HistoryHandler, got %d", rec401.Code)
	}

	// 403 Forbidden (IDOR cross-room query)
	req403 := httptest.NewRequest(http.MethodGet, "/history?room=db-room", nil)
	req403.Header.Set("Authorization", "Bearer token-other-room")
	rec403 := httptest.NewRecorder()
	histHandler.ServeHTTP(rec403, req403)
	if rec403.Code != http.StatusForbidden {
		t.Fatalf("Expected 403 from HistoryHandler cross-room, got %d", rec403.Code)
	}

	// 200 OK — should return 2 records: 1 MsgText + 1 consolidated MsgStreamEnd ("Part A Part B Part C")
	req200 := httptest.NewRequest(http.MethodGet, "/history?room=db-room&limit=10", nil)
	req200.Header.Set("Authorization", "Bearer token-db-room")
	rec200 := httptest.NewRecorder()
	histHandler.ServeHTTP(rec200, req200)
	if rec200.Code != http.StatusOK {
		t.Fatalf("Expected 200 from HistoryHandler, got %d: %s", rec200.Code, rec200.Body.String())
	}

	var history []veritystream.Message
	if err := json.Unmarshal(rec200.Body.Bytes(), &history); err != nil {
		t.Fatal(err)
	}
	if len(history) != 2 {
		t.Fatalf("Expected 2 persisted messages (1 chat + 1 consolidated stream), got %d: %+v", len(history), history)
	}
	var streamPayload veritystream.StreamTokenPayload
	_ = json.Unmarshal(history[1].Payload, &streamPayload)
	if streamPayload.Chunk != "Part A Part B Part C" || !streamPayload.Done {
		t.Fatalf("Expected consolidated stream chunk 'Part A Part B Part C', got %+v", streamPayload)
	}

	// 3. Test FileMetadata persistence via MetadataStore on upload & delete
	fs := veritystream.NewFileServer(hub)
	var b bytes.Buffer
	mw := multipart.NewWriter(&b)
	_ = mw.WriteField("room_id", "db-room")
	fw, _ := mw.CreateFormFile("file", "doc.txt")
	_, _ = fw.Write([]byte("stored file content"))
	_ = mw.Close()

	upReq := httptest.NewRequest(http.MethodPost, "/upload", &b)
	upReq.Header.Set("Content-Type", mw.FormDataContentType())
	upRec := httptest.NewRecorder()
	fs.HandleDirectUpload(upRec, upReq)
	if upRec.Code != http.StatusCreated {
		t.Fatalf("Upload failed: %d", upRec.Code)
	}

	files, err := kvStore.ListRoomFiles(ctx, "db-room", 10)
	if err != nil || len(files) != 1 || files[0].FileName != "doc.txt" {
		t.Fatalf("Expected 1 file metadata persisted in KVStore, got %+v (err=%v)", files, err)
	}

	// 4. DELETE /history clears persisted room history
	reqDel := httptest.NewRequest(http.MethodDelete, "/history?room=db-room", nil)
	reqDel.Header.Set("Authorization", "Bearer token-db-room")
	recDel := httptest.NewRecorder()
	histHandler.ServeHTTP(recDel, reqDel)
	if recDel.Code != http.StatusOK {
		t.Fatalf("Expected 200 on DELETE /history, got %d", recDel.Code)
	}

	remaining, _ := kvStore.ListMessages(ctx, veritystream.HistoryQuery{RoomID: "db-room"})
	if len(remaining) != 0 {
		t.Fatalf("Expected 0 messages after DELETE /history, got %d", len(remaining))
	}
}

// mockSQLDriver implements database/sql/driver in-memory to verify SQLStore across Postgres ($1) and MySQL/SQLite (?) dialects.
type mockSQLState struct {
	mu       sync.RWMutex
	messages [][]driver.Value
	files    [][]driver.Value
	tickets  [][]driver.Value
	queries  []string
}

type mockSQLDriver struct{ state *mockSQLState }
type mockSQLConn struct{ state *mockSQLState }
type mockSQLResult struct{ affected int64 }
type mockSQLRows struct {
	cols []string
	rows [][]driver.Value
	idx  int
}

func (d *mockSQLDriver) Open(string) (driver.Conn, error)  { return &mockSQLConn{state: d.state}, nil }
func (c *mockSQLConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("unused") }
func (c *mockSQLConn) Close() error                        { return nil }
func (c *mockSQLConn) Begin() (driver.Tx, error)           { return nil, errors.New("unused") }
func (mockSQLResult) LastInsertId() (int64, error)         { return 1, nil }
func (r mockSQLResult) RowsAffected() (int64, error)       { return r.affected, nil }
func (r *mockSQLRows) Columns() []string                   { return r.cols }
func (r *mockSQLRows) Close() error                        { return nil }
func (r *mockSQLRows) Next(dest []driver.Value) error {
	if r.idx >= len(r.rows) {
		return io.EOF
	}
	copy(dest, r.rows[r.idx])
	r.idx++
	return nil
}

func (c *mockSQLConn) ExecContext(_ context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	c.state.mu.Lock()
	defer c.state.mu.Unlock()
	c.state.queries = append(c.state.queries, query)

	vals := make([]driver.Value, len(args))
	for i, a := range args {
		vals[i] = a.Value
	}

	switch {
	case strings.HasPrefix(query, "INSERT INTO veritystream_messages"):
		c.state.messages = append(c.state.messages, vals)
	case strings.HasPrefix(query, "DELETE FROM veritystream_messages"):
		room := vals[0]
		filtered := c.state.messages[:0]
		for _, row := range c.state.messages {
			if row[1] != room {
				filtered = append(filtered, row)
			}
		}
		c.state.messages = filtered
	case strings.HasPrefix(query, "INSERT INTO veritystream_files"):
		c.state.files = append(c.state.files, vals)
	case strings.HasPrefix(query, "DELETE FROM veritystream_files"):
		id := vals[0]
		filtered := c.state.files[:0]
		for _, row := range c.state.files {
			if row[0] != id {
				filtered = append(filtered, row)
			}
		}
		c.state.files = filtered
	case strings.HasPrefix(query, "INSERT INTO veritystream_support_tickets"):
		for _, row := range c.state.tickets {
			if fmt.Sprint(row[0]) == fmt.Sprint(vals[0]) {
				return nil, errors.New("UNIQUE constraint failed: veritystream_support_tickets.id")
			}
		}
		c.state.tickets = append(c.state.tickets, vals)
	case strings.HasPrefix(query, "UPDATE veritystream_support_tickets"):
		id := fmt.Sprint(vals[len(vals)-2])
		expectedVersion := vals[len(vals)-1]
		affected := int64(0)
		for i, row := range c.state.tickets {
			if fmt.Sprint(row[0]) == id && fmt.Sprint(row[18]) == fmt.Sprint(expectedVersion) {
				updated := append([]driver.Value{id}, vals[:len(vals)-2]...)
				c.state.tickets[i] = updated
				affected++
				break
			}
		}
		return mockSQLResult{affected: affected}, nil
	case strings.HasPrefix(query, "DELETE FROM veritystream_support_tickets"):
		id := fmt.Sprint(vals[0])
		filtered := c.state.tickets[:0]
		removed := int64(0)
		for _, row := range c.state.tickets {
			if fmt.Sprint(row[0]) == id {
				removed++
				continue
			}
			filtered = append(filtered, row)
		}
		c.state.tickets = filtered
		return mockSQLResult{affected: removed}, nil
	}
	return mockSQLResult{}, nil
}

func (c *mockSQLConn) QueryContext(_ context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	c.state.mu.Lock()
	c.state.queries = append(c.state.queries, query)
	c.state.mu.Unlock()

	c.state.mu.RLock()
	defer c.state.mu.RUnlock()

	if strings.Contains(query, "FROM veritystream_messages") {
		room := args[0].Value
		var matched [][]driver.Value
		for _, row := range c.state.messages {
			if row[1] == room {
				matched = append(matched, row)
			}
		}
		return &mockSQLRows{
			cols: []string{"id", "room_id", "sender_id", "sender_name", "msg_type", "payload", "created_at_ns"},
			rows: matched,
		}, nil
	}

	if strings.Contains(query, "FROM veritystream_files") {
		filterVal := args[0].Value
		byID := strings.Contains(query, "WHERE id =")
		var matched [][]driver.Value
		for _, row := range c.state.files {
			if (byID && row[0] == filterVal) || (!byID && row[1] == filterVal) {
				matched = append(matched, row)
			}
		}
		return &mockSQLRows{
			cols: []string{"id", "room_id", "uploader_id", "file_name", "content_type", "size", "sha256", "custom_meta", "created_at_ns"},
			rows: matched,
		}, nil
	}

	if strings.Contains(query, "FROM veritystream_support_tickets") {
		matched := make([][]driver.Value, 0, len(c.state.tickets))
		for _, row := range c.state.tickets {
			if mockTicketRowMatches(query, args, row) {
				matched = append(matched, row)
			}
		}
		sort.SliceStable(matched, func(i, j int) bool {
			left, right := mockInt64(matched[i][10]), mockInt64(matched[j][10])
			if left == right {
				return fmt.Sprint(matched[i][0]) > fmt.Sprint(matched[j][0])
			}
			return left > right
		})
		if limit, offset, ok := mockTicketPage(query, args); ok {
			if offset >= len(matched) {
				matched = nil
			} else {
				matched = matched[offset:]
			}
			if limit >= 0 && limit < len(matched) {
				matched = matched[:limit]
			}
		}
		return &mockSQLRows{
			cols: []string{"id", "room_id", "tenant_id", "subject", "requester_id", "assignee_id", "status", "priority", "custom_meta", "created_at_ns", "updated_at_ns", "closed_at_ns", "sla_policy_id", "first_response_due_at_ns", "resolution_due_at_ns", "first_responded_at_ns", "escalation_level", "breached_at_ns", "version"},
			rows: matched,
		}, nil
	}
	return &mockSQLRows{}, nil
}

var mockTicketColumns = map[string]int{
	"id": 0, "room_id": 1, "tenant_id": 2, "subject": 3, "requester_id": 4, "assignee_id": 5,
	"status": 6, "priority": 7, "custom_meta": 8, "created_at_ns": 9, "updated_at_ns": 10, "closed_at_ns": 11,
	"sla_policy_id": 12, "first_response_due_at_ns": 13, "resolution_due_at_ns": 14,
	"first_responded_at_ns": 15, "escalation_level": 16, "breached_at_ns": 17, "version": 18,
}

func mockTicketRowMatches(query string, args []driver.NamedValue, row []driver.Value) bool {
	where := mockTicketWhere(query)
	if where == "" {
		return true
	}
	argIdx := 0
	for _, cond := range strings.Split(where, " AND ") {
		if strings.Contains(cond, "LOWER(id) LIKE") {
			if argIdx+3 > len(args) {
				return false
			}
			term := strings.ToLower(strings.Trim(fmt.Sprint(args[argIdx].Value), "%"))
			if !strings.Contains(strings.ToLower(fmt.Sprint(row[0])), term) &&
				!strings.Contains(strings.ToLower(fmt.Sprint(row[3])), term) &&
				!strings.Contains(strings.ToLower(fmt.Sprint(row[4])), term) {
				return false
			}
			argIdx += 3
			continue
		}
		fields := strings.Fields(strings.TrimSpace(cond))
		if len(fields) != 3 {
			continue
		}
		col, ok := mockTicketColumns[fields[0]]
		if !ok || argIdx >= len(args) {
			continue
		}
		if !mockCompare(fields[0], row[col], fields[1], args[argIdx].Value) {
			return false
		}
		argIdx++
	}
	return true
}

func mockTicketWhere(query string) string {
	idx := strings.Index(query, " WHERE ")
	if idx < 0 {
		return ""
	}
	rest := query[idx+len(" WHERE "):]
	for _, marker := range []string{" ORDER BY ", " LIMIT ", " OFFSET "} {
		if end := strings.Index(rest, marker); end >= 0 {
			rest = rest[:end]
		}
	}
	return rest
}

func mockTicketPage(query string, args []driver.NamedValue) (limit, offset int, ok bool) {
	limit, offset, ok = -1, 0, false
	where := mockTicketWhere(query)
	consumed := 0
	if where != "" {
		consumed = strings.Count(where, "=") + strings.Count(where, ">") + 3*strings.Count(where, "(LOWER(id) LIKE")
	}
	if idx := strings.Index(query, " LIMIT "); idx >= 0 && consumed < len(args) {
		limit = int(mockInt64(args[consumed].Value))
		consumed++
		ok = true
	}
	if idx := strings.Index(query, " OFFSET "); idx >= 0 && consumed < len(args) {
		offset = int(mockInt64(args[consumed].Value))
		ok = true
	}
	return limit, offset, ok
}

func mockCompare(columnName string, rowValue driver.Value, operator string, argValue driver.Value) bool {
	if strings.HasSuffix(columnName, "_ns") {
		left, right := mockInt64(rowValue), mockInt64(argValue)
		if operator == ">" {
			return left > right
		}
		return left == right
	}
	left, right := fmt.Sprint(rowValue), fmt.Sprint(argValue)
	if operator == ">" {
		return left > right
	}
	return left == right
}

func mockInt64(v driver.Value) int64 {
	switch n := v.(type) {
	case int64:
		return n
	case int:
		return int64(n)
	case string:
		parsed, _ := strconv.ParseInt(n, 10, 64)
		return parsed
	}
	return 0
}

func TestSQLStore_PostgresMySQLAndSQLiteDialects(t *testing.T) {
	state := &mockSQLState{}
	sql.Register("verity_mock_sql", &mockSQLDriver{state: state})

	db, err := sql.Open("verity_mock_sql", "")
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
		store, err := veritystream.NewSQLStore(veritystream.SQLStoreConfig{
			DB:      db,
			Dialect: dialect,
		})
		if err != nil {
			t.Fatalf("NewSQLStore(%s) failed: %v", dialect, err)
		}

		if err := store.EnsureSchema(ctx); err != nil {
			t.Fatalf("EnsureSchema(%s) failed: %v", dialect, err)
		}

		roomID := "sql-room-" + string(dialect)
		msgID := "sql-msg-" + string(dialect)
		if err := store.SaveMessage(ctx, veritystream.Message{
			ID:         msgID,
			RoomID:     roomID,
			SenderID:   "user-sql",
			SenderName: "SQLUser",
			Type:       veritystream.MsgText,
			Payload:    json.RawMessage(`"hello sql"`),
			CreatedAt:  time.Now().UTC(),
		}); err != nil {
			t.Fatalf("SaveMessage(%s) failed: %v", dialect, err)
		}

		msgs, err := store.ListMessages(ctx, veritystream.HistoryQuery{RoomID: roomID})
		if err != nil || len(msgs) != 1 || msgs[0].ID != msgID {
			t.Fatalf("ListMessages(%s) expected 1 msg, got %+v (err=%v)", dialect, msgs, err)
		}

		fileID := "sql-file-" + string(dialect)
		if err := store.SaveFileMetadata(ctx, veritystream.FileMetadata{
			ID:          fileID,
			RoomID:      roomID,
			UploaderID:  "user-sql",
			FileName:    "schema.sql",
			ContentType: "text/plain",
			Size:        42,
			SHA256:      "abc123",
			CustomMeta:  map[string]string{"dialect": string(dialect)},
		}); err != nil {
			t.Fatalf("SaveFileMetadata(%s) failed: %v", dialect, err)
		}

		fMeta, err := store.GetFileMetadata(ctx, fileID)
		if err != nil || fMeta.CustomMeta["dialect"] != string(dialect) {
			t.Fatalf("GetFileMetadata(%s) failed: %+v (err=%v)", dialect, fMeta, err)
		}

		if err := store.DeleteFileMetadata(ctx, fileID); err != nil {
			t.Fatalf("DeleteFileMetadata(%s) failed: %v", dialect, err)
		}
		if err := store.DeleteRoomHistory(ctx, roomID); err != nil {
			t.Fatalf("DeleteRoomHistory(%s) failed: %v", dialect, err)
		}
	}
}
