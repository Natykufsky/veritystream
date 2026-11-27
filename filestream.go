package veritystream

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
)

// FileServer coordinates chunk uploads, single-pass uploads, downloads, deletions, and room notifications.
type FileServer struct {
	hub     *Hub
	storage StorageBackend
}

// NewFileServer returns a FileServer instance.
func NewFileServer(hub *Hub) *FileServer {
	return &FileServer{
		hub:     hub,
		storage: hub.Storage(),
	}
}

// sanitizeHeaderString cleans string to avoid HTTP response splitting or header injection.
func sanitizeHeaderString(val string) string {
	val = filepath.Base(val)
	val = strings.ReplaceAll(val, "\r", "")
	val = strings.ReplaceAll(val, "\n", "")
	val = strings.ReplaceAll(val, `"`, "")
	if val == "" || val == "." {
		return "file"
	}
	return val
}

func isSafeInlineContentType(mediaType string) bool {
	switch mediaType {
	case "image/png", "image/jpeg", "image/gif", "image/webp", "image/avif",
		"video/mp4", "video/webm", "video/ogg",
		"audio/mpeg", "audio/ogg", "audio/wav", "audio/webm",
		"application/pdf", "text/plain":
		return true
	default:
		return false
	}
}

func setSafeDownloadHeaders(w http.ResponseWriter, meta FileMetadata) string {
	safeFileName := sanitizeHeaderString(meta.FileName)
	contentType := "application/octet-stream"
	disposition := "attachment"

	if meta.ContentType != "" {
		if mediaType, params, err := mime.ParseMediaType(meta.ContentType); err == nil {
			mediaType = strings.ToLower(mediaType)
			contentType = mime.FormatMediaType(mediaType, params)
			if isSafeInlineContentType(mediaType) {
				disposition = "inline"
			}
		}
	}

	w.Header().Set("Content-Type", contentType)
	w.Header().Set("Content-Disposition", fmt.Sprintf(`%s; filename="%s"`, disposition, safeFileName))
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Content-Security-Policy", "sandbox")
	return safeFileName
}

// writeJSONError responds with a uniform JSON error payload.
func writeJSONError(w http.ResponseWriter, status int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{
		"error": msg,
	})
}

func resolveUploadIdentity(ident Identity, requestedRoom, requestedUploader string) (string, string, bool) {
	if ident.RoomID != "" && requestedRoom != "" && requestedRoom != ident.RoomID {
		return "", "", false
	}
	roomID := ident.RoomID
	if roomID == "" {
		roomID = requestedRoom
	}
	uploaderID := ident.ClientID
	if uploaderID == "" {
		uploaderID = requestedUploader
	}
	return roomID, uploaderID, true
}

// HandleUploadChunk receives a single chunk of a multi-part file upload without custom auth.
func (fs *FileServer) HandleUploadChunk(w http.ResponseWriter, r *http.Request) {
	fs.handleUploadChunk(w, r, nil)
}

func (fs *FileServer) handleUploadChunk(w http.ResponseWriter, r *http.Request, auth AuthorizerFunc) {
	if r.Method != http.MethodPost && r.Method != http.MethodPut {
		writeJSONError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}

	targetRoom := r.URL.Query().Get("room")
	if _, ok := authorizeRequest(auth, r, targetRoom); !ok {
		writeJSONError(w, http.StatusUnauthorized, "unauthorized")
		return
	}

	uploadID := r.URL.Query().Get("upload_id")
	indexStr := r.URL.Query().Get("chunk_index")
	if uploadID == "" || indexStr == "" {
		writeJSONError(w, http.StatusBadRequest, "upload_id and chunk_index required")
		return
	}

	index, err := strconv.Atoi(indexStr)
	if err != nil || index < 0 {
		writeJSONError(w, http.StatusBadRequest, "invalid chunk_index")
		return
	}

	maxChunkSize := fs.hub.Config().MaxChunkSize
	if maxChunkSize <= 0 {
		maxChunkSize = 32 * 1024 * 1024
	}

	r.Body = http.MaxBytesReader(w, r.Body, maxChunkSize)

	if err := fs.storage.SaveChunk(r.Context(), uploadID, index, r.Body); err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			writeJSONError(w, http.StatusRequestEntityTooLarge, "chunk exceeds maximum allowed size")
			return
		}
		if errors.Is(err, ErrInvalidIdentifier) || errors.Is(err, ErrChunkOutOfBounds) {
			writeJSONError(w, http.StatusBadRequest, err.Error())
			return
		}
		writeJSONError(w, http.StatusInternalServerError, "failed to save chunk")
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(`{"status":"chunk_received"}`))
}

// CompleteUploadRequest contains metadata required to assemble chunks into final file.
type CompleteUploadRequest struct {
	UploadID    string            `json:"upload_id"`
	RoomID      string            `json:"room_id"`
	UploaderID  string            `json:"uploader_id"`
	FileName    string            `json:"file_name"`
	ContentType string            `json:"content_type"`
	TotalChunks int               `json:"total_chunks"`
	ExpectedSHA string            `json:"expected_sha256,omitempty"`
	CustomMeta  map[string]string `json:"custom_meta,omitempty"`
}

// HandleCompleteChunkUpload finalizes the chunk assembly and broadcasts a MsgFileShare event without custom auth.
func (fs *FileServer) HandleCompleteChunkUpload(w http.ResponseWriter, r *http.Request) {
	fs.handleCompleteChunkUpload(w, r, nil)
}

func (fs *FileServer) handleCompleteChunkUpload(w http.ResponseWriter, r *http.Request, auth AuthorizerFunc) {
	if r.Method != http.MethodPost {
		writeJSONError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, 64*1024)
	var req CompleteUploadRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			writeJSONError(w, http.StatusRequestEntityTooLarge, "request body too large")
			return
		}
		writeJSONError(w, http.StatusBadRequest, "invalid JSON payload")
		return
	}

	if req.UploadID == "" || req.TotalChunks <= 0 {
		writeJSONError(w, http.StatusBadRequest, "upload_id and total_chunks > 0 required")
		return
	}

	targetRoom := req.RoomID
	if targetRoom == "" {
		targetRoom = r.URL.Query().Get("room")
	}
	ident, ok := authorizeRequest(auth, r, targetRoom)
	if !ok {
		writeJSONError(w, http.StatusUnauthorized, "unauthorized")
		return
	}

	roomID, uploaderID, roomOK := resolveUploadIdentity(ident, req.RoomID, req.UploaderID)
	if !roomOK {
		writeJSONError(w, http.StatusForbidden, "forbidden: room mismatch")
		return
	}

	meta := FileMetadata{
		ID:          uuid.NewString(),
		RoomID:      roomID,
		UploaderID:  uploaderID,
		FileName:    sanitizeHeaderString(req.FileName),
		ContentType: req.ContentType,
		SHA256:      req.ExpectedSHA,
		CreatedAt:   time.Now().UTC(),
		CustomMeta:  req.CustomMeta,
	}

	savedMeta, _, err := fs.storage.Assemble(r.Context(), req.UploadID, req.TotalChunks, meta)
	if err != nil {
		switch {
		case errors.Is(err, ErrInvalidIdentifier), errors.Is(err, ErrChunkOutOfBounds), errors.Is(err, ErrChecksumMismatch):
			writeJSONError(w, http.StatusBadRequest, err.Error())
		case errors.Is(err, os.ErrNotExist):
			writeJSONError(w, http.StatusBadRequest, "missing required upload chunk")
		default:
			writeJSONError(w, http.StatusInternalServerError, "failed to assemble chunks")
		}
		return
	}

	fs.broadcastFileEvent(savedMeta)

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	_ = json.NewEncoder(w).Encode(savedMeta)
}

// HandleDirectUpload handles single-pass multipart form file uploads without custom auth.
func (fs *FileServer) HandleDirectUpload(w http.ResponseWriter, r *http.Request) {
	fs.handleDirectUpload(w, r, nil)
}

func (fs *FileServer) handleDirectUpload(w http.ResponseWriter, r *http.Request, auth AuthorizerFunc) {
	if r.Method != http.MethodPost {
		writeJSONError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}

	maxUploadSize := fs.hub.Config().MaxUploadSize
	if maxUploadSize <= 0 {
		maxUploadSize = 64 * 1024 * 1024
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxUploadSize)

	if err := r.ParseMultipartForm(32 << 20); err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			writeJSONError(w, http.StatusRequestEntityTooLarge, "upload exceeds maximum allowed size")
			return
		}
		writeJSONError(w, http.StatusBadRequest, "failed to parse multipart form")
		return
	}

	file, header, err := r.FormFile("file")
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, "missing 'file' field")
		return
	}
	defer file.Close()

	reqRoom := r.FormValue("room_id")
	if reqRoom == "" {
		reqRoom = r.URL.Query().Get("room")
	}
	ident, ok := authorizeRequest(auth, r, reqRoom)
	if !ok {
		writeJSONError(w, http.StatusUnauthorized, "unauthorized")
		return
	}

	roomID, uploaderID, roomOK := resolveUploadIdentity(ident, reqRoom, r.FormValue("uploader_id"))
	if !roomOK {
		writeJSONError(w, http.StatusForbidden, "forbidden: room mismatch")
		return
	}

	meta := FileMetadata{
		ID:          uuid.NewString(),
		RoomID:      roomID,
		UploaderID:  uploaderID,
		FileName:    sanitizeHeaderString(header.Filename),
		ContentType: header.Header.Get("Content-Type"),
		Size:        header.Size,
		CreatedAt:   time.Now().UTC(),
	}

	savedMeta, _, err := fs.storage.SaveDirect(r.Context(), meta, file)
	if err != nil {
		if errors.Is(err, ErrInvalidIdentifier) {
			writeJSONError(w, http.StatusBadRequest, err.Error())
			return
		}
		writeJSONError(w, http.StatusInternalServerError, "failed to save file")
		return
	}

	fs.broadcastFileEvent(savedMeta)

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	_ = json.NewEncoder(w).Encode(savedMeta)
}

func (fs *FileServer) openAuthorizedFile(w http.ResponseWriter, r *http.Request, auth AuthorizerFunc) (io.ReadSeekCloser, FileMetadata, bool) {
	fileID := r.URL.Query().Get("file_id")
	if fileID == "" {
		writeJSONError(w, http.StatusBadRequest, "file_id required")
		return nil, FileMetadata{}, false
	}

	rc, meta, err := fs.storage.OpenStream(r.Context(), fileID)
	if err != nil {
		writeJSONError(w, http.StatusNotFound, "file not found")
		return nil, FileMetadata{}, false
	}

	ident, ok := authorizeRequest(auth, r, meta.RoomID)
	if !ok {
		_ = rc.Close()
		writeJSONError(w, http.StatusUnauthorized, "unauthorized")
		return nil, FileMetadata{}, false
	}

	if ident.RoomID != "" && meta.RoomID != "" && ident.RoomID != meta.RoomID {
		_ = rc.Close()
		writeJSONError(w, http.StatusForbidden, "forbidden: room mismatch")
		return nil, FileMetadata{}, false
	}

	return rc, meta, true
}

// HandleDownload streams the file back with HTTP Range support without custom auth.
func (fs *FileServer) HandleDownload(w http.ResponseWriter, r *http.Request) {
	fs.handleDownload(w, r, nil)
}

func (fs *FileServer) handleDownload(w http.ResponseWriter, r *http.Request, auth AuthorizerFunc) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		writeJSONError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}

	rc, meta, ok := fs.openAuthorizedFile(w, r, auth)
	if !ok {
		return
	}
	defer rc.Close()

	safeFileName := setSafeDownloadHeaders(w, meta)
	http.ServeContent(w, r, safeFileName, meta.CreatedAt, rc)
}

// HandleDelete removes a stored file by ID without custom auth.
func (fs *FileServer) HandleDelete(w http.ResponseWriter, r *http.Request) {
	fs.handleDelete(w, r, nil)
}

func (fs *FileServer) handleDelete(w http.ResponseWriter, r *http.Request, auth AuthorizerFunc) {
	if r.Method != http.MethodDelete {
		writeJSONError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}

	rc, meta, ok := fs.openAuthorizedFile(w, r, auth)
	if !ok {
		return
	}
	_ = rc.Close()

	if err := fs.storage.Delete(r.Context(), meta.ID); err != nil {
		if errors.Is(err, ErrFileNotFound) || errors.Is(err, os.ErrNotExist) {
			writeJSONError(w, http.StatusNotFound, "file not found")
			return
		}
		writeJSONError(w, http.StatusInternalServerError, "failed to delete file")
		return
	}

	if ms := fs.hub.Config().MetadataStore; ms != nil {
		_ = ms.DeleteFileMetadata(r.Context(), meta.ID)
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(`{"status":"deleted"}`))
}

func (fs *FileServer) broadcastFileEvent(meta FileMetadata) {
	if ms := fs.hub.Config().MetadataStore; ms != nil {
		_ = ms.SaveFileMetadata(context.Background(), meta)
	}
	if meta.RoomID == "" {
		return
	}
	payload, _ := json.Marshal(meta)
	fs.hub.Publish(Message{
		RoomID:    meta.RoomID,
		SenderID:  meta.UploaderID,
		Type:      MsgFileShare,
		Payload:   payload,
		CreatedAt: time.Now().UTC(),
	})
}
