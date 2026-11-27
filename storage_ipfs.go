package veritystream

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
)

// IPFSConfig holds configuration for an IPFS / Kubo RPC storage backend.
type IPFSConfig struct {
	// RPCEndpoint is the Kubo/IPFS HTTP RPC base URL (defaults to "http://127.0.0.1:5001").
	RPCEndpoint string
	// GatewayURL is the public or private IPFS HTTP gateway base URL (defaults to "https://ipfs.io").
	GatewayURL string
	// MFSRoot is the Mutable File System (MFS) root path used for chunk staging and metadata (defaults to "/veritystream").
	MFSRoot string
	// BearerToken is an optional Bearer token for authenticated IPFS RPC providers.
	BearerToken string
	// Username and Password provide optional HTTP Basic Auth for hosted IPFS RPC providers (Infura, QuickNode, etc.).
	Username string
	Password string
	// Headers holds any additional custom HTTP headers to attach to RPC calls.
	Headers map[string]string
	// CIDVersion specifies the IPFS CID version (0 or 1; defaults to 1).
	CIDVersion int
	// Pin controls whether added files are pinned on the IPFS node (defaults to true when Pin is nil or true).
	Pin *bool
	// HTTPClient is an optional custom http.Client.
	HTTPClient *http.Client
}

// IPFSStorage implements StorageBackend backed by an IPFS / Kubo RPC node and MFS.
// Uploaded files are content-addressed, pinned, and enriched with CustomMeta["ipfs_cid"]
// and CustomMeta["ipfs_gateway_url"].
type IPFSStorage struct {
	cfg    IPFSConfig
	client *http.Client
	mu     sync.RWMutex
	cache  map[string]FileMetadata
}

// NewIPFSStorage creates a zero-dependency IPFS Kubo RPC StorageBackend.
func NewIPFSStorage(cfg IPFSConfig) (*IPFSStorage, error) {
	if strings.TrimSpace(cfg.RPCEndpoint) == "" {
		cfg.RPCEndpoint = "http://127.0.0.1:5001"
	}
	if strings.TrimSpace(cfg.GatewayURL) == "" {
		cfg.GatewayURL = "https://ipfs.io"
	}
	if strings.TrimSpace(cfg.MFSRoot) == "" {
		cfg.MFSRoot = "/veritystream"
	}
	cfg.RPCEndpoint = strings.TrimRight(cfg.RPCEndpoint, "/")
	cfg.GatewayURL = strings.TrimRight(cfg.GatewayURL, "/")
	cfg.MFSRoot = "/" + strings.Trim(cfg.MFSRoot, "/")
	if cfg.CIDVersion != 0 && cfg.CIDVersion != 1 {
		cfg.CIDVersion = 1
	}

	client := cfg.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: 60 * time.Second}
	}

	return &IPFSStorage{
		cfg:    cfg,
		client: client,
		cache:  make(map[string]FileMetadata),
	}, nil
}

func (s *IPFSStorage) mfsPath(parts ...string) string {
	return s.cfg.MFSRoot + "/" + strings.Join(parts, "/")
}

func (s *IPFSStorage) applyAuth(req *http.Request) {
	if s.cfg.BearerToken != "" {
		req.Header.Set("Authorization", "Bearer "+s.cfg.BearerToken)
	} else if s.cfg.Username != "" || s.cfg.Password != "" {
		req.SetBasicAuth(s.cfg.Username, s.cfg.Password)
	}
	for k, v := range s.cfg.Headers {
		req.Header.Set(k, v)
	}
}

func (s *IPFSStorage) rpcURL(command string, q url.Values) string {
	u := fmt.Sprintf("%s/api/v0/%s", s.cfg.RPCEndpoint, strings.TrimLeft(command, "/"))
	if len(q) > 0 {
		u += "?" + q.Encode()
	}
	return u
}

func (s *IPFSStorage) mfsWrite(ctx context.Context, path string, data []byte) error {
	var body bytes.Buffer
	mw := multipart.NewWriter(&body)
	fw, err := mw.CreateFormFile("file", "data")
	if err != nil {
		return err
	}
	if _, err := fw.Write(data); err != nil {
		return err
	}
	if err := mw.Close(); err != nil {
		return err
	}

	q := url.Values{}
	q.Set("arg", path)
	q.Set("create", "true")
	q.Set("parents", "true")
	q.Set("truncate", "true")

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.rpcURL("files/write", q), &body)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", mw.FormDataContentType())
	s.applyAuth(req)

	resp, err := s.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("ipfs files/write %s failed with status %d", path, resp.StatusCode)
	}
	return nil
}

func (s *IPFSStorage) mfsRead(ctx context.Context, path string) ([]byte, error) {
	q := url.Values{}
	q.Set("arg", path)

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.rpcURL("files/read", q), nil)
	if err != nil {
		return nil, err
	}
	s.applyAuth(req)

	resp, err := s.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusNotFound || resp.StatusCode == http.StatusInternalServerError {
		return nil, ErrFileNotFound
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("ipfs files/read %s failed with status %d", path, resp.StatusCode)
	}
	return io.ReadAll(resp.Body)
}

func (s *IPFSStorage) mfsRemove(ctx context.Context, path string, recursive bool) error {
	q := url.Values{}
	q.Set("arg", path)
	if recursive {
		q.Set("recursive", "true")
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.rpcURL("files/rm", q), nil)
	if err != nil {
		return err
	}
	s.applyAuth(req)

	resp, err := s.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return ErrFileNotFound
	}
	return nil
}

type ipfsAddResponse struct {
	Name string `json:"Name"`
	Hash string `json:"Hash"`
	Size string `json:"Size"`
}

func (s *IPFSStorage) ipfsAdd(ctx context.Context, fileName string, data []byte) (string, error) {
	var body bytes.Buffer
	mw := multipart.NewWriter(&body)
	if fileName == "" {
		fileName = "file"
	}
	fw, err := mw.CreateFormFile("file", fileName)
	if err != nil {
		return "", err
	}
	if _, err := fw.Write(data); err != nil {
		return "", err
	}
	if err := mw.Close(); err != nil {
		return "", err
	}

	shouldPin := true
	if s.cfg.Pin != nil {
		shouldPin = *s.cfg.Pin
	}

	q := url.Values{}
	q.Set("pin", fmt.Sprintf("%t", shouldPin))
	q.Set("cid-version", fmt.Sprintf("%d", s.cfg.CIDVersion))

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.rpcURL("add", q), &body)
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", mw.FormDataContentType())
	s.applyAuth(req)

	resp, err := s.client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", fmt.Errorf("ipfs add failed with status %d", resp.StatusCode)
	}

	var parsed ipfsAddResponse
	if err := json.NewDecoder(resp.Body).Decode(&parsed); err != nil {
		return "", err
	}
	if parsed.Hash == "" {
		return "", errors.New("ipfs add returned empty CID hash")
	}
	return parsed.Hash, nil
}

func (s *IPFSStorage) ipfsCat(ctx context.Context, cid string) ([]byte, error) {
	q := url.Values{}
	q.Set("arg", cid)

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.rpcURL("cat", q), nil)
	if err != nil {
		return nil, err
	}
	s.applyAuth(req)

	resp, err := s.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusNotFound {
		return nil, ErrFileNotFound
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("ipfs cat %s failed with status %d", cid, resp.StatusCode)
	}
	return io.ReadAll(resp.Body)
}

func (s *IPFSStorage) ipfsUnpin(ctx context.Context, cid string) error {
	q := url.Values{}
	q.Set("arg", cid)

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.rpcURL("pin/rm", q), nil)
	if err != nil {
		return err
	}
	s.applyAuth(req)

	resp, err := s.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return ErrFileNotFound
	}
	return nil
}

func (s *IPFSStorage) storeAndEnrich(ctx context.Context, meta FileMetadata, data []byte) (FileMetadata, string, error) {
	cid, err := s.ipfsAdd(ctx, meta.FileName, data)
	if err != nil {
		return meta, "", err
	}

	if meta.CustomMeta == nil {
		meta.CustomMeta = make(map[string]string, 2)
	}
	gatewayURL := fmt.Sprintf("%s/ipfs/%s", s.cfg.GatewayURL, cid)
	meta.CustomMeta["ipfs_cid"] = cid
	meta.CustomMeta["ipfs_gateway_url"] = gatewayURL

	metaBytes, err := json.Marshal(meta)
	if err != nil {
		return meta, "", err
	}
	metaPath := s.mfsPath("meta", meta.ID+".json")
	if err := s.mfsWrite(ctx, metaPath, metaBytes); err != nil {
		return meta, "", err
	}

	s.mu.Lock()
	s.cache[meta.ID] = meta
	s.mu.Unlock()

	return meta, cid, nil
}

// SaveChunk stages a single upload chunk in IPFS MFS under <MFSRoot>/chunks/<uploadID>/<index>.part.
func (s *IPFSStorage) SaveChunk(ctx context.Context, uploadID string, chunkIndex int, r io.Reader) error {
	if err := validateID(uploadID); err != nil {
		return err
	}
	if chunkIndex < 0 || chunkIndex > 100000 {
		return ErrChunkOutOfBounds
	}
	data, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	chunkPath := s.mfsPath("chunks", uploadID, fmt.Sprintf("%08d.part", chunkIndex))
	return s.mfsWrite(ctx, chunkPath, data)
}

// Assemble reads staged chunks from IPFS MFS, validates the SHA-256 checksum, pins the assembled file to IPFS,
// and enriches FileMetadata.CustomMeta with ipfs_cid and ipfs_gateway_url.
func (s *IPFSStorage) Assemble(ctx context.Context, uploadID string, totalChunks int, meta FileMetadata) (FileMetadata, string, error) {
	if err := validateID(uploadID); err != nil {
		return meta, "", err
	}
	if totalChunks <= 0 || totalChunks > 100000 {
		return meta, "", ErrChunkOutOfBounds
	}
	if meta.ID == "" {
		meta.ID = uuid.NewString()
	}
	if err := validateID(meta.ID); err != nil {
		return meta, "", err
	}
	if meta.CreatedAt.IsZero() {
		meta.CreatedAt = time.Now().UTC()
	}

	var assembled bytes.Buffer
	hasher := sha256.New()

	for i := 0; i < totalChunks; i++ {
		chunkPath := s.mfsPath("chunks", uploadID, fmt.Sprintf("%08d.part", i))
		chunkBytes, err := s.mfsRead(ctx, chunkPath)
		if err != nil {
			return meta, "", fmt.Errorf("missing chunk %d: %w", i, err)
		}
		assembled.Write(chunkBytes)
		hasher.Write(chunkBytes)
	}

	calculatedHash := hex.EncodeToString(hasher.Sum(nil))
	if meta.SHA256 != "" && meta.SHA256 != calculatedHash {
		return meta, "", ErrChecksumMismatch
	}

	finalBytes := assembled.Bytes()
	meta.SHA256 = calculatedHash
	meta.Size = int64(len(finalBytes))

	savedMeta, cid, err := s.storeAndEnrich(ctx, meta, finalBytes)
	if err != nil {
		return meta, "", err
	}

	// Best-effort cleanup of MFS chunk staging directory
	_ = s.mfsRemove(ctx, s.mfsPath("chunks", uploadID), true)

	return savedMeta, cid, nil
}

// SaveDirect adds an entire file to IPFS in a single pass and records its CID & metadata.
func (s *IPFSStorage) SaveDirect(ctx context.Context, meta FileMetadata, r io.Reader) (FileMetadata, string, error) {
	if meta.ID == "" {
		meta.ID = uuid.NewString()
	}
	if err := validateID(meta.ID); err != nil {
		return meta, "", err
	}
	if meta.CreatedAt.IsZero() {
		meta.CreatedAt = time.Now().UTC()
	}

	data, err := io.ReadAll(r)
	if err != nil {
		return meta, "", err
	}

	meta.Size = int64(len(data))
	meta.SHA256 = hashSHA256Hex(data)

	return s.storeAndEnrich(ctx, meta, data)
}

func (s *IPFSStorage) resolveMetadata(ctx context.Context, fileID string) (FileMetadata, error) {
	s.mu.RLock()
	cached, ok := s.cache[fileID]
	s.mu.RUnlock()
	if ok {
		return cached, nil
	}

	metaPath := s.mfsPath("meta", fileID+".json")
	metaBytes, err := s.mfsRead(ctx, metaPath)
	if err != nil {
		return FileMetadata{}, ErrFileNotFound
	}
	var meta FileMetadata
	if err := json.Unmarshal(metaBytes, &meta); err != nil {
		return FileMetadata{}, err
	}

	s.mu.Lock()
	s.cache[fileID] = meta
	s.mu.Unlock()
	return meta, nil
}

// OpenStream retrieves the file content by its IPFS CID (resolved from fileID metadata) and returns an io.ReadSeekCloser.
func (s *IPFSStorage) OpenStream(ctx context.Context, fileID string) (io.ReadSeekCloser, FileMetadata, error) {
	if err := validateID(fileID); err != nil {
		return nil, FileMetadata{}, ErrFileNotFound
	}

	meta, err := s.resolveMetadata(ctx, fileID)
	if err != nil {
		return nil, FileMetadata{}, ErrFileNotFound
	}

	cid := meta.CustomMeta["ipfs_cid"]
	if cid == "" {
		return nil, FileMetadata{}, ErrFileNotFound
	}

	data, err := s.ipfsCat(ctx, cid)
	if err != nil {
		return nil, FileMetadata{}, ErrFileNotFound
	}

	return bytesReadSeekCloser{bytes.NewReader(data)}, meta, nil
}

// Delete unpins the file's CID from IPFS and removes its MFS metadata entry.
func (s *IPFSStorage) Delete(ctx context.Context, fileID string) error {
	if err := validateID(fileID); err != nil {
		return ErrFileNotFound
	}

	meta, err := s.resolveMetadata(ctx, fileID)
	if err != nil {
		return ErrFileNotFound
	}

	s.mu.Lock()
	delete(s.cache, fileID)
	s.mu.Unlock()

	_ = s.mfsRemove(ctx, s.mfsPath("meta", fileID+".json"), false)

	if cid := meta.CustomMeta["ipfs_cid"]; cid != "" {
		return s.ipfsUnpin(ctx, cid)
	}
	return nil
}

type ipfsLsEntry struct {
	Name string `json:"Name"`
	Type int    `json:"Type"`
}

type ipfsLsResponse struct {
	Entries []ipfsLsEntry `json:"Entries"`
}

// CleanupStaleUploads implements StaleUploadCleaner by removing staged MFS chunk directories
// under <MFSRoot>/chunks when invoked by the background chunk cleaner.
func (s *IPFSStorage) CleanupStaleUploads(ctx context.Context, maxAge time.Duration) (int, error) {
	if maxAge <= 0 {
		return 0, nil
	}
	chunksRoot := s.mfsPath("chunks")
	q := url.Values{}
	q.Set("arg", chunksRoot)

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.rpcURL("files/ls", q), nil)
	if err != nil {
		return 0, err
	}
	s.applyAuth(req)

	resp, err := s.client.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return 0, nil
	}

	var ls ipfsLsResponse
	if err := json.NewDecoder(resp.Body).Decode(&ls); err != nil {
		return 0, nil
	}

	removed := 0
	for _, entry := range ls.Entries {
		if entry.Name == "" {
			continue
		}
		if err := s.mfsRemove(ctx, s.mfsPath("chunks", entry.Name), true); err == nil {
			removed++
		}
	}
	return removed, nil
}

