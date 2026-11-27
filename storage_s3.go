package veritystream

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"
)

// S3Config holds configuration for an S3-compatible object storage backend (AWS S3, MinIO, Cloudflare R2).
type S3Config struct {
	Endpoint        string
	Region          string
	Bucket          string
	AccessKeyID     string
	SecretAccessKey string
	KeyPrefix       string
	HTTPClient      *http.Client
}

// S3Storage implements StorageBackend against any S3-compatible REST API using AWS Signature V4.
type S3Storage struct {
	cfg    S3Config
	client *http.Client
}

// NewS3Storage creates a zero-dependency S3-compatible StorageBackend.
func NewS3Storage(cfg S3Config) (*S3Storage, error) {
	if cfg.Endpoint == "" || cfg.Bucket == "" || cfg.AccessKeyID == "" || cfg.SecretAccessKey == "" {
		return nil, errors.New("veritystream: S3 Endpoint, Bucket, AccessKeyID, and SecretAccessKey are required")
	}
	if cfg.Region == "" {
		cfg.Region = "us-east-1"
	}
	cfg.Endpoint = strings.TrimRight(cfg.Endpoint, "/")
	cfg.KeyPrefix = strings.Trim(cfg.KeyPrefix, "/")
	client := cfg.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: 60 * time.Second}
	}
	return &S3Storage{
		cfg:    cfg,
		client: client,
	}, nil
}

func (s *S3Storage) objectKey(parts ...string) string {
	joined := strings.Join(parts, "/")
	if s.cfg.KeyPrefix == "" {
		return joined
	}
	return s.cfg.KeyPrefix + "/" + joined
}

func (s *S3Storage) objectURL(key string) string {
	return fmt.Sprintf("%s/%s/%s", s.cfg.Endpoint, s.cfg.Bucket, strings.TrimLeft(key, "/"))
}

func hmacSHA256(key []byte, data string) []byte {
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(data))
	return mac.Sum(nil)
}

func hashSHA256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func (s *S3Storage) signV4(req *http.Request, payloadHash string, now time.Time) {
	amzDate := now.UTC().Format("20060102T150405Z")
	dateStamp := now.UTC().Format("20060102")

	req.Header.Set("Host", req.URL.Host)
	req.Header.Set("X-Amz-Date", amzDate)
	req.Header.Set("X-Amz-Content-Sha256", payloadHash)

	signedHeaders := []string{"host", "x-amz-content-sha256", "x-amz-date"}
	sort.Strings(signedHeaders)

	var canonicalHeaders strings.Builder
	for _, h := range signedHeaders {
		var val string
		if h == "host" {
			val = req.URL.Host
		} else {
			val = strings.TrimSpace(req.Header.Get(h))
		}
		canonicalHeaders.WriteString(h)
		canonicalHeaders.WriteByte(':')
		canonicalHeaders.WriteString(val)
		canonicalHeaders.WriteByte('\n')
	}

	canonicalURI := req.URL.EscapedPath()
	if canonicalURI == "" {
		canonicalURI = "/"
	}

	canonicalQuery := ""
	if req.URL.RawQuery != "" {
		q, _ := url.ParseQuery(req.URL.RawQuery)
		canonicalQuery = q.Encode()
	}

	 signedHeadersStr := strings.Join(signedHeaders, ";")
	canonicalRequest := strings.Join([]string{
		req.Method,
		canonicalURI,
		canonicalQuery,
		canonicalHeaders.String(),
		signedHeadersStr,
		payloadHash,
	}, "\n")

	credentialScope := fmt.Sprintf("%s/%s/s3/aws4_request", dateStamp, s.cfg.Region)
	stringToSign := strings.Join([]string{
		"AWS4-HMAC-SHA256",
		amzDate,
		credentialScope,
		hashSHA256Hex([]byte(canonicalRequest)),
	}, "\n")

	kDate := hmacSHA256([]byte("AWS4"+s.cfg.SecretAccessKey), dateStamp)
	kRegion := hmacSHA256(kDate, s.cfg.Region)
	kService := hmacSHA256(kRegion, "s3")
	kSigning := hmacSHA256(kService, "aws4_request")
	signature := hex.EncodeToString(hmacSHA256(kSigning, stringToSign))

	authHeader := fmt.Sprintf(
		"AWS4-HMAC-SHA256 Credential=%s/%s, SignedHeaders=%s, Signature=%s",
		s.cfg.AccessKeyID,
		credentialScope,
		signedHeadersStr,
		signature,
	)
	req.Header.Set("Authorization", authHeader)
}

func (s *S3Storage) putObject(ctx context.Context, key string, data []byte, contentType string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, s.objectURL(key), bytes.NewReader(data))
	if err != nil {
		return err
	}
	req.ContentLength = int64(len(data))
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	s.signV4(req, hashSHA256Hex(data), time.Now().UTC())

	resp, err := s.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("s3 put %s failed with status %d", key, resp.StatusCode)
	}
	return nil
}

func (s *S3Storage) getObject(ctx context.Context, key string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.objectURL(key), nil)
	if err != nil {
		return nil, err
	}
	s.signV4(req, hashSHA256Hex(nil), time.Now().UTC())

	resp, err := s.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusNotFound {
		return nil, ErrFileNotFound
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("s3 get %s failed with status %d", key, resp.StatusCode)
	}
	return io.ReadAll(resp.Body)
}

func (s *S3Storage) deleteObject(ctx context.Context, key string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, s.objectURL(key), nil)
	if err != nil {
		return err
	}
	s.signV4(req, hashSHA256Hex(nil), time.Now().UTC())

	resp, err := s.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)

	if resp.StatusCode == http.StatusNotFound {
		return ErrFileNotFound
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("s3 delete %s failed with status %d", key, resp.StatusCode)
	}
	return nil
}

// SaveChunk persists a single upload chunk into S3 under chunks/<uploadID>/<index>.part.
func (s *S3Storage) SaveChunk(ctx context.Context, uploadID string, chunkIndex int, r io.Reader) error {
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
	key := s.objectKey("chunks", uploadID, fmt.Sprintf("%08d.part", chunkIndex))
	return s.putObject(ctx, key, data, "application/octet-stream")
}

// Assemble fetches and stitches uploaded chunks from S3, verifies the SHA-256 checksum, and stores the final object + metadata.
func (s *S3Storage) Assemble(ctx context.Context, uploadID string, totalChunks int, meta FileMetadata) (FileMetadata, string, error) {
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
		chunkKey := s.objectKey("chunks", uploadID, fmt.Sprintf("%08d.part", i))
		chunkBytes, err := s.getObject(ctx, chunkKey)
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

	fileKey := s.objectKey("files", meta.ID)
	if err := s.putObject(ctx, fileKey, finalBytes, meta.ContentType); err != nil {
		return meta, "", err
	}

	metaBytes, err := json.Marshal(meta)
	if err != nil {
		return meta, "", err
	}
	metaKey := s.objectKey("meta", meta.ID+".json")
	if err := s.putObject(ctx, metaKey, metaBytes, "application/json"); err != nil {
		return meta, "", err
	}

	// Best-effort cleanup of chunk objects
	for i := 0; i < totalChunks; i++ {
		chunkKey := s.objectKey("chunks", uploadID, fmt.Sprintf("%08d.part", i))
		_ = s.deleteObject(ctx, chunkKey)
	}

	return meta, fileKey, nil
}

// SaveDirect persists an entire file and its metadata to S3 in a single pass.
func (s *S3Storage) SaveDirect(ctx context.Context, meta FileMetadata, r io.Reader) (FileMetadata, string, error) {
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

	fileKey := s.objectKey("files", meta.ID)
	if err := s.putObject(ctx, fileKey, data, meta.ContentType); err != nil {
		return meta, "", err
	}

	metaBytes, err := json.Marshal(meta)
	if err != nil {
		return meta, "", err
	}
	metaKey := s.objectKey("meta", meta.ID+".json")
	if err := s.putObject(ctx, metaKey, metaBytes, "application/json"); err != nil {
		return meta, "", err
	}

	return meta, fileKey, nil
}

type bytesReadSeekCloser struct {
	*bytes.Reader
}

func (b bytesReadSeekCloser) Close() error { return nil }

// OpenStream retrieves the file and its metadata from S3 as an io.ReadSeekCloser.
func (s *S3Storage) OpenStream(ctx context.Context, fileID string) (io.ReadSeekCloser, FileMetadata, error) {
	if err := validateID(fileID); err != nil {
		return nil, FileMetadata{}, ErrFileNotFound
	}

	metaKey := s.objectKey("meta", fileID+".json")
	metaBytes, err := s.getObject(ctx, metaKey)
	if err != nil {
		return nil, FileMetadata{}, ErrFileNotFound
	}

	var meta FileMetadata
	if err := json.Unmarshal(metaBytes, &meta); err != nil {
		return nil, FileMetadata{}, err
	}

	fileKey := s.objectKey("files", fileID)
	fileBytes, err := s.getObject(ctx, fileKey)
	if err != nil {
		return nil, FileMetadata{}, ErrFileNotFound
	}

	return bytesReadSeekCloser{bytes.NewReader(fileBytes)}, meta, nil
}

// Delete removes both the stored file and its metadata object from S3.
func (s *S3Storage) Delete(ctx context.Context, fileID string) error {
	if err := validateID(fileID); err != nil {
		return ErrFileNotFound
	}
	metaKey := s.objectKey("meta", fileID+".json")
	fileKey := s.objectKey("files", fileID)

	_ = s.deleteObject(ctx, metaKey)
	return s.deleteObject(ctx, fileKey)
}
