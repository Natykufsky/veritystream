package veritystream

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"sync"
	"time"
)

var (
	// ErrSupportIdentityRequired is returned when no authenticated identity is available.
	ErrSupportIdentityRequired = errors.New("veritystream: authenticated identity required")
	// ErrInvalidSupportIdempotencyKey is returned for malformed idempotency keys.
	ErrInvalidSupportIdempotencyKey = errors.New("veritystream: invalid support idempotency key")
)

type supportIdentityContextKey struct{}

// WithSupportIdentity attaches an authenticated identity to a request context.
// Host IAM middleware should call this after validating its session.
func WithSupportIdentity(ctx context.Context, identity Identity) context.Context {
	return context.WithValue(ctx, supportIdentityContextKey{}, identity)
}

// SupportIdentityFromContext resolves the identity attached by WithSupportIdentity.
func SupportIdentityFromContext(ctx context.Context) (Identity, error) {
	identity, ok := ctx.Value(supportIdentityContextKey{}).(Identity)
	if !ok || strings.TrimSpace(identity.ClientID) == "" {
		return Identity{}, ErrSupportIdentityRequired
	}
	return identity, nil
}

// SupportIdentityResolver extracts the authenticated identity for a REST request.
type SupportIdentityResolver func(r *http.Request) (Identity, error)

// SupportRateLimiter gates support REST requests by a caller-derived key.
type SupportRateLimiter interface {
	Allow(ctx context.Context, key string) bool
}

// MemorySupportRateLimiter is a zero-dependency token bucket limiter for support REST routes.
type MemorySupportRateLimiter struct {
	mu      sync.Mutex
	buckets map[string]*supportRateBucket
	limit   float64
	window  time.Duration
	lastGC  time.Time
}

type supportRateBucket struct {
	tokens float64
	last   time.Time
}

// NewMemorySupportRateLimiter creates a limiter allowing limit requests per window per key.
func NewMemorySupportRateLimiter(limit int, window time.Duration) *MemorySupportRateLimiter {
	if limit <= 0 {
		limit = 300
	}
	if window <= 0 {
		window = time.Minute
	}
	return &MemorySupportRateLimiter{
		buckets: make(map[string]*supportRateBucket),
		limit:   float64(limit),
		window:  window,
		lastGC:  time.Now(),
	}
}

// Allow consumes one token for key when available.
func (l *MemorySupportRateLimiter) Allow(_ context.Context, key string) bool {
	if l == nil {
		return true
	}
	now := time.Now()
	l.mu.Lock()
	defer l.mu.Unlock()
	bucket, ok := l.buckets[key]
	if !ok {
		bucket = &supportRateBucket{tokens: l.limit, last: now}
		l.buckets[key] = bucket
	}
	elapsed := now.Sub(bucket.last)
	if elapsed > 0 {
		bucket.tokens += elapsed.Seconds() / l.window.Seconds() * l.limit
		if bucket.tokens > l.limit {
			bucket.tokens = l.limit
		}
		bucket.last = now
	}
	if now.Sub(l.lastGC) >= l.window {
		for id, candidate := range l.buckets {
			if now.Sub(candidate.last) >= l.window {
				delete(l.buckets, id)
			}
		}
		l.lastGC = now
	}
	if bucket.tokens < 1 {
		return false
	}
	bucket.tokens--
	return true
}

// SupportIdempotencyRecord is a cached response for a retried mutating request.
type SupportIdempotencyRecord struct {
	Status    int       `json:"status"`
	Body      []byte    `json:"body"`
	CreatedAt time.Time `json:"created_at"`
}

// SupportIdempotencyStore stores responses for retried support REST mutations.
type SupportIdempotencyStore interface {
	LoadSupportIdempotency(ctx context.Context, scope, key string) (SupportIdempotencyRecord, bool, error)
	SaveSupportIdempotency(ctx context.Context, scope, key string, record SupportIdempotencyRecord) error
}

// MemorySupportIdempotencyStore is a thread-safe in-memory idempotency store.
type MemorySupportIdempotencyStore struct {
	mu      sync.RWMutex
	records map[string]SupportIdempotencyRecord
	ttl     time.Duration
}

// NewMemorySupportIdempotencyStore creates an idempotency store with the supplied retention.
func NewMemorySupportIdempotencyStore(ttl time.Duration) *MemorySupportIdempotencyStore {
	if ttl <= 0 {
		ttl = 10 * time.Minute
	}
	return &MemorySupportIdempotencyStore{
		records: make(map[string]SupportIdempotencyRecord),
		ttl:     ttl,
	}
}

func supportIdempotencyScope(scope, key string) string {
	return scope + "|" + key
}

// LoadSupportIdempotency returns a cached response when present and unexpired.
func (s *MemorySupportIdempotencyStore) LoadSupportIdempotency(_ context.Context, scope, key string) (SupportIdempotencyRecord, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cleanupLocked(time.Now())
	record, ok := s.records[supportIdempotencyScope(scope, key)]
	if !ok {
		return SupportIdempotencyRecord{}, false, nil
	}
	return cloneSupportIdempotencyRecord(record), true, nil
}

// SaveSupportIdempotency caches a mutating response for retries.
func (s *MemorySupportIdempotencyStore) SaveSupportIdempotency(_ context.Context, scope, key string, record SupportIdempotencyRecord) error {
	if err := validateID(key); err != nil {
		return ErrInvalidSupportIdempotencyKey
	}
	if record.Status < 200 || record.Status > 299 {
		return errors.New("veritystream: only successful responses are idempotent")
	}
	if record.CreatedAt.IsZero() {
		record.CreatedAt = time.Now().UTC()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cleanupLocked(time.Now())
	s.records[supportIdempotencyScope(scope, key)] = cloneSupportIdempotencyRecord(record)
	return nil
}

func (s *MemorySupportIdempotencyStore) cleanupLocked(now time.Time) {
	for key, record := range s.records {
		if now.Sub(record.CreatedAt) >= s.ttl {
			delete(s.records, key)
		}
	}
}

func cloneSupportIdempotencyRecord(record SupportIdempotencyRecord) SupportIdempotencyRecord {
	record.Body = append([]byte(nil), record.Body...)
	return record
}
