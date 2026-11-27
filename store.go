package veritystream

import (
	"context"
	"sort"
	"strings"
	"sync"
	"time"
)

// HistoryQuery defines filtering and pagination parameters for querying persisted room messages.
type HistoryQuery struct {
	RoomID  string        `json:"room_id"`
	SinceID string        `json:"since_id,omitempty"`
	Before  time.Time     `json:"before,omitempty"`
	Limit   int           `json:"limit,omitempty"`
	Types   []MessageType `json:"types,omitempty"`
}

// MessageStore defines a universal persistence interface for chat messages and consolidated AI/log streams.
// Implementations can target SQL databases (PostgreSQL, MySQL, SQLite, CockroachDB via SQLStore)
// or NoSQL / Key-Value stores (MongoDB, Redis, DynamoDB, BadgerDB via KVStore or FuncMessageStore).
type MessageStore interface {
	// SaveMessage persists a single message or consolidated token stream.
	SaveMessage(ctx context.Context, msg Message) error
	// ListMessages queries historical messages for a room ordered chronologically (oldest to newest within the page).
	ListMessages(ctx context.Context, q HistoryQuery) ([]Message, error)
	// DeleteRoomHistory deletes all stored messages for a room.
	DeleteRoomHistory(ctx context.Context, roomID string) error
}

// MetadataStore defines a universal database persistence interface for FileMetadata
// so storage backends (LocalStorage, S3Storage, IPFSStorage) or host services can query file records in SQL/NoSQL.
type MetadataStore interface {
	SaveFileMetadata(ctx context.Context, meta FileMetadata) error
	GetFileMetadata(ctx context.Context, fileID string) (FileMetadata, error)
	ListRoomFiles(ctx context.Context, roomID string, limit int) ([]FileMetadata, error)
	DeleteFileMetadata(ctx context.Context, fileID string) error
}

// FuncMessageStore adapts custom closures (e.g. MongoDB collection calls, DynamoDB SDK, Firestore, Prisma/GORM)
// into a MessageStore without requiring dedicated driver dependencies.
type FuncMessageStore struct {
	SaveFunc       func(ctx context.Context, msg Message) error
	ListFunc       func(ctx context.Context, q HistoryQuery) ([]Message, error)
	DeleteRoomFunc func(ctx context.Context, roomID string) error
}

// SaveMessage delegates to SaveFunc if provided.
func (f FuncMessageStore) SaveMessage(ctx context.Context, msg Message) error {
	if f.SaveFunc == nil {
		return nil
	}
	return f.SaveFunc(ctx, msg)
}

// ListMessages delegates to ListFunc if provided.
func (f FuncMessageStore) ListMessages(ctx context.Context, q HistoryQuery) ([]Message, error) {
	if f.ListFunc == nil {
		return nil, nil
	}
	return f.ListFunc(ctx, q)
}

// DeleteRoomHistory delegates to DeleteRoomFunc if provided.
func (f FuncMessageStore) DeleteRoomHistory(ctx context.Context, roomID string) error {
	if f.DeleteRoomFunc == nil {
		return nil
	}
	return f.DeleteRoomFunc(ctx, roomID)
}

// KVBackend abstracts any key-value or document database (Redis, BadgerDB, BoltDB, RocksDB, etcd, TiKV).
type KVBackend interface {
	Set(ctx context.Context, key string, value []byte) error
	Get(ctx context.Context, key string) ([]byte, error)
	Delete(ctx context.Context, key string) error
	// ScanPrefix returns all key-value pairs whose key starts with prefix.
	ScanPrefix(ctx context.Context, prefix string) (map[string][]byte, error)
}

// MemoryKVBackend is a thread-safe in-memory KVBackend implementation for testing or embedded use.
type MemoryKVBackend struct {
	mu   sync.RWMutex
	data map[string][]byte
}

// NewMemoryKVBackend creates an initialized MemoryKVBackend.
func NewMemoryKVBackend() *MemoryKVBackend {
	return &MemoryKVBackend{
		data: make(map[string][]byte),
	}
}

// Set stores a key-value pair in memory.
func (m *MemoryKVBackend) Set(_ context.Context, key string, value []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	cp := make([]byte, len(value))
	copy(cp, value)
	m.data[key] = cp
	return nil
}

// Get retrieves a value by key.
func (m *MemoryKVBackend) Get(_ context.Context, key string) ([]byte, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	v, ok := m.data[key]
	if !ok {
		return nil, ErrFileNotFound
	}
	cp := make([]byte, len(v))
	copy(cp, v)
	return cp, nil
}

// Delete removes a key.
func (m *MemoryKVBackend) Delete(_ context.Context, key string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.data, key)
	return nil
}

// ScanPrefix returns all key-value pairs matching prefix.
func (m *MemoryKVBackend) ScanPrefix(_ context.Context, prefix string) (map[string][]byte, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	res := make(map[string][]byte)
	for k, v := range m.data {
		if strings.HasPrefix(k, prefix) {
			cp := make([]byte, len(v))
			copy(cp, v)
			res[k] = cp
		}
	}
	return res, nil
}

func filterAndPaginateMessages(all []Message, q HistoryQuery) []Message {
	sort.Slice(all, func(i, j int) bool {
		if all[i].CreatedAt.Equal(all[j].CreatedAt) {
			return all[i].ID < all[j].ID
		}
		return all[i].CreatedAt.Before(all[j].CreatedAt)
	})

	typeAllowed := func(t MessageType) bool {
		if len(q.Types) == 0 {
			return true
		}
		for _, allowed := range q.Types {
			if allowed == t {
				return true
			}
		}
		return false
	}

	if q.SinceID != "" {
		for i, m := range all {
			if m.ID == q.SinceID {
				if i+1 < len(all) {
					all = all[i+1:]
				} else {
					all = nil
				}
				break
			}
		}
	}

	filtered := make([]Message, 0, len(all))
	for _, m := range all {
		if !q.Before.IsZero() && !m.CreatedAt.Before(q.Before) {
			continue
		}
		if !typeAllowed(m.Type) {
			continue
		}
		filtered = append(filtered, m)
	}

	if q.Limit > 0 && len(filtered) > q.Limit {
		filtered = filtered[len(filtered)-q.Limit:]
	}
	return filtered
}
