package veritystream

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"time"
)

// KVStore implements both MessageStore and MetadataStore on top of any KVBackend
// (Redis, BadgerDB, BoltDB, RocksDB, etcd, DynamoDB, or MemoryKVBackend).
type KVStore struct {
	kv     KVBackend
	prefix string
}

// NewKVStore creates a universal NoSQL/Key-Value MessageStore and MetadataStore.
func NewKVStore(kv KVBackend, keyPrefix string) *KVStore {
	if keyPrefix == "" {
		keyPrefix = "veritystream"
	}
	return &KVStore{
		kv:     kv,
		prefix: keyPrefix,
	}
}

func (s *KVStore) msgKey(roomID string, createdAt time.Time, msgID string) string {
	return fmt.Sprintf("%s:msg:%s:%020d:%s", s.prefix, roomID, createdAt.UTC().UnixNano(), msgID)
}

func (s *KVStore) msgRoomPrefix(roomID string) string {
	return fmt.Sprintf("%s:msg:%s:", s.prefix, roomID)
}

func (s *KVStore) fileKey(fileID string) string {
	return fmt.Sprintf("%s:file:%s", s.prefix, fileID)
}

func (s *KVStore) filePrefix() string {
	return fmt.Sprintf("%s:file:", s.prefix)
}

// SaveMessage persists a message in the underlying KVBackend.
func (s *KVStore) SaveMessage(ctx context.Context, msg Message) error {
	if msg.CreatedAt.IsZero() {
		msg.CreatedAt = time.Now().UTC()
	}
	data, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	return s.kv.Set(ctx, s.msgKey(msg.RoomID, msg.CreatedAt, msg.ID), data)
}

// ListMessages retrieves and filters messages for q.RoomID from the KVBackend.
func (s *KVStore) ListMessages(ctx context.Context, q HistoryQuery) ([]Message, error) {
	entries, err := s.kv.ScanPrefix(ctx, s.msgRoomPrefix(q.RoomID))
	if err != nil {
		return nil, err
	}
	all := make([]Message, 0, len(entries))
	for _, raw := range entries {
		var m Message
		if err := json.Unmarshal(raw, &m); err == nil {
			all = append(all, m)
		}
	}
	return filterAndPaginateMessages(all, q), nil
}

// DeleteRoomHistory removes all messages for roomID from the KVBackend.
func (s *KVStore) DeleteRoomHistory(ctx context.Context, roomID string) error {
	entries, err := s.kv.ScanPrefix(ctx, s.msgRoomPrefix(roomID))
	if err != nil {
		return err
	}
	for k := range entries {
		if err := s.kv.Delete(ctx, k); err != nil {
			return err
		}
	}
	return nil
}

// SaveFileMetadata persists FileMetadata in the KVBackend.
func (s *KVStore) SaveFileMetadata(ctx context.Context, meta FileMetadata) error {
	data, err := json.Marshal(meta)
	if err != nil {
		return err
	}
	return s.kv.Set(ctx, s.fileKey(meta.ID), data)
}

// GetFileMetadata retrieves FileMetadata by ID from the KVBackend.
func (s *KVStore) GetFileMetadata(ctx context.Context, fileID string) (FileMetadata, error) {
	data, err := s.kv.Get(ctx, s.fileKey(fileID))
	if err != nil {
		return FileMetadata{}, ErrFileNotFound
	}
	var meta FileMetadata
	if err := json.Unmarshal(data, &meta); err != nil {
		return FileMetadata{}, err
	}
	return meta, nil
}

// ListRoomFiles lists stored FileMetadata for a room ordered newest first.
func (s *KVStore) ListRoomFiles(ctx context.Context, roomID string, limit int) ([]FileMetadata, error) {
	entries, err := s.kv.ScanPrefix(ctx, s.filePrefix())
	if err != nil {
		return nil, err
	}
	var files []FileMetadata
	for _, raw := range entries {
		var meta FileMetadata
		if err := json.Unmarshal(raw, &meta); err == nil {
			if roomID == "" || meta.RoomID == roomID {
				files = append(files, meta)
			}
		}
	}
	sort.Slice(files, func(i, j int) bool {
		return files[i].CreatedAt.After(files[j].CreatedAt)
	})
	if limit > 0 && len(files) > limit {
		files = files[:limit]
	}
	return files, nil
}

// DeleteFileMetadata removes FileMetadata by ID from the KVBackend.
func (s *KVStore) DeleteFileMetadata(ctx context.Context, fileID string) error {
	return s.kv.Delete(ctx, s.fileKey(fileID))
}
