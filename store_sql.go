package veritystream

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

// SQLDialect identifies the SQL placeholder and DDL syntax used by SQLStore.
type SQLDialect string

const (
	// DialectPostgres uses $1, $2 positional placeholders (PostgreSQL, CockroachDB, YugabyteDB).
	DialectPostgres SQLDialect = "postgres"
	// DialectMySQL uses ? positional placeholders (MySQL, MariaDB, TiDB, PlanetScale).
	DialectMySQL SQLDialect = "mysql"
	// DialectSQLite uses ? positional placeholders (SQLite, LibSQL, Turso).
	DialectSQLite SQLDialect = "sqlite"
)

// SQLExecutor matches standard *sql.DB, *sql.Tx, and compatible connection pools.
type SQLExecutor interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// SQLStoreConfig configures a universal SQLStore.
type SQLStoreConfig struct {
	// DB is any *sql.DB, *sql.Tx, or SQLExecutor.
	DB SQLExecutor
	// Dialect specifies the SQL placeholder style (DialectPostgres, DialectMySQL, DialectSQLite). Defaults to DialectPostgres.
	Dialect SQLDialect
	// MessagesTable is the SQL table name for messages (defaults to "veritystream_messages").
	MessagesTable string
	// FilesTable is the SQL table name for file metadata (defaults to "veritystream_files").
	FilesTable string
}

// SQLStore implements both MessageStore and MetadataStore over any standard database/sql database.
type SQLStore struct {
	db            SQLExecutor
	dialect       SQLDialect
	messagesTable string
	filesTable    string
}

// NewSQLStore creates a new SQLStore for PostgreSQL, MySQL/MariaDB, SQLite, or CockroachDB.
func NewSQLStore(cfg SQLStoreConfig) (*SQLStore, error) {
	if cfg.DB == nil {
		return nil, errors.New("veritystream: SQLStoreConfig.DB is required")
	}
	if cfg.Dialect == "" {
		cfg.Dialect = DialectPostgres
	}
	if cfg.MessagesTable == "" {
		cfg.MessagesTable = "veritystream_messages"
	}
	if cfg.FilesTable == "" {
		cfg.FilesTable = "veritystream_files"
	}
	if err := validateID(cfg.MessagesTable); err != nil {
		return nil, fmt.Errorf("invalid MessagesTable identifier: %w", err)
	}
	if err := validateID(cfg.FilesTable); err != nil {
		return nil, fmt.Errorf("invalid FilesTable identifier: %w", err)
	}
	return &SQLStore{
		db:            cfg.DB,
		dialect:       cfg.Dialect,
		messagesTable: cfg.MessagesTable,
		filesTable:    cfg.FilesTable,
	}, nil
}

func sqlPlaceholder(dialect SQLDialect, index int) string {
	if dialect == DialectPostgres {
		return fmt.Sprintf("$%d", index)
	}
	return "?"
}

func (s *SQLStore) placeholder(index int) string {
	return sqlPlaceholder(s.dialect, index)
}

// EnsureSchema creates the messages and files tables and indexes if they do not exist.
func (s *SQLStore) EnsureSchema(ctx context.Context) error {
	msgDDL := fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
		id VARCHAR(128) PRIMARY KEY,
		room_id VARCHAR(128) NOT NULL,
		sender_id VARCHAR(128) NOT NULL,
		sender_name VARCHAR(255) NOT NULL,
		msg_type VARCHAR(64) NOT NULL,
		payload TEXT NOT NULL,
		created_at_ns BIGINT NOT NULL
	)`, s.messagesTable)

	if _, err := s.db.ExecContext(ctx, msgDDL); err != nil {
		return err
	}

	fileDDL := fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
		id VARCHAR(128) PRIMARY KEY,
		room_id VARCHAR(128) NOT NULL,
		uploader_id VARCHAR(128) NOT NULL,
		file_name VARCHAR(512) NOT NULL,
		content_type VARCHAR(255) NOT NULL,
		size BIGINT NOT NULL,
		sha256 VARCHAR(128) NOT NULL,
		custom_meta TEXT NOT NULL,
		created_at_ns BIGINT NOT NULL
	)`, s.filesTable)

	_, err := s.db.ExecContext(ctx, fileDDL)
	return err
}

// SaveMessage inserts or ignores a message record into the configured SQL database.
func (s *SQLStore) SaveMessage(ctx context.Context, msg Message) error {
	if msg.CreatedAt.IsZero() {
		msg.CreatedAt = time.Now().UTC()
	}
	payloadStr := string(msg.Payload)
	if payloadStr == "" {
		payloadStr = "null"
	}

	query := fmt.Sprintf(
		`INSERT INTO %s (id, room_id, sender_id, sender_name, msg_type, payload, created_at_ns) VALUES (%s, %s, %s, %s, %s, %s, %s)`,
		s.messagesTable,
		s.placeholder(1), s.placeholder(2), s.placeholder(3),
		s.placeholder(4), s.placeholder(5), s.placeholder(6), s.placeholder(7),
	)

	_, err := s.db.ExecContext(
		ctx,
		query,
		msg.ID,
		msg.RoomID,
		msg.SenderID,
		msg.SenderName,
		string(msg.Type),
		payloadStr,
		msg.CreatedAt.UTC().UnixNano(),
	)
	return err
}

// ListMessages queries persisted messages for a room ordered chronologically.
func (s *SQLStore) ListMessages(ctx context.Context, q HistoryQuery) ([]Message, error) {
	query := fmt.Sprintf(
		`SELECT id, room_id, sender_id, sender_name, msg_type, payload, created_at_ns FROM %s WHERE room_id = %s ORDER BY created_at_ns ASC`,
		s.messagesTable,
		s.placeholder(1),
	)

	rows, err := s.db.QueryContext(ctx, query, q.RoomID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var all []Message
	for rows.Next() {
		var (
			m           Message
			msgType     string
			payloadStr  string
			createdAtNs int64
		)
		if err := rows.Scan(&m.ID, &m.RoomID, &m.SenderID, &m.SenderName, &msgType, &payloadStr, &createdAtNs); err != nil {
			return nil, err
		}
		m.Type = MessageType(msgType)
		m.Payload = json.RawMessage(payloadStr)
		m.CreatedAt = time.Unix(0, createdAtNs).UTC()
		all = append(all, m)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	return filterAndPaginateMessages(all, q), nil
}

// DeleteRoomHistory deletes all messages for a room from the SQL table.
func (s *SQLStore) DeleteRoomHistory(ctx context.Context, roomID string) error {
	query := fmt.Sprintf(`DELETE FROM %s WHERE room_id = %s`, s.messagesTable, s.placeholder(1))
	_, err := s.db.ExecContext(ctx, query, roomID)
	return err
}

// SaveFileMetadata persists FileMetadata into the SQL files table.
func (s *SQLStore) SaveFileMetadata(ctx context.Context, meta FileMetadata) error {
	if meta.CreatedAt.IsZero() {
		meta.CreatedAt = time.Now().UTC()
	}
	customBytes, err := json.Marshal(meta.CustomMeta)
	if err != nil {
		return err
	}

	query := fmt.Sprintf(
		`INSERT INTO %s (id, room_id, uploader_id, file_name, content_type, size, sha256, custom_meta, created_at_ns) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)`,
		s.filesTable,
		s.placeholder(1), s.placeholder(2), s.placeholder(3),
		s.placeholder(4), s.placeholder(5), s.placeholder(6),
		s.placeholder(7), s.placeholder(8), s.placeholder(9),
	)

	_, err = s.db.ExecContext(
		ctx,
		query,
		meta.ID,
		meta.RoomID,
		meta.UploaderID,
		meta.FileName,
		meta.ContentType,
		meta.Size,
		meta.SHA256,
		string(customBytes),
		meta.CreatedAt.UTC().UnixNano(),
	)
	return err
}

// GetFileMetadata retrieves FileMetadata by ID from the SQL files table.
func (s *SQLStore) GetFileMetadata(ctx context.Context, fileID string) (FileMetadata, error) {
	query := fmt.Sprintf(
		`SELECT id, room_id, uploader_id, file_name, content_type, size, sha256, custom_meta, created_at_ns FROM %s WHERE id = %s`,
		s.filesTable,
		s.placeholder(1),
	)

	rows, err := s.db.QueryContext(ctx, query, fileID)
	if err != nil {
		return FileMetadata{}, err
	}
	defer rows.Close()

	if !rows.Next() {
		return FileMetadata{}, ErrFileNotFound
	}

	var (
		meta        FileMetadata
		customStr   string
		createdAtNs int64
	)
	if err := rows.Scan(
		&meta.ID, &meta.RoomID, &meta.UploaderID, &meta.FileName,
		&meta.ContentType, &meta.Size, &meta.SHA256, &customStr, &createdAtNs,
	); err != nil {
		return FileMetadata{}, err
	}
	if strings.TrimSpace(customStr) != "" && customStr != "null" {
		_ = json.Unmarshal([]byte(customStr), &meta.CustomMeta)
	}
	meta.CreatedAt = time.Unix(0, createdAtNs).UTC()
	return meta, nil
}

// ListRoomFiles lists stored FileMetadata for a room ordered newest first.
func (s *SQLStore) ListRoomFiles(ctx context.Context, roomID string, limit int) ([]FileMetadata, error) {
	query := fmt.Sprintf(
		`SELECT id, room_id, uploader_id, file_name, content_type, size, sha256, custom_meta, created_at_ns FROM %s WHERE room_id = %s ORDER BY created_at_ns DESC`,
		s.filesTable,
		s.placeholder(1),
	)

	rows, err := s.db.QueryContext(ctx, query, roomID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var files []FileMetadata
	for rows.Next() {
		var (
			meta        FileMetadata
			customStr   string
			createdAtNs int64
		)
		if err := rows.Scan(
			&meta.ID, &meta.RoomID, &meta.UploaderID, &meta.FileName,
			&meta.ContentType, &meta.Size, &meta.SHA256, &customStr, &createdAtNs,
		); err != nil {
			return nil, err
		}
		if strings.TrimSpace(customStr) != "" && customStr != "null" {
			_ = json.Unmarshal([]byte(customStr), &meta.CustomMeta)
		}
		meta.CreatedAt = time.Unix(0, createdAtNs).UTC()
		files = append(files, meta)
		if limit > 0 && len(files) >= limit {
			break
		}
	}
	return files, rows.Err()
}

// DeleteFileMetadata removes a FileMetadata record from the SQL files table.
func (s *SQLStore) DeleteFileMetadata(ctx context.Context, fileID string) error {
	query := fmt.Sprintf(`DELETE FROM %s WHERE id = %s`, s.filesTable, s.placeholder(1))
	_, err := s.db.ExecContext(ctx, query, fileID)
	return err
}
