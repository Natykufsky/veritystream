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

const (
	meetingRoomsTable        = "veritystream_meeting_rooms"
	meetingParticipantsTable = "veritystream_meeting_participants"
	meetingRecordingsTable   = "veritystream_meeting_recordings"
	meetingSegmentsTable     = "veritystream_meeting_segments"
	meetingEventsTable       = "veritystream_meeting_events"
)

const (
	meetingRoomColumns        = "id, tenant_id, name, host_id, presenter_id, status, version, created_at_ns, ended_at_ns"
	meetingParticipantColumns = "id, room_id, user_id, display_name, role, muted, hand_raised, joined_at_ns, left_at_ns"
	meetingRecordingColumns   = "id, room_id, started_by, status, segment_count, started_at_ns, stopped_at_ns"
	meetingSegmentColumns     = "id, recording_id, file_id, content_type, duration_ms, created_at_ns"
	meetingEventColumns       = "id, room_id, actor_id, type, detail, created_at_ns"
)

var _ MeetingStore = (*SQLMeetingStore)(nil)

// SQLMeetingStore implements MeetingStore over a standard database/sql connection.
type SQLMeetingStore struct {
	db      *sql.DB
	dialect SQLDialect
}

// NewSQLMeetingStore creates a meeting store using PostgreSQL-style placeholders.
func NewSQLMeetingStore(db *sql.DB) (*SQLMeetingStore, error) {
	return NewSQLMeetingStoreWithDialect(db, DialectPostgres)
}

// NewSQLMeetingStoreWithDialect creates a meeting store for a specific SQL dialect.
func NewSQLMeetingStoreWithDialect(db *sql.DB, dialect SQLDialect) (*SQLMeetingStore, error) {
	if db == nil {
		return nil, errors.New("veritystream: SQLMeetingStore requires a database")
	}
	if dialect == "" {
		dialect = DialectPostgres
	}
	switch dialect {
	case DialectPostgres, DialectMySQL, DialectSQLite:
	default:
		return nil, fmt.Errorf("veritystream: unsupported meeting SQL dialect %q", dialect)
	}
	return &SQLMeetingStore{db: db, dialect: dialect}, nil
}

// EnsureSchema creates the meeting tables and indexes if they do not exist.
func (s *SQLMeetingStore) EnsureSchema(ctx context.Context) error {
	statements := []string{
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
			id VARCHAR(128) PRIMARY KEY,
			tenant_id VARCHAR(128) NOT NULL DEFAULT '',
			name VARCHAR(512) NOT NULL,
			host_id VARCHAR(128) NOT NULL,
			presenter_id VARCHAR(128) NOT NULL DEFAULT '',
			status VARCHAR(32) NOT NULL,
			version BIGINT NOT NULL DEFAULT 1,
			created_at_ns BIGINT NOT NULL,
			ended_at_ns BIGINT NOT NULL DEFAULT 0
		)`, meetingRoomsTable),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
			id VARCHAR(128) PRIMARY KEY,
			room_id VARCHAR(128) NOT NULL,
			user_id VARCHAR(128) NOT NULL,
			display_name VARCHAR(512) NOT NULL,
			role VARCHAR(32) NOT NULL,
			muted INTEGER NOT NULL DEFAULT 0,
			hand_raised INTEGER NOT NULL DEFAULT 0,
			joined_at_ns BIGINT NOT NULL,
			left_at_ns BIGINT NOT NULL DEFAULT 0
		)`, meetingParticipantsTable),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
			id VARCHAR(128) PRIMARY KEY,
			room_id VARCHAR(128) NOT NULL,
			started_by VARCHAR(128) NOT NULL,
			status VARCHAR(32) NOT NULL,
			segment_count INTEGER NOT NULL DEFAULT 0,
			started_at_ns BIGINT NOT NULL,
			stopped_at_ns BIGINT NOT NULL DEFAULT 0
		)`, meetingRecordingsTable),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
			id VARCHAR(128) PRIMARY KEY,
			recording_id VARCHAR(128) NOT NULL,
			file_id VARCHAR(128) NOT NULL,
			content_type VARCHAR(128) NOT NULL,
			duration_ms BIGINT NOT NULL,
			created_at_ns BIGINT NOT NULL
		)`, meetingSegmentsTable),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
			id VARCHAR(128) PRIMARY KEY,
			room_id VARCHAR(128) NOT NULL,
			actor_id VARCHAR(128) NOT NULL,
			type VARCHAR(64) NOT NULL,
			detail TEXT NOT NULL,
			created_at_ns BIGINT NOT NULL
		)`, meetingEventsTable),
		fmt.Sprintf(`CREATE INDEX IF NOT EXISTS %s ON %s (tenant_id, status, created_at_ns)`,
			meetingRoomsTable+"_tenant_status", meetingRoomsTable),
		fmt.Sprintf(`CREATE INDEX IF NOT EXISTS %s ON %s (host_id)`, meetingRoomsTable+"_host", meetingRoomsTable),
		fmt.Sprintf(`CREATE INDEX IF NOT EXISTS %s ON %s (room_id, joined_at_ns)`,
			meetingParticipantsTable+"_room", meetingParticipantsTable),
		fmt.Sprintf(`CREATE INDEX IF NOT EXISTS %s ON %s (room_id, started_at_ns)`,
			meetingRecordingsTable+"_room", meetingRecordingsTable),
		fmt.Sprintf(`CREATE INDEX IF NOT EXISTS %s ON %s (recording_id, created_at_ns)`,
			meetingSegmentsTable+"_recording", meetingSegmentsTable),
		fmt.Sprintf(`CREATE INDEX IF NOT EXISTS %s ON %s (room_id, created_at_ns)`,
			meetingEventsTable+"_room", meetingEventsTable),
	}
	for _, statement := range statements {
		isIndex := strings.HasPrefix(statement, "CREATE INDEX")
		if s.dialect == DialectMySQL && strings.HasPrefix(statement, "CREATE INDEX IF NOT EXISTS") {
			statement = strings.Replace(statement, "CREATE INDEX IF NOT EXISTS", "CREATE INDEX", 1)
		}
		if _, err := s.db.ExecContext(ctx, statement); err != nil {
			if isIndex && isIndexExistsError(err) {
				continue
			}
			return fmt.Errorf("veritystream: ensure meeting schema: %w", err)
		}
	}
	return nil
}

// CreateMeetingRoom inserts a new room. Duplicate IDs map to ErrMeetingConflict.
func (s *SQLMeetingStore) CreateMeetingRoom(ctx context.Context, room MeetingRoom) (MeetingRoom, error) {
	id, err := meetingStoreID(room.ID)
	if err != nil {
		return MeetingRoom{}, err
	}
	tenantID, err := meetingStoreTenant(room.TenantID)
	if err != nil {
		return MeetingRoom{}, err
	}
	stored := cloneMeetingRoom(room)
	stored.ID = id
	stored.TenantID = tenantID
	if stored.Status == "" {
		stored.Status = MeetingRoomActive
	}
	if stored.Version <= 0 {
		stored.Version = 1
	}
	query := fmt.Sprintf(`INSERT INTO %s (%s) VALUES (%s)`, meetingRoomsTable, meetingRoomColumns, s.placeholders(9))
	if _, err := s.db.ExecContext(ctx, query, meetingRoomArgs(stored)...); err != nil {
		return MeetingRoom{}, meetingStoreOpError("create meeting room", err)
	}
	return cloneMeetingRoom(stored), nil
}

// GetMeetingRoom returns a room by ID.
func (s *SQLMeetingStore) GetMeetingRoom(ctx context.Context, id string) (MeetingRoom, error) {
	id = normalizeMeetingIdentifier(id)
	if !validMeetingIdentifier(id) {
		return MeetingRoom{}, ErrMeetingRoomNotFound
	}
	query := fmt.Sprintf(`SELECT %s FROM %s WHERE id = %s`, meetingRoomColumns, meetingRoomsTable, s.placeholder(1))
	room, err := scanMeetingRoom(s.db.QueryRowContext(ctx, query, id))
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return MeetingRoom{}, ErrMeetingRoomNotFound
		}
		return MeetingRoom{}, fmt.Errorf("veritystream: get meeting room: %w", err)
	}
	return room, nil
}

// ListMeetingRooms returns tenant/status-filtered rooms, newest first.
func (s *SQLMeetingStore) ListMeetingRooms(ctx context.Context, q MeetingRoomQuery) ([]MeetingRoom, error) {
	tenantID, err := meetingStoreTenant(q.TenantID)
	if err != nil {
		return nil, err
	}
	conditions := make([]string, 0, 2)
	args := make([]any, 0, 4)
	if tenantID != "" {
		conditions = append(conditions, fmt.Sprintf(`tenant_id = %s`, s.placeholder(len(args)+1)))
		args = append(args, tenantID)
	}
	if q.Status != "" {
		conditions = append(conditions, fmt.Sprintf(`status = %s`, s.placeholder(len(args)+1)))
		args = append(args, string(q.Status))
	}
	query := fmt.Sprintf(`SELECT %s FROM %s`, meetingRoomColumns, meetingRoomsTable)
	if len(conditions) > 0 {
		query += ` WHERE ` + strings.Join(conditions, ` AND `)
	}
	query += ` ORDER BY created_at_ns DESC, id DESC`
	limit := q.Limit
	if limit < 0 {
		limit = 0
	}
	if limit > MaxMeetingPageSize {
		limit = MaxMeetingPageSize
	}
	offset := q.Offset
	if offset < 0 {
		offset = 0
	}
	if limit > 0 {
		query += fmt.Sprintf(` LIMIT %s`, s.placeholder(len(args)+1))
		args = append(args, limit)
	}
	if offset > 0 {
		query += fmt.Sprintf(` OFFSET %s`, s.placeholder(len(args)+1))
		args = append(args, offset)
	}
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("veritystream: list meeting rooms: %w", err)
	}
	return scanMeetingRooms(rows)
}

// UpdateMeetingRoom replaces a room only when its version still matches.
func (s *SQLMeetingStore) UpdateMeetingRoom(ctx context.Context, room MeetingRoom) (MeetingRoom, error) {
	id, err := meetingStoreID(room.ID)
	if err != nil {
		return MeetingRoom{}, err
	}
	tenantID, err := meetingStoreTenant(room.TenantID)
	if err != nil {
		return MeetingRoom{}, err
	}
	stored := cloneMeetingRoom(room)
	stored.ID = id
	stored.TenantID = tenantID
	if stored.Status == "" {
		stored.Status = MeetingRoomActive
	}
	query := fmt.Sprintf(
		`UPDATE %s SET name = %s, host_id = %s, presenter_id = %s, status = %s, ended_at_ns = %s WHERE id = %s AND version = %s`,
		meetingRoomsTable, s.placeholder(1), s.placeholder(2), s.placeholder(3), s.placeholder(4),
		s.placeholder(5), s.placeholder(6), s.placeholder(7),
	)
	result, err := s.db.ExecContext(ctx, query,
		stored.Name, stored.HostID, stored.PresenterID, string(stored.Status),
		meetingTimePointerNano(stored.EndedAt), stored.ID, stored.Version,
	)
	if err != nil {
		return MeetingRoom{}, meetingStoreOpError("update meeting room", err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return MeetingRoom{}, fmt.Errorf("veritystream: update meeting room: %w", err)
	}
	if affected == 0 {
		return MeetingRoom{}, ErrMeetingConflict
	}
	stored.Version++
	return cloneMeetingRoom(stored), nil
}

// UpsertMeetingParticipant creates or replaces a connection-scoped participant.
func (s *SQLMeetingStore) UpsertMeetingParticipant(ctx context.Context, participant MeetingParticipant) (MeetingParticipant, error) {
	id, err := meetingStoreID(participant.ID)
	if err != nil {
		return MeetingParticipant{}, err
	}
	roomID, err := meetingStoreID(participant.RoomID)
	if err != nil {
		return MeetingParticipant{}, err
	}
	userID, err := meetingStoreTenant(participant.UserID)
	if err != nil {
		return MeetingParticipant{}, err
	}
	stored := cloneMeetingParticipant(participant)
	stored.ID = id
	stored.RoomID = roomID
	stored.UserID = userID
	args := meetingParticipantArgs(stored)
	columns := "id, room_id, user_id, display_name, role, muted, hand_raised, joined_at_ns, left_at_ns"
	values := s.placeholders(len(args))
	var query string
	switch s.dialect {
	case DialectMySQL:
		query = fmt.Sprintf(`INSERT INTO %s (%s) VALUES (%s) ON DUPLICATE KEY UPDATE %s`,
			meetingParticipantsTable, columns, values, meetingParticipantUpsertAssignments(s.dialect))
	case DialectSQLite:
		query = fmt.Sprintf(`INSERT INTO %s (%s) VALUES (%s) ON CONFLICT (id) DO UPDATE SET %s`,
			meetingParticipantsTable, columns, values, meetingParticipantUpsertAssignments(s.dialect))
	default:
		query = fmt.Sprintf(`INSERT INTO %s (%s) VALUES (%s) ON CONFLICT (id) DO UPDATE SET %s`,
			meetingParticipantsTable, columns, values, meetingParticipantUpsertAssignments(s.dialect))
	}
	if _, err := s.db.ExecContext(ctx, query, args...); err != nil {
		return MeetingParticipant{}, meetingStoreOpError("upsert meeting participant", err)
	}
	return cloneMeetingParticipant(stored), nil
}

// ListMeetingParticipants returns participants for a room in join order.
func (s *SQLMeetingStore) ListMeetingParticipants(ctx context.Context, roomID string) ([]MeetingParticipant, error) {
	roomID = normalizeMeetingIdentifier(roomID)
	query := fmt.Sprintf(`SELECT %s FROM %s WHERE room_id = %s ORDER BY joined_at_ns, id`,
		meetingParticipantColumns, meetingParticipantsTable, s.placeholder(1))
	rows, err := s.db.QueryContext(ctx, query, roomID)
	if err != nil {
		return nil, fmt.Errorf("veritystream: list meeting participants: %w", err)
	}
	return scanMeetingParticipants(rows)
}

// CreateMeetingRecording inserts recording metadata.
func (s *SQLMeetingStore) CreateMeetingRecording(ctx context.Context, recording MeetingRecording) (MeetingRecording, error) {
	id, err := meetingStoreID(recording.ID)
	if err != nil {
		return MeetingRecording{}, err
	}
	roomID, err := meetingStoreID(recording.RoomID)
	if err != nil {
		return MeetingRecording{}, err
	}
	startedBy, err := meetingStoreTenant(recording.StartedBy)
	if err != nil {
		return MeetingRecording{}, err
	}
	stored := cloneMeetingRecording(recording)
	stored.ID = id
	stored.RoomID = roomID
	stored.StartedBy = startedBy
	if stored.Status == "" {
		stored.Status = MeetingRecordingActive
	}
	if stored.SegmentCount < 0 {
		stored.SegmentCount = 0
	}
	query := fmt.Sprintf(`INSERT INTO %s (%s) VALUES (%s)`, meetingRecordingsTable, meetingRecordingColumns, s.placeholders(7))
	if _, err := s.db.ExecContext(ctx, query, meetingRecordingArgs(stored)...); err != nil {
		return MeetingRecording{}, meetingStoreOpError("create meeting recording", err)
	}
	return cloneMeetingRecording(stored), nil
}

// GetMeetingRecording returns recording metadata by ID.
func (s *SQLMeetingStore) GetMeetingRecording(ctx context.Context, id string) (MeetingRecording, error) {
	id = normalizeMeetingIdentifier(id)
	if !validMeetingIdentifier(id) {
		return MeetingRecording{}, ErrMeetingRecordingNotFound
	}
	query := fmt.Sprintf(`SELECT %s FROM %s WHERE id = %s`, meetingRecordingColumns, meetingRecordingsTable, s.placeholder(1))
	recording, err := scanMeetingRecording(s.db.QueryRowContext(ctx, query, id))
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return MeetingRecording{}, ErrMeetingRecordingNotFound
		}
		return MeetingRecording{}, fmt.Errorf("veritystream: get meeting recording: %w", err)
	}
	return recording, nil
}

// ListMeetingRecordings returns recordings for a room, newest first.
func (s *SQLMeetingStore) ListMeetingRecordings(ctx context.Context, roomID string) ([]MeetingRecording, error) {
	roomID = normalizeMeetingIdentifier(roomID)
	query := fmt.Sprintf(`SELECT %s FROM %s WHERE room_id = %s ORDER BY started_at_ns DESC, id DESC`,
		meetingRecordingColumns, meetingRecordingsTable, s.placeholder(1))
	rows, err := s.db.QueryContext(ctx, query, roomID)
	if err != nil {
		return nil, fmt.Errorf("veritystream: list meeting recordings: %w", err)
	}
	return scanMeetingRecordings(rows)
}

// UpdateMeetingRecording replaces an existing recording.
func (s *SQLMeetingStore) UpdateMeetingRecording(ctx context.Context, recording MeetingRecording) (MeetingRecording, error) {
	id, err := meetingStoreID(recording.ID)
	if err != nil {
		return MeetingRecording{}, err
	}
	roomID, err := meetingStoreID(recording.RoomID)
	if err != nil {
		return MeetingRecording{}, err
	}
	startedBy, err := meetingStoreTenant(recording.StartedBy)
	if err != nil {
		return MeetingRecording{}, err
	}
	stored := cloneMeetingRecording(recording)
	stored.ID = id
	stored.RoomID = roomID
	stored.StartedBy = startedBy
	if stored.Status == "" {
		stored.Status = MeetingRecordingActive
	}
	if stored.SegmentCount < 0 {
		stored.SegmentCount = 0
	}
	query := fmt.Sprintf(`UPDATE %s SET room_id = %s, started_by = %s, status = %s, segment_count = %s, stopped_at_ns = %s WHERE id = %s`,
		meetingRecordingsTable, s.placeholder(1), s.placeholder(2), s.placeholder(3), s.placeholder(4),
		s.placeholder(5), s.placeholder(6),
	)
	result, err := s.db.ExecContext(ctx, query,
		stored.RoomID, stored.StartedBy, string(stored.Status), stored.SegmentCount,
		meetingTimePointerNano(stored.StoppedAt), stored.ID,
	)
	if err != nil {
		return MeetingRecording{}, meetingStoreOpError("update meeting recording", err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return MeetingRecording{}, fmt.Errorf("veritystream: update meeting recording: %w", err)
	}
	if affected == 0 {
		return MeetingRecording{}, ErrMeetingRecordingNotFound
	}
	return cloneMeetingRecording(stored), nil
}

// AddMeetingSegment stores a media segment and increments its recording's count.
func (s *SQLMeetingStore) AddMeetingSegment(ctx context.Context, segment MeetingRecordingSegment) (MeetingRecordingSegment, error) {
	id, err := meetingStoreID(segment.ID)
	if err != nil {
		return MeetingRecordingSegment{}, err
	}
	recordingID, err := meetingStoreID(segment.RecordingID)
	if err != nil {
		return MeetingRecordingSegment{}, err
	}
	fileID, err := meetingStoreID(segment.FileID)
	if err != nil {
		return MeetingRecordingSegment{}, err
	}
	stored := segment
	stored.ID = id
	stored.RecordingID = recordingID
	stored.FileID = fileID
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return MeetingRecordingSegment{}, meetingStoreOpError("begin add meeting segment", err)
	}
	defer func() { _ = tx.Rollback() }()
	query := fmt.Sprintf(`INSERT INTO %s (%s) VALUES (%s)`,
		meetingSegmentsTable, meetingSegmentColumns, s.placeholders(6))
	if _, err := tx.ExecContext(ctx, query,
		stored.ID, stored.RecordingID, stored.FileID, stored.ContentType, stored.DurationMS, unixNanoOrZero(stored.CreatedAt),
	); err != nil {
		return MeetingRecordingSegment{}, meetingStoreOpError("add meeting segment", err)
	}
	countQuery := fmt.Sprintf(`UPDATE %s SET segment_count = segment_count + 1 WHERE id = %s`,
		meetingRecordingsTable, s.placeholder(1))
	result, err := tx.ExecContext(ctx, countQuery, stored.RecordingID)
	if err != nil {
		return MeetingRecordingSegment{}, meetingStoreOpError("increment meeting segment count", err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return MeetingRecordingSegment{}, fmt.Errorf("veritystream: increment meeting segment count: %w", err)
	}
	if affected == 0 {
		return MeetingRecordingSegment{}, ErrMeetingRecordingNotFound
	}
	if err := tx.Commit(); err != nil {
		return MeetingRecordingSegment{}, meetingStoreOpError("commit add meeting segment", err)
	}
	return stored, nil
}

// ListMeetingSegments returns segments for a recording in creation order.
func (s *SQLMeetingStore) ListMeetingSegments(ctx context.Context, recordingID string) ([]MeetingRecordingSegment, error) {
	recordingID = normalizeMeetingIdentifier(recordingID)
	query := fmt.Sprintf(`SELECT %s FROM %s WHERE recording_id = %s ORDER BY created_at_ns, id`,
		meetingSegmentColumns, meetingSegmentsTable, s.placeholder(1))
	rows, err := s.db.QueryContext(ctx, query, recordingID)
	if err != nil {
		return nil, fmt.Errorf("veritystream: list meeting segments: %w", err)
	}
	return scanMeetingSegments(rows)
}

// AppendMeetingEvent stores an immutable auditable event.
func (s *SQLMeetingStore) AppendMeetingEvent(ctx context.Context, event MeetingEvent) (MeetingEvent, error) {
	id, err := meetingStoreID(event.ID)
	if err != nil {
		return MeetingEvent{}, err
	}
	roomID, err := meetingStoreID(event.RoomID)
	if err != nil {
		return MeetingEvent{}, err
	}
	actorID, err := meetingStoreTenant(event.ActorID)
	if err != nil {
		return MeetingEvent{}, err
	}
	stored := cloneMeetingEvent(event)
	stored.ID = id
	stored.RoomID = roomID
	stored.ActorID = actorID
	if len(stored.Detail) == 0 {
		stored.Detail = json.RawMessage(`{}`)
	}
	if !json.Valid(stored.Detail) {
		return MeetingEvent{}, fmt.Errorf("%w: invalid meeting event detail", ErrMeetingInvalidRequest)
	}
	query := fmt.Sprintf(`INSERT INTO %s (%s) VALUES (%s)`,
		meetingEventsTable, meetingEventColumns, s.placeholders(6))
	if _, err := s.db.ExecContext(ctx, query,
		stored.ID, stored.RoomID, stored.ActorID, stored.Type, string(stored.Detail), unixNanoOrZero(stored.CreatedAt),
	); err != nil {
		return MeetingEvent{}, meetingStoreOpError("append meeting event", err)
	}
	return cloneMeetingEvent(stored), nil
}

// ListMeetingEvents returns room events, newest first, with parameterized pagination.
func (s *SQLMeetingStore) ListMeetingEvents(ctx context.Context, roomID string, limit, offset int) ([]MeetingEvent, error) {
	roomID = normalizeMeetingIdentifier(roomID)
	if limit <= 0 || limit > MaxMeetingEventsPerRequest {
		limit = MaxMeetingEventsPerRequest
	}
	if offset < 0 {
		offset = 0
	}
	query := fmt.Sprintf(`SELECT %s FROM %s WHERE room_id = %s ORDER BY created_at_ns DESC, id DESC LIMIT %s OFFSET %s`,
		meetingEventColumns, meetingEventsTable, s.placeholder(1), s.placeholder(2), s.placeholder(3))
	rows, err := s.db.QueryContext(ctx, query, roomID, limit, offset)
	if err != nil {
		return nil, fmt.Errorf("veritystream: list meeting events: %w", err)
	}
	return scanMeetingEvents(rows)
}

func (s *SQLMeetingStore) placeholder(index int) string {
	return sqlPlaceholder(s.dialect, index)
}

func (s *SQLMeetingStore) placeholders(count int) string {
	parts := make([]string, count)
	for i := range parts {
		parts[i] = s.placeholder(i + 1)
	}
	return strings.Join(parts, ", ")
}

func meetingStoreID(value string) (string, error) {
	value = normalizeMeetingIdentifier(value)
	if !validMeetingIdentifier(value) {
		return "", fmt.Errorf("%w: invalid meeting identifier", ErrMeetingInvalidRequest)
	}
	return value, nil
}

func meetingStoreTenant(value string) (string, error) {
	value = normalizeMeetingIdentifier(value)
	if len(value) > 128 || strings.ContainsRune(value, 0) {
		return "", fmt.Errorf("%w: invalid meeting tenant", ErrMeetingInvalidRequest)
	}
	return value, nil
}

func meetingStoreOpError(op string, err error) error {
	if err == nil {
		return nil
	}
	if isUniqueViolation(err) {
		return fmt.Errorf("%w: %s", ErrMeetingConflict, op)
	}
	return fmt.Errorf("veritystream: %s: %w", op, err)
}

func meetingTimePointerNano(value *time.Time) int64 {
	if value == nil {
		return 0
	}
	return unixNanoOrZero(*value)
}

func meetingTimeFromNano(ns int64) *time.Time {
	if ns == 0 {
		return nil
	}
	stored := timeFromUnixNano(ns)
	return &stored
}

func meetingRoomArgs(room MeetingRoom) []any {
	return []any{
		room.ID, room.TenantID, room.Name, room.HostID, room.PresenterID,
		string(room.Status), room.Version, unixNanoOrZero(room.CreatedAt), meetingTimePointerNano(room.EndedAt),
	}
}

func meetingParticipantArgs(participant MeetingParticipant) []any {
	return []any{
		participant.ID, participant.RoomID, participant.UserID, participant.DisplayName,
		string(participant.Role), participant.Muted, participant.HandRaised,
		unixNanoOrZero(participant.JoinedAt), meetingTimePointerNano(participant.LeftAt),
	}
}

func meetingParticipantUpsertAssignments(dialect SQLDialect) string {
	columns := []string{"room_id", "user_id", "display_name", "role", "muted", "hand_raised", "joined_at_ns", "left_at_ns"}
	parts := make([]string, len(columns))
	for i, column := range columns {
		if dialect == DialectMySQL {
			parts[i] = fmt.Sprintf("%s = VALUES(%s)", column, column)
			continue
		}
		source := "EXCLUDED"
		if dialect == DialectSQLite {
			source = "excluded"
		}
		parts[i] = fmt.Sprintf("%s = %s.%s", column, source, column)
	}
	return strings.Join(parts, ", ")
}

func meetingRecordingArgs(recording MeetingRecording) []any {
	return []any{
		recording.ID, recording.RoomID, recording.StartedBy, string(recording.Status),
		recording.SegmentCount, unixNanoOrZero(recording.StartedAt), meetingTimePointerNano(recording.StoppedAt),
	}
}

func cloneMeetingEvent(event MeetingEvent) MeetingEvent {
	if len(event.Detail) > 0 {
		event.Detail = append(json.RawMessage(nil), event.Detail...)
	}
	return event
}

type meetingRowScanner interface {
	Scan(dest ...any) error
}

func scanMeetingRoom(row meetingRowScanner) (MeetingRoom, error) {
	var (
		room               MeetingRoom
		status             string
		version            int64
		createdNs, endedNs int64
	)
	if err := row.Scan(&room.ID, &room.TenantID, &room.Name, &room.HostID, &room.PresenterID,
		&status, &version, &createdNs, &endedNs); err != nil {
		return MeetingRoom{}, err
	}
	room.Status = MeetingRoomStatus(status)
	room.Version = version
	room.CreatedAt = timeFromUnixNano(createdNs)
	room.EndedAt = meetingTimeFromNano(endedNs)
	return room, nil
}

func scanMeetingParticipant(row meetingRowScanner) (MeetingParticipant, error) {
	var (
		participant      MeetingParticipant
		role             string
		joinedNs, leftNs int64
	)
	if err := row.Scan(&participant.ID, &participant.RoomID, &participant.UserID, &participant.DisplayName,
		&role, &participant.Muted, &participant.HandRaised, &joinedNs, &leftNs); err != nil {
		return MeetingParticipant{}, err
	}
	participant.Role = MeetingParticipantRole(role)
	participant.JoinedAt = timeFromUnixNano(joinedNs)
	participant.LeftAt = meetingTimeFromNano(leftNs)
	return participant, nil
}

func scanMeetingRecording(row meetingRowScanner) (MeetingRecording, error) {
	var (
		recording            MeetingRecording
		status               string
		segmentCount         int64
		startedNs, stoppedNs int64
	)
	if err := row.Scan(&recording.ID, &recording.RoomID, &recording.StartedBy, &status,
		&segmentCount, &startedNs, &stoppedNs); err != nil {
		return MeetingRecording{}, err
	}
	recording.Status = MeetingRecordingStatus(status)
	recording.SegmentCount = int(segmentCount)
	recording.StartedAt = timeFromUnixNano(startedNs)
	recording.StoppedAt = meetingTimeFromNano(stoppedNs)
	return recording, nil
}

func scanMeetingSegment(row meetingRowScanner) (MeetingRecordingSegment, error) {
	var (
		segment   MeetingRecordingSegment
		createdNs int64
	)
	if err := row.Scan(&segment.ID, &segment.RecordingID, &segment.FileID, &segment.ContentType,
		&segment.DurationMS, &createdNs); err != nil {
		return MeetingRecordingSegment{}, err
	}
	segment.CreatedAt = timeFromUnixNano(createdNs)
	return segment, nil
}

func scanMeetingEvent(row meetingRowScanner) (MeetingEvent, error) {
	var (
		event     MeetingEvent
		detail    string
		createdNs int64
	)
	if err := row.Scan(&event.ID, &event.RoomID, &event.ActorID, &event.Type, &detail, &createdNs); err != nil {
		return MeetingEvent{}, err
	}
	event.Detail = json.RawMessage(detail)
	event.CreatedAt = timeFromUnixNano(createdNs)
	return event, nil
}

func scanMeetingRooms(rows *sql.Rows) ([]MeetingRoom, error) {
	defer rows.Close()
	rooms := make([]MeetingRoom, 0, 8)
	for rows.Next() {
		room, err := scanMeetingRoom(rows)
		if err != nil {
			return nil, fmt.Errorf("veritystream: scan meeting room: %w", err)
		}
		rooms = append(rooms, room)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("veritystream: scan meeting rooms: %w", err)
	}
	return rooms, nil
}

func scanMeetingParticipants(rows *sql.Rows) ([]MeetingParticipant, error) {
	defer rows.Close()
	participants := make([]MeetingParticipant, 0, 8)
	for rows.Next() {
		participant, err := scanMeetingParticipant(rows)
		if err != nil {
			return nil, fmt.Errorf("veritystream: scan meeting participant: %w", err)
		}
		participants = append(participants, participant)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("veritystream: scan meeting participants: %w", err)
	}
	return participants, nil
}

func scanMeetingRecordings(rows *sql.Rows) ([]MeetingRecording, error) {
	defer rows.Close()
	recordings := make([]MeetingRecording, 0, 8)
	for rows.Next() {
		recording, err := scanMeetingRecording(rows)
		if err != nil {
			return nil, fmt.Errorf("veritystream: scan meeting recording: %w", err)
		}
		recordings = append(recordings, recording)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("veritystream: scan meeting recordings: %w", err)
	}
	return recordings, nil
}

func scanMeetingSegments(rows *sql.Rows) ([]MeetingRecordingSegment, error) {
	defer rows.Close()
	segments := make([]MeetingRecordingSegment, 0, 8)
	for rows.Next() {
		segment, err := scanMeetingSegment(rows)
		if err != nil {
			return nil, fmt.Errorf("veritystream: scan meeting segment: %w", err)
		}
		segments = append(segments, segment)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("veritystream: scan meeting segments: %w", err)
	}
	return segments, nil
}

func scanMeetingEvents(rows *sql.Rows) ([]MeetingEvent, error) {
	defer rows.Close()
	events := make([]MeetingEvent, 0, 8)
	for rows.Next() {
		event, err := scanMeetingEvent(rows)
		if err != nil {
			return nil, fmt.Errorf("veritystream: scan meeting event: %w", err)
		}
		events = append(events, event)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("veritystream: scan meeting events: %w", err)
	}
	return events, nil
}
