package veritystream_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Natykufsky/veritystream"
)

const meetingSQLDriverName = "verity_mock_meeting_sql"

var (
	meetingSQLRegisterOnce sync.Once
	meetingSQLStatesMu     sync.Mutex
	meetingSQLStates       = make(map[string]*meetingSQLState)
	meetingSQLDSNSequence  int
)

type meetingSQLCall struct {
	query string
	args  []driver.Value
}

type meetingSQLState struct {
	mu           sync.RWMutex
	queries      []meetingSQLCall
	rooms        [][]driver.Value
	participants [][]driver.Value
	recordings   [][]driver.Value
	segments     [][]driver.Value
	events       [][]driver.Value
	execAffected int64
	execErr      error
	queryErr     error
}

type meetingSQLDriver struct{}

type meetingSQLConn struct{ state *meetingSQLState }

type meetingSQLResult struct{ affected int64 }

type meetingSQLRows struct {
	cols []string
	rows [][]driver.Value
	idx  int
}

func newMeetingSQLState() *meetingSQLState {
	return &meetingSQLState{execAffected: 1}
}

func (s *meetingSQLState) setExecAffected(affected int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.execAffected = affected
}

func (s *meetingSQLState) setExecErr(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.execErr = err
}

func (s *meetingSQLState) setQueryErr(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.queryErr = err
}

func (s *meetingSQLState) calls() []meetingSQLCall {
	s.mu.RLock()
	defer s.mu.RUnlock()
	calls := make([]meetingSQLCall, len(s.queries))
	copy(calls, s.queries)
	return calls
}

func (d *meetingSQLDriver) Open(dsn string) (driver.Conn, error) {
	meetingSQLStatesMu.Lock()
	state := meetingSQLStates[dsn]
	meetingSQLStatesMu.Unlock()
	if state == nil {
		return nil, errors.New("meeting mock: unknown DSN")
	}
	return &meetingSQLConn{state: state}, nil
}

func (c *meetingSQLConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("meeting mock: prepared statements unsupported")
}

func (c *meetingSQLConn) Close() error { return nil }

func (c *meetingSQLConn) Begin() (driver.Tx, error) {
	return &meetingSQLTx{conn: c}, nil
}

type meetingSQLTx struct{ conn *meetingSQLConn }

func (tx *meetingSQLTx) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	return tx.conn.ExecContext(ctx, query, args)
}

func (tx *meetingSQLTx) Commit() error   { return nil }
func (tx *meetingSQLTx) Rollback() error { return nil }

func (r meetingSQLResult) LastInsertId() (int64, error) { return 1, nil }

func (r meetingSQLResult) RowsAffected() (int64, error) { return r.affected, nil }

func (r *meetingSQLRows) Columns() []string { return r.cols }

func (r *meetingSQLRows) Close() error { return nil }

func (r *meetingSQLRows) Next(dest []driver.Value) error {
	if r.idx >= len(r.rows) {
		return io.EOF
	}
	copy(dest, r.rows[r.idx])
	r.idx++
	return nil
}

func (c *meetingSQLConn) ExecContext(_ context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	values := meetingSQLValues(args)
	c.state.mu.Lock()
	defer c.state.mu.Unlock()
	c.state.queries = append(c.state.queries, meetingSQLCall{query: query, args: values})
	if c.state.execErr != nil {
		return nil, c.state.execErr
	}
	if strings.HasPrefix(query, "CREATE ") {
		return meetingSQLResult{}, nil
	}
	switch {
	case strings.HasPrefix(query, "INSERT INTO veritystream_meeting_rooms"):
		for _, row := range c.state.rooms {
			if fmt.Sprint(row[0]) == fmt.Sprint(values[0]) {
				return nil, errors.New("UNIQUE constraint failed: veritystream_meeting_rooms.id")
			}
		}
		c.state.rooms = append(c.state.rooms, meetingSQLCloneRow(values))
	case strings.HasPrefix(query, "UPDATE veritystream_meeting_rooms"):
		affected := int64(0)
		for _, row := range c.state.rooms {
			if fmt.Sprint(row[0]) == fmt.Sprint(values[5]) && fmt.Sprint(row[6]) == fmt.Sprint(values[6]) {
				row[2] = values[0]
				row[3] = values[1]
				row[4] = values[2]
				row[5] = values[3]
				row[8] = values[4]
				row[6] = meetingSQLInt64(row[6]) + 1
				affected = 1
				break
			}
		}
		return meetingSQLResult{affected: affected}, nil
	case strings.HasPrefix(query, "INSERT INTO veritystream_meeting_participants"):
		for i, row := range c.state.participants {
			if fmt.Sprint(row[0]) == fmt.Sprint(values[0]) {
				c.state.participants[i] = meetingSQLCloneRow(values)
				return meetingSQLResult{affected: 1}, nil
			}
		}
		c.state.participants = append(c.state.participants, meetingSQLCloneRow(values))
	case strings.HasPrefix(query, "INSERT INTO veritystream_meeting_recordings"):
		for _, row := range c.state.recordings {
			if fmt.Sprint(row[0]) == fmt.Sprint(values[0]) {
				return nil, errors.New("UNIQUE constraint failed: veritystream_meeting_recordings.id")
			}
		}
		c.state.recordings = append(c.state.recordings, meetingSQLCloneRow(values))
	case strings.HasPrefix(query, "UPDATE veritystream_meeting_recordings") && strings.Contains(query, "segment_count = segment_count + 1"):
		affected := int64(0)
		for _, row := range c.state.recordings {
			if fmt.Sprint(row[0]) == fmt.Sprint(values[0]) {
				row[4] = meetingSQLInt64(row[4]) + 1
				affected = 1
				break
			}
		}
		return meetingSQLResult{affected: affected}, nil
	case strings.HasPrefix(query, "UPDATE veritystream_meeting_recordings"):
		affected := int64(0)
		for _, row := range c.state.recordings {
			if fmt.Sprint(row[0]) == fmt.Sprint(values[5]) {
				row[1] = values[0]
				row[2] = values[1]
				row[3] = values[2]
				row[4] = values[3]
				row[6] = values[4]
				affected = 1
				break
			}
		}
		return meetingSQLResult{affected: affected}, nil
	case strings.HasPrefix(query, "INSERT INTO veritystream_meeting_segments"):
		c.state.segments = append(c.state.segments, meetingSQLCloneRow(values))
	case strings.HasPrefix(query, "INSERT INTO veritystream_meeting_events"):
		c.state.events = append(c.state.events, meetingSQLCloneRow(values))
	}
	return meetingSQLResult{affected: c.state.execAffected}, nil
}

func (c *meetingSQLConn) QueryContext(_ context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	values := meetingSQLValues(args)
	c.state.mu.Lock()
	c.state.queries = append(c.state.queries, meetingSQLCall{query: query, args: values})
	queryErr := c.state.queryErr
	c.state.mu.Unlock()
	if queryErr != nil {
		return nil, queryErr
	}

	c.state.mu.RLock()
	defer c.state.mu.RUnlock()
	var rows [][]driver.Value
	switch {
	case strings.Contains(query, "FROM veritystream_meeting_rooms"):
		rows = meetingSQLFilterRooms(c.state.rooms, query, values)
	case strings.Contains(query, "FROM veritystream_meeting_participants"):
		rows = meetingSQLFilterByID(c.state.participants, query, values, 1)
	case strings.Contains(query, "FROM veritystream_meeting_recordings"):
		rows = meetingSQLFilterRecordings(c.state.recordings, query, values)
	case strings.Contains(query, "FROM veritystream_meeting_segments"):
		rows = meetingSQLFilterByID(c.state.segments, query, values, 1)
	case strings.Contains(query, "FROM veritystream_meeting_events"):
		rows = meetingSQLFilterEvents(c.state.events, query, values)
	}
	return &meetingSQLRows{cols: meetingSQLColumns(query), rows: meetingSQLCloneRows(rows)}, nil
}

func newMeetingSQLStore(t *testing.T, dialect veritystream.SQLDialect) (*veritystream.SQLMeetingStore, *meetingSQLState, *sql.DB) {
	t.Helper()
	meetingSQLRegisterOnce.Do(func() {
		sql.Register(meetingSQLDriverName, &meetingSQLDriver{})
	})
	meetingSQLStatesMu.Lock()
	meetingSQLDSNSequence++
	dsn := fmt.Sprintf("meeting-sql-%d", meetingSQLDSNSequence)
	state := newMeetingSQLState()
	meetingSQLStates[dsn] = state
	meetingSQLStatesMu.Unlock()
	t.Cleanup(func() {
		meetingSQLStatesMu.Lock()
		delete(meetingSQLStates, dsn)
		meetingSQLStatesMu.Unlock()
	})

	db, err := sql.Open(meetingSQLDriverName, dsn)
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = db.Close() })

	var store *veritystream.SQLMeetingStore
	if dialect == "" {
		store, err = veritystream.NewSQLMeetingStore(db)
	} else {
		store, err = veritystream.NewSQLMeetingStoreWithDialect(db, dialect)
	}
	if err != nil {
		t.Fatalf("create meeting store: %v", err)
	}
	return store, state, db
}

func meetingSQLValues(args []driver.NamedValue) []driver.Value {
	values := make([]driver.Value, len(args))
	for i, arg := range args {
		values[i] = arg.Value
	}
	return values
}

func meetingSQLCloneRow(row []driver.Value) []driver.Value {
	cloned := make([]driver.Value, len(row))
	copy(cloned, row)
	return cloned
}

func meetingSQLCloneRows(rows [][]driver.Value) [][]driver.Value {
	cloned := make([][]driver.Value, len(rows))
	for i, row := range rows {
		cloned[i] = meetingSQLCloneRow(row)
	}
	return cloned
}

func meetingSQLInt64(value driver.Value) int64 {
	switch typed := value.(type) {
	case int64:
		return typed
	case int:
		return int64(typed)
	case bool:
		if typed {
			return 1
		}
		return 0
	default:
		parsed, _ := strconv.ParseInt(fmt.Sprint(value), 10, 64)
		return parsed
	}
}

func meetingSQLColumns(query string) []string {
	switch {
	case strings.Contains(query, "FROM veritystream_meeting_rooms"):
		return []string{"id", "tenant_id", "name", "host_id", "presenter_id", "status", "version", "created_at_ns", "ended_at_ns"}
	case strings.Contains(query, "FROM veritystream_meeting_participants"):
		return []string{"id", "room_id", "user_id", "display_name", "role", "muted", "hand_raised", "joined_at_ns", "left_at_ns"}
	case strings.Contains(query, "FROM veritystream_meeting_recordings"):
		return []string{"id", "room_id", "started_by", "status", "segment_count", "started_at_ns", "stopped_at_ns"}
	case strings.Contains(query, "FROM veritystream_meeting_segments"):
		return []string{"id", "recording_id", "file_id", "content_type", "duration_ms", "created_at_ns"}
	case strings.Contains(query, "FROM veritystream_meeting_events"):
		return []string{"id", "room_id", "actor_id", "type", "detail", "created_at_ns"}
	default:
		return nil
	}
}

func meetingSQLFilterRooms(source [][]driver.Value, query string, args []driver.Value) [][]driver.Value {
	rows := meetingSQLCloneRows(source)
	start := 0
	if strings.Contains(query, "WHERE id =") && len(args) > 0 {
		rows = meetingSQLKeep(rows, func(row []driver.Value) bool {
			return fmt.Sprint(row[0]) == fmt.Sprint(args[0])
		})
		return rows
	}
	if strings.Contains(query, "tenant_id =") && start < len(args) {
		tenant := args[start]
		start++
		rows = meetingSQLKeep(rows, func(row []driver.Value) bool {
			return fmt.Sprint(row[1]) == fmt.Sprint(tenant)
		})
	}
	if strings.Contains(query, "status =") && start < len(args) {
		status := args[start]
		start++
		rows = meetingSQLKeep(rows, func(row []driver.Value) bool {
			return fmt.Sprint(row[5]) == fmt.Sprint(status)
		})
	}
	sort.Slice(rows, func(i, j int) bool {
		left, right := meetingSQLInt64(rows[i][7]), meetingSQLInt64(rows[j][7])
		if left == right {
			return fmt.Sprint(rows[i][0]) > fmt.Sprint(rows[j][0])
		}
		return left > right
	})
	return meetingSQLPaginate(rows, query, args, start)
}

func meetingSQLFilterRecordings(source [][]driver.Value, query string, args []driver.Value) [][]driver.Value {
	rows := meetingSQLCloneRows(source)
	if strings.Contains(query, "WHERE id =") {
		if len(args) == 0 {
			return rows
		}
		return meetingSQLKeep(rows, func(row []driver.Value) bool {
			return fmt.Sprint(row[0]) == fmt.Sprint(args[0])
		})
	}
	rows = meetingSQLFilterByID(rows, query, args, 1)
	sort.Slice(rows, func(i, j int) bool {
		left, right := meetingSQLInt64(rows[i][5]), meetingSQLInt64(rows[j][5])
		if left == right {
			return fmt.Sprint(rows[i][0]) > fmt.Sprint(rows[j][0])
		}
		return left > right
	})
	return rows
}

func meetingSQLFilterEvents(source [][]driver.Value, query string, args []driver.Value) [][]driver.Value {
	rows := meetingSQLFilterByID(source, query, args, 1)
	sort.Slice(rows, func(i, j int) bool {
		left, right := meetingSQLInt64(rows[i][5]), meetingSQLInt64(rows[j][5])
		if left == right {
			return fmt.Sprint(rows[i][0]) > fmt.Sprint(rows[j][0])
		}
		return left > right
	})
	return meetingSQLPaginate(rows, query, args, 1)
}

func meetingSQLFilterByID(source [][]driver.Value, query string, args []driver.Value, column int) [][]driver.Value {
	rows := meetingSQLCloneRows(source)
	if len(args) == 0 || !strings.Contains(query, "WHERE ") {
		return rows
	}
	filter := args[0]
	return meetingSQLKeep(rows, func(row []driver.Value) bool {
		return fmt.Sprint(row[column]) == fmt.Sprint(filter)
	})
}

func meetingSQLKeep(rows [][]driver.Value, keep func([]driver.Value) bool) [][]driver.Value {
	filtered := make([][]driver.Value, 0, len(rows))
	for _, row := range rows {
		if keep(row) {
			filtered = append(filtered, row)
		}
	}
	return filtered
}

func meetingSQLPaginate(rows [][]driver.Value, query string, args []driver.Value, start int) [][]driver.Value {
	limit := -1
	offset := 0
	if strings.Contains(query, "LIMIT") && start < len(args) {
		limit = int(meetingSQLInt64(args[start]))
		start++
	}
	if strings.Contains(query, "OFFSET") && start < len(args) {
		offset = int(meetingSQLInt64(args[start]))
	}
	if offset >= len(rows) {
		return [][]driver.Value{}
	}
	end := len(rows)
	if limit >= 0 && offset+limit < end {
		end = offset + limit
	}
	return rows[offset:end]
}

func meetingSQLFindCall(t *testing.T, state *meetingSQLState, match func(meetingSQLCall) bool) meetingSQLCall {
	t.Helper()
	for _, call := range state.calls() {
		if match(call) {
			return call
		}
	}
	t.Fatal("no matching SQL call found")
	return meetingSQLCall{}
}

func meetingSQLAssertArgs(t *testing.T, call meetingSQLCall, want ...driver.Value) {
	t.Helper()
	if len(call.args) != len(want) {
		t.Fatalf("args = %v, want %v", call.args, want)
	}
	for i := range want {
		if fmt.Sprint(call.args[i]) != fmt.Sprint(want[i]) {
			t.Fatalf("arg[%d] = %v (%T), want %v (%T)", i, call.args[i], call.args[i], want[i], want[i])
		}
	}
}

func meetingSQLAssertNoLiteral(t *testing.T, call meetingSQLCall, literal string) {
	t.Helper()
	if strings.Contains(call.query, literal) {
		t.Fatalf("query contains literal %q: %s", literal, call.query)
	}
}

func meetingSQLRoom(id string, at time.Time) veritystream.MeetingRoom {
	return veritystream.MeetingRoom{
		ID: id, TenantID: "acme", Name: "Standup " + id, HostID: "user-host",
		Status: veritystream.MeetingRoomActive, Version: 1, CreatedAt: at,
	}
}

func TestSQLMeetingEnsureSchemaAndDialects(t *testing.T) {
	ctx := context.Background()
	for _, dialect := range []veritystream.SQLDialect{
		veritystream.DialectPostgres, veritystream.DialectMySQL, veritystream.DialectSQLite,
	} {
		store, state, _ := newMeetingSQLStore(t, dialect)
		if err := store.EnsureSchema(ctx); err != nil {
			t.Fatalf("EnsureSchema(%s): %v", dialect, err)
		}
		joined := ""
		for _, call := range state.calls() {
			joined += call.query + "\n"
			if len(call.args) != 0 {
				t.Fatalf("schema statement has arguments: %s", call.query)
			}
		}
		for _, table := range []string{
			"veritystream_meeting_rooms", "veritystream_meeting_participants",
			"veritystream_meeting_recordings", "veritystream_meeting_segments", "veritystream_meeting_events",
		} {
			if !strings.Contains(joined, table) {
				t.Fatalf("dialect %s did not create %s", dialect, table)
			}
		}
		if dialect == veritystream.DialectMySQL && strings.Contains(joined, "CREATE INDEX IF NOT EXISTS") {
			t.Fatalf("MySQL schema used CREATE INDEX IF NOT EXISTS: %s", joined)
		}
	}

	defaultStore, defaultState, _ := newMeetingSQLStore(t, "")
	if _, err := defaultStore.GetMeetingRoom(ctx, "room-missing"); !errors.Is(err, veritystream.ErrMeetingRoomNotFound) {
		t.Fatalf("GetMeetingRoom missing error = %v, want not found", err)
	}
	getCall := meetingSQLFindCall(t, defaultState, func(call meetingSQLCall) bool {
		return strings.Contains(call.query, "FROM veritystream_meeting_rooms WHERE id =")
	})
	if !strings.Contains(getCall.query, "WHERE id = $1") {
		t.Fatalf("default dialect is not parameterized for Postgres: %s", getCall.query)
	}
	meetingSQLAssertArgs(t, getCall, "room-missing")

	if _, err := veritystream.NewSQLMeetingStore(nil); err == nil {
		t.Fatal("NewSQLMeetingStore(nil) succeeded")
	}
	_, _, db := newMeetingSQLStore(t, veritystream.DialectPostgres)
	if _, err := veritystream.NewSQLMeetingStoreWithDialect(db, "oracle"); err == nil {
		t.Fatal("unsupported dialect succeeded")
	}
}

func TestSQLMeetingRoomsCreateGetListUpdateConflict(t *testing.T) {
	ctx := context.Background()
	store, state, _ := newMeetingSQLStore(t, "")
	base := time.Date(2026, 11, 28, 10, 0, 0, 0, time.UTC)
	older := meetingSQLRoom("room-1", base)
	newer := meetingSQLRoom("room-2", base.Add(time.Hour))
	newer.Name = "Design review"

	for _, room := range []veritystream.MeetingRoom{older, newer} {
		created, err := store.CreateMeetingRoom(ctx, room)
		if err != nil {
			t.Fatalf("CreateMeetingRoom: %v", err)
		}
		if !reflect.DeepEqual(created, room) {
			t.Fatalf("created room = %+v, want %+v", created, room)
		}
	}
	createCall := meetingSQLFindCall(t, state, func(call meetingSQLCall) bool {
		return strings.HasPrefix(call.query, "INSERT INTO veritystream_meeting_rooms") && len(call.args) > 0 && call.args[0] == "room-1"
	})
	meetingSQLAssertNoLiteral(t, createCall, "'room-1'")
	meetingSQLAssertArgs(t, createCall,
		"room-1", "acme", older.Name, "user-host", "", "active", int64(1), base.UnixNano(), int64(0),
	)

	got, err := store.GetMeetingRoom(ctx, "room-1")
	if err != nil {
		t.Fatalf("GetMeetingRoom: %v", err)
	}
	if !reflect.DeepEqual(got, older) {
		t.Fatalf("GetMeetingRoom = %+v, want %+v", got, older)
	}

	listed, err := store.ListMeetingRooms(ctx, veritystream.MeetingRoomQuery{
		TenantID: "acme", Status: veritystream.MeetingRoomActive, Limit: 1, Offset: 1,
	})
	if err != nil {
		t.Fatalf("ListMeetingRooms: %v", err)
	}
	if len(listed) != 1 || listed[0].ID != "room-1" {
		t.Fatalf("ListMeetingRooms = %+v, want only older room", listed)
	}
	listCall := meetingSQLFindCall(t, state, func(call meetingSQLCall) bool {
		return strings.Contains(call.query, "FROM veritystream_meeting_rooms") &&
			strings.Contains(call.query, "tenant_id =") && strings.Contains(call.query, "LIMIT")
	})
	if !strings.Contains(listCall.query, "tenant_id = $1 AND status = $2") ||
		!strings.Contains(listCall.query, "LIMIT $3 OFFSET $4") {
		t.Fatalf("unexpected room list query: %s", listCall.query)
	}
	meetingSQLAssertArgs(t, listCall, "acme", "active", int64(1), int64(1))

	ended := base.Add(2 * time.Hour)
	updated := older
	updated.Name = "Renamed"
	updated.PresenterID = "user-presenter"
	updated.Status = veritystream.MeetingRoomEnded
	updated.EndedAt = &ended
	saved, err := store.UpdateMeetingRoom(ctx, updated)
	if err != nil {
		t.Fatalf("UpdateMeetingRoom: %v", err)
	}
	wantUpdated := updated
	wantUpdated.Version = 2
	if !reflect.DeepEqual(saved, wantUpdated) {
		t.Fatalf("updated room = %+v, want %+v", saved, wantUpdated)
	}
	updateCall := meetingSQLFindCall(t, state, func(call meetingSQLCall) bool {
		return strings.HasPrefix(call.query, "UPDATE veritystream_meeting_rooms")
	})
	if !strings.Contains(updateCall.query, "AND version = $7") {
		t.Fatalf("room update is not version guarded: %s", updateCall.query)
	}
	meetingSQLAssertArgs(t, updateCall,
		"Renamed", "user-host", "user-presenter", "ended", ended.UnixNano(), "room-1", int64(1),
	)

	stale := saved
	stale.Version = 1
	if _, err := store.UpdateMeetingRoom(ctx, stale); !errors.Is(err, veritystream.ErrMeetingConflict) {
		t.Fatalf("stale update error = %v, want conflict", err)
	}
}

func TestSQLMeetingParticipantsUpsertAndList(t *testing.T) {
	ctx := context.Background()
	joined := time.Date(2026, 11, 28, 11, 0, 0, 0, time.UTC)
	for _, dialect := range []veritystream.SQLDialect{
		veritystream.DialectPostgres, veritystream.DialectMySQL, veritystream.DialectSQLite,
	} {
		store, state, _ := newMeetingSQLStore(t, dialect)
		participant := veritystream.MeetingParticipant{
			ID: "part-1", RoomID: "room-1", UserID: "user-1", DisplayName: "Alice",
			Role: veritystream.MeetingRoleHost, Muted: true, JoinedAt: joined,
		}
		saved, err := store.UpsertMeetingParticipant(ctx, participant)
		if err != nil {
			t.Fatalf("UpsertMeetingParticipant(%s): %v", dialect, err)
		}
		if !reflect.DeepEqual(saved, participant) {
			t.Fatalf("upserted participant = %+v, want %+v", saved, participant)
		}
		var wantClause string
		switch dialect {
		case veritystream.DialectMySQL:
			wantClause = "room_id = VALUES(room_id)"
		case veritystream.DialectSQLite:
			wantClause = "room_id = excluded.room_id"
		default:
			wantClause = "room_id = EXCLUDED.room_id"
		}
		upsertCall := meetingSQLFindCall(t, state, func(call meetingSQLCall) bool {
			return strings.HasPrefix(call.query, "INSERT INTO veritystream_meeting_participants")
		})
		if !strings.Contains(upsertCall.query, wantClause) {
			t.Fatalf("dialect %s upsert clause missing: %s", dialect, upsertCall.query)
		}
		meetingSQLAssertNoLiteral(t, upsertCall, "'part-1'")
		meetingSQLAssertArgs(t, upsertCall,
			"part-1", "room-1", "user-1", "Alice", "host", true, false, joined.UnixNano(), int64(0),
		)

		changed := saved
		changed.Role = veritystream.MeetingRolePresenter
		changed.Muted = false
		changed.HandRaised = true
		if _, err := store.UpsertMeetingParticipant(ctx, changed); err != nil {
			t.Fatalf("second UpsertMeetingParticipant: %v", err)
		}
		listed, err := store.ListMeetingParticipants(ctx, "room-1")
		if err != nil {
			t.Fatalf("ListMeetingParticipants: %v", err)
		}
		if len(listed) != 1 || !reflect.DeepEqual(listed[0], changed) {
			t.Fatalf("ListMeetingParticipants = %+v, want %+v", listed, changed)
		}
		listCall := meetingSQLFindCall(t, state, func(call meetingSQLCall) bool {
			return strings.Contains(call.query, "FROM veritystream_meeting_participants") &&
				strings.Contains(call.query, "WHERE room_id =")
		})
		meetingSQLAssertArgs(t, listCall, "room-1")
	}
}

func TestSQLMeetingRecordingAndSegmentRoundtrip(t *testing.T) {
	ctx := context.Background()
	store, state, _ := newMeetingSQLStore(t, "")
	started := time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)
	recording := veritystream.MeetingRecording{
		ID: "rec-1", RoomID: "room-1", StartedBy: "user-1",
		Status: veritystream.MeetingRecordingActive, StartedAt: started,
	}
	created, err := store.CreateMeetingRecording(ctx, recording)
	if err != nil {
		t.Fatalf("CreateMeetingRecording: %v", err)
	}
	if !reflect.DeepEqual(created, recording) {
		t.Fatalf("created recording = %+v, want %+v", created, recording)
	}
	createCall := meetingSQLFindCall(t, state, func(call meetingSQLCall) bool {
		return strings.HasPrefix(call.query, "INSERT INTO veritystream_meeting_recordings")
	})
	meetingSQLAssertArgs(t, createCall, "rec-1", "room-1", "user-1", "recording", int64(0), started.UnixNano(), int64(0))

	got, err := store.GetMeetingRecording(ctx, "rec-1")
	if err != nil {
		t.Fatalf("GetMeetingRecording: %v", err)
	}
	if !reflect.DeepEqual(got, recording) {
		t.Fatalf("GetMeetingRecording = %+v, want %+v", got, recording)
	}
	recordings, err := store.ListMeetingRecordings(ctx, "room-1")
	if err != nil {
		t.Fatalf("ListMeetingRecordings: %v", err)
	}
	if len(recordings) != 1 || !reflect.DeepEqual(recordings[0], recording) {
		t.Fatalf("ListMeetingRecordings = %+v, want %+v", recordings, recording)
	}

	segmentTime := started.Add(time.Second)
	segment := veritystream.MeetingRecordingSegment{
		ID: "seg-1", RecordingID: "rec-1", FileID: "file-1",
		ContentType: "video/webm", DurationMS: 1500, CreatedAt: segmentTime,
	}
	savedSegment, err := store.AddMeetingSegment(ctx, segment)
	if err != nil {
		t.Fatalf("AddMeetingSegment: %v", err)
	}
	if !reflect.DeepEqual(savedSegment, segment) {
		t.Fatalf("AddMeetingSegment = %+v, want %+v", savedSegment, segment)
	}
	segmentCall := meetingSQLFindCall(t, state, func(call meetingSQLCall) bool {
		return strings.HasPrefix(call.query, "INSERT INTO veritystream_meeting_segments")
	})
	meetingSQLAssertArgs(t, segmentCall, "seg-1", "rec-1", "file-1", "video/webm", int64(1500), segmentTime.UnixNano())

	counted, err := store.GetMeetingRecording(ctx, "rec-1")
	if err != nil {
		t.Fatalf("GetMeetingRecording after segment: %v", err)
	}
	if counted.SegmentCount != 1 {
		t.Fatalf("SegmentCount = %d, want 1", counted.SegmentCount)
	}
	segments, err := store.ListMeetingSegments(ctx, "rec-1")
	if err != nil {
		t.Fatalf("ListMeetingSegments: %v", err)
	}
	if len(segments) != 1 || !reflect.DeepEqual(segments[0], segment) {
		t.Fatalf("ListMeetingSegments = %+v, want %+v", segments, segment)
	}

	stopped := started.Add(2 * time.Second)
	stoppedRecording := counted
	stoppedRecording.Status = veritystream.MeetingRecordingStopped
	stoppedRecording.StoppedAt = &stopped
	updated, err := store.UpdateMeetingRecording(ctx, stoppedRecording)
	if err != nil {
		t.Fatalf("UpdateMeetingRecording: %v", err)
	}
	if !reflect.DeepEqual(updated, stoppedRecording) {
		t.Fatalf("updated recording = %+v, want %+v", updated, stoppedRecording)
	}
	updateCall := meetingSQLFindCall(t, state, func(call meetingSQLCall) bool {
		return strings.HasPrefix(call.query, "UPDATE veritystream_meeting_recordings") &&
			!strings.Contains(call.query, "segment_count = segment_count + 1")
	})
	meetingSQLAssertArgs(t, updateCall, "room-1", "user-1", "stopped", int64(1), stopped.UnixNano(), "rec-1")
}

func TestSQLMeetingEventsAppendAndPagination(t *testing.T) {
	ctx := context.Background()
	store, state, _ := newMeetingSQLStore(t, "")
	base := time.Date(2026, 11, 28, 13, 0, 0, 0, time.UTC)
	for i := 0; i < 3; i++ {
		event := veritystream.MeetingEvent{
			ID: fmt.Sprintf("evt-%d", i), RoomID: "room-1", ActorID: "user-1", Type: "room_created",
			Detail: json.RawMessage(fmt.Sprintf(`{"n":%d}`, i)), CreatedAt: base.Add(time.Duration(i) * time.Second),
		}
		saved, err := store.AppendMeetingEvent(ctx, event)
		if err != nil {
			t.Fatalf("AppendMeetingEvent: %v", err)
		}
		if !reflect.DeepEqual(saved, event) {
			t.Fatalf("AppendMeetingEvent = %+v, want %+v", saved, event)
		}
	}
	appendCall := meetingSQLFindCall(t, state, func(call meetingSQLCall) bool {
		return strings.HasPrefix(call.query, "INSERT INTO veritystream_meeting_events") && len(call.args) > 0 && call.args[0] == "evt-0"
	})
	meetingSQLAssertNoLiteral(t, appendCall, "'evt-0'")
	meetingSQLAssertArgs(t, appendCall, "evt-0", "room-1", "user-1", "room_created", `{"n":0}`, base.UnixNano())

	events, err := store.ListMeetingEvents(ctx, "room-1", 2, 1)
	if err != nil {
		t.Fatalf("ListMeetingEvents: %v", err)
	}
	if len(events) != 2 || events[0].ID != "evt-1" || events[1].ID != "evt-0" {
		t.Fatalf("ListMeetingEvents = %+v, want newest-first page evt-1, evt-0", events)
	}
	if string(events[0].Detail) != `{"n":1}` {
		t.Fatalf("event detail = %s, want %s", events[0].Detail, `{"n":1}`)
	}
	listCall := meetingSQLFindCall(t, state, func(call meetingSQLCall) bool {
		return strings.Contains(call.query, "FROM veritystream_meeting_events") && strings.Contains(call.query, "LIMIT")
	})
	if !strings.Contains(listCall.query, "LIMIT $2 OFFSET $3") {
		t.Fatalf("event pagination is not parameterized: %s", listCall.query)
	}
	meetingSQLAssertArgs(t, listCall, "room-1", int64(2), int64(1))
}

func TestSQLMeetingStoreMapsErrors(t *testing.T) {
	ctx := context.Background()
	store, state, _ := newMeetingSQLStore(t, "")

	state.setExecErr(errors.New("UNIQUE constraint failed: veritystream_meeting_rooms.id"))
	if _, err := store.CreateMeetingRoom(ctx, meetingSQLRoom("room-1", time.Now().UTC())); !errors.Is(err, veritystream.ErrMeetingConflict) {
		t.Fatalf("duplicate room error = %v, want conflict", err)
	}
	state.setExecErr(nil)

	state.setQueryErr(errors.New("connection closed"))
	if _, err := store.GetMeetingRoom(ctx, "room-1"); err == nil || !strings.Contains(err.Error(), "get meeting room") {
		t.Fatalf("query error = %v, want contextual error", err)
	}
	state.setQueryErr(nil)

	state.setExecAffected(0)
	if _, err := store.UpdateMeetingRoom(ctx, meetingSQLRoom("room-missing", time.Now().UTC())); !errors.Is(err, veritystream.ErrMeetingConflict) {
		t.Fatalf("missing version update error = %v, want conflict", err)
	}
}
