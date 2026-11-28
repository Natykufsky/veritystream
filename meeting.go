package veritystream

import (
	"context"
	"encoding/json"
	"errors"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
)

// Meeting limits keep signalling and REST payloads bounded. Hosts can tighten
// them with configuration but core never accepts unbounded WebRTC blobs.
const (
	MaxMeetingRoomNameLength        = 200
	MaxMeetingDisplayNameLength     = 120
	MaxMeetingSDPLength             = 64 << 10
	MaxMeetingCandidateLength       = 4096
	MaxMeetingSignalBytes           = 128 << 10
	MaxMeetingPageSize              = 100
	MaxMeetingEventsPerRequest      = 500
	MaxMeetingSegmentContentTypeLen = 128
)

// Meeting errors use stable sentinel values so hosts can map them to human-readable
// responses without leaking internal details.
var (
	ErrMeetingIdentityRequired    = errors.New("veritystream: meeting identity required")
	ErrMeetingAccessDenied        = errors.New("veritystream: meeting access denied")
	ErrMeetingRoomNotFound        = errors.New("veritystream: meeting room not found")
	ErrMeetingParticipantNotFound = errors.New("veritystream: meeting participant not found")
	ErrMeetingRecordingNotFound   = errors.New("veritystream: meeting recording not found")
	ErrMeetingConflict            = errors.New("veritystream: meeting resource changed")
	ErrMeetingRoomEnded           = errors.New("veritystream: meeting room has ended")
	ErrMeetingPresenterRequired   = errors.New("veritystream: meeting presenter required")
	ErrMeetingInvalidRequest      = errors.New("veritystream: invalid meeting request")
	ErrMeetingSignalTarget        = errors.New("veritystream: invalid meeting signal target")
)

// MeetingRoomStatus is the lifecycle state of a meeting room.
type MeetingRoomStatus string

const (
	MeetingRoomActive MeetingRoomStatus = "active"
	MeetingRoomEnded  MeetingRoomStatus = "ended"
)

// MeetingParticipantRole is the role assigned by the meeting service. Clients
// may request presenter role but never grant it to themselves.
type MeetingParticipantRole string

const (
	MeetingRoleHost      MeetingParticipantRole = "host"
	MeetingRolePresenter MeetingParticipantRole = "presenter"
	MeetingRoleViewer    MeetingParticipantRole = "viewer"
)

// MeetingRecordingStatus tracks a recording's lifecycle.
type MeetingRecordingStatus string

const (
	MeetingRecordingActive  MeetingRecordingStatus = "recording"
	MeetingRecordingStopped MeetingRecordingStatus = "stopped"
)

// MeetingRoom is a tenant-scoped meeting container. Only one participant may
// publish media at a time; viewers receive fan-out peer connections.
type MeetingRoom struct {
	ID          string            `json:"id"`
	TenantID    string            `json:"tenant_id,omitempty"`
	Name        string            `json:"name"`
	HostID      string            `json:"host_id"`
	PresenterID string            `json:"presenter_id,omitempty"`
	Status      MeetingRoomStatus `json:"status"`
	Version     int64             `json:"version"`
	CreatedAt   time.Time         `json:"created_at"`
	EndedAt     *time.Time        `json:"ended_at,omitempty"`
}

// MeetingParticipant is a connection-scoped meeting attendee.
type MeetingParticipant struct {
	ID          string                 `json:"id"`
	RoomID      string                 `json:"room_id"`
	UserID      string                 `json:"user_id"`
	DisplayName string                 `json:"display_name"`
	Role        MeetingParticipantRole `json:"role"`
	Muted       bool                   `json:"muted"`
	HandRaised  bool                   `json:"hand_raised"`
	JoinedAt    time.Time              `json:"joined_at"`
	LeftAt      *time.Time             `json:"left_at,omitempty"`
}

// MeetingRecording is metadata for a client-side media recording. Media bytes
// are stored through the host's configured StorageBackend; core never transcodes.
type MeetingRecording struct {
	ID           string                 `json:"id"`
	RoomID       string                 `json:"room_id"`
	StartedBy    string                 `json:"started_by"`
	Status       MeetingRecordingStatus `json:"status"`
	SegmentCount int                    `json:"segment_count"`
	StartedAt    time.Time              `json:"started_at"`
	StoppedAt    *time.Time             `json:"stopped_at,omitempty"`
}

// MeetingRecordingSegment points at a previously uploaded media file.
type MeetingRecordingSegment struct {
	ID          string    `json:"id"`
	RecordingID string    `json:"recording_id"`
	FileID      string    `json:"file_id"`
	ContentType string    `json:"content_type"`
	DurationMS  int64     `json:"duration_ms"`
	CreatedAt   time.Time `json:"created_at"`
}

// MeetingEvent is an auditable meeting lifecycle or moderation action.
type MeetingEvent struct {
	ID        string          `json:"id"`
	RoomID    string          `json:"room_id"`
	ActorID   string          `json:"actor_id"`
	Type      string          `json:"type"`
	Detail    json.RawMessage `json:"detail,omitempty"`
	CreatedAt time.Time       `json:"created_at"`
}

// MeetingRoomQuery filters tenant-scoped room listings.
type MeetingRoomQuery struct {
	TenantID string
	Status   MeetingRoomStatus
	Limit    int
	Offset   int
}

// MeetingStore persists meeting rooms, participants, recordings, and auditable
// events. Implementations must treat IDs and tenants as untrusted input and
// use parameterized queries. VerityStream core validates at the service layer.
type MeetingStore interface {
	CreateMeetingRoom(ctx context.Context, room MeetingRoom) (MeetingRoom, error)
	GetMeetingRoom(ctx context.Context, id string) (MeetingRoom, error)
	ListMeetingRooms(ctx context.Context, q MeetingRoomQuery) ([]MeetingRoom, error)
	UpdateMeetingRoom(ctx context.Context, room MeetingRoom) (MeetingRoom, error)
	UpsertMeetingParticipant(ctx context.Context, participant MeetingParticipant) (MeetingParticipant, error)
	ListMeetingParticipants(ctx context.Context, roomID string) ([]MeetingParticipant, error)
	CreateMeetingRecording(ctx context.Context, recording MeetingRecording) (MeetingRecording, error)
	GetMeetingRecording(ctx context.Context, id string) (MeetingRecording, error)
	ListMeetingRecordings(ctx context.Context, roomID string) ([]MeetingRecording, error)
	UpdateMeetingRecording(ctx context.Context, recording MeetingRecording) (MeetingRecording, error)
	AddMeetingSegment(ctx context.Context, segment MeetingRecordingSegment) (MeetingRecordingSegment, error)
	ListMeetingSegments(ctx context.Context, recordingID string) ([]MeetingRecordingSegment, error)
	AppendMeetingEvent(ctx context.Context, event MeetingEvent) (MeetingEvent, error)
	ListMeetingEvents(ctx context.Context, roomID string, limit, offset int) ([]MeetingEvent, error)
}

// MemoryMeetingStore is an offline-safe MeetingStore for tests and small deployments.
type MemoryMeetingStore struct {
	mu           sync.RWMutex
	rooms        map[string]MeetingRoom
	participants map[string]MeetingParticipant
	recordings   map[string]MeetingRecording
	segments     map[string]MeetingRecordingSegment
	events       map[string][]MeetingEvent
}

// NewMemoryMeetingStore constructs an empty in-memory meeting store.
func NewMemoryMeetingStore() *MemoryMeetingStore {
	return &MemoryMeetingStore{
		rooms:        make(map[string]MeetingRoom),
		participants: make(map[string]MeetingParticipant),
		recordings:   make(map[string]MeetingRecording),
		segments:     make(map[string]MeetingRecordingSegment),
		events:       make(map[string][]MeetingEvent),
	}
}

func (s *MemoryMeetingStore) CreateMeetingRoom(_ context.Context, room MeetingRoom) (MeetingRoom, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.rooms[room.ID]; exists {
		return MeetingRoom{}, ErrMeetingConflict
	}
	s.rooms[room.ID] = cloneMeetingRoom(room)
	return cloneMeetingRoom(room), nil
}

func (s *MemoryMeetingStore) GetMeetingRoom(_ context.Context, id string) (MeetingRoom, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	room, ok := s.rooms[id]
	if !ok {
		return MeetingRoom{}, ErrMeetingRoomNotFound
	}
	return cloneMeetingRoom(room), nil
}

func (s *MemoryMeetingStore) ListMeetingRooms(_ context.Context, q MeetingRoomQuery) ([]MeetingRoom, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	rooms := make([]MeetingRoom, 0, len(s.rooms))
	for _, room := range s.rooms {
		if q.TenantID != "" && room.TenantID != q.TenantID {
			continue
		}
		if q.Status != "" && room.Status != q.Status {
			continue
		}
		rooms = append(rooms, cloneMeetingRoom(room))
	}
	sort.Slice(rooms, func(i, j int) bool { return rooms[i].CreatedAt.After(rooms[j].CreatedAt) })
	return paginateMeetingRooms(rooms, q.Offset, q.Limit), nil
}

func (s *MemoryMeetingStore) UpdateMeetingRoom(_ context.Context, room MeetingRoom) (MeetingRoom, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	current, ok := s.rooms[room.ID]
	if !ok {
		return MeetingRoom{}, ErrMeetingRoomNotFound
	}
	if room.Version != current.Version {
		return MeetingRoom{}, ErrMeetingConflict
	}
	room.Version++
	s.rooms[room.ID] = cloneMeetingRoom(room)
	return cloneMeetingRoom(room), nil
}

func (s *MemoryMeetingStore) UpsertMeetingParticipant(_ context.Context, participant MeetingParticipant) (MeetingParticipant, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.participants[participant.ID] = cloneMeetingParticipant(participant)
	return cloneMeetingParticipant(participant), nil
}

func (s *MemoryMeetingStore) ListMeetingParticipants(_ context.Context, roomID string) ([]MeetingParticipant, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	participants := make([]MeetingParticipant, 0, len(s.participants))
	for _, participant := range s.participants {
		if participant.RoomID == roomID {
			participants = append(participants, cloneMeetingParticipant(participant))
		}
	}
	sort.Slice(participants, func(i, j int) bool { return participants[i].JoinedAt.Before(participants[j].JoinedAt) })
	return participants, nil
}

func (s *MemoryMeetingStore) CreateMeetingRecording(_ context.Context, recording MeetingRecording) (MeetingRecording, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.recordings[recording.ID]; exists {
		return MeetingRecording{}, ErrMeetingConflict
	}
	s.recordings[recording.ID] = cloneMeetingRecording(recording)
	return cloneMeetingRecording(recording), nil
}

func (s *MemoryMeetingStore) GetMeetingRecording(_ context.Context, id string) (MeetingRecording, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	recording, ok := s.recordings[id]
	if !ok {
		return MeetingRecording{}, ErrMeetingRecordingNotFound
	}
	return cloneMeetingRecording(recording), nil
}

func (s *MemoryMeetingStore) ListMeetingRecordings(_ context.Context, roomID string) ([]MeetingRecording, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	recordings := make([]MeetingRecording, 0, len(s.recordings))
	for _, recording := range s.recordings {
		if recording.RoomID == roomID {
			recordings = append(recordings, cloneMeetingRecording(recording))
		}
	}
	sort.Slice(recordings, func(i, j int) bool { return recordings[i].StartedAt.After(recordings[j].StartedAt) })
	return recordings, nil
}

func (s *MemoryMeetingStore) UpdateMeetingRecording(_ context.Context, recording MeetingRecording) (MeetingRecording, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.recordings[recording.ID]; !ok {
		return MeetingRecording{}, ErrMeetingRecordingNotFound
	}
	s.recordings[recording.ID] = cloneMeetingRecording(recording)
	return cloneMeetingRecording(recording), nil
}

func (s *MemoryMeetingStore) AddMeetingSegment(_ context.Context, segment MeetingRecordingSegment) (MeetingRecordingSegment, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	recording, ok := s.recordings[segment.RecordingID]
	if !ok {
		return MeetingRecordingSegment{}, ErrMeetingRecordingNotFound
	}
	s.segments[segment.ID] = segment
	recording.SegmentCount++
	s.recordings[segment.RecordingID] = recording
	return segment, nil
}

func (s *MemoryMeetingStore) ListMeetingSegments(_ context.Context, recordingID string) ([]MeetingRecordingSegment, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	segments := make([]MeetingRecordingSegment, 0, len(s.segments))
	for _, segment := range s.segments {
		if segment.RecordingID == recordingID {
			segments = append(segments, segment)
		}
	}
	sort.Slice(segments, func(i, j int) bool { return segments[i].CreatedAt.Before(segments[j].CreatedAt) })
	return segments, nil
}

func (s *MemoryMeetingStore) AppendMeetingEvent(_ context.Context, event MeetingEvent) (MeetingEvent, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(event.Detail) == 0 {
		event.Detail = json.RawMessage(`{}`)
	}
	s.events[event.RoomID] = append(s.events[event.RoomID], event)
	return event, nil
}

func (s *MemoryMeetingStore) ListMeetingEvents(_ context.Context, roomID string, limit, offset int) ([]MeetingEvent, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	all := s.events[roomID]
	if offset >= len(all) {
		return []MeetingEvent{}, nil
	}
	end := len(all)
	if limit > 0 && offset+limit < end {
		end = offset + limit
	}
	events := make([]MeetingEvent, 0, end-offset)
	for i := end - 1; i >= offset; i-- {
		events = append(events, all[i])
	}
	return events, nil
}

func paginateMeetingRooms(rooms []MeetingRoom, offset, limit int) []MeetingRoom {
	if offset < 0 {
		offset = 0
	}
	if offset >= len(rooms) {
		return []MeetingRoom{}
	}
	end := len(rooms)
	if limit > 0 && offset+limit < end {
		end = offset + limit
	}
	return rooms[offset:end]
}

func cloneMeetingRoom(room MeetingRoom) MeetingRoom {
	if room.EndedAt != nil {
		ended := *room.EndedAt
		room.EndedAt = &ended
	}
	return room
}

func cloneMeetingParticipant(participant MeetingParticipant) MeetingParticipant {
	if participant.LeftAt != nil {
		left := *participant.LeftAt
		participant.LeftAt = &left
	}
	return participant
}

func cloneMeetingRecording(recording MeetingRecording) MeetingRecording {
	if recording.StoppedAt != nil {
		stopped := *recording.StoppedAt
		recording.StoppedAt = &stopped
	}
	return recording
}

func normalizeMeetingIdentifier(value string) string {
	return strings.TrimSpace(value)
}

func validMeetingIdentifier(value string) bool {
	value = normalizeMeetingIdentifier(value)
	if value == "" || len(value) > 128 {
		return false
	}
	for _, char := range value {
		switch {
		case char >= 'a' && char <= 'z', char >= 'A' && char <= 'Z', char >= '0' && char <= '9':
		case char == '-', char == '_', char == '.', char == ':':
		default:
			return false
		}
	}
	return true
}

func validMeetingRoomName(name string) bool {
	name = strings.TrimSpace(name)
	return name != "" && utf8.RuneCountInString(name) <= MaxMeetingRoomNameLength
}

func validMeetingDisplayName(name string) bool {
	name = strings.TrimSpace(name)
	return name != "" && utf8.RuneCountInString(name) <= MaxMeetingDisplayNameLength
}

func newMeetingID() string { return uuid.NewString() }
