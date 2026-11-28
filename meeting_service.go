package veritystream

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
)

// MeetingAction is the operation a caller wants to perform on a meeting room.
type MeetingAction string

const (
	MeetingActionJoin     MeetingAction = "join"
	MeetingActionRead     MeetingAction = "read"
	MeetingActionModerate MeetingAction = "moderate"
	MeetingActionRecord   MeetingAction = "record"
	MeetingActionManage   MeetingAction = "manage"
)

// MeetingPolicy authorizes an identity against a meeting room. Hosts can replace
// the default with IAM-derived RBAC without changing the service or handlers.
type MeetingPolicy func(ident Identity, room MeetingRoom, action MeetingAction) bool

// DefaultMeetingPolicy enforces tenant isolation. Admin/agent roles and the room
// host may moderate, record, and manage; other authenticated roles may join/read.
func DefaultMeetingPolicy(ident Identity, room MeetingRoom, action MeetingAction) bool {
	if normalizeMeetingIdentifier(ident.ClientID) == "" || ident.ClientID == "anonymous" {
		return false
	}
	role := IdentityRole(ident)
	if room.TenantID != "" && role != RoleAdmin && IdentityTenant(ident) != room.TenantID {
		return false
	}
	switch action {
	case MeetingActionJoin, MeetingActionRead:
		return role != RoleBot
	case MeetingActionModerate, MeetingActionRecord, MeetingActionManage:
		return role == RoleAdmin || role == RoleAgent || ident.ClientID == room.HostID
	default:
		return false
	}
}

// AuthorizeMeeting applies a meeting policy, falling back to DefaultMeetingPolicy.
func AuthorizeMeeting(ident Identity, room MeetingRoom, action MeetingAction, policy MeetingPolicy) bool {
	if policy == nil {
		policy = DefaultMeetingPolicy
	}
	return policy(ident, room, action)
}

// MeetingMetricsSnapshot is a point-in-time view of meeting counters.
type MeetingMetricsSnapshot struct {
	RoomsCreated       int64 `json:"rooms_created"`
	RoomsEnded         int64 `json:"rooms_ended"`
	ParticipantsJoined int64 `json:"participants_joined"`
	Presentations      int64 `json:"presentations"`
	RecordingsStarted  int64 `json:"recordings_started"`
	RecordingsStopped  int64 `json:"recordings_stopped"`
	SignalsRelayed     int64 `json:"signals_relayed"`
	ModerationActions  int64 `json:"moderation_actions"`
}

// MeetingMetrics collects opt-in counters. It is safe for concurrent use.
type MeetingMetrics struct {
	roomsCreated       atomic.Int64
	roomsEnded         atomic.Int64
	participantsJoined atomic.Int64
	presentations      atomic.Int64
	recordingsStarted  atomic.Int64
	recordingsStopped  atomic.Int64
	signalsRelayed     atomic.Int64
	moderationActions  atomic.Int64
}

// Snapshot returns a consistent-enough point-in-time view of the counters.
func (m *MeetingMetrics) Snapshot() MeetingMetricsSnapshot {
	if m == nil {
		return MeetingMetricsSnapshot{}
	}
	return MeetingMetricsSnapshot{
		RoomsCreated:       m.roomsCreated.Load(),
		RoomsEnded:         m.roomsEnded.Load(),
		ParticipantsJoined: m.participantsJoined.Load(),
		Presentations:      m.presentations.Load(),
		RecordingsStarted:  m.recordingsStarted.Load(),
		RecordingsStopped:  m.recordingsStopped.Load(),
		SignalsRelayed:     m.signalsRelayed.Load(),
		ModerationActions:  m.moderationActions.Load(),
	}
}

// MeetingService coordinates meeting persistence, authorization, and real-time
// control events. It never owns user identity or media transport.
type MeetingService struct {
	store   MeetingStore
	hub     *Hub
	policy  MeetingPolicy
	clock   SupportClock
	metrics *MeetingMetrics
}

// MeetingServiceOption configures a MeetingService.
type MeetingServiceOption func(*MeetingService)

// WithMeetingClock injects a deterministic clock.
func WithMeetingClock(clock SupportClock) MeetingServiceOption {
	return func(s *MeetingService) {
		if clock != nil {
			s.clock = clock
		}
	}
}

// WithMeetingHub enables meeting control events on the real-time hub. Chat uses
// the same room ID, so existing Hub chat handlers work without extra wiring.
func WithMeetingHub(hub *Hub) MeetingServiceOption {
	return func(s *MeetingService) { s.hub = hub }
}

// WithMeetingMetrics enables opt-in meeting counters.
func WithMeetingMetrics(metrics *MeetingMetrics) MeetingServiceOption {
	return func(s *MeetingService) { s.metrics = metrics }
}

// NewMeetingService constructs a meeting service. Store is required; Hub is optional.
func NewMeetingService(store MeetingStore, policy MeetingPolicy, opts ...MeetingServiceOption) (*MeetingService, error) {
	if store == nil {
		return nil, errors.New("veritystream: meeting service requires a MeetingStore")
	}
	if policy == nil {
		policy = DefaultMeetingPolicy
	}
	service := &MeetingService{store: store, policy: policy, clock: SupportSystemClock{}}
	for _, opt := range opts {
		if opt != nil {
			opt(service)
		}
	}
	return service, nil
}

// Store returns the configured meeting store.
func (s *MeetingService) Store() MeetingStore { return s.store }

// Hub returns the configured real-time hub, if any.
func (s *MeetingService) Hub() *Hub { return s.hub }

// Metrics returns the configured metrics collector, if any.
func (s *MeetingService) Metrics() *MeetingMetrics { return s.metrics }

// CreateRoom creates a tenant-scoped meeting room hosted by the caller.
func (s *MeetingService) CreateRoom(ctx context.Context, ident Identity, name string) (MeetingRoom, error) {
	if normalizeMeetingIdentifier(ident.ClientID) == "" {
		return MeetingRoom{}, ErrMeetingIdentityRequired
	}
	if !validMeetingRoomName(name) {
		return MeetingRoom{}, fmt.Errorf("%w: invalid room name", ErrMeetingInvalidRequest)
	}
	now := s.clock.Now()
	room := MeetingRoom{
		ID:        newMeetingID(),
		TenantID:  IdentityTenant(ident),
		Name:      strings.TrimSpace(name),
		HostID:    ident.ClientID,
		Status:    MeetingRoomActive,
		Version:   1,
		CreatedAt: now,
	}
	created, err := s.store.CreateMeetingRoom(ctx, room)
	if err != nil {
		return MeetingRoom{}, err
	}
	s.appendEvent(ctx, created.ID, ident.ClientID, "room_created", map[string]any{"name": created.Name})
	s.metricsRecord(func(m *MeetingMetrics) { m.roomsCreated.Add(1) })
	return created, nil
}

// GetRoom returns a room the identity may read.
func (s *MeetingService) GetRoom(ctx context.Context, ident Identity, roomID string) (MeetingRoom, error) {
	room, err := s.loadRoom(ctx, roomID, ident, MeetingActionRead)
	if err != nil {
		return MeetingRoom{}, err
	}
	return room, nil
}

// AuthorizeRoom returns a room after checking the requested action. Handlers use
// this so WebSocket upgrades enforce the same policy as REST mutations.
func (s *MeetingService) AuthorizeRoom(ctx context.Context, ident Identity, roomID string, action MeetingAction) (MeetingRoom, error) {
	return s.loadRoom(ctx, roomID, ident, action)
}

// ListRooms lists rooms visible to the caller's tenant.
func (s *MeetingService) ListRooms(ctx context.Context, ident Identity, q MeetingRoomQuery) ([]MeetingRoom, error) {
	if normalizeMeetingIdentifier(ident.ClientID) == "" {
		return nil, ErrMeetingIdentityRequired
	}
	if q.Status != "" && q.Status != MeetingRoomActive && q.Status != MeetingRoomEnded {
		return nil, fmt.Errorf("%w: invalid room status", ErrMeetingInvalidRequest)
	}
	q.TenantID = IdentityTenant(ident)
	if IdentityRole(ident) == RoleAdmin {
		q.TenantID = strings.TrimSpace(q.TenantID)
	}
	q.Limit = normalizeMeetingPageSize(q.Limit, MaxMeetingPageSize)
	if q.Offset < 0 {
		return nil, fmt.Errorf("%w: invalid offset", ErrMeetingInvalidRequest)
	}
	return s.store.ListMeetingRooms(ctx, q)
}

// EndRoom ends an active room. The operation is version-guarded against concurrent changes.
func (s *MeetingService) EndRoom(ctx context.Context, ident Identity, roomID string) (MeetingRoom, error) {
	room, err := s.loadRoom(ctx, roomID, ident, MeetingActionManage)
	if err != nil {
		return MeetingRoom{}, err
	}
	if room.Status == MeetingRoomEnded {
		return MeetingRoom{}, ErrMeetingRoomEnded
	}
	now := s.clock.Now()
	room.Status = MeetingRoomEnded
	room.EndedAt = &now
	updated, err := s.store.UpdateMeetingRoom(ctx, room)
	if err != nil {
		return MeetingRoom{}, err
	}
	s.appendEvent(ctx, room.ID, ident.ClientID, "room_ended", nil)
	s.publishMeetingEvent(room.ID, ident.ClientID, "room_ended", map[string]any{})
	s.metricsRecord(func(m *MeetingMetrics) { m.roomsEnded.Add(1) })
	return updated, nil
}

// Join registers a participant. Presenter role is granted only when the room has
// no presenter; the host may explicitly transfer it with SetPresenter.
func (s *MeetingService) Join(ctx context.Context, ident Identity, roomID, displayName string, requestPresenter bool) (MeetingParticipant, MeetingRoom, error) {
	room, err := s.loadRoom(ctx, roomID, ident, MeetingActionJoin)
	if err != nil {
		return MeetingParticipant{}, MeetingRoom{}, err
	}
	if room.Status != MeetingRoomActive {
		return MeetingParticipant{}, MeetingRoom{}, ErrMeetingRoomEnded
	}
	if !validMeetingDisplayName(displayName) {
		return MeetingParticipant{}, MeetingRoom{}, fmt.Errorf("%w: invalid display name", ErrMeetingInvalidRequest)
	}
	role := MeetingRoleViewer
	if ident.ClientID == room.HostID {
		role = MeetingRoleHost
	} else if requestPresenter && room.PresenterID == "" {
		role = MeetingRolePresenter
	}
	participant := MeetingParticipant{
		ID:          newMeetingID(),
		RoomID:      room.ID,
		UserID:      ident.ClientID,
		DisplayName: strings.TrimSpace(displayName),
		Role:        role,
		JoinedAt:    s.clock.Now(),
	}
	if role == MeetingRolePresenter {
		room.PresenterID = participant.ID
		assigned, err := s.store.UpdateMeetingRoom(ctx, room)
		if err != nil {
			return MeetingParticipant{}, MeetingRoom{}, err
		}
		room = assigned
	}
	saved, err := s.store.UpsertMeetingParticipant(ctx, participant)
	if err != nil {
		return MeetingParticipant{}, MeetingRoom{}, err
	}
	s.appendEvent(ctx, room.ID, ident.ClientID, "participant_joined", map[string]any{"participant_id": saved.ID, "role": saved.Role})
	s.publishMeetingEvent(room.ID, ident.ClientID, "participant_joined", map[string]any{"participant_id": saved.ID, "role": saved.Role})
	s.metricsRecord(func(m *MeetingMetrics) { m.participantsJoined.Add(1) })
	return saved, room, nil
}

// Leave marks a participant as left and clears the presenter slot when needed.
func (s *MeetingService) Leave(ctx context.Context, ident Identity, roomID, participantID string) (MeetingRoom, error) {
	room, err := s.loadRoom(ctx, roomID, ident, MeetingActionJoin)
	if err != nil {
		return MeetingRoom{}, err
	}
	participant, err := s.getParticipant(ctx, roomID, participantID)
	if err != nil {
		return MeetingRoom{}, err
	}
	if participant.UserID != ident.ClientID && !AuthorizeMeeting(ident, room, MeetingActionModerate, s.policy) {
		return MeetingRoom{}, ErrMeetingAccessDenied
	}
	now := s.clock.Now()
	participant.LeftAt = &now
	if _, err := s.store.UpsertMeetingParticipant(ctx, participant); err != nil {
		return MeetingRoom{}, err
	}
	if room.PresenterID == participant.ID {
		room.PresenterID = ""
		updated, err := s.store.UpdateMeetingRoom(ctx, room)
		if err != nil {
			return MeetingRoom{}, err
		}
		room = updated
	}
	s.appendEvent(ctx, room.ID, ident.ClientID, "participant_left", map[string]any{"participant_id": participant.ID})
	s.publishMeetingEvent(room.ID, ident.ClientID, "participant_left", map[string]any{"participant_id": participant.ID, "presenter_id": room.PresenterID})
	return room, nil
}

// Participants lists participants for a room. Left participants are included so
// hosts can audit attendance; clients should filter on left_at.
func (s *MeetingService) Participants(ctx context.Context, ident Identity, roomID string) ([]MeetingParticipant, error) {
	if _, err := s.loadRoom(ctx, roomID, ident, MeetingActionRead); err != nil {
		return nil, err
	}
	return s.store.ListMeetingParticipants(ctx, roomID)
}

// SetPresenter transfers the single presenter slot to an active participant.
func (s *MeetingService) SetPresenter(ctx context.Context, ident Identity, roomID, participantID string) (MeetingRoom, error) {
	room, err := s.loadRoom(ctx, roomID, ident, MeetingActionModerate)
	if err != nil {
		return MeetingRoom{}, err
	}
	participant, err := s.getParticipant(ctx, roomID, participantID)
	if err != nil {
		return MeetingRoom{}, err
	}
	if participant.LeftAt != nil {
		return MeetingRoom{}, ErrMeetingParticipantNotFound
	}
	room.PresenterID = participant.ID
	updated, err := s.store.UpdateMeetingRoom(ctx, room)
	if err != nil {
		return MeetingRoom{}, err
	}
	s.appendEvent(ctx, room.ID, ident.ClientID, "presenter_changed", map[string]any{"participant_id": participant.ID})
	s.publishMeetingEvent(room.ID, ident.ClientID, "presenter_changed", map[string]any{"participant_id": participant.ID})
	s.metricsRecord(func(m *MeetingMetrics) { m.presentations.Add(1) })
	return updated, nil
}

// Mute changes a participant's mute state. Only moderators may mute others;
// participants may mute themselves.
func (s *MeetingService) Mute(ctx context.Context, ident Identity, roomID, participantID string, muted bool) (MeetingParticipant, error) {
	room, err := s.loadRoom(ctx, roomID, ident, MeetingActionJoin)
	if err != nil {
		return MeetingParticipant{}, err
	}
	participant, err := s.getParticipant(ctx, roomID, participantID)
	if err != nil {
		return MeetingParticipant{}, err
	}
	if participant.UserID != ident.ClientID && !AuthorizeMeeting(ident, room, MeetingActionModerate, s.policy) {
		return MeetingParticipant{}, ErrMeetingAccessDenied
	}
	participant.Muted = muted
	saved, err := s.store.UpsertMeetingParticipant(ctx, participant)
	if err != nil {
		return MeetingParticipant{}, err
	}
	s.appendEvent(ctx, room.ID, ident.ClientID, "participant_muted", map[string]any{"participant_id": saved.ID, "muted": muted})
	s.publishMeetingEvent(room.ID, ident.ClientID, "participant_muted", map[string]any{"participant_id": saved.ID, "muted": muted})
	s.metricsRecord(func(m *MeetingMetrics) { m.moderationActions.Add(1) })
	return saved, nil
}

// Kick removes an active participant from the room.
func (s *MeetingService) Kick(ctx context.Context, ident Identity, roomID, participantID string) error {
	room, err := s.loadRoom(ctx, roomID, ident, MeetingActionModerate)
	if err != nil {
		return err
	}
	participant, err := s.getParticipant(ctx, roomID, participantID)
	if err != nil {
		return err
	}
	if participant.UserID == ident.ClientID {
		return fmt.Errorf("%w: moderators cannot kick themselves; use leave", ErrMeetingInvalidRequest)
	}
	now := s.clock.Now()
	participant.LeftAt = &now
	if _, err := s.store.UpsertMeetingParticipant(ctx, participant); err != nil {
		return err
	}
	if room.PresenterID == participant.ID {
		room.PresenterID = ""
		if _, err := s.store.UpdateMeetingRoom(ctx, room); err != nil {
			return err
		}
	}
	s.appendEvent(ctx, room.ID, ident.ClientID, "participant_kicked", map[string]any{"participant_id": participant.ID})
	s.publishMeetingEvent(room.ID, ident.ClientID, "participant_kicked", map[string]any{"participant_id": participant.ID})
	s.metricsRecord(func(m *MeetingMetrics) { m.moderationActions.Add(1) })
	return nil
}

// RaiseHand toggles a participant's hand state. Participants may only change their own.
func (s *MeetingService) RaiseHand(ctx context.Context, ident Identity, roomID, participantID string, raised bool) (MeetingParticipant, error) {
	room, err := s.loadRoom(ctx, roomID, ident, MeetingActionJoin)
	if err != nil {
		return MeetingParticipant{}, err
	}
	participant, err := s.getParticipant(ctx, roomID, participantID)
	if err != nil {
		return MeetingParticipant{}, err
	}
	if participant.UserID != ident.ClientID && !AuthorizeMeeting(ident, room, MeetingActionModerate, s.policy) {
		return MeetingParticipant{}, ErrMeetingAccessDenied
	}
	participant.HandRaised = raised
	saved, err := s.store.UpsertMeetingParticipant(ctx, participant)
	if err != nil {
		return MeetingParticipant{}, err
	}
	s.appendEvent(ctx, room.ID, ident.ClientID, "hand_raised", map[string]any{"participant_id": saved.ID, "raised": raised})
	s.publishMeetingEvent(room.ID, ident.ClientID, "hand_raised", map[string]any{"participant_id": saved.ID, "raised": raised})
	return saved, nil
}

// StartRecording creates recording metadata. Media segments are uploaded through
// the host's StorageBackend and attached with AddRecordingSegment.
func (s *MeetingService) StartRecording(ctx context.Context, ident Identity, roomID string) (MeetingRecording, error) {
	room, err := s.loadRoom(ctx, roomID, ident, MeetingActionRecord)
	if err != nil {
		return MeetingRecording{}, err
	}
	if room.Status != MeetingRoomActive {
		return MeetingRecording{}, ErrMeetingRoomEnded
	}
	existing, err := s.store.ListMeetingRecordings(ctx, room.ID)
	if err != nil {
		return MeetingRecording{}, err
	}
	for _, item := range existing {
		if item.Status == MeetingRecordingActive {
			return MeetingRecording{}, fmt.Errorf("%w: an active recording already exists", ErrMeetingConflict)
		}
	}
	recording := MeetingRecording{
		ID:        newMeetingID(),
		RoomID:    room.ID,
		StartedBy: ident.ClientID,
		Status:    MeetingRecordingActive,
		StartedAt: s.clock.Now(),
	}
	created, err := s.store.CreateMeetingRecording(ctx, recording)
	if err != nil {
		return MeetingRecording{}, err
	}
	s.appendEvent(ctx, room.ID, ident.ClientID, "recording_started", map[string]any{"recording_id": created.ID})
	s.publishMeetingEvent(room.ID, ident.ClientID, "recording_started", map[string]any{"recording_id": created.ID})
	s.metricsRecord(func(m *MeetingMetrics) { m.recordingsStarted.Add(1) })
	return created, nil
}

// StopRecording closes an active recording.
func (s *MeetingService) StopRecording(ctx context.Context, ident Identity, roomID, recordingID string) (MeetingRecording, error) {
	room, err := s.loadRoom(ctx, roomID, ident, MeetingActionRecord)
	if err != nil {
		return MeetingRecording{}, err
	}
	recording, err := s.getRecording(ctx, recordingID, room.ID)
	if err != nil {
		return MeetingRecording{}, err
	}
	if recording.Status == MeetingRecordingStopped {
		return MeetingRecording{}, fmt.Errorf("%w: recording already stopped", ErrMeetingConflict)
	}
	now := s.clock.Now()
	recording.Status = MeetingRecordingStopped
	recording.StoppedAt = &now
	updated, err := s.store.UpdateMeetingRecording(ctx, recording)
	if err != nil {
		return MeetingRecording{}, err
	}
	s.appendEvent(ctx, room.ID, ident.ClientID, "recording_stopped", map[string]any{"recording_id": updated.ID})
	s.publishMeetingEvent(room.ID, ident.ClientID, "recording_stopped", map[string]any{"recording_id": updated.ID})
	s.metricsRecord(func(m *MeetingMetrics) { m.recordingsStopped.Add(1) })
	return updated, nil
}

// AddRecordingSegment registers an uploaded media file against a recording.
func (s *MeetingService) AddRecordingSegment(ctx context.Context, ident Identity, roomID, recordingID, fileID, contentType string, durationMS int64) (MeetingRecordingSegment, error) {
	room, err := s.loadRoom(ctx, roomID, ident, MeetingActionRecord)
	if err != nil {
		return MeetingRecordingSegment{}, err
	}
	if !validMeetingIdentifier(fileID) {
		return MeetingRecordingSegment{}, fmt.Errorf("%w: invalid file ID", ErrMeetingInvalidRequest)
	}
	contentType = strings.ToLower(strings.TrimSpace(contentType))
	if contentType == "" || len(contentType) > MaxMeetingSegmentContentTypeLen || strings.ContainsAny(contentType, "\r\n") {
		return MeetingRecordingSegment{}, fmt.Errorf("%w: invalid content type", ErrMeetingInvalidRequest)
	}
	if durationMS < 0 {
		return MeetingRecordingSegment{}, fmt.Errorf("%w: invalid duration", ErrMeetingInvalidRequest)
	}
	recording, err := s.getRecording(ctx, recordingID, room.ID)
	if err != nil {
		return MeetingRecordingSegment{}, err
	}
	if recording.Status != MeetingRecordingActive {
		return MeetingRecordingSegment{}, fmt.Errorf("%w: recording is not active", ErrMeetingConflict)
	}
	segment := MeetingRecordingSegment{
		ID:          newMeetingID(),
		RecordingID: recording.ID,
		FileID:      fileID,
		ContentType: contentType,
		DurationMS:  durationMS,
		CreatedAt:   s.clock.Now(),
	}
	saved, err := s.store.AddMeetingSegment(ctx, segment)
	if err != nil {
		return MeetingRecordingSegment{}, err
	}
	s.appendEvent(ctx, room.ID, ident.ClientID, "recording_segment", map[string]any{"recording_id": recording.ID, "segment_id": saved.ID})
	return saved, nil
}

// Recordings lists recordings for a room.
func (s *MeetingService) Recordings(ctx context.Context, ident Identity, roomID string) ([]MeetingRecording, error) {
	if _, err := s.loadRoom(ctx, roomID, ident, MeetingActionRead); err != nil {
		return nil, err
	}
	return s.store.ListMeetingRecordings(ctx, roomID)
}

// Recording returns one recording and verifies it belongs to the room.
func (s *MeetingService) Recording(ctx context.Context, ident Identity, roomID, recordingID string) (MeetingRecording, error) {
	if _, err := s.loadRoom(ctx, roomID, ident, MeetingActionRead); err != nil {
		return MeetingRecording{}, err
	}
	return s.getRecording(ctx, recordingID, roomID)
}

// RecordingSegments returns playback metadata for a recording.
func (s *MeetingService) RecordingSegments(ctx context.Context, ident Identity, roomID, recordingID string) ([]MeetingRecordingSegment, error) {
	if _, err := s.loadRoom(ctx, roomID, ident, MeetingActionRead); err != nil {
		return nil, err
	}
	if _, err := s.getRecording(ctx, recordingID, roomID); err != nil {
		return nil, err
	}
	return s.store.ListMeetingSegments(ctx, recordingID)
}

// Events returns auditable meeting events, newest first.
func (s *MeetingService) Events(ctx context.Context, ident Identity, roomID string, limit, offset int) ([]MeetingEvent, error) {
	if _, err := s.loadRoom(ctx, roomID, ident, MeetingActionRead); err != nil {
		return nil, err
	}
	if limit <= 0 || limit > MaxMeetingEventsPerRequest {
		limit = MaxMeetingEventsPerRequest
	}
	if offset < 0 {
		return nil, fmt.Errorf("%w: invalid offset", ErrMeetingInvalidRequest)
	}
	return s.store.ListMeetingEvents(ctx, roomID, limit, offset)
}

func (s *MeetingService) loadRoom(ctx context.Context, roomID string, ident Identity, action MeetingAction) (MeetingRoom, error) {
	if normalizeMeetingIdentifier(ident.ClientID) == "" {
		return MeetingRoom{}, ErrMeetingIdentityRequired
	}
	if !validMeetingIdentifier(roomID) {
		return MeetingRoom{}, fmt.Errorf("%w: invalid room ID", ErrMeetingInvalidRequest)
	}
	room, err := s.store.GetMeetingRoom(ctx, roomID)
	if err != nil {
		if errors.Is(err, ErrMeetingRoomNotFound) {
			return MeetingRoom{}, ErrMeetingRoomNotFound
		}
		return MeetingRoom{}, err
	}
	if !AuthorizeMeeting(ident, room, action, s.policy) {
		return MeetingRoom{}, ErrMeetingAccessDenied
	}
	return room, nil
}

func (s *MeetingService) getParticipant(ctx context.Context, roomID, participantID string) (MeetingParticipant, error) {
	if !validMeetingIdentifier(participantID) {
		return MeetingParticipant{}, fmt.Errorf("%w: invalid participant ID", ErrMeetingInvalidRequest)
	}
	participants, err := s.store.ListMeetingParticipants(ctx, roomID)
	if err != nil {
		return MeetingParticipant{}, err
	}
	for _, participant := range participants {
		if participant.ID == participantID {
			return participant, nil
		}
	}
	return MeetingParticipant{}, ErrMeetingParticipantNotFound
}

func (s *MeetingService) getRecording(ctx context.Context, recordingID, roomID string) (MeetingRecording, error) {
	if !validMeetingIdentifier(recordingID) {
		return MeetingRecording{}, fmt.Errorf("%w: invalid recording ID", ErrMeetingInvalidRequest)
	}
	recording, err := s.store.GetMeetingRecording(ctx, recordingID)
	if err != nil {
		if errors.Is(err, ErrMeetingRecordingNotFound) {
			return MeetingRecording{}, ErrMeetingRecordingNotFound
		}
		return MeetingRecording{}, err
	}
	if recording.RoomID != roomID {
		return MeetingRecording{}, ErrMeetingRecordingNotFound
	}
	return recording, nil
}

func (s *MeetingService) appendEvent(ctx context.Context, roomID, actorID, eventType string, detail map[string]any) {
	raw, err := json.Marshal(detail)
	if err != nil || len(raw) == 0 {
		raw = json.RawMessage(`{}`)
	}
	_, _ = s.store.AppendMeetingEvent(ctx, MeetingEvent{
		ID:        newMeetingID(),
		RoomID:    roomID,
		ActorID:   actorID,
		Type:      eventType,
		Detail:    raw,
		CreatedAt: s.clock.Now(),
	})
}

func (s *MeetingService) publishMeetingEvent(roomID, actorID, eventType string, detail map[string]any) {
	if s.hub == nil {
		return
	}
	raw, err := json.Marshal(detail)
	if err != nil || len(raw) == 0 {
		raw = json.RawMessage(`{}`)
	}
	s.hub.Publish(Message{
		ID:        newMeetingID(),
		RoomID:    roomID,
		SenderID:  actorID,
		Type:      MsgMeetingEvent,
		Payload:   raw,
		CreatedAt: s.clock.Now(),
	})
}

func (s *MeetingService) metricsRecord(record func(*MeetingMetrics)) {
	if s.metrics != nil {
		record(s.metrics)
	}
}

func normalizeMeetingPageSize(value, max int) int {
	if value <= 0 {
		return 50
	}
	if value > max {
		return max
	}
	return value
}
