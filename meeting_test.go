package veritystream_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/Natykufsky/veritystream"
)

func meetingIdentity(id, role, tenant string) veritystream.Identity {
	return veritystream.Identity{
		ClientID:   id,
		SenderName: id,
		Metadata: map[string]string{
			veritystream.IdentityRoleKey:   role,
			veritystream.IdentityTenantKey: tenant,
		},
	}
}

func newMeetingTestService(t *testing.T, opts ...veritystream.MeetingServiceOption) (*veritystream.MeetingService, *veritystream.MemoryMeetingStore) {
	t.Helper()
	store := veritystream.NewMemoryMeetingStore()
	service, err := veritystream.NewMeetingService(store, nil, opts...)
	if err != nil {
		t.Fatal(err)
	}
	return service, store
}

func TestMeetingService_LifecycleTenancyAndModeration(t *testing.T) {
	ctx := context.Background()
	service, _ := newMeetingTestService(t)
	host := meetingIdentity("host-1", veritystream.RoleAgent, "tenant-a")
	viewer := meetingIdentity("viewer-1", veritystream.RoleCustomer, "tenant-a")
	outsider := meetingIdentity("outsider-1", veritystream.RoleCustomer, "tenant-b")

	room, err := service.CreateRoom(ctx, host, "Design sync")
	if err != nil {
		t.Fatal(err)
	}
	if room.TenantID != "tenant-a" || room.HostID != host.ClientID || room.Status != veritystream.MeetingRoomActive {
		t.Fatalf("unexpected room: %+v", room)
	}
	if _, err := service.GetRoom(ctx, outsider, room.ID); !errors.Is(err, veritystream.ErrMeetingAccessDenied) {
		t.Fatalf("cross-tenant get err = %v", err)
	}
	otherRoom, err := service.CreateRoom(ctx, outsider, "Other")
	if err != nil || otherRoom.TenantID != "tenant-b" {
		t.Fatalf("outsider room = %+v, err = %v", otherRoom, err)
	}

	hostParticipant, room, err := service.Join(ctx, host, room.ID, "Host", true)
	if err != nil {
		t.Fatal(err)
	}
	if hostParticipant.Role != veritystream.MeetingRoleHost || room.PresenterID != "" {
		t.Fatalf("host join = %+v, room = %+v", hostParticipant, room)
	}
	presenter, room, err := service.Join(ctx, viewer, room.ID, "Presenter", true)
	if err != nil {
		t.Fatal(err)
	}
	if presenter.Role != veritystream.MeetingRolePresenter || room.PresenterID != presenter.ID {
		t.Fatalf("presenter join = %+v, room = %+v", presenter, room)
	}
	lateViewer, _, err := service.Join(ctx, meetingIdentity("viewer-2", veritystream.RoleCustomer, "tenant-a"), room.ID, "Viewer", true)
	if err != nil {
		t.Fatal(err)
	}
	if lateViewer.Role != veritystream.MeetingRoleViewer {
		t.Fatalf("single-presenter rule broken: %+v", lateViewer)
	}
	if _, err := service.SetPresenter(ctx, viewer, room.ID, lateViewer.ID); !errors.Is(err, veritystream.ErrMeetingAccessDenied) {
		t.Fatalf("viewer transfer err = %v", err)
	}
	room, err = service.SetPresenter(ctx, host, room.ID, lateViewer.ID)
	if err != nil || room.PresenterID != lateViewer.ID {
		t.Fatalf("host transfer room = %+v, err = %v", room, err)
	}
	if _, err := service.Mute(ctx, viewer, room.ID, hostParticipant.ID, true); !errors.Is(err, veritystream.ErrMeetingAccessDenied) {
		t.Fatalf("viewer mute other err = %v", err)
	}
	muted, err := service.Mute(ctx, viewer, room.ID, presenter.ID, true)
	if err != nil || !muted.Muted {
		t.Fatalf("mute self = %+v, err = %v", muted, err)
	}
	if _, err := service.Mute(ctx, host, room.ID, presenter.ID, true); err != nil {
		t.Fatal(err)
	}
	if err := service.Kick(ctx, host, room.ID, presenter.ID); err != nil {
		t.Fatal(err)
	}
	participants, err := service.Participants(ctx, host, room.ID)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, participant := range participants {
		if participant.ID == presenter.ID {
			found = participant.LeftAt != nil
		}
	}
	if !found {
		t.Fatalf("kicked participant was not marked left: %+v", participants)
	}
	events, err := service.Events(ctx, host, room.ID, 50, 0)
	if err != nil || len(events) < 5 {
		t.Fatalf("events = %d, err = %v", len(events), err)
	}
	ended, err := service.EndRoom(ctx, host, room.ID)
	if err != nil || ended.Status != veritystream.MeetingRoomEnded {
		t.Fatalf("end room = %+v, err = %v", ended, err)
	}
	if _, _, err := service.Join(ctx, viewer, room.ID, "Late", false); !errors.Is(err, veritystream.ErrMeetingRoomEnded) {
		t.Fatalf("join ended room err = %v", err)
	}
}

func TestMeetingService_RecordingAndPlayback(t *testing.T) {
	ctx := context.Background()
	service, _ := newMeetingTestService(t)
	host := meetingIdentity("host-2", veritystream.RoleAgent, "tenant-a")
	viewer := meetingIdentity("viewer-2", veritystream.RoleCustomer, "tenant-a")
	room, err := service.CreateRoom(ctx, host, "Recording sync")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := service.StartRecording(ctx, viewer, room.ID); !errors.Is(err, veritystream.ErrMeetingAccessDenied) {
		t.Fatalf("viewer recording err = %v", err)
	}
	recording, err := service.StartRecording(ctx, host, room.ID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := service.StartRecording(ctx, host, room.ID); !errors.Is(err, veritystream.ErrMeetingConflict) {
		t.Fatalf("duplicate recording err = %v", err)
	}
	if _, err := service.AddRecordingSegment(ctx, host, room.ID, recording.ID, "../bad", "video/webm", 100); !errors.Is(err, veritystream.ErrMeetingInvalidRequest) {
		t.Fatalf("invalid file err = %v", err)
	}
	segment, err := service.AddRecordingSegment(ctx, host, room.ID, recording.ID, "file-123", "video/webm", 1500)
	if err != nil {
		t.Fatal(err)
	}
	if segment.RecordingID != recording.ID || segment.FileID != "file-123" {
		t.Fatalf("segment = %+v", segment)
	}
	segments, err := service.RecordingSegments(ctx, viewer, room.ID, recording.ID)
	if err != nil || len(segments) != 1 {
		t.Fatalf("segments = %+v, err = %v", segments, err)
	}
	stopped, err := service.StopRecording(ctx, host, room.ID, recording.ID)
	if err != nil || stopped.Status != veritystream.MeetingRecordingStopped || stopped.StoppedAt == nil {
		t.Fatalf("stopped = %+v, err = %v", stopped, err)
	}
	if _, err := service.StopRecording(ctx, host, room.ID, recording.ID); !errors.Is(err, veritystream.ErrMeetingConflict) {
		t.Fatalf("double stop err = %v", err)
	}
	other, err := service.CreateRoom(ctx, host, "Other room")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := service.Recording(ctx, host, other.ID, recording.ID); !errors.Is(err, veritystream.ErrMeetingRecordingNotFound) {
		t.Fatalf("cross-room recording err = %v", err)
	}
}

func TestMeetingService_EventsNewestFirst(t *testing.T) {
	ctx := context.Background()
	service, _ := newMeetingTestService(t)
	host := meetingIdentity("host-events", veritystream.RoleAgent, "tenant-a")
	room, err := service.CreateRoom(ctx, host, "Event order sync")
	if err != nil {
		t.Fatal(err)
	}
	participant, _, err := service.Join(ctx, host, room.ID, "Host", false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := service.RaiseHand(ctx, host, room.ID, participant.ID, true); err != nil {
		t.Fatal(err)
	}
	events, err := service.Events(ctx, host, room.ID, 50, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(events) < 2 || events[0].Type != "hand_raised" || events[len(events)-1].Type != "room_created" {
		t.Fatalf("events are not newest first: %+v", events)
	}
}

func TestMeetingService_HubEventsAndMetrics(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	hub := veritystream.NewHub(nil)
	events := make(chan veritystream.Message, 8)
	hub.OnMessage(func(msg veritystream.Message) {
		if msg.Type == veritystream.MsgMeetingEvent {
			select {
			case events <- msg:
			default:
			}
		}
	})
	go hub.Run(ctx)
	metrics := &veritystream.MeetingMetrics{}
	service, _ := newMeetingTestService(t, veritystream.WithMeetingHub(hub), veritystream.WithMeetingMetrics(metrics))
	host := meetingIdentity("host-3", veritystream.RoleAgent, "tenant-a")
	room, err := service.CreateRoom(ctx, host, "Metrics sync")
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := service.Join(ctx, host, room.ID, "Host", false); err != nil {
		t.Fatal(err)
	}
	select {
	case msg := <-events:
		if msg.RoomID != room.ID {
			t.Fatalf("event room = %q", msg.RoomID)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("meeting event was not published to hub")
	}
	snapshot := metrics.Snapshot()
	if snapshot.RoomsCreated != 1 || snapshot.ParticipantsJoined != 1 {
		t.Fatalf("metrics = %+v", snapshot)
	}
}
