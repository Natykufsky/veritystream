package veritystream_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/Natykufsky/veritystream"
	"github.com/gorilla/websocket"
)

type meetingSignalEnvelope struct {
	Type        string `json:"type"`
	From        string `json:"from"`
	To          string `json:"to"`
	SDP         string `json:"sdp"`
	Code        string `json:"code"`
	Message     string `json:"message"`
	Participant *struct {
		ID   string `json:"id"`
		Role string `json:"role"`
	} `json:"participant"`
	Error *struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
}

func meetingSignalResolver(r *http.Request) (veritystream.Identity, error) {
	id := r.Header.Get("X-Test-Id")
	if id == "" {
		return veritystream.Identity{}, http.ErrNoCookie
	}
	return meetingIdentity(id, r.Header.Get("X-Test-Role"), r.Header.Get("X-Test-Tenant")), nil
}

func newMeetingSignalServer(t *testing.T) (*httptest.Server, *veritystream.MeetingService) {
	t.Helper()
	service, _ := newMeetingTestService(t)
	handler, err := veritystream.MeetingSignalHandler(veritystream.MeetingSignalConfig{
		Service:          service,
		IdentityResolver: meetingSignalResolver,
	})
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	return server, service
}

func dialMeetingSignal(t *testing.T, server *httptest.Server, roomID, id, role, tenant, name string, presenter bool) *websocket.Conn {
	t.Helper()
	url := "ws" + strings.TrimPrefix(server.URL, "http") + "/signal?room=" + url.QueryEscape(roomID) + "&name=" + url.QueryEscape(name)
	if presenter {
		url += "&presenter=true"
	}
	headers := http.Header{
		"X-Test-Id":     []string{id},
		"X-Test-Role":   []string{role},
		"X-Test-Tenant": []string{tenant},
	}
	conn, _, err := websocket.DefaultDialer.Dial(url, headers)
	if err != nil {
		t.Fatalf("dial %s: %v", id, err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func readMeetingSignal(t *testing.T, conn *websocket.Conn, types ...string) meetingSignalEnvelope {
	t.Helper()
	_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	for {
		_, data, err := conn.ReadMessage()
		if err != nil {
			t.Fatalf("read signal: %v", err)
		}
		var envelope meetingSignalEnvelope
		if err := json.Unmarshal(data, &envelope); err != nil {
			t.Fatalf("decode signal %q: %v", data, err)
		}
		for _, wanted := range types {
			if envelope.Type == wanted {
				return envelope
			}
		}
	}
}

func writeMeetingSignal(t *testing.T, conn *websocket.Conn, value any) {
	t.Helper()
	if err := conn.WriteJSON(value); err != nil {
		t.Fatalf("write signal: %v", err)
	}
}

func TestMeetingSignal_FanoutModerationAndRecording(t *testing.T) {
	server, service := newMeetingSignalServer(t)
	host := meetingIdentity("signal-host", veritystream.RoleAgent, "tenant-a")
	room, err := service.CreateRoom(context.Background(), host, "Signal sync")
	if err != nil {
		t.Fatal(err)
	}
	presenter := dialMeetingSignal(t, server, room.ID, "signal-presenter", veritystream.RoleAgent, "tenant-a", "Presenter", true)
	joined := readMeetingSignal(t, presenter, "joined")
	if joined.Participant == nil || joined.Participant.Role != string(veritystream.MeetingRolePresenter) {
		t.Fatalf("presenter joined envelope = %+v", joined)
	}
	presenterID := joined.Participant.ID

	viewer := dialMeetingSignal(t, server, room.ID, "signal-viewer", veritystream.RoleCustomer, "tenant-a", "Viewer", false)
	viewerJoined := readMeetingSignal(t, viewer, "joined")
	if viewerJoined.Participant == nil || viewerJoined.Participant.ID == presenterID {
		t.Fatalf("viewer joined envelope = %+v", viewerJoined)
	}
	viewerID := viewerJoined.Participant.ID
	if event := readMeetingSignal(t, presenter, "participant_joined"); event.Participant == nil || event.Participant.ID != viewerID {
		t.Fatalf("participant_joined envelope = %+v", event)
	}
	secondViewer := dialMeetingSignal(t, server, room.ID, "signal-viewer-2", veritystream.RoleCustomer, "tenant-a", "Second viewer", false)
	secondJoined := readMeetingSignal(t, secondViewer, "joined")
	if secondJoined.Participant == nil {
		t.Fatalf("second viewer joined envelope = %+v", secondJoined)
	}

	writeMeetingSignal(t, viewer, map[string]any{"type": "offer", "to": secondJoined.Participant.ID, "sdp": "v=0 viewer-to-viewer"})
	if event := readMeetingSignal(t, viewer, "error"); event.Error == nil || event.Error.Code != "FORBIDDEN" {
		t.Fatalf("viewer-to-viewer offer error = %+v", event)
	}

	writeMeetingSignal(t, viewer, map[string]any{"type": "offer", "to": presenterID, "sdp": "v=0 fake-offer"})
	offer := readMeetingSignal(t, presenter, "offer")
	if offer.From != viewerID || offer.To != presenterID || offer.SDP != "v=0 fake-offer" {
		t.Fatalf("offer envelope = %+v", offer)
	}

	writeMeetingSignal(t, viewer, map[string]any{"type": "present_start"})
	if event := readMeetingSignal(t, viewer, "error"); event.Error == nil || event.Error.Code != "FORBIDDEN" {
		t.Fatalf("viewer present error = %+v", event)
	}
	writeMeetingSignal(t, presenter, map[string]any{"type": "present_start"})
	if event := readMeetingSignal(t, viewer, "presentation_started"); event.Type != "presentation_started" {
		t.Fatalf("presentation event = %+v", event)
	}

	writeMeetingSignal(t, viewer, map[string]any{"type": "kick", "participant_id": presenterID})
	if event := readMeetingSignal(t, viewer, "error"); event.Error == nil || event.Error.Code != "FORBIDDEN" {
		t.Fatalf("viewer kick error = %+v", event)
	}

	writeMeetingSignal(t, presenter, map[string]any{"type": "recording_start"})
	if event := readMeetingSignal(t, viewer, "recording_started"); event.Type != "recording_started" {
		t.Fatalf("recording event = %+v", event)
	}
	recordings, err := service.Recordings(context.Background(), host, room.ID)
	if err != nil || len(recordings) != 1 {
		t.Fatalf("recordings = %+v, err = %v", recordings, err)
	}

	writeMeetingSignal(t, presenter, map[string]string{"type": "kick", "participant_id": viewerID})
	if event := readMeetingSignal(t, viewer, "kicked"); event.Code != "KICKED" {
		t.Fatalf("kick envelope = %+v", event)
	}
	if event := readMeetingSignal(t, presenter, "participant_kicked"); event.Type != "participant_kicked" {
		t.Fatalf("participant_kicked envelope = %+v", event)
	}
}

func TestMeetingSignal_RejectsMalformedFrames(t *testing.T) {
	server, service := newMeetingSignalServer(t)
	host := meetingIdentity("signal-host-2", veritystream.RoleAgent, "tenant-a")
	room, err := service.CreateRoom(context.Background(), host, "Validation sync")
	if err != nil {
		t.Fatal(err)
	}
	conn := dialMeetingSignal(t, server, room.ID, "signal-user", veritystream.RoleCustomer, "tenant-a", "User", false)
	readMeetingSignal(t, conn, "joined")
	if err := conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"offer","unexpected":true}`)); err != nil {
		t.Fatal(err)
	}
	if event := readMeetingSignal(t, conn, "error"); event.Error == nil || event.Error.Code != "INVALID_SIGNAL" {
		t.Fatalf("malformed frame error = %+v", event)
	}
}
