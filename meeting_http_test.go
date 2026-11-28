package veritystream_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Natykufsky/veritystream"
)

type meetingEnvelope struct {
	Data  json.RawMessage `json:"data"`
	Error *struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
	RequestID string `json:"request_id"`
}

func meetingRequest(t *testing.T, handler http.Handler, method, path string, body any, ident veritystream.Identity) *httptest.ResponseRecorder {
	t.Helper()
	var payload []byte
	if body != nil {
		var err error
		payload, err = json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
	}
	req := httptest.NewRequest(method, path, bytes.NewReader(payload))
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if ident.ClientID != "" {
		req = req.WithContext(veritystream.WithSupportIdentity(req.Context(), ident))
	}
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	return rec
}

func decodeMeetingEnvelope(t *testing.T, rec *httptest.ResponseRecorder) meetingEnvelope {
	t.Helper()
	var envelope meetingEnvelope
	if err := json.Unmarshal(rec.Body.Bytes(), &envelope); err != nil {
		t.Fatalf("decode response %q: %v", rec.Body.String(), err)
	}
	return envelope
}

func newMeetingHTTPHandler(t *testing.T, ident veritystream.Identity, basePath string) (http.Handler, *veritystream.MeetingService) {
	t.Helper()
	service, _ := newMeetingTestService(t)
	handler, err := veritystream.MeetingHandler(veritystream.MeetingHandlerConfig{
		Service:          service,
		IdentityResolver: func(*http.Request) (veritystream.Identity, error) { return ident, nil },
		BasePath:         basePath,
	})
	if err != nil {
		t.Fatal(err)
	}
	return handler, service
}

func TestMeetingHTTP_LifecycleAndIsolation(t *testing.T) {
	admin := meetingIdentity("admin-http", veritystream.RoleAdmin, "tenant-a")
	customer := meetingIdentity("customer-http", veritystream.RoleCustomer, "tenant-a")
	outsider := meetingIdentity("outsider-http", veritystream.RoleCustomer, "tenant-b")
	handler, service := newMeetingHTTPHandler(t, admin, "")

	rec := meetingRequest(t, handler, http.MethodPost, "/rooms", map[string]string{"name": "HTTP sync"}, admin)
	if rec.Code != http.StatusCreated {
		t.Fatalf("create status = %d, body=%s", rec.Code, rec.Body.String())
	}
	var room veritystream.MeetingRoom
	if err := json.Unmarshal(decodeMeetingEnvelope(t, rec).Data, &room); err != nil {
		t.Fatal(err)
	}
	if room.Name != "HTTP sync" || room.TenantID != "tenant-a" {
		t.Fatalf("room = %+v", room)
	}

	customerHandler, err := veritystream.MeetingHandler(veritystream.MeetingHandlerConfig{
		Service:          service,
		IdentityResolver: func(*http.Request) (veritystream.Identity, error) { return customer, nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	if rec := meetingRequest(t, customerHandler, http.MethodGet, "/rooms/"+room.ID, nil, customer); rec.Code != http.StatusOK {
		t.Fatalf("customer get status = %d, body=%s", rec.Code, rec.Body.String())
	}
	outsiderHandler, err := veritystream.MeetingHandler(veritystream.MeetingHandlerConfig{
		Service:          service,
		IdentityResolver: func(*http.Request) (veritystream.Identity, error) { return outsider, nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	if rec := meetingRequest(t, outsiderHandler, http.MethodGet, "/rooms/"+room.ID, nil, outsider); rec.Code != http.StatusForbidden {
		t.Fatalf("outsider get status = %d, body=%s", rec.Code, rec.Body.String())
	}

	if rec := meetingRequest(t, handler, http.MethodGet, "/rooms", nil, admin); rec.Code != http.StatusOK {
		t.Fatalf("list status = %d", rec.Code)
	}
	if rec := meetingRequest(t, handler, http.MethodDelete, "/rooms/"+room.ID, nil, admin); rec.Code != http.StatusOK {
		t.Fatalf("end status = %d, body=%s", rec.Code, rec.Body.String())
	}
	if rec := meetingRequest(t, handler, http.MethodDelete, "/rooms/"+room.ID, nil, admin); rec.Code != http.StatusConflict {
		t.Fatalf("double end status = %d", rec.Code)
	}
}

func TestMeetingHTTP_ValidationAuthAndBasePath(t *testing.T) {
	admin := meetingIdentity("admin-http-2", veritystream.RoleAdmin, "tenant-a")
	handler, service := newMeetingHTTPHandler(t, admin, "/api/v1/meetings")

	rec := meetingRequest(t, handler, http.MethodPost, "/api/v1/meetings/rooms", map[string]string{"name": "  "}, admin)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("blank name status = %d, body=%s", rec.Code, rec.Body.String())
	}
	req := httptest.NewRequest(http.MethodPost, "/api/v1/meetings/rooms", strings.NewReader(`{"name":"x","unexpected":1}`))
	req = req.WithContext(veritystream.WithSupportIdentity(req.Context(), admin))
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("unknown field status = %d, body=%s", rec.Code, rec.Body.String())
	}
	contextHandler, err := veritystream.MeetingHandler(veritystream.MeetingHandlerConfig{Service: service, BasePath: "/api/v1/meetings"})
	if err != nil {
		t.Fatal(err)
	}
	if rec := meetingRequest(t, contextHandler, http.MethodGet, "/api/v1/meetings/rooms", nil, veritystream.Identity{}); rec.Code != http.StatusUnauthorized {
		t.Fatalf("anonymous status = %d, body=%s", rec.Code, rec.Body.String())
	}
	if rec := meetingRequest(t, handler, http.MethodGet, "/api/v1/meetings/missing", nil, admin); rec.Code != http.StatusNotFound {
		t.Fatalf("unknown route status = %d", rec.Code)
	}
	if rec := meetingRequest(t, handler, http.MethodGet, "/api/v1/meetings/metrics", nil, admin); rec.Code != http.StatusOK {
		t.Fatalf("metrics status = %d, body=%s", rec.Code, rec.Body.String())
	}
	customer := meetingIdentity("customer-http-2", veritystream.RoleCustomer, "tenant-a")
	if rec := meetingRequest(t, contextHandler, http.MethodGet, "/api/v1/meetings/metrics", nil, customer); rec.Code != http.StatusForbidden {
		t.Fatalf("customer metrics status = %d", rec.Code)
	}
	if service.Metrics() != nil {
		t.Fatal("unexpected metrics collector")
	}
}

func TestMeetingHTTP_RecordingRoutes(t *testing.T) {
	admin := meetingIdentity("admin-http-3", veritystream.RoleAdmin, "tenant-a")
	handler, service := newMeetingHTTPHandler(t, admin, "")
	ctx := context.Background()
	room, err := service.CreateRoom(ctx, admin, "Recorded sync")
	if err != nil {
		t.Fatal(err)
	}
	rec := meetingRequest(t, handler, http.MethodPost, "/rooms/"+room.ID+"/recordings", nil, admin)
	if rec.Code != http.StatusCreated {
		t.Fatalf("start recording status = %d, body=%s", rec.Code, rec.Body.String())
	}
	var recording veritystream.MeetingRecording
	if err := json.Unmarshal(decodeMeetingEnvelope(t, rec).Data, &recording); err != nil {
		t.Fatal(err)
	}
	segmentBody := map[string]any{"file_id": "file-abc", "content_type": "video/webm", "duration_ms": 1200}
	path := "/rooms/" + room.ID + "/recordings/" + recording.ID + "/segments"
	if rec := meetingRequest(t, handler, http.MethodPost, path, segmentBody, admin); rec.Code != http.StatusCreated {
		t.Fatalf("segment status = %d, body=%s", rec.Code, rec.Body.String())
	}
	if rec := meetingRequest(t, handler, http.MethodGet, path, nil, admin); rec.Code != http.StatusOK {
		t.Fatalf("segments status = %d, body=%s", rec.Code, rec.Body.String())
	}
	if rec := meetingRequest(t, handler, http.MethodPost, "/rooms/"+room.ID+"/recordings/"+recording.ID+"/stop", nil, admin); rec.Code != http.StatusOK {
		t.Fatalf("stop status = %d, body=%s", rec.Code, rec.Body.String())
	}
}
