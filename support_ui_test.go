package veritystream_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/fstest"

	"github.com/Natykufsky/veritystream"
)

func newSupportUIAssets() fstest.MapFS {
	return fstest.MapFS{
		"support/index.js":  &fstest.MapFile{Data: []byte("export const ok = true;\n")},
		"support/index.css": &fstest.MapFile{Data: []byte("vs-support{}\n")},
		"chunk-test.js":     &fstest.MapFile{Data: []byte("// chunk\n")},
	}
}

func newSupportUITestHandler(t *testing.T) http.Handler {
	t.Helper()
	handler, err := veritystream.SupportUIHandler(veritystream.SupportUIConfig{
		Assets:   newSupportUIAssets(),
		BasePath: "/support-ui",
		Entry:    "support/index.js",
		Title:    "Support <Test>",
		Props:    json.RawMessage(`{"apiBase":"/api/v1/support","label":"<script>&"}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	return handler
}

func TestSupportUIHandler_ServesShellWithSecureBootstrap(t *testing.T) {
	handler := newSupportUITestHandler(t)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/support-ui/tickets/t-1", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body=%s", rec.Code, rec.Body.String())
	}
	body := rec.Body.String()
	for _, want := range []string{
		`id="veritystream-support-root"`,
		`src="/support-ui/assets/support/index.js"`,
		"Support &lt;Test&gt;",
		`\u003cscript\u003e\u0026`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("shell does not contain %q: %s", want, body)
		}
	}
	if strings.Contains(body, "fonts.googleapis.com") || strings.Contains(body, "cdn.") {
		t.Fatalf("shell references an external CDN: %s", body)
	}
	csp := rec.Header().Get("Content-Security-Policy")
	parts := strings.SplitN(csp, "'nonce-", 2)
	if len(parts) != 2 {
		t.Fatalf("CSP missing nonce: %q", csp)
	}
	nonce := strings.SplitN(parts[1], "'", 2)[0]
	if nonce == "" || !strings.Contains(body, `nonce="`+nonce+`"`) {
		t.Fatalf("nonce %q not applied to bootstrap: %s", nonce, body)
	}
	if rec.Header().Get("X-Content-Type-Options") != "nosniff" {
		t.Fatalf("missing nosniff header: %+v", rec.Header())
	}
	if rec.Header().Get("Cache-Control") != "no-cache" {
		t.Fatalf("shell cache-control = %q", rec.Header().Get("Cache-Control"))
	}
}

func TestSupportUIHandler_ServesAssets(t *testing.T) {
	handler := newSupportUITestHandler(t)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/support-ui/assets/support/index.js", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body=%s", rec.Code, rec.Body.String())
	}
	if got := rec.Body.String(); got != "export const ok = true;\n" {
		t.Fatalf("asset body = %q", got)
	}
	if !strings.Contains(rec.Header().Get("Content-Type"), "javascript") {
		t.Fatalf("content-type = %q", rec.Header().Get("Content-Type"))
	}
	if !strings.HasPrefix(rec.Header().Get("Cache-Control"), "public, max-age=") {
		t.Fatalf("cache-control = %q", rec.Header().Get("Cache-Control"))
	}
}

func TestSupportUIHandler_RejectsUnsafeRequests(t *testing.T) {
	handler := newSupportUITestHandler(t)
	cases := []struct {
		method string
		path   string
		status int
	}{
		{http.MethodGet, "/support-ui/assets/../secret.txt", http.StatusNotFound},
		{http.MethodGet, "/support-ui/assets/support/index.ts", http.StatusNotFound},
		{http.MethodGet, "/elsewhere", http.StatusNotFound},
		{http.MethodPost, "/support-ui", http.StatusMethodNotAllowed},
	}
	for _, tc := range cases {
		t.Run(tc.method+" "+tc.path, func(t *testing.T) {
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, httptest.NewRequest(tc.method, tc.path, nil))
			if rec.Code != tc.status {
				t.Fatalf("status = %d, want %d", rec.Code, tc.status)
			}
		})
	}
}

func TestSupportUIHandler_HeadAndCustomCSP(t *testing.T) {
	handler, err := veritystream.SupportUIHandler(veritystream.SupportUIConfig{
		Assets:   newSupportUIAssets(),
		BasePath: "/support-ui",
		Entry:    "support/index.js",
		Props:    json.RawMessage(`{}`),
		CSP:      "default-src 'self'",
	})
	if err != nil {
		t.Fatal(err)
	}
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodHead, "/support-ui", nil))
	if rec.Code != http.StatusOK || rec.Body.Len() != 0 {
		t.Fatalf("HEAD status = %d, body = %q", rec.Code, rec.Body.String())
	}
	if csp := rec.Header().Get("Content-Security-Policy"); csp != "default-src 'self'" {
		t.Fatalf("CSP = %q", csp)
	}
}

func TestSupportUIHandler_ConfigValidation(t *testing.T) {
	cases := []struct {
		name string
		cfg  veritystream.SupportUIConfig
	}{
		{"missing assets", veritystream.SupportUIConfig{}},
		{"relative base", veritystream.SupportUIConfig{Assets: newSupportUIAssets(), BasePath: "support-ui"}},
		{"query base", veritystream.SupportUIConfig{Assets: newSupportUIAssets(), BasePath: "/support-ui?x=1"}},
		{"missing entry", veritystream.SupportUIConfig{Assets: newSupportUIAssets(), Entry: "support/missing.js"}},
		{"unsafe entry", veritystream.SupportUIConfig{Assets: newSupportUIAssets(), Entry: "../outside.js"}},
		{"invalid props", veritystream.SupportUIConfig{Assets: newSupportUIAssets(), Props: json.RawMessage(`{"x":`)}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := veritystream.SupportUIHandler(tc.cfg); err == nil {
				t.Fatal("expected configuration error")
			}
		})
	}
}
