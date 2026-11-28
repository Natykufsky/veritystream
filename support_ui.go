package veritystream

import (
	"bytes"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"io/fs"
	"mime"
	"net/http"
	"path"
	"strings"
)

// SupportUIConfig configures the opt-in support UI asset handler.
type SupportUIConfig struct {
	// Assets is the root filesystem containing the built @veritystream/client
	// browser bundle. Hosts can pass an embed.FS subdirectory or os.DirFS.
	Assets fs.FS
	// BasePath is the host-chosen mount prefix. It must match the prefix used
	// by the host router. Defaults to /support-ui.
	BasePath string
	// Entry is the browser entry module relative to Assets. Defaults to
	// support/index.js.
	Entry string
	// Title is the HTML document title. Defaults to "VerityStream Support".
	Title string
	// Props is serialized SupportUIConfig passed to the host's entry module on
	// window.__VERITYSTREAM_SUPPORT_CONFIG__. It is HTML-escaped before rendering.
	Props json.RawMessage
	// CSP overrides the default restrictive Content-Security-Policy. When set,
	// the host must allow the per-response nonce used by the inline bootstrap.
	CSP string
}

type supportUIHandler struct {
	assets fs.FS
	base   string
	entry  string
	title  string
	props  string
	csp    string
	nonce  bool
}

// SupportUIHandler returns an http.Handler that serves a minimal HTML shell and
// the host-provided support UI bundle. It mounts no routes automatically and
// performs no authentication; hosts must apply IAM middleware to the mount.
func SupportUIHandler(cfg SupportUIConfig) (http.Handler, error) {
	if cfg.Assets == nil {
		return nil, errors.New("veritystream: SupportUIHandler requires an Assets filesystem")
	}
	base, err := normalizeSupportUIBasePath(cfg.BasePath)
	if err != nil {
		return nil, err
	}
	entry := strings.TrimSpace(cfg.Entry)
	if entry == "" {
		entry = "support/index.js"
	}
	if !validSupportAssetPath(entry) {
		return nil, fmt.Errorf("veritystream: invalid support UI entry %q", entry)
	}
	if _, err := fs.Stat(cfg.Assets, entry); err != nil {
		return nil, fmt.Errorf("veritystream: support UI entry %q is not available: %w", entry, err)
	}
	title := strings.TrimSpace(cfg.Title)
	if title == "" {
		title = "VerityStream Support"
	}
	props := "{}"
	if len(cfg.Props) > 0 {
		if !json.Valid(cfg.Props) {
			return nil, errors.New("veritystream: support UI props must be valid JSON")
		}
		props = escapeSupportJSON(cfg.Props)
	}
	csp := strings.TrimSpace(cfg.CSP)
	nonce := false
	if csp == "" {
		nonce = true
		csp = defaultSupportUICSP
	}
	return &supportUIHandler{
		assets: cfg.Assets,
		base:   base,
		entry:  entry,
		title:  title,
		props:  props,
		csp:    csp,
		nonce:  nonce,
	}, nil
}

const defaultSupportUICSP = "default-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' data:; font-src 'self'; connect-src 'self'; object-src 'none'; base-uri 'none'; frame-ancestors 'none'"

func normalizeSupportUIBasePath(raw string) (string, error) {
	base := strings.TrimSpace(raw)
	if base == "" {
		return "/support-ui", nil
	}
	if !strings.HasPrefix(base, "/") || strings.ContainsAny(base, "?#\\") {
		return "", fmt.Errorf("veritystream: invalid support UI base path %q", raw)
	}
	base = strings.TrimRight(base, "/")
	if base == "" {
		return "/", nil
	}
	if !validSupportAssetPath(strings.TrimPrefix(base, "/")) {
		return "", fmt.Errorf("veritystream: invalid support UI base path %q", raw)
	}
	return base, nil
}

func (h *supportUIHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if h.base != "/" && r.URL.Path != h.base && !strings.HasPrefix(r.URL.Path, h.base+"/") {
		http.NotFound(w, r)
		return
	}
	rel := strings.Trim(strings.TrimPrefix(r.URL.Path, h.base), "/")
	if rel == "" {
		h.serveIndex(w, r)
		return
	}
	if strings.HasPrefix(rel, "assets/") {
		h.serveAsset(w, r, strings.TrimPrefix(rel, "assets/"))
		return
	}
	h.serveIndex(w, r)
}

func (h *supportUIHandler) serveIndex(w http.ResponseWriter, r *http.Request) {
	nonce := ""
	if h.nonce {
		var err error
		nonce, err = supportUINonce()
		if err != nil {
			http.Error(w, "unable to secure response", http.StatusInternalServerError)
			return
		}
	}
	nonceAttr := ""
	if nonce != "" {
		nonceAttr = ` nonce="` + html.EscapeString(nonce) + `"`
	}
	csp := h.csp
	if h.nonce {
		csp = strings.ReplaceAll(csp, "script-src 'self'", "script-src 'self' 'nonce-"+nonce+"'")
		csp = strings.ReplaceAll(csp, "style-src 'self'", "style-src 'self' 'nonce-"+nonce+"'")
	}
	assetPrefix := h.base
	if assetPrefix == "/" {
		assetPrefix = ""
	}
	assetURL := assetPrefix + "/assets/" + h.entry
	document := `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>` + html.EscapeString(h.title) + `</title>
<script type="application/json" id="veritystream-support-config"` + nonceAttr + `>` + h.props + `</script>
<style` + nonceAttr + `>
html,body{margin:0;min-height:100%;background:var(--vs-support-bg,#0b1220);color:var(--vs-support-text,#f3f4f6);font-family:var(--vs-support-font,system-ui,-apple-system,sans-serif)}
#veritystream-support-root{min-height:100vh}
</style>
<script type="module" src="` + html.EscapeString(assetURL) + `"` + nonceAttr + `></script>
</head>
<body>
<div id="veritystream-support-root"></div>
</body>
</html>
`
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Referrer-Policy", "no-referrer")
	w.Header().Set("Content-Security-Policy", csp)
	w.WriteHeader(http.StatusOK)
	if r.Method != http.MethodHead {
		_, _ = w.Write([]byte(document))
	}
}

func (h *supportUIHandler) serveAsset(w http.ResponseWriter, r *http.Request, name string) {
	cleaned := strings.TrimPrefix(path.Clean("/"+name), "/")
	if !validSupportAssetPath(cleaned) || !supportUIAssetAllowed(cleaned) {
		http.NotFound(w, r)
		return
	}
	data, err := fs.ReadFile(h.assets, cleaned)
	if errors.Is(err, fs.ErrNotExist) {
		http.NotFound(w, r)
		return
	}
	if err != nil {
		http.Error(w, "asset unavailable", http.StatusInternalServerError)
		return
	}
	contentType := mime.TypeByExtension(path.Ext(cleaned))
	if contentType == "" {
		contentType = "application/octet-stream"
	}
	w.Header().Set("Content-Type", contentType)
	w.Header().Set("Cache-Control", "public, max-age=3600")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Referrer-Policy", "no-referrer")
	w.Header().Set("Content-Security-Policy", h.csp)
	w.WriteHeader(http.StatusOK)
	if r.Method != http.MethodHead {
		_, _ = w.Write(data)
	}
}

func supportUINonce() (string, error) {
	buf := make([]byte, 16)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(buf), nil
}

func escapeSupportJSON(raw json.RawMessage) string {
	var compact bytes.Buffer
	if err := json.Compact(&compact, raw); err != nil {
		return "{}"
	}
	return strings.NewReplacer(
		"<", `\u003c`,
		">", `\u003e`,
		"&", `\u0026`,
		"\u2028", `\u2028`,
		"\u2029", `\u2029`,
	).Replace(compact.String())
}

func validSupportAssetPath(name string) bool {
	if name == "" || strings.HasPrefix(name, "/") || strings.ContainsAny(name, `\`) {
		return false
	}
	for _, part := range strings.Split(name, "/") {
		if part == "" || part == "." || part == ".." {
			return false
		}
		for _, char := range part {
			switch {
			case char >= 'a' && char <= 'z', char >= 'A' && char <= 'Z', char >= '0' && char <= '9':
			case char == '-', char == '_', char == '.':
			default:
				return false
			}
		}
	}
	return true
}

func supportUIAssetAllowed(name string) bool {
	switch strings.ToLower(path.Ext(name)) {
	case ".js", ".mjs", ".cjs", ".css", ".map", ".json", ".svg", ".png", ".ico", ".woff2":
		return true
	default:
		return false
	}
}
