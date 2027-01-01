// Package webui embeds the shared JobLoom console. Import it explicitly;
// the jobloom SDK does not carry static assets, a listener or a CLI.
package webui

import (
	"embed"
	"encoding/json"
	"io"
	"io/fs"
	"net/http"
	"path"
	"slices"
	"strconv"
	"strings"

	jl "github.com/mudssky/jobloom/go"
)

//go:embed assets/index.html assets/loom.svg assets/jobloom-config.json assets/*.txt
//go:embed assets/assets/*.js assets/assets/*.css assets/assets/*.woff2
var bundle embed.FS

const policy = "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; base-uri 'none'; object-src 'none'; frame-ancestors 'self'; form-action 'none'"

type console struct {
	ops     http.Handler
	gateway bool
	config  []byte
}

// Handler serves the console and a same-mount Ops handler. For a nested
// route strip the host prefix, leaving the leading slash on both UI and API
// requests. Hints only reveal controls in the interface. They never authorize
// requests or enable writes on the underlying Ops handler.
func Handler(ops http.Handler, hints ...jl.Permission) http.Handler {
	permissions := []jl.Permission{jl.OpsRead}
	for _, p := range []jl.Permission{jl.OpsControl, jl.OpsReplay, jl.OpsMaintenance, jl.OpsDispatch} {
		if slices.Contains(hints, p) {
			permissions = append(permissions, p)
		}
	}
	h := &console{ops: ops}
	if len(permissions) > 1 {
		h.config, _ = json.Marshal(struct {
			Source      string          `json:"source"`
			Layout      string          `json:"layout"`
			Permissions []jl.Permission `json:"permissions"`
		}{"single", "embed", permissions})
	}
	return h
}

// Gateway adds the standalone shell to a JobLoom gateway. The gateway must
// authenticate both /services and its own API requests. Gateway never accepts
// upstream URLs, credentials or scopes from the browser.
func Gateway(ops http.Handler) http.Handler {
	return &console{ops: ops, gateway: true, config: []byte(`{"source":"gateway","layout":"standalone"}`)}
}

func media(name string) string {
	switch name {
	case "index.html":
		return "text/html; charset=utf-8"
	case "jobloom-config.json":
		return "application/json; charset=utf-8"
	case "loom.svg":
		return "image/svg+xml"
	case "OFL.txt", "NOTICE.txt", "shadcn-LICENSE.txt":
		return "text/plain; charset=utf-8"
	}
	if path.Dir(name) != "assets" {
		return ""
	}
	switch path.Ext(name) {
	case ".js":
		return "text/javascript; charset=utf-8"
	case ".css":
		return "text/css; charset=utf-8"
	case ".woff2":
		return "font/woff2"
	}
	return ""
}

func (h *console) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// Do not clean or redirect a noncanonical path: this would let a miss in
	// one namespace change into a hit in another. Keep resource IDs escaped
	// for the Ops adapter, which is responsible for segment validation.
	raw := r.URL.EscapedPath()
	if r.URL.IsAbs() || r.URL.Host != "" || !strings.HasPrefix(raw, "/") ||
		(raw != "/" && !fs.ValidPath(raw[1:])) || strings.Contains(r.URL.Path, "\\") {
		http.NotFound(w, r)
		return
	}
	if strings.HasPrefix(raw, "/api/") || h.gateway && (raw == "/services" || strings.HasPrefix(raw, "/services/")) {
		if h.ops == nil {
			http.NotFound(w, r)
			return
		}
		h.ops.ServeHTTP(w, r)
		return
	}
	name := raw[1:]
	if name == "" {
		name = "index.html"
	}
	contentType := media(name)
	if raw != r.URL.Path || contentType == "" {
		http.NotFound(w, r)
		return
	}
	file, err := bundle.Open("assets/" + name)
	if err != nil {
		http.NotFound(w, r)
		return
	}
	defer file.Close()
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		http.Error(w, "Method Not Allowed", http.StatusMethodNotAllowed)
		return
	}
	if r.ContentLength != 0 || len(r.TransferEncoding) != 0 {
		http.Error(w, "Bad Request", http.StatusBadRequest)
		return
	}
	info, err := file.Stat()
	if err != nil {
		http.NotFound(w, r)
		return
	}
	n := info.Size()
	custom := name == "jobloom-config.json" && len(h.config) > 0
	if custom {
		n = int64(len(h.config))
	}
	header := w.Header()
	header.Set("Content-Type", contentType)
	header.Set("Content-Length", strconv.FormatInt(n, 10))
	header.Set("Content-Security-Policy", policy)
	header.Set("Referrer-Policy", "no-referrer")
	header.Set("X-Content-Type-Options", "nosniff")
	header.Set("Cross-Origin-Resource-Policy", "same-origin")
	header.Set("Cache-Control", "no-store")
	if strings.HasPrefix(name, "assets/") {
		header.Set("Cache-Control", "public, max-age=31536000, immutable")
	}
	if r.Method == http.MethodHead {
		return
	}
	if custom {
		_, _ = w.Write(h.config)
		return
	}
	_, _ = io.Copy(w, file)
}
