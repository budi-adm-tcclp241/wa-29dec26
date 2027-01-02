package main

import (
	"embed"
	"io/fs"
	"net/http"
	"strings"
)

//go:embed web
var webFS embed.FS

func servePage(w http.ResponseWriter, name string) {
	page, err := webFS.ReadFile("web/" + name)
	if err != nil {
		http.Error(w, "halaman tidak tersedia", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = w.Write(page)
}

// handleUI melayani dashboard beserta aset statisnya.
func (m *Manager) handleUI(w http.ResponseWriter, r *http.Request) {
	switch {
	case r.URL.Path == "/":
		servePage(w, "index.html")
	case strings.HasPrefix(r.URL.Path, "/static/") && !strings.HasSuffix(r.URL.Path, "/"):
		web, err := fs.Sub(webFS, "web")
		if err != nil {
			http.NotFound(w, r)
			return
		}
		http.FileServer(http.FS(web)).ServeHTTP(w, r)
	default:
		http.NotFound(w, r)
	}
}

func (m *Manager) handleDoc(w http.ResponseWriter, _ *http.Request) {
	servePage(w, "doc.html")
}
