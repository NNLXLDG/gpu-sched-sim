package web

import (
	"embed"
	"io/fs"
	"net/http"
	"strings"
)

// Static contains the zero-build native JS frontend. The old FastAPI static
// assets remain under app/static and are intentionally not embedded here.
//
//go:embed static
var Static embed.FS

// Handler serves index.html at / and embeds CSS/JS under /static/. Unknown
// /api/ paths stay API 404s instead of returning the HTML shell.
func Handler() http.Handler {
	root, err := fs.Sub(Static, "static")
	if err != nil {
		return http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
			http.Error(writer, "frontend assets are unavailable", http.StatusInternalServerError)
		})
	}
	files := http.FileServer(http.FS(root))
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if strings.HasPrefix(request.URL.Path, "/api/") {
			http.NotFound(writer, request)
			return
		}
		clone := request.Clone(request.Context())
		switch {
		case clone.URL.Path == "":
			clone.URL.Path = "/"
		case strings.HasPrefix(clone.URL.Path, "/static/"):
			clone.URL.Path = "/" + strings.TrimPrefix(clone.URL.Path, "/static/")
		}
		files.ServeHTTP(writer, clone)
	})
}
