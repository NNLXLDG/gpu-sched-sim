package web

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestEmbeddedStaticFrontend(t *testing.T) {
	server := httptest.NewServer(Handler())
	defer server.Close()
	index := get(t, server.URL+"/")
	for _, expected := range []string{
		"<title>gpu-sched-sim v0.5", `rel="icon" href="data:image/svg+xml`,
		`<script src="/static/app.js"></script>`, `href="/static/styles.css"`,
	} {
		if !strings.Contains(index, expected) {
			t.Fatalf("index.html missing embedded/inline marker %q", expected)
		}
	}
	if script := get(t, server.URL+"/static/app.js"); !strings.Contains(script, "async function loadState") ||
		!strings.Contains(script, "EventSource") {
		t.Fatal("embedded app.js is missing expected runtime code")
	}
	if styles := get(t, server.URL+"/static/styles.css"); !strings.Contains(styles, ".device-grid") ||
		!strings.Contains(styles, ".health-badge") {
		t.Fatal("embedded styles.css is missing new dashboard styles")
	}
	response, err := http.Get(server.URL + "/api/not-found")
	if err != nil {
		t.Fatal(err)
	}
	_ = response.Body.Close()
	if response.StatusCode != http.StatusNotFound {
		t.Fatalf("unknown API path status = %d, want 404", response.StatusCode)
	}
}

func get(t *testing.T, url string) string {
	t.Helper()
	response, err := http.Get(url)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("GET %s status = %d", url, response.StatusCode)
	}
	body, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatalf("read GET %s: %v", url, err)
	}
	return string(body)
}
