package order

import (
	_ "embed"
	"net/http"
)

//go:embed web/index.html
var webUIHTML []byte

func serveWebUI(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	_, _ = w.Write(webUIHTML)
}
