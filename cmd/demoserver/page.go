package main

import (
	_ "embed"
	"net/http"
)

// The page is embedded rather than read from disk so the binary is the whole
// program. A demonstration that depends on a file being next to the executable
// is a demonstration that fails on the one machine nobody rehearsed on.
//
//go:embed page.html
var pageHTML []byte

func page(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	// No cache: the page is small and a stale one during an event is a support
	// call nobody has time for.
	w.Header().Set("Cache-Control", "no-store")
	_, _ = w.Write(pageHTML)
}
