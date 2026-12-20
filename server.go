package main

import (
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"io"
	"log"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

const (
	maxSize = 32_000_000
	budget  = 2_000_000_000
)

var used atomic.Int64

func reserve(n int64) bool {
	for {
		current := used.Load()
		if n > budget-current {
			return false
		}
		if used.CompareAndSwap(current, current+n) {
			return true
		}
	}
}

func main() {
	port := os.Getenv("PORT")
	if port == "" {
		port = "10000"
	}
	key := os.Getenv("BENCH_KEY")
	expected := sha256.Sum256([]byte(key))
	payload := make([]byte, maxSize)
	if _, err := rand.Read(payload); err != nil {
		log.Fatal(err)
	}

	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store, no-transform")
		if r.Method == http.MethodGet && r.URL.Path == "/healthz" && r.ContentLength == 0 {
			w.Header().Set("Content-Type", "text/plain; charset=utf-8")
			io.WriteString(w, "ok")
			return
		}

		keys := r.Header.Values("X-Bench-Key")
		actual := sha256.Sum256([]byte(r.Header.Get("X-Bench-Key")))
		if key == "" || len(keys) != 1 || subtle.ConstantTimeCompare(actual[:], expected[:]) != 1 {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}

		switch r.URL.Path {
		case "/down":
			if r.Method != http.MethodGet {
				w.Header().Set("Allow", http.MethodGet)
				w.WriteHeader(http.StatusMethodNotAllowed)
				return
			}
		case "/up":
			if r.Method != http.MethodPost {
				w.Header().Set("Allow", http.MethodPost)
				w.WriteHeader(http.StatusMethodNotAllowed)
				return
			}
		default:
			w.WriteHeader(http.StatusNotFound)
			return
		}

		raw, ok := strings.CutPrefix(r.URL.RawQuery, "n=")
		size, err := strconv.ParseUint(raw, 10, 32)
		if !ok || err != nil || size == 0 || size > maxSize {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		n := int64(size)
		upload := r.URL.Path == "/up"
		if (upload && r.ContentLength != n) || (!upload && r.ContentLength != 0) {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if !reserve(n) {
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		if upload {
			count, err := io.Copy(io.Discard, r.Body)
			if err != nil || count != n {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			w.WriteHeader(http.StatusNoContent)
			return
		}
		w.Header().Set("Content-Length", strconv.FormatInt(n, 10))
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Write(payload[:n])
	})

	server := &http.Server{
		Addr:              ":" + port,
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       90 * time.Second,
		WriteTimeout:      100 * time.Second,
		IdleTimeout:       30 * time.Second,
		MaxHeaderBytes:    16 << 10,
	}
	log.Fatal(server.ListenAndServe())
}
