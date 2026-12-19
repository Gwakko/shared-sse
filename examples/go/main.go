// Reference SSE server for @gwakko/shared-sse — Go, standard library only.
//
//	go run .      (PORT=3001 SSE_TOKEN=demo-token ALLOWED_ORIGIN=http://localhost:8080)
//
// The stream half (ids, Last-Event-ID replay, resync, topics, keep-alive, caps, slow-client eviction)
// is the library in ../../server-go; what stays here is yours: Bearer auth, CORS, routes, publish.
package main

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"time"

	ssehub "github.com/Gwakko/shared-sse/server-go"
)

// ─── config ─────────────────────────────────────────────────────────────────

func envStr(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}
func envInt(k string, d int) int {
	if v, err := strconv.Atoi(os.Getenv(k)); err == nil {
		return v
	}
	return d
}

var (
	port          = envStr("PORT", "3001")
	token         = envStr("SSE_TOKEN", "demo-token")
	allowedOrigin = os.Getenv("ALLOWED_ORIGIN") // "" = same-origin only
	keepAlive     = time.Duration(envInt("KEEPALIVE_MS", 15000)) * time.Millisecond
	tick          = time.Duration(envInt("TICK_MS", 2000)) * time.Millisecond
	maxClients    = envInt("MAX_CLIENTS", 1000)
	bufferSize    = envInt("BUFFER_SIZE", 1000)
	retryMS       = envInt("RETRY_MS", 3000)
)

const (
	maxBody      = 64 * 1024
	clientQueue  = 256              // events a client may lag behind before it is dropped
	writeTimeout = 10 * time.Second // a stuck client can't pin a goroutine forever
)

// The event name the publish endpoint accepts (the hub enforces the same rule).
var eventName = regexp.MustCompile(`^[A-Za-z0-9._:-]{1,64}$`)

// ─── http ───────────────────────────────────────────────────────────────────

func authorised(r *http.Request) bool {
	h := r.Header.Get("Authorization")
	if !strings.HasPrefix(h, "Bearer ") {
		return false
	}
	a, b := sha256.Sum256([]byte(h[7:])), sha256.Sum256([]byte(token))
	return subtle.ConstantTimeCompare(a[:], b[:]) == 1 // fixed-length digests: no timing/length leak
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func unauthorized(w http.ResponseWriter) {
	w.Header().Set("WWW-Authenticate", "Bearer")
	writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
}

func cors(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if allowedOrigin != "" {
			w.Header().Add("Vary", "Origin")
			if r.Header.Get("Origin") == allowedOrigin {
				hd := w.Header()
				hd.Set("Access-Control-Allow-Origin", allowedOrigin) // never "*" with auth
				hd.Set("Access-Control-Allow-Headers", "Authorization, Last-Event-ID, Content-Type")
				hd.Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
				hd.Set("Access-Control-Max-Age", "600")
			}
		}
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func publishRoute(h *ssehub.Hub) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !authorised(r) {
			unauthorized(w)
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, maxBody)
		var body struct {
			Event string `json:"event"`
			Data  any    `json:"data"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			var tooBig *http.MaxBytesError
			if errors.As(err, &tooBig) {
				writeJSON(w, http.StatusRequestEntityTooLarge, map[string]string{"error": "payload too large"})
				return
			}
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json"})
			return
		}
		id, err := h.Publish(body.Event, body.Data)
		if errors.Is(err, ssehub.ErrInvalidEvent) {
			writeJSON(w, http.StatusUnprocessableEntity, map[string]string{"error": "event must match " + eventName.String()})
			return
		}
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid data"})
			return
		}
		writeJSON(w, http.StatusCreated, map[string]uint64{"id": id})
	}
}

func main() {
	h := ssehub.New(ssehub.Options{
		BufferSize:       bufferSize,
		KeepAlive:        keepAlive,
		RetryMS:          retryMS,
		MaxClients:       maxClients,
		LastEventIDParam: envStr("LAST_EVENT_ID_PARAM", ""),
	})
	mux := http.NewServeMux()
	mux.HandleFunc("GET /stream", func(w http.ResponseWriter, r *http.Request) {
		if !authorised(r) {
			unauthorized(w)
			return
		}
		h.ServeStream(w, r, ssehub.StreamOptions{}) // replay, topics, keep-alive, caps: all in the hub
	})
	mux.HandleFunc("POST /publish", publishRoute(h))
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "clients": h.Count(nil)})
	})
	mux.HandleFunc("/", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "not found"})
	})

	srv := &http.Server{
		Addr:              ":" + port,
		Handler:           cors(mux),
		ReadHeaderTimeout: 10 * time.Second, // slowloris
		IdleTimeout:       60 * time.Second,
		// WriteTimeout deliberately 0: it would kill every stream. The hub sets per-write deadlines.
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if tick > 0 {
		go func() {
			t := time.NewTicker(tick)
			defer t.Stop()
			for n := 1; ; n++ {
				select {
				case <-t.C:
					_, _ = h.Publish("tick", map[string]any{"n": n, "t": time.Now().UnixMilli()})
				case <-ctx.Done():
					return
				}
			}
		}()
	}

	go func() {
		log.Printf("SSE server on :%s token=%s", port, map[bool]string{true: "demo-token (CHANGE ME)", false: "***"}[token == "demo-token"])
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatal(err)
		}
	}()

	<-ctx.Done()
	h.Close() // streams end → Shutdown can finish (clients reconnect and resume by id)
	sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(sctx)
}
