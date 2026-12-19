// Reference SSE server for @gwakko/shared-sse — Go, standard library only.
//
//	go run .      (PORT=3001 SSE_TOKEN=demo-token ALLOWED_ORIGIN=http://localhost:8080)
//
// ids + Last-Event-ID replay, resync signal, keep-alive comments, retry hint,
// proxy-safe headers, Bearer auth, CORS, connection cap with Retry-After,
// slow-client eviction, per-write deadlines, graceful shutdown.
package main

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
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

// Never let clients put raw text into `event:` — it is a protocol field.
var eventName = regexp.MustCompile(`^[A-Za-z0-9._:-]{1,64}$`)
var digits = regexp.MustCompile(`^\d{1,15}$`)

const maxTopics = 100

func hasKey(m map[string]struct{}, k string) bool {
	_, ok := m[k]
	return ok
}

// ─── hub ────────────────────────────────────────────────────────────────────

type entry struct {
	id      uint64
	event   string
	payload string // pre-serialised SSE block
}

type client struct {
	ch     chan string
	topics map[string]struct{} // nil = everything
}

type hub struct {
	mu      sync.Mutex
	nextID  uint64
	log     []entry
	clients map[*client]struct{}
	done    chan struct{} // closed on shutdown so streaming handlers return
}

func newHub() *hub {
	return &hub{nextID: 1, clients: map[*client]struct{}{}, done: make(chan struct{})}
}

func (h *hub) publish(event string, data any) (uint64, error) {
	b, err := json.Marshal(data) // json.Marshal never emits raw newlines → no field injection
	if err != nil {
		return 0, err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	id := h.nextID
	h.nextID++
	p := fmt.Sprintf("id: %d\nevent: %s\ndata: %s\n\n", id, event, b)
	h.log = append(h.log, entry{id, event, p})
	if len(h.log) > bufferSize {
		h.log = h.log[len(h.log)-bufferSize:]
	}
	for c := range h.clients {
		if !c.wants(event) {
			continue
		}
		select {
		case c.ch <- p:
		default:
			// Too slow: evict. It reconnects and resumes from Last-Event-ID.
			delete(h.clients, c)
			close(c.ch)
		}
	}
	return id, nil
}

// subscribe returns the replay and registers the client under ONE lock, so no
// event can fall between "replayed" and "live" (the classic SSE race).
func (c *client) wants(event string) bool {
	if c.topics == nil {
		return true
	}
	_, ok := c.topics[event]
	return ok
}

// parseTopics: `?topics=a,b` → set; absent → nil (everything); present but empty → empty set (nothing).
func parseTopics(r *http.Request) (map[string]struct{}, bool) {
	q := r.URL.Query()
	if !q.Has("topics") {
		return nil, true
	}
	set := map[string]struct{}{}
	if raw := q.Get("topics"); raw != "" {
		names := strings.Split(raw, ",")
		if len(names) > maxTopics {
			return nil, false
		}
		for _, n := range names {
			if !eventName.MatchString(n) {
				return nil, false
			}
			set[n] = struct{}{}
		}
	}
	return set, true
}

func (h *hub) subscribe(last *uint64, topics map[string]struct{}) (c *client, replay []string, resync string, ok bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.clients) >= maxClients {
		return nil, nil, "", false
	}
	if last != nil {
		oldest := h.nextID
		if len(h.log) > 0 {
			oldest = h.log[0].id
		}
		switch {
		case *last >= h.nextID:
			resync = "restart" // server restarted, ids reset
		case *last+1 < oldest:
			resync = "gap" // older than our buffer
		default:
			for _, e := range h.log {
				if e.id > *last && (topics == nil || hasKey(topics, e.event)) {
					replay = append(replay, e.payload)
				}
			}
		}
	}
	c = &client{ch: make(chan string, clientQueue), topics: topics}
	h.clients[c] = struct{}{}
	return c, replay, resync, true
}

func (h *hub) unsubscribe(c *client) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if _, ok := h.clients[c]; ok {
		delete(h.clients, c)
		close(c.ch)
	}
}

func (h *hub) count() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.clients)
}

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

func (h *hub) stream(w http.ResponseWriter, r *http.Request) {
	if !authorised(r) {
		unauthorized(w)
		return
	}
	topics, valid := parseTopics(r)
	if !valid {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid topics"})
		return
	}
	rc := http.NewResponseController(w)

	var last *uint64
	if v := r.Header.Get("Last-Event-ID"); digits.MatchString(v) { // garbage → treated as a fresh client
		n, _ := strconv.ParseUint(v, 10, 64)
		last = &n
	}
	c, replay, resync, ok := h.subscribe(last, topics)
	if !ok {
		w.Header().Set("Retry-After", "5")
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "busy"})
		return
	}
	defer h.unsubscribe(c)

	hd := w.Header()
	hd.Set("Content-Type", "text/event-stream")
	hd.Set("Cache-Control", "no-cache, no-transform")
	hd.Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)

	// Every write gets a fresh deadline (the server-wide WriteTimeout must be 0
	// for streaming) so a dead peer is noticed instead of blocking forever.
	send := func(s string) bool {
		_ = rc.SetWriteDeadline(time.Now().Add(writeTimeout))
		if _, err := io.WriteString(w, s); err != nil {
			return false
		}
		return rc.Flush() == nil
	}

	if !send(fmt.Sprintf("retry: %d\n\n", retryMS)) {
		return
	}
	if resync != "" && !send(fmt.Sprintf("event: resync\ndata: {\"reason\":%q}\n\n", resync)) {
		return
	}
	for _, p := range replay {
		if !send(p) {
			return
		}
	}

	ka := time.NewTicker(keepAlive)
	defer ka.Stop()
	for {
		select {
		case p, open := <-c.ch:
			if !open { // evicted as too slow
				return
			}
			if !send(p) {
				return
			}
		case <-ka.C:
			if !send(": keep-alive\n\n") {
				return
			}
		case <-r.Context().Done(): // client went away
			return
		case <-h.done: // shutting down
			return
		}
	}
}

func (h *hub) publishRoute(w http.ResponseWriter, r *http.Request) {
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
	if !eventName.MatchString(body.Event) {
		writeJSON(w, http.StatusUnprocessableEntity, map[string]string{"error": "event must match " + eventName.String()})
		return
	}
	id, err := h.publish(body.Event, body.Data)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid data"})
		return
	}
	writeJSON(w, http.StatusCreated, map[string]uint64{"id": id})
}

func main() {
	h := newHub()
	mux := http.NewServeMux()
	mux.HandleFunc("GET /stream", h.stream)
	mux.HandleFunc("POST /publish", h.publishRoute)
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "clients": h.count()})
	})
	mux.HandleFunc("/", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "not found"})
	})

	srv := &http.Server{
		Addr:              ":" + port,
		Handler:           cors(mux),
		ReadHeaderTimeout: 10 * time.Second, // slowloris
		IdleTimeout:       60 * time.Second,
		// WriteTimeout deliberately 0: it would kill every stream. Per-write deadlines are used instead.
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
					_, _ = h.publish("tick", map[string]any{"n": n, "t": time.Now().UnixMilli()})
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
	close(h.done) // streaming handlers return → Shutdown can finish (clients reconnect and resume by id)
	sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(sctx)
}
