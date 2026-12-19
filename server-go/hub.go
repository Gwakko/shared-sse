// Package ssehub is the server half of the contract @gwakko/shared-sse expects, for Go (standard
// library only): numbered events in a ring buffer, Last-Event-ID replay, a `resync` event when the
// gap cannot be replayed, ?topics= filtering, keep-alive comments, the retry: hint, proxy-safe
// headers, a client cap with Retry-After, and eviction of clients that cannot keep up.
//
// It does NOT do authentication, CORS or routing: do those before calling ServeStream.
//
//	hub := ssehub.New(ssehub.Options{})
//	mux.HandleFunc("GET /stream", func(w http.ResponseWriter, r *http.Request) {
//		if !authorised(r) { http.Error(w, "unauthorized", 401); return }
//		hub.ServeStream(w, r, ssehub.StreamOptions{Tag: userID(r)})
//	})
//	hub.Publish("order.created", map[string]any{"id": 1})
//
// The http.Server must not set WriteTimeout (it would kill every stream); the hub sets its own
// per-write deadline instead.
package ssehub

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Options configure a Hub. Zero values pick the defaults noted.
type Options struct {
	BufferSize   int           // events kept for replay (1000)
	KeepAlive    time.Duration // keep-alive comment interval (15s); keep it below any proxy idle timeout
	RetryMS      int           // `retry:` hint sent to clients (3000)
	MaxClients   int           // concurrent streams; the next gets 503 + Retry-After: 5 (1000)
	MaxTopics    int           // max names in ?topics= (100)
	ClientQueue  int           // events a client may lag behind before it is dropped (256)
	WriteTimeout time.Duration // per-write deadline, so a dead peer cannot pin a goroutine (10s)

	// LastEventIDParam also accepts the resume cursor from this query parameter when the Last-Event-ID
	// header is absent (pairs with the client's `lastEventIdParam`). Empty = header only.
	LastEventIDParam string

	// Retain keeps the newest event of these names ("*" = every name) and sends it, without an id, to a
	// stream that has no valid cursor (a fresh client, or after `resync`) — like MQTT retained messages.
	// It respects the stream's topics and PublishTo's audience.
	Retain []string

	// OnConnect / OnDisconnect observe streams. resumed is true when a valid Last-Event-ID was replayed.
	// reason is "client", "slow" or "closed". They run on the hub's goroutines: keep them quick.
	OnConnect    func(tag any, resumed bool)
	OnDisconnect func(tag any, reason string)
}

// Event is one entry of a Snapshot.
type Event struct {
	Name string
	Data any
}

// StreamOptions are per stream.
type StreamOptions struct {
	// Tag says who this stream belongs to (user id, tenant, role…); match it with PublishTo and
	// Disconnect. Set it from your authenticated session, never from the request.
	Tag any
	// Topics overrides ?topics= from the URL when non-nil (an empty non-nil slice = nothing).
	Topics []string
	// Snapshot returns the current state, sent (without ids) to a stream that has no valid cursor, after
	// the retained events. It respects the stream's topics.
	Snapshot func() []Event
}

// Stats are counters since the hub was created.
type Stats struct {
	Published, Clients, PeakClients, Connections, Resumed, Resyncs, SlowDrops, Refused uint64
}

var (
	eventName = regexp.MustCompile(`^[A-Za-z0-9._:-]{1,64}$`) // never let anyone put raw text into `event:`
	digits    = regexp.MustCompile(`^\d{1,15}$`)
)

// ErrInvalidEvent is returned by Publish for an event name that is not [A-Za-z0-9._:-]{1,64}.
var ErrInvalidEvent = errors.New("ssehub: invalid event name")

type entry struct {
	id    uint64
	event string
	block string
	to    func(tag any) bool
}

type client struct {
	ch     chan string
	topics map[string]struct{} // nil = everything
	tag    any
}

func (c *client) wants(event string) bool {
	if c.topics == nil {
		return true
	}
	_, ok := c.topics[event]
	return ok
}

// Hub fans events out to the open streams. Safe for concurrent use.
type Hub struct {
	opt       Options
	mu        sync.Mutex
	nextID    uint64
	log       []entry
	clients   map[*client]struct{}
	stats     Stats
	retained  map[string]entry
	retainAll bool
	retainSet map[string]struct{}
	done      chan struct{}
	once      sync.Once
}

// New creates a Hub.
func New(o Options) *Hub {
	if o.BufferSize <= 0 {
		o.BufferSize = 1000
	}
	if o.KeepAlive <= 0 {
		o.KeepAlive = 15 * time.Second
	}
	if o.RetryMS <= 0 {
		o.RetryMS = 3000
	}
	if o.MaxClients <= 0 {
		o.MaxClients = 1000
	}
	if o.MaxTopics <= 0 {
		o.MaxTopics = 100
	}
	if o.ClientQueue <= 0 {
		o.ClientQueue = 256
	}
	if o.WriteTimeout <= 0 {
		o.WriteTimeout = 10 * time.Second
	}
	h := &Hub{opt: o, nextID: 1, clients: map[*client]struct{}{}, done: make(chan struct{}), retained: map[string]entry{}, retainSet: map[string]struct{}{}}
	for _, n := range o.Retain {
		if n == "*" {
			h.retainAll = true
		} else {
			h.retainSet[n] = struct{}{}
		}
	}
	return h
}

// Publish numbers the event, buffers it and sends it to every matching stream. It returns the id.
func (h *Hub) Publish(event string, data any) (uint64, error) { return h.publish(event, data, nil) }

// PublishTo is Publish limited to streams whose Tag satisfies match, for live delivery AND replay.
func (h *Hub) PublishTo(event string, data any, match func(tag any) bool) (uint64, error) {
	return h.publish(event, data, match)
}

func (h *Hub) publish(event string, data any, to func(any) bool) (uint64, error) {
	if !eventName.MatchString(event) {
		return 0, ErrInvalidEvent
	}
	b, err := json.Marshal(data) // json.Marshal never emits raw newlines, so `data:` cannot be split or injected into
	if err != nil {
		return 0, err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	id := h.nextID
	h.nextID++
	h.stats.Published++
	block := fmt.Sprintf("id: %d\nevent: %s\ndata: %s\n\n", id, event, b)
	h.log = append(h.log, entry{id, event, block, to})
	if _, ok := h.retainSet[event]; ok || h.retainAll {
		h.retained[event] = entry{event: event, block: fmt.Sprintf("event: %s\ndata: %s\n\n", event, b), to: to}
	}
	if len(h.log) > h.opt.BufferSize {
		h.log = h.log[len(h.log)-h.opt.BufferSize:]
	}
	for c := range h.clients {
		if !c.wants(event) || (to != nil && !to(c.tag)) {
			continue
		}
		select {
		case c.ch <- block:
		default: // too slow: evict; it reconnects and resumes from Last-Event-ID
			delete(h.clients, c)
			close(c.ch)
			h.stats.SlowDrops++
			h.notifyDisconnect(c, "slow")
		}
	}
	return id, nil
}

// Count returns the open streams, optionally only those whose Tag satisfies match.
func (h *Hub) Count(match func(tag any) bool) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	if match == nil {
		return len(h.clients)
	}
	n := 0
	for c := range h.clients {
		if match(c.tag) {
			n++
		}
	}
	return n
}

// Disconnect ends the streams whose Tag satisfies match (logout, revoked token). The clients
// reconnect and your authentication refuses them. A nil match closes nothing.
func (h *Hub) Disconnect(match func(tag any) bool) int {
	if match == nil {
		return 0
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	n := 0
	for c := range h.clients {
		if match(c.tag) {
			delete(h.clients, c)
			close(c.ch)
			h.notifyDisconnect(c, "closed")
			n++
		}
	}
	return n
}

// Stats returns a snapshot of the counters.
func (h *Hub) Stats() Stats {
	h.mu.Lock()
	defer h.mu.Unlock()
	s := h.stats
	s.Clients = uint64(len(h.clients))
	return s
}

// Close ends every stream (clients reconnect and resume by id). Call it on shutdown, before
// http.Server.Shutdown.
func (h *Hub) Close() { h.once.Do(func() { close(h.done) }) }

func (h *Hub) notifyDisconnect(c *client, reason string) {
	if h.opt.OnDisconnect != nil {
		go h.opt.OnDisconnect(c.tag, reason)
	}
}

// parseTopics: `?topics=a,b` → set; absent → nil (everything); present but empty → empty set (nothing).
func (h *Hub) parseTopics(r *http.Request) (map[string]struct{}, bool) {
	q := r.URL.Query()
	if !q.Has("topics") {
		return nil, true
	}
	set := map[string]struct{}{}
	if raw := q.Get("topics"); raw != "" {
		names := strings.Split(raw, ",")
		if len(names) > h.opt.MaxTopics {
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

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// ServeStream answers a GET stream request. It replies 400 (bad topics) / 503 (busy) itself and
// returns when the stream ends. Authenticate BEFORE calling it.
func (h *Hub) ServeStream(w http.ResponseWriter, r *http.Request, so StreamOptions) {
	var topics map[string]struct{}
	if so.Topics != nil {
		topics = map[string]struct{}{}
		for _, t := range so.Topics {
			topics[t] = struct{}{}
		}
	} else {
		var valid bool
		if topics, valid = h.parseTopics(r); !valid {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid topics"})
			return
		}
	}
	var last *uint64
	v := r.Header.Get("Last-Event-ID")
	if v == "" && h.opt.LastEventIDParam != "" {
		v = r.URL.Query().Get(h.opt.LastEventIDParam)
	}
	if digits.MatchString(v) { // garbage → treated as a fresh client
		n, _ := strconv.ParseUint(v, 10, 64)
		last = &n
	}

	// Replay + registration under ONE lock: no event can fall between "replayed" and "live".
	c := &client{ch: make(chan string, h.opt.ClientQueue), topics: topics, tag: so.Tag}
	var replay, retainedBlocks []string
	resync := ""
	h.mu.Lock()
	if len(h.clients) >= h.opt.MaxClients {
		h.stats.Refused++
		h.mu.Unlock()
		w.Header().Set("Retry-After", "5")
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "busy"})
		return
	}
	if last != nil {
		oldest := h.nextID
		if len(h.log) > 0 {
			oldest = h.log[0].id
		}
		switch {
		case *last >= h.nextID:
			resync = "restart"
			h.stats.Resyncs++
			retainedBlocks = h.retainedFor(c)
		case *last+1 < oldest:
			resync = "gap"
			h.stats.Resyncs++
			retainedBlocks = h.retainedFor(c)
		default:
			h.stats.Resumed++
			for _, e := range h.log {
				if e.id > *last && c.wants(e.event) && (e.to == nil || e.to(c.tag)) {
					replay = append(replay, e.block)
				}
			}
		}
	} else {
		retainedBlocks = h.retainedFor(c)
	}
	h.clients[c] = struct{}{}
	h.stats.Connections++
	if n := uint64(len(h.clients)); n > h.stats.PeakClients {
		h.stats.PeakClients = n
	}
	h.mu.Unlock()
	if h.opt.OnConnect != nil {
		h.opt.OnConnect(c.tag, len(replay) > 0 || (last != nil && resync == ""))
	}
	defer func() {
		h.mu.Lock()
		_, still := h.clients[c]
		if still {
			delete(h.clients, c)
			close(c.ch)
		}
		h.mu.Unlock()
		if still && h.opt.OnDisconnect != nil {
			h.opt.OnDisconnect(c.tag, "client")
		}
	}()

	hd := w.Header()
	hd.Set("Content-Type", "text/event-stream")
	hd.Set("Cache-Control", "no-cache, no-transform") // no-transform: stop proxies re-encoding / buffering
	hd.Set("X-Accel-Buffering", "no")                 // nginx: do not buffer
	w.WriteHeader(http.StatusOK)

	rc := http.NewResponseController(w)
	send := func(s string) bool {
		_ = rc.SetWriteDeadline(time.Now().Add(h.opt.WriteTimeout))
		if _, err := io.WriteString(w, s); err != nil {
			return false
		}
		return rc.Flush() == nil
	}
	if !send(fmt.Sprintf("retry: %d\n\n", h.opt.RetryMS)) {
		return
	}
	if resync != "" && !send(fmt.Sprintf("event: resync\ndata: {\"reason\":%q}\n\n", resync)) {
		return
	}
	for _, p := range retainedBlocks {
		if !send(p) {
			return
		}
	}
	if so.Snapshot != nil && (last == nil || resync != "") {
		for _, e := range so.Snapshot() {
			b, err := json.Marshal(e.Data)
			if err != nil || !eventName.MatchString(e.Name) || !c.wants(e.Name) {
				continue
			}
			if !send(fmt.Sprintf("event: %s\ndata: %s\n\n", e.Name, b)) {
				return
			}
		}
	}
	for _, p := range replay {
		if !send(p) {
			return
		}
	}
	ka := time.NewTicker(h.opt.KeepAlive)
	defer ka.Stop()
	for {
		select {
		case p, open := <-c.ch:
			if !open { // evicted, or disconnected on purpose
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

// retainedFor lists the retained events this client may see (caller holds h.mu).
func (h *Hub) retainedFor(c *client) []string {
	var out []string
	for ev, e := range h.retained {
		if c.wants(ev) && (e.to == nil || e.to(c.tag)) {
			out = append(out, e.block)
		}
	}
	return out
}
