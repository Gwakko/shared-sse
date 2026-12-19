package ssehub

import (
	"bufio"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// serve starts a server over the hub. Cleanup order matters: the hub closes FIRST (ending the
// streams), otherwise httptest.Server.Close would wait for them forever.
func serve(t *testing.T, h *Hub, tagParam string) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h.ServeStream(w, r, StreamOptions{Tag: r.URL.Query().Get(tagParam)})
	}))
	t.Cleanup(srv.Close)
	t.Cleanup(h.Close)
	return srv
}

// read collects lines until `want` matches the accumulated text or the timeout passes.
func read(t *testing.T, resp *http.Response, want string) string {
	t.Helper()
	done := make(chan string, 1)
	go func() {
		var sb strings.Builder
		sc := bufio.NewScanner(resp.Body)
		for sc.Scan() {
			sb.WriteString(sc.Text() + "\n")
			if strings.Contains(sb.String(), want) {
				break
			}
		}
		done <- sb.String()
	}()
	select {
	case s := <-done:
		return s
	case <-time.After(3 * time.Second):
		t.Fatalf("timeout waiting for %q", want)
		return ""
	}
}

func get(t *testing.T, url string, lastID string) *http.Response {
	t.Helper()
	req, _ := http.NewRequest("GET", url, nil)
	if lastID != "" {
		req.Header.Set("Last-Event-ID", lastID)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { resp.Body.Close() })
	return resp
}

func TestPublishReplayAndLive(t *testing.T) {
	h := New(Options{KeepAlive: 50 * time.Millisecond})
	srv := serve(t, h, "u")
	if id, _ := h.Publish("m", 1); id != 1 {
		t.Fatalf("id = %d", id)
	}
	h.Publish("m", 2)
	resp := get(t, srv.URL, "1")
	if ct := resp.Header.Get("Content-Type"); ct != "text/event-stream" {
		t.Fatalf("content-type %q", ct)
	}
	if resp.Header.Get("X-Accel-Buffering") != "no" {
		t.Fatal("missing X-Accel-Buffering")
	}
	out := read(t, resp, "data: 2")
	if !strings.Contains(out, "retry: 3000") || strings.Contains(out, "id: 1\n") {
		t.Fatalf("unexpected replay: %q", out)
	}
	h.Publish("m", 3)
	if out := read(t, resp, "data: 3"); !strings.Contains(out, "id: 3") {
		t.Fatalf("live event missing: %q", out)
	}
}

func TestResyncForFutureAndEvictedCursors(t *testing.T) {
	h := New(Options{BufferSize: 2})
	srv := serve(t, h, "u")
	for i := 0; i < 5; i++ {
		h.Publish("m", i)
	}
	if out := read(t, get(t, srv.URL, "999"), `"reason":"restart"`); !strings.Contains(out, "event: resync") {
		t.Fatalf("no restart resync: %q", out)
	}
	if out := read(t, get(t, srv.URL, "1"), `"reason":"gap"`); !strings.Contains(out, "event: resync") {
		t.Fatalf("no gap resync: %q", out)
	}
	if out := read(t, get(t, srv.URL, "3"), "id: 5"); !strings.Contains(out, "id: 4") {
		t.Fatalf("replay from 3 should include 4 and 5: %q", out)
	}
}

func TestTopicsAndInvalidTopics(t *testing.T) {
	h := New(Options{})
	srv := serve(t, h, "u")
	resp := get(t, srv.URL+"?topics=a", "")
	h.Publish("b", 1)
	h.Publish("a", 2)
	out := read(t, resp, "event: a")
	if strings.Contains(out, "event: b") {
		t.Fatalf("topic filter leaked: %q", out)
	}
	if r := get(t, srv.URL+"?topics=bad%20name", ""); r.StatusCode != 400 {
		t.Fatalf("status %d", r.StatusCode)
	}
}

func TestInvalidEventNameAndNewlinesInData(t *testing.T) {
	h := New(Options{})
	if _, err := h.Publish("bad name", 1); err != ErrInvalidEvent {
		t.Fatalf("err = %v", err)
	}
	if _, err := h.Publish("x\nevent: evil", 1); err != ErrInvalidEvent {
		t.Fatalf("err = %v", err)
	}
	srv := serve(t, h, "u")
	resp := get(t, srv.URL, "")
	h.Publish("m", "line1\nline2\n\nevent: evil")
	out := read(t, resp, "evil")
	if strings.Count(out, "\nevent:") != 1 { // only the real one
		t.Fatalf("injection: %q", out)
	}
}

func TestClientCapRefusesWith503(t *testing.T) {
	h := New(Options{MaxClients: 1})
	srv := serve(t, h, "u")
	get(t, srv.URL, "")
	waitFor(t, func() bool { return h.Count(nil) == 1 })
	r := get(t, srv.URL, "")
	if r.StatusCode != 503 || r.Header.Get("Retry-After") != "5" {
		t.Fatalf("status %d retry-after %q", r.StatusCode, r.Header.Get("Retry-After"))
	}
	if h.Stats().Refused != 1 {
		t.Fatalf("stats %+v", h.Stats())
	}
}

func TestTagsPublishToCountDisconnect(t *testing.T) {
	h := New(Options{})
	srv := serve(t, h, "user")
	alice := get(t, srv.URL+"?user=alice", "")
	bob := get(t, srv.URL+"?user=bob", "")
	waitFor(t, func() bool { return h.Count(nil) == 2 })
	is := func(name string) func(any) bool { return func(tag any) bool { return tag == name } }
	h.PublishTo("n", "for alice", is("alice"))
	h.Publish("n", "everyone")
	if out := read(t, alice, "everyone"); !strings.Contains(out, "for alice") {
		t.Fatalf("alice missed hers: %q", out)
	}
	if out := read(t, bob, "everyone"); strings.Contains(out, "for alice") {
		t.Fatalf("bob got alice's event: %q", out)
	}
	// replay honours the audience
	if out := read(t, get(t, srv.URL+"?user=bob", "0"), "everyone"); strings.Contains(out, "for alice") {
		t.Fatalf("replay leaked: %q", out)
	}
	if h.Count(is("alice")) != 1 || h.Disconnect(is("alice")) != 1 || h.Disconnect(nil) != 0 {
		t.Fatal("count/disconnect")
	}
	waitFor(t, func() bool { return h.Count(is("alice")) == 0 })
}

func TestCloseEndsStreams(t *testing.T) {
	h := New(Options{})
	srv := serve(t, h, "u")
	resp := get(t, srv.URL, "")
	waitFor(t, func() bool { return h.Count(nil) == 1 })
	h.Close()
	h.Close() // idempotent
	done := make(chan struct{})
	go func() {
		bufio.NewReader(resp.Body).ReadString(0) // returns when the stream ends
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("stream did not end on Close")
	}
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	for i := 0; i < 300; i++ {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("condition not met")
}
