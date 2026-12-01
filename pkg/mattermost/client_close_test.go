package mattermost

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// wsServer accepts a websocket and keeps sending frames, so a connected client
// has a live read loop that only shutdown can stop.
func wsServer(t *testing.T) *httptest.Server {
	t.Helper()
	up := websocket.Upgrader{}
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		for {
			select {
			case <-r.Context().Done():
				return
			case <-time.After(20 * time.Millisecond):
			}
			if err := conn.WriteMessage(websocket.TextMessage,
				[]byte(`{"event":"status_change","seq":1}`)); err != nil {
				return
			}
		}
	}))
}

// Close must not return until the read loop has exited. If it returns early the
// replaced connection keeps delivering frames, so the bridge ends up with two
// live sockets and every event arrives twice.
func TestCloseWaitsForReadLoop(t *testing.T) {
	srv := wsServer(t)
	defer srv.Close()

	c := NewClient(srv.URL, "tok")
	if err := c.Connect(); err != nil {
		t.Fatalf("connect: %v", err)
	}
	go func() {
		for range c.Events {
		}
	}()
	time.Sleep(50 * time.Millisecond)

	done := make(chan struct{})
	go func() {
		c.Close()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("Close did not return: the read loop was left running")
	}

	select {
	case _, ok := <-c.Events:
		if ok {
			t.Fatal("events still arriving after Close")
		}
	case <-time.After(time.Second):
		t.Fatal("events channel not closed after Close")
	}
}

func TestCloseIsIdempotent(t *testing.T) {
	srv := wsServer(t)
	defer srv.Close()

	c := NewClient(srv.URL, "tok")
	if err := c.Connect(); err != nil {
		t.Fatalf("connect: %v", err)
	}
	go func() {
		for range c.Events {
		}
	}()
	c.Close()
	c.Close()
}

// Close on a client that never connected must be safe.
func TestCloseWithoutConnect(t *testing.T) {
	NewClient("http://unused", "tok").Close()
}
