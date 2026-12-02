package connector

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"maunium.net/go/mautrix/bridgev2/status"
)

// wsFake is a Mattermost stand-in: a websocket endpoint that counts
// connections and can drop them, and empty answers for every REST call the
// connection makes on the way up.
type wsFake struct {
	*httptest.Server
	upgrades atomic.Int32
	hangups  atomic.Int32 // connections the client closed or lost
	mu       sync.Mutex
	conns    []*websocket.Conn
}

func newWSFake(t *testing.T) *wsFake {
	t.Helper()
	f := &wsFake{}
	up := websocket.Upgrader{}
	f.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v4/websocket" {
			conn, err := up.Upgrade(w, r, nil)
			if err != nil {
				return
			}
			f.upgrades.Add(1)
			f.mu.Lock()
			f.conns = append(f.conns, conn)
			f.mu.Unlock()
			for { // read until the client goes away
				if _, _, err := conn.ReadMessage(); err != nil {
					f.hangups.Add(1)
					return
				}
			}
		}
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(r.URL.Path, "/users/me"):
			_, _ = w.Write([]byte(`{"id":"test-user","username":"tester"}`))
		case strings.Contains(r.URL.Path, "/preferences"), strings.Contains(r.URL.Path, "/teams"), strings.Contains(r.URL.Path, "/channels"):
			_, _ = w.Write([]byte(`[]`))
		default:
			_, _ = w.Write([]byte(`{}`))
		}
	}))
	t.Cleanup(f.Server.Close)
	return f
}

// dropAll closes every websocket from the server side: a real drop.
func (f *wsFake) dropAll() {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, c := range f.conns {
		_ = c.Close()
	}
	f.conns = nil
}

func waitFor(t *testing.T, what string, within time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(within)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

type stateLog struct {
	mu     sync.Mutex
	states []status.BridgeStateEvent
}

func (s *stateLog) add(st status.BridgeState) {
	s.mu.Lock()
	s.states = append(s.states, st.StateEvent)
	s.mu.Unlock()
}

func (s *stateLog) count(ev status.BridgeStateEvent) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, e := range s.states {
		if e == ev {
			n++
		}
	}
	return n
}

func connectClient(t *testing.T, serverURL string) (*MattermostClient, *stateLog) {
	t.Helper()
	h := newLifecycleHarness(t, lifecycleOptions{})
	c := h.client
	c.ServerURL, c.baseURL = serverURL, serverURL
	// No presence or DM status polling: it needs a database these tests lack.
	c.UserLogin.Bridge.Network = &MattermostConnector{Config: &Config{DMStatus: dmStatusOff}}
	states := &stateLog{}
	c.sendStateFn = states.add
	t.Cleanup(c.Disconnect)
	return c, states
}

// One login, one connection loop: a second Connect while connected must not
// open another websocket, or every event would arrive twice.
func TestConnectIsSingleFlight(t *testing.T) {
	f := newWSFake(t)
	c, _ := connectClient(t, f.URL)
	c.Connect(context.Background())
	c.Connect(context.Background())
	waitFor(t, "the first connection", 2*time.Second, func() bool { return f.upgrades.Load() >= 1 })
	time.Sleep(300 * time.Millisecond)
	if n := f.upgrades.Load(); n != 1 {
		t.Fatalf("%d websocket connections for one login, want 1", n)
	}
}

// After Disconnect the loop is gone: no reconnect, and Connect works again.
func TestDisconnectStopsTheLoop(t *testing.T) {
	f := newWSFake(t)
	c, _ := connectClient(t, f.URL)
	c.Connect(context.Background())
	waitFor(t, "the connection", 2*time.Second, func() bool { return f.upgrades.Load() == 1 })
	c.Disconnect()
	c.Disconnect() // idempotent
	waitFor(t, "Disconnect to close the live socket", 2*time.Second, func() bool { return f.hangups.Load() == 1 })
	time.Sleep(500 * time.Millisecond)
	if n := f.upgrades.Load(); n != 1 {
		t.Fatalf("reconnected after Disconnect: %d connections", n)
	}
	c.Connect(context.Background())
	waitFor(t, "a connection after reconnecting", 2*time.Second, func() bool { return f.upgrades.Load() == 2 })
}

// Connect right after Disconnect starts a new loop at once, and the old loop
// exiting afterwards must not mark the new one as stopped.
func TestReconnectRightAfterDisconnect(t *testing.T) {
	f := newWSFake(t)
	c, _ := connectClient(t, f.URL)
	c.Connect(context.Background())
	waitFor(t, "the connection", 2*time.Second, func() bool { return f.upgrades.Load() == 1 })
	c.Disconnect()
	c.Connect(context.Background())
	waitFor(t, "the new connection", 2*time.Second, func() bool { return f.upgrades.Load() == 2 })
	time.Sleep(300 * time.Millisecond) // the old loop has exited by now
	c.mu.RLock()
	running := c.cancel != nil
	c.mu.RUnlock()
	if !running {
		t.Fatal("the old loop's exit cleared the new connection")
	}
	c.Disconnect()
	f.dropAll()
	time.Sleep(300 * time.Millisecond)
	if n := f.upgrades.Load(); n != 2 {
		t.Fatalf("still reconnecting after Disconnect: %d connections", n)
	}
}

// A deliberate reconnect (after a channel restore) replaces the socket without
// reporting a disconnect; a socket the server drops is reported.
func TestReconnectQuietDropReported(t *testing.T) {
	f := newWSFake(t)
	c, states := connectClient(t, f.URL)
	c.Connect(context.Background())
	waitFor(t, "the connection", 2*time.Second, func() bool { return f.upgrades.Load() == 1 })
	waitFor(t, "the client to be live", 2*time.Second, func() bool {
		c.mu.RLock()
		defer c.mu.RUnlock()
		return c.client != nil
	})
	c.reconnectWebsocket()
	waitFor(t, "the replacement connection", 3*time.Second, func() bool { return f.upgrades.Load() == 2 })
	if n := states.count(status.StateTransientDisconnect); n != 0 {
		t.Fatalf("deliberate reconnect reported %d disconnects", n)
	}
	f.dropAll()
	waitFor(t, "the drop to be reported", 3*time.Second, func() bool {
		return states.count(status.StateTransientDisconnect) == 1
	})
}

// A server that accepts the TCP connection but never answers the websocket
// handshake must not hold a disconnecting login: Disconnect closes it at once.
func TestDisconnectDuringStalledHandshake(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	accepted := make(chan net.Conn, 1)
	closed := make(chan struct{})
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		accepted <- conn
		buf := make([]byte, 4096)
		for { // never answer; notice when the client hangs up
			if _, err := conn.Read(buf); err != nil {
				close(closed)
				return
			}
		}
	}()
	c, _ := connectClient(t, "http://"+ln.Addr().String())
	c.Connect(context.Background())
	select {
	case conn := <-accepted:
		defer conn.Close()
	case <-time.After(2 * time.Second):
		t.Fatal("the client never dialed")
	}
	c.Disconnect()
	select {
	case <-closed:
	case <-time.After(2 * time.Second):
		t.Fatal("Disconnect left the stalled handshake open")
	}
}
