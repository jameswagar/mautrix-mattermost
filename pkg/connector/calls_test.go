package connector

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/simplevent"
	"maunium.net/go/mautrix/event"

	"github.com/bostrot/mautrix-mattermost/pkg/mattermost"
)

func TestIncomingCallLiveEvent(t *testing.T) {
	for _, tc := range []struct {
		name, kind         string
		change             func(*mattermost.Post)
		config             string
		muted, want, probe bool
	}{
		{name: "incoming", kind: "D", config: `{"EnableRinging":true}`, want: true, probe: true},
		{name: "ringing disabled", kind: "D", config: `{"EnableRinging":false}`, probe: true},
		{name: "config unreadable", kind: "D", config: `{`, probe: true},
		{name: "mute", kind: "D", muted: true},
		{name: "outgoing", kind: "D", change: func(p *mattermost.Post) { p.UserID = "test-user" }},
		{name: "no sender", kind: "D", change: func(p *mattermost.Post) { p.UserID = "" }},
		{name: "group DM", kind: "G"},
		{name: "public channel", kind: "O"},
		{name: "private channel", kind: "P"},
		{name: "unknown channel", kind: ""},
		{name: "stale", kind: "D", change: func(p *mattermost.Post) { p.CreateAt -= 31000 }},
		{name: "future", kind: "D", change: func(p *mattermost.Post) { p.CreateAt += 60000 }},
		{name: "call ended", kind: "D", change: func(p *mattermost.Post) { p.Props["call_status"] = "ended" }},
		{name: "no answer", kind: "D", change: func(p *mattermost.Post) { p.Props["call_status"] = "no_answer" }},
		{name: "caller canceled", kind: "D", change: func(p *mattermost.Post) { p.Props["call_status"] = "canceled_by_caller" }},
		{name: "missing status", kind: "D", change: func(p *mattermost.Post) { delete(p.Props, "call_status") }},
		{name: "malformed status", kind: "D", change: func(p *mattermost.Post) { p.Props["call_status"] = true }},
		{name: "ordinary message", kind: "D", change: func(p *mattermost.Post) { p.Type = "" }},
		{name: "deleted post", kind: "D", change: func(p *mattermost.Post) { p.DeleteAt = p.CreateAt }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls++
				if r.URL.Path != "/sub/plugins/com.mattermost.calls/config" || r.Method != http.MethodGet || r.Header.Get("Authorization") != "Bearer tok" {
					t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
					w.WriteHeader(404)
					return
				}
				fmt.Fprint(w, tc.config)
			}))
			defer srv.Close()
			h := newProcessEventsHarness(t, lifecycleOptions{})
			h.client.baseURL = srv.URL + "/sub"
			post := decodeTestPost(t, callPostJSON)
			post.ID = testPostID
			post.ChannelID = "dm-1"
			post.UserID = "alice"
			post.CreateAt = time.Now().Add(-time.Second).UnixMilli()
			if tc.change != nil {
				tc.change(post)
			}
			if tc.muted {
				h.client.swapMuted(post.ChannelID, true)
			}
			h.deliver(&mattermost.PostedEvent{Post: post, ChannelID: post.ChannelID, ChannelType: tc.kind})
			queued := h.events.drain()
			if len(queued) != 1 {
				t.Fatalf("queued %d events, want exactly one original post", len(queued))
			}
			msg, ok := queued[0].(*simplevent.Message[*mattermost.Post])
			if !ok || string(msg.ID) != post.ID || string(msg.Sender.Sender) != post.UserID {
				t.Fatalf("post identity changed: %#v", queued[0])
			}
			cm, err := msg.ConvertMessageFunc(context.Background(), &bridgev2.Portal{Portal: &database.Portal{}}, nil, msg.Data)
			if err != nil || len(cm.Parts) != 1 {
				t.Fatalf("convert: %v, %#v", err, cm)
			}
			content := cm.Parts[0].Content
			wire, err := json.Marshal(content)
			if err != nil {
				t.Fatal(err)
			}
			if tc.want {
				if !strings.Contains(string(wire), `"com.beeper.action_message":{"type":"call","call_type":"voice"}`) {
					t.Errorf("missing Beeper call signal: %s", wire)
				}
				if content.MsgType != event.MsgText || !strings.Contains(content.Body, post.Message) || !strings.Contains(content.FormattedBody, `href="`+srv.URL+`/sub/_redirect/pl/`+post.ID+`">Open in Mattermost</a>`) || len(content.BeeperLinkPreviews) != 0 {
					t.Errorf("incorrect call body/link: %+v", content)
				}
			} else if content.BeeperActionMessage != nil || strings.Contains(content.Body, "Open in Mattermost") {
				t.Errorf("unexpected call alert: %s", wire)
			}
			if (calls == 1) != tc.probe || calls > 1 {
				t.Errorf("Calls config requests = %d, want probe = %t", calls, tc.probe)
			}
		})
	}
}

func TestIncomingCallHistoryAndEditStayOrdinary(t *testing.T) {
	c := newBackfillClient("http://127.0.0.1:1")
	p := decodeTestPost(t, callPostJSON)
	p.UserID = "alice"
	p.CreateAt = time.Now().Add(-time.Second).UnixMilli()
	portal := &bridgev2.Portal{Portal: &database.Portal{}}
	bm := c.newBackfillMessage(context.Background(), nil, portal, p, "")
	if bm == nil || len(bm.Parts) != 1 || bm.Parts[0].Content.BeeperActionMessage != nil {
		t.Fatalf("backfill sent a live alert: %+v", bm)
	}
	p.Message = "Call ended"
	p.Props = map[string]any{"call_status": "ended"}
	edit, err := c.convertPostEdit(context.Background(), nil, "", []*database.Message{{}}, p)
	if err != nil || len(edit.ModifiedParts) != 1 || edit.ModifiedParts[0].Content.BeeperActionMessage != nil || edit.ModifiedParts[0].Content.Body != "Call ended" {
		t.Fatalf("terminal call edit: %+v, %v", edit, err)
	}
}
