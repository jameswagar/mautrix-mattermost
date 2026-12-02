package connector

import (
	"strings"
	"testing"
	"time"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/networkid"

	"github.com/bostrot/mautrix-mattermost/pkg/mattermost"
)

// Read receipts share the room's event queue with messages, and each one is a
// round trip to the homeserver. During a burst of incoming messages
// Mattermost reports the channel viewed after every post; when every view
// re-marked every thread in the room, a 14-message burst produced 124 receipts
// and the messages reached Matrix up to 14 s late, out of order with replies
// sent meanwhile. These tests pin down that only reads that move something
// forward are sent.

// Someone else typing is not the user reading the room.
func TestTypingDoesNotMarkRead(t *testing.T) {
	p := newProcessEventsHarness(t, lifecycleOptions{})
	p.deliver(&mattermost.TypingEvent{UserID: "someone-else", ChannelID: "chan-ws"})
	got := p.queuedTypes()
	if len(got) != 1 || got[0] != bridgev2.RemoteEventTyping {
		t.Fatalf("queued %v, want only the typing notification", got)
	}
}

// A thread is marked read again only when it has a message newer than the
// point it was last marked read up to.
func TestChannelViewsSkipThreadsWithNothingNew(t *testing.T) {
	c, got := threadReadClient(t, false)
	latest := map[string]time.Time{"r1": threadActivity, "r2": threadActivity}
	c.threadRootsFn = func(channelID string, since time.Time) map[string]time.Time {
		out := map[string]time.Time{}
		if channelID == "chan" {
			for k, v := range latest {
				out[k] = v
			}
		}
		return out
	}
	ts := int64(1794950000000)
	view := func(ms int64) string {
		*got = nil
		c.handleChannelsViewed(&mattermost.ChannelsViewedEvent{Times: map[string]int64{"chan": ms}})
		return strings.Join(*got, ",")
	}
	if g := view(ts); g != "chan@"+at(ts)+",chan/r1@"+at(ts)+",chan/r2@"+at(ts) {
		t.Fatalf("first view: %s", g)
	}
	if g := view(ts + 1000); g != "chan@"+at(ts+1000) {
		t.Fatalf("view with no new thread replies re-marked threads: %s", g)
	}
	latest["r1"] = time.UnixMilli(ts + 1500) // a new reply in r1 only
	if g := view(ts + 2000); g != "chan@"+at(ts+2000)+",chan/r1@"+at(ts+2000) {
		t.Fatalf("after a reply in r1: %s", g)
	}
}

// A view that adds nothing to read (the room's latest message is the one
// already receipted) sends no room receipt.
func TestRepeatedViewOfSameMessageSendsNoReceipt(t *testing.T) {
	c, got := threadReadClient(t, false)
	c.threadRootsFn = func(string, time.Time) map[string]time.Time { return nil }
	target := networkid.MessageID("post1")
	c.lastMainMessageFn = func(string, time.Time) networkid.MessageID { return target }
	ts := int64(1794950000000)
	view := func(ms int64) string {
		*got = nil
		c.handleChannelsViewed(&mattermost.ChannelsViewedEvent{Times: map[string]int64{"chan": ms}})
		return strings.Join(*got, ",")
	}
	if g := view(ts); g != "chan@"+at(ts) {
		t.Fatalf("first view: %s", g)
	}
	if g := view(ts + 1000); g != "" {
		t.Fatalf("second view of the same message sent %s", g)
	}
	target = "post2"
	if g := view(ts + 2000); g != "chan@"+at(ts+2000) {
		t.Fatalf("view after a new message: %s", g)
	}
	// Unknown target (no database): always sent, as before.
	target = ""
	if g := view(ts + 3000); g != "chan@"+at(ts+3000) {
		t.Fatalf("view with unknown target: %s", g)
	}
	if g := view(ts + 4000); g != "chan@"+at(ts+4000) {
		t.Fatalf("second view with unknown target: %s", g)
	}
}

// The catch-up on connect still marks everything, even what was marked before
// the reconnect: rooms may have been rebuilt since.
func TestCatchUpIgnoresEarlierReceipts(t *testing.T) {
	c, got := threadReadClient(t, false)
	c.lastMainMessageFn = func(string, time.Time) networkid.MessageID { return "post1" }
	c.userThreadsFn = func(string) ([]*mattermost.UserThread, error) { return nil, nil }
	ts := int64(1794950000000)
	c.handleChannelsViewed(&mattermost.ChannelsViewedEvent{Times: map[string]int64{"chan": ts}})
	*got = nil
	c.noteMemberships([]*mattermost.ChannelMember{{ChannelID: "chan", LastViewedAt: ts + 1000}})
	c.catchUpThreadReads([]*mattermost.Team{{ID: "teamB"}})
	if g := strings.Join(*got, ","); g != "chan@"+at(ts+1000)+",chan/r1@"+at(ts+1000)+",chan/r2@"+at(ts+1000) {
		t.Fatalf("catch-up: %s", g)
	}
}
