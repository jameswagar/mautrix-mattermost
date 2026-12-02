package connector

import (
	"testing"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/simplevent"

	"github.com/bostrot/mautrix-mattermost/pkg/mattermost"
)

// Ports of upstream fixes the fork was missing (upstream 5bd9234).

// A post you delete in Mattermost is your deletion: it must be double-puppeted
// as you, not sent anonymously.
func TestOwnDeletionIsFromMe(t *testing.T) {
	for _, tc := range []struct {
		author string
		fromMe bool
	}{{"test-user", true}, {"alice", false}} {
		p := newProcessEventsHarness(t, lifecycleOptions{})
		p.client.mu.Lock()
		p.client.channels = map[string]*mattermost.Channel{"chan-ws": {ID: "chan-ws", Type: "D", Name: "test-user__alice"}}
		p.client.mu.Unlock()
		p.deliver(&mattermost.PostDeletedEvent{ChannelID: "chan-ws", Post: &mattermost.Post{ID: "post1", ChannelID: "chan-ws", UserID: tc.author}})
		evs := p.events.drain()
		if len(evs) != 1 {
			t.Fatalf("%s: queued %d events, want 1", tc.author, len(evs))
		}
		rm, ok := evs[0].(*simplevent.MessageRemove)
		if !ok || rm.GetType() != bridgev2.RemoteEventMessageRemove {
			t.Fatalf("%s: queued %T, want a message removal", tc.author, evs[0])
		}
		s := rm.GetSender()
		if s.IsFromMe != tc.fromMe || string(s.Sender) != tc.author {
			t.Fatalf("%s: sender %+v, want IsFromMe=%v", tc.author, s, tc.fromMe)
		}
		if tc.fromMe && s.SenderLogin == "" {
			t.Fatalf("own deletion has no sender login: %+v", s)
		}
	}
}

// When neither half of a DM channel name is you, guessing would name the DM
// after the wrong person.
func TestDMOtherUserIDNoGuess(t *testing.T) {
	id1 := "aaaaaaaaaaaaaaaaaaaaaaaaaa"
	id2 := "bbbbbbbbbbbbbbbbbbbbbbbbbb"
	if got := dmOtherUserID(id1+"__"+id2, "cccccccccccccccccccccccccc"); got != "" {
		t.Fatalf("guessed %q though own ID is in neither half", got)
	}
	if got := dmOtherUserID(id1+"__"+id2, id1); got != id2 {
		t.Fatalf("got %q, want %q", got, id2)
	}
	if got := dmOtherUserID(id1+"__"+id2, id2); got != id1 {
		t.Fatalf("got %q, want %q", got, id1)
	}
	if got := dmOtherUserID("a__b__c", "a"); got != "" {
		t.Fatalf("ambiguous name gave %q", got)
	}
}


// A DM whose name does not say who the other person is asks the server.
func TestDMOtherUserFallsBackToMembers(t *testing.T) {
	c := &MattermostClient{
		UserID: "me",
		channelMembersFn: func(channelID string) ([]*mattermost.ChannelMember, error) {
			return []*mattermost.ChannelMember{{ChannelID: channelID, UserID: "me"}, {ChannelID: channelID, UserID: "alice"}}, nil
		},
	}
	if got := c.dmOtherUser(&mattermost.Channel{ID: "dm1", Name: "someone__else", Type: "D"}); got != "alice" {
		t.Fatalf("dmOtherUser = %q, want alice from the member list", got)
	}
}
