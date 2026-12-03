package connector

import (
	"context"
	"testing"

	"maunium.net/go/mautrix/bridgev2/networkid"

	"github.com/bostrot/mautrix-mattermost/pkg/mattermost"
)

// A muted Mattermost channel is muted in Matrix too, but a Matrix client still
// notifies for a reply inside a thread. network.flatten_muted_threads posts
// such replies as plain messages, so a muted channel stays quiet, while
// anything that should reach the user keeps its thread.

type flattenCase struct {
	name      string
	enabled   bool
	muted     bool
	post      mattermost.Post
	inThread  bool // the user wrote the root or a reply in the thread
	wantRoot  networkid.MessageID
	wantFlat  bool
	rationale string
}

func flattenClient(tc flattenCase) *MattermostClient {
	c := newBackfillClient("http://unused")
	c.Username = "me_user"
	c.flattenMutedThreadsFn = func() bool { return tc.enabled }
	c.inThreadFn = func(channelID, root string) bool { return tc.inThread }
	c.muted = map[string]bool{"ch1": tc.muted}
	return c
}

func TestFlattenMutedThreads(t *testing.T) {
	reply := func(user, msg string) mattermost.Post {
		return mattermost.Post{ID: "r1", UserID: user, ChannelID: "ch1", RootID: "root1", Message: msg}
	}
	cases := []flattenCase{
		{name: "muted channel, someone else's thread: flat", enabled: true, muted: true,
			post: reply("u2", "Increment accepted"), wantFlat: true},
		{name: "option off: stays threaded", enabled: false, muted: true,
			post: reply("u2", "Increment accepted"), wantRoot: "root1"},
		{name: "channel not muted: stays threaded", enabled: true, muted: false,
			post: reply("u2", "Increment accepted"), wantRoot: "root1"},
		{name: "mention of the user: stays threaded", enabled: true, muted: true,
			post: reply("u2", "ping @me_user please look"), wantRoot: "root1"},
		{name: "channel-wide mention: stays threaded", enabled: true, muted: true,
			post: reply("u2", "@channel deploy is live"), wantRoot: "root1"},
		{name: "a thread the user is in: stays threaded", enabled: true, muted: true, inThread: true,
			post: reply("u2", "Increment accepted"), wantRoot: "root1"},
		{name: "the user's own reply: stays threaded", enabled: true, muted: true,
			post: reply("me", "my own reply"), wantRoot: "root1"},
		{name: "not a reply: nothing to flatten", enabled: true, muted: true,
			post: mattermost.Post{ID: "p1", UserID: "u2", ChannelID: "ch1", Message: "top level"}, wantRoot: ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := flattenClient(tc)
			post := tc.post
			cm, err := c.convertPost(context.Background(), nil, "!room:example", &post)
			if err != nil {
				t.Fatal(err)
			}
			got := networkid.MessageID("")
			if cm.ThreadRoot != nil {
				got = *cm.ThreadRoot
			}
			if tc.wantFlat && got != "" {
				t.Fatalf("thread root = %q, want a flat message", got)
			}
			if !tc.wantFlat && got != tc.wantRoot {
				t.Fatalf("thread root = %q, want %q", got, tc.wantRoot)
			}
		})
	}
}

// The reply is still a reply on the Mattermost side: nothing about the post
// changes, only how it is presented in Matrix.
func TestFlattenKeepsQuotedReplyTarget(t *testing.T) {
	tc := flattenCase{enabled: true, muted: true}
	c := flattenClient(tc)
	post := mattermost.Post{ID: "r1", UserID: "u2", ChannelID: "ch1", RootID: "root1", Message: "text"}
	cm, err := c.convertPost(context.Background(), nil, "!room:example", &post)
	if err != nil {
		t.Fatal(err)
	}
	if cm.ThreadRoot != nil {
		t.Fatalf("thread root = %v, want none", *cm.ThreadRoot)
	}
	if len(cm.Parts) != 1 || cm.Parts[0].Content.Body != "text" {
		t.Fatalf("the message itself changed: %+v", cm.Parts)
	}
}
