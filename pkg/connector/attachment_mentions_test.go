package connector

import (
	"context"
	"strings"
	"testing"

	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/bostrot/mautrix-mattermost/pkg/mattermost"
)

// An integration's attachment (a CI report, an alert) can contain @channel or
// @user. Mattermost shows it but does not notify anyone for it; only the post's
// own message can ping. The bridge must do the same: the mention is still
// rendered as a pill, but it is not in the event's m.mentions.
func TestAttachmentMentionsDoNotPing(t *testing.T) {
	srv := newMentionServer(t)
	defer srv.Close()
	ctx := context.Background()
	attach := func(message, attText string) *mattermost.Post {
		return &mattermost.Post{ID: "p1", ChannelID: "c1", UserID: "ubot", Message: message,
			Props: map[string]any{"attachments": []any{map[string]any{"text": attText}}}}
	}
	cases := []struct {
		name      string
		post      *mattermost.Post
		wantUsers []id.UserID
	}{
		{"attachment only", attach("deploy report", "@channel build failed, ask @alice"), nil},
		{"message mention kept, attachment mention dropped", attach("@bob.smith see below", "@channel build failed"),
			[]id.UserID{ghostMXID("ubob")}},
	}
	renderers := map[string]func(*MattermostClient, *mattermost.Post) *event.MessageEventContent{
		"new message": func(c *MattermostClient, p *mattermost.Post) *event.MessageEventContent {
			cm, err := c.convertPost(ctx, nil, "", p)
			if err != nil || cm == nil || len(cm.Parts) == 0 {
				t.Fatalf("convertPost: %v %+v", err, cm)
			}
			return cm.Parts[0].Content
		},
		"edit": func(c *MattermostClient, p *mattermost.Post) *event.MessageEventContent { return c.editContent(ctx, p) },
		"ack prompt": func(c *MattermostClient, p *mattermost.Post) *event.MessageEventContent {
			return c.ackPromptContent(ctx, p, "")
		},
	}
	for rname, render := range renderers {
		for _, tc := range cases {
			t.Run(rname+"/"+tc.name, func(t *testing.T) {
				c := newMentionClient(srv)
				content := render(c, tc.post)
				if !strings.Contains(content.FormattedBody, pill(ghostMXID("ualice"), "Alice Example")) &&
					strings.Contains(tc.post.Attachments()[0].Text, "@alice") {
					t.Fatalf("attachment mention not rendered as a pill: %q", content.FormattedBody)
				}
				if content.Mentions == nil {
					t.Fatal("no m.mentions: clients would fall back to body matching and ping")
				}
				if content.Mentions.Room {
					t.Fatal("@channel inside an attachment pings the room")
				}
				got := map[id.UserID]bool{}
				for _, u := range content.Mentions.UserIDs {
					got[u] = true
				}
				if got[ghostMXID("ualice")] {
					t.Fatal("@alice inside an attachment pings her")
				}
				for _, u := range tc.wantUsers {
					if !got[u] {
						t.Fatalf("message mention %s lost: %v", u, content.Mentions.UserIDs)
					}
				}
			})
		}
	}
}

// A post without attachments keeps every mention of its message.
func TestPlainPostMentionsUnchanged(t *testing.T) {
	srv := newMentionServer(t)
	defer srv.Close()
	c := newMentionClient(srv)
	content := c.editContent(context.Background(), &mattermost.Post{ID: "p2", Message: "@channel and @alice"})
	if content.Mentions == nil || !content.Mentions.Room || len(content.Mentions.UserIDs) != 1 || content.Mentions.UserIDs[0] != ghostMXID("ualice") {
		t.Fatalf("mentions %+v", content.Mentions)
	}
}
