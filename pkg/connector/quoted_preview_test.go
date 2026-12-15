package connector

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/event"

	"github.com/bostrot/mautrix-mattermost/pkg/mattermost"
)

// A message that links another Mattermost post is sent with that post quoted
// (previews.go). Mattermost shows the quoted post with its own link card; the
// bridge carries that card over, so the quote in Matrix looks the same.

const quotedLink = "https://share.example.com/note/abc"

func quotedOG(url, title string) []*mattermost.PostEmbed {
	data, _ := json.Marshal(map[string]any{
		"type": "article", "url": url, "title": title, "description": "What it covers",
		"site_name": "Share", "images": []map[string]any{{"url": "https://img.example.com/p.png", "width": 1200, "height": 630}},
	})
	return []*mattermost.PostEmbed{{Type: "opengraph", URL: url, Data: data}}
}

// quotedServer serves one linked post whose text is quotedText and whose own
// embeds are embeds.
func quotedServer(t *testing.T, quotedText string, embeds []*mattermost.PostEmbed) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/v4/posts/" + testPostID:
			_ = json.NewEncoder(w).Encode(mattermost.Post{ID: testPostID, UserID: "u1", ChannelID: "c1", Message: quotedText,
				Metadata: &mattermost.PostMetadata{Embeds: embeds, Images: map[string]*mattermost.PostImage{"https://img.example.com/p.png": {Width: 1200, Height: 630}}}})
		case "/api/v4/users/u1":
			_ = json.NewEncoder(w).Encode(mattermost.User{ID: "u1", FirstName: "Erin", LastName: "Example"})
		case "/api/v4/channels/c1":
			_ = json.NewEncoder(w).Encode(mattermost.Channel{ID: "c1", Name: "town-square", DisplayName: "Town Square"})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

func quotedClient(srv *httptest.Server) *MattermostClient {
	c := &MattermostClient{nameFormat: mattermost.NameFormatNicknameFullName, Token: "tok", baseURL: srv.URL, UserID: "me"}
	c.fetchPreviewImageFn = func(string) ([]byte, string, error) { return checkPreviewImage(pngBytes, "") }
	return c
}

func TestQuotedPostLinkCardIsCarriedOver(t *testing.T) {
	srv := quotedServer(t, quotedLink, quotedOG(quotedLink, "Update call"))
	c := quotedClient(srv)
	up := &recordingUpload{}
	post := &mattermost.Post{ID: "p1", UserID: "me", ChannelID: "c2", Message: srv.URL + "/example/pl/" + testPostID}

	cm, err := c.convertPost(context.Background(), up, "!room:test", post)
	if err != nil {
		t.Fatal(err)
	}
	content := cm.Parts[0].Content
	if !strings.Contains(content.Body, quotedLink) {
		t.Fatalf("the quote lost the linked post's text: %q", content.Body)
	}
	if len(content.BeeperLinkPreviews) != 1 {
		t.Fatalf("got %d previews, want the quoted post's link card", len(content.BeeperLinkPreviews))
	}
	lp := content.BeeperLinkPreviews[0]
	if lp.MatchedURL != quotedLink || lp.Title != "Update call" || lp.Description != "What it covers" {
		t.Errorf("preview = %+v", lp)
	}
	if lp.ImageURL == "" || len(up.uploads) != 1 {
		t.Errorf("the card's image was not uploaded: url=%q uploads=%v", lp.ImageURL, up.uploads)
	}
}

// The post's own cards come first, and the total stays within the cap.
func TestQuotedPreviewsFollowTheMessagesOwnAndRespectTheCap(t *testing.T) {
	var embeds []*mattermost.PostEmbed
	text := ""
	for _, n := range []string{"a", "b", "c"} {
		u := "https://share.example.com/" + n
		embeds = append(embeds, quotedOG(u, "Quoted "+n)...)
		text += u + "\n"
	}
	srv := quotedServer(t, text, embeds)
	c := quotedClient(srv)
	own := "https://news.example.com/a?ref=1"
	post := &mattermost.Post{ID: "p1", UserID: "me", ChannelID: "c2", Message: own + " " + srv.URL + "/example/pl/" + testPostID,
		Metadata: &mattermost.PostMetadata{Embeds: []*mattermost.PostEmbed{{Type: "opengraph", URL: own, Data: []byte(ogData)}}}}

	cm, err := c.convertPost(context.Background(), &recordingUpload{}, "!room:test", post)
	if err != nil {
		t.Fatal(err)
	}
	lps := cm.Parts[0].Content.BeeperLinkPreviews
	if len(lps) != maxPreviews {
		t.Fatalf("got %d previews, want the cap of %d", len(lps), maxPreviews)
	}
	if lps[0].MatchedURL != own {
		t.Errorf("first preview = %q, want the message's own", lps[0].MatchedURL)
	}
}

func TestQuotedPreviewNotRepeatedWhenTheMessageHasIt(t *testing.T) {
	srv := quotedServer(t, quotedLink, quotedOG(quotedLink, "Update call"))
	c := quotedClient(srv)
	post := &mattermost.Post{ID: "p1", UserID: "me", ChannelID: "c2", Message: quotedLink + " " + srv.URL + "/example/pl/" + testPostID,
		Metadata: &mattermost.PostMetadata{Embeds: quotedOG(quotedLink, "Update call")}}

	cm, err := c.convertPost(context.Background(), &recordingUpload{}, "!room:test", post)
	if err != nil {
		t.Fatal(err)
	}
	if n := len(cm.Parts[0].Content.BeeperLinkPreviews); n != 1 {
		t.Fatalf("got %d previews for one link, want 1", n)
	}
}

// A preview is only sent for a link that is in the message body. When the
// quote is cut short the link is gone, and so is its card.
func TestQuotedPreviewDroppedWhenItsLinkIsNotInTheQuote(t *testing.T) {
	long := strings.Repeat("long text ", 2000) + quotedLink
	srv := quotedServer(t, long, quotedOG(quotedLink, "Update call"))
	c := quotedClient(srv)
	post := &mattermost.Post{ID: "p1", UserID: "me", ChannelID: "c2", Message: srv.URL + "/example/pl/" + testPostID}

	cm, err := c.convertPost(context.Background(), &recordingUpload{}, "!room:test", post)
	if err != nil {
		t.Fatal(err)
	}
	content := cm.Parts[0].Content
	if strings.Contains(content.Body, quotedLink) {
		t.Skip("the quote was not truncated, so there is nothing to test")
	}
	if len(content.BeeperLinkPreviews) != 0 {
		t.Fatalf("a card was sent for a link that is not in the message: %+v", content.BeeperLinkPreviews)
	}
}

// A caption on a file is built by embedPostCaption: the card is carried over
// there too.
func TestQuotedPreviewOnFileCaption(t *testing.T) {
	srv := quotedServer(t, quotedLink, quotedOG(quotedLink, "Update call"))
	c := quotedClient(srv)
	text := srv.URL + "/example/pl/" + testPostID
	post := &mattermost.Post{ID: "p1", UserID: "me", ChannelID: "c2", Message: text}
	file := &bridgev2.ConvertedMessagePart{Type: event.EventMessage, Content: &event.MessageEventContent{MsgType: event.MsgImage, Body: "a.png"}}

	c.embedPostCaption(context.Background(), &recordingUpload{}, "!room:test", post, []*bridgev2.ConvertedMessagePart{file}, text, text)

	lps := file.Content.BeeperLinkPreviews
	if len(lps) != 1 || lps[0].MatchedURL != quotedLink {
		t.Fatalf("caption previews = %+v, want the quoted post's card", lps)
	}
}
