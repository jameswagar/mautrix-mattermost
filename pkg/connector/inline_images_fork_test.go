package connector

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"maunium.net/go/mautrix/event"
)

// The server only lists an image in metadata.images once it has checked the
// URL resolves to an image. A Markdown image the server did not confirm must
// stay text: the bridge must not fetch every URL a post contains.
func TestConvertPostLeavesUnconfirmedInlineImageAlone(t *testing.T) {
	srv := gifServer(t)
	url := srv.URL + "/ok.gif" // served, so a missing confirmation check would mirror it
	post := gifPost("![unconfirmed alt]("+url+")", srv.URL+"/different.gif")

	result, err := newThreadTestClient().convertPost(context.Background(), testUploadIntent{}, "!room:example", post)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Parts) != 1 || result.Parts[0].Content.MsgType != event.MsgText {
		t.Fatalf("unconfirmed inline image was mirrored: %+v", result.Parts)
	}
	content := result.Parts[0].Content
	if !strings.Contains(content.Body, "unconfirmed alt") && !strings.Contains(content.FormattedBody, "unconfirmed alt") {
		t.Errorf("alt text lost: body %q, formatted %q", content.Body, content.FormattedBody)
	}
}

func TestFindInlineImagesStopsAtTheCap(t *testing.T) {
	var message strings.Builder
	urls := make([]string, 0, maxInlineImages+1)
	for i := 0; i <= maxInlineImages; i++ {
		u := fmt.Sprintf("https://example.com/%d.gif", i)
		urls = append(urls, u)
		fmt.Fprintf(&message, "![image %d](%s)", i, u)
	}
	got := findInlineImages(gifPost(message.String(), urls...))
	if len(got) != maxInlineImages {
		t.Errorf("findInlineImages returned %d images, want the cap of %d", len(got), maxInlineImages)
	}
}

func TestInlineImageAddressGuard(t *testing.T) {
	for _, host := range []string{
		"127.0.0.1:443", "10.0.0.1:443", "100.64.0.1:443", "100.127.255.254:443",
		"169.254.1.1:443", "224.0.0.1:443", "[::1]:443", "0.0.0.0:443",
	} {
		if err := publicAddressesOnly("", host, nil); err == nil {
			t.Errorf("publicAddressesOnly(%q) allowed a non-public address", host)
		}
	}
	if err := publicAddressesOnly("", "8.8.8.8:443", nil); err != nil {
		t.Errorf("publicAddressesOnly refused a public address: %v", err)
	}
}
