package connector

// Upstream's tests that the fork lacked, kept under their upstream names so
// a merge of upstream/main finds them and they keep running.

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/bostrot/mautrix-mattermost/pkg/mattermost"
	"io"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/bridgeconfig"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestUnsetDisplayNamesIsNickname(t *testing.T) {
	got, err := parseDisplayNames("")
	if err != nil || got != mattermost.NameFormatNicknameFullName {
		t.Fatalf("parseDisplayNames(\"\") = %q, %v; want %q", got, err, mattermost.NameFormatNicknameFullName)
	}
}

func TestAttachmentFirstSuccessfulUploadUsesCanonicalID(t *testing.T) {
	for _, tc := range []struct {
		name, failFilename, root string
	}{
		{name: "thread root"},
		{name: "reply with failed first upload", failFilename: "failed-file", root: "root"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fakeThreadHTTP(t, func(req *http.Request) (int, string) {
				switch req.Method + " " + req.URL.Path {
				case "GET /api/v4/files/failed-file", "GET /api/v4/files/first-file", "GET /api/v4/files/second-file":
					return 200, "test file"
				default:
					t.Errorf("unexpected request %s %s", req.Method, req.URL.Path)
					return 404, ""
				}
			})
			files := []string{"first-file", "second-file"}
			if tc.failFilename != "" {
				files = append([]string{tc.failFilename}, files...)
			}
			post := &mattermost.Post{ID: "post", FileIDs: files, RootID: tc.root, Message: "attachment caption"}
			c := newThreadTestClient()
			result, err := c.convertPost(context.Background(), testUploadIntent{failFilename: tc.failFilename}, "!room:example", post)
			if err != nil {
				t.Fatal(err)
			}
			if len(result.Parts) != 2 {
				t.Fatalf("got %d parts, want 2", len(result.Parts))
			}
			if first := result.Parts[0]; first.ID != "" || first.Content.Body != "attachment caption" || first.Content.FileName != "first-file" {
				t.Errorf("first part = %q, body %q, filename %q", first.ID, first.Content.Body, first.Content.FileName)
			}
			if result.Parts[1].ID != "att_second-file" {
				t.Errorf("second part ID = %q, want att_second-file", result.Parts[1].ID)
			}
			if tc.root == "" {
				if result.ThreadRoot != nil {
					t.Errorf("root post has thread root %q", *result.ThreadRoot)
				}
			} else if result.ThreadRoot == nil || string(*result.ThreadRoot) != tc.root {
				t.Errorf("thread root = %v, want %q", result.ThreadRoot, tc.root)
			}
		})
	}
}

func TestMatrixReadSkipsTeamSpace(t *testing.T) {
	requests := 0
	transport := http.DefaultTransport
	t.Cleanup(func() { http.DefaultTransport = transport })
	http.DefaultTransport = readReceiptTransport(func(r *http.Request) (*http.Response, error) {
		requests++
		return nil, fmt.Errorf("unexpected request: %s %s", r.Method, r.URL)
	})

	for _, hooks := range []bool{true, false} {
		c, views, threads := readClient()
		c.ServerURL = "https://example.com"
		if !hooks {
			c.viewChannelFn = nil
			c.markThreadReadFn = nil
		}
		for _, thread := range []event.ThreadID{"", "$root"} {
			if err := c.HandleMatrixReadReceipt(context.Background(), receipt("team:t1", readNow, thread, false)); err != nil {
				t.Error(err)
			}
		}
		if len(*views) != 0 || len(*threads) != 0 {
			t.Errorf("team receipts reached provider hooks: views=%v threads=%v", *views, *threads)
		}
	}
	if requests != 0 {
		t.Errorf("team receipts made %d HTTP requests, want zero", requests)
	}
}

func TestQueueTeamResyncPortalKey(t *testing.T) {
	for _, tc := range []struct {
		name     string
		split    bool
		receiver networkid.UserLoginID
	}{
		{name: "default"},
		{name: "split", split: true, receiver: "login"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := teamClient("http://unused")
			c.UserLogin.Bridge = &bridgev2.Bridge{Config: &bridgeconfig.BridgeConfig{SplitPortals: tc.split}}
			var keys []networkid.PortalKey
			// Fork: team spaces are opt-in, and events go through queueEvent.
			c.teamSpacesFn = func() bool { return true }
			c.queueRemoteEventFn = func(ev bridgev2.RemoteEvent) bridgev2.EventHandlingResult {
				keys = append(keys, ev.GetPortalKey())
				return bridgev2.EventHandlingResultSuccess
			}
			c.queueTeamResync(&mattermost.Team{ID: "t1"})
			want := networkid.PortalKey{ID: "team:t1", Receiver: tc.receiver}
			if len(keys) != 1 || keys[0] != want {
				t.Fatalf("queued keys = %+v, want [%+v]", keys, want)
			}
		})
	}
}

func TestHandleMatrixMessageThreadRoot(t *testing.T) {
	for _, tc := range []struct {
		name          string
		thread, reply *database.Message
		lookupBody    string
		lookupStatus  int
		wantRoot      networkid.MessageID
		attachment    bool
	}{
		{name: "nested reply", reply: &database.Message{ID: "prior-reply"}, lookupBody: `{"root_id":"root"}`, lookupStatus: 200, wantRoot: "root"},
		{name: "root post", reply: &database.Message{ID: "root"}, lookupBody: `{"id":"root"}`, lookupStatus: 200, wantRoot: "root"},
		{name: "stored reply root", reply: &database.Message{ID: "prior-reply", ThreadRoot: "root"}, wantRoot: "root"},
		{name: "explicit thread", thread: &database.Message{ID: "root"}, reply: &database.Message{ID: "prior-reply"}, wantRoot: "root"},
		{name: "stored explicit root", thread: &database.Message{ID: "prior-reply", ThreadRoot: "root"}, wantRoot: "root"},
		{name: "failed lookup", reply: &database.Message{ID: "root"}, lookupStatus: 404, wantRoot: "root"},
		{name: "nonreply"},
		{name: "attachment", reply: &database.Message{ID: "prior-reply"}, lookupBody: `{"root_id":"root"}`, lookupStatus: 200, wantRoot: "root", attachment: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var gets, posts, uploads int
			fakeThreadHTTP(t, func(req *http.Request) (int, string) {
				switch req.Method + " " + req.URL.Path {
				case "POST /api/v4/posts":
					posts++
					var post struct {
						RootID  networkid.MessageID `json:"root_id"`
						FileIDs []string            `json:"file_ids"`
					}
					if err := json.NewDecoder(req.Body).Decode(&post); err != nil {
						t.Errorf("decode sent post: %v", err)
						return 400, ""
					}
					if post.RootID != tc.wantRoot {
						t.Errorf("sent root_id = %q, want %q", post.RootID, tc.wantRoot)
					}
					if tc.attachment && (len(post.FileIDs) != 1 || post.FileIDs[0] != "uploaded-file") {
						t.Errorf("sent file IDs = %v, want uploaded-file", post.FileIDs)
					}
					return 201, `{"id":"new-post"}`
				case "POST /api/v4/files":
					uploads++
					return 201, `{"file_infos":[{"id":"uploaded-file"}]}`
				default:
					if req.Method == http.MethodGet && tc.reply != nil && req.URL.Path == "/api/v4/posts/"+string(tc.reply.ID) {
						gets++
						if tc.lookupStatus != 0 {
							return tc.lookupStatus, tc.lookupBody
						}
					}
					t.Errorf("unexpected request %s %s", req.Method, req.URL.Path)
					return 404, ""
				}
			})
			c := newThreadTestClient()
			content := &event.MessageEventContent{MsgType: event.MsgText, Body: "hello"}
			if tc.attachment {
				content.MsgType = event.MsgFile
				content.URL = "mxc://example/file"
				c.UserLogin = &bridgev2.UserLogin{Bridge: &bridgev2.Bridge{Bot: threadDownloadBot{}}}
			}
			resp, err := c.HandleMatrixMessage(context.Background(), &bridgev2.MatrixMessage{
				MatrixEventBase: bridgev2.MatrixEventBase[*event.MessageEventContent]{Content: content, Portal: makePortal("channel")},
				ThreadRoot:      tc.thread,
				ReplyTo:         tc.reply,
			})
			if err != nil {
				t.Fatal(err)
			}
			if resp.DB.ID != "new-post" || resp.DB.ThreadRoot != tc.wantRoot {
				t.Errorf("response ID = %q, ThreadRoot = %q, want new-post and %q", resp.DB.ID, resp.DB.ThreadRoot, tc.wantRoot)
			}
			wantGets, wantUploads := 0, 0
			if tc.lookupStatus != 0 {
				wantGets = 1
			}
			if tc.attachment {
				wantUploads = 1
			}
			if gets != wantGets || uploads != wantUploads || posts != 1 {
				t.Errorf("lookups/uploads/posts = %d/%d/%d, want %d/%d/1", gets, uploads, posts, wantGets, wantUploads)
			}
		})
	}
}

func TestChannelBackfillKeepsRepliesInThreads(t *testing.T) {
	fakeThreadHTTP(t, func(req *http.Request) (int, string) {
		if req.Method != http.MethodGet || req.URL.Path != "/api/v4/channels/channel/posts" {
			t.Errorf("unexpected request %s %s", req.Method, req.URL.Path)
			return 404, ""
		}
		return 200, `{
			"order": ["orphan-reply", "reply", "root"],
			"posts": {
				"root": {"id":"root","message":"root text"},
				"reply": {"id":"reply","root_id":"root","message":"reply text"},
				"orphan-reply": {"id":"orphan-reply","root_id":"older-root","message":"reply on another page"}
			}
		}`
	})
	c := newThreadTestClient()
	resp, err := c.FetchMessages(context.Background(), bridgev2.FetchMessagesParams{Portal: makePortal("channel"), Count: 10})
	if err != nil {
		t.Fatal(err)
	}
	if len(resp.Messages) != 3 {
		t.Fatalf("got %d posts, want 3", len(resp.Messages))
	}
	for i, want := range []struct{ id, root networkid.MessageID }{
		{"root", ""}, {"reply", "root"}, {"orphan-reply", "older-root"},
	} {
		got := resp.Messages[i]
		var root networkid.MessageID
		if got.ThreadRoot != nil {
			root = *got.ThreadRoot
		}
		if got.ID != want.id || root != want.root || got.ReplyTo != nil || got.ShouldBackfillThread {
			t.Errorf("post %d: ID %q, root %q, ReplyTo %v, ShouldBackfillThread %v", i, got.ID, root, got.ReplyTo, got.ShouldBackfillThread)
		}
	}
}

func TestGetName_SpaceAvatar(t *testing.T) {
	if icon := (&MattermostConnector{}).GetName().NetworkIcon; icon != "" {
		t.Errorf("no config: NetworkIcon = %q, want empty", icon)
	}
	m := &MattermostConnector{Config: &Config{SpaceAvatar: "mxc://example.org/abc"}}
	if icon := m.GetName().NetworkIcon; icon != "mxc://example.org/abc" {
		t.Errorf("NetworkIcon = %q", icon)
	}
}

func fakeThreadHTTP(t *testing.T, handler func(*http.Request) (int, string)) {
	t.Helper()
	previous := http.DefaultTransport
	http.DefaultTransport = threadTestTransport(func(req *http.Request) (*http.Response, error) {
		if req.Body != nil {
			defer req.Body.Close()
		}
		if req.URL.Host != "mattermost.example" {
			t.Errorf("unexpected HTTP host %q", req.URL.Host)
			return nil, http.ErrNotSupported
		}
		status, body := handler(req)
		return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(body)), Header: make(http.Header)}, nil
	})
	t.Cleanup(func() { http.DefaultTransport = previous })
}

func newThreadTestClient() *MattermostClient {
	const server = "https://mattermost.example"
	return &MattermostClient{baseURL: server, Token: "test-token", client: mattermost.NewClient(server, "test-token")}
}

type readReceiptTransport func(*http.Request) (*http.Response, error)

func (transport readReceiptTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	return transport(req)
}

var readNow = time.Date(2026, 11, 17, 12, 0, 0, 0, time.UTC)

type threadDownloadBot struct{ bridgev2.MatrixAPI }

func (threadDownloadBot) DownloadMedia(context.Context, id.ContentURIString, *event.EncryptedFileInfo) ([]byte, error) {
	return []byte("file content"), nil
}

type threadTestTransport func(*http.Request) (*http.Response, error)

func (fn threadTestTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	return fn(req)
}
