package connector

import (
	"context"
	"html"
	"net/url"
	"regexp"
	"strings"
	"time"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/event"

	"github.com/bostrot/mautrix-mattermost/pkg/mattermost"
)

// Beeper Desktop ignores call notifications older than this. Never turn an
// old post still marked "calling" into a fresh alert after a reconnect.
const callAlertMaxAge = 30 * time.Second

var callPostID = regexp.MustCompile(`^[a-z0-9]{26}$`)

// addIncomingCallAction runs only on the live posted-event path. An edit or
// backfill must never produce a call action, even for an active call.
func (c *MattermostClient) addIncomingCallAction(ctx context.Context, cm *bridgev2.ConvertedMessage, post *mattermost.Post, liveChannelID, channelType string) {
	if channelType != "D" || post.ChannelID == "" || post.ChannelID != liveChannelID || !c.ownsDMs() ||
		post.Type != "custom_calls" || post.DeleteAt != 0 || post.UserID == "" || c.UserID == "" || post.UserID == c.UserID {
		return
	}
	status, _ := post.Props["call_status"].(string)
	age := time.Since(time.UnixMilli(post.CreateAt))
	if status != "calling" || post.CreateAt <= 0 || age > callAlertMaxAge || age < 0 || len(cm.Parts) != 1 {
		return
	}
	content := cm.Parts[0].Content
	if content == nil || content.MsgType != event.MsgText {
		return
	}
	if muted, _ := c.channelMuted(liveChannelID); muted {
		return
	}

	// The plugin sets call_status=calling even if ringing is disabled. Bound
	// this candidate-only request and leave the original chat post on failure.
	probeCtx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	enabled, err := mattermost.CallsRingingEnabled(probeCtx, c.serverURL(), c.Token)
	if err != nil {
		zerolog.Ctx(ctx).Debug().Err(err).Msg("Leaving Mattermost call as a chat post: ringing state unavailable")
		return
	}
	if !enabled || time.Since(time.UnixMilli(post.CreateAt)) > callAlertMaxAge {
		return
	}

	content.BeeperActionMessage = &event.BeeperActionMessage{
		Type:     event.BeeperActionMessageCall,
		CallType: event.BeeperActionMessageCallTypeVoice,
	}
	appendCallPermalink(content, c.serverURL(), post.ID)
	zerolog.Ctx(ctx).Debug().Msg("Adding Beeper incoming call action to Mattermost post")
}

// Add after rendering so the synthetic link isn't expanded into a quote or
// link card. Use the server origin, never a URL from call props.
func appendCallPermalink(content *event.MessageEventContent, serverURL, postID string) {
	if !callPostID.MatchString(postID) {
		return
	}
	u, err := url.Parse(serverURL)
	if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return
	}
	link := u.JoinPath("_redirect", "pl", postID).String()
	const label = "Open in Mattermost"
	if content.Format != event.FormatHTML || content.FormattedBody == "" {
		content.Format = event.FormatHTML
		content.FormattedBody = strings.ReplaceAll(html.EscapeString(content.Body), "\n", "<br>")
	}
	content.FormattedBody += `<br><a href="` + html.EscapeString(link) + `">` + label + `</a>`
	content.Body += "\n" + label + ": " + link
}
