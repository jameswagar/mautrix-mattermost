package connector

import (
	"context"
	"strings"

	"maunium.net/go/mautrix/bridgev2/networkid"

	"github.com/bostrot/mautrix-mattermost/pkg/mattermost"
)

// Flattening replies in muted channels.
//
// A Mattermost channel muted with "Mute channel" is muted in Matrix too
// (mutes.go), but Matrix clients such as Beeper still notify for a reply
// inside a thread, even in a muted room. A bot that reports into one long
// thread then pings the user for every line.
//
// With network.flatten_muted_threads on, a reply to a thread that does not
// concern the user, in a channel they have muted, is bridged as a plain
// message. The post is unchanged in Mattermost, and a message sent from Matrix
// as a reply to it still lands in the right Mattermost thread (the reply root
// is resolved from the post, see quotes.go).
//
// Everything that should reach the user keeps its thread:
//   - a post that mentions them (@username, @channel, @here, @all);
//   - a thread they started or have written in;
//   - their own posts;
//   - channels that are not muted.
//
// The rule is derived from state that already exists (the mute, the stored
// messages), so there is no list of channels to keep up to date.

// flattenMutedThreads reports network.flatten_muted_threads (off without a
// bridge config).
func (c *MattermostClient) flattenMutedThreads() bool {
	if c.flattenMutedThreadsFn != nil {
		return c.flattenMutedThreadsFn()
	}
	if cfg := bridgeConfig(c.bridge()); cfg != nil {
		return cfg.FlattenMutedThreads
	}
	return false
}

// flattenThreadRoot returns the thread root a live post carries in Matrix:
// root itself, or nil when the post is bridged as a plain message.
func (c *MattermostClient) flattenThreadRoot(post *mattermost.Post, root *networkid.MessageID) *networkid.MessageID {
	if root == nil || post == nil || post.RootID == "" || !c.flattenMutedThreads() {
		return root
	}
	if muted, _ := c.channelMuted(post.ChannelID); !muted {
		return root
	}
	if c.UserID != "" && post.UserID == c.UserID {
		return root
	}
	if c.mentionsUser(post.Message) || c.inThread(post.ChannelID, post.RootID) {
		return root
	}
	return nil
}

// mentionsUser reports whether text mentions the user or the whole channel:
// the posts a muted channel still notifies for in Mattermost.
func (c *MattermostClient) mentionsUser(text string) bool {
	me := strings.ToLower(c.Username)
	for _, sp := range findMentionSpans(text) {
		for _, n := range candidateNames(sp.name) {
			if roomMentionWords[n] || (me != "" && n == me) {
				return true
			}
		}
	}
	return false
}

const inThreadQuery = `SELECT 1 FROM message
WHERE bridge_id = $1 AND room_id = $2 AND room_receiver = $3 AND sender_id = $4
  AND (id = $5 OR thread_root_id = $5) LIMIT 1`

// inThread reports whether the user wrote the thread's root or any reply in
// it that the bridge has stored. A thread whose messages were never bridged
// reads as "not in it", which flattens: the safe side for a muted channel.
func (c *MattermostClient) inThread(channelID, root string) bool {
	if c.inThreadFn != nil {
		return c.inThreadFn(channelID, root)
	}
	if c.UserID == "" || c.UserLogin == nil || c.UserLogin.Bridge == nil || c.UserLogin.Bridge.DB == nil {
		return false
	}
	rows, err := c.UserLogin.Bridge.DB.Query(context.Background(), inThreadQuery,
		c.UserLogin.Bridge.ID, channelID, c.UserLogin.ID, c.UserID, root)
	if err != nil {
		lg := c.lifecycleLogger()
		lg.Warn().Err(err).Str("channel_id", channelID).Msg("Could not check whether the user is in a thread")
		// Unknown: keep the thread, so a notification is never lost to an error.
		return true
	}
	defer rows.Close()
	return rows.Next()
}
