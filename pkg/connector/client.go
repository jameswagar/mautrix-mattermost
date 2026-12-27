package connector

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rs/zerolog"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/simplevent"
	"maunium.net/go/mautrix/bridgev2/status"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/format"
	"maunium.net/go/mautrix/id"

	"github.com/bostrot/mautrix-mattermost/pkg/mattermost"
)

// MattermostClient implements bridgev2.NetworkAPI for a single Mattermost user login.
type MattermostClient struct {
	UserLogin *bridgev2.UserLogin
	Username  string
	Token     string
	ServerURL string
	UserID    string // Mattermost user ID of the logged-in user

	// baseURL may be overridden in tests to point at a mock server.
	baseURL string

	// burn is the server's burn-on-read settings (burn.go); nil until read.
	burn atomic.Pointer[mattermost.BurnOnReadSettings]
	// scheduleDisappearFn overrides scheduleDisappear in tests.
	scheduleDisappearFn func(ctx context.Context, channelID, postID string, at time.Time) error
	// addDisappearFn overrides adding to the bridge's disappearing-message loop in tests.
	addDisappearFn func(ctx context.Context, roomID id.RoomID, eventID id.EventID, at time.Time) error

	// redactReactionFn overrides how a reaction that acted as a gesture is
	// redacted, in tests.
	redactReactionFn func(ctx context.Context, roomID id.RoomID, eventID id.EventID) error
	// redactCommandFn overrides how a command's invocation is redacted after
	// Mattermost ran it, in tests.
	redactCommandFn func(ctx context.Context, roomID id.RoomID, eventID id.EventID) error

	// Removal-time reconciliation (burn.go). The hooks replace the bridge
	// database in tests.
	burnMu         sync.Mutex
	burnPending    map[string]time.Time // post ID -> when its bridged copy must disappear
	burnLookupFn   func(ctx context.Context, postID string) (id.RoomID, id.EventID, bool, error)
	hasDisappearFn func(ctx context.Context, eventID id.EventID) (bool, error)

	client   *mattermost.Client
	mu       sync.RWMutex
	channels map[string]*mattermost.Channel // keyed by channel ID
	users    map[string]*mattermost.User    // keyed by user ID
	// mentions caches username lookups for @mentions (see mentions.go).
	mentions mentionCache
	// ghostMXIDFn and parseGhostFn override the ghost <-> Matrix ID mapping in
	// tests. When nil, the bridge's Matrix connector is used.
	ghostMXIDFn  func(mmUserID string) id.UserID
	parseGhostFn func(mxid id.UserID) string
	// ghostNameFn overrides reading a ghost's Matrix name in tests.
	ghostNameFn func(mmUserID string) string
	// usersByIDsFn and refreshGhostFn override profile fetches and ghost
	// updates in tests.
	usersByIDsFn   func(ids []string) ([]*mattermost.User, error)
	refreshGhostFn func(u *mattermost.User)
	// nameFormat is the Mattermost name format in use (see displaynames.go).
	// Guarded by mu.
	nameFormat string
	// displayNamesFn overrides network.display_names in tests.
	// dmStatus remembers the DM titles last queued (see dmstatus.go).
	dmStatus dmStatusState
	// dmStatusFn and nowFn override network.dm_status and the clock in tests.
	dmStatusFn     func() string
	nowFn          func() time.Time
	displayNamesFn func() string
	// channelMembersFn overrides the channel member fetch in tests.
	channelMembersFn func(channelID string) ([]*mattermost.ChannelMember, error)
	// presenceWake wakes the presence poller early (see presence.go). Guarded by mu
	// because Connect installs it and the websocket loop may already be running.
	presenceWake chan struct{}
	// presenceSeen is the status last published per Mattermost user id, so a poll
	// only publishes changes. Guarded by mu.
	presenceSeen map[string]string
	// done is closed when the current connection is stopped (Disconnect or a
	// fatal error); cancel stops it, and is nil while no connection loop runs.
	// loopGen tells a loop that has exited whether it is still the current
	// one. All three are guarded by mu.
	done     <-chan struct{}
	cancel   context.CancelFunc
	loopGen  uint64
	loopDone chan struct{} // closed when the matching connectLoop has fully exited

	// probeChannelFn overrides the channel lifecycle probe in tests. When nil,
	// mattermost.ProbeChannel is used.
	probeChannelFn func(serverURL, token, channelID string) mattermost.ChannelProbe
	// listChannelStatesFn and reconnectFn override the lifecycle poller's
	// server listing and websocket reconnect in tests.
	listChannelStatesFn func() (map[string]*mattermost.Channel, bool)
	reconnectFn         func()
	// sendStateFn overrides bridge state reporting in tests.
	sendStateFn func(status.BridgeState)
	// queueRemoteEventFn overrides event delivery in tests. When nil, events go
	// to UserLogin.QueueRemoteEvent. The returned result is the framework's
	// answer (Queued, Ignored or Failed) and is used to decide whether a
	// deferred check will ever run.
	queueRemoteEventFn func(bridgev2.RemoteEvent) bridgev2.EventHandlingResult
	queueTeamFn        func(bridgev2.RemoteEvent)
	queueChannelFn     func(bridgev2.RemoteEvent)
	queuePostedFn      func(bridgev2.RemoteEvent)
	queueLifecycleFn   func(bridgev2.RemoteEvent)
	// detachChildrenFn overrides clearing the parent link of a space's
	// children in tests.
	detachChildrenFn func(context.Context, networkid.PortalKey) error
	// spaceHasOtherLoginsFn overrides checking whether another login shares
	// a team space in tests.
	spaceHasOtherLoginsFn func(context.Context, networkid.PortalKey) (bool, error)

	// lifecycleMu guards channelGen/deletedChannels/pendingChecks and makes the
	// generation check + deletion commit atomic with respect to restores.
	// It is separate from mu so holding it across queueEvent cannot deadlock
	// with the channel cache lock.
	lifecycleMu sync.Mutex
	// channelGen orders lifecycle events per channel: a newer create/update/
	// delete/restore invalidates checks and probes started for older events.
	channelGen map[string]uint64
	// pendingChecks records the generation of each queued or running deletion
	// check so repeated hints do not supersede it.
	pendingChecks map[string]uint64
	// deletedChannels records committed deletions. A true value means the
	// framework finished deleting the portal.
	deletedChannels map[string]bool

	// previews caches resolved Mattermost permalink cards. A message must never
	// fail because a preview could not be built, so failures are cached too.
	previewMu sync.Mutex
	previews  map[string]cachedPreview

	// getTeamFn and teamSpacesFn override the team fetch and
	// network.team_spaces in tests (teams.go).
	getTeamFn    func(teamID string) (*mattermost.Team, error)
	teamSpacesFn func() bool
	// spaceChildrenFn overrides the "rooms still in this space" check.
	spaceChildrenFn func(teamID string) bool
	// uploadTeamIconFn, setSpaceStateFn, saveLoginFn and hasPortalFn override
	// the team login upkeep's side effects in tests (teamlogin_sync.go).
	uploadTeamIconFn func(team *mattermost.Team) (id.ContentURIString, error)
	setSpaceStateFn  func(evtType event.Type, content any)
	saveLoginFn      func()
	hasPortalFn      func(channelID string) bool

	// viewedAt is how far each channel is known read (see readsync.go).
	// Guarded by mu.
	viewedAt map[string]time.Time
	// receiptTarget is the message each room was last marked read at in
	// Matrix (readsync.go). Guarded by mu.
	receiptTarget map[string]networkid.MessageID
	// teamLabels maps the account's team IDs to their names, for channel
	// names (teamnames.go). Guarded by mu.
	teamLabels map[string]string
	// commands caches each team's slash command triggers (commands.go).
	// Guarded by mu.
	commands map[string]*commandCache
	// Test hooks for slash commands.
	listCommandsFn   func(teamID string) ([]mattermost.Command, error)
	executeCommandFn func(channelID, teamID, rootID, command string) (*mattermost.CommandResponse, error)
	// muted is Mattermost's mute state per channel (mutes.go). Guarded by mu.
	muted map[string]bool
	// Test hooks for mutes.
	membershipsFn func(teamID string) ([]*mattermost.ChannelMember, error)
	// Thread read sync (threadread.go).
	lastViewed         map[string]int64
	threadReadAt       map[string]time.Time
	collapsedOn        bool
	collapsedKnown     bool
	collapsedThreadsFn func() bool
	threadRootsFn      func(channelID string, since time.Time) map[string]time.Time
	userThreadsFn      func(teamID string) ([]*mattermost.UserThread, error)
	unreadThreadsFn    func(teamID string) ([]string, error)
	lastMainMessageFn  func(channelID string, t time.Time) networkid.MessageID
	muteRoomFn         func(channelID string, until time.Time) bool

	// flattenMutedThreadsFn and inThreadFn override the network option and the
	// "the user is in this thread" lookup (see flatten.go).
	flattenMutedThreadsFn func() bool
	inThreadFn            func(channelID, root string) bool
	// Test hooks for account logins (teamtoggle.go).
	accountLoginsFn func() bool
	listTeamsFn     func() ([]*mattermost.Team, error)
	resyncFn        func()
	afterDelayFn    func(time.Duration, func())
	muteChannelsFn  func() bool
	// Channel Reply plugin state (quotes.go).
	quotedRepliesFn    func() bool
	quotePluginActive  bool
	quotePluginChecked time.Time
	// accountSpaceNameFn overrides network.account_space_name.
	accountSpaceNameFn func() string
	// setSpaceStateFails makes setSpaceStateFn report failure.
	setSpaceStateFails bool
	// fetchPreviewImageFn overrides downloading link preview images.
	fetchPreviewImageFn func(src string) ([]byte, string, error)
	// clearSpaceParentsFn overrides unlinking rooms from a team space.
	clearSpaceParentsFn func(teamID string)
	// viewChannelFn, markThreadReadFn and threadRootFn override the read
	// sync requests and thread lookup in tests.
	viewChannelFn    func(channelID string) error
	markThreadReadFn func(teamID, rootID string, ms int64) error
	threadRootFn     func(threadMXID string) string
	// restoreFetchTimeout overrides defaultRestoreFetchTimeout in tests.
	restoreFetchTimeout time.Duration
}

var _ bridgev2.NetworkAPI = (*MattermostClient)(nil)
var _ bridgev2.BackfillingNetworkAPI = (*MattermostClient)(nil)
var _ bridgev2.RedactionHandlingNetworkAPI = (*MattermostClient)(nil)
var _ bridgev2.ReactionHandlingNetworkAPI = (*MattermostClient)(nil)
var _ bridgev2.TypingHandlingNetworkAPI = (*MattermostClient)(nil)
var _ bridgev2.EditHandlingNetworkAPI = (*MattermostClient)(nil)

// mmTypingEvent is a minimal bridgev2.RemoteTyping implementation.
type mmTypingEvent struct {
	channelID networkid.PortalID
	receiver  networkid.UserLoginID
	senderID  string
}

func (e *mmTypingEvent) GetPortalKey() networkid.PortalKey {
	return networkid.PortalKey{ID: e.channelID, Receiver: e.receiver}
}
func (e *mmTypingEvent) AddLogContext(c zerolog.Context) zerolog.Context { return c }
func (e *mmTypingEvent) GetSender() bridgev2.EventSender {
	return bridgev2.EventSender{Sender: networkid.UserID(e.senderID)}
}
func (e *mmTypingEvent) GetType() bridgev2.RemoteEventType { return bridgev2.RemoteEventTyping }
func (e *mmTypingEvent) ShouldCreatePortal() bool          { return false }
func (e *mmTypingEvent) GetTimeout() time.Duration         { return 10 * time.Second }

// mmChatDeleteEvent fires when a Mattermost channel is deleted.
type mmChatDeleteEvent struct {
	portalKey networkid.PortalKey
}

func (e *mmChatDeleteEvent) GetType() bridgev2.RemoteEventType {
	return bridgev2.RemoteEventChatDelete
}
func (e *mmChatDeleteEvent) GetPortalKey() networkid.PortalKey               { return e.portalKey }
func (e *mmChatDeleteEvent) AddLogContext(c zerolog.Context) zerolog.Context { return c }
func (e *mmChatDeleteEvent) GetSender() bridgev2.EventSender                 { return bridgev2.EventSender{} }
func (e *mmChatDeleteEvent) DeleteOnlyForMe() bool                           { return false }

// serverURL returns the effective REST base URL (may be overridden in tests).
func (c *MattermostClient) serverURL() string {
	if c.baseURL != "" {
		return c.baseURL
	}
	return c.ServerURL
}

// queueChannelResync queues a ChatResync event for a single Mattermost channel.
func (c *MattermostClient) queueChannelResync(ch *mattermost.Channel) {
	// Only this login's channels get rooms here (teamlogin.go). Every path
	// that creates a channel room goes through this.
	if !c.ownsChannel(ch) {
		return
	}
	c.queueChannelEvent(c.channelResyncEvent(ch))
}

func (c *MattermostClient) queueChannelEvent(ev bridgev2.RemoteEvent) {
	if c.queueChannelFn != nil {
		c.queueChannelFn(ev)
		return
	}
	c.queueEvent(ev)
}

// channelResyncEvent builds the ChatResync that creates or refreshes a
// channel's room.
func (c *MattermostClient) channelResyncEvent(ch *mattermost.Channel) *simplevent.ChatResync {
	roomType := database.RoomTypeDefault
	switch {
	case ch.IsDM():
		roomType = database.RoomTypeDM
	case ch.IsGroupDM():
		roomType = database.RoomTypeGroupDM
	}

	var name *string
	if n := c.channelTitle(ch); n != "" {
		name = &n
	}

	return &simplevent.ChatResync{
		EventMeta: simplevent.EventMeta{
			Type:         bridgev2.RemoteEventChatResync,
			CreatePortal: true,
			PortalKey:    networkid.PortalKey{ID: networkid.PortalID(ch.ID), Receiver: c.UserLogin.ID},
			LogContext:   func(z zerolog.Context) zerolog.Context { return z },
		},
		// Members are fetched when the portal handles the event, not here, so
		// the websocket loop never waits on the members request.
		GetChatInfoFunc: func(ctx context.Context, _ *bridgev2.Portal) (*bridgev2.ChatInfo, error) {
			members := c.chatMembers(ctx, ch) // caches the DM partner's profile
			// Archived channels are read-only through overrides
			// (channel_power.go), so the room's own levels are never touched.
			members.PowerLevels = channelPowerLevels(ch)
			info := &bridgev2.ChatInfo{
				Name:        name,
				Type:        &roomType,
				Members:     members,
				CanBackfill: true,
				ParentID:    c.roomParent(ch), // the team's space, if on (teams.go)
				UserLocal:   c.userLocalInfo(ch.ID),
			}
			// A DM is titled after the other person, with their status.
			if title, topic := c.dmRoomInfo(ch); title != nil {
				info.Name, info.Topic = title, topic
				info.ExcludeChangesFromTimeline = true
				c.noteDMRoomInfo(ch.ID, title, topic)
			}
			return info, nil
		},
		CheckNeedsBackfillFunc: func(_ context.Context, _ *database.Message) (bool, error) { return true, nil },
	}
}

// Connect starts the login's connection loop, once: a second Connect while one
// is running does nothing, so a login never holds two websockets. Everything
// the connection runs (the loop, the lifecycle poll, presence and burn-on-read
// workers) stops when its context ends, as upstream.
func (c *MattermostClient) Connect(ctx context.Context) {
	// Interactive logins pass a request context. Use the bridge lifetime so
	// returning the login response does not stop the connection or poller.
	if c.UserLogin != nil {
		if bridge := c.UserLogin.Bridge; bridge != nil && bridge.BackgroundCtx != nil {
			ctx = c.UserLogin.Log.WithContext(bridge.BackgroundCtx)
		}
	}
	c.mu.Lock()
	// A Disconnect that timed out leaves cancel set until the old loop exits;
	// until then a second loop is not started on this client.
	if c.cancel != nil {
		c.mu.Unlock()
		return
	}
	ctx, cancel := context.WithCancel(ctx)
	c.cancel = cancel
	c.done = ctx.Done()
	c.loopGen++
	gen := c.loopGen
	loopDone := make(chan struct{})
	c.loopDone = loopDone
	c.mu.Unlock()
	if c.UserID == "" {
		id, _, err := mattermost.GetSelfContext(ctx, c.serverURL(), c.Token)
		if err == nil {
			c.UserID = id
		}
	}
	// Before anything is synced, so names come out in the right format.
	c.resolveNameFormat(c.lifecycleLogger())
	c.startPresencePoller(ctx.Done())
	go c.connectLoop(ctx, cancel, gen, loopDone)
}

// connectionDone is closed when the current connection is stopped.
func (c *MattermostClient) connectionDone() <-chan struct{} {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.done
}

func (c *MattermostClient) connectLoop(ctx context.Context, cancel context.CancelFunc, gen uint64, loopDone chan struct{}) {
	var workers sync.WaitGroup
	defer func() {
		cancel()
		workers.Wait()
		c.mu.Lock()
		if c.loopGen == gen {
			c.cancel = nil
		}
		c.mu.Unlock()
		close(loopDone)
	}()
	workers.Go(func() { c.runBurnReconcileLoop(ctx.Done(), burnReconcileEvery) })
	workers.Go(func() { c.startLifecyclePoll(ctx) })
	hints := make(chan channelLifecycleHint, 100)
	workers.Go(func() { c.runChannelLifecycle(ctx, hints) })
	submit := func(hint channelLifecycleHint) {
		select {
		case hints <- hint:
		default:
			lg := c.lifecycleLogger()
			lg.Warn().Str("channel_id", hint.channelID).Msg("Channel lifecycle queue full")
		}
	}
	backoff := 5 * time.Second
	failures := 0
	for ctx.Err() == nil {
		cl := mattermost.NewClient(c.serverURL(), c.Token)
		wsLog := c.lifecycleLogger()
		cl.Logf = func(format string, args ...any) { wsLog.Debug().Msgf(format, args...) }
		if err := cl.ConnectContext(ctx); err != nil {
			if ctx.Err() != nil {
				return
			}
			failures++
			c.sendState(connectFailedState(failures, err))
		} else {
			failures = 0
			c.mu.Lock()
			c.client = cl
			c.mu.Unlock()
			stopClose := context.AfterFunc(ctx, cl.Close)
			spawn := func(task func()) { workers.Go(task) }
			c.processEventsLoop(ctx, cl.Events, spawn, submit) // blocks until WS closes
			stopClose()
			if ctx.Err() != nil {
				return
			}
			backoff = 5 * time.Second
			// A close the connector asked for (reconnectWebsocket) reconnects
			// at once and reports nothing: the new connection announces
			// "connected" within seconds.
			if cl.ReconnectRequested() {
				continue
			}
			c.sendState(websocketDisconnectedState())
		}
		// Mattermost closes the WebSocket without an auth error event when the
		// token is expired or revoked, so check the token over REST before retrying.
		if _, _, err := mattermost.GetSelfContext(ctx, c.serverURL(), c.Token); errors.Is(err, mattermost.ErrUnauthorized) {
			c.sendState(status.BridgeState{
				StateEvent: status.StateBadCredentials,
				Error:      "mm-token-invalid",
				Message:    "Mattermost session expired or was revoked, please log in again",
			})
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
			if backoff < 5*time.Minute {
				backoff *= 2
			}
		}
	}
}

func (c *MattermostClient) processEvents() {
	c.processEventsLoop(context.Background(), c.client.Events, nil, nil)
}

func (c *MattermostClient) processEventsLoop(ctx context.Context, events <-chan any, spawn func(func()), submitLifecycle func(channelLifecycleHint)) {
	done := ctx.Done()
	for raw := range events {
		if ctx.Err() != nil {
			continue // drain the socket reader on shutdown
		}
		// Debug visibility: without this the connector is silent between the
		// websocket and the portal queue, which hides dropped lifecycle events.
		lg := c.lifecycleLogger()
		lg.Debug().Str("mm_event", fmt.Sprintf("%T", raw)).Msg("Mattermost event received")
		switch evt := raw.(type) {
		case *mattermost.HelloEvent:
			// When connected, load all channels and queue resyncs.
			c.sendState(status.BridgeState{
				StateEvent: status.StateConnected,
			})
			runSync := func() {
				c.refreshBurnSettings() // before the sync so room capabilities carry the timer
				c.syncChannelsContext(ctx)
				c.reconcileAcknowledgements()
				c.runBurnSettingsLoop(done, burnSettingsRefresh) // blocks until disconnect, so it goes last
			}
			if spawn != nil {
				spawn(runSync)
			} else {
				go runSync()
			}

		case *mattermost.PostedEvent:
			if evt.Post == nil || !c.ownsPost(evt) {
				continue
			}
			// Restores arrive as a system post; treat it as proof the channel is
			// alive again so a pending (or already applied) deletion is undone.
			if evt.Post.Type == "system_channel_restored" {
				// Backstop for a missed channel_restored event: the room must be
				// writable before the notice below is relayed. Queued first, so
				// the portal lane applies it before the notice.
				if restored := c.restoreChannelFromNotice(ctx, evt.Post.Type, evt.ChannelID); restored != nil {
					c.queueChannelResync(restored)
				}
				c.queueLifecycleCheck(evt.ChannelID, false)
			}
			// Pre-seed the channel cache from the inline WS metadata so that
			// GetChatInfo never races against a concurrent REST fetch.
			if evt.ChannelType != "" && evt.ChannelName != "" {
				c.mu.Lock()
				if c.channels == nil {
					c.channels = make(map[string]*mattermost.Channel)
				}
				if _, exists := c.channels[evt.ChannelID]; !exists {
					c.channels[evt.ChannelID] = &mattermost.Channel{
						ID:   evt.ChannelID,
						Type: evt.ChannelType,
						Name: evt.ChannelName,
					}
				}
				c.mu.Unlock()
			}
			sender := c.postSender(evt.Post)
			msg := &simplevent.Message[*mattermost.Post]{
				EventMeta: simplevent.EventMeta{
					Type:         bridgev2.RemoteEventMessage,
					CreatePortal: true,
					PortalKey:    networkid.PortalKey{ID: networkid.PortalID(evt.ChannelID), Receiver: c.UserLogin.ID},
					Timestamp:    evt.Post.Timestamp(),
					Sender:       sender,
					LogContext:   func(z zerolog.Context) zerolog.Context { return z },
				},
				ID:   networkid.MessageID(evt.Post.ID),
				Data: evt.Post,
				ConvertMessageFunc: func(ctx context.Context, portal *bridgev2.Portal, intent bridgev2.MatrixAPI, data *mattermost.Post) (*bridgev2.ConvertedMessage, error) {
					cm, err := c.convertPost(ctx, intent, portal.MXID, data)
					if err == nil && cm != nil {
						c.addIncomingCallAction(ctx, cm, data, evt.ChannelID, evt.ChannelType)
					}
					return cm, err
				},
			}
			if c.queuePostedFn != nil {
				c.queuePostedFn(msg)
			} else {
				c.queueEvent(msg)
			}

		case *mattermost.PostEditedEvent:
			// Mattermost emits post_edited for acknowledgement metadata too.
			// Burn-on-read text cannot be edited, so never forward this payload
			// or turn its metadata update into a misleading error notice.
			if evt.Post == nil || evt.Post.IsBurnOnRead() {
				continue
			}
			isFromMe := evt.Post.UserID == c.UserID
			editSender := bridgev2.EventSender{
				Sender:   networkid.UserID(evt.Post.UserID),
				IsFromMe: isFromMe,
			}
			if isFromMe {
				editSender.SenderLogin = c.UserLogin.ID
			}
			c.queueEvent(&simplevent.Message[*mattermost.Post]{
				EventMeta: simplevent.EventMeta{
					Type:       bridgev2.RemoteEventEdit,
					PortalKey:  networkid.PortalKey{ID: networkid.PortalID(evt.ChannelID), Receiver: c.UserLogin.ID},
					Timestamp:  evt.Post.Timestamp(),
					Sender:     editSender,
					LogContext: func(z zerolog.Context) zerolog.Context { return z },
					PostHandleFunc: func(ctx context.Context, portal *bridgev2.Portal) {
						// The native edit payload enriches acknowledgement metadata for roots.
						if evt.Post.RootID == "" || evt.Post.Metadata != nil && evt.Post.Metadata.Acknowledgements != nil {
							c.reconcileAckPost(ctx, portal, evt.ChannelID, evt.Post)
						}
					},
				},
				TargetMessage: networkid.MessageID(evt.Post.ID),
				Data:          evt.Post,
				ConvertEditFunc: func(ctx context.Context, portal *bridgev2.Portal, intent bridgev2.MatrixAPI, existing []*database.Message, data *mattermost.Post) (*bridgev2.ConvertedEdit, error) {
					return c.convertPostEdit(ctx, intent, portal.MXID, existing, data)
				},
			})

		case *mattermost.PostDeletedEvent:
			if evt.Post == nil {
				continue
			}
			// Deleting a channel also deletes its posts, and every login of the
			// account is told. Queueing the removal for a channel this login
			// does not bridge makes the framework insert a portal for it.
			if !c.ownsChannelID(evt.ChannelID) {
				continue
			}
			c.queueEvent(&simplevent.MessageRemove{
				EventMeta: simplevent.EventMeta{
					Type:      bridgev2.RemoteEventMessageRemove,
					PortalKey: networkid.PortalKey{ID: networkid.PortalID(evt.ChannelID), Receiver: c.UserLogin.ID},
					// Your own deletion is double-puppeted as you.
					Sender:     c.eventSender(evt.Post.UserID),
					LogContext: func(z zerolog.Context) zerolog.Context { return z },
				},
				TargetMessage: networkid.MessageID(evt.Post.ID),
			})

		case *mattermost.AcknowledgementEvent:
			c.handleAcknowledgement(evt)

		case *mattermost.ReactionEvent:
			if isAckReaction(networkid.EmojiID(evt.Reaction.EmojiName)) {
				continue
			}
			evtType := bridgev2.RemoteEventReaction
			if !evt.IsAdd {
				evtType = bridgev2.RemoteEventReactionRemove
			}
			c.queueEvent(&simplevent.Reaction{
				EventMeta: simplevent.EventMeta{
					Type:       evtType,
					PortalKey:  networkid.PortalKey{ID: networkid.PortalID(evt.ChannelID), Receiver: c.UserLogin.ID},
					Sender:     c.eventSender(evt.Reaction.UserID),
					LogContext: func(z zerolog.Context) zerolog.Context { return z },
				},
				TargetMessage: networkid.MessageID(evt.Reaction.PostID),
				EmojiID:       networkid.EmojiID(evt.Reaction.EmojiName),
				Emoji:         mmEmojiToUnicode(evt.Reaction.EmojiName),
			})

		case *mattermost.TypingEvent:
			if evt.UserID == c.UserID {
				continue // don't echo own typing
			}
			// Typing is not reading: the room is marked read only when the
			// user views it (readsync.go).
			c.queueEvent(&mmTypingEvent{
				channelID: networkid.PortalID(evt.ChannelID),
				receiver:  c.UserLogin.ID,
				senderID:  evt.UserID,
			})

		case *mattermost.StatusChangeEvent:
			// Only the logged-in user's own status reaches this connection, so the
			// event is a hint to refresh presence early (presence.go).
			c.handleStatusChange(evt)

		case *mattermost.ChannelCreatedEvent:
			if evt.Channel == nil || !c.ownsChannel(evt.Channel) {
				continue
			}
			c.mu.Lock()
			if c.channels == nil {
				c.channels = make(map[string]*mattermost.Channel)
			}
			c.channels[evt.Channel.ID] = evt.Channel
			c.mu.Unlock()
			// A (re)created channel supersedes any pending deletion verdict and
			// must be bridgeable again even if its portal was deleted before.
			c.queueChannelResync(evt.Channel)

		case *mattermost.ChannelUpdatedEvent:
			if evt.Channel == nil {
				continue
			}
			c.mu.Lock()
			if c.channels != nil {
				c.channels[evt.Channel.ID] = evt.Channel
			}
			c.mu.Unlock()
			newName := c.channelTitle(evt.Channel)
			// Updates can arrive out of order. Only an explicit restoration or
			// fresh provider state supersedes a pending deletion check.
			c.queueEvent(&simplevent.ChatInfoChange{
				EventMeta: simplevent.EventMeta{
					Type:       bridgev2.RemoteEventChatInfoChange,
					PortalKey:  networkid.PortalKey{ID: networkid.PortalID(evt.Channel.ID), Receiver: c.UserLogin.ID},
					LogContext: func(z zerolog.Context) zerolog.Context { return z },
				},
				ChatInfoChange: &bridgev2.ChatInfoChange{
					ChatInfo: &bridgev2.ChatInfo{Name: &newName},
				},
			})

		case *mattermost.ChannelRestoredEvent:
			// Invalidate pending removal checks. The corresponding Mattermost
			// system post supplies the user-visible message exactly once.
			// Make the room writable again. Queued here, ahead of the restore
			// post that follows, so the "unarchived" notice (sent from the
			// user's own account) is not blocked by the read-only levels.
			c.queueLifecycleCheck(evt.ChannelID, false)
			if submitLifecycle != nil {
				submitLifecycle(channelLifecycleHint{channelID: evt.ChannelID, reconnectOnly: true})
			}

		case *mattermost.ChannelDeletedEvent:
			c.mu.Lock()
			if c.channels != nil {
				delete(c.channels, evt.ChannelID)
			}
			c.mu.Unlock()
			// The event alone does not prove the channel is gone: Mattermost
			// sends it for restorable archives too. Verify over REST first and
			// fail closed on any ambiguous answer.
			c.queueLifecycleCheck(evt.ChannelID, true)
			// If it is only archived, the room stays but becomes read-only.
			c.queueLifecycleCheck(evt.ChannelID, false)

		case *mattermost.ChannelMemberEvent:
			c.handleChannelMemberEvent(evt)

		case *mattermost.DirectAddedEvent:
			if !c.ownsDMs() {
				continue
			}
			// A new DM was opened. Fetch channel info and queue a resync.
			go func(chanID string) {
				ch, err := mattermost.GetChannel(c.serverURL(), c.Token, chanID)
				if err != nil {
					return
				}
				c.mu.Lock()
				if c.channels == nil {
					c.channels = make(map[string]*mattermost.Channel)
				}
				c.channels[ch.ID] = ch
				c.mu.Unlock()
				c.queueChannelResync(ch)
			}(evt.ChannelID)

		case *mattermost.UserUpdatedEvent:
			if evt.User == nil {
				continue
			}
			c.handleUserUpdated(evt.User)

		case *mattermost.TeamUpdatedEvent:
			c.queueTeamResync(evt.Team)

		case *mattermost.LeaveTeamEvent:
			c.handleLeaveTeam(evt)

		case *mattermost.ChannelsViewedEvent:
			c.handleChannelsViewed(evt)

		case *mattermost.ThreadReadEvent:
			c.handleThreadRead(evt)

		case *mattermost.ChannelMemberUpdatedEvent:
			c.handleMemberUpdated(context.Background(), evt.Member)

		case *mattermost.EphemeralEvent:
			c.relayEphemeral(evt.Post)

		case *mattermost.PostBurnedEvent, *mattermost.PostRevealedEvent, *mattermost.PostAllRevealedEvent:
			c.handleBurnLifecycle(context.Background(), evt)

		case *mattermost.AuthErrorEvent:
			c.sendState(status.BridgeState{
				StateEvent: status.StateBadCredentials,
				Error:      "mm-auth-error",
				Message:    evt.Message,
			})
			// Called from the loop itself, so it cannot wait for the loop.
			c.stopConnection(false)
		}
	}

	// Events channel closed: the websocket is gone. connectLoop reports it.
}

// syncChannels fetches all teams + channels for the user and queues ChatResync events.
func (c *MattermostClient) syncChannels() {
	c.syncChannelsContext(context.Background())
}

// syncChannelsContext is syncChannels with the connection loop's context:
// cancellation stops the sync and nothing is queued after it.
func (c *MattermostClient) syncChannelsContext(ctx context.Context) {
	if ctx.Err() != nil {
		return
	}
	teams, err := mattermost.GetTeamsContext(ctx, c.serverURL(), c.Token, c.UserID)
	if err != nil || ctx.Err() != nil {
		return
	}

	seenChannels := make(map[string]bool)
	foreign := make(map[string]bool) // listed, but bridged by another login
	listingComplete := true
	mutesComplete := true

	c.noteTeams(teams)
	c.pinLegacyLogin(teams)
	c.syncLoginProfile(teams)
	c.syncAccountSpaceName()

	// Spaces first, so channels have their parent space when they sync.
	if ctx.Err() != nil {
		return
	}
	c.syncTeams(teams)

	for _, team := range teams {
		if ctx.Err() != nil {
			return
		}
		channels, err := mattermost.GetChannelsForUserContext(ctx, c.serverURL(), c.Token, c.UserID, team.ID)
		if err != nil {
			listingComplete = false
			continue
		}
		if ctx.Err() != nil {
			return
		}

		if !c.syncMemberships(team.ID) {
			mutesComplete = false
		}

		var owned []*mattermost.Channel
		for _, ch := range channels {
			if c.ownsChannel(ch) {
				owned = append(owned, ch)
			} else {
				foreign[ch.ID] = true
			}
		}

		c.mu.Lock()
		if c.channels == nil {
			c.channels = make(map[string]*mattermost.Channel, len(owned))
		}
		for _, ch := range owned {
			c.channels[ch.ID] = ch
		}
		c.mu.Unlock()

		for _, ch := range owned {
			if ctx.Err() != nil {
				return
			}
			if seenChannels[ch.ID] {
				continue // DMs appear in multiple teams
			}
			seenChannels[ch.ID] = true
			c.queueChannelResync(ch)
		}
	}

	c.syncExistingMutes(context.Background(), listingComplete && mutesComplete)
	c.catchUpThreadReads(c.ownTeams(teams))

	// Rooms this login has for other logins' channels (made before teams
	// were per login) are removed; the owning login has its own.
	c.removeForeignPortals(foreign)
	for id := range foreign {
		seenChannels[id] = true // not this login's to reconcile
	}

	// Mattermost's channel listing omits archived channels, so their rooms are
	// never resynced above. Sync their access (read-only) from the live state
	// instead. Skipped when any team failed to list: an incomplete listing
	// must not be mistaken for "these channels are archived".
	if listingComplete {
		c.reconcileUnlistedPortals(seenChannels)
	}
}

// disconnectWait bounds how long Disconnect waits for the connection loop to
// stop. A handler stuck in a request without a context must not hang the
// bridge, so a timeout is logged instead.
var disconnectWait = 10 * time.Second

// Disconnect stops the connection and waits for its loop and workers to exit,
// so that when bridgev2 replaces this client the old loop is no longer
// syncing channels or handling events next to the new one.
func (c *MattermostClient) Disconnect() {
	c.stopConnection(true)
}

// stopConnection cancels the connection. It only waits for the loop to exit
// when wait is set; the loop itself must not wait for itself.
func (c *MattermostClient) stopConnection(wait bool) {
	c.mu.RLock()
	cancel, loopDone := c.cancel, c.loopDone
	c.mu.RUnlock()
	if cancel == nil {
		return
	}
	cancel()
	if !wait || loopDone == nil {
		return
	}
	select {
	case <-loopDone:
	case <-time.After(disconnectWait):
		lg := c.lifecycleLogger()
		lg.Warn().Dur("timeout", disconnectWait).Msg("Mattermost connection loop did not stop in time")
	}
}

func (c *MattermostClient) IsLoggedIn() bool {
	return c.Token != ""
}

func (c *MattermostClient) LogoutRemote(ctx context.Context) {
	c.Disconnect()
}

func (c *MattermostClient) IsThisUser(ctx context.Context, userID networkid.UserID) bool {
	if c.UserID != "" {
		return string(userID) == c.UserID
	}
	// UserID hasn't been resolved yet (e.g. during early login); fall back to
	// comparing against Username so self-detection still works.
	return string(userID) == c.Username
}

// dmOtherUserID extracts the other participant's ID from a DM channel name.
// Mattermost DM channel names are "<userID1>__<userID2>".
func dmOtherUserID(channelName, ownUserID string) string {
	part1, part2, ok := strings.Cut(channelName, "__")
	if !ok || part1 == "" || part2 == "" || strings.Contains(part2, "__") {
		return ""
	}
	switch ownUserID {
	case part1:
		return part2
	case part2:
		return part1
	}
	// Neither half is us: guessing would name the DM after the wrong person.
	return ""
}

// dmOtherUser returns the other participant of a DM, asking the server for
// the channel's members when the channel name does not tell.
func (c *MattermostClient) dmOtherUser(ch *mattermost.Channel) string {
	if id := dmOtherUserID(ch.Name, c.UserID); id != "" {
		return id
	}
	members, err := c.fetchChannelMembers(ch.ID)
	if err != nil {
		return ""
	}
	for _, m := range members {
		if m.UserID != "" && m.UserID != c.UserID {
			return m.UserID
		}
	}
	return ""
}

// resolveDisplayName returns a cached or freshly fetched display name for a Mattermost user.
func (c *MattermostClient) resolveDisplayName(userID string) string {
	c.mu.RLock()
	u, ok := c.users[userID]
	c.mu.RUnlock()
	if ok {
		return c.displayName(u)
	}
	// Fetch and cache.
	fetched, err := mattermost.GetUser(c.serverURL(), c.Token, userID)
	if err != nil {
		return userID
	}
	c.mu.Lock()
	if c.users == nil {
		c.users = make(map[string]*mattermost.User)
	}
	c.users[userID] = fetched
	c.mu.Unlock()
	return c.displayName(fetched)
}

// sendNotice queues a plain-text notice from the bridge into a channel portal.
func (c *MattermostClient) sendNotice(channelID networkid.PortalID, body string) {
	c.queueNotice(channelID, "", body, false)
}

// queueNotice queues a notice from the bridge into a channel portal, in the
// thread of post rootID when set. markdown renders text as Markdown.
func (c *MattermostClient) queueNotice(channelID networkid.PortalID, rootID, body string, markdown bool) {
	c.queueNoticeWithExpiry(channelID, rootID, body, markdown, 0)
}

func (c *MattermostClient) queueNoticeWithExpiry(channelID networkid.PortalID, rootID, body string, markdown bool, expiry time.Duration) {
	c.queueEvent(&simplevent.Message[string]{
		EventMeta: simplevent.EventMeta{
			Type:         bridgev2.RemoteEventMessage,
			CreatePortal: false,
			PortalKey:    networkid.PortalKey{ID: channelID, Receiver: c.UserLogin.ID},
			Timestamp:    time.Now(),
			Sender:       bridgev2.EventSender{},
			LogContext:   func(z zerolog.Context) zerolog.Context { return z },
		},
		ID:   networkid.MessageID(fmt.Sprintf("notice:%s:%d", channelID, time.Now().UnixMilli())),
		Data: body,
		ConvertMessageFunc: func(_ context.Context, _ *bridgev2.Portal, _ bridgev2.MatrixAPI, text string) (*bridgev2.ConvertedMessage, error) {
			content := &event.MessageEventContent{MsgType: event.MsgNotice, Body: text}
			if markdown {
				rendered := format.RenderMarkdown(text, true, false)
				rendered.MsgType = event.MsgNotice
				content = &rendered
			}
			converted := &bridgev2.ConvertedMessage{Parts: []*bridgev2.ConvertedMessagePart{{
				ID:      networkid.PartID(""),
				Type:    event.EventMessage,
				Content: content,
			}}}
			if rootID != "" {
				root := networkid.MessageID(rootID)
				converted.ThreadRoot = &root
			}
			if expiry > 0 {
				converted.Disappear = database.DisappearingSetting{Type: event.DisappearingTypeAfterSend, Timer: expiry}
			}
			return converted, nil
		},
	})
}

// editContent is the new content for an edited post. Linked posts are quoted
// again, so an edit does not drop the quote the original message carried.
func (c *MattermostClient) editContent(ctx context.Context, post *mattermost.Post) *event.MessageEventContent {
	text := postMarkdown(post)
	rendered := c.renderPost(ctx, post, withAckPrompt(text, c.ackPromptFor(post)))
	content := &rendered
	c.attachPermalinkQuotes(ctx, content, text)
	return content
}

// sendState reports a bridge state for this login.
func (c *MattermostClient) sendState(state status.BridgeState) {
	if c.sendStateFn != nil {
		c.sendStateFn(state)
		return
	}
	c.UserLogin.BridgeState.Send(state)
}
