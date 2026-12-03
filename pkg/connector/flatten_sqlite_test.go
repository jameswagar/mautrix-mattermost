package connector

import (
	"path/filepath"
	"testing"
	"time"

	"go.mau.fi/util/dbutil"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/id"
)

// "The user is in this thread" runs against the framework's real schema: the
// user wrote the root or a reply, in this room, for this login.
func TestInThreadQuerySQLite(t *testing.T) {
	raw, err := dbutil.NewWithDialect(filepath.Join(t.TempDir(), "bridge.db"), "sqlite3")
	if err != nil {
		t.Fatal(err)
	}
	db := database.New("test", (&MattermostConnector{}).GetDBMetaTypes(), raw)
	if err = db.Upgrade(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, key := range []networkid.PortalKey{{ID: "ch1", Receiver: "login"}, {ID: "ch1", Receiver: "other"}, {ID: "ch2", Receiver: "login"}} {
		if err = db.Portal.Insert(t.Context(), &database.Portal{PortalKey: key, Metadata: &PortalMetadata{}}); err != nil {
			t.Fatal(err)
		}
	}
	n := 0
	add := func(room, receiver, msgID, sender, root string) {
		n++
		msg := &database.Message{ID: networkid.MessageID(msgID), MXID: id.EventID("$e" + string(rune('a'+n))),
			Room:     networkid.PortalKey{ID: networkid.PortalID(room), Receiver: networkid.UserLoginID(receiver)},
			SenderID: networkid.UserID(sender), Timestamp: time.Now(), ThreadRoot: networkid.MessageID(root)}
		if err := db.Message.Insert(t.Context(), msg); err != nil {
			t.Fatal(err)
		}
	}
	add("ch1", "login", "rootMine", "me", "")    // the user started this thread
	add("ch1", "login", "r1", "bot", "rootMine") // a reply from someone else
	add("ch1", "login", "rootBot", "bot", "")    // the bot started this one
	add("ch1", "login", "r2", "bot", "rootBot")  // bot replies only
	add("ch1", "login", "rootOther", "bot", "")  // someone else's thread...
	add("ch1", "login", "r3", "me", "rootOther") // ...that the user replied in
	add("ch1", "other", "rootX", "me", "")       // another login's room
	add("ch2", "login", "rootY", "me", "")       // another room

	c := &MattermostClient{UserID: "me", UserLogin: &bridgev2.UserLogin{UserLogin: &database.UserLogin{ID: "login"}, Bridge: &bridgev2.Bridge{ID: "test", DB: db}}}
	for _, tc := range []struct {
		channel, root string
		want          bool
	}{
		{"ch1", "rootMine", true},  // wrote the root
		{"ch1", "rootOther", true}, // wrote a reply
		{"ch1", "rootBot", false},  // only the bot wrote in it
		{"ch1", "unknown", false},  // never bridged
		{"ch1", "rootX", false},    // belongs to another login
		{"ch1", "rootY", false},    // belongs to another room
	} {
		if got := c.inThread(tc.channel, tc.root); got != tc.want {
			t.Errorf("inThread(%s, %s) = %v, want %v", tc.channel, tc.root, got, tc.want)
		}
	}
}
