package whatsapp

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"

	"github.com/matwhiting/pllum-connect/internal/diag"
	"github.com/matwhiting/pllum-connect/internal/network"
	"github.com/matwhiting/pllum-connect/internal/store"
	"github.com/matwhiting/pllum-connect/internal/wire"
)

// New groups. Every number, JID, name and text here is invented.
//
// What a new group asks WhatsApp, read in whatsmeow at the pinned
// v0.0.0-20261116172437-19d61352436f (group.go CreateGroup, tctoken.go
// ensureTCToken), for the hand test to hold against WhatsApp's own app:
//
//   - CreateGroupOnce (creategroup.go) sends CreateGroup's one IQ (w:g2,
//     set, to g.us), with whatsmeow's re-send after a reconnect turned off
//     (NoRetry; creategroup_test.go): a `create` node with
//     the name as its subject, one `participant` per member (a LID member
//     also carries its number as phone_number, read from the device's own
//     LID map), member_add_mode all_member_add, ephemeral expiration 0 and
//     membership_approval_mode group_join off. Nothing else is set: no
//     parent, linked parent, locked or announcement node.
//   - The privacy tokens are not a request. For each member ensureTCToken
//     reads the device database only: the trusted-contact token WhatsApp
//     gave earlier for that person (by their LID when the device maps the
//     number to one), attached to the participant as a `privacy` child when
//     one is held and not past its 28-day window, else nothing. It may also
//     start a local prune of expired tokens in the same database. No token
//     is asked for or issued, and IsOnWhatsApp is never asked.
//   - The first message then goes as any group send does: whatsmeow asks
//     the new group's info (a w:g2 get) since the create does not fill its
//     group cache, then the members' devices (usync) and any missing
//     prekeys, and sends the message.

var (
	erinJID  = types.NewJID("10000000005", types.DefaultUserServer) // known to the device
	frankJID = types.NewJID("10000000006", types.DefaultUserServer) // known to the device
)

const groupName = "Invented Crew"

// knowPeople puts alice (with her LID), bob, erin and frank in the device's
// contact store; carol stays unknown.
func knowPeople(t *testing.T, r *rig) {
	t.Helper()
	ctx := context.Background()
	dev := r.w.device()
	for _, p := range []struct {
		jid         types.JID
		first, full string
	}{
		{aliceJID, "Alice", "Alice Example"}, {bobJID, "Bob", "Bob Example"},
		{erinJID, "Erin", "Erin Example"}, {frankJID, "Frank", "Frank Example"},
	} {
		if err := dev.Contacts.PutContactName(ctx, p.jid, p.first, p.full); err != nil {
			t.Fatal(err)
		}
	}
	if err := dev.LIDs.PutLIDMapping(ctx, aliceLID, aliceJID); err != nil {
		t.Fatal(err)
	}
}

// groupRig is a live, paired adapter that starts new groups and knows
// alice, bob, erin and frank.
func groupRig(t *testing.T) (*rig, *fakeClient) {
	t.Helper()
	r := newRig(t, true)
	r.groups = true
	r.w.WithNewGroups()
	c := r.live()
	knowPeople(t, r)
	return r, c
}

// groupOf is the people, each by number, as a new group with name.
func groupOf(name string, people ...types.JID) *network.NewGroup {
	g := &network.NewGroup{Name: name}
	for _, p := range people {
		g.Members = append(g.Members, network.Recipient{Phone: "+" + p.User})
	}
	return g
}

func membersOf(people ...types.JID) []network.Recipient {
	return groupOf("", people...).Members
}

// sendToGroup sends text to a group and fails the test on an error.
func (r *rig) sendToGroup(g *network.NewGroup, text, client string) (id, chat string) {
	r.t.Helper()
	id, chat, err := r.w.SendToGroup(context.Background(), network.Outgoing{Group: g, Text: text, ClientID: client})
	if err != nil {
		r.t.Fatalf("SendToGroup: %v", err)
	}
	return id, chat
}

// putGroup stores a group with these participants and him.
func (r *rig) putGroup(jid types.JID, ms int64, ids ...string) {
	r.t.Helper()
	parts := []store.Participant{{ID: selfJID.String(), IsSelf: true}}
	for _, id := range ids {
		parts = append(parts, store.Participant{ID: id})
	}
	if err := r.st.PutChat(Name, store.ChatInfo{ID: jid.String(), Kind: "group", LastActivityMs: ms, Participants: parts}); err != nil {
		r.t.Fatal(err)
	}
}

// counts checks how many new groups and new chats are left today.
func (r *rig) counts(groups, chats int) {
	r.t.Helper()
	if g, c := r.w.newChats.GroupsLeft(), r.w.newChats.Left(); g != groups || c != chats {
		r.t.Errorf("%d groups and %d new chats left, want %d and %d", g, c, groups, chats)
	}
}

func TestGroupNeedsTheFlag(t *testing.T) {
	r, trip := tripRigWith(t, false)
	knowPeople(t, r)
	r.putGroup(groupJID, base, aliceJID.String(), bobJID.String())
	trip.arm(true)
	defer trip.arm(false)
	_, _, err := r.w.SendToGroup(context.Background(), network.Outgoing{Group: groupOf(groupName, aliceJID, bobJID),
		Text: "invented hello", ClientID: "client-invented-g0"})
	if wire.KindOf(err) != wire.Unsupported {
		t.Fatalf("without the option SendToGroup = %v, want unsupported", err)
	}
	if chat, ok, err := r.w.GroupWith(context.Background(), membersOf(aliceJID, bobJID)); err != nil || !ok || chat != groupJID.String() {
		t.Errorf("GroupWith = %q, %v, %v; want the stored group", chat, ok, err)
	}
	if calls := trip.calls(); len(calls) != 0 {
		t.Errorf("the client was called: %v", calls)
	}
}

func TestAnExistingGroupIsAnOrdinarySend(t *testing.T) {
	r, c := groupRig(t)
	// Alice is held as her LID; the number she was asked by maps to it.
	r.putGroup(groupJID, base, aliceLID.String(), bobJID.String())
	// A newer group with one more person, and one with only one of them.
	r.putGroup(types.NewJID("120000000000000002", types.GroupServer), base+10, aliceJID.String(), bobJID.String(), erinJID.String())
	r.putGroup(types.NewJID("120000000000000003", types.GroupServer), base+20, aliceJID.String())
	id, chat := r.sendToGroup(groupOf(groupName, aliceJID, bobJID), "invented hello", "client-invented-g1")
	if chat != groupJID.String() {
		t.Fatalf("the send answered chat %q, want the stored group", chat)
	}
	r.waitState(id, network.SendSent)
	if sent := c.sentMessages(); len(sent) != 1 || sent[0].to != groupJID {
		t.Errorf("sent %v, want one message into the group", sent)
	}
	if n := len(c.createsMade()); n != 0 {
		t.Errorf("%d groups made, want none", n)
	}
	r.counts(network.WhatsAppNewGroupsPerDay, network.WhatsAppNewChatsPerDay)
}

// A person the store holds under both their LID and their number in one
// group is still one person: the group is found, and none made.
func TestAPersonHeldTwiceIsStillOneMember(t *testing.T) {
	r, c := groupRig(t)
	r.putGroup(groupJID, base, aliceLID.String(), aliceJID.String(), bobJID.String())
	for _, members := range [][]network.Recipient{
		membersOf(aliceJID, bobJID),
		{{UserID: aliceLID.String()}, {Phone: "+" + bobJID.User}},
	} {
		if chat, ok, err := r.w.GroupWith(context.Background(), members); err != nil || !ok || chat != groupJID.String() {
			t.Errorf("GroupWith %v = %q, %v, %v; want the group", members, chat, ok, err)
		}
	}
	// Bob alone, or alice with erin, is not that group.
	for _, members := range [][]network.Recipient{membersOf(aliceJID, erinJID), membersOf(bobJID, erinJID)} {
		if chat, ok, _ := r.w.GroupWith(context.Background(), members); ok {
			t.Errorf("GroupWith %v found %q", members, chat)
		}
	}
	id, chat := r.sendToGroup(groupOf(groupName, aliceJID, bobJID), "invented hello", "client-invented-g2")
	if chat != groupJID.String() {
		t.Fatalf("the send answered chat %q, want the stored group", chat)
	}
	r.waitState(id, network.SendSent)
	if n := len(c.createsMade()); n != 0 {
		t.Errorf("%d groups made, want none", n)
	}
}

func TestAGroupWithAnUnknownMemberAsksNothing(t *testing.T) {
	r, trip := tripRigWith(t, true)
	knowPeople(t, r)
	trip.arm(true)
	defer trip.arm(false)
	for _, g := range []*network.NewGroup{
		groupOf(groupName, aliceJID, carolJID),
		{Name: groupName, Members: []network.Recipient{{Phone: "+" + bobJID.User}, {UserID: "100000000000007@lid"}}},
	} {
		_, _, err := r.w.SendToGroup(context.Background(), network.Outgoing{Group: g, Text: "invented hello", ClientID: "client-invented-g3"})
		if wire.KindOf(err) != wire.NotFound {
			t.Errorf("a group with an unknown member = %v, want notFound", err)
		}
	}
	if calls := trip.calls(); len(calls) != 0 {
		t.Errorf("the client was called: %v", calls)
	}
	r.counts(network.WhatsAppNewGroupsPerDay, network.WhatsAppNewChatsPerDay)
}

func TestAGroupIsCreatedOnceThenItsMessageSent(t *testing.T) {
	r, c := groupRig(t)
	made := madeGroupJID(1)
	stored := make(chan bool, 1)
	c.with(func() {
		c.answerLID = map[string]types.JID{aliceJID.User: aliceLID} // WhatsApp answers alice as her LID
		c.onSend = func(sentMessage) {
			_, ok, _ := r.st.Chat(Name, made.String())
			stored <- ok
		}
	})
	id, chat := r.sendToGroup(groupOf(groupName, aliceJID, bobJID), "invented hello", "client-invented-g4")
	if chat != "" {
		t.Errorf("a new group answered chat %q before it was made", chat)
	}
	st := r.waitState(id, network.SendSent)
	creates := c.createsMade()
	want := whatsmeow.ReqCreateGroup{Name: groupName, Participants: []types.JID{aliceJID, bobJID}}
	if len(creates) != 1 || !reflect.DeepEqual(creates[0], want) {
		t.Fatalf("CreateGroup was asked %+v, want once with only the name and the two numbers", creates)
	}
	sent := c.sentMessages()
	if len(sent) != 1 || sent[0].to != made || sent[0].id != id || sent[0].msg.GetConversation() != "invented hello" {
		t.Fatalf("sent %v, want the message once into the new group", sent)
	}
	if !<-stored {
		t.Errorf("the group was not stored before its message went")
	}
	if st.ChatID != made.String() || st.NotAdded != 0 {
		t.Errorf("sendStatus = %+v, want the new group and none not added", st)
	}
	if n := len(c.checksMade()); n != 0 {
		t.Errorf("IsOnWhatsApp was asked %d times", n)
	}
	r.counts(network.WhatsAppNewGroupsPerDay-1, network.WhatsAppNewChatsPerDay-1)
	g := r.chat(made.String())
	if g.Kind != "group" || g.Title != groupName {
		t.Errorf("the stored group is %q titled %q", g.Kind, g.Title)
	}
	// The next send to the same people goes into it: no second group.
	id2, chat2 := r.sendToGroup(groupOf(groupName, aliceJID, bobJID), "invented again", "client-invented-g5")
	if chat2 != made.String() {
		t.Fatalf("the next send answered chat %q, want the group made", chat2)
	}
	r.waitState(id2, network.SendSent)
	if n := len(c.createsMade()); n != 1 {
		t.Errorf("%d groups made, want 1", n)
	}
	r.counts(network.WhatsAppNewGroupsPerDay-1, network.WhatsAppNewChatsPerDay-1)
}

func TestAMemberWhatsAppWouldNotAddIsCounted(t *testing.T) {
	r, c := groupRig(t)
	made := madeGroupJID(1)
	c.with(func() { c.refuseAdd = map[string]int{bobJID.User: 403} })
	id, _ := r.sendToGroup(groupOf(groupName, aliceJID, bobJID), "invented hello", "client-invented-g6")
	st := r.waitState(id, network.SendSent)
	if st.ChatID != made.String() || st.NotAdded != 1 {
		t.Fatalf("sendStatus = %+v, want the group with one not added", st)
	}
	if sent := c.sentMessages(); len(sent) != 1 || sent[0].to != made {
		t.Errorf("sent %v, want one message into the group", sent)
	}
	// One group made and one message: no invite, nothing else.
	if n, creates := c.writes(), len(c.createsMade()); n != 2 || creates != 1 || len(c.checksMade()) != 0 {
		t.Errorf("%d writes, %d groups made; want the group and its message only", n, creates)
	}
	for _, p := range r.chat(made.String()).Participants {
		if p.ID == bobJID.String() {
			t.Errorf("the member not added is held as a participant")
		}
	}
}

func TestNobodyAddedIsRefusedAndHolds(t *testing.T) {
	r, c := groupRig(t)
	made := madeGroupJID(1)
	c.with(func() { c.refuseAdd = map[string]int{aliceJID.User: 403, bobJID.User: 408} })
	id, _ := r.sendToGroup(groupOf(groupName, aliceJID, bobJID), "invented hello", "client-invented-g7")
	st := r.waitState(id, network.SendFailed)
	if st.Kind != wire.Refused || st.ChatID != made.String() {
		t.Fatalf("sendStatus = %+v, want failed refused in the group made", st)
	}
	if sent := c.sentMessages(); len(sent) != 0 {
		t.Errorf("a message went to a group nobody was added to: %v", sent)
	}
	if g := r.chat(made.String()); g.Kind != "group" {
		t.Errorf("the group made is held as %q", g.Kind)
	}
	r.clock.Advance(23 * time.Hour)
	if err := r.w.newChats.TakeGroup(); wire.KindOf(err) != wire.NewChatHold {
		t.Errorf("after nobody was added TakeGroup = %v, want newChatHold", err)
	}
	if err := r.w.newChats.Take(); wire.KindOf(err) != wire.NewChatHold {
		t.Errorf("after nobody was added Take = %v, want newChatHold", err)
	}
}

func TestACreationRefusedHoldsAndIsNeverAskedAgain(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		kind wire.Kind
	}{
		{"refused", &whatsmeow.IQError{Code: 403, Text: "forbidden"}, wire.Refused},
		{"rate-overlimit", whatsmeow.ErrIQRateOverLimit, wire.RateLimited},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, c := groupRig(t)
			c.with(func() { c.createErr = tc.err })
			id, _ := r.sendToGroup(groupOf(groupName, aliceJID, bobJID), "invented hello", "client-invented-g8")
			st := r.waitState(id, network.SendFailed)
			if st.Kind != tc.kind || st.ChatID != "" {
				t.Fatalf("sendStatus = %+v, want failed %s with no chat", st, tc.kind)
			}
			if err := r.w.newChats.TakeGroup(); wire.KindOf(err) != wire.NewChatHold {
				t.Errorf("after the refusal TakeGroup = %v, want newChatHold", err)
			}
			for _, chat := range r.chatIDs() {
				t.Errorf("a refused group left chat %q", chat)
			}
			neverAgain(t, r, c, id, "client-invented-g8")
		})
	}
	t.Run("unclear", func(t *testing.T) {
		r, c := groupRig(t)
		c.with(func() { c.createErr = whatsmeow.ErrIQTimedOut })
		id, _ := r.sendToGroup(groupOf(groupName, aliceJID, bobJID), "invented hello", "client-invented-g9")
		r.waitState(id, network.SendUnknown)
		if got, err := r.w.SendFor("client-invented-g9"); err != nil || got != id {
			t.Fatalf("the key names %q, %v; want the send kept", got, err)
		}
		r.counts(network.WhatsAppNewGroupsPerDay-1, network.WhatsAppNewChatsPerDay-1) // counted, not held
		neverAgain(t, r, c, id, "client-invented-g9")
	})
}

// neverAgain checks that a reconnect, a repeat under the key and a restart
// ask WhatsApp nothing more for a group asked once.
func neverAgain(t *testing.T, r *rig, c *fakeClient, id, client string) {
	t.Helper()
	c.with(func() { c.createErr = nil })
	c.dispatch(&events.Connected{})
	time.Sleep(20 * time.Millisecond)
	id2, chat2 := r.sendToGroup(groupOf(groupName, aliceJID, bobJID), "invented hello", client)
	if id2 != id || chat2 != "" {
		t.Errorf("the repeat answered %q %q, want %q and no chat", id2, chat2, id)
	}
	if n := len(c.createsMade()); n != 1 {
		t.Errorf("CreateGroup was asked %d times, want once", n)
	}
	r.restart()
	c2 := r.client()
	c2.dispatch(&events.Connected{})
	c2.dispatch(&events.OfflineSyncCompleted{})
	time.Sleep(20 * time.Millisecond)
	if id3, _ := r.sendToGroup(groupOf(groupName, aliceJID, bobJID), "invented hello", client); id3 != id {
		t.Errorf("after a restart the repeat answered %q, want %q", id3, id)
	}
	if n := c2.writes(); n != 0 {
		t.Errorf("after a restart the client was asked %d writes", n)
	}
}

func TestAMessageThatFailsAfterTheGroupLeavesTheGroup(t *testing.T) {
	r, c := groupRig(t)
	made := madeGroupJID(1)
	c.with(func() { c.sendErr = whatsmeow.ErrServerReturnedError })
	id, _ := r.sendToGroup(groupOf(groupName, aliceJID, bobJID), "invented hello", "client-invented-g10")
	st := r.waitState(id, network.SendFailed)
	if st.Kind != wire.Refused || st.ChatID != made.String() {
		t.Fatalf("sendStatus = %+v, want failed refused in the group made", st)
	}
	if err := r.w.newChats.TakeGroup(); wire.KindOf(err) != wire.NewChatHold {
		t.Errorf("after the first message was refused TakeGroup = %v, want newChatHold", err)
	}
	// Try again: a send into that group, under the same key.
	c.with(func() { c.sendErr = nil })
	id2, err := r.w.Send(context.Background(), network.Outgoing{ChatID: made.String(), Text: "invented hello", ClientID: "client-invented-g10"})
	if err != nil {
		t.Fatalf("Send into the group: %v", err)
	}
	r.waitState(id2, network.SendSent)
	if sent := c.sentMessages(); len(sent) != 2 || sent[1].to != made {
		t.Errorf("sent %v, want the second try into the group made", sent)
	}
	// The group send asked again under the key is that send.
	id3, chat3 := r.sendToGroup(groupOf(groupName, aliceJID, bobJID), "invented hello", "client-invented-g10")
	if id3 != id2 || chat3 != made.String() {
		t.Errorf("the repeat answered %q %q, want %q in the group", id3, chat3, id2)
	}
	if n := len(c.createsMade()); n != 1 {
		t.Errorf("CreateGroup was asked %d times, want once", n)
	}
}

func TestARepeatedGroupIsTheSameSend(t *testing.T) {
	r, c := groupRig(t)
	made := madeGroupJID(1)
	block := make(chan struct{})
	c.with(func() { c.createBlock = block })
	id, _ := r.sendToGroup(groupOf(groupName, aliceJID, bobJID), "invented hello", "client-invented-g11")
	eventually(t, "the group to be asked for", func() bool { return len(c.createsMade()) == 1 })
	// Again while the job is asking.
	id2, chat2 := r.sendToGroup(groupOf(groupName, aliceJID, bobJID), "invented hello", "client-invented-g11")
	if id2 != id || chat2 != "" {
		t.Fatalf("the repeat during the job answered %q %q, want %q and no chat", id2, chat2, id)
	}
	c.with(func() { c.createBlock = nil })
	close(block)
	r.waitState(id, network.SendSent)
	// Again after a lost answer, and after a restart.
	id3, chat3 := r.sendToGroup(groupOf(groupName, aliceJID, bobJID), "invented hello", "client-invented-g11")
	if id3 != id || chat3 != made.String() {
		t.Fatalf("the repeat answered %q %q, want %q in the group", id3, chat3, id)
	}
	r.restart()
	c2 := r.client()
	c2.dispatch(&events.Connected{})
	c2.dispatch(&events.OfflineSyncCompleted{})
	id4, chat4 := r.sendToGroup(groupOf(groupName, aliceJID, bobJID), "invented hello", "client-invented-g11")
	if id4 != id || chat4 != made.String() {
		t.Fatalf("after a restart the repeat answered %q %q, want %q in the group", id4, chat4, id)
	}
	time.Sleep(20 * time.Millisecond)
	if n := len(c.createsMade()) + len(c2.createsMade()); n != 1 {
		t.Errorf("CreateGroup was asked %d times, want once", n)
	}
	if n := len(c.sentMessages()) + len(c2.sentMessages()); n != 1 {
		t.Errorf("%d messages sent, want 1", n)
	}
	r.counts(network.WhatsAppNewGroupsPerDay-1, network.WhatsAppNewChatsPerDay-1)
}

// Two sends under two keys to the same new people, the second kept while
// the first group is still being made: the second job finds the group the
// first made and goes into it. One group, two messages, one count.
func TestTwoKeysToTheSameNewPeopleMakeOneGroup(t *testing.T) {
	r, c := groupRig(t)
	made := madeGroupJID(1)
	block := make(chan struct{})
	c.with(func() { c.createBlock = block })
	id1, _ := r.sendToGroup(groupOf(groupName, aliceJID, bobJID), "invented hello", "client-invented-two1")
	eventually(t, "the first group to be asked for", func() bool { return len(c.createsMade()) == 1 })
	id2, chat2 := r.sendToGroup(groupOf(groupName, aliceJID, bobJID), "invented again", "client-invented-two2")
	if chat2 != "" || id2 == id1 {
		t.Fatalf("the second send answered %q %q", id2, chat2)
	}
	c.with(func() { c.createBlock = nil })
	close(block)
	for _, id := range []string{id1, id2} {
		if st := r.waitState(id, network.SendSent); st.ChatID != made.String() {
			t.Errorf("send %s names chat %q, want the one group", id, st.ChatID)
		}
	}
	if n := len(c.createsMade()); n != 1 {
		t.Errorf("CreateGroup was asked %d times, want once", n)
	}
	sent := c.sentMessages()
	if len(sent) != 2 || sent[0].to != made || sent[1].to != made {
		t.Errorf("sent %v, want both messages into the one group", sent)
	}
	r.counts(network.WhatsAppNewGroupsPerDay-1, network.WhatsAppNewChatsPerDay-1)
}

// An answer that can't be read after the group was asked for may mean the
// group was made: unknown, never asked again, and no hold (WhatsApp did
// not refuse).
func TestAnUnreadableAnswerIsUnknown(t *testing.T) {
	r, c := groupRig(t)
	c.with(func() {
		c.createErr = &whatsmeow.ElementMissingError{Tag: "group", In: "response to create group query"}
	})
	id, _ := r.sendToGroup(groupOf(groupName, aliceJID, bobJID), "invented hello", "client-invented-g20")
	if st := r.waitState(id, network.SendUnknown); st.Kind != "" {
		t.Errorf("sendStatus = %+v, want unknown", st)
	}
	r.counts(network.WhatsAppNewGroupsPerDay-1, network.WhatsAppNewChatsPerDay-1)
	neverAgain(t, r, c, id, "client-invented-g20")
}

// C1: "not connected" from the create is no proof it never left. whatsmeow
// answers ErrNotConnected after the frame went out too (request.go
// retryFrame: the socket gone once its reconnect wait ends), and the one
// try's cut connection is a DisconnectedError: either may mean the group
// was made. Unknown, counted, no hold, and never asked again: not by a
// reconnect, a repeat under the key (his Try again), or a restart.
func TestACreateCutOffByTheConnectionIsUnknown(t *testing.T) {
	for _, err := range []error{
		whatsmeow.ErrNotConnected,
		&whatsmeow.DisconnectedError{Action: "info query"},
	} {
		t.Run(err.Error(), func(t *testing.T) {
			r, c := groupRig(t)
			c.with(func() { c.createErr = err })
			id, _ := r.sendToGroup(groupOf(groupName, aliceJID, bobJID), "invented hello", "client-invented-c1")
			if st := r.waitState(id, network.SendUnknown); st.Kind != "" || st.ChatID != "" {
				t.Errorf("sendStatus = %+v, want unknown with no chat", st)
			}
			r.counts(network.WhatsAppNewGroupsPerDay-1, network.WhatsAppNewChatsPerDay-1) // counted, not held
			neverAgain(t, r, c, id, "client-invented-c1")
		})
	}
}

// A local failure before anything is sent (the device's token or LID map
// can't be read) is unknown too: never asked again, and no hold.
func TestALocalFailureBeforeTheAskIsUnknown(t *testing.T) {
	r, c := groupRig(t)
	c.with(func() { c.createErr = errors.New("failed to get privacy token for participant: invented") })
	id, _ := r.sendToGroup(groupOf(groupName, aliceJID, bobJID), "invented hello", "client-invented-g22")
	r.waitState(id, network.SendUnknown)
	r.counts(network.WhatsAppNewGroupsPerDay-1, network.WhatsAppNewChatsPerDay-1)
	neverAgain(t, r, c, id, "client-invented-g22")
}

// A new group kept before WhatsApp refused another asks nothing: its job
// finds the hold, ends failed newChatHold, and gives its counts back.
func TestAQueuedGroupAfterARefusalAsksNothing(t *testing.T) {
	r, c := groupRig(t)
	block := make(chan struct{})
	c.with(func() { c.createBlock = block })
	id1, _ := r.sendToGroup(groupOf(groupName, aliceJID, bobJID), "invented hello", "client-invented-q1")
	eventually(t, "the first group to be asked for", func() bool { return len(c.createsMade()) == 1 })
	id2, _ := r.sendToGroup(groupOf(groupName, erinJID, frankJID), "invented hello", "client-invented-q2")
	c.with(func() { c.createBlock, c.createErr = nil, &whatsmeow.IQError{Code: 403, Text: "forbidden"} })
	close(block)
	if st := r.waitState(id1, network.SendFailed); st.Kind != wire.Refused {
		t.Fatalf("the first group is %+v, want failed refused", st)
	}
	if st := r.waitState(id2, network.SendFailed); st.Kind != wire.NewChatHold {
		t.Errorf("the queued group is %+v, want failed newChatHold", st)
	}
	if n := len(c.createsMade()); n != 1 {
		t.Errorf("CreateGroup was asked %d times, want once", n)
	}
	for key, want := range map[string]string{"ng.day": "\n1", "nc.day": "\n1"} {
		if v := r.w.newChats.Values.Get(key); !strings.HasSuffix(v, want) {
			t.Errorf("%s is %q, want the queued group's count given back", key, v)
		}
	}
}

func TestGroupsPastTheCapAskNothing(t *testing.T) {
	t.Run("three a day", func(t *testing.T) {
		r, c := groupRig(t)
		for i, people := range [][]types.JID{{aliceJID, bobJID}, {aliceJID, erinJID}, {bobJID, erinJID}} {
			id, _ := r.sendToGroup(groupOf(groupName, people...), "invented hello", "client-invented-cap"+string(rune('a'+i)))
			r.waitState(id, network.SendSent)
		}
		_, _, err := r.w.SendToGroup(context.Background(), network.Outgoing{Group: groupOf(groupName, erinJID, frankJID),
			Text: "invented hello", ClientID: "client-invented-capd"})
		if wire.KindOf(err) != wire.DailyCap {
			t.Fatalf("the fourth group = %v, want dailyCap", err)
		}
		if n := len(c.createsMade()); n != 3 {
			t.Errorf("%d groups made, want 3", n)
		}
		// A group already made still takes a message.
		id, chat := r.sendToGroup(groupOf(groupName, aliceJID, bobJID), "invented again", "client-invented-cape")
		if chat != madeGroupJID(1).String() {
			t.Fatalf("a send to a group made answered chat %q", chat)
		}
		r.waitState(id, network.SendSent)
		r.counts(0, network.WhatsAppNewChatsPerDay-3)
	})
	t.Run("the day's new chats", func(t *testing.T) {
		r, c := groupRig(t)
		for range network.WhatsAppNewChatsPerDay {
			if err := r.w.newChats.Take(); err != nil {
				t.Fatal(err)
			}
		}
		_, _, err := r.w.SendToGroup(context.Background(), network.Outgoing{Group: groupOf(groupName, aliceJID, bobJID),
			Text: "invented hello", ClientID: "client-invented-capf"})
		if wire.KindOf(err) != wire.DailyCap {
			t.Fatalf("a group after ten new chats = %v, want dailyCap", err)
		}
		if n := c.writes(); n != 0 {
			t.Errorf("%d writes past the cap", n)
		}
		r.counts(network.WhatsAppNewGroupsPerDay, 0)
	})
}

func TestAGroupDuringAHoldAsksNothing(t *testing.T) {
	r, trip := tripRigWith(t, true)
	knowPeople(t, r)
	r.w.newChats.Hold(wire.Refused)
	trip.arm(true)
	defer trip.arm(false)
	_, _, err := r.w.SendToGroup(context.Background(), network.Outgoing{Group: groupOf(groupName, aliceJID, bobJID),
		Text: "invented hello", ClientID: "client-invented-g12"})
	if wire.KindOf(err) != wire.NewChatHold {
		t.Fatalf("during a hold SendToGroup = %v, want newChatHold", err)
	}
	if calls := trip.calls(); len(calls) != 0 {
		t.Errorf("during a hold the client was called: %v", calls)
	}
}

func TestABadNameIsABadRequest(t *testing.T) {
	r, c := groupRig(t)
	ok25 := strings.Repeat("é", 25)
	bad := []network.Outgoing{
		{Group: groupOf(""), Text: "x", ClientID: "k"},
		{Group: groupOf("   "), Text: "x", ClientID: "k"},
		{Group: groupOf(strings.Repeat("a", 26)), Text: "x", ClientID: "k"},
		{Group: groupOf(strings.Repeat("é", 26)), Text: "x", ClientID: "k"},
		{Group: groupOf("\xff\xfe"), Text: "x", ClientID: "k"},
		{Group: groupOf("Invented\nCrew"), Text: "x", ClientID: "k"},
		{Group: groupOf("Invented\r\nCrew"), Text: "x", ClientID: "k"},
		{Group: groupOf("Invented\tCrew"), Text: "x", ClientID: "k"},
		{Group: groupOf("Invented\x00Crew"), Text: "x", ClientID: "k"},
		{Group: groupOf("Invented\u2028Crew"), Text: "x", ClientID: "k"},
		// The rest of a group's request, checked here as at the server.
		{Group: groupOf(groupName), Text: "x"},
		{Group: groupOf(groupName), Text: " \n\t", ClientID: "k"},
		{Group: groupOf(groupName), Text: "x", File: "/invented/photo.jpg", ClientID: "k"},
		{Group: groupOf(groupName), Text: "x", ReplyTo: "3EB0INVENTED", ClientID: "k"},
		{Group: groupOf(groupName), ChatID: groupJID.String(), Text: "x", ClientID: "k"},
		{Group: groupOf(groupName, aliceJID), Text: "x", ClientID: "k"},
		// One person twice: by number and by JID, and by number and LID.
		{Group: &network.NewGroup{Name: groupName, Members: []network.Recipient{{Phone: "+" + aliceJID.User}, {UserID: aliceJID.String()}}}, Text: "x", ClientID: "k"},
		{Group: &network.NewGroup{Name: groupName, Members: []network.Recipient{{Phone: "+" + aliceJID.User}, {UserID: aliceLID.String()}}}, Text: "x", ClientID: "k"},
		// Him, by number or by LID.
		{Group: groupOf(groupName, aliceJID, selfJID), Text: "x", ClientID: "k"},
		{Group: &network.NewGroup{Name: groupName, Members: []network.Recipient{{Phone: "+" + aliceJID.User}, {UserID: selfLID.String()}}}, Text: "x", ClientID: "k"},
	}
	for i := range bad {
		if len(bad[i].Group.Members) == 0 {
			bad[i].Group.Members = membersOf(aliceJID, bobJID)
		}
		if _, _, err := r.w.SendToGroup(context.Background(), bad[i]); wire.KindOf(err) != wire.BadRequest {
			t.Errorf("SendToGroup(%q, %+v) = %v, want badRequest", bad[i].Group.Name, bad[i], err)
		}
	}
	if n := c.writes(); n != 0 {
		t.Errorf("a bad request reached WhatsApp: %d writes", n)
	}
	r.counts(network.WhatsAppNewGroupsPerDay, network.WhatsAppNewChatsPerDay)
	id, _ := r.sendToGroup(groupOf(ok25, aliceJID, bobJID), "invented hello", "client-invented-g13")
	r.waitState(id, network.SendSent)
	if creates := c.createsMade(); len(creates) != 1 || creates[0].Name != ok25 {
		t.Errorf("a 25-letter name was asked as %+v", creates)
	}
	// Spaces around a name are trimmed before it is counted and asked.
	id, _ = r.sendToGroup(groupOf("  "+ok25+" ", aliceJID, erinJID), "invented hello", "client-invented-g21")
	r.waitState(id, network.SendSent)
	if creates := c.createsMade(); len(creates) != 2 || creates[1].Name != ok25 {
		t.Errorf("a name with spaces around it was asked as %+v", creates)
	}
}

// A new group's job run without --new-groups (a row the start could not
// settle) fails unsupported and asks nothing.
func TestAGroupLeftWaitingIsNotMadeWithoutTheFlag(t *testing.T) {
	r := newRig(t, true)
	r.start()
	body, err := json.Marshal(sendRequest{Text: "invented hello", Kind: "text",
		Group: &groupRequest{Members: []string{aliceJID.String(), bobJID.String()}, Name: groupName}})
	if err != nil {
		t.Fatal(err)
	}
	if err := r.st.PutOutgoing(Name, store.Outgoing{ID: "3EB0F0000000000000077", ChatID: newGroupPrefix + "3EB0F0000000000000077",
		Kind: outMessage, Client: "client-invented-g14", MadeMs: base, Request: body}); err != nil {
		t.Fatal(err)
	}
	c := r.live()
	st := r.waitState("3EB0F0000000000000077", network.SendFailed)
	if st.Kind != wire.Unsupported {
		t.Errorf("the group left waiting is %+v, want failed unsupported", st)
	}
	if n := c.writes(); n != 0 {
		t.Errorf("%d writes without the flag", n)
	}
}

// A new group whose ask was kept but never answered (the helper stopped
// while WhatsApp was being asked) may have been made: after a restart it is
// unknown, and nothing is asked again.
func TestAGroupCutOffWhileAskedIsNeverAskedAgain(t *testing.T) {
	r := newRig(t, true)
	r.groups = true
	r.w.WithNewGroups()
	const id = "3EB0F0000000000000078"
	body, err := json.Marshal(sendRequest{Text: "invented hello", Kind: "text",
		Group: &groupRequest{Members: []string{aliceJID.String(), bobJID.String()}, Name: groupName}})
	if err != nil {
		t.Fatal(err)
	}
	if err := r.st.PutOutgoing(Name, store.Outgoing{ID: id, ChatID: newGroupPrefix + id, Kind: outMessage,
		Client: "client-invented-g19", MadeMs: base, Request: body, Message: []byte("invented built message")}); err != nil {
		t.Fatal(err)
	}
	c := r.live()
	r.waitState(id, network.SendUnknown)
	time.Sleep(20 * time.Millisecond)
	if n := c.writes(); n != 0 {
		t.Errorf("%d writes for a group asked before", n)
	}
	knowPeople(t, r)
	if again, _ := r.sendToGroup(groupOf(groupName, aliceJID, bobJID), "invented hello", "client-invented-g19"); again != id {
		t.Errorf("the repeat answered %q, want %q", again, id)
	}
	if n := c.writes(); n != 0 {
		t.Errorf("%d writes after the repeat", n)
	}
}

// neverAskedRow keeps a new group's send as a run that stopped before its
// turn leaves it: waiting for its group, its message never built.
func neverAskedRow(t *testing.T, r *rig, id, client string) {
	t.Helper()
	body, err := json.Marshal(sendRequest{Text: "invented hello", Kind: "text",
		Group: &groupRequest{Members: []string{aliceJID.String(), bobJID.String()}, Name: groupName}})
	if err != nil {
		t.Fatal(err)
	}
	if err := r.st.PutOutgoing(Name, store.Outgoing{ID: id, ChatID: newGroupPrefix + id, Kind: outMessage,
		Client: client, MadeMs: base, Request: body}); err != nil {
		t.Fatal(err)
	}
}

// I2: a new group an earlier run kept and never asked (the helper stopped
// inside its wait) is failed notConnected at the next start, before any
// connection, as Instagram's and LinkedIn's are: never made later (Pllum
// has shown it Not confirmed by then, and its count was taken on another
// day). Its counts are kept, and its key may start it again.
func TestAGroupNeverAskedIsFailedAtTheNextStart(t *testing.T) {
	r, _ := groupRig(t)
	const id = "3EB0F0000000000000079"
	if err := r.w.newChats.TakeGroup(); err != nil { // the earlier run's count
		t.Fatal(err)
	}
	neverAskedRow(t, r, id, "client-invented-i2")
	r.restart()
	if st := r.w.SendState(id); st.State != network.SendFailed || st.Kind != wire.NotConnected {
		t.Fatalf("at the start the group never asked is %+v, want failed notConnected", st)
	}
	r.counts(network.WhatsAppNewGroupsPerDay-1, network.WhatsAppNewChatsPerDay-1) // kept, not given back
	c := r.client()
	c.dispatch(&events.Connected{})
	c.dispatch(&events.OfflineSyncCompleted{})
	time.Sleep(30 * time.Millisecond)
	if n := c.writes(); n != 0 {
		t.Fatalf("%d writes on connecting: a group never asked was made later", n)
	}
	knowPeople(t, r)
	again, _ := r.sendToGroup(groupOf(groupName, aliceJID, bobJID), "invented hello", "client-invented-i2")
	if again == id {
		t.Fatalf("the key answered the failed send %q, want a new one", again)
	}
	r.waitState(again, network.SendSent)
	if n := len(c.createsMade()); n != 1 {
		t.Errorf("CreateGroup was asked %d times, want once for the new send", n)
	}
}

// The same holds for a never-asked group the start could not see (kept
// after it, as a store read that failed at the start leaves one): when its
// turn comes from the store rather than from this run's own SendToGroup,
// it is failed notConnected and nothing is asked.
func TestAGroupNeverAskedFromTheStoreIsNeverMade(t *testing.T) {
	r := newRig(t, true)
	r.groups = true
	r.w.WithNewGroups()
	r.start()
	const id = "3EB0F0000000000000080"
	neverAskedRow(t, r, id, "client-invented-i2b")
	c := r.live()
	knowPeople(t, r)
	if st := r.waitState(id, network.SendFailed); st.Kind != wire.NotConnected {
		t.Errorf("the group is %+v, want failed notConnected", st)
	}
	time.Sleep(20 * time.Millisecond)
	if n := c.writes(); n != 0 {
		t.Errorf("%d writes for a group never asked", n)
	}
}

func TestNewGroupLogsNothingPersonal(t *testing.T) {
	r, c := groupRig(t)
	c.with(func() { c.refuseAdd = map[string]int{erinJID.User: 403} })
	id, _ := r.sendToGroup(groupOf(groupName, aliceJID, bobJID), "invented hello", "client-invented-g15")
	r.waitState(id, network.SendSent)
	id, _ = r.sendToGroup(groupOf("Invented Other", aliceJID, erinJID), "invented hello", "client-invented-g16")
	r.waitState(id, network.SendSent)
	c.with(func() { c.createErr = &whatsmeow.IQError{Code: 403, Text: "forbidden"} })
	id, _ = r.sendToGroup(groupOf("Invented Third", bobJID, erinJID), "invented hello", "client-invented-g17")
	r.waitState(id, network.SendFailed)
	_, _, _ = r.w.SendToGroup(context.Background(), network.Outgoing{Group: groupOf(groupName, aliceJID, carolJID),
		Text: "invented hello", ClientID: "client-invented-g18"})
	_, _, _ = r.w.GroupWith(context.Background(), membersOf(aliceJID, frankJID))

	personal := []string{"s.whatsapp.net", "@lid", "@g.us", "Alice", "Bob", "Erin", "Example", "Invented", "invented hello"}
	check := func(what string, b []byte) {
		t.Helper()
		if sevenDigits.Match(b) {
			t.Errorf("%s holds a number: %s", what, b)
		}
		for _, p := range personal {
			if strings.Contains(string(b), p) {
				t.Errorf("%s holds %q: %s", what, p, b)
			}
		}
	}
	for _, ev := range r.log.All() {
		if ev["event"] == "state" {
			continue // carries his own chat's ID, as it always has
		}
		b, _ := json.Marshal(ev)
		check("an event", b)
	}
	if b, err := os.ReadFile(filepath.Join(r.dir, Name, diag.FileName)); err == nil {
		check("the diagnostics file", b)
	}
	for _, kind := range []wire.Kind{wire.DailyCap, wire.NewChatHold, wire.NotFound, wire.Unsupported, wire.BadRequest} {
		check("an error's text", []byte((&wire.Error{Kind: kind}).Error()))
	}
}
