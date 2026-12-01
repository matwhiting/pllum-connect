package linkedin

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"go.mau.fi/mautrix-linkedin/pkg/linkedingo"

	"github.com/matwhiting/pllum-connect/internal/network"
	"github.com/matwhiting/pllum-connect/internal/store"
	"github.com/matwhiting/pllum-connect/internal/wire"
)

// New chats' tests. Every ID, name and text here is invented.

// groupConv is an invented group conversation with Alice, Bob and him (so
// Bob is known, with no one-to-one); aliceConv is Alice's one-to-one.
const (
	groupConv = 50
	aliceConv = 51
)

// newChatRig is a live network whose store holds a group with Alice and
// Bob and a one-to-one with Alice. on gives it new chats.
func newChatRig(t *testing.T, on, queue bool) *rig {
	t.Helper()
	r := newRig(t)
	if on || queue {
		r.newChats, r.queue = on, queue
		r.restart()
	}
	r.live()
	self := store.Participant{ID: selfID, IsSelf: true}
	for _, c := range []store.ChatInfo{
		{ID: convURN(groupConv), Kind: "group", LastActivityMs: start.UnixMilli(),
			Participants: []store.Participant{{ID: aliceID, Name: "Alice Invented"}, {ID: bobID, Name: "Bob Invented"}, self}},
		{ID: convURN(aliceConv), Kind: "single", LastActivityMs: start.UnixMilli(),
			Participants: []store.Participant{{ID: aliceID, Name: "Alice Invented"}, self}},
	} {
		if err := r.st.PutChat(Name, c); err != nil {
			t.Fatal(err)
		}
	}
	return r
}

// sendTo sends text to the member under key.
func (r *rig) sendTo(member, text, key string) (id, chat string, err error) {
	return r.l.SendTo(context.Background(), network.Outgoing{To: &network.Recipient{UserID: member}, Text: text, ClientID: key})
}

// sendSettled waits until the send id is no longer sending.
func (r *rig) sendSettled(id string) network.SendState {
	r.t.Helper()
	eventually(r.t, "the send to settle", func() bool { return r.l.SendState(id).State != network.SendSending })
	r.idle()
	return r.l.SendState(id)
}

func (r *rig) left() int { return r.l.newChats.Left() }

func TestNewChatNeedsTheFlag(t *testing.T) {
	r := newChatRig(t, false, false)
	n := len(r.f.callsNow())
	if _, _, err := r.sendTo(bobID, "invented hello", "key-1"); wire.KindOf(err) != wire.Unsupported {
		t.Errorf("send to a person without the flag gave %v, want unsupported", err)
	}
	if _, _, err := r.l.ChatWith(context.Background(), network.Recipient{UserID: aliceID}); wire.KindOf(err) != wire.Unsupported {
		t.Errorf("chatWith without the flag gave %v, want unsupported", err)
	}
	r.idle()
	if got := r.f.namesSince(n); len(got) != 0 {
		t.Errorf("asked %v without the flag", got)
	}
}

// Review Focus 2: LinkedIn's first message is his text, never "New chat",
// under the send's own origin token, to the one member, asked once.
func TestNewChatSendsHisTextNotNewChat(t *testing.T) {
	r := newChatRig(t, true, false)
	if _, ok, err := r.l.ChatWith(context.Background(), network.Recipient{UserID: bobID}); ok || err != nil {
		t.Fatalf("chatWith Bob before any chat: ok %v, err %v", ok, err)
	}
	n := len(r.f.callsNow())
	id, chat, err := r.sendTo(bobID, "invented first hello", "key-1")
	if err != nil {
		t.Fatalf("SendTo: %v", err)
	}
	if chat != "" {
		t.Errorf("a new chat answered chat %q before LinkedIn took the message", chat)
	}
	if st := r.sendSettled(id); st.State != network.SendSent {
		t.Fatalf("the send is %+v, want sent", st)
	}
	if got := r.f.namesSince(n); strings.Join(got, ",") != "NewChat" {
		t.Fatalf("asked %v, want NewChat alone", got)
	}
	r.f.mu.Lock()
	nc := r.f.newChats[len(r.f.newChats)-1]
	r.f.mu.Unlock()
	if nc.text != "invented first hello" || strings.Contains(nc.text, "New chat") {
		t.Errorf("the new chat's text is %q", nc.text)
	}
	if token, _ := strings.CutPrefix(id, pendingPrefix); nc.token != token || token == "" {
		t.Errorf("the origin token is %q, want the send's own (%s)", nc.token, id)
	}
	if nc.participant != "urn:li:fsd_profile:"+bobID {
		t.Errorf("the participant is %q, want Bob's profile", nc.participant)
	}
	newChat := convURN(9001)
	c := r.chat(newChat)
	people := map[string]bool{}
	for _, p := range c.Participants {
		people[p.ID] = p.IsSelf
	}
	if isSelf, ok := people[bobID]; c.Kind != "single" || len(people) != 2 || !ok || isSelf || !people[selfID] {
		t.Errorf("the new chat is %+v, want a one-to-one with Bob", c)
	}
	if lines := r.lines(newChat); len(lines) != 1 || !lines[0].FromMe || lines[0].Text != "invented first hello" {
		t.Errorf("the new chat's lines are %+v", lines)
	}
	if got, ok, _ := r.l.ChatWith(context.Background(), network.Recipient{UserID: bobID}); !ok || got != newChat {
		t.Errorf("chatWith Bob after the send = %q, %v", got, ok)
	}
	if left := r.left(); left != network.LinkedInNewChatsPerDay-1 {
		t.Errorf("left %d, want one new chat counted", left)
	}
	// A repeat under the key is the same send, the chat now named; the
	// next send to Bob is an ordinary send in it.
	m := len(r.f.callsNow())
	if id2, chat2, err := r.sendTo(bobID, "invented first hello", "key-1"); err != nil || id2 != id || chat2 != newChat {
		t.Errorf("the repeat answered %q %q %v, want %q %q", id2, chat2, err, id, newChat)
	}
	r.idle()
	if got := r.f.namesSince(m); len(got) != 0 {
		t.Errorf("the repeat asked %v", got)
	}
	next, chat3, err := r.sendTo(bobID, "invented again", "key-2")
	if err != nil || chat3 != newChat {
		t.Fatalf("the next send answered %q %v", chat3, err)
	}
	r.sendSettled(next)
	if got := r.f.count("NewChat"); got != 1 {
		t.Errorf("NewChat was asked %d times, want once", got)
	}
	if left := r.left(); left != network.LinkedInNewChatsPerDay-1 {
		t.Errorf("left %d after an ordinary send, want it uncounted", left)
	}
}

func TestLinkedInExistingChatIsAnOrdinarySend(t *testing.T) {
	r := newChatRig(t, true, false)
	n := len(r.f.callsNow())
	id, chat, err := r.sendTo(aliceID, "invented hello", "key-1")
	if err != nil || chat != convURN(aliceConv) {
		t.Fatalf("SendTo Alice answered %q %v, want her one-to-one", chat, err)
	}
	r.sendSettled(id)
	if got := r.f.namesSince(n); strings.Join(got, ",") != "SendMessage" {
		t.Errorf("asked %v, want the send alone", got)
	}
	if left := r.left(); left != network.LinkedInNewChatsPerDay {
		t.Errorf("left %d, want nothing counted", left)
	}
}

// Review Focus 2: a 502 is unknown and the one request is all LinkedIn ever
// sees, after a nudge, a repeat and a restart too.
func TestNewChatIsNeverRetried(t *testing.T) {
	r := newChatRig(t, true, false)
	r.f.setErr("NewChat", statusErr(502))
	id, _, err := r.sendTo(bobID, "invented hello", "key-1")
	if err != nil {
		t.Fatalf("SendTo: %v", err)
	}
	if st := r.sendSettled(id); st.State != network.SendUnknown {
		t.Errorf("a 502 on a new chat is %+v, want unknown", st)
	}
	r.f.setErr("NewChat", nil)
	r.l.Nudge()
	r.idle()
	if id2, _, err := r.sendTo(bobID, "invented hello", "key-1"); id2 != id || err != nil {
		t.Errorf("the repeat answered %q %v, want %q", id2, err, id)
	}
	r.restart()
	r.live()
	if id2, _, err := r.sendTo(bobID, "invented hello", "key-1"); id2 != id || err != nil {
		t.Errorf("the repeat after a restart answered %q %v, want %q", id2, err, id)
	}
	r.idle()
	if got := r.f.count("NewChat"); got != 1 {
		t.Errorf("NewChat was asked %d times, want once", got)
	}
	if _, ok, _ := r.st.Chat(Name, convURN(9001)); ok {
		t.Errorf("a chat was stored for an unclear new chat")
	}
}

func TestNewChatDuringAPauseAsksNothing(t *testing.T) {
	r := newChatRig(t, true, false)
	r.l.pause.start()
	n := len(r.f.callsNow())
	if _, _, err := r.sendTo(bobID, "invented hello", "key-1"); wire.KindOf(err) != wire.RateLimited {
		t.Errorf("a new chat during a pause gave %v, want rateLimited", err)
	}
	r.idle()
	for _, name := range r.f.namesSince(n) {
		if name != "RealtimeDisconnect" {
			t.Errorf("%s was asked during the pause", name)
		}
	}
	if left := r.left(); left != network.LinkedInNewChatsPerDay {
		t.Errorf("left %d, want nothing counted", left)
	}
}

// Review Focus 2: a 403 on a new chat (LinkedIn refusing a member who is
// not a connection) pauses LinkedIn as any 403 does, holds new chats a day
// and holds the history queue.
func TestA403OnANewChatPausesAndHolds(t *testing.T) {
	r := newChatRig(t, true, true)
	r.f.setErr("NewChat", statusErr(403))
	pushed := r.clock.Now()
	id, _, err := r.sendTo(bobID, "invented hello", "key-1")
	if err != nil {
		t.Fatalf("SendTo: %v", err)
	}
	r.waitSend(id, network.SendFailed, wire.RateLimited)
	if _, blocked := r.l.pause.blocked(); !blocked {
		t.Fatal("a 403 on a new chat did not pause LinkedIn")
	}
	r.waitState(network.Offline, wire.RateLimited)
	for _, key := range []string{"nc.hold", "hq.hold"} {
		ms, kind, _ := strings.Cut(r.value(key), "\n")
		until, _ := strconv.ParseInt(ms, 10, 64)
		if kind != string(wire.RateLimited) || time.UnixMilli(until).Before(pushed.Add(24*time.Hour-time.Minute)) {
			t.Errorf("%s is %q, want a day ahead, rateLimited", key, r.value(key))
		}
	}
	if left := r.left(); left != 0 {
		t.Errorf("after the 403 %d new chats are left, want 0", left)
	}
	if got := r.f.count("NewChat"); got != 1 {
		t.Errorf("NewChat was asked %d times, want once", got)
	}
}

func TestA400OnANewChatIsRefusedAndHolds(t *testing.T) {
	r := newChatRig(t, true, false)
	r.f.setErr("NewChat", statusErr(400))
	id, _, err := r.sendTo(bobID, "invented hello", "key-1")
	if err != nil {
		t.Fatalf("SendTo: %v", err)
	}
	r.waitSend(id, network.SendFailed, wire.Refused)
	if _, blocked := r.l.pause.blocked(); blocked {
		t.Error("a 400 paused LinkedIn")
	}
	if left := r.left(); left != 0 {
		t.Errorf("after a refusal %d new chats are left, want 0 (held)", left)
	}
	n := len(r.f.callsNow())
	if id2, _, err := r.sendTo(bobID, "invented hello", "key-1"); id2 != id || err != nil {
		t.Errorf("the repeat answered %q %v, want %q", id2, err, id)
	}
	r.idle()
	if got := r.f.namesSince(n); len(got) != 0 {
		t.Errorf("the repeat asked %v", got)
	}
}

func TestLinkedInCapsAtThree(t *testing.T) {
	r := newChatRig(t, true, false)
	people := []store.Participant{{ID: selfID, IsSelf: true}}
	for i := range 5 {
		people = append(people, store.Participant{ID: fmt.Sprintf("ACoAAInventedCap%05d", i)})
	}
	if err := r.st.PutChat(Name, store.ChatInfo{ID: convURN(60), Kind: "group", Participants: people}); err != nil {
		t.Fatal(err)
	}
	n := 0
	for i := range network.LinkedInNewChatsPerDay {
		id, _, err := r.sendTo(people[i+1].ID, "invented hello", fmt.Sprintf("key-%d", i))
		if err != nil {
			t.Fatalf("new chat %d: %v", i+1, err)
		}
		r.sendSettled(id)
		n++
	}
	m := len(r.f.callsNow())
	if _, _, err := r.sendTo(people[4].ID, "invented hello", "key-4"); wire.KindOf(err) != wire.DailyCap {
		t.Fatalf("the fourth new chat gave %v, want dailyCap", err)
	}
	r.idle()
	if got := r.f.namesSince(m); len(got) != 0 {
		t.Errorf("past the cap LinkedIn was asked %v", got)
	}
	if got := r.f.count("NewChat"); got != n {
		t.Errorf("NewChat was asked %d times, want %d", got, n)
	}
}

func TestLinkedInNewChatAsksNothingForAStranger(t *testing.T) {
	r := newChatRig(t, true, false)
	n := len(r.f.callsNow())
	for _, o := range []network.Outgoing{
		{To: &network.Recipient{UserID: "ACoAAInventedNobody01"}, Text: "x", ClientID: "key-1"}, // no listing named them
		{To: &network.Recipient{Phone: "+10000000001"}, Text: "x", ClientID: "key-2"},
		{To: &network.Recipient{UserID: "urn:li:fsd_profile:" + bobID}, Text: "x", ClientID: "key-3"},
		{To: &network.Recipient{UserID: "invented.public.id"}, Text: "x", ClientID: "key-4"},
		{To: &network.Recipient{UserID: bobID}, File: "/invented/photo.jpg", ClientID: "key-5"},
		{To: &network.Recipient{UserID: selfID}, Text: "x", ClientID: "key-6"},
	} {
		if _, _, err := r.l.SendTo(context.Background(), o); err == nil {
			t.Errorf("SendTo %+v was taken", o.To)
		}
	}
	r.idle()
	if got := r.f.namesSince(n); len(got) != 0 {
		t.Errorf("asked %v", got)
	}
	if left := r.left(); left != network.LinkedInNewChatsPerDay {
		t.Errorf("left %d, want nothing counted", left)
	}
}

// LinkedIn answering with a conversation the store holds as a group keeps
// the group as it is: his line lands in it, nothing is renamed or remade.
func TestANewChatNeverRemakesAHeldGroup(t *testing.T) {
	r := newChatRig(t, true, false)
	r.f.newChatAnswer = func(participant, text string) (*linkedingo.MessageSentResponse, error) {
		return r.f.sentNow(convURN(groupConv), linkedingo.SendMessageBody{Text: text}), nil
	}
	id, _, err := r.sendTo(bobID, "invented hello", "key-1")
	if err != nil {
		t.Fatalf("SendTo: %v", err)
	}
	if st := r.sendSettled(id); st.State != network.SendSent {
		t.Fatalf("the send is %+v, want sent", st)
	}
	if c := r.chat(convURN(groupConv)); c.Kind != "group" || len(c.Participants) != 3 {
		t.Errorf("the group is now %+v", c)
	}
}
