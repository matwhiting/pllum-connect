package instagram

import (
	"context"
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"go.mau.fi/mautrix-meta/pkg/instameow"
	"go.mau.fi/mautrix-meta/pkg/instameow/slidetypes"
	"go.mau.fi/mautrix-meta/pkg/messagix/httpclient"

	"github.com/matwhiting/pllum-connect/internal/network"
	"github.com/matwhiting/pllum-connect/internal/store"
	"github.com/matwhiting/pllum-connect/internal/wire"
)

// New chats' tests. Every ID, name and text here is invented.

const (
	bobChat   = "1000022" // a one-to-one with Bob would be keyed by his FBID
	bobThread = "340282366841710300000000000000022"
	bobLong   = "340282366841710300949128100000000022"
)

// withNewChats gives the harness's network new chats (--new-chats
// instagram).
func withNewChats(h *harness) { h.g.WithNewChats() }

// newChatHarness is a signed-in network with new chats whose inbox holds a
// one-to-one with Alice and a group with Alice and Bob (so Bob's FBID is
// known, and he has no one-to-one). FetchThreadID names a thread for Bob.
func newChatHarness(t *testing.T, opts ...func(*harness)) *harness {
	t.Helper()
	h := openHarness(t, t.TempDir()+"/connect", nil, opts...)
	h.m.mailbox = mailboxOf(false, threadWith(aliceFBI, aliceThread, alice(), start.Add(-time.Hour)), group(start.Add(-2*time.Hour)))
	h.m.threadIDs = func(key int64) (*instameow.ThreadIGIDs, error) {
		switch key {
		case aliceFBI:
			return &instameow.ThreadIGIDs{ShortID: aliceThread, LongID: aliceLong}, nil
		case bobFBID:
			return &instameow.ThreadIGIDs{ShortID: bobThread, LongID: bobLong}, nil
		}
		return nil, instameow.ErrThreadNotFound
	}
	h.login(validSession())
	_ = h.m.dispatch(&slidetypes.Connected{})
	return h
}

// sendTo sends text to the person with this Instagram ID under key.
func (h *harness) sendTo(igid, text, key string) (id, chat string, err error) {
	h.t.Helper()
	id, chat, err = h.g.SendTo(context.Background(), network.Outgoing{To: &network.Recipient{UserID: igid}, Text: text, ClientID: key})
	h.settle()
	return id, chat, err
}

func (h *harness) left() int { return h.g.newChats.Left() }

func TestInstagramNewChatNeedsTheFlag(t *testing.T) {
	h := newChatHarness(t) // no WithNewChats
	n := h.m.mark()
	if _, _, err := h.sendTo(bobIG, "invented hello", "client-invented-1"); wire.KindOf(err) != wire.Unsupported {
		t.Errorf("send to a person without the flag gave %v, want unsupported", err)
	}
	if _, _, err := h.g.ChatWith(context.Background(), network.Recipient{UserID: aliceIG}); wire.KindOf(err) != wire.Unsupported {
		t.Errorf("chatWith without the flag gave %v, want unsupported", err)
	}
	if got := h.m.namesSince(n); len(got) != 0 {
		t.Errorf("asked %v without the flag", got)
	}
	if _, ok, _ := h.st.Outgoing(Name, "otid:1"); ok {
		t.Errorf("a send was kept")
	}
}

func TestInstagramStartsOneThreadAndSendsOnce(t *testing.T) {
	h := newChatHarness(t, withNewChats)
	if _, ok, err := h.g.ChatWith(context.Background(), network.Recipient{UserID: bobIG}); ok || err != nil {
		t.Fatalf("chatWith Bob before any chat: ok %v, err %v", ok, err)
	}
	n := h.m.mark()
	id, chat, err := h.sendTo(bobIG, "invented first hello", "client-invented-1")
	if err != nil {
		t.Fatalf("SendTo: %v", err)
	}
	if chat != "" {
		t.Errorf("a new chat answered chat %q before Meta took the message", chat)
	}
	if got := h.m.namesSince(n); !reflect.DeepEqual(got, []string{"FetchThreadID", "SendMessage"}) {
		t.Fatalf("asked %v, want FetchThreadID then SendMessage", got)
	}
	if got := h.m.argsOf("FetchThreadID"); got[len(got)-1] != strconv.FormatInt(bobFBID, 10) {
		t.Errorf("FetchThreadID asked for %v, want Bob's FBID", got)
	}
	sends := h.m.argsOf("SendMessage")
	if want := otidOf(t, id) + " " + bobThread + "  invented first hello"; sends[len(sends)-1] != want {
		t.Errorf("the send was %q, want %q", sends[len(sends)-1], want)
	}
	gaps(t, h.m.requestsSince(n))
	if st := h.g.SendState(id); st.State != network.SendSent {
		t.Errorf("the send is %+v, want sent", st)
	}
	c := h.chat(bobChat)
	if c.Kind != "single" || !hasParticipant(c, bobIG) {
		t.Errorf("the new chat is %+v, want a one-to-one with Bob", c)
	}
	if _, ok := h.lines(bobChat)[sentID(otidOf(t, id))]; !ok {
		t.Errorf("his line was not stored in the new chat")
	}
	if got, ok, _ := h.g.ChatWith(context.Background(), network.Recipient{UserID: bobIG}); !ok || got != bobChat {
		t.Errorf("chatWith Bob after the send = %q, %v", got, ok)
	}
	if left := h.left(); left != network.InstagramNewChatsPerDay-1 {
		t.Errorf("left %d, want one new chat counted", left)
	}
	// A repeat under the key is the same send: nothing asked, the chat now
	// named.
	m := h.m.mark()
	id2, chat2, err := h.sendTo(bobIG, "invented first hello", "client-invented-1")
	if err != nil || id2 != id || chat2 != bobChat {
		t.Errorf("the repeat answered %q %q %v, want %q %q", id2, chat2, err, id, bobChat)
	}
	if got := h.m.namesSince(m); len(got) != 0 {
		t.Errorf("the repeat asked %v", got)
	}
}

// requestsSince are the requests (requests()) made since the n-th call.
func (m *fakeMeta) requestsSince(n int) []call {
	all := m.requests()
	m.mu.Lock()
	before := append([]call(nil), m.calls[:n]...)
	m.mu.Unlock()
	k := 0
	for _, c := range before {
		switch c.name {
		case "LoadIndex", "PaginateMailbox", "GetThread", "PaginateMessages", "FetchThreadID", "CreateGroup",
			"SendMessage", "SendMedia", "SendReaction", "MarkRead", "MarkReadValidation", "MuteThread", "Upload", "Download":
			k++
		}
	}
	return all[k:]
}

func hasParticipant(c store.Chat, id string) bool {
	for _, p := range c.Participants {
		if p.ID == id && !p.IsSelf {
			return true
		}
	}
	return false
}

func TestInstagramExistingThreadIsAnOrdinarySend(t *testing.T) {
	h := newChatHarness(t, withNewChats)
	h.send(network.Outgoing{Text: "invented earlier"}) // Alice's thread IDs are known from here on
	n := h.m.mark()
	id, chat, err := h.sendTo(aliceIG, "invented hello", "client-invented-2")
	if err != nil || chat != aliceChat {
		t.Fatalf("SendTo Alice answered %q %v, want her chat", chat, err)
	}
	if got := h.m.namesSince(n); !reflect.DeepEqual(got, []string{"SendMessage"}) {
		t.Errorf("asked %v, want the send alone", got)
	}
	if st := h.g.SendState(id); st.State != network.SendSent {
		t.Errorf("the send is %+v", st)
	}
	if left := h.left(); left != network.InstagramNewChatsPerDay {
		t.Errorf("left %d, want nothing counted", left)
	}
}

func TestInstagramCapsAtFive(t *testing.T) {
	h := openHarness(t, t.TempDir()+"/connect", nil, withNewChats)
	// A group of seven invented people, none with a one-to-one.
	g := group(start.Add(-time.Hour))
	g.Users = nil
	for i := range 7 {
		g.Users = append(g.Users, &slidetypes.User{InteropMessagingUserFBID: int64(2000001 + i), ID: fmt.Sprintf("1784000000000%04d", 101+i), Username: fmt.Sprintf("invented.%d", i)})
	}
	h.m.mailbox = mailboxOf(false, g)
	h.m.threadIDs = func(key int64) (*instameow.ThreadIGIDs, error) {
		return &instameow.ThreadIGIDs{ShortID: fmt.Sprintf("3402823668417103%d", key), LongID: fmt.Sprintf("3402823668417103009%d", key)}, nil
	}
	h.login(validSession())
	_ = h.m.dispatch(&slidetypes.Connected{})
	for i := range network.InstagramNewChatsPerDay {
		if _, _, err := h.sendTo(g.Users[i].ID, "invented hello", fmt.Sprintf("client-invented-%d", i)); err != nil {
			t.Fatalf("new chat %d: %v", i+1, err)
		}
	}
	n := h.m.mark()
	if _, _, err := h.sendTo(g.Users[5].ID, "invented hello", "client-invented-5"); wire.KindOf(err) != wire.DailyCap {
		t.Fatalf("the sixth new chat gave %v, want dailyCap", err)
	}
	if got := h.m.namesSince(n); len(got) != 0 {
		t.Errorf("past the cap the network was asked %v", got)
	}
	if got := h.m.count("SendMessage"); got != network.InstagramNewChatsPerDay {
		t.Errorf("%d messages sent, want %d", got, network.InstagramNewChatsPerDay)
	}
	// The next local day starts over.
	h.clock.Advance(24 * time.Hour)
	if _, _, err := h.sendTo(g.Users[5].ID, "invented hello", "client-invented-6"); err != nil {
		t.Errorf("a new chat the next day: %v", err)
	}
}

func TestAPushbackOnANewChatHoldsNewChatsAndTheQueue(t *testing.T) {
	peer := &holdRecorder{}
	h := newChatHarness(t, withNewChats, withQueue, func(h *harness) { h.g.HoldWith(peer) })
	h.m.setErr("FetchThreadID", httpclient.ErrCheckpointRequired)
	pushed := h.clock.Now()
	id, _, err := h.sendTo(bobIG, "invented hello", "client-invented-1")
	if err != nil {
		t.Fatalf("SendTo: %v", err)
	}
	if st := h.g.SendState(id); st.State != network.SendFailed || st.Kind != wire.Refused {
		t.Errorf("the send is %+v, want failed refused", st)
	}
	if got := h.m.count("SendMessage"); got != 0 {
		t.Errorf("%d messages sent after the checkpoint", got)
	}
	for _, key := range []string{"nc.hold", "hq.hold"} {
		v, _, _ := h.st.NetworkValue(Name, key)
		ms, kind, _ := strings.Cut(v, "\n")
		until, _ := strconv.ParseInt(ms, 10, 64)
		if kind != string(wire.Checkpoint) || time.UnixMilli(until).Before(pushed.Add(24*time.Hour-time.Minute)) {
			t.Errorf("%s is %q, want a day ahead, checkpoint", key, v)
		}
	}
	if got := peer.got(); len(got) == 0 || got[len(got)-1] != wire.Checkpoint {
		t.Errorf("Messenger's queue and new chats were held with %v, want a checkpoint", got)
	}
	// The checkpoint ended the run, so the next new chat is refused as a
	// checkpoint before it is counted; past that, the kept hold refuses it.
	n := h.m.mark()
	if _, _, err := h.g.SendTo(context.Background(), network.Outgoing{To: &network.Recipient{UserID: bobIG}, Text: "invented again", ClientID: "client-invented-2"}); err == nil {
		t.Errorf("a new chat after the checkpoint was taken")
	}
	if got := h.m.namesSince(n); len(got) != 0 {
		t.Errorf("a new chat after the checkpoint asked %v", got)
	}
	if left := h.left(); left != 0 {
		t.Errorf("after the checkpoint %d new chats are left, want 0 (held)", left)
	}
	if err := h.g.newChats.Take(); wire.KindOf(err) != wire.NewChatHold {
		t.Errorf("counting a new chat during the hold gave %v, want newChatHold", err)
	}

	// Messenger's pushback (HoldQueue) holds Instagram's new chats too.
	h2 := newChatHarness(t, withNewChats)
	h2.g.HoldQueue(wire.RateLimited)
	if left := h2.left(); left != 0 {
		t.Errorf("after Messenger's pushback %d new chats are left, want 0", left)
	}
}

func TestARefusedNewChatHoldsNewChats(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func(m *fakeMeta)
		sends int
	}{
		{"no thread", func(m *fakeMeta) {
			m.threadIDs = func(int64) (*instameow.ThreadIGIDs, error) { return nil, instameow.ErrThreadNotFound }
		}, 0},
		{"send refused", func(m *fakeMeta) { m.setErr("SendMessage", fmt.Errorf("%w %d", httpclient.ErrUnexpectedError, 400)) }, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newChatHarness(t, withNewChats)
			tc.setup(h.m)
			id, _, err := h.sendTo(bobIG, "invented hello", "client-invented-1")
			if err != nil {
				t.Fatalf("SendTo: %v", err)
			}
			if st := h.g.SendState(id); st.State != network.SendFailed || st.Kind != wire.Refused {
				t.Errorf("the send is %+v, want failed refused", st)
			}
			if got := h.m.count("SendMessage"); got != tc.sends {
				t.Errorf("%d sends asked, want %d", got, tc.sends)
			}
			if _, ok := h.st.ChatFor(Name, bobChat); ok {
				t.Errorf("a chat was stored for a refused new chat")
			}
			if left := h.left(); left != 0 {
				t.Errorf("after a refusal %d new chats are left, want none (held)", left)
			}
			// The repeat answers the failed send and asks nothing.
			n := h.m.mark()
			if id2, _, err := h.sendTo(bobIG, "invented hello", "client-invented-1"); id2 != id || err != nil {
				t.Errorf("the repeat answered %q %v, want %q", id2, err, id)
			}
			if got := h.m.namesSince(n); len(got) != 0 {
				t.Errorf("the repeat asked %v", got)
			}
		})
	}
}

func TestInstagramNewChatIsAskedOnce(t *testing.T) {
	h := newChatHarness(t, withNewChats)
	h.m.setErr("SendMessage", httpclient.ErrResponseReadFailed)
	id, _, err := h.sendTo(bobIG, "invented hello", "client-invented-1")
	if err != nil {
		t.Fatalf("SendTo: %v", err)
	}
	if st := h.g.SendState(id); st.State != network.SendUnknown {
		t.Errorf("an unclear new chat is %+v, want unknown", st)
	}
	h.m.setErr("SendMessage", nil)
	// Nothing sends it again: not a reconnect, not time, not a repeat.
	_ = h.m.dispatch(&slidetypes.Connected{})
	h.clock.Advance(time.Hour)
	h.g.Nudge()
	h.settle()
	if id2, _, err := h.sendTo(bobIG, "invented hello", "client-invented-1"); id2 != id || err != nil {
		t.Errorf("the repeat answered %q %v, want %q", id2, err, id)
	}
	if got := h.m.count("SendMessage"); got != 1 {
		t.Errorf("the message was asked %d times, want once", got)
	}
	if _, ok := h.st.ChatFor(Name, bobChat); ok {
		t.Errorf("a chat was stored for an unclear new chat")
	}
	// Its echo still settles it.
	m := textMsg("mid.$invented-echo-1", selfFBID, h.clock.Now(), "invented hello")
	m.OfflineThreadingID = otidOf(t, id)
	_ = h.m.dispatch(delta(bobThread, &slidetypes.NewMessageEvent{Message: m}))
	_ = h.g.SendState(id) // may or may not settle on an unplaced thread: never asked again either way
	if got := h.m.count("SendMessage"); got != 1 {
		t.Errorf("after the echo the message was asked %d times", got)
	}
}

func TestNoGroupOrSearchIsEverAsked(t *testing.T) {
	h := newChatHarness(t, withNewChats)
	if _, _, err := h.sendTo(bobIG, "invented hello", "client-invented-1"); err != nil {
		t.Fatal(err)
	}
	// A new one-to-one makes no group: CreateGroup is a new group's alone
	// (newgroup.go), and nothing can search or look a person up.
	for _, c := range h.m.requests() {
		for _, f := range []string{"CreateGroup", "SearchUsers", "GetUserForNewDM"} {
			if c.name == f {
				t.Errorf("asked %s", f)
			}
		}
	}
	// The client has SearchUsers for people search alone, which only
	// SearchPeople asks (TestOnlySearchPeopleAsksSearchUsers).
	forbidden := []string{"GetUserForNewDM", "EditGroupTitle"}
	for _, typ := range []reflect.Type{reflect.TypeFor[igClient](), reflect.TypeFor[igWriter]()} {
		for i := range typ.NumMethod() {
			name := typ.Method(i).Name
			for _, f := range forbidden {
				if name == f {
					t.Errorf("%s can ask %s", typ, name)
				}
			}
		}
	}
	// A phone, a file or a person no thread has listed asks nothing.
	n := h.m.mark()
	for _, m := range []network.Outgoing{
		{To: &network.Recipient{Phone: "+10000000001"}, Text: "x", ClientID: "client-invented-3"},
		{To: &network.Recipient{UserID: bobIG}, Text: "x", File: "/invented/photo.jpg", ClientID: "client-invented-4"},
		{To: &network.Recipient{UserID: "17840000000000777"}, Text: "x", ClientID: "client-invented-5"},
	} {
		if _, _, err := h.g.SendTo(context.Background(), m); err == nil {
			t.Errorf("SendTo %+v was taken", m.To)
		}
	}
	if got := h.m.namesSince(n); len(got) != 0 {
		t.Errorf("asked %v", got)
	}
}

// Review Focus 1: Meta naming, for Bob, a thread the store already holds
// as another chat (Alice's one-to-one, the group) sends nothing, and holds
// new chats a day.
func TestAThreadHeldAsAnotherChatIsNeverSentInto(t *testing.T) {
	for _, tc := range []struct{ name, thread, chat string }{
		{"another person's one-to-one", aliceThread, aliceChat},
		{"a group", groupChat, chatIDOf(groupKey)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newChatHarness(t, withNewChats)
			if placed, ok := h.g.chatOfThread(tc.thread); !ok || placed != tc.chat {
				t.Fatalf("the store holds thread %s as %q, %v; want %s", tc.thread, placed, ok, tc.chat)
			}
			h.m.threadIDs = func(int64) (*instameow.ThreadIGIDs, error) {
				return &instameow.ThreadIGIDs{ShortID: tc.thread, LongID: bobLong}, nil
			}
			n := h.m.mark()
			id, _, err := h.sendTo(bobIG, "invented hello", "client-invented-1")
			if err != nil {
				t.Fatalf("SendTo: %v", err)
			}
			if got := h.m.namesSince(n); !reflect.DeepEqual(got, []string{"FetchThreadID"}) {
				t.Errorf("asked %v, want FetchThreadID alone", got)
			}
			if st := h.g.SendState(id); st.State != network.SendFailed || st.Kind != wire.Refused {
				t.Errorf("the send is %+v, want failed refused", st)
			}
			if left := h.left(); left != 0 {
				t.Errorf("%d new chats left, want none (held)", left)
			}
			if _, ok := h.st.ChatFor(Name, bobChat); ok {
				t.Errorf("a chat was stored for Bob")
			}
			if placed, _ := h.g.chatOfThread(tc.thread); placed != tc.chat {
				t.Errorf("the thread now leads to %q, want %s still", placed, tc.chat)
			}
		})
	}
}

// Meta naming Bob's own one-to-one, held under a key of its own, makes the
// send an ordinary one into it: no second chat, nothing counted.
func TestAThreadHeldAsHisOwnOneToOneIsAnOrdinarySend(t *testing.T) {
	h := newChatHarness(t, withNewChats)
	const bobOld = "7700000000000009"
	if err := h.st.PutChat(Name, store.ChatInfo{ID: bobOld, Kind: "single",
		Participants: []store.Participant{{ID: bobIG, Name: "Bob Invented"}, {ID: selfIG, IsSelf: true}}}); err != nil {
		t.Fatal(err)
	}
	if err := h.st.PutNetworkValue(Name, "thread."+bobThread, bobOld); err != nil {
		t.Fatal(err)
	}
	id, _, err := h.sendTo(bobIG, "invented hello", "client-invented-1")
	if err != nil {
		t.Fatalf("SendTo: %v", err)
	}
	if st := h.g.SendState(id); st.State != network.SendSent {
		t.Fatalf("the send is %+v, want sent", st)
	}
	if _, ok := h.lines(bobOld)[sentID(otidOf(t, id))]; !ok {
		t.Errorf("his line is not in Bob's own one-to-one")
	}
	if c, ok, _ := h.st.Chat(Name, bobChat); ok && c.ID != bobOld {
		t.Errorf("a second chat %q was stored for Bob", c.ID)
	}
	if left := h.left(); left != network.InstagramNewChatsPerDay {
		t.Errorf("left %d, want the count given back", left)
	}
	if got, ok, _ := h.g.ChatWith(context.Background(), network.Recipient{UserID: bobIG}); !ok || got != bobOld {
		t.Errorf("chatWith Bob = %q, %v; want his own one-to-one", got, ok)
	}
	if id2, chat2, err := h.sendTo(bobIG, "invented hello", "client-invented-1"); id2 != id || chat2 != bobOld || err != nil {
		t.Errorf("the repeat answered %q %q %v", id2, chat2, err)
	}
}
