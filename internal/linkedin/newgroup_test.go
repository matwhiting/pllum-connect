package linkedin

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"go.mau.fi/mautrix-linkedin/pkg/linkedingo"

	"github.com/matwhiting/pllum-connect/internal/network"
	"github.com/matwhiting/pllum-connect/internal/store"
	"github.com/matwhiting/pllum-connect/internal/wire"
)

// New groups' tests. Every ID, name and text here is invented.
//
// What the patched library asks (third_party/mautrix-linkedin,
// PLLUM-CHANGES.md change 5): NewGroupChat is one POST to the messaging
// API's createMessage, NewChat's request with every member in
// hostRecipientUrns, his text and the send's origin token, no title. It is
// tried once (WithoutRetry: DoRaw never loops on a network error or a 502
// to 504), the library's http.Client follows no redirect
// (checkHTTPRedirect answers http.ErrUseLastResponse), and Go's own
// transport re-sends a POST only when no byte of it was written (HTTP/1)
// or the server said it never processed it (HTTP/2 REFUSED_STREAM, or a
// GOAWAY naming streams after it). So the one request is all LinkedIn sees,
// and its only failure that proves nothing left the Mac is its connection
// never being made: the library's "failed to send request: %w" around
// http.Client's *url.Error around a *net.OpError "dial".

// carolID and daveID are two more invented members; crowdConv is a group
// with Alice, Bob, Carol, Dave and him, so all four are known, and no
// group holds exactly Bob and Carol.
const (
	carolID   = "ACoAAInventedCarol001"
	daveID    = "ACoAAInventedDave0001"
	crowdConv = 52
)

// newGroupConv is the conversation the fake's NewGroupChat answers with.
var newGroupConv = convURN(9002)

// groupRig is a live network whose store holds a group with Alice and
// Bob, Alice's one-to-one and a group with all four. chats gives it new
// chats, groups new groups, queue the history queue.
func groupRig(t *testing.T, chats, groups, queue bool) *rig {
	t.Helper()
	r := newRig(t)
	r.newChats, r.newGroups, r.queue = chats, groups, queue
	r.restart()
	r.live()
	self := store.Participant{ID: selfID, IsSelf: true}
	for _, c := range []store.ChatInfo{
		{ID: convURN(groupConv), Kind: "group", LastActivityMs: start.UnixMilli(),
			Participants: []store.Participant{{ID: aliceID, Name: "Alice Invented"}, {ID: bobID, Name: "Bob Invented"}, self}},
		{ID: convURN(aliceConv), Kind: "single", LastActivityMs: start.UnixMilli(),
			Participants: []store.Participant{{ID: aliceID, Name: "Alice Invented"}, self}},
		{ID: convURN(crowdConv), Kind: "group", LastActivityMs: start.UnixMilli(),
			Participants: []store.Participant{{ID: aliceID, Name: "Alice Invented"}, {ID: bobID, Name: "Bob Invented"},
				{ID: carolID, Name: "Carol Invented"}, {ID: daveID, Name: "Dave Invented"}, self}},
	} {
		if err := r.st.PutChat(Name, c); err != nil {
			t.Fatal(err)
		}
	}
	return r
}

// group is a new group of these members, by member ID.
func group(ids ...string) *network.NewGroup {
	g := &network.NewGroup{}
	for _, id := range ids {
		g.Members = append(g.Members, network.Recipient{UserID: id})
	}
	return g
}

// sendGroup sends text to the people ids name under key.
func (r *rig) sendGroup(text, key string, ids ...string) (id, chat string, err error) {
	return r.l.SendToGroup(context.Background(), network.Outgoing{Group: group(ids...), Text: text, ClientID: key})
}

func (r *rig) groupsLeft() int { return r.l.newChats.GroupsLeft() }

// heldFor is the kind and end of the new chats' hold, if one is kept.
func (r *rig) heldFor(key string) (wire.Kind, time.Time) {
	ms, kind, _ := strings.Cut(r.value(key), "\n")
	until, _ := strconv.ParseInt(ms, 10, 64)
	return wire.Kind(kind), time.UnixMilli(until)
}

// dialFailed is the patched library's error for a one-attempt request
// whose connection was never made.
func dialFailed() error {
	return fmt.Errorf("failed to send request: %w", &url.Error{Op: "Post", URL: "https://www.linkedin.invalid/",
		Err: &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}})
}

func TestLinkedInGroupNeedsTheFlags(t *testing.T) {
	for _, tc := range []struct {
		name          string
		chats, groups bool
	}{{"neither", false, false}, {"new chats only", true, false}, {"new groups without new chats", false, true}} {
		t.Run(tc.name, func(t *testing.T) {
			r := groupRig(t, tc.chats, tc.groups, false)
			n := len(r.f.callsNow())
			if _, _, err := r.sendGroup("invented hello", "key-1", bobID, carolID); wire.KindOf(err) != wire.Unsupported {
				t.Errorf("a new group gave %v, want unsupported", err)
			}
			if _, _, err := r.sendGroup("invented hello", "key-2", aliceID, bobID); wire.KindOf(err) != wire.Unsupported {
				t.Errorf("a group he has gave %v, want unsupported", err)
			}
			// Finding his group needs no flag, and asks nothing.
			chat, ok, err := r.l.GroupWith(context.Background(), group(bobID, aliceID).Members)
			if err != nil || !ok || chat != convURN(groupConv) {
				t.Errorf("groupWith Alice and Bob = %q %v %v, want their group", chat, ok, err)
			}
			if _, ok, err := r.l.GroupWith(context.Background(), group(bobID, carolID).Members); ok || err != nil {
				t.Errorf("groupWith Bob and Carol found %v %v, want none", ok, err)
			}
			r.idle()
			if got := r.f.namesSince(n); len(got) != 0 {
				t.Errorf("asked %v", got)
			}
		})
	}
}

// Review Focus 2: one request, his text, to exactly these people, under
// the send's own origin token; the group stored once LinkedIn answers.
func TestLinkedInGroupStartsOnceWithHisText(t *testing.T) {
	r := groupRig(t, true, true, false)
	n := len(r.f.callsNow())
	id, chat, err := r.sendGroup("invented group hello", "key-1", bobID, carolID)
	if err != nil {
		t.Fatalf("SendToGroup: %v", err)
	}
	if chat != "" {
		t.Errorf("a new group answered chat %q before LinkedIn took the message", chat)
	}
	st := r.sendSettled(id)
	if st.State != network.SendSent || st.ChatID != newGroupConv {
		t.Fatalf("the send is %+v, want sent in %s", st, newGroupConv)
	}
	if got := r.f.namesSince(n); strings.Join(got, ",") != "NewGroupChat" {
		t.Fatalf("asked %v, want NewGroupChat alone", got)
	}
	r.f.mu.Lock()
	ng := r.f.newGroups[0]
	r.f.mu.Unlock()
	if ng.text != "invented group hello" {
		t.Errorf("the group's text is %q", ng.text)
	}
	if token, _ := strings.CutPrefix(id, pendingPrefix); ng.token != token || token == "" {
		t.Errorf("the origin token is %q, want the send's own (%s)", ng.token, id)
	}
	if got := strings.Join(ng.participants, ","); got != "urn:li:fsd_profile:"+bobID+",urn:li:fsd_profile:"+carolID {
		t.Errorf("the participants are %s, want Bob's and Carol's profiles", got)
	}
	c := r.chat(newGroupConv)
	people := map[string]bool{}
	for _, p := range c.Participants {
		people[p.ID] = p.IsSelf
	}
	if c.Kind != "group" || len(people) != 3 || people[bobID] || people[carolID] || !people[selfID] {
		t.Errorf("the new group is %+v, want a group of Bob, Carol and him", c)
	}
	if lines := r.lines(newGroupConv); len(lines) != 1 || !lines[0].FromMe || lines[0].Text != "invented group hello" {
		t.Errorf("the group's lines are %+v", lines)
	}
	if got, ok, _ := r.l.GroupWith(context.Background(), group(carolID, bobID).Members); !ok || got != newGroupConv {
		t.Errorf("groupWith Bob and Carol after the send = %q %v", got, ok)
	}
	if r.groupsLeft() != 0 || r.left() != network.LinkedInNewChatsPerDay-1 {
		t.Errorf("left %d groups and %d new chats, want one of each counted", r.groupsLeft(), r.left())
	}
	// A repeat under the key is the same send, the group now named.
	m := len(r.f.callsNow())
	if id2, chat2, err := r.sendGroup("invented group hello", "key-1", carolID, bobID); err != nil || id2 != id || chat2 != newGroupConv {
		t.Errorf("the repeat answered %q %q %v, want %q %q", id2, chat2, err, id, newGroupConv)
	}
	r.idle()
	if got := r.f.namesSince(m); len(got) != 0 {
		t.Errorf("the repeat asked %v", got)
	}
	// The next send to the same people goes into the group, counted nowhere.
	next, chat3, err := r.sendGroup("invented again", "key-2", bobID, carolID)
	if err != nil || chat3 != newGroupConv {
		t.Fatalf("the next send answered %q %v", chat3, err)
	}
	if st := r.sendSettled(next); st.State != network.SendSent || st.ChatID != newGroupConv {
		t.Errorf("the next send is %+v", st)
	}
	if got := r.f.count("NewGroupChat"); got != 1 {
		t.Errorf("NewGroupChat was asked %d times, want once", got)
	}
	if sends := r.f.sendsNow(); len(sends) != 1 || sends[0].conv != newGroupConv {
		t.Errorf("the sends are %+v, want one into the new group", sends)
	}
}

func TestLinkedInExistingGroupIsAnOrdinarySend(t *testing.T) {
	r := groupRig(t, true, true, false)
	n := len(r.f.callsNow())
	id, chat, err := r.sendGroup("invented hello", "key-1", bobID, aliceID)
	if err != nil || chat != convURN(groupConv) {
		t.Fatalf("SendToGroup Alice and Bob answered %q %v, want their group", chat, err)
	}
	if st := r.sendSettled(id); st.State != network.SendSent || st.ChatID != convURN(groupConv) {
		t.Errorf("the send is %+v", st)
	}
	if got := r.f.namesSince(n); strings.Join(got, ",") != "SendMessage" {
		t.Errorf("asked %v, want the send alone", got)
	}
	if r.groupsLeft() != network.LinkedInNewGroupsPerDay || r.left() != network.LinkedInNewChatsPerDay {
		t.Errorf("left %d groups, %d new chats, want nothing counted", r.groupsLeft(), r.left())
	}
	// A repeat answers the same send; the key named a send to these people.
	if id2, chat2, err := r.sendGroup("invented hello", "key-1", aliceID, bobID); id2 != id || chat2 != convURN(groupConv) || err != nil {
		t.Errorf("the repeat answered %q %q %v", id2, chat2, err)
	}
	if _, _, err := r.sendGroup("invented hello", "key-1", bobID, carolID); wire.KindOf(err) != wire.BadRequest {
		t.Errorf("the key with other people gave %v, want badRequest", err)
	}
}

func TestLinkedInGroupMemberNoListingNamedAsksNothing(t *testing.T) {
	r := groupRig(t, true, true, false)
	n := len(r.f.callsNow())
	if _, _, err := r.sendGroup("invented hello", "key-1", bobID, "ACoAAInventedNobody01"); wire.KindOf(err) != wire.NotFound {
		t.Errorf("a member no listing named gave %v, want notFound", err)
	}
	eleven := []string{}
	for i := range 11 {
		eleven = append(eleven, fmt.Sprintf("ACoAAInventedMany%04d", i))
	}
	for i, o := range []network.Outgoing{
		{Group: group(bobID), Text: "x", ClientID: "k"},
		{Group: group(eleven...), Text: "x", ClientID: "k"},
		{Group: group(bobID, bobID), Text: "x", ClientID: "k"},
		{Group: group(bobID, selfID), Text: "x", ClientID: "k"},
		{Group: group(bobID, "urn:li:fsd_profile:"+carolID), Text: "x", ClientID: "k"},
		{Group: group(bobID, "invented.public.id"), Text: "x", ClientID: "k"},
		{Group: &network.NewGroup{Members: []network.Recipient{{UserID: bobID}, {Phone: "+10000000001"}}}, Text: "x", ClientID: "k"},
		{Group: &network.NewGroup{Members: group(bobID, carolID).Members, Name: "Invented Name"}, Text: "x", ClientID: "k"},
		{Group: group(bobID, carolID), Text: "x"},                    // no clientID (Ruling 7)
		{Group: group(bobID, carolID), Text: " \n\t", ClientID: "k"}, // only spaces (Ruling 7)
		{Group: group(bobID, carolID), File: "/invented/photo.jpg", ClientID: "k"},
		{Group: group(bobID, carolID), Text: "x", ReplyTo: msgURN(1), ClientID: "k"},
		{Group: group(bobID, carolID), Text: "x", ChatID: convURN(groupConv), ClientID: "k"},
		{Group: group(bobID, carolID), To: &network.Recipient{UserID: bobID}, Text: "x", ClientID: "k"},
		{Text: "x", ClientID: "k"},
	} {
		if _, _, err := r.l.SendToGroup(context.Background(), o); wire.KindOf(err) != wire.BadRequest {
			t.Errorf("case %d gave %v, want badRequest", i, err)
		}
	}
	r.idle()
	if got := r.f.namesSince(n); len(got) != 0 {
		t.Errorf("asked %v", got)
	}
	if r.groupsLeft() != network.LinkedInNewGroupsPerDay || r.left() != network.LinkedInNewChatsPerDay {
		t.Errorf("left %d groups, %d new chats, want nothing counted", r.groupsLeft(), r.left())
	}
}

func TestLinkedInGroupCapsAtOne(t *testing.T) {
	r := groupRig(t, true, true, false)
	id, _, err := r.sendGroup("invented hello", "key-1", bobID, carolID)
	if err != nil {
		t.Fatalf("the first group: %v", err)
	}
	r.sendSettled(id)
	n := len(r.f.callsNow())
	if _, _, err := r.sendGroup("invented hello", "key-2", carolID, daveID); wire.KindOf(err) != wire.DailyCap {
		t.Fatalf("the second group gave %v, want dailyCap", err)
	}
	// The group made still takes messages.
	if _, chat, err := r.sendGroup("invented again", "key-3", bobID, carolID); err != nil || chat != newGroupConv {
		t.Errorf("a send into the made group gave %q %v", chat, err)
	}
	r.idle()
	if got := r.f.namesSince(n); strings.Join(got, ",") != "SendMessage" {
		t.Errorf("past the cap LinkedIn was asked %v", got)
	}
	// The next local day starts over.
	r.clock.Advance(24 * time.Hour)
	r.f.newGroupAnswer = func([]string, string) (*linkedingo.MessageSentResponse, error) {
		return r.f.sentNow(convURN(9003), linkedingo.SendMessageBody{Text: "invented hello"}), nil
	}
	id, _, err = r.sendGroup("invented hello", "key-4", carolID, daveID)
	if err != nil {
		t.Fatalf("the next day's group: %v", err)
	}
	if st := r.sendSettled(id); st.State != network.SendSent {
		t.Errorf("the next day's group is %+v", st)
	}
	if got := r.f.count("NewGroupChat"); got != 2 {
		t.Errorf("NewGroupChat was asked %d times, want 2", got)
	}
}

// A group is one of the day's new chats too: once three new chats are
// made, no group starts.
func TestLinkedInGroupPastTheDaysNewChatsIsCapped(t *testing.T) {
	r := groupRig(t, true, true, false)
	for i, who := range []string{bobID, carolID, daveID} {
		r.f.newChatAnswer = func(string, string) (*linkedingo.MessageSentResponse, error) {
			return r.f.sentNow(convURN(9100+i), linkedingo.SendMessageBody{Text: "x"}), nil
		}
		id, _, err := r.sendTo(who, "invented hello", fmt.Sprintf("key-%d", i))
		if err != nil {
			t.Fatalf("new chat %d: %v", i, err)
		}
		r.sendSettled(id)
	}
	n := len(r.f.callsNow())
	if _, _, err := r.sendGroup("invented hello", "key-g", bobID, carolID); wire.KindOf(err) != wire.DailyCap {
		t.Errorf("a group past the day's new chats gave %v, want dailyCap", err)
	}
	if r.groupsLeft() != 1 {
		t.Errorf("%d groups left, want 1 (none counted)", r.groupsLeft())
	}
	r.idle()
	if got := r.f.namesSince(n); len(got) != 0 {
		t.Errorf("asked %v", got)
	}
}

func TestLinkedInGroupDuringAPauseAsksNothing(t *testing.T) {
	r := groupRig(t, true, true, false)
	r.l.pause.start()
	n := len(r.f.callsNow())
	if _, _, err := r.sendGroup("invented hello", "key-1", bobID, carolID); wire.KindOf(err) != wire.RateLimited {
		t.Errorf("a new group during a pause gave %v, want rateLimited", err)
	}
	r.idle()
	for _, name := range r.f.namesSince(n) {
		if name != "RealtimeDisconnect" {
			t.Errorf("%s was asked during the pause", name)
		}
	}
	if r.groupsLeft() != network.LinkedInNewGroupsPerDay || r.left() != network.LinkedInNewChatsPerDay {
		t.Errorf("left %d groups, %d new chats, want nothing counted", r.groupsLeft(), r.left())
	}
	if _, kept, _ := r.st.OutgoingClient(Name, "key-1"); kept {
		t.Errorf("a send was kept during the pause")
	}
}

// Review Focus 2: a 403 on a group (LinkedIn refusing someone who is not a
// connection) pauses LinkedIn as any 403 does, and holds new chats, new
// groups and the history queue a day.
func TestA403OnAGroupPausesAndHolds(t *testing.T) {
	r := groupRig(t, true, true, true)
	r.f.setErr("NewGroupChat", statusErr(403))
	pushed := r.clock.Now()
	id, _, err := r.sendGroup("invented hello", "key-1", bobID, carolID)
	if err != nil {
		t.Fatalf("SendToGroup: %v", err)
	}
	r.waitSend(id, network.SendFailed, wire.RateLimited)
	if _, blocked := r.l.pause.blocked(); !blocked {
		t.Fatal("a 403 on a group did not pause LinkedIn")
	}
	r.waitState(network.Offline, wire.RateLimited)
	for _, key := range []string{"nc.hold", "hq.hold"} {
		kind, until := r.heldFor(key)
		if kind != wire.RateLimited || until.Before(pushed.Add(24*time.Hour-time.Minute)) {
			t.Errorf("%s is %q, want a day ahead, rateLimited", key, r.value(key))
		}
	}
	if r.groupsLeft() != 0 || r.left() != 0 {
		t.Errorf("after the 403 %d groups and %d new chats are left, want 0", r.groupsLeft(), r.left())
	}
	n := len(r.f.callsNow())
	if id2, _, err := r.sendGroup("invented hello", "key-1", bobID, carolID); id2 != id || err != nil {
		t.Errorf("the repeat answered %q %v, want %q", id2, err, id)
	}
	r.idle()
	if got := r.f.namesSince(n); len(got) != 0 {
		t.Errorf("the repeat asked %v", got)
	}
	if got := r.f.count("NewGroupChat"); got != 1 {
		t.Errorf("NewGroupChat was asked %d times, want once", got)
	}
}

func TestA400OnAGroupIsRefusedAndHolds(t *testing.T) {
	for _, code := range []int{400, 404, 422} {
		r := groupRig(t, true, true, false)
		r.f.setErr("NewGroupChat", statusErr(code))
		id, _, err := r.sendGroup("invented hello", "key-1", bobID, carolID)
		if err != nil {
			t.Fatalf("SendToGroup: %v", err)
		}
		r.waitSend(id, network.SendFailed, wire.Refused)
		if _, blocked := r.l.pause.blocked(); blocked {
			t.Errorf("a %d paused LinkedIn", code)
		}
		if kind, _ := r.heldFor("nc.hold"); kind != wire.Refused {
			t.Errorf("after a %d the hold is %q, want refused", code, r.value("nc.hold"))
		}
		if _, ok, _ := r.st.Chat(Name, newGroupConv); ok {
			t.Errorf("a refused group was stored")
		}
		n := len(r.f.callsNow())
		if id2, _, err := r.sendGroup("invented hello", "key-1", bobID, carolID); id2 != id || err != nil {
			t.Errorf("the repeat answered %q %v, want %q", id2, err, id)
		}
		if _, _, err := r.sendGroup("invented hello", "key-2", bobID, carolID); wire.KindOf(err) != wire.NewChatHold {
			t.Errorf("a new key during the hold gave %v, want newChatHold", err)
		}
		r.idle()
		if got := r.f.namesSince(n); len(got) != 0 {
			t.Errorf("after the refusal LinkedIn was asked %v", got)
		}
	}
}

// Review Focus 2: anything that may have reached LinkedIn is unknown, and
// the one request is all LinkedIn ever sees, after a nudge, a repeat and a
// restart too.
func TestLinkedInGroupIsAskedOnce(t *testing.T) {
	reset := &net.OpError{Op: "read", Net: "tcp", Err: syscall.ECONNRESET}
	for name, answer := range map[string]func() (*linkedingo.MessageSentResponse, error){
		"a 502": func() (*linkedingo.MessageSentResponse, error) { return nil, statusErr(502) },
		"a 500": func() (*linkedingo.MessageSentResponse, error) { return nil, statusErr(500) },
		"a cut read": func() (*linkedingo.MessageSentResponse, error) {
			return nil, fmt.Errorf("failed to send request: %w", &url.Error{Op: "Post", Err: reset})
		},
		"a bare dial": func() (*linkedingo.MessageSentResponse, error) {
			return nil, &net.OpError{Op: "dial", Err: syscall.ECONNREFUSED}
		},
		"a proxy dial": func() (*linkedingo.MessageSentResponse, error) {
			return nil, fmt.Errorf("failed to send request: %w", &url.Error{Op: "Post", Err: &net.OpError{Op: "proxyconnect", Err: &net.OpError{Op: "dial", Err: syscall.ECONNREFUSED}}})
		},
		"a timeout": func() (*linkedingo.MessageSentResponse, error) { return nil, context.DeadlineExceeded },
		"no answer": func() (*linkedingo.MessageSentResponse, error) {
			return nil, errors.New("failed to decode response body: invented")
		},
		"no conversation": func() (*linkedingo.MessageSentResponse, error) {
			return &linkedingo.MessageSentResponse{}, nil
		},
	} {
		t.Run(name, func(t *testing.T) {
			r := groupRig(t, true, true, false)
			r.f.newGroupAnswer = func([]string, string) (*linkedingo.MessageSentResponse, error) { return answer() }
			id, _, err := r.sendGroup("invented hello", "key-1", bobID, carolID)
			if err != nil {
				t.Fatalf("SendToGroup: %v", err)
			}
			if st := r.sendSettled(id); st.State != network.SendUnknown || st.ChatID != "" {
				t.Errorf("%s on a group is %+v, want unknown", name, st)
			}
			if r.groupsLeft() != 0 {
				t.Errorf("%d groups left, want it counted", r.groupsLeft())
			}
			r.f.newGroupAnswer = nil
			r.l.Nudge()
			r.idle()
			if id2, _, err := r.sendGroup("invented hello", "key-1", bobID, carolID); id2 != id || err != nil {
				t.Errorf("the repeat answered %q %v, want %q", id2, err, id)
			}
			r.restart()
			r.live()
			if id2, _, err := r.sendGroup("invented hello", "key-1", bobID, carolID); id2 != id || err != nil {
				t.Errorf("the repeat after a restart answered %q %v, want %q", id2, err, id)
			}
			r.idle()
			if got := r.f.count("NewGroupChat"); got != 1 {
				t.Errorf("NewGroupChat was asked %d times, want once", got)
			}
			if _, ok, _ := r.st.Chat(Name, newGroupConv); ok {
				t.Errorf("a group was stored for an unclear answer")
			}
		})
	}
}

// A 401 ends the session; the group it answered may have been taken, so
// it is unknown, never asked again.
func TestA401OnALinkedInGroupIsUnknown(t *testing.T) {
	r := groupRig(t, true, true, false)
	r.f.setErr("NewGroupChat", statusErr(401))
	id, _, err := r.sendGroup("invented hello", "key-1", bobID, carolID)
	if err != nil {
		t.Fatalf("SendToGroup: %v", err)
	}
	if st := r.sendSettled(id); st.State != network.SendUnknown {
		t.Errorf("a 401 on a group is %+v, want unknown", st)
	}
	if id2, _, err := r.sendGroup("invented hello", "key-1", bobID, carolID); id2 != id || err != nil {
		t.Errorf("the repeat answered %q %v, want %q", id2, err, id)
	}
	if got := r.f.count("NewGroupChat"); got != 1 {
		t.Errorf("NewGroupChat was asked %d times, want once", got)
	}
}

// A group whose one connection was never made reached nobody: failed
// offline, nothing held, its counts given back, and its key may start it
// again.
func TestALinkedInGroupThatNeverLeftHoldsNothing(t *testing.T) {
	r := groupRig(t, true, true, false)
	r.f.failOnce("NewGroupChat", dialFailed())
	id, _, err := r.sendGroup("invented hello", "key-1", bobID, carolID)
	if err != nil {
		t.Fatalf("SendToGroup: %v", err)
	}
	r.waitSend(id, network.SendFailed, wire.Offline)
	if v := r.value("nc.hold"); v != "" {
		t.Errorf("a group that never left held new chats: %q", v)
	}
	if r.groupsLeft() != network.LinkedInNewGroupsPerDay || r.left() != network.LinkedInNewChatsPerDay {
		t.Errorf("left %d groups, %d new chats, want the counts given back", r.groupsLeft(), r.left())
	}
	id2, _, err := r.sendGroup("invented hello", "key-1", bobID, carolID)
	if err != nil || id2 == id {
		t.Fatalf("the key again answered %q %v, want a new send", id2, err)
	}
	if st := r.sendSettled(id2); st.State != network.SendSent || st.ChatID != newGroupConv {
		t.Errorf("the second try is %+v", st)
	}
	if got := r.f.count("NewGroupChat"); got != 2 {
		t.Errorf("NewGroupChat was asked %d times, want 2 (the first never connected)", got)
	}
}

// Two keys for the same new people kept before either job runs make one
// group: the second job finds it and sends into it, its counts given back.
func TestTwoKeysToTheSameNewPeopleMakeOneGroup(t *testing.T) {
	r := groupRig(t, true, true, false)
	r.l.newChats.GroupsPerDay = 2 // two kept on one day, to reach the job's own check
	release := make(chan struct{})
	r.f.newGroupAnswer = func(_ []string, text string) (*linkedingo.MessageSentResponse, error) {
		<-release
		return r.f.sentNow(newGroupConv, linkedingo.SendMessageBody{Text: text}), nil
	}
	id1, _, err := r.sendGroup("invented one", "key-1", bobID, carolID)
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, "the first group to be asked", func() bool { return r.f.count("NewGroupChat") == 1 })
	id2, _, err := r.sendGroup("invented two", "key-2", carolID, bobID)
	if err != nil {
		t.Fatal(err)
	}
	close(release)
	if st := r.sendSettled(id1); st.State != network.SendSent || st.ChatID != newGroupConv {
		t.Errorf("the first is %+v", st)
	}
	if st := r.sendSettled(id2); st.State != network.SendSent || st.ChatID != newGroupConv {
		t.Errorf("the second is %+v", st)
	}
	if got := r.f.count("NewGroupChat"); got != 1 {
		t.Errorf("NewGroupChat was asked %d times, want once", got)
	}
	if sends := r.f.sendsNow(); len(sends) != 1 || sends[0].conv != newGroupConv || sends[0].body.Text != "invented two" {
		t.Errorf("the sends are %+v, want the second into the group", sends)
	}
	if r.groupsLeft() != 1 {
		t.Errorf("%d groups left, want 1 (the second's given back)", r.groupsLeft())
	}
}

// Ruling 9: a group kept before a hold began asks nothing once its turn
// comes.
func TestAQueuedLinkedInGroupAfterARefusalAsksNothing(t *testing.T) {
	r := groupRig(t, true, true, false)
	r.l.newChats.GroupsPerDay = 2
	release := make(chan struct{})
	r.f.newGroupAnswer = func([]string, string) (*linkedingo.MessageSentResponse, error) {
		<-release
		return nil, statusErr(400)
	}
	id1, _, err := r.sendGroup("invented one", "key-1", bobID, carolID)
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, "the first group to be asked", func() bool { return r.f.count("NewGroupChat") == 1 })
	id2, _, err := r.sendGroup("invented two", "key-2", carolID, daveID)
	if err != nil {
		t.Fatal(err)
	}
	close(release)
	r.waitSend(id1, network.SendFailed, wire.Refused)
	r.waitSend(id2, network.SendFailed, wire.NewChatHold)
	if got := r.f.count("NewGroupChat"); got != 1 {
		t.Errorf("NewGroupChat was asked %d times, want once", got)
	}
	// The second's counts are given back (the hold leaves none to take).
	if _, groups, _ := strings.Cut(r.value("ng.day"), "\n"); groups != "1" {
		t.Errorf("the day's groups are %q, want 1", r.value("ng.day"))
	}
	if _, chats, _ := strings.Cut(r.value("nc.day"), "\n"); chats != "1" {
		t.Errorf("the day's new chats are %q, want 1", r.value("nc.day"))
	}
}

// A group kept by a run that stopped before its turn was never asked:
// failed at the next start, and its key may start it again. One that was
// being asked is unknown.
func TestALinkedInGroupNeverAskedIsFailedAtTheNextStart(t *testing.T) {
	r := groupRig(t, true, true, false)
	for _, row := range []struct {
		id, key string
		asked   bool
	}{{"li-pending:invented-token-1", "key-1", false}, {"li-pending:invented-token-2", "key-2", true}} {
		body := `{"text":"invented hello","originToken":"` + strings.TrimPrefix(row.id, pendingPrefix) +
			`","members":["` + bobID + `","` + carolID + `"],"newGroup":true}`
		if err := r.st.PutOutgoing(Name, store.Outgoing{ID: row.id, ChatID: newGroupPrefix + strings.TrimPrefix(row.id, pendingPrefix),
			Kind: outMessage, Client: row.key, MadeMs: start.UnixMilli(), Request: []byte(body)}); err != nil {
			t.Fatal(err)
		}
		if row.asked {
			if err := r.st.SetOutgoingMessage(Name, row.id, []byte(`{"groupAsked":true}`)); err != nil {
				t.Fatal(err)
			}
		}
	}
	r.restart()
	r.live()
	// notConnected, never refused: Pllum reads a group's refused as
	// LinkedIn saying no, and nothing reached LinkedIn.
	if st := r.l.SendState("li-pending:invented-token-1"); st.State != network.SendFailed || st.Kind != wire.NotConnected {
		t.Errorf("the group never asked is %+v, want failed notConnected", st)
	}
	if st := r.l.SendState("li-pending:invented-token-2"); st.State != network.SendUnknown {
		t.Errorf("the group being asked is %+v, want unknown", st)
	}
	if id, _, err := r.sendGroup("invented hello", "key-2", bobID, carolID); id != "li-pending:invented-token-2" || err != nil {
		t.Errorf("the asked group's key answered %q %v", id, err)
	}
	id, _, err := r.sendGroup("invented hello", "key-1", bobID, carolID)
	if err != nil || id == "li-pending:invented-token-1" {
		t.Fatalf("the never-asked group's key answered %q %v, want a new send", id, err)
	}
	if st := r.sendSettled(id); st.State != network.SendSent {
		t.Errorf("the new send is %+v", st)
	}
	if got := r.f.count("NewGroupChat"); got != 1 {
		t.Errorf("NewGroupChat was asked %d times, want once", got)
	}
}

// LinkedIn answering with a conversation the store holds as another chat:
// his line lands there, the chat is left as it is, and sendStatus names
// where it went (Pllum adopts only a group of these people).
func TestALinkedInGroupNeverRemakesAHeldChat(t *testing.T) {
	r := groupRig(t, true, true, false)
	r.f.newGroupAnswer = func(_ []string, text string) (*linkedingo.MessageSentResponse, error) {
		return r.f.sentNow(convURN(aliceConv), linkedingo.SendMessageBody{Text: text}), nil
	}
	id, _, err := r.sendGroup("invented hello", "key-1", bobID, carolID)
	if err != nil {
		t.Fatalf("SendToGroup: %v", err)
	}
	if st := r.sendSettled(id); st.State != network.SendSent || st.ChatID != convURN(aliceConv) {
		t.Fatalf("the send is %+v", st)
	}
	if c := r.chat(convURN(aliceConv)); c.Kind != "single" || len(c.Participants) != 2 {
		t.Errorf("Alice's one-to-one is now %+v", c)
	}
	if _, ok, _ := r.l.GroupWith(context.Background(), group(bobID, carolID).Members); ok {
		t.Errorf("groupWith found a group of Bob and Carol")
	}
}

// M2: once LinkedIn has answered, a store that can't say what the
// conversation it named is never makes it a group: it may be a one-to-one
// held already. The send is unknown (it went; its lines settle it), and the
// chat is left as it is.
func TestALinkedInGroupAnswerTheStoreCantReadStoresNoGroup(t *testing.T) {
	r := groupRig(t, true, true, false)
	raw, err := store.OpenDevice(filepath.Join(r.dir, "messages.db"), testKey)
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	// An invented failure: Alice's one-to-one's history_from_ms (which a
	// chat read scans and a chat write never touches) made unreadable while
	// LinkedIn answers naming it, so reading the answered conversation
	// fails and a write still would not.
	broken := false
	r.f.newGroupAnswer = func(_ []string, text string) (*linkedingo.MessageSentResponse, error) {
		if _, err := raw.Exec(`UPDATE chats SET history_from_ms = 'invented' WHERE chat_id = ?`, convURN(aliceConv)); err != nil {
			t.Error(err)
		} else {
			broken = true
		}
		return r.f.sentNow(convURN(aliceConv), linkedingo.SendMessageBody{Text: text}), nil
	}
	id, _, err := r.sendGroup("invented hello", "key-1", bobID, carolID)
	if err != nil {
		t.Fatalf("SendToGroup: %v", err)
	}
	st := r.sendSettled(id)
	if !broken {
		t.Fatal("the invented failure was not made")
	}
	if _, err := raw.Exec(`UPDATE chats SET history_from_ms = NULL WHERE chat_id = ?`, convURN(aliceConv)); err != nil {
		t.Fatal(err)
	}
	if st.State != network.SendUnknown {
		t.Errorf("the send is %+v, want unknown", st)
	}
	if c := r.chat(convURN(aliceConv)); c.Kind != "single" || len(c.Participants) != 2 {
		t.Errorf("Alice's one-to-one is now %+v", c)
	}
}

// The only new LinkedIn write is NewGroupChat, and a new one-to-one never
// asks it.
func TestANewOneToOneNeverAsksNewGroupChat(t *testing.T) {
	r := groupRig(t, true, true, false)
	id, _, err := r.sendTo(bobID, "invented hello", "key-1")
	if err != nil {
		t.Fatal(err)
	}
	r.sendSettled(id)
	if got := r.f.count("NewGroupChat"); got != 0 {
		t.Errorf("a new one-to-one asked NewGroupChat %d times", got)
	}
}

// A new group's job that finds its ask already begun (its mark kept)
// never asks again: unknown.
func TestALinkedInGroupMarkedAskedIsNeverAskedAgain(t *testing.T) {
	r := groupRig(t, true, true, false)
	id := pendingPrefix + "invented-token-3"
	body := `{"text":"invented hello","originToken":"invented-token-3","members":["` + bobID + `","` + carolID + `"],"newGroup":true}`
	if err := r.st.PutOutgoing(Name, store.Outgoing{ID: id, ChatID: newGroupPrefix + "invented-token-3", Kind: outMessage,
		Client: "key-1", MadeMs: start.UnixMilli(), Request: []byte(body)}); err != nil {
		t.Fatal(err)
	}
	if !r.l.markGroupAsked(id, true) {
		t.Fatal("the mark was not kept")
	}
	r.l.outbox.Enqueue(id)
	if st := r.sendSettled(id); st.State != network.SendUnknown {
		t.Errorf("a group marked asked is %+v, want unknown", st)
	}
	if got := r.f.count("NewGroupChat"); got != 0 {
		t.Errorf("NewGroupChat was asked %d times, want never", got)
	}
}

// askWhen asks nothing once may fails, after the run and the pause allow
// the request: ran is false and the error newChatHold.
func TestAskWhenAsksNothingOnceMayFails(t *testing.T) {
	r := groupRig(t, true, true, false)
	gen, _ := r.l.running()
	asked := false
	ran, raw, err := r.l.askWhen(context.Background(), gen, func() bool { return false }, func(context.Context) error {
		asked = true
		return nil
	})
	if ran || asked || raw != nil || wire.KindOf(err) != wire.NewChatHold {
		t.Errorf("askWhen with may false: ran %v, asked %v, raw %v, err %v", ran, asked, raw, err)
	}
	r.l.pause.start()
	mayAsked := false
	ran, _, err = r.l.askWhen(context.Background(), gen, func() bool { mayAsked = true; return true }, func(context.Context) error {
		asked = true
		return nil
	})
	if ran || asked || mayAsked || wire.KindOf(err) != wire.RateLimited {
		t.Errorf("askWhen during a pause: ran %v, asked %v, may read %v, err %v", ran, asked, mayAsked, err)
	}
}

// New chats and new groups refuse under any of LinkedIn's pushback holds,
// whichever feature wrote it and whether or not new chats were on then: a
// pushback met with nothing else on (which holds searches), the history
// queue's hold. A plain search refusal holds searches alone.
func TestLinkedInNewChatsHoldUnderAnyPushbackHold(t *testing.T) {
	plant := func(key string, kind wire.Kind) func(r *rig) {
		return func(r *rig) {
			r.keep(key, fmt.Sprintf("%d\n%s", r.clock.Now().Add(20*time.Hour).UnixMilli(), kind))
		}
	}
	for _, tc := range []struct {
		name string
		hold func(r *rig) // with new chats off
		held bool
	}{
		{"a pushback with nothing on", func(r *rig) { r.l.queuePushedBack(wire.RateLimited) }, true},
		{"the queue's hold", plant("hq.hold", wire.RateLimited), true},
		{"a search pushback's hold", plant("ps.hold", wire.RateLimited), true},
		{"a search refusal's hold", plant("ps.hold", wire.Refused), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := groupRig(t, false, false, false) // new chats off
			tc.hold(r)
			r.newChats, r.newGroups = true, true
			r.restart()
			r.live()
			if !tc.held {
				if r.l.newChats.Left() != network.LinkedInNewChatsPerDay || r.groupsLeft() != network.LinkedInNewGroupsPerDay {
					t.Errorf("%d new chats and %d groups left, want them untouched", r.l.newChats.Left(), r.groupsLeft())
				}
				return
			}
			if r.l.newChats.Left() != 0 || r.groupsLeft() != 0 {
				t.Errorf("%d new chats and %d groups left during the hold, want none", r.l.newChats.Left(), r.groupsLeft())
			}
			n := len(r.f.callsNow())
			if _, _, err := r.sendTo(bobID, "invented hello", "key-1"); wire.KindOf(err) != wire.NewChatHold {
				t.Errorf("a new chat during the hold gave %v, want newChatHold", err)
			}
			if _, _, err := r.sendGroup("invented hello", "key-2", bobID, carolID); wire.KindOf(err) != wire.NewChatHold {
				t.Errorf("a new group during the hold gave %v, want newChatHold", err)
			}
			r.idle()
			if got := r.f.namesSince(n); len(got) != 0 {
				t.Errorf("asked %v during the hold", got)
			}
		})
	}
}
