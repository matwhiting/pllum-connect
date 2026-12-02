package instagram

// New groups' tests. Every ID, name and text here is invented.
//
// What CreateGroup answers (Task 3, Step 3), read at mautrix-meta v0.2611.0.
// instameow.Client.CreateGroup (pkg/instameow/graphql.go) is one GraphQL
// mutation, useCreateOpenGroupThreadOffMsysMutation, taking
// slidetypes.CreateGroupRequest{RecipientFBIDs, OfflineThreadingID} and
// answering slidetypes.CreateGroupResponse, whose Data is
// xig_ig_direct_create_thread: ID, and Thread (as_ig_direct_thread, a
// FolderOnlyThread: ThreadKey, ID, ThreadSubtype, Folder, SystemFolder).
// igconnector's CreateGroup (pkg/igconnector/startchat.go) parses Data.ID
// as the group's thread key (its portal key, MakeFBPortalID) and passes the
// same Data.ID to GetThread as the thread's ID; its wrapChatInfo
// (pkg/igconnector/chatinfo.go) holds that a group's ThreadKey, in decimal,
// is its ID and its ThreadFBID. So:
//   - the thread key the store names the chat by is Data.ID (chatIDOf of
//     it);
//   - the IG thread ID sendText takes (SendTextRequest.IGThreadIGID: the
//     "short" ID, FetchThreadID's thread_fbid) is the same Data.ID.
// The answer carries the thread's ID, so a new group asks no FetchThreadID:
// its two requests are CreateGroup and the text send. Data.Thread's
// ThreadKey and ID, when Meta sends them, must agree with Data.ID; an
// answer where they don't (or with no Data.ID a thread key can be read
// from) is unreadable, and the group unknown.
//
// The create's OfflineThreadingID is its own (igconnector makes a new epoch
// ID for it), never the first message's.
//
// What the library may ask besides (fix round 1). The create's GraphQL doc
// has no NoRetry at v0.2611.0, so httpclient.makeRequest would POST it up
// to five more times after a 5xx, a 429 or a broken connection; writes.go's
// init marks it NoRetry, as it does the two send mutations, so each is one
// POST (TestTheSendMutationsAreAskedOnce). makeGraphQLRequest (instameow/
// graphql.go) is called with allowReload, so two library paths remain, as
// for every send: Meta's "please reload the page" answer (1357004) reloads
// the inbox (ReloadIndex, at most once per 15 minutes) and asks the create
// once more, outside the pace (Meta refused the first, so at most one group
// is made); and a "content unavailable" answer makes the library check the
// account's notices (checkAccountNotice, one request). Neither retries a
// create that may have been made. A new one-to-one's FetchThreadID (and a
// send into the group by chat ID, which reads its long thread ID once) is
// a read through httpclient.MakeRequest, which keeps the library's
// retries; it is not a GraphQL doc and can't be flagged.

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.mau.fi/mautrix-meta/pkg/instameow"
	"go.mau.fi/mautrix-meta/pkg/instameow/slidetypes"
	"go.mau.fi/mautrix-meta/pkg/messagix/httpclient"

	"github.com/matwhiting/pllum-connect/internal/network"
	"github.com/matwhiting/pllum-connect/internal/store"
	"github.com/matwhiting/pllum-connect/internal/wire"
)

// Two more invented people, known from a second group.
const (
	carolFBID int64 = 1000033
	carolIG         = "17840000000000033"
	daveFBID  int64 = 1000044
	daveIG          = "17840000000000044"

	crowdKey  = int64(7700000000000002)
	crowdChat = "7700000000000002"
)

func carol() *slidetypes.User {
	return &slidetypes.User{InteropMessagingUserFBID: carolFBID, ID: carolIG, Username: "carol.example"}
}

func dave() *slidetypes.User {
	return &slidetypes.User{InteropMessagingUserFBID: daveFBID, ID: daveIG, Username: "dave.example"}
}

// crowd is a group of Alice, Bob, Carol and Dave: the listing that names
// Carol and Dave.
func crowd(activity time.Time) *slidetypes.ThreadInfo {
	return &slidetypes.ThreadInfo{
		ID: crowdChat, ThreadFBID: crowdChat, ThreadKey: crowdKey, IsGroup: true, ThreadTitle: "Invented Crowd",
		Users: []*slidetypes.User{alice(), bob(), carol(), dave()}, Viewer: viewerUser(), ViewerID: selfIG,
		LastActivityTimestampMS: ms(activity),
	}
}

// withNewGroups gives the harness's network new chats and new groups
// (--new-chats instagram --new-groups instagram).
func withNewGroups(h *harness) {
	h.g.WithNewChats()
	h.g.WithNewGroups()
}

// groupHarness is a signed-in network whose inbox holds a one-to-one with
// Alice, the group of Alice and Bob, and the crowd (so Carol's and Dave's
// FBIDs are known). FetchThreadID names the held chats and the groups the
// fake makes.
func groupHarness(t *testing.T, opts ...func(*harness)) *harness {
	t.Helper()
	return groupHarnessIn(t, filepath.Join(t.TempDir(), "connect"), nil, opts...)
}

func groupHarnessIn(t *testing.T, dir string, m *fakeMeta, opts ...func(*harness)) *harness {
	t.Helper()
	h := openHarness(t, dir, m, opts...)
	h.m.mailbox = mailboxOf(false, threadWith(aliceFBI, aliceThread, alice(), start.Add(-time.Hour)),
		group(start.Add(-2*time.Hour)), crowd(start.Add(-3*time.Hour)))
	h.m.threadIDs = func(key int64) (*instameow.ThreadIGIDs, error) {
		switch {
		case key == aliceFBI:
			return &instameow.ThreadIGIDs{ShortID: aliceThread, LongID: aliceLong}, nil
		case key > 7700000000000000:
			return &instameow.ThreadIGIDs{ShortID: chatIDOf(key), LongID: "3402823668417103009491281" + chatIDOf(key)}, nil
		}
		return nil, instameow.ErrThreadNotFound
	}
	h.login(validSession())
	_ = h.m.dispatch(&slidetypes.Connected{})
	return h
}

// sendGroup sends text to these people (by Instagram ID) under key, and
// waits for it to go.
func (h *harness) sendGroup(text, key string, igids ...string) (id, chat string, err error) {
	h.t.Helper()
	id, chat, err = h.g.SendToGroup(context.Background(), groupOut(text, key, igids...))
	h.settle()
	return id, chat, err
}

func groupOut(text, key string, igids ...string) network.Outgoing {
	g := &network.NewGroup{}
	for _, id := range igids {
		g.Members = append(g.Members, network.Recipient{UserID: id})
	}
	return network.Outgoing{Group: g, Text: text, ClientID: key}
}

func (h *harness) groupsLeft() int { return h.g.newChats.GroupsLeft() }

func (h *harness) groupWith(igids ...string) (string, bool) {
	h.t.Helper()
	var members []network.Recipient
	for _, id := range igids {
		members = append(members, network.Recipient{UserID: id})
	}
	chat, ok, err := h.g.GroupWith(context.Background(), members)
	if err != nil {
		h.t.Fatalf("GroupWith: %v", err)
	}
	return chat, ok
}

func TestInstagramGroupNeedsTheFlags(t *testing.T) {
	for _, tc := range []struct {
		name string
		opts []func(*harness)
	}{
		{"neither", nil},
		{"new chats only", []func(*harness){withNewChats}},
		{"new groups without new chats", []func(*harness){func(h *harness) { h.g.WithNewGroups() }}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := groupHarness(t, tc.opts...)
			n := h.m.mark()
			for _, members := range [][]string{{bobIG, carolIG}, {aliceIG, bobIG}} {
				if _, _, err := h.sendGroup("invented hello", "client-invented-1", members...); wire.KindOf(err) != wire.Unsupported {
					t.Errorf("a group of %v gave %v, want unsupported", members, err)
				}
			}
			if got := h.m.namesSince(n); len(got) != 0 {
				t.Errorf("asked %v without the flags", got)
			}
			if id, _ := h.g.SendFor("client-invented-1"); id != "" {
				t.Errorf("a send was kept")
			}
			// --new-groups alone turns on no new chats either.
			if h.g.newChats == nil {
				if _, _, err := h.sendTo(bobIG, "invented hello", "client-invented-2"); wire.KindOf(err) != wire.Unsupported {
					t.Errorf("a new chat gave %v, want unsupported", err)
				}
			}
			// Finding his group needs no flag, and asks nothing.
			if chat, ok := h.groupWith(aliceIG, bobIG); !ok || chat != chatIDOf(groupKey) {
				t.Errorf("groupWith Alice and Bob = %q, %v; want the group", chat, ok)
			}
			if got := h.m.namesSince(n); len(got) != 0 {
				t.Errorf("groupWith asked %v", got)
			}
		})
	}
}

func TestInstagramGroupCreatesOnceAndSendsOnce(t *testing.T) {
	h := groupHarness(t, withNewGroups)
	if _, ok := h.groupWith(bobIG, carolIG); ok {
		t.Fatalf("a group of Bob and Carol is held before any was made")
	}
	n := h.m.mark()
	id, chat, err := h.sendGroup("invented first hello", "client-invented-1", bobIG, carolIG)
	if err != nil {
		t.Fatalf("SendToGroup: %v", err)
	}
	if chat != "" {
		t.Errorf("a new group answered chat %q before it was made", chat)
	}
	// Two requests: the group, then the text into the thread its answer
	// names. No FetchThreadID: the answer carries the thread's ID.
	if got := h.m.namesSince(n); !reflect.DeepEqual(got, []string{"CreateGroup", "SendMessage"}) {
		t.Fatalf("asked %v, want CreateGroup then SendMessage", got)
	}
	made := madeGroupChat(1)
	create := h.m.argsOf("CreateGroup")
	fbids, otid, _ := strings.Cut(create[0], " otid=")
	if fbids != "1000022,1000033" {
		t.Errorf("CreateGroup was asked for %q, want exactly Bob's and Carol's FBIDs", fbids)
	}
	if otid == "" || otid == otidOf(t, id) {
		t.Errorf("CreateGroup's threading ID is %q, want one of its own (the message's is %s)", otid, otidOf(t, id))
	}
	sends := h.m.argsOf("SendMessage")
	if want := otidOf(t, id) + " " + made + "  invented first hello"; sends[len(sends)-1] != want {
		t.Errorf("the send was %q, want %q", sends[len(sends)-1], want)
	}
	gaps(t, h.m.requestsSince(n))
	st := h.g.SendState(id)
	if st.State != network.SendSent || st.ChatID != made || st.NotAdded != 0 {
		t.Errorf("the send is %+v, want sent into %s", st, made)
	}
	c := h.chat(made)
	if c.Kind != "group" || !hasParticipant(c, bobIG) || !hasParticipant(c, carolIG) || len(c.Participants) != 3 {
		t.Errorf("the new group is %+v, want Bob, Carol and him", c)
	}
	if _, ok := h.lines(made)[sentID(otidOf(t, id))]; !ok {
		t.Errorf("his line was not stored in the new group")
	}
	if got, ok := h.groupWith(carolIG, bobIG); !ok || got != made {
		t.Errorf("groupWith Bob and Carol = %q, %v; want the new group", got, ok)
	}
	if left, groups := h.left(), h.groupsLeft(); left != network.InstagramNewChatsPerDay-1 || groups != network.InstagramNewGroupsPerDay-1 {
		t.Errorf("left %d new chats and %d groups, want one of each counted", left, groups)
	}
	// A repeat under the key is the same send: nothing asked, the group now
	// named.
	m := h.m.mark()
	if id2, chat2, err := h.sendGroup("invented first hello", "client-invented-1", bobIG, carolIG); err != nil || id2 != id || chat2 != made {
		t.Errorf("the repeat answered %q %q %v, want %q %q", id2, chat2, err, id, made)
	}
	if got := h.m.namesSince(m); len(got) != 0 {
		t.Errorf("the repeat asked %v", got)
	}
	// The next message to the same people goes into it, counted nowhere.
	id3, chat3, err := h.sendGroup("invented again", "client-invented-2", bobIG, carolIG)
	if err != nil || chat3 != made {
		t.Fatalf("the next send answered %q %v, want the new group", chat3, err)
	}
	if got := h.m.count("CreateGroup"); got != 1 {
		t.Errorf("CreateGroup asked %d times, want once", got)
	}
	if st := h.g.SendState(id3); st.State != network.SendSent || st.ChatID != made {
		t.Errorf("the next send is %+v", st)
	}
	if groups := h.groupsLeft(); groups != network.InstagramNewGroupsPerDay-1 {
		t.Errorf("left %d groups, want the next send counted nowhere", groups)
	}
}

func TestInstagramExistingGroupIsAnOrdinarySend(t *testing.T) {
	h := groupHarness(t, withNewGroups)
	n := h.m.mark()
	id, chat, err := h.sendGroup("invented hello", "client-invented-1", bobIG, aliceIG)
	if err != nil || chat != chatIDOf(groupKey) {
		t.Fatalf("SendToGroup Alice and Bob answered %q %v, want their group", chat, err)
	}
	got := h.m.namesSince(n)
	if len(got) == 0 || got[len(got)-1] != "SendMessage" || h.m.count("CreateGroup") != 0 {
		t.Errorf("asked %v, want only the send into the group (and its thread's IDs)", got)
	}
	sends := h.m.argsOf("SendMessage")
	if want := otidOf(t, id) + " " + groupChat + "  invented hello"; sends[len(sends)-1] != want {
		t.Errorf("the send was %q, want %q", sends[len(sends)-1], want)
	}
	if st := h.g.SendState(id); st.State != network.SendSent || st.ChatID != chatIDOf(groupKey) {
		t.Errorf("the send is %+v, want sent naming the group", st)
	}
	if left, groups := h.left(), h.groupsLeft(); left != network.InstagramNewChatsPerDay || groups != network.InstagramNewGroupsPerDay {
		t.Errorf("left %d new chats and %d groups, want nothing counted", left, groups)
	}
	m := h.m.mark()
	if id2, chat2, err := h.sendGroup("invented hello", "client-invented-1", bobIG, aliceIG); id2 != id || chat2 != chatIDOf(groupKey) || err != nil {
		t.Errorf("the repeat answered %q %q %v", id2, chat2, err)
	}
	if got := h.m.namesSince(m); len(got) != 0 {
		t.Errorf("the repeat asked %v", got)
	}
	// One more member is not that group.
	if _, ok := h.groupWith(aliceIG, bobIG, carolIG); ok {
		t.Errorf("groupWith Alice, Bob and Carol found a group")
	}
}

func TestInstagramGroupMemberNoListingNamedAsksNothing(t *testing.T) {
	h := groupHarness(t, withNewGroups)
	n := h.m.mark()
	if _, _, err := h.sendGroup("invented hello", "client-invented-1", bobIG, "17840000000000777"); wire.KindOf(err) != wire.NotFound {
		t.Errorf("a member no listing named gave %v, want notFound", err)
	}
	if got := h.m.namesSince(n); len(got) != 0 {
		t.Errorf("asked %v", got)
	}
	if id, _ := h.g.SendFor("client-invented-1"); id != "" {
		t.Errorf("a send was kept")
	}
	if left, groups := h.left(), h.groupsLeft(); left != network.InstagramNewChatsPerDay || groups != network.InstagramNewGroupsPerDay {
		t.Errorf("left %d new chats and %d groups, want nothing counted", left, groups)
	}
	// Bad requests ask nothing either.
	for name, m := range map[string]network.Outgoing{
		"a name":     func() network.Outgoing { o := groupOut("x", "k1", bobIG, carolIG); o.Group.Name = "Invented"; return o }(),
		"a phone":    {Group: &network.NewGroup{Members: []network.Recipient{{UserID: bobIG}, {Phone: "+10000000001"}}}, Text: "x", ClientID: "k2"},
		"him":        groupOut("x", "k3", bobIG, selfIG),
		"one person": groupOut("x", "k4", bobIG),
		"one twice":  groupOut("x", "k5", bobIG, bobIG),
		"no key":     groupOut("x", "", bobIG, carolIG),
		"spaces":     groupOut(" \n\t", "k6", bobIG, carolIG),
		"a file": func() network.Outgoing {
			o := groupOut("x", "k7", bobIG, carolIG)
			o.File = "/invented/photo.jpg"
			return o
		}(),
		"a reply": func() network.Outgoing {
			o := groupOut("x", "k8", bobIG, carolIG)
			o.ReplyTo = "mid.$invented"
			return o
		}(),
		"a chat too":      func() network.Outgoing { o := groupOut("x", "k9", bobIG, carolIG); o.ChatID = aliceChat; return o }(),
		"eleven people":   groupOut("x", "k10", "1", "2", "3", "4", "5", "6", "7", "8", "9", "10", "11"),
		"a group of none": {Group: nil, Text: "x", ClientID: "k11"},
	} {
		if _, _, err := h.g.SendToGroup(context.Background(), m); wire.KindOf(err) != wire.BadRequest {
			t.Errorf("%s gave %v, want badRequest", name, err)
		}
	}
	h.settle()
	if got := h.m.namesSince(n); len(got) != 0 {
		t.Errorf("bad requests asked %v", got)
	}
}

func TestInstagramGroupCapsAtTwo(t *testing.T) {
	h := groupHarness(t, withNewGroups)
	for i, members := range [][]string{{bobIG, carolIG}, {carolIG, daveIG}} {
		if _, _, err := h.sendGroup("invented hello", fmt.Sprintf("client-invented-%d", i), members...); err != nil {
			t.Fatalf("group %d: %v", i+1, err)
		}
	}
	n := h.m.mark()
	if _, _, err := h.sendGroup("invented hello", "client-invented-3", bobIG, daveIG); wire.KindOf(err) != wire.DailyCap {
		t.Fatalf("the third group gave %v, want dailyCap", err)
	}
	if got := h.m.namesSince(n); len(got) != 0 {
		t.Errorf("past the cap the network was asked %v", got)
	}
	if got := h.m.count("CreateGroup"); got != network.InstagramNewGroupsPerDay {
		t.Errorf("%d groups made, want %d", got, network.InstagramNewGroupsPerDay)
	}
	// A group already made still takes messages past the cap.
	if _, chat, err := h.sendGroup("invented again", "client-invented-4", bobIG, carolIG); err != nil || chat != madeGroupChat(1) {
		t.Errorf("a send into a made group past the cap answered %q %v", chat, err)
	}
	// The next local day starts over.
	h.clock.Advance(24 * time.Hour)
	if _, _, err := h.sendGroup("invented hello", "client-invented-5", bobIG, daveIG); err != nil {
		t.Errorf("a group the next day: %v", err)
	}

	// A group past the day's new chats is dailyCap too.
	h2 := groupHarness(t, withNewGroups)
	for range network.InstagramNewChatsPerDay {
		if err := h2.g.newChats.Take(); err != nil {
			t.Fatal(err)
		}
	}
	n = h2.m.mark()
	if _, _, err := h2.sendGroup("invented hello", "client-invented-1", bobIG, carolIG); wire.KindOf(err) != wire.DailyCap {
		t.Errorf("a group past the day's new chats gave %v, want dailyCap", err)
	}
	if got := h2.m.namesSince(n); len(got) != 0 {
		t.Errorf("asked %v", got)
	}
	if groups := h2.groupsLeft(); groups != network.InstagramNewGroupsPerDay {
		t.Errorf("left %d groups, want none counted", groups)
	}
}

// Review Focus 2: a pushback on a group, on its creation or on its first
// message, holds Instagram's new chats and groups and Messenger's (and both
// history queues), as every Meta pushback does.
func TestAPushbackOnAGroupHoldsBothMetaNetworks(t *testing.T) {
	for _, tc := range []struct {
		name, on string
		err      error
		kind     wire.Kind
		made     bool
	}{
		{"checkpoint on the group", "CreateGroup", httpclient.ErrCheckpointRequired, wire.Checkpoint, false},
		{"rate limit on the group", "CreateGroup", httpclient.ErrRateLimited, wire.RateLimited, false},
		{"checkpoint on its message", "SendMessage", httpclient.ErrCheckpointRequired, wire.Checkpoint, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			peer := &holdRecorder{}
			h := groupHarness(t, withNewGroups, withQueue, func(h *harness) { h.g.HoldWith(peer) })
			h.m.setErr(tc.on, tc.err)
			pushed := h.clock.Now()
			id, _, err := h.sendGroup("invented hello", "client-invented-1", bobIG, carolIG)
			if err != nil {
				t.Fatalf("SendToGroup: %v", err)
			}
			if st := h.g.SendState(id); st.State != network.SendFailed || st.Kind != wire.Refused {
				t.Errorf("the send is %+v, want failed refused", st)
			}
			if got := h.m.count("CreateGroup"); got != 1 {
				t.Errorf("CreateGroup asked %d times, want once", got)
			}
			for _, key := range []string{"nc.hold", "hq.hold"} {
				v, _, _ := h.st.NetworkValue(Name, key)
				ms, kind, _ := strings.Cut(v, "\n")
				until, _ := strconv.ParseInt(ms, 10, 64)
				if kind != string(tc.kind) || time.UnixMilli(until).Before(pushed.Add(24*time.Hour-time.Minute)) {
					t.Errorf("%s is %q, want a day ahead, %s", key, v, tc.kind)
				}
			}
			if got := peer.got(); len(got) == 0 || got[len(got)-1] != tc.kind {
				t.Errorf("Messenger's queue and new chats were held with %v, want %s", got, tc.kind)
			}
			if err := h.g.newChats.TakeGroup(); wire.KindOf(err) != wire.NewChatHold {
				t.Errorf("a group during the hold gave %v, want newChatHold", err)
			}
			if _, ok := h.groupWith(bobIG, carolIG); ok != tc.made {
				t.Errorf("the group is held %v, want %v", ok, tc.made)
			}
			if st := h.g.SendState(id); tc.made && st.ChatID != madeGroupChat(1) {
				t.Errorf("the send names chat %q, want the group made", st.ChatID)
			}
		})
	}

	// Messenger's pushback (HoldQueue) holds Instagram's groups too, and a
	// group asks nothing then.
	h := groupHarness(t, withNewGroups)
	h.g.HoldQueue(wire.RateLimited)
	n := h.m.mark()
	if _, _, err := h.sendGroup("invented hello", "client-invented-1", bobIG, carolIG); wire.KindOf(err) != wire.NewChatHold {
		t.Errorf("a group after Messenger's pushback gave %v, want newChatHold", err)
	}
	if got := h.m.namesSince(n); len(got) != 0 {
		t.Errorf("asked %v", got)
	}
}

// A refusal (Meta's no, not a pushback) fails the group refused and holds
// Instagram's new chats and groups a day; nothing reached Meta (a dial
// failure) holds nothing and gives the counts back.
func TestARefusedGroupHoldsAndAnUnsentOneDoesNot(t *testing.T) {
	h := groupHarness(t, withNewGroups)
	h.m.setErr("CreateGroup", fmt.Errorf("%w %d", httpclient.ErrUnexpectedError, 400))
	id, _, err := h.sendGroup("invented hello", "client-invented-1", bobIG, carolIG)
	if err != nil {
		t.Fatalf("SendToGroup: %v", err)
	}
	if st := h.g.SendState(id); st.State != network.SendFailed || st.Kind != wire.Refused || st.ChatID != "" {
		t.Errorf("the send is %+v, want failed refused, no chat", st)
	}
	if got := h.m.count("SendMessage"); got != 0 {
		t.Errorf("%d messages sent for a refused group", got)
	}
	if left := h.left(); left != 0 {
		t.Errorf("%d new chats left after a refusal, want none (held)", left)
	}
	n := h.m.mark()
	if id2, _, err := h.sendGroup("invented hello", "client-invented-1", bobIG, carolIG); id2 != id || err != nil {
		t.Errorf("the repeat answered %q %v, want %q", id2, err, id)
	}
	if got := h.m.namesSince(n); len(got) != 0 {
		t.Errorf("the repeat asked %v", got)
	}

	h2 := groupHarness(t, withNewGroups)
	h2.m.setErr("CreateGroup", dialFailed())
	id, _, err = h2.sendGroup("invented hello", "client-invented-1", bobIG, carolIG)
	if err != nil {
		t.Fatalf("SendToGroup: %v", err)
	}
	if st := h2.g.SendState(id); st.State != network.SendFailed || st.Kind != wire.Offline {
		t.Errorf("a group that never reached Meta is %+v, want failed offline", st)
	}
	if left, groups := h2.left(), h2.groupsLeft(); left != network.InstagramNewChatsPerDay || groups != network.InstagramNewGroupsPerDay {
		t.Errorf("left %d new chats and %d groups, want the counts given back and no hold", left, groups)
	}
	// Nothing was asked, so the key makes a new send once Meta is there.
	h2.m.setErr("CreateGroup", nil)
	id2, _, err := h2.sendGroup("invented hello", "client-invented-1", bobIG, carolIG)
	if err != nil || id2 == id {
		t.Fatalf("the try again answered %q %v, want a new send", id2, err)
	}
	if st := h2.g.SendState(id2); st.State != network.SendSent || st.ChatID != madeGroupChat(2) {
		t.Errorf("the try again is %+v, want sent into the group", st)
	}
}

func TestInstagramGroupIsAskedOnce(t *testing.T) {
	unreadable := func(f func(r *slidetypes.CreateGroupResponse)) func(*slidetypes.CreateGroupRequest) (*slidetypes.CreateGroupResponse, error) {
		return func(*slidetypes.CreateGroupRequest) (*slidetypes.CreateGroupResponse, error) {
			r := &slidetypes.CreateGroupResponse{}
			r.Data.ID = madeGroupChat(1)
			r.Data.Thread = &slidetypes.FolderOnlyThread{ThreadKey: r.Data.ID, ID: r.Data.ID}
			f(r)
			return r, nil
		}
	}
	for _, tc := range []struct {
		name  string
		setup func(m *fakeMeta)
	}{
		{"no answer read", func(m *fakeMeta) { m.setErr("CreateGroup", httpclient.ErrResponseReadFailed) }},
		{"a 5xx", func(m *fakeMeta) { m.setErr("CreateGroup", fmt.Errorf("%w %d", httpclient.ErrUnexpectedError, 502)) }},
		{"no thread named", func(m *fakeMeta) {
			m.createGroup = unreadable(func(r *slidetypes.CreateGroupResponse) { r.Data.ID, r.Data.Thread = "", nil })
		}},
		{"a thread not a key", func(m *fakeMeta) {
			m.createGroup = unreadable(func(r *slidetypes.CreateGroupResponse) { r.Data.ID = "invented-thread" })
		}},
		{"two threads named", func(m *fakeMeta) {
			m.createGroup = unreadable(func(r *slidetypes.CreateGroupResponse) { r.Data.Thread.ThreadKey = madeGroupChat(9) })
		}},
		{"no answer at all", func(m *fakeMeta) {
			m.createGroup = func(*slidetypes.CreateGroupRequest) (*slidetypes.CreateGroupResponse, error) { return nil, nil }
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "connect")
			h := groupHarnessIn(t, dir, nil, withNewGroups)
			tc.setup(h.m)
			id, _, err := h.sendGroup("invented hello", "client-invented-1", bobIG, carolIG)
			if err != nil {
				t.Fatalf("SendToGroup: %v", err)
			}
			if st := h.g.SendState(id); st.State != network.SendUnknown {
				t.Errorf("an unclear group is %+v, want unknown", st)
			}
			if got := h.m.count("SendMessage"); got != 0 {
				t.Errorf("%d messages sent into an unclear group", got)
			}
			if groups := h.groupsLeft(); groups != network.InstagramNewGroupsPerDay-1 {
				t.Errorf("left %d groups, want it counted", groups)
			}
			if left := h.left(); left != network.InstagramNewChatsPerDay-1 {
				t.Errorf("left %d new chats, want no hold", left)
			}
			h.m.setErr("CreateGroup", nil)
			h.m.createGroup = nil
			// Nothing asks it again: not a reconnect, not time, not a repeat,
			// not a restart.
			_ = h.m.dispatch(&slidetypes.Connected{})
			h.clock.Advance(time.Hour)
			h.g.Nudge()
			h.settle()
			if id2, _, err := h.sendGroup("invented hello", "client-invented-1", bobIG, carolIG); id2 != id || err != nil {
				t.Errorf("the repeat answered %q %v, want %q", id2, err, id)
			}
			m := h.m
			h.close()
			h2 := openHarness(t, dir, m, withNewGroups)
			h2.login(validSession())
			if id2, _, err := h2.sendGroup("invented hello", "client-invented-1", bobIG, carolIG); id2 != id || err != nil {
				t.Errorf("the repeat after a restart answered %q %v, want %q", id2, err, id)
			}
			if st := h2.g.SendState(id); st.State != network.SendUnknown {
				t.Errorf("after a restart the group is %+v, want unknown", st)
			}
			if got := m.count("CreateGroup"); got != 1 {
				t.Errorf("the group was asked %d times, want once", got)
			}
		})
	}
}

func TestInstagramGroupNeverRenamesOrSearches(t *testing.T) {
	h := groupHarness(t, withNewGroups)
	n := h.m.mark()
	if _, _, err := h.sendGroup("invented hello", "client-invented-1", bobIG, carolIG); err != nil {
		t.Fatal(err)
	}
	for _, c := range h.m.requestsSince(n) {
		switch c.name {
		case "CreateGroup", "SendMessage":
		default:
			t.Errorf("a new group asked %s", c.name)
		}
	}
	// SearchUsers is the client's for people search alone
	// (TestOnlySearchPeopleAsksSearchUsers); a group never asks it (above).
	forbidden := []string{"EditGroupTitle", "GetUserForNewDM", "AddParticipants", "RemoveParticipant", "LeaveThread"}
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
	if _, ok := reflect.TypeFor[igWriter]().MethodByName("CreateGroup"); ok {
		t.Errorf("igWriter can make a group: only a new group's job (the client's CreateGroup) may")
	}
}

// Ruling 3: a first message that fails leaves the group Meta made, stored
// and named, and trying again goes into that group, never a second one.
func TestAFailedMessageLeavesItsGroup(t *testing.T) {
	h := groupHarness(t, withNewGroups)
	h.m.setErr("SendMessage", fmt.Errorf("%w %d", httpclient.ErrUnexpectedError, 400))
	id, _, err := h.sendGroup("invented hello", "client-invented-1", bobIG, carolIG)
	if err != nil {
		t.Fatalf("SendToGroup: %v", err)
	}
	made := madeGroupChat(1)
	if st := h.g.SendState(id); st.State != network.SendFailed || st.Kind != wire.Refused || st.ChatID != made {
		t.Errorf("the send is %+v, want failed refused naming the group", st)
	}
	if c := h.chat(made); c.Kind != "group" || !hasParticipant(c, bobIG) || !hasParticipant(c, carolIG) {
		t.Errorf("the group is %+v", c)
	}
	if left := h.left(); left != 0 {
		t.Errorf("%d new chats left after a refused first message, want none (held)", left)
	}
	n := h.m.mark()
	if id2, chat2, err := h.sendGroup("invented hello", "client-invented-1", bobIG, carolIG); id2 != id || chat2 != made || err != nil {
		t.Errorf("the repeat answered %q %q %v, want %q %q", id2, chat2, err, id, made)
	}
	if got := h.m.namesSince(n); len(got) != 0 {
		t.Errorf("the repeat asked %v", got)
	}
	// Try again: a send into the group by its chat ID, under the same key.
	h.m.setErr("SendMessage", nil)
	id3, err := h.g.Send(context.Background(), network.Outgoing{ChatID: made, Text: "invented hello", ClientID: "client-invented-1"})
	if err != nil {
		t.Fatalf("Send into the group: %v", err)
	}
	h.settle()
	if st := h.g.SendState(id3); st.State != network.SendSent {
		t.Errorf("the try again is %+v, want sent", st)
	}
	if _, ok := h.lines(made)[sentID(otidOf(t, id3))]; !ok {
		t.Errorf("the try again's line is not in the group")
	}
	// A new key to the same people finds that group too.
	if _, chat, err := h.sendGroup("invented more", "client-invented-2", bobIG, carolIG); chat != made || err != nil {
		t.Errorf("a send to the same people answered %q %v, want the group", chat, err)
	}
	if got := h.m.count("CreateGroup"); got != 1 {
		t.Errorf("CreateGroup asked %d times, want once", got)
	}
}

// Review Focus 3: two keys to the same new people, the second kept while
// the first is being made, make one group; the second goes into it, its
// counts given back.
func TestTwoKeysToTheSameNewPeopleMakeOneGroup(t *testing.T) {
	h := groupHarness(t, withNewGroups)
	release := h.holdFirst("CreateGroup")
	first, _, err := h.g.SendToGroup(context.Background(), groupOut("invented one", "client-invented-1", bobIG, carolIG))
	if err != nil {
		t.Fatal(err)
	}
	h.waitFor("CreateGroup")
	second, _, err := h.g.SendToGroup(context.Background(), groupOut("invented two", "client-invented-2", carolIG, bobIG))
	if err != nil {
		t.Fatal(err)
	}
	release()
	h.settle()
	made := madeGroupChat(1)
	if got := h.m.count("CreateGroup"); got != 1 {
		t.Errorf("CreateGroup asked %d times, want once", got)
	}
	for _, id := range []string{first, second} {
		if st := h.g.SendState(id); st.State != network.SendSent || st.ChatID != made {
			t.Errorf("send %s is %+v, want sent into %s", id, st, made)
		}
	}
	if groups, left := h.groupsLeft(), h.left(); groups != network.InstagramNewGroupsPerDay-1 || left != network.InstagramNewChatsPerDay-1 {
		t.Errorf("left %d groups and %d new chats, want one group counted", groups, left)
	}
}

// Ruling 9: a group kept before a refusal asks nothing once its turn comes.
func TestAQueuedGroupAfterARefusalAsksNothing(t *testing.T) {
	h := groupHarness(t, withNewGroups)
	h.m.setErr("CreateGroup", fmt.Errorf("%w %d", httpclient.ErrUnexpectedError, 400))
	release := h.holdFirst("CreateGroup")
	first, _, err := h.g.SendToGroup(context.Background(), groupOut("invented one", "client-invented-1", bobIG, carolIG))
	if err != nil {
		t.Fatal(err)
	}
	h.waitFor("CreateGroup")
	second, _, err := h.g.SendToGroup(context.Background(), groupOut("invented two", "client-invented-2", carolIG, daveIG))
	if err != nil {
		t.Fatal(err)
	}
	release()
	h.settle()
	if got := h.m.count("CreateGroup"); got != 1 {
		t.Errorf("CreateGroup asked %d times, want once", got)
	}
	if st := h.g.SendState(first); st.State != network.SendFailed || st.Kind != wire.Refused {
		t.Errorf("the first is %+v, want refused", st)
	}
	if st := h.g.SendState(second); st.State != network.SendFailed || st.Kind != wire.NewChatHold {
		t.Errorf("the second is %+v, want failed newChatHold", st)
	}
	v, _, _ := h.st.NetworkValue(Name, "ng.day")
	if _, count, _ := strings.Cut(v, "\n"); count != "1" {
		t.Errorf("ng.day is %q, want the second's count given back", v)
	}
}

// A Meta answer naming a thread the store holds as another chat (a
// one-to-one, or a group with someone else in it) is never sent into.
func TestAGroupAnswerNamingAnotherChatIsNeverSentInto(t *testing.T) {
	for _, tc := range []struct{ name, thread string }{
		{"a one-to-one", aliceChat},
		{"a group with someone else", chatIDOf(groupKey)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := groupHarness(t, withNewGroups)
			h.m.createGroup = func(*slidetypes.CreateGroupRequest) (*slidetypes.CreateGroupResponse, error) {
				r := &slidetypes.CreateGroupResponse{}
				r.Data.ID = tc.thread
				return r, nil
			}
			id, _, err := h.sendGroup("invented hello", "client-invented-1", bobIG, carolIG)
			if err != nil {
				t.Fatalf("SendToGroup: %v", err)
			}
			if st := h.g.SendState(id); st.State != network.SendFailed || st.Kind != wire.Refused || st.ChatID != "" {
				t.Errorf("the send is %+v, want failed refused naming no chat", st)
			}
			if got := h.m.count("SendMessage"); got != 0 {
				t.Errorf("%d messages sent into another chat", got)
			}
			if left := h.left(); left != 0 {
				t.Errorf("%d new chats left, want none (held)", left)
			}
			if _, ok := h.groupWith(bobIG, carolIG); ok {
				t.Errorf("a group of Bob and Carol is held")
			}
		})
	}
}

// A group kept and never asked (the helper stopped before its turn) is
// failed at the next start, not unknown: nothing reached Meta, so the key
// may make it again.
func TestAGroupNeverAskedIsFailedAtTheNextStart(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "connect")
	h := groupHarnessIn(t, dir, nil, withNewGroups)
	body := `{"text":"invented hello","kind":"text","otid":"5550000000000077","group":{"members":["` + bobIG + `","` + carolIG + `"],"fbids":["1000022","1000033"],"otid":"5550000000000078"}}`
	asked := `{"text":"invented hello","kind":"text","otid":"5550000000000079","group":{"members":["` + bobIG + `","` + daveIG + `"],"fbids":["1000022","1000044"],"otid":"5550000000000080"}}`
	for _, o := range []store.Outgoing{
		{ID: "otid:5550000000000077", ChatID: "newgroup:5550000000000077", Kind: outMessage, Client: "client-invented-1", MadeMs: start.UnixMilli(), Request: []byte(body)},
		{ID: "otid:5550000000000079", ChatID: "newgroup:5550000000000079", Kind: outMessage, Client: "client-invented-2", MadeMs: start.UnixMilli(), Request: []byte(asked),
			Message: []byte(`{"groupAsked":true}`)},
	} {
		if err := h.st.PutOutgoing(Name, o); err != nil {
			t.Fatal(err)
		}
	}
	if err := h.g.newChats.TakeGroup(); err != nil { // the earlier run's count
		t.Fatal(err)
	}
	m := h.m
	h.close()
	h2 := openHarness(t, dir, m, withNewGroups)
	if left := h2.g.newChats.GroupsLeft(); left != network.InstagramNewGroupsPerDay-1 {
		t.Errorf("%d groups left after the restart, want the count kept", left)
	}
	// notConnected, never refused: Pllum reads a group's refused as
	// Instagram saying no, and nothing reached Instagram.
	if st := h2.g.SendState("otid:5550000000000077"); st.State != network.SendFailed || st.Kind != wire.NotConnected {
		t.Errorf("a group never asked is %+v after a restart, want failed notConnected", st)
	}
	if st := h2.g.SendState("otid:5550000000000079"); st.State != network.SendUnknown {
		t.Errorf("a group asked is %+v after a restart, want unknown", st)
	}
}

// dialFailed is a request whose connection was never made, as the library
// answers it: ErrRequestFailed around the transport's url.Error around the
// dial's OpError, asked once (NoRetry).
func dialFailed() error {
	return fmt.Errorf("%w: %w", httpclient.ErrRequestFailed,
		&url.Error{Op: "Post", URL: "https://meta.invalid/api/graphql/", Err: &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("invented refusal")}})
}

// C1 and Ruling 11: once the create may have left the Mac, whatever came
// back is unknown, never "not reached": a dial after the library's own
// retries (an earlier try may have gone), a connection that broke after it
// was made, a dial error in a shape the library doesn't give.
func TestACreateThatMayHaveLeftIsUnknown(t *testing.T) {
	for name, err := range map[string]error{
		"a dial after retries": fmt.Errorf("%w: %w", httpclient.ErrMaxRetriesReached, dialFailed()),
		"a reset after the body went": fmt.Errorf("%w: %w", httpclient.ErrRequestFailed,
			&url.Error{Op: "Post", URL: "https://meta.invalid/api/graphql/", Err: &net.OpError{Op: "read", Net: "tcp", Err: errors.New("invented reset")}}),
		"a bare dial error": &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("invented refusal")},
	} {
		t.Run(name, func(t *testing.T) {
			h := groupHarness(t, withNewGroups)
			h.m.setErr("CreateGroup", err)
			id, _, serr := h.sendGroup("invented hello", "client-invented-1", bobIG, carolIG)
			if serr != nil {
				t.Fatalf("SendToGroup: %v", serr)
			}
			if st := h.g.SendState(id); st.State != network.SendUnknown {
				t.Errorf("the group is %+v, want unknown", st)
			}
			if groups := h.groupsLeft(); groups != network.InstagramNewGroupsPerDay-1 {
				t.Errorf("left %d groups, want it counted (not given back)", groups)
			}
			h.m.setErr("CreateGroup", nil)
			if id2, _, err := h.sendGroup("invented hello", "client-invented-1", bobIG, carolIG); id2 != id || err != nil {
				t.Errorf("the repeat answered %q %v, want %q", id2, err, id)
			}
			if got := h.m.count("CreateGroup"); got != 1 {
				t.Errorf("CreateGroup asked %d times, want once", got)
			}
		})
	}
}

// M5: a first message whose connection was never made is handled as a
// create's: failed offline, nothing held (the group stays).
func TestAFirstMessageThatNeverLeftHoldsNothing(t *testing.T) {
	h := groupHarness(t, withNewGroups)
	h.m.setErr("SendMessage", dialFailed())
	id, _, err := h.sendGroup("invented hello", "client-invented-1", bobIG, carolIG)
	if err != nil {
		t.Fatalf("SendToGroup: %v", err)
	}
	if st := h.g.SendState(id); st.State != network.SendFailed || st.Kind != wire.Offline || st.ChatID != madeGroupChat(1) {
		t.Errorf("the send is %+v, want failed offline naming the group", st)
	}
	if left := h.left(); left != network.InstagramNewChatsPerDay-1 {
		t.Errorf("left %d new chats, want one counted and no hold", left)
	}
}

// M1 (Ruling 9): a hold that begins while the create waits its turn in the
// pace (Messenger's pushback, say) stops it right before it is asked.
func TestAHoldDuringThePaceWaitAsksNothing(t *testing.T) {
	var armed atomic.Bool
	var g *Instagram
	h := groupHarness(t, withNewGroups, func(h *harness) {
		g = h.g
		h.g.clock = sleepHook{fakeClock: h.clock, on: func() {
			if armed.CompareAndSwap(true, false) {
				g.HoldQueue(wire.RateLimited) // the peer's pushback, mid-wait
			}
		}}
	})
	armed.Store(true)
	id, _, err := h.sendGroup("invented hello", "client-invented-1", bobIG, carolIG)
	if err != nil {
		t.Fatalf("SendToGroup: %v", err)
	}
	if armed.Load() {
		t.Fatalf("the create never waited in the pace")
	}
	if got := h.m.count("CreateGroup"); got != 0 {
		t.Errorf("CreateGroup asked %d times during a hold", got)
	}
	if st := h.g.SendState(id); st.State != network.SendFailed || st.Kind != wire.NewChatHold {
		t.Errorf("the send is %+v, want failed newChatHold", st)
	}
	v, _, _ := h.st.NetworkValue(Name, "ng.day")
	if _, count, _ := strings.Cut(v, "\n"); count != "0" {
		t.Errorf("ng.day is %q, want the count given back", v)
	}
}

// sleepHook is a clock that runs on before every sleep.
type sleepHook struct {
	*fakeClock
	on func()
}

func (c sleepHook) Sleep(ctx context.Context, d time.Duration) error {
	c.on()
	return c.fakeClock.Sleep(ctx, d)
}

// M2: a send that can't be moved onto the group Meta made ends failed (the
// group is stored and found), never unknown.
func TestASendThatCantMoveOntoItsGroupFails(t *testing.T) {
	h := groupHarness(t, withNewGroups)
	h.g.moveOnto = func(string, string, []byte) error { return errors.New("invented store failure") }
	id, _, err := h.sendGroup("invented hello", "client-invented-1", bobIG, carolIG)
	if err != nil {
		t.Fatalf("SendToGroup: %v", err)
	}
	if st := h.g.SendState(id); st.State != network.SendFailed {
		t.Errorf("the send is %+v, want failed", st)
	}
	if got := h.m.count("SendMessage"); got != 0 {
		t.Errorf("%d messages sent", got)
	}
	if chat, ok := h.groupWith(bobIG, carolIG); !ok || chat != madeGroupChat(1) {
		t.Errorf("groupWith = %q, %v; want the group made", chat, ok)
	}
}

// holdFirst holds the first call called name in flight until release.
func (h *harness) holdFirst(name string) (release func()) {
	gate := make(chan struct{})
	var once sync.Once
	h.m.mu.Lock()
	h.m.hook = func(n string) {
		if n == name {
			once.Do(func() { <-gate })
		}
	}
	h.m.mu.Unlock()
	return func() { close(gate) }
}

// waitFor waits for a call called name to be made.
func (h *harness) waitFor(name string) {
	h.t.Helper()
	eventually(h.t, name+" to be asked", func() bool { return h.m.count(name) > 0 })
}

// New chats and new groups refuse under any of Instagram's pushback holds,
// whichever feature wrote it and whether or not new chats were on then: a
// Meta pushback met with nothing else on (which holds searches), the
// history queue's hold. A plain search refusal holds searches alone.
func TestInstagramNewChatsHoldUnderAnyPushbackHold(t *testing.T) {
	plant := func(key string, kind wire.Kind) func(h *harness) {
		return func(h *harness) {
			until := h.clock.Now().Add(20 * time.Hour).UnixMilli()
			if err := h.st.PutNetworkValue(Name, key, strconv.FormatInt(until, 10)+"\n"+string(kind)); err != nil {
				h.t.Fatal(err)
			}
		}
	}
	for _, tc := range []struct {
		name string
		hold func(h *harness) // with new chats off
		held bool
	}{
		{"a pushback with nothing on", func(h *harness) { h.g.queuePushedBack(wire.RateLimited) }, true},
		{"the queue's hold", plant("hq.hold", wire.Checkpoint), true},
		{"a search pushback's hold", plant("ps.hold", wire.RateLimited), true},
		{"a search refusal's hold", plant("ps.hold", wire.Refused), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "connect")
			h := openHarness(t, dir, nil) // new chats off
			tc.hold(h)
			m := h.m
			h.close()

			h2 := groupHarnessIn(t, dir, m, withNewGroups)
			if !tc.held {
				if h2.left() != network.InstagramNewChatsPerDay || h2.groupsLeft() != network.InstagramNewGroupsPerDay {
					t.Errorf("%d new chats and %d groups left, want them untouched", h2.left(), h2.groupsLeft())
				}
				return
			}
			if h2.left() != 0 || h2.groupsLeft() != 0 {
				t.Errorf("%d new chats and %d groups left during the hold, want none", h2.left(), h2.groupsLeft())
			}
			n := h2.m.mark()
			if _, _, err := h2.sendTo(bobIG, "invented hello", "client-invented-1"); wire.KindOf(err) != wire.NewChatHold {
				t.Errorf("a new chat during the hold gave %v, want newChatHold", err)
			}
			if _, _, err := h2.sendGroup("invented hello", "client-invented-2", bobIG, carolIG); wire.KindOf(err) != wire.NewChatHold {
				t.Errorf("a new group during the hold gave %v, want newChatHold", err)
			}
			if got := h2.m.namesSince(n); len(got) != 0 {
				t.Errorf("asked %v during the hold", got)
			}
		})
	}
}
