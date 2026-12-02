package messenger

// New groups' tests. Every ID, name and text here is invented.
//
// How a Messenger group is made (Task 4), read at mautrix-meta v0.2611.0.
// The connector's MetaClient.CreateGroup (pkg/connector/startchat.go) asks
// one ExecuteTasks with a CreateGroupTask: the members' FBIDs
// (Participants, him not among them), and a SendPayload of a new epoch ID
// as the optimistic thread's ID (ThreadID), another as its OTID, Source 0
// and SendType 8. Meta's answer is read as: an LSIssueNewError row is Meta
// refusing the group; otherwise LSReplaceOptimisticThread[0], whose
// ThreadKey1 must be the asked ThreadID, names the real thread
// (ThreadKey2), an unencrypted group (the connector makes its portal as a
// GROUP_THREAD). Anything else is "unexpected". The library has no way to
// make an end-to-end encrypted Messenger group: a new Messenger group is
// not end-to-end encrypted. The group then takes messages as any
// unencrypted group does: a SendMessageTask on its thread, over the main
// socket.
//
// What leaves, and how often. messagix's ExecuteTasks (threads.go) builds
// one payload and calls makeLSRequest once (socket.go), which calls the
// dgw socket's DoOneOffStream once: no loop and no retry at either layer.
// DoOneOffStream (dgw/socket.go, oneoffstream.go) writes the stream's
// establish frame and its data frame as one websocket write
// (frames.go writeFrames), and answers ErrSocketNotOpen only when no
// connection is open or the write was never taken by the write loop
// (conn.go queueWrite): then not a byte of the task left. Every other
// error (an ack or answer timeout, a closed stream, a cut connection, a
// context ended) may come after the write: the group may be made.
// TestACreateGroupTaskIsWrittenOnce checks that at the socket.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/mautrix-meta/pkg/messagix"
	"go.mau.fi/mautrix-meta/pkg/messagix/dgw"
	"go.mau.fi/mautrix-meta/pkg/messagix/httpclient"
	"go.mau.fi/mautrix-meta/pkg/messagix/socket"
	"go.mau.fi/mautrix-meta/pkg/messagix/table"

	"github.com/matwhiting/pllum-connect/internal/network"
	"github.com/matwhiting/pllum-connect/internal/store"
	"github.com/matwhiting/pllum-connect/internal/wire"
)

// Two more invented people, known from groupTwo.
const (
	hankFBID int64 = 2000111
	ivyFBID  int64 = 2000122
)

// madeGroup is the thread key of the n-th group the fake makes.
func madeGroup(n int) int64 { return 8800000000000500 + int64(n) }

// withNewGroups gives the harness's network new chats and new groups
// (--new-chats messenger --new-groups messenger).
func withNewGroups(h *harness) {
	h.m.WithNewChats()
	h.m.WithNewGroups()
}

// groupInbox makes groupOne him, Frank and Gina, and groupTwo him, Frank,
// Gina, Hank and Ivy (so a listing has named all four), each named.
func groupInbox(f *fakeMeta) {
	tbl := inbox()
	for _, g := range []struct {
		key   int64
		fbids []int64
	}{
		{groupOne, []int64{selfFBID, frankFBID, ginaFBID}},
		{groupTwo, []int64{selfFBID, frankFBID, ginaFBID, hankFBID, ivyFBID}},
	} {
		for _, fbid := range g.fbids {
			tbl.LSAddParticipantIdToGroupThread = append(tbl.LSAddParticipantIdToGroupThread,
				&table.LSAddParticipantIdToGroupThread{ThreadKey: g.key, ContactId: fbid})
		}
	}
	for i, fbid := range []int64{frankFBID, ginaFBID, hankFBID, ivyFBID} {
		tbl.LSDeleteThenInsertContact = append(tbl.LSDeleteThenInsertContact,
			&table.LSDeleteThenInsertContact{Id: fbid, Name: fmt.Sprintf("Invented Person %d", i)})
	}
	f.table = tbl
}

// groupHarness is a signed-in network over groupInbox's inbox.
func groupHarness(t *testing.T, opts ...func(*harness)) *harness {
	t.Helper()
	return groupHarnessIn(t, filepath.Join(t.TempDir(), "connect"), newFakeMeta(), opts...)
}

func groupHarnessIn(t *testing.T, dir string, f *fakeMeta, opts ...func(*harness)) *harness {
	t.Helper()
	groupInbox(f)
	h := newHarnessOver(t, dir, f, opts...)
	h.signIn(t)
	return h
}

func groupOut(text, key string, fbids ...int64) network.Outgoing {
	g := &network.NewGroup{}
	for _, fbid := range fbids {
		g.Members = append(g.Members, network.Recipient{UserID: keyID(fbid)})
	}
	return network.Outgoing{Group: g, Text: text, ClientID: key}
}

// sendGroup sends text to these people under key, and waits for it to go.
func (h *harness) sendGroup(t *testing.T, text, key string, fbids ...int64) (id, chat string, err error) {
	t.Helper()
	id, chat, err = h.m.SendToGroup(context.Background(), groupOut(text, key, fbids...))
	h.sends(t)
	h.settle()
	return id, chat, err
}

func (h *harness) groupsLeft() int { return h.m.newChats.GroupsLeft() }

func (h *harness) groupWith(t *testing.T, fbids ...int64) (string, bool) {
	t.Helper()
	var members []network.Recipient
	for _, fbid := range fbids {
		members = append(members, network.Recipient{UserID: keyID(fbid)})
	}
	chat, ok, err := h.m.GroupWith(context.Background(), members)
	if err != nil {
		t.Fatalf("GroupWith: %v", err)
	}
	return chat, ok
}

// creates are the CreateGroupTasks the fake was handed.
func (f *fakeMeta) creates() []*socket.CreateGroupTask {
	var out []*socket.CreateGroupTask
	for _, task := range f.written() {
		if c, ok := task.(*socket.CreateGroupTask); ok {
			out = append(out, c)
		}
	}
	return out
}

// textSends are the SendMessageTasks the fake was handed.
func (f *fakeMeta) textSends() []*socket.SendMessageTask {
	var out []*socket.SendMessageTask
	for _, task := range f.written() {
		if s, ok := task.(*socket.SendMessageTask); ok {
			out = append(out, s)
		}
	}
	return out
}

// otidOf is the offline threading ID a send's ID carries.
func otidOf(t *testing.T, id string) int64 {
	t.Helper()
	n, err := strconv.ParseInt(strings.TrimPrefix(id, otidPrefix), 10, 64)
	if err != nil || !strings.HasPrefix(id, otidPrefix) {
		t.Fatalf("the send's ID %q carries no threading ID", id)
	}
	return n
}

// validCreate is a CreateGroupTask as a new group's job builds it.
func validCreate() *socket.CreateGroupTask {
	return &socket.CreateGroupTask{Participants: []int64{frankFBID, hankFBID},
		SendPayload: socket.CreateGroupPayload{ThreadID: 5550000000000001, OTID: "5550000000000002", Source: 0, SendType: 8}}
}

// The task gate: a CreateGroupTask passes only under a new group's mark and
// only as a new group builds it; outside one (plain, a new one-to-one's
// mark, a search's), without --new-groups messenger, and by the reads'
// client, it is refused before the library. Nothing but newgroup.go builds
// one, or marks a context as a new group's.
func TestTheGateAdmitsCreateGroupOnlyInANewGroup(t *testing.T) {
	create := validCreate()
	plain := context.Background()
	inGroup := withNewGroup(plain)
	w := metaWriter{} // no client: a task that passes the gate ends at ErrClientIsNil
	for name, ctx := range map[string]context.Context{
		"plain": plain, "a new chat": withNewChat(plain), "a search": withSearch(plain), "a search and a new chat": withSearch(withNewChat(plain)),
	} {
		if _, err := w.ExecuteTasks(ctx, create); !errors.Is(err, errNotAllowed) {
			t.Errorf("in %s the writer gave %v, want refused", name, err)
		}
	}
	if _, err := w.ExecuteTasks(inGroup, create); !errors.Is(err, messagix.ErrClientIsNil) {
		t.Errorf("in a new group the writer gave %v, want the task through the gate", err)
	}
	if _, err := w.ExecuteTasks(inGroup, create, create); !errors.Is(err, errNotAllowed) {
		t.Errorf("two tasks at once were taken")
	}
	// Any other shape of it, and any other creation or a follow-up task, is
	// refused under the mark.
	odd := func(change func(t *socket.CreateGroupTask)) *socket.CreateGroupTask {
		c := validCreate()
		change(c)
		return c
	}
	eleven := make([]int64, 11)
	for i := range eleven {
		eleven[i] = 2000200 + int64(i)
	}
	for name, task := range map[string]socket.Task{
		"one person":     odd(func(c *socket.CreateGroupTask) { c.Participants = c.Participants[:1] }),
		"eleven people":  odd(func(c *socket.CreateGroupTask) { c.Participants = eleven }),
		"one twice":      odd(func(c *socket.CreateGroupTask) { c.Participants = []int64{frankFBID, frankFBID} }),
		"a zero person":  odd(func(c *socket.CreateGroupTask) { c.Participants = []int64{frankFBID, 0} }),
		"no thread":      odd(func(c *socket.CreateGroupTask) { c.SendPayload.ThreadID = 0 }),
		"no OTID":        odd(func(c *socket.CreateGroupTask) { c.SendPayload.OTID = "" }),
		"a word OTID":    odd(func(c *socket.CreateGroupTask) { c.SendPayload.OTID = "invented" }),
		"another source": odd(func(c *socket.CreateGroupTask) { c.SendPayload.Source = 1 }),
		"another type":   odd(func(c *socket.CreateGroupTask) { c.SendPayload.SendType = 1 }),
		"nil":            (*socket.CreateGroupTask)(nil),
		"a thread":       &socket.CreateThreadTask{ThreadFBID: frankFBID, SyncGroup: 1},
		"an encrypted":   &socket.CreateWhatsAppThreadTask{WAJID: frankFBID, ThreadType: table.ENCRYPTED_OVER_WA_ONE_TO_ONE},
		"a follow-up":    &table.LSIssueNewTask{QueueName: "invented_queue", Context: 999999},
		"a search":       &socket.SearchUserTask{Query: "invented"},
		"a read":         &socket.FetchThreadsTask{},
	} {
		if _, err := w.ExecuteTasks(inGroup, task); !errors.Is(err, errNotAllowed) {
			t.Errorf("in a new group %s was taken: %v", name, err)
		}
	}
	// The reads' client never takes one.
	if _, err := (realClient{}).ExecuteTasks(inGroup, create); !errors.Is(err, errNotAllowed) {
		t.Errorf("the reads' client took a group's creation: %v", err)
	}

	// The network's own door (execute): only with --new-groups messenger
	// and under a new group's mark.
	for _, tc := range []struct {
		name string
		opts []func(*harness)
		ctxs []context.Context
	}{
		{"new chats only", []func(*harness){withNewChats}, []context.Context{plain, inGroup, withNewChat(plain)}},
		{"new groups", []func(*harness){withNewGroups}, []context.Context{plain, withNewChat(plain), withSearch(plain)}},
	} {
		h := groupHarness(t, tc.opts...)
		gen, fw := h.m.writer()
		n := len(h.f.requests())
		for _, ctx := range tc.ctxs {
			if _, ran, _, err := h.m.execute(ctx, gen, fw, create); ran || !errors.Is(err, errNotAllowed) {
				t.Errorf("%s: execute ran a group's creation %v, %v; want refused", tc.name, ran, err)
			}
		}
		if got := h.f.namesSince(n); len(got) != 0 {
			t.Errorf("%s: asked %v", tc.name, got)
		}
	}

	// No other path builds one: the package names the task, and marks a
	// context as a new group's, only in newgroup.go.
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range files {
		if strings.HasSuffix(f, "_test.go") || f == "newgroup.go" {
			continue
		}
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		for _, line := range strings.Split(string(b), "\n") {
			code, _, _ := strings.Cut(line, "//")
			if strings.Contains(code, "CreateGroupTask") || strings.Contains(code, "withNewGroup(") || strings.Contains(code, "newGroupKey") {
				t.Errorf("%s builds or admits a group's creation: %s", f, strings.TrimSpace(line))
			}
		}
	}
}

func TestMessengerGroupNeedsTheFlags(t *testing.T) {
	for _, tc := range []struct {
		name string
		opts []func(*harness)
	}{
		{"neither", nil},
		{"new chats only", []func(*harness){withNewChats}},
		{"new groups without new chats", []func(*harness){func(h *harness) { h.m.WithNewGroups() }}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := groupHarness(t, tc.opts...)
			n := len(h.f.requests())
			for _, members := range [][]int64{{frankFBID, hankFBID}, {frankFBID, ginaFBID}} {
				if _, _, err := h.sendGroup(t, canary+" hello", "key-1", members...); wire.KindOf(err) != wire.Unsupported {
					t.Errorf("a group of %v gave %v, want unsupported", members, err)
				}
			}
			if got := h.f.namesSince(n); len(got) != 0 {
				t.Errorf("asked %v without the flags", got)
			}
			if id, _ := h.m.SendFor("key-1"); id != "" {
				t.Errorf("a send was kept")
			}
			// Finding his group needs no flag, and asks nothing.
			if chat, ok := h.groupWith(t, ginaFBID, frankFBID); !ok || chat != keyID(groupOne) {
				t.Errorf("groupWith Frank and Gina = %q, %v; want groupOne", chat, ok)
			}
			if got := h.f.namesSince(n); len(got) != 0 {
				t.Errorf("groupWith asked %v", got)
			}
		})
	}
}

func TestMessengerGroupCreatesOnceAndSendsOnce(t *testing.T) {
	h := groupHarness(t, withNewGroups)
	if _, ok := h.groupWith(t, frankFBID, hankFBID); ok {
		t.Fatalf("a group of Frank and Hank is held before any was made")
	}
	n := len(h.f.requests())
	id, chat, err := h.sendGroup(t, canary+" first hello", "key-1", frankFBID, hankFBID)
	if err != nil {
		t.Fatalf("SendToGroup: %v", err)
	}
	if chat != "" {
		t.Errorf("a new group answered chat %q before it was made", chat)
	}
	// Two requests, over the main socket, through the pace: the group,
	// then the text into the thread its answer names. Nothing encrypted.
	if got := h.f.namesSince(n); !reflect.DeepEqual(got, []string{"CreateGroupTask", "SendMessageTask"}) {
		t.Fatalf("asked %v, want CreateGroupTask then SendMessageTask", got)
	}
	gaps(t, h.f.requests()[n:])
	made := keyID(madeGroup(1))
	c := h.f.creates()[0]
	if !reflect.DeepEqual(c.Participants, []int64{frankFBID, hankFBID}) {
		t.Errorf("CreateGroupTask was asked for %v, want exactly Frank's and Hank's FBIDs", c.Participants)
	}
	p := c.SendPayload
	otid := otidOf(t, id)
	if p.ThreadID <= 0 || p.OTID == "" || p.OTID == strconv.FormatInt(otid, 10) || p.ThreadID == otid || p.Source != 0 || p.SendType != 8 {
		t.Errorf("CreateGroupTask's payload is %+v, want a thread and threading ID of its own (the message's is %d), source 0, type 8", p, otid)
	}
	s := h.f.textSends()
	last := s[len(s)-1]
	if last.ThreadId != madeGroup(1) || last.Otid != otid || last.Text != canary+" first hello" || last.SendType != table.TEXT {
		t.Errorf("the text went as %+v, want into the made group under the send's threading ID", last)
	}
	if got := h.f.count("SendFBMessage"); got != 0 {
		t.Errorf("%d encrypted sends", got)
	}
	st := h.m.SendState(id)
	if st.State != network.SendSent || st.ChatID != made || st.NotAdded != 0 {
		t.Errorf("the send is %+v, want sent into %s", st, made)
	}
	g := h.chat(t, made)
	if g.Kind != "group" || !hasPerson(g, keyID(frankFBID)) || !hasPerson(g, keyID(hankFBID)) || len(g.Participants) != 3 {
		t.Errorf("the new group is %+v, want Frank, Hank and him", g)
	}
	if _, ok := h.line(t, made, "mid.$invented-sent-"+strconv.FormatInt(otid, 10)); !ok {
		t.Errorf("his line was not stored in the new group")
	}
	if got, ok := h.groupWith(t, hankFBID, frankFBID); !ok || got != made {
		t.Errorf("groupWith Frank and Hank = %q, %v; want the new group", got, ok)
	}
	if left, groups := h.left(), h.groupsLeft(); left != network.MessengerNewChatsPerDay-1 || groups != network.MessengerNewGroupsPerDay-1 {
		t.Errorf("left %d new chats and %d groups, want one of each counted", left, groups)
	}
	// A repeat under the key is the same send: nothing asked, the group now
	// named.
	m := len(h.f.requests())
	if id2, chat2, err := h.sendGroup(t, canary+" first hello", "key-1", hankFBID, frankFBID); err != nil || id2 != id || chat2 != made {
		t.Errorf("the repeat answered %q %q %v, want %q %q", id2, chat2, err, id, made)
	}
	if got := h.f.namesSince(m); len(got) != 0 {
		t.Errorf("the repeat asked %v", got)
	}
	// The next message to the same people goes into it, counted nowhere.
	id3, chat3, err := h.sendGroup(t, canary+" again", "key-2", frankFBID, hankFBID)
	if err != nil || chat3 != made {
		t.Fatalf("the next send answered %q %v, want the new group", chat3, err)
	}
	if got := h.f.count("CreateGroupTask"); got != 1 {
		t.Errorf("CreateGroupTask asked %d times, want once", got)
	}
	if st := h.m.SendState(id3); st.State != network.SendSent || st.ChatID != made {
		t.Errorf("the next send is %+v", st)
	}
	if groups := h.groupsLeft(); groups != network.MessengerNewGroupsPerDay-1 {
		t.Errorf("left %d groups, want the next send counted nowhere", groups)
	}
}

func TestMessengerExistingGroupIsAnOrdinarySend(t *testing.T) {
	h := groupHarness(t, withNewGroups)
	n := len(h.f.requests())
	id, chat, err := h.sendGroup(t, canary+" hello", "key-1", ginaFBID, frankFBID)
	if err != nil || chat != keyID(groupOne) {
		t.Fatalf("SendToGroup Frank and Gina answered %q %v, want groupOne", chat, err)
	}
	if got := h.f.namesSince(n); !reflect.DeepEqual(got, []string{"SendMessageTask"}) {
		t.Errorf("asked %v, want the send into the group alone", got)
	}
	if st := h.m.SendState(id); st.State != network.SendSent || st.ChatID != keyID(groupOne) {
		t.Errorf("the send is %+v, want sent naming groupOne", st)
	}
	if left, groups := h.left(), h.groupsLeft(); left != network.MessengerNewChatsPerDay || groups != network.MessengerNewGroupsPerDay {
		t.Errorf("left %d new chats and %d groups, want nothing counted", left, groups)
	}
	m := len(h.f.requests())
	if id2, chat2, err := h.sendGroup(t, canary+" hello", "key-1", frankFBID, ginaFBID); id2 != id || chat2 != keyID(groupOne) || err != nil {
		t.Errorf("the repeat answered %q %q %v", id2, chat2, err)
	}
	if got := h.f.namesSince(m); len(got) != 0 {
		t.Errorf("the repeat asked %v", got)
	}
}

// Ruling 7, and a person no listing named: nothing asked, nothing counted.
func TestMessengerGroupMemberNoListingNamedAsksNothing(t *testing.T) {
	h := groupHarness(t, withNewGroups)
	n := len(h.f.requests())
	if _, _, err := h.sendGroup(t, canary+" hello", "key-1", frankFBID, 2000999); wire.KindOf(err) != wire.NotFound {
		t.Errorf("a member no listing named gave %v, want notFound", err)
	}
	if id, _ := h.m.SendFor("key-1"); id != "" {
		t.Errorf("a send was kept")
	}
	eleven := make([]int64, 11)
	for i := range eleven {
		eleven[i] = 2000200 + int64(i)
	}
	with := func(change func(o *network.Outgoing)) network.Outgoing {
		o := groupOut("x", "key-x", frankFBID, hankFBID)
		change(&o)
		return o
	}
	for name, o := range map[string]network.Outgoing{
		"a name":     with(func(o *network.Outgoing) { o.Group.Name = "Invented" }),
		"a phone":    {Group: &network.NewGroup{Members: []network.Recipient{{UserID: keyID(frankFBID)}, {Phone: "+10000000001"}}}, Text: "x", ClientID: "k2"},
		"not an ID":  {Group: &network.NewGroup{Members: []network.Recipient{{UserID: keyID(frankFBID)}, {UserID: "invented-person"}}}, Text: "x", ClientID: "k3"},
		"him":        groupOut("x", "k4", frankFBID, selfFBID),
		"one person": groupOut("x", "k5", frankFBID),
		"one twice":  groupOut("x", "k6", frankFBID, frankFBID),
		"no key":     groupOut("x", "", frankFBID, hankFBID),
		"spaces":     groupOut(" \n\t", "k7", frankFBID, hankFBID),
		"no text":    groupOut("", "k8", frankFBID, hankFBID),
		"a file":     with(func(o *network.Outgoing) { o.File = "/invented/photo.jpg" }),
		"a reply":    with(func(o *network.Outgoing) { o.ReplyTo = "mid.$invented" }),
		"a chat too": with(func(o *network.Outgoing) { o.ChatID = keyID(groupOne) }),
		"a person too": with(func(o *network.Outgoing) {
			o.To = &network.Recipient{UserID: keyID(frankFBID)}
		}),
		"eleven people":   groupOut("x", "k9", eleven...),
		"a group of none": {Group: nil, Text: "x", ClientID: "k10"},
	} {
		if _, _, err := h.m.SendToGroup(context.Background(), o); wire.KindOf(err) != wire.BadRequest {
			t.Errorf("%s gave %v, want badRequest", name, err)
		}
	}
	h.sends(t)
	h.settle()
	if got := h.f.namesSince(n); len(got) != 0 {
		t.Errorf("asked %v", got)
	}
	if left, groups := h.left(), h.groupsLeft(); left != network.MessengerNewChatsPerDay || groups != network.MessengerNewGroupsPerDay {
		t.Errorf("left %d new chats and %d groups, want nothing counted", left, groups)
	}
}

func TestMessengerGroupCapsAtTwo(t *testing.T) {
	h := groupHarness(t, withNewGroups)
	for i, members := range [][]int64{{frankFBID, hankFBID}, {ginaFBID, ivyFBID}} {
		if _, _, err := h.sendGroup(t, canary+" hello", fmt.Sprintf("key-%d", i), members...); err != nil {
			t.Fatalf("group %d: %v", i+1, err)
		}
	}
	n := len(h.f.requests())
	if _, _, err := h.sendGroup(t, canary+" hello", "key-3", hankFBID, ivyFBID); wire.KindOf(err) != wire.DailyCap {
		t.Fatalf("the third group gave %v, want dailyCap", err)
	}
	if got := h.f.namesSince(n); len(got) != 0 {
		t.Errorf("past the cap the network was asked %v", got)
	}
	if got := h.f.count("CreateGroupTask"); got != network.MessengerNewGroupsPerDay {
		t.Errorf("%d groups made, want %d", got, network.MessengerNewGroupsPerDay)
	}
	// A group already made still takes messages past the cap.
	if _, chat, err := h.sendGroup(t, canary+" again", "key-4", frankFBID, hankFBID); err != nil || chat != keyID(madeGroup(1)) {
		t.Errorf("a send into a made group past the cap answered %q %v", chat, err)
	}
	// The next local day starts over.
	h.f.clock.Advance(24 * time.Hour)
	if _, _, err := h.sendGroup(t, canary+" hello", "key-5", hankFBID, ivyFBID); err != nil {
		t.Errorf("a group the next day: %v", err)
	}

	// A group past the day's new chats is dailyCap too.
	h2 := groupHarness(t, withNewGroups)
	for range network.MessengerNewChatsPerDay {
		if err := h2.m.newChats.Take(); err != nil {
			t.Fatal(err)
		}
	}
	n = len(h2.f.requests())
	if _, _, err := h2.sendGroup(t, canary+" hello", "key-1", frankFBID, hankFBID); wire.KindOf(err) != wire.DailyCap {
		t.Errorf("a group past the day's new chats gave %v, want dailyCap", err)
	}
	if got := h2.f.namesSince(n); len(got) != 0 {
		t.Errorf("asked %v", got)
	}
	if groups := h2.groupsLeft(); groups != network.MessengerNewGroupsPerDay {
		t.Errorf("left %d groups, want none counted", groups)
	}
}

// Review Focus 2: Meta rejecting the group (an LSIssueNewError row), or
// pushing back on it or on its first message, fails it refused and holds
// Messenger's new chats and groups and Instagram's (the peer) a day.
func TestARejectedGroupHoldsBothMetaNetworks(t *testing.T) {
	rejected := func(f *fakeMeta) {
		f.taskAnswer = func(task socket.Task) *table.LSTable {
			if _, ok := task.(*socket.CreateGroupTask); ok {
				return &table.LSTable{LSIssueNewError: []*table.LSIssueNewError{{ErrorTitle: "invented", ErrorMessage: "invented"}}}
			}
			return nil
		}
	}
	for _, tc := range []struct {
		name  string
		setup func(f *fakeMeta)
		kind  wire.Kind
		asked []string
		made  bool
	}{
		{"rejected", rejected, wire.Refused, []string{"CreateGroupTask"}, false},
		{"a checkpoint on the group", func(f *fakeMeta) { f.setErr("CreateGroupTask", httpclient.ErrCheckpointRequired) },
			wire.Checkpoint, []string{"CreateGroupTask"}, false},
		{"a rate limit on the group", func(f *fakeMeta) { f.setErr("CreateGroupTask", httpclient.ErrRateLimited) },
			wire.RateLimited, []string{"CreateGroupTask"}, false},
		{"its first message refused", func(f *fakeMeta) {
			f.answer = func(t *socket.SendMessageTask) *table.LSTable {
				return &table.LSTable{LSMarkOptimisticMessageFailed: []*table.LSMarkOptimisticMessageFailed{{OTID: strconv.FormatInt(t.Otid, 10)}}}
			}
		}, wire.Refused, []string{"CreateGroupTask", "SendMessageTask"}, true},
		{"a checkpoint on its first message", func(f *fakeMeta) { f.setErr("SendMessageTask", httpclient.ErrCheckpointRequired) },
			wire.Checkpoint, []string{"CreateGroupTask", "SendMessageTask"}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			peer := &holdRecorder{}
			h := groupHarness(t, withNewGroups, withQueue(false), func(h *harness) { h.m.HoldWith(peer) })
			tc.setup(h.f)
			at := h.f.clock.Now()
			n := len(h.f.requests())
			id, _, err := h.sendGroup(t, canary+" hello", "key-1", frankFBID, hankFBID)
			if err != nil {
				t.Fatalf("SendToGroup: %v", err)
			}
			if got := h.f.namesSince(n); !reflect.DeepEqual(got, tc.asked) {
				t.Errorf("asked %v, want %v", got, tc.asked)
			}
			st := h.m.SendState(id)
			if st.State != network.SendFailed || st.Kind != wire.Refused {
				t.Errorf("the send is %+v, want failed refused", st)
			}
			for _, key := range []string{"nc.hold", "hq.hold"} {
				h.heldADay(t, key, tc.kind, at)
			}
			if got := peer.got(); len(got) == 0 || got[len(got)-1] != tc.kind {
				t.Errorf("Instagram's new chats were held with %v, want %s", got, tc.kind)
			}
			if err := h.m.newChats.TakeGroup(); wire.KindOf(err) != wire.NewChatHold {
				t.Errorf("a group during the hold gave %v, want newChatHold", err)
			}
			if err := h.m.newChats.Take(); wire.KindOf(err) != wire.NewChatHold {
				t.Errorf("a new chat during the hold gave %v, want newChatHold", err)
			}
			if _, ok := h.groupWith(t, frankFBID, hankFBID); ok != tc.made {
				t.Errorf("the group is held %v, want %v", ok, tc.made)
			}
			if tc.made && st.ChatID != keyID(madeGroup(1)) {
				t.Errorf("the send names chat %q, want the group made", st.ChatID)
			}
			if !tc.made && st.ChatID != "" {
				t.Errorf("a group never made is named %q", st.ChatID)
			}
			// Nothing asks it again.
			h.f.taskAnswer, h.f.answer = nil, nil
			h.f.setErr("CreateGroupTask", nil)
			h.f.setErr("SendMessageTask", nil)
			m := len(h.f.requests())
			if id2, _, err := h.sendGroup(t, canary+" hello", "key-1", frankFBID, hankFBID); id2 != id || err != nil {
				t.Errorf("the repeat answered %q %v, want %q", id2, err, id)
			}
			if got := h.f.namesSince(m); len(got) != 0 {
				t.Errorf("the repeat asked %v", got)
			}
		})
	}

	// Instagram's pushback (HoldQueue) holds Messenger's groups too, and a
	// group asks nothing then.
	h := groupHarness(t, withNewGroups)
	h.m.HoldQueue(wire.RateLimited)
	n := len(h.f.requests())
	if _, _, err := h.sendGroup(t, canary+" hello", "key-1", frankFBID, hankFBID); wire.KindOf(err) != wire.NewChatHold {
		t.Errorf("a group after Instagram's pushback gave %v, want newChatHold", err)
	}
	if got := h.f.namesSince(n); len(got) != 0 {
		t.Errorf("asked %v", got)
	}
}

// An answer that names no thread the asked one became (no
// LSReplaceOptimisticThread, another ThreadKey1, no ThreadKey2), or none
// that can be read (a timeout, a cut stream), is unknown: nothing is sent
// into anything, and nothing asks the group again.
func TestAnAnswerWithoutTheThreadIsUnknown(t *testing.T) {
	answer := func(f func(c *socket.CreateGroupTask) *table.LSTable) func(*fakeMeta) {
		return func(m *fakeMeta) {
			m.taskAnswer = func(task socket.Task) *table.LSTable {
				if c, ok := task.(*socket.CreateGroupTask); ok {
					return f(c)
				}
				return nil
			}
		}
	}
	replaced := func(k1, k2 int64) *table.LSTable {
		return &table.LSTable{LSReplaceOptimisticThread: []*table.LSReplaceOptimisticThread{{ThreadKey1: k1, ThreadKey2: k2}}}
	}
	for _, tc := range []struct {
		name  string
		setup func(m *fakeMeta)
	}{
		{"no replaced thread", answer(func(*socket.CreateGroupTask) *table.LSTable {
			return &table.LSTable{LSDeleteThenInsertThread: []*table.LSDeleteThenInsertThread{thread(madeGroup(1), table.GROUP_THREAD, start(), "inbox")}}
		})},
		{"another asked thread", answer(func(c *socket.CreateGroupTask) *table.LSTable {
			return replaced(c.SendPayload.ThreadID+1, madeGroup(1))
		})},
		{"no new thread", answer(func(c *socket.CreateGroupTask) *table.LSTable { return replaced(c.SendPayload.ThreadID, 0) })},
		{"the second replaced", answer(func(c *socket.CreateGroupTask) *table.LSTable {
			r := replaced(c.SendPayload.ThreadID+1, madeGroup(9))
			r.LSReplaceOptimisticThread = append(r.LSReplaceOptimisticThread, &table.LSReplaceOptimisticThread{ThreadKey1: c.SendPayload.ThreadID, ThreadKey2: madeGroup(1)})
			return r
		})},
		{"a timeout", func(m *fakeMeta) { m.setErr("CreateGroupTask", context.DeadlineExceeded) }},
		{"no ack", func(m *fakeMeta) { m.setErr("CreateGroupTask", fmt.Errorf("%w for init payload", dgw.ErrAckTimeout)) }},
		{"a closed stream", func(m *fakeMeta) { m.setErr("CreateGroupTask", dgw.ErrClosedBeforeTimeout) }},
		{"an unreadable answer", func(m *fakeMeta) { m.setErr("CreateGroupTask", errors.New("failed to parse response: invented")) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "connect")
			f := newFakeMeta()
			h := groupHarnessIn(t, dir, f, withNewGroups)
			tc.setup(f)
			id, _, err := h.sendGroup(t, canary+" hello", "key-1", frankFBID, hankFBID)
			if err != nil {
				t.Fatalf("SendToGroup: %v", err)
			}
			if st := h.m.SendState(id); st.State != network.SendUnknown || st.ChatID != "" {
				t.Errorf("an unclear group is %+v, want unknown naming no chat", st)
			}
			if got := f.count("SendMessageTask"); got != 0 {
				t.Errorf("%d messages sent after an unclear group", got)
			}
			if _, ok := h.groupWith(t, frankFBID, hankFBID); ok {
				t.Errorf("an unclear group was stored")
			}
			if groups, left := h.groupsLeft(), h.left(); groups != network.MessengerNewGroupsPerDay-1 || left != network.MessengerNewChatsPerDay-1 {
				t.Errorf("left %d groups and %d new chats, want it counted and nothing held", groups, left)
			}
			f.taskAnswer = nil
			f.setErr("CreateGroupTask", nil)
			// Nothing asks it again: not time, not a nudge, not a repeat, not
			// a restart.
			h.f.clock.Advance(time.Hour)
			h.m.Nudge()
			h.settle()
			if id2, _, err := h.sendGroup(t, canary+" hello", "key-1", frankFBID, hankFBID); id2 != id || err != nil {
				t.Errorf("the repeat answered %q %v, want %q", id2, err, id)
			}
			h.close()
			h2 := groupHarnessIn(t, dir, f, withNewGroups)
			if id2, _, err := h2.sendGroup(t, canary+" hello", "key-1", frankFBID, hankFBID); id2 != id || err != nil {
				t.Errorf("the repeat after a restart answered %q %v, want %q", id2, err, id)
			}
			if st := h2.m.SendState(id); st.State != network.SendUnknown {
				t.Errorf("after a restart the group is %+v, want unknown", st)
			}
			if got := f.count("CreateGroupTask"); got != 1 {
				t.Errorf("the group was asked %d times, want once", got)
			}
		})
	}
}

// start is the fake clock's first moment.
func start() time.Time { return newFakeClock().Now() }

// Meta's answer may issue follow-up tasks (LSIssueNewTask): none is asked.
// Each is refused before the library and written on the diagnostics line
// by its name and queue (digits made "#"), and the group goes on to its
// message.
func TestFollowUpTasksOfAGroupAreNotAsked(t *testing.T) {
	sub := &table.LSIssueNewTask{QueueName: "invented_queue_123456", Context: 999999, TaskValue: `{"invented":1}`}
	if _, err := (metaWriter{}).ExecuteTasks(withNewGroup(context.Background()), sub); !errors.Is(err, errNotAllowed) {
		t.Errorf("a follow-up task passed the writer's gate in a new group: %v", err)
	}
	h := groupHarness(t, withNewGroups)
	h.f.taskAnswer = func(task socket.Task) *table.LSTable {
		if c, ok := task.(*socket.CreateGroupTask); ok {
			return &table.LSTable{
				LSReplaceOptimisticThread: []*table.LSReplaceOptimisticThread{{ThreadKey1: c.SendPayload.ThreadID, ThreadKey2: madeGroup(1)}},
				LSIssueNewTask:            []*table.LSIssueNewTask{sub, sub},
			}
		}
		return nil
	}
	n := len(h.f.requests())
	id, _, err := h.sendGroup(t, canary+" hello", "key-1", frankFBID, hankFBID)
	if err != nil {
		t.Fatalf("SendToGroup: %v", err)
	}
	if got := h.f.namesSince(n); !reflect.DeepEqual(got, []string{"CreateGroupTask", "SendMessageTask"}) {
		t.Errorf("asked %v, want no follow-up task asked", got)
	}
	if st := h.m.SendState(id); st.State != network.SendSent {
		t.Errorf("the send is %+v, want sent", st)
	}
	text := h.diagText(t)
	want := `new group: 2 follow-up tasks not asked: unnamed (queue "invented_queue_#"); unnamed (queue "invented_queue_#")`
	if !strings.Contains(text, want) {
		t.Errorf("the diagnostics hold no line for the refused follow-up tasks:\n%s", text)
	}
	if regexp.MustCompile(`[0-9]{5,}`).MatchString(strings.Join(lineWith(text, "new group:"), "\n")) {
		t.Errorf("the new group's diagnostics line holds a number: %q", lineWith(text, "new group:"))
	}
	for _, leak := range []string{canary, "Invented Person"} {
		if strings.Contains(text, leak) {
			t.Errorf("the diagnostics hold %q", leak)
		}
	}
}

// Review Focus 3: two keys to the same new people, the second kept while
// the first is being made, make one group; the second goes into it, its
// counts given back.
func TestTwoKeysToTheSameNewPeopleMakeOneGroup(t *testing.T) {
	h := groupHarness(t, withNewGroups)
	var second string
	var once atomic.Bool
	h.f.hook = func(name string) {
		if name == "CreateGroupTask" && once.CompareAndSwap(false, true) {
			id, _, err := h.m.SendToGroup(context.Background(), groupOut(canary+" two", "key-2", hankFBID, frankFBID))
			if err != nil {
				t.Errorf("the second key: %v", err)
			}
			second = id
		}
	}
	first, _, err := h.sendGroup(t, canary+" one", "key-1", frankFBID, hankFBID)
	if err != nil {
		t.Fatal(err)
	}
	h.sends(t)
	h.settle()
	made := keyID(madeGroup(1))
	if got := h.f.count("CreateGroupTask"); got != 1 {
		t.Errorf("CreateGroupTask asked %d times, want once", got)
	}
	for _, id := range []string{first, second} {
		if st := h.m.SendState(id); st.State != network.SendSent || st.ChatID != made {
			t.Errorf("send %s is %+v, want sent into %s", id, st, made)
		}
	}
	if groups, left := h.groupsLeft(), h.left(); groups != network.MessengerNewGroupsPerDay-1 || left != network.MessengerNewChatsPerDay-1 {
		t.Errorf("left %d groups and %d new chats, want one group counted", groups, left)
	}
}

// sleepHook is a clock that runs on before every sleep (the pace's wait).
type sleepHook struct {
	*fakeClock
	on func()
}

func (c sleepHook) Sleep(ctx context.Context, d time.Duration) error {
	c.on()
	return c.fakeClock.Sleep(ctx, d)
}

// Ruling 9: a hold that begins while the group waits its turn in the pace
// (any of Messenger's holds: Instagram's pushback, a search's pushback, the
// history queue's) stops it right before it is asked: nothing asked, the
// counts given back.
func TestAHoldDuringThePaceWaitAsksNothing(t *testing.T) {
	for name, hold := range map[string]func(m *Messenger){
		"Instagram's pushback": func(m *Messenger) { m.HoldQueue(wire.RateLimited) },
		"a search's pushback":  func(m *Messenger) { m.searches.Hold(wire.RateLimited) },
		"the history queue hold": func(m *Messenger) {
			_ = m.keep("hq.hold", strconv.FormatInt(m.clock.Now().Add(time.Hour).UnixMilli(), 10)+"\ncheckpoint")
		},
	} {
		t.Run(name, func(t *testing.T) {
			var armed atomic.Bool
			h := groupHarness(t, withNewGroups, func(h *harness) {
				m := h.m
				h.m.clock = sleepHook{fakeClock: h.f.clock, on: func() {
					if armed.CompareAndSwap(true, false) {
						hold(m)
					}
				}}
			})
			armed.Store(true)
			id, _, err := h.sendGroup(t, canary+" hello", "key-1", frankFBID, hankFBID)
			if err != nil {
				t.Fatalf("SendToGroup: %v", err)
			}
			if armed.Load() {
				t.Fatalf("the group never waited in the pace")
			}
			if got := h.f.count("CreateGroupTask"); got != 0 {
				t.Errorf("CreateGroupTask asked %d times during a hold", got)
			}
			if st := h.m.SendState(id); st.State != network.SendFailed || st.Kind != wire.NewChatHold {
				t.Errorf("the send is %+v, want failed newChatHold", st)
			}
			v, _, _ := h.st.NetworkValue(Name, "ng.day")
			if _, count, _ := strings.Cut(v, "\n"); count != "0" {
				t.Errorf("ng.day is %q, want the count given back", v)
			}
		})
	}
}

// A group kept before a refusal asks nothing once its turn comes.
func TestAQueuedGroupAfterARefusalAsksNothing(t *testing.T) {
	h := groupHarness(t, withNewGroups)
	h.f.taskAnswer = func(task socket.Task) *table.LSTable {
		if _, ok := task.(*socket.CreateGroupTask); ok {
			return &table.LSTable{LSIssueNewError: []*table.LSIssueNewError{{ErrorTitle: "invented"}}}
		}
		return nil
	}
	var second string
	var once atomic.Bool
	h.f.hook = func(name string) {
		if name == "CreateGroupTask" && once.CompareAndSwap(false, true) {
			second, _, _ = h.m.SendToGroup(context.Background(), groupOut(canary+" two", "key-2", ginaFBID, ivyFBID))
		}
	}
	first, _, err := h.sendGroup(t, canary+" one", "key-1", frankFBID, hankFBID)
	if err != nil {
		t.Fatal(err)
	}
	h.sends(t)
	h.settle()
	if second == "" {
		t.Fatalf("the second group was not kept")
	}
	if got := h.f.count("CreateGroupTask"); got != 1 {
		t.Errorf("CreateGroupTask asked %d times, want once", got)
	}
	if st := h.m.SendState(first); st.State != network.SendFailed || st.Kind != wire.Refused {
		t.Errorf("the first is %+v, want refused", st)
	}
	if st := h.m.SendState(second); st.State != network.SendFailed || st.Kind != wire.NewChatHold {
		t.Errorf("the second is %+v, want failed newChatHold", st)
	}
	v, _, _ := h.st.NetworkValue(Name, "ng.day")
	if _, count, _ := strings.Cut(v, "\n"); count != "1" {
		t.Errorf("ng.day is %q, want the second's count given back", v)
	}
}

// Only a provable "nothing left the Mac" (no socket open, so not a byte of
// the task was written) gives the counts back and lets the key make it
// again; nothing is held. Anything else is unknown (above).
func TestAGroupThatNeverLeftGivesItsCountsBack(t *testing.T) {
	h := groupHarness(t, withNewGroups)
	h.f.setErr("CreateGroupTask", fmt.Errorf("invented wrap: %w", dgw.ErrSocketNotOpen))
	id, _, err := h.sendGroup(t, canary+" hello", "key-1", frankFBID, hankFBID)
	if err != nil {
		t.Fatalf("SendToGroup: %v", err)
	}
	if st := h.m.SendState(id); st.State != network.SendFailed || st.Kind != wire.Offline {
		t.Errorf("a group that never left is %+v, want failed offline", st)
	}
	if left, groups := h.left(), h.groupsLeft(); left != network.MessengerNewChatsPerDay || groups != network.MessengerNewGroupsPerDay {
		t.Errorf("left %d new chats and %d groups, want the counts given back and no hold", left, groups)
	}
	// Its key makes it again, once there is a socket. Nothing retried it
	// on its own meanwhile.
	if got := h.f.count("CreateGroupTask"); got != 1 {
		t.Errorf("CreateGroupTask asked %d times, want once", got)
	}
	h.f.setErr("CreateGroupTask", nil)
	id2, _, err := h.sendGroup(t, canary+" hello", "key-1", frankFBID, hankFBID)
	if err != nil || id2 == id {
		t.Fatalf("the try again answered %q %v, want a new send", id2, err)
	}
	if st := h.m.SendState(id2); st.State != network.SendSent || st.ChatID != keyID(madeGroup(1)) {
		t.Errorf("the try again is %+v, want sent into the group", st)
	}
}

// Ruling 3: a first message that fails leaves the group Meta made, stored
// and named; trying again goes into that group, never a second one. A
// first message that never left holds nothing.
func TestAFailedMessageLeavesItsGroup(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error // nil: Meta marks the message failed
		kind wire.Kind
		held bool
	}{
		{"refused", nil, wire.Refused, true},
		{"never left", dgw.ErrSocketNotOpen, wire.Offline, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := groupHarness(t, withNewGroups)
			if tc.held {
				h.f.answer = func(t *socket.SendMessageTask) *table.LSTable {
					return &table.LSTable{LSMarkOptimisticMessageFailed: []*table.LSMarkOptimisticMessageFailed{{OTID: strconv.FormatInt(t.Otid, 10)}}}
				}
			} else {
				h.f.setErr("SendMessageTask", tc.err)
			}
			id, _, err := h.sendGroup(t, canary+" hello", "key-1", frankFBID, hankFBID)
			if err != nil {
				t.Fatalf("SendToGroup: %v", err)
			}
			made := keyID(madeGroup(1))
			if st := h.m.SendState(id); st.State != network.SendFailed || st.Kind != tc.kind || st.ChatID != made {
				t.Errorf("the send is %+v, want failed %s naming the group", st, tc.kind)
			}
			if g := h.chat(t, made); g.Kind != "group" || !hasPerson(g, keyID(frankFBID)) || !hasPerson(g, keyID(hankFBID)) {
				t.Errorf("the group is %+v", g)
			}
			if left := h.left(); (left == 0) != tc.held {
				t.Errorf("%d new chats left, want held %v", left, tc.held)
			}
			n := len(h.f.requests())
			if id2, chat2, err := h.sendGroup(t, canary+" hello", "key-1", frankFBID, hankFBID); id2 != id || chat2 != made || err != nil {
				t.Errorf("the repeat answered %q %q %v, want %q %q", id2, chat2, err, id, made)
			}
			if got := h.f.namesSince(n); len(got) != 0 {
				t.Errorf("the repeat asked %v", got)
			}
			// Try again: a send into the group by its chat ID, under the same
			// key.
			h.f.answer = nil
			h.f.setErr("SendMessageTask", nil)
			id3 := h.send(t, network.Outgoing{ChatID: made, Text: canary + " hello", ClientID: "key-1"})
			h.settle()
			if st := h.m.SendState(id3); st.State != network.SendSent {
				t.Errorf("the try again is %+v, want sent", st)
			}
			if got := h.f.count("CreateGroupTask"); got != 1 {
				t.Errorf("CreateGroupTask asked %d times, want once", got)
			}
		})
	}
}

// A Meta answer naming a thread the store holds as another chat (a group
// with other people in it, a one-to-one's older thread) is never sent
// into, and holds new chats and groups.
func TestAGroupAnswerNamingAnotherChatIsNeverSentInto(t *testing.T) {
	for name, thread := range map[string]int64{"a group with someone else": groupTwo, "a one-to-one's thread": aliceFBID} {
		t.Run(name, func(t *testing.T) {
			h := groupHarness(t, withNewGroups)
			h.f.taskAnswer = func(task socket.Task) *table.LSTable {
				if c, ok := task.(*socket.CreateGroupTask); ok {
					return &table.LSTable{LSReplaceOptimisticThread: []*table.LSReplaceOptimisticThread{{ThreadKey1: c.SendPayload.ThreadID, ThreadKey2: thread}}}
				}
				return nil
			}
			id, _, err := h.sendGroup(t, canary+" hello", "key-1", frankFBID, hankFBID)
			if err != nil {
				t.Fatalf("SendToGroup: %v", err)
			}
			if st := h.m.SendState(id); st.State != network.SendFailed || st.Kind != wire.Refused || st.ChatID != "" {
				t.Errorf("the send is %+v, want failed refused naming no chat", st)
			}
			if got := h.f.count("SendMessageTask"); got != 0 {
				t.Errorf("%d messages sent into another chat", got)
			}
			if left := h.left(); left != 0 {
				t.Errorf("%d new chats left, want none (held)", left)
			}
			if _, ok := h.groupWith(t, frankFBID, hankFBID); ok {
				t.Errorf("a group of Frank and Hank is held")
			}
		})
	}
}

// A group kept and never asked (the helper stopped before its turn) is
// failed notConnected at the next start, never refused (which Pllum reads
// as Meta saying no): nothing reached Meta, so its key may make it again.
// One asked and never answered is unknown; one whose group was made and
// whose message was never asked is failed notConnected, naming the group.
func TestAGroupNeverAskedIsFailedAtTheNextStart(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "connect")
	f := newFakeMeta()
	h := groupHarnessIn(t, dir, f, withNewGroups)
	req := func(otid string, members ...int64) []byte {
		var ids []string
		for _, m := range members {
			ids = append(ids, keyID(m))
		}
		b, err := json.Marshal(sendRequest{Text: canary + " hello", Kind: "text", OTID: otid,
			Group: &groupRequest{Members: ids, ThreadID: "5550000000000090", OTID: "5550000000000091"}})
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	made := keyID(madeGroup(7))
	if err := h.st.PutChat(Name, store.ChatInfo{ID: made, Kind: "group", Participants: []store.Participant{
		{ID: keyID(frankFBID)}, {ID: keyID(ivyFBID)}, {ID: keyID(selfFBID), IsSelf: true}}}); err != nil {
		t.Fatal(err)
	}
	for _, o := range []store.Outgoing{
		{ID: "otid:5550000000000077", ChatID: "newgroup:5550000000000077", Kind: outMessage, Client: "key-1", Request: req("5550000000000077", frankFBID, hankFBID)},
		{ID: "otid:5550000000000079", ChatID: "newgroup:5550000000000079", Kind: outMessage, Client: "key-2", Request: req("5550000000000079", ginaFBID, ivyFBID),
			Message: []byte(`{"groupAsked":true}`)},
		{ID: "otid:5550000000000081", ChatID: made, Kind: outMessage, Client: "key-3", Request: req("5550000000000081", frankFBID, ivyFBID),
			Message: []byte(`{"groupAsked":true}`)},
	} {
		o.MadeMs = start().UnixMilli()
		if err := h.st.PutOutgoing(Name, o); err != nil {
			t.Fatal(err)
		}
	}
	if err := h.m.newChats.TakeGroup(); err != nil { // the earlier run's count
		t.Fatal(err)
	}
	h.close()
	h2 := newHarnessOver(t, dir, f, withNewGroups)
	if left := h2.groupsLeft(); left != network.MessengerNewGroupsPerDay-1 {
		t.Errorf("%d groups left after the restart, want the count kept", left)
	}
	if st := h2.m.SendState("otid:5550000000000077"); st.State != network.SendFailed || st.Kind != wire.NotConnected || st.ChatID != "" {
		t.Errorf("a group never asked is %+v after a restart, want failed notConnected", st)
	}
	if st := h2.m.SendState("otid:5550000000000079"); st.State != network.SendUnknown {
		t.Errorf("a group asked is %+v after a restart, want unknown", st)
	}
	if st := h2.m.SendState("otid:5550000000000081"); st.State != network.SendFailed || st.Kind != wire.NotConnected || st.ChatID != made {
		t.Errorf("a made group whose message was never asked is %+v, want failed notConnected naming it", st)
	}
	// The never-asked one's key makes a new send; the asked one's answers
	// itself.
	h2.signIn(t)
	n := len(f.requests())
	if id, _, err := h2.sendGroup(t, canary+" hello", "key-2", ginaFBID, ivyFBID); id != "otid:5550000000000079" || err != nil {
		t.Errorf("the asked group's key answered %q %v", id, err)
	}
	if got := f.namesSince(n); len(got) != 0 {
		t.Errorf("the asked group's key asked %v", got)
	}
	if id, _, err := h2.sendGroup(t, canary+" hello", "key-1", frankFBID, hankFBID); err != nil || id == "otid:5550000000000077" {
		t.Errorf("the never-asked group's key answered %q %v, want a new send", id, err)
	}
}

// Review Focus 2, at the lowest layer the helper can reach: a group's
// creation is ExecuteTasks' one call to DoOneOffStream (see the top of this
// file), which writes the task once. Against a local socket that drops the
// connection on it, closes it with an error, or never answers, the
// CreateGroupTask's bytes arrive once, the socket dials nothing again, and
// the error is unclear (so the group is unknown, never asked again). With
// no socket open, nothing is written and the error is the one provable
// "never left".
func TestACreateGroupTaskIsWrittenOnce(t *testing.T) {
	create := validCreate()
	inner, queue := create.Create()
	task, err := json.Marshal(inner)
	if err != nil {
		t.Fatal(err)
	}
	if queue != "5550000000000001" {
		t.Fatalf("the task's queue is %q, want its thread", queue)
	}
	payload, err := json.Marshal(map[string]any{"label": create.GetLabel(), "payload": string(task), "queue_name": queue})
	if err != nil {
		t.Fatal(err)
	}
	marker := []byte("5550000000000002") // the task's OTID, in its payload
	if !strings.Contains(string(payload), string(marker)) || create.GetLabel() != "130" {
		t.Fatalf("the payload %s doesn't carry the task", payload)
	}
	for _, answer := range []string{"dropped", "closed", "silent"} {
		t.Run(answer, func(t *testing.T) { writtenOnce(t, answer, payload, marker) })
	}
	t.Run("no socket", func(t *testing.T) {
		s := dgw.NewSocket(dgw.SocketOptions{GetCookies: func() string { return "" }, WSURL: "ws://127.0.0.1:1/invented",
			Log: zerolog.Nop(), Facebook: true, UserID: "2000001"})
		_, err := s.DoOneOffStream(context.Background(), payload, false)
		if !errors.Is(err, dgw.ErrSocketNotOpen) || !neverLeft(err) || unsure(err) {
			t.Errorf("a stream with no socket gave %v, want the provable never-left", err)
		}
	})
	// Only that, and a writer with no client, is never-left.
	for _, err := range []error{context.DeadlineExceeded, dgw.ErrAckTimeout, dgw.ErrClosedBeforeTimeout, dgw.ErrReceiveTimeout,
		errors.New("invented"), dgw.ErrDial} {
		if neverLeft(err) {
			t.Errorf("%v counts as never left", err)
		}
	}
	if !neverLeft(messagix.ErrClientIsNil) {
		t.Errorf("a writer with no client counts as asked")
	}
}
