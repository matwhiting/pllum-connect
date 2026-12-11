package messenger

// New chats' tests. Every ID, name and text here is invented.
//
// What LSIssueNewTask carries (Task 12, Step 3). mautrix-meta v0.2611.0's
// connector starts a one-to-one in pkg/connector/startchat.go:
// ResolveIdentifier(createChat) asks a CreateThreadTask (sync group 1,
// nothing forced) and then CreateWhatsAppDM, which asks a
// CreateWhatsAppThreadTask (ENCRYPTED_OVER_WA_ONE_TO_ONE, in the inbox) and
// runs every LSIssueNewTask in its answer as it comes. An LSIssueNewTask
// (pkg/messagix/table/task.go) is Meta's own task, its kind only in its
// Context (the label) and its payload raw JSON: neither the library nor the
// connector names a kind it carries. So the helper admits none
// (newChatSubtasks is empty): each is refused before the library, counted
// on the diagnostics line by name ("unnamed" when the library has no name
// for its label), and the new chat goes on to its encrypted message, as the
// connector goes on when CreateWhatsAppDM fails. Task 15's hand test reads
// that line.

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"go.mau.fi/mautrix-meta/pkg/messagix"
	"go.mau.fi/mautrix-meta/pkg/messagix/httpclient"
	"go.mau.fi/mautrix-meta/pkg/messagix/socket"
	"go.mau.fi/mautrix-meta/pkg/messagix/table"
	"go.mau.fi/whatsmeow"
	watypes "go.mau.fi/whatsmeow/types"

	"github.com/matwhiting/pllum-connect/internal/network"
	"github.com/matwhiting/pllum-connect/internal/store"
	"github.com/matwhiting/pllum-connect/internal/wire"
)

// frankFBID is a member of groupOne with no one-to-one with him.
const frankFBID int64 = 2000077

var frankChat = keyID(frankFBID) + oneToOneSuffix

// withNewChats gives the harness's network new chats (--new-chats
// messenger).
func withNewChats(h *harness) { h.m.WithNewChats() }

// withMembers makes groupOne's members, as the inbox lists them, him and
// these people (each named).
func withMembers(f *fakeMeta, fbids ...int64) {
	tbl := inbox()
	tbl.LSAddParticipantIdToGroupThread = []*table.LSAddParticipantIdToGroupThread{{ThreadKey: groupOne, ContactId: selfFBID}}
	for i, fbid := range fbids {
		tbl.LSAddParticipantIdToGroupThread = append(tbl.LSAddParticipantIdToGroupThread,
			&table.LSAddParticipantIdToGroupThread{ThreadKey: groupOne, ContactId: fbid})
		tbl.LSDeleteThenInsertContact = append(tbl.LSDeleteThenInsertContact,
			&table.LSDeleteThenInsertContact{Id: fbid, Name: fmt.Sprintf("Invented Person %d", i)})
	}
	f.table = tbl
}

// newChatHarness is a signed-in network, its encrypted side live, whose
// inbox's groupOne has Frank in it (and no one-to-one with him).
func newChatHarness(t *testing.T, opts ...func(*harness)) *harness {
	t.Helper()
	f := newFakeMeta()
	withMembers(f, frankFBID)
	h := newHarnessOver(t, t.TempDir()+"/connect", f, opts...)
	h.signIn(t)
	return h
}

// sendTo sends text to the person with this FBID under key, and waits for
// it to go.
func (h *harness) sendTo(t *testing.T, fbid int64, text, key string) (id, chat string, err error) {
	t.Helper()
	id, chat, err = h.m.SendTo(context.Background(), network.Outgoing{To: &network.Recipient{UserID: keyID(fbid)}, Text: text, ClientID: key})
	h.sends(t)
	h.settle()
	return id, chat, err
}

// namesSince are the names of the requests made since the first n.
func (f *fakeMeta) namesSince(n int) []string {
	var out []string
	for _, c := range f.requests()[n:] {
		out = append(out, c.name)
	}
	return out
}

func (h *harness) left() int { return h.m.newChats.Left() }

func TestMessengerNewChatNeedsTheFlag(t *testing.T) {
	h := newChatHarness(t) // no WithNewChats
	n := len(h.f.requests())
	if _, _, err := h.sendTo(t, frankFBID, canary+" hello", "key-1"); wire.KindOf(err) != wire.Unsupported {
		t.Errorf("send to a person without the flag gave %v, want unsupported", err)
	}
	if _, _, err := h.m.ChatWith(context.Background(), network.Recipient{UserID: keyID(aliceFBID)}); wire.KindOf(err) != wire.Unsupported {
		t.Errorf("chatWith without the flag gave %v, want unsupported", err)
	}
	if got := h.f.namesSince(n); len(got) != 0 {
		t.Errorf("asked %v without the flag", got)
	}
}

// Review Focus 2: the first message goes by SendFBMessage to
// "<FBID>@msgr", after the two creation tasks; no SendMessageTask.
func TestMessengerNewChatIsEncrypted(t *testing.T) {
	h := newChatHarness(t, withNewChats)
	if _, ok, err := h.m.ChatWith(context.Background(), network.Recipient{UserID: keyID(frankFBID)}); ok || err != nil {
		t.Fatalf("chatWith Frank before any chat: ok %v, err %v", ok, err)
	}
	n := len(h.f.requests())
	tasks := len(h.f.written())
	id, chat, err := h.sendTo(t, frankFBID, canary+" first hello", "key-1")
	if err != nil {
		t.Fatalf("SendTo: %v", err)
	}
	if chat != "" {
		t.Errorf("a new chat answered chat %q before Meta took the message", chat)
	}
	if got := h.f.namesSince(n); !reflect.DeepEqual(got, []string{"CreateThreadTask", "CreateWhatsAppThreadTask", "SendFBMessage"}) {
		t.Fatalf("asked %v, want the two creation tasks then SendFBMessage", got)
	}
	gaps(t, h.f.requests()[n:])
	written := h.f.written()[tasks:]
	ct, ok1 := written[0].(*socket.CreateThreadTask)
	wt, ok2 := written[1].(*socket.CreateWhatsAppThreadTask)
	if !ok1 || !ok2 || ct.ThreadFBID != frankFBID || ct.SyncGroup != 1 || ct.ForceUpsert != 0 ||
		wt.WAJID != frankFBID || wt.ThreadType != table.ENCRYPTED_OVER_WA_ONE_TO_ONE || wt.FolderType != table.INBOX {
		t.Errorf("the creation tasks were %+v", written)
	}
	if got := h.f.count("SendMessageTask"); got != 0 {
		t.Errorf("%d SendMessageTasks were asked: a new chat went unencrypted", got)
	}
	h.f.mu.Lock()
	last := h.f.fbSends[len(h.f.fbSends)-1]
	h.f.mu.Unlock()
	if last.to != watypes.NewJID(keyID(frankFBID), watypes.MessengerServer) || string(last.id) != id {
		t.Errorf("the message went to %v as %q, want %s as %q", last.to, last.id, frankChat, id)
	}
	if st := h.m.SendState(id); st.State != network.SendSent {
		t.Errorf("the send is %+v, want sent", st)
	}
	c := h.chat(t, frankChat)
	if c.Kind != "single" || !hasPerson(c, keyID(frankFBID)) {
		t.Errorf("the new chat is %+v, want a one-to-one with Frank", c)
	}
	if !h.m.hasEncryptedSide(frankChat) {
		t.Errorf("the new chat has no encrypted side")
	}
	if l, ok := h.line(t, frankChat, id); !ok || !l.FromMe || l.Text != canary+" first hello" {
		t.Errorf("his line in the new chat is %+v, %v", l, ok)
	}
	if got, ok, _ := h.m.ChatWith(context.Background(), network.Recipient{UserID: keyID(frankFBID)}); !ok || got != frankChat {
		t.Errorf("chatWith Frank after the send = %q, %v", got, ok)
	}
	if left := h.left(); left != network.MessengerNewChatsPerDay-1 {
		t.Errorf("left %d, want one new chat counted", left)
	}
	// A repeat under the key is the same send: nothing asked, the chat now
	// named.
	m := len(h.f.requests())
	id2, chat2, err := h.sendTo(t, frankFBID, canary+" first hello", "key-1")
	if err != nil || id2 != id || chat2 != frankChat {
		t.Errorf("the repeat answered %q %q %v, want %q %q", id2, chat2, err, id, frankChat)
	}
	if got := h.f.namesSince(m); len(got) != 0 {
		t.Errorf("the repeat asked %v", got)
	}
	// Then, the next message to him is an ordinary encrypted send.
	if _, chat3, err := h.sendTo(t, frankFBID, canary+" again", "key-2"); err != nil || chat3 != frankChat {
		t.Errorf("the next send answered %q %v", chat3, err)
	}
	if got := h.f.count("CreateThreadTask"); got != 1 {
		t.Errorf("CreateThreadTask was asked %d times, want once", got)
	}
	if left := h.left(); left != network.MessengerNewChatsPerDay-1 {
		t.Errorf("left %d after an ordinary send, want it uncounted", left)
	}
}

func hasPerson(c store.Chat, id string) bool {
	for _, p := range c.Participants {
		if p.ID == id && !p.IsSelf {
			return true
		}
	}
	return false
}

func TestMessengerExistingChatIsAnOrdinarySend(t *testing.T) {
	h := newChatHarness(t, withNewChats)
	n := len(h.f.requests())
	id, chat, err := h.sendTo(t, aliceFBID, canary+" hello", "key-1")
	if err != nil || chat != aliceChat {
		t.Fatalf("SendTo Alice answered %q %v, want her chat", chat, err)
	}
	if got := h.f.namesSince(n); !reflect.DeepEqual(got, []string{"SendFBMessage"}) {
		t.Errorf("asked %v, want the send alone", got)
	}
	if st := h.m.SendState(id); st.State != network.SendSent {
		t.Errorf("the send is %+v", st)
	}
	if left := h.left(); left != network.MessengerNewChatsPerDay {
		t.Errorf("left %d, want nothing counted", left)
	}
}

func TestMessengerNewChatNeedsTheEncryptedSocket(t *testing.T) {
	h := newChatHarness(t, withNewChats)
	h.m.mu.Lock()
	gen := h.m.runs.Gen
	h.m.mu.Unlock()
	h.m.e2eeUp(gen, false)
	n := len(h.f.requests())
	if _, _, err := h.sendTo(t, frankFBID, canary+" hello", "key-1"); wire.KindOf(err) != wire.NotConnected {
		t.Errorf("a new chat with the encrypted socket down gave %v, want notConnected", err)
	}
	if got := h.f.namesSince(n); len(got) != 0 {
		t.Errorf("asked %v", got)
	}
	if left := h.left(); left != network.MessengerNewChatsPerDay {
		t.Errorf("left %d, want nothing counted", left)
	}

	// A new chat in line when the socket goes down is not sent at all.
	h.m.e2eeUp(gen, true)
	h.f.hook = func(name string) {
		if name == "CreateWhatsAppThreadTask" {
			h.m.e2eeUp(gen, false)
		}
	}
	h.f.setErr("SendFBMessage", whatsmeow.ErrNotConnected)
	id, _, err := h.sendTo(t, frankFBID, canary+" hello", "key-2")
	if err != nil {
		t.Fatalf("SendTo: %v", err)
	}
	if st := h.m.SendState(id); st.State != network.SendFailed || st.Kind != wire.NotConnected {
		t.Errorf("the send is %+v, want failed notConnected", st)
	}
	if got := h.f.count("SendMessageTask"); got != 0 {
		t.Errorf("%d SendMessageTasks were asked", got)
	}
	if _, ok := h.st.ChatFor(Name, frankChat); ok {
		t.Errorf("a chat was stored for a new chat not sent")
	}
}

// The task gate: outside a new chat, and without the flag, each creation
// task (and any follow-up task) is refused before the library.
func TestTheGateAdmitsThreadCreationOnlyInANewChat(t *testing.T) {
	creation := []socket.Task{
		&socket.CreateThreadTask{ThreadFBID: frankFBID, SyncGroup: 1},
		&socket.CreateWhatsAppThreadTask{WAJID: frankFBID, ThreadType: table.ENCRYPTED_OVER_WA_ONE_TO_ONE, FolderType: table.INBOX},
	}
	plain, inChat := context.Background(), withNewChat(context.Background())
	w := metaWriter{} // no client: a task that passes the gate ends at ErrClientIsNil
	for _, task := range creation {
		if _, err := w.ExecuteTasks(plain, task); !errors.Is(err, errNotAllowed) {
			t.Errorf("outside a new chat the writer gave %T %v, want refused", task, err)
		}
		if _, err := w.ExecuteTasks(inChat, task); !errors.Is(err, messagix.ErrClientIsNil) {
			t.Errorf("inside a new chat the writer gave %T %v, want it through the gate", task, err)
		}
		if _, err := w.ExecuteTasks(inChat, task, task); !errors.Is(err, errNotAllowed) {
			t.Errorf("two tasks at once were taken")
		}
	}
	for _, task := range []socket.Task{&socket.CreateGroupTask{}, &socket.SearchUserTask{}, &socket.FetchThreadsTask{}} {
		if _, err := w.ExecuteTasks(inChat, task); !errors.Is(err, errNotAllowed) {
			t.Errorf("inside a new chat %T was taken: %v", task, err)
		}
	}

	for _, on := range []bool{false, true} {
		opts := []func(*harness){}
		if on {
			opts = append(opts, withNewChats)
		}
		h := newChatHarness(t, opts...)
		gen, fw := h.m.writer()
		n := len(h.f.requests())
		for _, task := range creation {
			ctxs := []context.Context{plain}
			if !on {
				ctxs = append(ctxs, inChat)
			}
			for _, ctx := range ctxs {
				if _, ran, _, err := h.m.execute(ctx, gen, fw, task); ran || !errors.Is(err, errNotAllowed) {
					t.Errorf("flag %v, new chat %v: %T ran %v, %v; want refused", on, inNewChat(ctx), task, ran, err)
				}
			}
		}
		if got := h.f.namesSince(n); len(got) != 0 {
			t.Errorf("flag %v: asked %v", on, got)
		}
	}
}

func TestAnUnknownSubtaskIsRefused(t *testing.T) {
	sub := &table.LSIssueNewTask{QueueName: "invented_queue_123456", Context: 999999, TaskValue: `{"invented":1}`}
	if _, err := (metaWriter{}).ExecuteTasks(withNewChat(context.Background()), sub); !errors.Is(err, errNotAllowed) {
		t.Errorf("an unknown follow-up task passed the writer's gate: %v", err)
	}
	h := newChatHarness(t, withNewChats)
	h.f.taskAnswer = func(task socket.Task) *table.LSTable {
		if _, ok := task.(*socket.CreateWhatsAppThreadTask); ok {
			return &table.LSTable{LSIssueNewTask: []*table.LSIssueNewTask{sub}}
		}
		return nil
	}
	n := len(h.f.requests())
	id, _, err := h.sendTo(t, frankFBID, canary+" hello", "key-1")
	if err != nil {
		t.Fatalf("SendTo: %v", err)
	}
	if got := h.f.namesSince(n); !reflect.DeepEqual(got, []string{"CreateThreadTask", "CreateWhatsAppThreadTask", "SendFBMessage"}) {
		t.Errorf("asked %v, want the follow-up task never asked", got)
	}
	if st := h.m.SendState(id); st.State != network.SendSent {
		t.Errorf("the send is %+v, want sent", st)
	}
	text := h.diagText(t)
	if !strings.Contains(text, `new chat: 1 follow-up tasks not asked: unnamed (queue "invented_queue_#")`) {
		t.Errorf("the diagnostics hold no line for the refused follow-up task:\n%s", text)
	}
	if regexp.MustCompile(`[0-9]{5,}`).MatchString(strings.Join(lineWith(text, "new chat:"), "\n")) {
		t.Errorf("the new chat's diagnostics line holds a number: %q", lineWith(text, "new chat:"))
	}
}

// lineWith are the lines of text that hold what.
func lineWith(text, what string) []string {
	var out []string
	for _, l := range strings.Split(text, "\n") {
		if strings.Contains(l, what) {
			_, l, _ = strings.Cut(l, " ") // past the line's own timestamp
			out = append(out, l)
		}
	}
	return out
}

func TestMessengerCapsAtFive(t *testing.T) {
	people := make([]int64, 7)
	for i := range people {
		people[i] = 2000101 + int64(i)
	}
	f := newFakeMeta()
	withMembers(f, people...)
	h := newHarnessOver(t, t.TempDir()+"/connect", f, withNewChats)
	h.signIn(t)
	for i := range network.MessengerNewChatsPerDay {
		if _, _, err := h.sendTo(t, people[i], canary+" hello", fmt.Sprintf("key-%d", i)); err != nil {
			t.Fatalf("new chat %d: %v", i+1, err)
		}
	}
	n := len(h.f.requests())
	if _, _, err := h.sendTo(t, people[5], canary+" hello", "key-5"); wire.KindOf(err) != wire.DailyCap {
		t.Fatalf("the sixth new chat gave %v, want dailyCap", err)
	}
	if got := h.f.namesSince(n); len(got) != 0 {
		t.Errorf("past the cap the network was asked %v", got)
	}
	if got := h.f.count("SendFBMessage"); got != network.MessengerNewChatsPerDay {
		t.Errorf("%d messages sent, want %d", got, network.MessengerNewChatsPerDay)
	}
	// The next local day starts over.
	h.f.clock.Advance(24 * time.Hour)
	if _, _, err := h.sendTo(t, people[5], canary+" hello", "key-6"); err != nil {
		t.Errorf("a new chat the next day: %v", err)
	}
}

// Review Focus 2: Meta's pushback on a new chat holds Messenger's new chats
// and queue a day, and Instagram's (the peer) too; Instagram's pushback
// (HoldQueue) holds Messenger's new chats.
func TestAPushbackHoldsBothMetaNetworksNewChats(t *testing.T) {
	peer := &holdRecorder{}
	h := newChatHarness(t, withNewChats, withQueue(false), func(h *harness) { h.m.HoldWith(peer) })
	h.f.setErr("CreateThreadTask", httpclient.ErrCheckpointRequired)
	pushed := h.f.clock.Now()
	id, _, err := h.sendTo(t, frankFBID, canary+" hello", "key-1")
	if err != nil {
		t.Fatalf("SendTo: %v", err)
	}
	if st := h.m.SendState(id); st.State != network.SendFailed || st.Kind != wire.Refused {
		t.Errorf("the send is %+v, want failed refused", st)
	}
	for _, name := range []string{"CreateWhatsAppThreadTask", "SendFBMessage"} {
		if got := h.f.count(name); got != 0 {
			t.Errorf("%s was asked %d times after the checkpoint", name, got)
		}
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
		t.Errorf("Instagram's queue and new chats were held with %v, want a checkpoint", got)
	}
	if left := h.left(); left != 0 {
		t.Errorf("after the checkpoint %d new chats are left, want 0", left)
	}

	h2 := newChatHarness(t, withNewChats)
	h2.m.HoldQueue(wire.RateLimited)
	if left := h2.left(); left != 0 {
		t.Errorf("after Instagram's pushback %d new chats are left, want 0", left)
	}
	n := len(h2.f.requests())
	if _, _, err := h2.sendTo(t, frankFBID, canary+" hello", "key-1"); wire.KindOf(err) != wire.NewChatHold {
		t.Errorf("a new chat during the hold gave %v, want newChatHold", err)
	}
	if got := h2.f.namesSince(n); len(got) != 0 {
		t.Errorf("during the hold the network was asked %v", got)
	}
}

func TestARefusedMessengerNewChatHoldsNewChats(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func(f *fakeMeta)
		asked []string
	}{
		{"thread refused", func(f *fakeMeta) {
			f.taskAnswer = func(task socket.Task) *table.LSTable {
				if _, ok := task.(*socket.CreateThreadTask); ok {
					return &table.LSTable{LSIssueNewError: []*table.LSIssueNewError{{ErrorTitle: "invented"}}}
				}
				return nil
			}
		}, []string{"CreateThreadTask"}},
		{"message refused", func(f *fakeMeta) { f.setErr("SendFBMessage", whatsmeow.ErrServerReturnedError) },
			[]string{"CreateThreadTask", "CreateWhatsAppThreadTask", "SendFBMessage"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newChatHarness(t, withNewChats)
			tc.setup(h.f)
			n := len(h.f.requests())
			id, _, err := h.sendTo(t, frankFBID, canary+" hello", "key-1")
			if err != nil {
				t.Fatalf("SendTo: %v", err)
			}
			if got := h.f.namesSince(n); !reflect.DeepEqual(got, tc.asked) {
				t.Errorf("asked %v, want %v", got, tc.asked)
			}
			if st := h.m.SendState(id); st.State != network.SendFailed || st.Kind != wire.Refused {
				t.Errorf("the send is %+v, want failed refused", st)
			}
			if _, ok := h.st.ChatFor(Name, frankChat); ok {
				t.Errorf("a chat was stored for a refused new chat")
			}
			if left := h.left(); left != 0 {
				t.Errorf("after a refusal %d new chats are left, want none (held)", left)
			}
			m := len(h.f.requests())
			if id2, _, err := h.sendTo(t, frankFBID, canary+" hello", "key-1"); id2 != id || err != nil {
				t.Errorf("the repeat answered %q %v, want %q", id2, err, id)
			}
			if got := h.f.namesSince(m); len(got) != 0 {
				t.Errorf("the repeat asked %v", got)
			}
		})
	}
}

// A first message that may have reached Meta is unknown, never sent
// again. That includes whatsmeow's "not connected": SendFBMessage answers
// it after the frame went out too (sendfb.go: a cut connection's
// retryFrame, request.go, finding no socket once its reconnect wait ends),
// so it never proves the message stayed on the Mac (the C1 follow-up of
// the phase 4 review).
func TestMessengerNewChatIsAskedOnce(t *testing.T) {
	for _, sendErr := range []error{whatsmeow.ErrMessageTimedOut, whatsmeow.ErrNotConnected} {
		t.Run(sendErr.Error(), func(t *testing.T) { newChatAskedOnce(t, sendErr) })
	}
}

func newChatAskedOnce(t *testing.T, sendErr error) {
	dir := t.TempDir() + "/connect"
	f := newFakeMeta()
	withMembers(f, frankFBID)
	h := newHarnessOver(t, dir, f, withNewChats)
	h.signIn(t)
	f.setErr("SendFBMessage", sendErr)
	id, _, err := h.sendTo(t, frankFBID, canary+" hello", "key-1")
	if err != nil {
		t.Fatalf("SendTo: %v", err)
	}
	if st := h.m.SendState(id); st.State != network.SendUnknown {
		t.Errorf("an unclear new chat is %+v, want unknown", st)
	}
	f.setErr("SendFBMessage", nil)
	// Nothing sends it again: not time, not a nudge, not a repeat, not a
	// restart.
	h.f.clock.Advance(time.Hour)
	h.m.Nudge()
	h.settle()
	if id2, _, err := h.sendTo(t, frankFBID, canary+" hello", "key-1"); id2 != id || err != nil {
		t.Errorf("the repeat answered %q %v, want %q", id2, err, id)
	}
	h.close()
	h = newHarnessOver(t, dir, f, withNewChats)
	h.signIn(t)
	if id2, _, err := h.sendTo(t, frankFBID, canary+" hello", "key-1"); id2 != id || err != nil {
		t.Errorf("the repeat after a restart answered %q %v, want %q", id2, err, id)
	}
	if st := h.m.SendState(id); st.State != network.SendUnknown {
		t.Errorf("after a restart the new chat is %+v, want unknown", st)
	}
	for _, name := range []string{"CreateThreadTask", "CreateWhatsAppThreadTask", "SendFBMessage"} {
		if got := f.count(name); got != 1 {
			t.Errorf("%s was asked %d times, want once", name, got)
		}
	}
	if _, ok := h.st.ChatFor(Name, frankChat); ok {
		t.Errorf("a chat was stored for an unclear new chat")
	}
}

func TestMessengerNewChatAsksNothingForAStranger(t *testing.T) {
	h := newChatHarness(t, withNewChats)
	n := len(h.f.requests())
	for _, o := range []network.Outgoing{
		{To: &network.Recipient{UserID: "2000999"}, Text: "x", ClientID: "key-1"},              // no listing named them
		{To: &network.Recipient{Phone: "+10000000001"}, Text: "x", ClientID: "key-2"},          // a number
		{To: &network.Recipient{UserID: keyID(frankFBID) + "@msgr"}, Text: "x", ClientID: "k"}, // not an FBID
		{To: &network.Recipient{UserID: keyID(frankFBID)}, File: "/invented/photo.jpg", ClientID: "key-3"},
		{To: &network.Recipient{UserID: keyID(selfFBID)}, Text: "x", ClientID: "key-4"},
	} {
		if _, _, err := h.m.SendTo(context.Background(), o); err == nil {
			t.Errorf("SendTo %+v was taken", o.To)
		}
	}
	if got := h.f.namesSince(n); len(got) != 0 {
		t.Errorf("asked %v", got)
	}
	if left := h.left(); left != network.MessengerNewChatsPerDay {
		t.Errorf("left %d, want nothing counted", left)
	}
}

// newThreadListed is a main-socket table listing Frank's encrypted thread,
// with no line in it, as Meta might push it once the creation tasks made it.
func newThreadListed() *table.LSTable {
	return &table.LSTable{
		LSDeleteThenInsertThread: []*table.LSDeleteThenInsertThread{
			thread(frankFBID, table.ENCRYPTED_OVER_WA_ONE_TO_ONE, time.Date(2026, 3, 2, 9, 0, 0, 0, time.UTC), "inbox"),
		},
		LSAddParticipantIdToGroupThread: []*table.LSAddParticipantIdToGroupThread{
			{ThreadKey: frankFBID, ContactId: frankFBID}, {ThreadKey: frankFBID, ContactId: selfFBID},
		},
	}
}

// Review Focus 3 (ruling: a new chat is never stored empty, Messenger
// included): Meta listing the new thread before his message is taken
// stores nothing; it is stored, with his line, once the message is taken.
func TestANewChatsThreadListedEarlyIsNotStoredEmpty(t *testing.T) {
	h := newChatHarness(t, withNewChats)
	storedEarly := false
	h.f.hook = func(name string) {
		if name == "CreateWhatsAppThreadTask" {
			h.f.last().dispatch(newThreadListed())
			_, storedEarly = h.st.ChatFor(Name, frankChat)
		}
	}
	id, _, err := h.sendTo(t, frankFBID, canary+" hello", "key-1")
	if err != nil {
		t.Fatalf("SendTo: %v", err)
	}
	if storedEarly {
		t.Errorf("the new thread was stored before his message was taken")
	}
	if st := h.m.SendState(id); st.State != network.SendSent {
		t.Fatalf("the send is %+v, want sent", st)
	}
	if _, ok := h.line(t, frankChat, id); !ok {
		t.Errorf("his line is not in the new chat")
	}
	// Listed again now, it is stored as any thread.
	h.f.hook = nil
	h.f.last().dispatch(newThreadListed())
	if c := h.chat(t, frankChat); c.Kind != "single" {
		t.Errorf("the chat is %+v after a later listing", c)
	}
}

// A new chat whose message is not taken leaves its thread only on Meta: a
// listing during it, or after it, stores nothing.
func TestAFailedNewChatsThreadIsNeverStored(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want network.SendState
	}{
		{"refused", whatsmeow.ErrServerReturnedError, network.SendState{State: network.SendFailed, Kind: wire.Refused, FailStep: "send"}},
		{"unclear", whatsmeow.ErrMessageTimedOut, network.SendState{State: network.SendUnknown}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newChatHarness(t, withNewChats)
			h.f.hook = func(name string) {
				if name == "CreateWhatsAppThreadTask" {
					h.f.last().dispatch(newThreadListed())
				}
			}
			h.f.setErr("SendFBMessage", tc.err)
			id, _, err := h.sendTo(t, frankFBID, canary+" hello", "key-1")
			if err != nil {
				t.Fatalf("SendTo: %v", err)
			}
			if st := h.m.SendState(id); st != tc.want {
				t.Errorf("the send is %+v, want %+v", st, tc.want)
			}
			h.f.hook = nil
			h.f.last().dispatch(newThreadListed())
			h.settle()
			if _, ok := h.st.ChatFor(Name, frankChat); ok {
				t.Errorf("an empty chat was stored for the failed new chat")
			}
			// A line from Frank in that thread stores it, with the line.
			at := h.f.clock.Now()
			tbl := newThreadListed()
			tbl.LSUpsertMessage = history(frankFBID, false, line("mid.$invented-f1", frankFBID, at, canary+" reply")).LSUpsertMessage
			h.f.last().dispatch(tbl)
			if _, ok := h.line(t, frankChat, "mid.$invented-f1"); !ok {
				t.Errorf("a thread with a line in it was not stored")
			}
		})
	}
}

// New chats refuse under any of Messenger's pushback holds, whichever
// feature wrote it and whether or not new chats were on then: a Meta
// pushback met with nothing else on (which holds searches), the history
// queue's hold. A plain search refusal holds searches alone.
func TestMessengerNewChatsHoldUnderAnyPushbackHold(t *testing.T) {
	plant := func(key string, kind wire.Kind) func(h *harness) {
		return func(h *harness) {
			until := h.f.clock.Now().Add(20 * time.Hour).UnixMilli()
			if err := h.st.PutNetworkValue(Name, key, strconv.FormatInt(until, 10)+"\n"+string(kind)); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, tc := range []struct {
		name string
		hold func(h *harness) // with new chats off
		held bool
	}{
		{"a pushback with nothing on", func(h *harness) { h.m.queuePushedBack(wire.RateLimited) }, true},
		{"the queue's hold", plant("hq.hold", wire.Checkpoint), true},
		{"a search pushback's hold", plant("ps.hold", wire.RateLimited), true},
		{"a search refusal's hold", plant("ps.hold", wire.Refused), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "connect")
			h := newHarnessOver(t, dir, newFakeMeta()) // new chats off
			tc.hold(h)
			h.close()

			f := newFakeMeta()
			withMembers(f, frankFBID)
			h2 := newHarnessOver(t, dir, f, withNewChats)
			h2.signIn(t)
			if !tc.held {
				if left := h2.left(); left != network.MessengerNewChatsPerDay {
					t.Errorf("%d new chats left, want them untouched", left)
				}
				return
			}
			if left := h2.left(); left != 0 {
				t.Errorf("%d new chats left during the hold, want none", left)
			}
			n := len(h2.f.requests())
			if _, _, err := h2.sendTo(t, frankFBID, canary+" hello", "key-1"); wire.KindOf(err) != wire.NewChatHold {
				t.Errorf("a new chat during the hold gave %v, want newChatHold", err)
			}
			if got := h2.f.namesSince(n); len(got) != 0 {
				t.Errorf("asked %v during the hold", got)
			}
		})
	}
}
