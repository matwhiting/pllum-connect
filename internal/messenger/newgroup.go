package messenger

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strconv"
	"strings"

	"go.mau.fi/mautrix-meta/pkg/messagix"
	"go.mau.fi/mautrix-meta/pkg/messagix/dgw"
	"go.mau.fi/mautrix-meta/pkg/messagix/methods"
	"go.mau.fi/mautrix-meta/pkg/messagix/socket"
	"go.mau.fi/mautrix-meta/pkg/messagix/table"

	"github.com/matwhiting/pllum-connect/internal/network"
	"github.com/matwhiting/pllum-connect/internal/store"
	"github.com/matwhiting/pllum-connect/internal/wire"
	"github.com/matwhiting/pllum-connect/internal/writefail"
)

// New groups. A send to several people (SendToGroup) goes into the group
// the store holds with exactly these people and him (GroupWith, groups.go),
// if there is one, as an ordinary send counted nowhere. Otherwise it is a
// new group, only with --new-groups messenger, which needs --new-chats
// messenger (WithNewGroups after WithNewChats; else unsupported). A new
// Messenger group is NOT end-to-end encrypted: mautrix-meta v0.2611.0 makes
// only an unencrypted group (its connector's CreateGroup, a
// CreateGroupTask over the main socket), as Messenger's web client does.
// It has 2 to network.MaxGroupMembers people a Messenger listing already
// named (anyone else is notFound, and nothing is asked: a group never
// searches or looks a person up), no name (Messenger names a new group by
// its members; naming one is another task, which the helper never asks),
// his text, and the caller's key (required).
//
// It is counted first (network.NewChats.TakeGroup: at most
// network.MessengerNewGroupsPerDay a local day, each also one of the day's
// new chats, none during any of Messenger's holds), kept in the outbox, and
// made in the background as one job through the pace, sends one at a time:
// one CreateGroupTask with only the members' FBIDs, a new optimistic thread
// ID, a threading ID of its own, source 0 and send type 8, as the
// connector builds it; the group stored the moment Meta names it (every
// member sees it then), under the thread Meta's answer replaces the asked
// one with (LSReplaceOptimisticThread, ThreadKey1 the asked thread,
// ThreadKey2 the group); then his text into that thread by the main
// socket's SendMessageTask, as any unencrypted group's line goes. Those two
// are its only requests: follow-up tasks Meta's answer issues
// (LSIssueNewTask) are never asked, only counted on the diagnostics line.
// Before it asks, the job reads the flag, the store and the hold again: a
// group with exactly these people made meanwhile (another key's) takes the
// message as an ordinary send, its counts given back; a hold begun since,
// or during its wait in the pace (read again right before the task
// leaves), asks nothing and gives the counts back.
//
// The task gate (allowedWrite) admits a CreateGroupTask only under a new
// group's context mark, which only this job makes, and only as it builds
// one; execute refuses it without --new-groups messenger.
//
// Nothing is asked twice: ExecuteTasks writes the task once and never
// again (newgroup_test.go's header), and the job asks it once. Meta
// rejecting the group (an LSIssueNewError row), naming a thread the store
// holds as another chat, or refusing its first message fails the send
// refused and holds new chats and groups a day, Messenger's and
// Instagram's (holdBothMeta); a pushback has held them already
// (queuePushedBack). Once the task may have left the Mac, anything but
// Meta's readable answer is unknown, never asked again. Only the provable
// "never left" (no socket open, so not a byte was written: neverLeft), or a
// request the pace, a hold or the run never let go, fails with nothing
// held, its counts given back, and its key may make it again. A group the
// helper stopped before its turn is failed notConnected at the next start,
// keeping its counts. A group whose first message fails stays stored and
// named by sendStatus; trying again is a send into it by its chat ID.

// newGroupPrefix starts the chat a new group's send is kept under until
// Meta has made the group: newgroup:<the message's threading ID>. It is no
// thread key, so nothing is ever sent to it.
const newGroupPrefix = "newgroup:"

// The CreateGroupTask's send payload, as the connector sets it.
const (
	groupSource   = 0
	groupSendType = 8
)

// groupRequest is what a new group's send keeps of the group: its members
// by FBID, in the order asked, and the creation's own optimistic thread ID
// and offline threading ID.
type groupRequest struct {
	Members  []string `json:"members"`
	ThreadID string   `json:"threadID"`
	OTID     string   `json:"otid"`
}

var _ network.NewGroupSender = (*Messenger)(nil)

// newGroupKey marks a new group's context: only under it does the task gate
// admit a CreateGroupTask.
type newGroupKey struct{}

// withNewGroup is ctx marked as a new group's.
func withNewGroup(ctx context.Context) context.Context {
	return context.WithValue(ctx, newGroupKey{}, true)
}

// inNewGroup reports whether ctx is a new group's.
func inNewGroup(ctx context.Context) bool {
	on, _ := ctx.Value(newGroupKey{}).(bool)
	return on
}

// newGroupTask reports whether a task is one a new group may ask: a
// CreateGroupTask exactly as deliverGroup builds it (2 to
// network.MaxGroupMembers people, each a positive FBID once, a positive
// optimistic thread ID, a decimal threading ID, source 0, send type 8).
func newGroupTask(task socket.Task) bool {
	t, ok := task.(*socket.CreateGroupTask)
	if !ok || t == nil || len(t.Participants) < 2 || len(t.Participants) > network.MaxGroupMembers {
		return false
	}
	seen := map[int64]bool{}
	for _, p := range t.Participants {
		if p <= 0 || seen[p] {
			return false
		}
		seen[p] = true
	}
	p := t.SendPayload
	otid, err := strconv.ParseInt(p.OTID, 10, 64)
	return p.ThreadID > 0 && err == nil && otid > 0 && keyID(otid) == p.OTID && p.Source == groupSource && p.SendType == groupSendType
}

// WithNewGroups lets the network start new groups (--new-groups
// messenger). It needs new chats: call it after WithNewChats, and before
// Start. Without new chats it turns nothing on.
func (m *Messenger) WithNewGroups() *Messenger {
	if m.newChats != nil {
		m.newChats.GroupsPerDay = network.MessengerNewGroupsPerDay
		m.newGroups = true
	}
	return m
}

// SendToGroup sends o (text only) to the people o.Group names (see the top
// of this file). It answers the group's chat ID when the store holds it,
// else "" (a new group, until it is made). A repeat under the caller's key
// answers the send it made and asks nothing, whatever became of it, unless
// it was a new group that never reached Meta.
func (m *Messenger) SendToGroup(ctx context.Context, o network.Outgoing) (string, string, error) {
	if !m.newGroups || m.newChats == nil {
		return "", "", writefail.At(writefail.StepRequest, errUnsupported)
	}
	if o.Group == nil || o.ChatID != "" || o.To != nil || !o.Group.Valid() || o.Group.Name != "" ||
		o.ClientID == "" || strings.TrimSpace(o.Text) == "" || o.File != "" || o.ReplyTo != "" {
		return "", "", writefail.At(writefail.StepRequest, errBadRequest)
	}
	_, self := m.self()
	members := make([]string, len(o.Group.Members))
	ids := make([][]string, len(o.Group.Members))
	for i, r := range o.Group.Members {
		fbid, err := personFBID(r)
		if err != nil {
			return "", "", writefail.At(writefail.StepRequest, err)
		}
		if fbid == self {
			return "", "", writefail.At(writefail.StepRequest, errBadRequest)
		}
		members[i] = keyID(fbid)
		ids[i] = []string{members[i]}
	}
	m.ncmu.Lock()
	defer m.ncmu.Unlock()
	if id, chat, done, err := m.repeatGroup(o.ClientID, members); err != nil || done {
		return id, chat, writefail.At(writefail.StepRequest, err)
	}
	if err := m.writeGate(); err != nil {
		return "", "", writefail.At(writefail.StepGate, err)
	}
	if chat, ok, err := m.st.GroupWith(Name, ids); err != nil {
		return "", "", writefail.At(writefail.StepStore, err)
	} else if ok {
		o.ChatID, o.Group = chat, nil
		id, err := m.send(ctx, o, true)
		return id, chat, err
	}
	// A new group: every member a person a listing named.
	for _, id := range members {
		if _, ok := m.st.KnownParticipant(Name, id); !ok {
			return "", "", writefail.At(writefail.StepLookup, errNotFound) // nothing asked, nothing counted
		}
	}
	if err := m.newChats.TakeGroup(); err != nil {
		return "", "", writefail.At(writefail.StepGate, err)
	}
	otid := otidFor(o.ClientID)
	if _, taken, err := m.st.Outgoing(Name, otidPrefix+itoa(otid)); err != nil {
		m.newChats.GiveGroup()
		return "", "", writefail.At(writefail.StepStore, err)
	} else if taken {
		otid = methods.GenerateEpochID() // the key's number is a done send's
	}
	// The creation's own threading ID and optimistic thread, never the
	// message's.
	groupOTID, thread := methods.GenerateEpochID(), methods.GenerateEpochID()
	for groupOTID == otid {
		groupOTID = methods.GenerateEpochID()
	}
	for thread == otid || thread == groupOTID {
		thread = methods.GenerateEpochID()
	}
	body, err := json.Marshal(sendRequest{Text: o.Text, Kind: "text", OTID: itoa(otid),
		Group: &groupRequest{Members: members, ThreadID: itoa(thread), OTID: itoa(groupOTID)}})
	if err != nil {
		m.newChats.GiveGroup()
		return "", "", writefail.At(writefail.StepStore, errInternal)
	}
	id := otidPrefix + itoa(otid)
	if err := m.st.PutOutgoing(Name, store.Outgoing{ID: id, ChatID: newGroupPrefix + itoa(otid), Kind: outMessage,
		Client: o.ClientID, MadeMs: m.clock.Now().UnixMilli(), Request: body}); err != nil {
		m.newChats.GiveGroup() // nothing kept, so nothing will be asked
		if rid, chat, done, rerr := m.repeatGroup(o.ClientID, members); rerr == nil && done {
			return rid, chat, nil // another call with this key kept it first
		}
		return "", "", writefail.At(writefail.StepStore, err)
	}
	m.sends.outbox.Enqueue(id)
	return id, "", nil
}

// repeatGroup answers a send to several people already kept under the
// caller's key: done is true for every one of them except a new group that
// never reached Meta, which makes a new send. A key naming a send to one
// person, or a new group of other people, is a bad request.
func (m *Messenger) repeatGroup(client string, members []string) (id, chat string, done bool, err error) {
	o, ok, err := m.st.OutgoingClient(Name, client)
	if err != nil || !ok {
		return "", "", false, writefail.At(writefail.StepStore, err) // nil when it is only not kept
	}
	var req sendRequest
	if o.Kind != outMessage || json.Unmarshal(o.Request, &req) != nil || (req.Group == nil && !req.ToGroup) {
		return "", "", false, errBadRequest
	}
	if req.Group != nil && !sameMembers(req.Group.Members, members) {
		return "", "", false, errBadRequest
	}
	waiting := strings.HasPrefix(o.ChatID, newGroupPrefix)
	if waiting && o.State == store.OutFailed && !progressOf(o).GroupAsked {
		return "", "", false, nil
	}
	if !waiting {
		if held, ok := m.st.ChatFor(Name, o.ChatID); ok {
			chat = held
		}
	}
	return o.ID, chat, true, nil
}

// sameMembers reports whether a and b are the same people, in any order.
func sameMembers(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	x, y := slices.Clone(a), slices.Clone(b)
	slices.Sort(x)
	slices.Sort(y)
	return slices.Equal(x, y)
}

// neverAskedGroup reports whether a row is a new group whose CreateGroupTask
// was never asked: still waiting for its group, with no mark that the ask
// began.
func neverAskedGroup(o store.Outgoing) bool {
	if !strings.HasPrefix(o.ChatID, newGroupPrefix) || progressOf(o).GroupAsked {
		return false
	}
	var req sendRequest
	return json.Unmarshal(o.Request, &req) == nil && req.Group != nil
}

// cutOffGroup settles a new group's send still sending when the helper
// stopped, reporting whether o was one: never asked, failed notConnected
// (never refused, which Pllum reads as Meta saying no), keeping its counts,
// its key free to make it again; its creation or its message asked and
// unanswered, unknown; made and its message never asked, failed
// notConnected (the group stays, named).
func (m *Messenger) cutOffGroup(o store.Outgoing) bool {
	var req sendRequest
	if o.Kind != outMessage || json.Unmarshal(o.Request, &req) != nil || req.Group == nil {
		return false
	}
	p := progressOf(o)
	switch {
	case !p.GroupAsked:
		m.fail(o.ID, wire.NotConnected, writefail.StepStopped, nil)
	case strings.HasPrefix(o.ChatID, newGroupPrefix) || p.Asking:
		_ = m.st.SetOutgoingState(Name, o.ID, store.OutUnknown, "")
	default:
		m.fail(o.ID, wire.NotConnected, writefail.StepStopped, nil)
	}
	return true
}

// errNotMarked is a creation not asked because its "being asked" could not
// be kept.
var errNotMarked = errors.New("messenger: a new group's ask could not be kept")

// deliverGroup is a new group's job, if it is still sending: the
// CreateGroupTask asked once, the group stored at once, then his text into
// it (see the top of this file). Before it asks:
//   - without --new-groups (a send kept by a run that had it): failed
//     unsupported, nothing asked;
//   - asked before and never settled: unknown, never asked again;
//   - a group with exactly these people held by now (an earlier job's,
//     under another key): an ordinary send into it, the counts given back;
//   - held since it was kept: failed newChatHold, nothing asked, the counts
//     given back;
//   - not signed in: failed notConnected, nothing asked, the counts given
//     back.
func (m *Messenger) deliverGroup(id string, o store.Outgoing, req sendRequest) {
	gr := req.Group
	if !m.newGroups || m.newChats == nil {
		m.fail(id, wire.Unsupported, writefail.StepRequest, nil)
		return
	}
	if progressOf(o).GroupAsked {
		_ = m.st.SetOutgoingState(Name, id, store.OutUnknown, "")
		return
	}
	fbids := make([]int64, 0, len(gr.Members))
	for _, s := range gr.Members {
		if fbid, err := strconv.ParseInt(s, 10, 64); err == nil && fbid > 0 {
			fbids = append(fbids, fbid)
		}
	}
	thread, terr := strconv.ParseInt(gr.ThreadID, 10, 64)
	task := &socket.CreateGroupTask{Participants: fbids,
		SendPayload: socket.CreateGroupPayload{ThreadID: thread, OTID: gr.OTID, Source: groupSource, SendType: groupSendType}}
	if len(fbids) != len(gr.Members) || terr != nil || !newGroupTask(task) || strings.TrimSpace(req.Text) == "" || req.OTID == "" {
		m.newChats.GiveGroup()
		m.fail(id, wire.Internal, writefail.StepStore, nil)
		return
	}
	ids := make([][]string, len(gr.Members))
	for i, member := range gr.Members {
		ids[i] = []string{member}
	}
	// Made meanwhile (an earlier job, under another key, for the same
	// people): this send goes into it, as an ordinary send counted nowhere.
	// Sends go one at a time, so an earlier job has stored its group by now.
	if chat, ok, err := m.st.GroupWith(Name, ids); err != nil {
		m.newChats.GiveGroup()
		m.fail(id, wire.Internal, writefail.StepStore, err) // nothing asked
		return
	} else if ok {
		body, err := json.Marshal(sendRequest{Text: req.Text, Kind: "text", OTID: req.OTID, ToGroup: true})
		if err != nil || m.st.SetOutgoingChat(Name, id, chat, body) != nil {
			m.newChats.GiveGroup()
			m.fail(id, wire.Internal, writefail.StepStore, err) // nothing asked
			return
		}
		m.newChats.GiveGroup()
		m.deliver(id)
		return
	}
	// Held since it was kept (a new chat or group was refused, or Meta
	// pushed back on either Meta network, or a search's pushback): asked
	// nothing.
	if m.newChats.Held() {
		m.newChats.GiveGroup()
		m.fail(id, wire.NewChatHold, writefail.StepGate, nil)
		return
	}
	gen, w := m.writer()
	if w == nil {
		m.newChats.GiveGroup()
		m.fail(id, wire.NotConnected, writefail.StepWriter, nil) // never asked
		return
	}
	ctx, cancel := m.writeCtx()
	defer cancel()
	// The hold is read again once its turn in the pace has come, right
	// before the task leaves: a hold begun during the wait stops it. Its
	// "being asked" is kept then, before the task goes: a stop that finds
	// it kept knows it may have been asked.
	held, asked := false, false
	resp, ran, raw, err := m.executeWhen(withNewGroup(ctx), gen, w, task,
		func() bool { held = m.newChats.Held(); return !held },
		func() error {
			if m.markGroupAsked(id) != nil {
				return errNotMarked
			}
			asked = true
			return nil
		})
	switch {
	case err == nil:
	case !asked:
		// Nothing left: a hold begun during the wait, the pace's block, the
		// run ended, or the mark not kept. Nothing held, the counts given
		// back, and the key may make it again.
		kind := wire.KindOf(err)
		switch {
		case held:
			kind = wire.NewChatHold
		case ran:
			kind = wire.Internal
		}
		m.newChats.GiveGroup()
		m.fail(id, kind, writefail.StepCreate, err)
		return
	case neverLeft(raw):
		// Provably not a byte of it left (no socket open): as never asked,
		// once its mark is taken off. If that can't be kept, it stays
		// marked asked: never asked again.
		if m.keepProgress(id, sendProgress{}) == nil {
			m.newChats.GiveGroup()
		}
		m.fail(id, wire.Offline, writefail.StepCreate, err)
		return
	case pushback(raw):
		// Meta pushed back: queuePushedBack has held both Meta networks'
		// new chats, groups, searches and queues.
		m.fail(id, wire.Refused, writefail.StepCreate, err)
		return
	default:
		// It may have reached Meta (a timeout, a cut stream, an answer that
		// can't be read): never asked again.
		_ = m.st.SetOutgoingState(Name, id, store.OutUnknown, "")
		m.noteUnclear(id, writefail.StepCreate, err)
		return
	}
	if resp == nil {
		resp = &table.LSTable{}
	}
	m.skippedFollowUps(resp.LSIssueNewTask)
	if len(resp.LSIssueNewError) > 0 {
		m.holdBothMeta()
		m.fail(id, wire.Refused, writefail.StepCreate, issueError(resp))
		return
	}
	group, ok := groupMade(resp, thread)
	if !ok {
		// Made, perhaps, but not named in a way the helper can read: unknown.
		_ = m.st.SetOutgoingState(Name, id, store.OutUnknown, "")
		return
	}
	chat := keyID(group)
	if !m.mayBeNewGroup(chat, gr.Members) {
		// Meta named a thread the store holds as another chat (a one-to-one,
		// a group with someone else in it): never sent into.
		m.holdBothMeta()
		m.fail(id, wire.Refused, writefail.StepCreate, nil)
		return
	}
	m.storeNewGroup(chat, gr.Members)
	body, err := json.Marshal(req)
	if err != nil || m.st.SetOutgoingChat(Name, id, chat, body) != nil {
		// The group is made and stored (groupWith finds it); the send can't
		// be kept on it, and nothing of it was sent: failed, and a send into
		// the group is the way to try again.
		m.fail(id, wire.Internal, writefail.StepStore, err)
		m.changed()
		return
	}
	m.changed()
	m.firstGroupMessage(id, gen, w, chat, group, req)
}

// firstGroupMessage sends a new group's first message, his text, into the
// group Meta made, as any unencrypted group's line goes (a SendMessageTask
// over the main socket), asked once.
func (m *Messenger) firstGroupMessage(id string, gen int, w msgrWriter, chat string, thread int64, req sendRequest) {
	o, ok, err := m.st.Outgoing(Name, id)
	if err != nil || !ok {
		m.fail(id, wire.Internal, writefail.StepStore, err)
		return
	}
	otid, err := strconv.ParseInt(req.OTID, 10, 64)
	if err != nil {
		m.fail(id, wire.Internal, writefail.StepStore, err)
		return
	}
	s := &sender{m: m, gen: gen, w: w, o: o, req: req, p: progressOf(o), thread: thread}
	ctx, cancel := m.writeCtx()
	defer cancel()
	resp, ran, raw, err := m.executeThen(ctx, gen, w, textTask(thread, otid, req.Text), s.asking)
	switch {
	case err == nil:
		lineID, refused := sentOf(resp, req.OTID)
		switch {
		case lineID != "":
			m.storeSent(chat, lineID, "text", req.Text, "", nil, m.sentAt(lineID))
			m.settle(id, lineID)
			m.changed()
		case refused != nil:
			m.holdBothMeta()
			m.fail(id, wire.Refused, writefail.StepSend, refused)
		default:
			m.forget(id) // taken, its line not named: unknown; its echo settles it
		}
	case !ran:
		m.fail(id, wire.KindOf(err), writefail.StepSend, err) // never asked; the group stays
	case errors.Is(raw, errNotAsked):
		m.fail(id, wire.Internal, writefail.StepStore, nil) // its "being asked" not kept: never asked
	case neverLeft(raw):
		m.fail(id, wire.Offline, writefail.StepSend, err) // provably never left: nothing held; the group stays
	case unsure(raw):
		m.noteUnclear(id, writefail.StepSend, err)
		m.forget(id) // it may have reached Meta: never asked again
	default:
		// Meta said no, or pushed back (queuePushedBack has held both Meta
		// networks then). The group stays; trying again is a send into it.
		if !pushback(raw) {
			m.holdBothMeta()
		}
		m.fail(id, wire.Refused, writefail.StepSend, err)
	}
}

// neverLeft reports whether a write over the main socket provably never
// left the Mac: no socket was open, or the write loop never took it (dgw's
// ErrSocketNotOpen: not a byte of the task written), or there was no
// client. Anything else may have followed a write.
func neverLeft(err error) bool {
	return errors.Is(err, dgw.ErrSocketNotOpen) || errors.Is(err, messagix.ErrClientIsNil)
}

// groupMade is the group Meta's answer names for the asked optimistic
// thread: the first LSReplaceOptimisticThread, when its ThreadKey1 is the
// asked thread and its ThreadKey2 a thread key (as the connector reads it).
func groupMade(resp *table.LSTable, asked int64) (int64, bool) {
	if resp == nil || len(resp.LSReplaceOptimisticThread) == 0 {
		return 0, false
	}
	r := resp.LSReplaceOptimisticThread[0]
	if r == nil || r.ThreadKey1 != asked || r.ThreadKey2 <= 0 || r.ThreadKey2 == asked {
		return 0, false
	}
	return r.ThreadKey2, true
}

// mayBeNewGroup reports whether chat, the thread Meta named for a new group
// of these people, may be that group: the thread key leads to no other
// chat, and a chat the store already holds under it (the socket may have
// listed it first) is a group whose people are all among these.
func (m *Messenger) mayBeNewGroup(chat string, members []string) bool {
	if held, ok := m.st.ChatFor(Name, chat); ok && held != chat {
		return false
	}
	if _, isPerson := m.st.KnownParticipant(Name, chat); isPerson {
		return false // a person's FBID: a one-to-one's older thread
	}
	c, ok, err := m.st.Chat(Name, chat)
	if err != nil {
		return false
	}
	if !ok {
		return true
	}
	if c.Kind != "group" {
		return false
	}
	for _, p := range c.Participants {
		if !p.IsSelf && !slices.Contains(members, p.ID) {
			return false
		}
	}
	return true
}

// storeNewGroup stores the group Meta made: a group of these people, named
// as the store already knows them, and him.
func (m *Messenger) storeNewGroup(chat string, members []string) {
	parts := make([]store.Participant, 0, len(members)+1)
	for _, id := range members {
		p := store.Participant{ID: id}
		if known, ok := m.st.KnownParticipant(Name, id); ok {
			p.Name, p.Handle = known.Name, known.Handle
		}
		parts = append(parts, p)
	}
	if self, _ := m.self(); self != "" {
		parts = append(parts, store.Participant{ID: self, IsSelf: true})
	}
	_ = m.st.PutChat(Name, store.ChatInfo{ID: chat, Kind: "group", Participants: parts,
		LastActivityMs: m.clock.Now().UnixMilli()})
}

// markGroupAsked keeps that a new group's CreateGroupTask is being asked.
func (m *Messenger) markGroupAsked(id string) error {
	return m.keepProgress(id, sendProgress{GroupAsked: true})
}

// holdBothMeta holds new chats and groups a day after Meta refused a new
// group or its first message: Messenger's, and Instagram's with them, as a
// pushback holds both (and so both networks' searches and history queues).
func (m *Messenger) holdBothMeta() {
	m.HoldQueue(wire.Refused)
	if m.metaPeer != nil {
		m.metaPeer.HoldQueue(wire.Refused)
	}
}

// skippedFollowUps writes the follow-up tasks a group's answer issued, none
// of which is asked, on the diagnostics line: their kinds and their count
// (subtaskName), never a payload, an ID or a name.
func (m *Messenger) skippedFollowUps(subs []*table.LSIssueNewTask) {
	var skipped []string
	for _, sub := range subs {
		if sub != nil {
			skipped = append(skipped, subtaskName(sub))
		}
	}
	if len(skipped) == 0 {
		return
	}
	slices.Sort(skipped)
	m.diagLine("new group: " + strconv.Itoa(len(skipped)) + " follow-up tasks not asked: " + strings.Join(skipped, "; "))
}
