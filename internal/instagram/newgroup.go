package instagram

import (
	"context"
	"encoding/json"
	"slices"
	"strconv"
	"strings"

	"go.mau.fi/mautrix-meta/pkg/instameow/slidetypes"
	"go.mau.fi/mautrix-meta/pkg/messagix/methods"

	"github.com/matwhiting/pllum-connect/internal/network"
	"github.com/matwhiting/pllum-connect/internal/store"
	"github.com/matwhiting/pllum-connect/internal/wire"
	"github.com/matwhiting/pllum-connect/internal/writefail"
)

// Groups. GroupWith finds the group the store holds with exactly these
// people and him, each by their Instagram ID (the participant ID the store
// gives them), from the store only; it needs no flag.
//
// A send to several people (SendToGroup) goes into that group, if there is
// one, as an ordinary send counted nowhere. Otherwise it is a new group,
// only with --new-groups instagram, which needs --new-chats instagram
// (WithNewGroups after WithNewChats; else unsupported): 2 to 10 people an
// Instagram listing already named (anyone else is notFound, and nothing is
// asked: a group never searches or looks a person up), no name (Instagram's
// web inbox names a new group by its members; naming one is a second
// request, EditGroupTitle, which the helper never makes), and his text.
//
// It is counted first (network.NewChats.TakeGroup: at most
// network.InstagramNewGroupsPerDay a local day, each also one of the day's
// new chats, none during a hold), kept in the outbox under the caller's key
// (required), and made in the background as one job through the pace, with
// the new chats one at a time: CreateGroup once, with only the members'
// FBIDs and a threading ID of its own, as igconnector's CreateGroup asks
// it; the group stored the moment Meta has made it (every member sees it
// then), under the thread key its answer names; then his text into the
// thread the answer names, as any send goes. Those two are its only
// requests. Before it asks, the job reads the flag, the hold and the store
// again: a group with exactly these people made meanwhile (another key's)
// takes the message as an ordinary send, its counts given back; a hold
// begun since asks nothing.
//
// Nothing is asked twice: the library asks the create once (NoRetry,
// writes.go), and the job asks it once, re-reading the hold once its turn
// in the pace has come. Meta refusing the group or its first message fails
// the send refused and holds new chats and groups a day; a pushback has
// held them already, with Messenger's (queuePushedBack). An answer that may
// have reached Meta (anything once the request may have left the Mac), or
// one that names no thread the helper can read, is unknown, never asked
// again. A group whose first message fails stays stored and named by
// sendStatus; trying again is a send into it by its chat ID. A group that
// never reached Meta (a hold, the pace or the run stopped it first, or the
// library's one try never made its connection) fails with nothing held,
// its counts given back, and its key may make it again; a first message
// whose connection was never made likewise fails offline, holding nothing.

// newGroupPrefix starts the chat a new group's send is kept under until
// Meta has made the group: newgroup:<the message's threading ID>. It is no
// thread key, so nothing is ever sent to it.
const newGroupPrefix = "newgroup:"

// groupRequest is what a new group's send keeps of the group: its members
// by Instagram ID, the same people's FBIDs as CreateGroup is asked them,
// and the creation's own offline threading ID.
type groupRequest struct {
	Members []string `json:"members"`
	FBIDs   []string `json:"fbids"`
	OTID    string   `json:"otid"`
}

var (
	_ network.GroupFinder    = (*Instagram)(nil)
	_ network.NewGroupSender = (*Instagram)(nil)
)

// WithNewGroups lets the network start new groups (--new-groups
// instagram). It needs new chats: call it after WithNewChats, and before
// Start. Without new chats it turns nothing on.
func (g *Instagram) WithNewGroups() *Instagram {
	if g.newChats != nil {
		g.newChats.GroupsPerDay = network.InstagramNewGroupsPerDay
		g.newGroups = true
	}
	return g
}

// GroupWith is the newest writable group the store holds whose members
// other than him are exactly these people, by Instagram ID. It reads the
// store only; nothing goes to Meta.
func (g *Instagram) GroupWith(ctx context.Context, members []network.Recipient) (string, bool, error) {
	ids, err := g.memberIDs(members)
	if err != nil {
		return "", false, err
	}
	return g.st.GroupWith(Name, ids)
}

// memberIDs is each member as the one ID the store holds them under. A
// member by number, or one who is him, is a bad request.
func (g *Instagram) memberIDs(members []network.Recipient) ([][]string, error) {
	self := g.self()
	ids := make([][]string, len(members))
	for i, m := range members {
		if m.UserID == "" || m.Phone != "" || m.UserID == self {
			return nil, errBadRequest
		}
		ids[i] = []string{m.UserID}
	}
	return ids, nil
}

// SendToGroup sends m (text only) to the people m.Group names (see the top
// of this file). It answers the group's chat ID when the store holds it,
// else "" (a new group, until it is made). A repeat under the caller's key
// answers the send it made and asks nothing, whatever became of it, unless
// it was a new group that never reached Meta.
func (g *Instagram) SendToGroup(ctx context.Context, m network.Outgoing) (string, string, error) {
	if !g.newGroups || g.newChats == nil {
		return "", "", writefail.At(writefail.StepRequest, errUnsupported)
	}
	if m.Group == nil || m.ChatID != "" || m.To != nil || !m.Group.Valid() || m.Group.Name != "" ||
		m.ClientID == "" || strings.TrimSpace(m.Text) == "" || m.File != "" || m.ReplyTo != "" {
		return "", "", writefail.At(writefail.StepRequest, errBadRequest)
	}
	ids, err := g.memberIDs(m.Group.Members)
	if err != nil {
		return "", "", writefail.At(writefail.StepRequest, err)
	}
	igids := make([]string, len(ids))
	for i, id := range ids {
		igids[i] = id[0]
	}
	g.ncmu.Lock()
	defer g.ncmu.Unlock()
	if id, chat, done, err := g.repeatGroup(m.ClientID, igids); err != nil || done {
		return id, chat, writefail.At(writefail.StepRequest, err)
	}
	if err := g.writeGate(); err != nil {
		return "", "", writefail.At(writefail.StepGate, err)
	}
	if chat, ok, err := g.st.GroupWith(Name, ids); err != nil {
		return "", "", writefail.At(writefail.StepStore, err)
	} else if ok {
		m.ChatID, m.Group = chat, nil
		id, err := g.send(ctx, m, true)
		return id, chat, err
	}
	// A new group: every member a person a listing named, by FBID.
	viewer := g.viewer()
	fbids := make([]string, len(igids))
	for i, igid := range igids {
		fbid, ok, err := g.fbidOf(igid)
		if err != nil {
			return "", "", writefail.At(writefail.StepStore, err)
		}
		if !ok {
			return "", "", writefail.At(writefail.StepLookup, errNotFound) // nothing asked, nothing counted
		}
		if fbid == viewer {
			return "", "", writefail.At(writefail.StepRequest, errBadRequest)
		}
		fbids[i] = itoa(fbid)
	}
	if err := g.newChats.TakeGroup(); err != nil {
		return "", "", writefail.At(writefail.StepGate, err)
	}
	otid := otidFor(m.ClientID)
	if _, taken, err := g.st.Outgoing(Name, otidPrefix+itoa(otid)); err != nil {
		g.newChats.GiveGroup()
		return "", "", writefail.At(writefail.StepStore, err)
	} else if taken {
		otid = methods.GenerateEpochID() // the key's number is a done send's
	}
	groupOTID := methods.GenerateEpochID()
	for groupOTID == otid {
		groupOTID = methods.GenerateEpochID()
	}
	body, err := json.Marshal(sendRequest{Text: m.Text, Kind: "text", OTID: itoa(otid),
		Group: &groupRequest{Members: igids, FBIDs: fbids, OTID: itoa(groupOTID)}})
	if err != nil {
		g.newChats.GiveGroup()
		return "", "", writefail.At(writefail.StepStore, errInternal)
	}
	id := otidPrefix + itoa(otid)
	if err := g.st.PutOutgoing(Name, store.Outgoing{ID: id, ChatID: newGroupPrefix + itoa(otid), Kind: outMessage,
		Client: m.ClientID, MadeMs: g.clock.Now().UnixMilli(), Request: body}); err != nil {
		g.newChats.GiveGroup() // nothing kept, so nothing will be asked
		if rid, chat, done, rerr := g.repeatGroup(m.ClientID, igids); rerr == nil && done {
			return rid, chat, nil // another call with this key kept it first
		}
		return "", "", writefail.At(writefail.StepStore, err)
	}
	g.outbox.Enqueue(id)
	return id, "", nil
}

// repeatGroup answers a send to several people already kept under the
// caller's key: done is true for every one of them except a new group that
// never reached Meta (neverAsked), which makes a new send. A key naming a
// send to one person, or a new group of other people, is a bad request.
func (g *Instagram) repeatGroup(client string, igids []string) (id, chat string, done bool, err error) {
	o, ok, err := g.st.OutgoingClient(Name, client)
	if err != nil || !ok {
		return "", "", false, writefail.At(writefail.StepStore, err) // nil when it is only not kept
	}
	var req sendRequest
	if o.Kind != outMessage || json.Unmarshal(o.Request, &req) != nil || (req.Group == nil && !req.ToGroup) {
		return "", "", false, errBadRequest
	}
	if req.Group != nil && !sameMembers(req.Group.Members, igids) {
		return "", "", false, errBadRequest
	}
	waiting := strings.HasPrefix(o.ChatID, newGroupPrefix)
	if waiting && o.State == store.OutFailed && !progressOf(o).GroupAsked {
		return "", "", false, nil
	}
	if !waiting {
		if held, ok := g.st.ChatFor(Name, o.ChatID); ok {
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

// neverAskedGroup reports whether a row is a new group whose CreateGroup
// was never asked: still waiting for its group, with no mark that the ask
// began.
func neverAskedGroup(o store.Outgoing) bool {
	if !strings.HasPrefix(o.ChatID, newGroupPrefix) || progressOf(o).GroupAsked {
		return false
	}
	var req sendRequest
	return json.Unmarshal(o.Request, &req) == nil && req.Group != nil
}

// deliverGroup is a new group's job, if it is still sending: CreateGroup
// asked once, the group stored at once, then his text into it (see the top
// of this file). Before it asks:
//   - without --new-groups (a send kept by a run that had it): failed
//     unsupported, nothing asked;
//   - asked before and never settled: unknown, never asked again;
//   - a group with exactly these people held by now (an earlier job's,
//     under another key): an ordinary send into it, the counts given back;
//   - held since it was kept: failed newChatHold, nothing asked, the counts
//     given back;
//   - not signed in: failed notConnected, nothing asked, the counts given
//     back.
func (g *Instagram) deliverGroup(id string, o store.Outgoing, req sendRequest) {
	gr := req.Group
	if !g.newGroups || g.newChats == nil {
		g.fail(id, wire.Unsupported, writefail.StepRequest, nil)
		return
	}
	if progressOf(o).GroupAsked {
		_ = g.st.SetOutgoingState(Name, id, store.OutUnknown, "")
		return
	}
	fbids := make([]int64, len(gr.FBIDs))
	for i, s := range gr.FBIDs {
		fbid, err := strconv.ParseInt(s, 10, 64)
		if err != nil || fbid <= 0 {
			fbids = nil
			break
		}
		fbids[i] = fbid
	}
	if len(gr.Members) < 2 || len(fbids) != len(gr.Members) || req.Text == "" || gr.OTID == "" {
		g.newChats.GiveGroup()
		g.fail(id, wire.Internal, writefail.StepStore, nil)
		return
	}
	ids := make([][]string, len(gr.Members))
	for i, igid := range gr.Members {
		ids[i] = []string{igid}
	}
	// Made meanwhile (an earlier job, under another key, for the same
	// people): this send goes into it, as an ordinary send counted nowhere.
	// Jobs run one at a time, so an earlier one has stored its group by now.
	if chat, ok, err := g.st.GroupWith(Name, ids); err != nil {
		g.newChats.GiveGroup()
		g.fail(id, wire.Internal, writefail.StepStore, err) // nothing asked
		return
	} else if ok {
		body, err := json.Marshal(sendRequest{Text: req.Text, Kind: "text", OTID: req.OTID, ToGroup: true})
		if err != nil || g.st.SetOutgoingChat(Name, id, chat, body) != nil {
			g.newChats.GiveGroup()
			g.fail(id, wire.Internal, writefail.StepStore, err) // nothing asked
			return
		}
		g.newChats.GiveGroup()
		g.deliver(id)
		return
	}
	// Held since it was kept (another group or new chat was refused, or
	// Meta pushed back on either Meta network): asked nothing.
	if g.newChats.Held() {
		g.newChats.GiveGroup()
		g.fail(id, wire.NewChatHold, writefail.StepGate, nil)
		return
	}
	ctx, cancel := g.writeCtx()
	defer cancel()
	gen, cli, w := g.writer()
	if w == nil {
		g.newChats.GiveGroup()
		g.fail(id, wire.NotConnected, writefail.StepWriter, nil) // never asked
		return
	}
	// Kept before the ask: a try that finds it kept knows it was asked.
	if !g.markGroupAsked(id, true) {
		g.newChats.GiveGroup()
		g.fail(id, wire.Internal, writefail.StepStore, nil) // never asked
		return
	}
	// The hold is read again once its turn in the pace has come, right
	// before the ask: a pushback on either Meta network during the wait
	// stops it. The library asks the create once (NoRetry, writes.go).
	var resp *slidetypes.CreateGroupResponse
	held := false
	ran, raw, err := g.askWhen(ctx, gen, func() bool { held = g.newChats.Held(); return !held }, func(ctx context.Context) (err error) {
		resp, err = cli.CreateGroup(ctx, &slidetypes.CreateGroupRequest{RecipientFBIDs: gr.FBIDs, OfflineThreadingID: gr.OTID})
		return err
	})
	switch {
	case err == nil:
	case !ran || neverReached(raw):
		// Nothing reached Meta (a hold begun during the wait, the pace, the
		// run, or a connection never made on the library's one try):
		// nothing held, the counts given back, and the key may make it again
		// once its mark is taken off. If that can't be kept, it stays
		// marked asked: never asked again. Anything that may have left the
		// Mac is unsure, below.
		kind := wire.Offline
		switch {
		case !ran && held:
			kind = wire.NewChatHold
		case !ran:
			kind = wire.KindOf(err)
		}
		if g.markGroupAsked(id, false) {
			g.newChats.GiveGroup()
		}
		g.fail(id, kind, writefail.StepCreate, err)
		return
	case unsure(raw):
		// It may have reached Meta: never asked again.
		_ = g.st.SetOutgoingState(Name, id, store.OutUnknown, "")
		g.noteUnclear(id, writefail.StepCreate, err)
		return
	default:
		// Meta said no. A pushback has held new chats and groups already,
		// both Meta networks' (queuePushedBack).
		if !pushback(raw) {
			g.newChats.Hold(wire.Refused)
		}
		g.fail(id, wire.Refused, writefail.StepCreate, err)
		return
	}
	chat, ok := groupChatOf(resp)
	if !ok {
		// Made, but not named in a way the helper can read: unknown.
		_ = g.st.SetOutgoingState(Name, id, store.OutUnknown, "")
		g.noteUnclear(id, writefail.StepCreate, nil)
		return
	}
	if !g.mayBeNewGroup(chat, gr.Members) {
		// Meta named a thread the store holds as another chat (a
		// one-to-one, a group with someone else in it): never sent into,
		// and new chats and groups wait a day.
		g.newChats.Hold(wire.Refused)
		g.fail(id, wire.Refused, writefail.StepCreate, nil)
		return
	}
	g.storeNewGroup(chat, gr.Members)
	body, err := json.Marshal(req)
	if err != nil || g.moveOnto(id, chat, body) != nil {
		// The group is made and stored (groupWith finds it); the send can't
		// be kept on it, and nothing of it was sent: failed, and a send
		// into the group is the way to try again.
		g.fail(id, wire.Internal, writefail.StepStore, err)
		g.changed()
		return
	}
	g.changed()
	var msg slidetypes.SentMessage
	ran, raw, err = g.ask(ctx, gen, func(ctx context.Context) (err error) {
		msg, err = sendText(ctx, w, chat, req.OTID, req.Text, "")
		return err
	})
	switch {
	case err == nil:
	case ran && unsure(raw):
		// It may have reached Meta: never asked again. Its echo may still
		// settle it.
		_ = g.st.SetOutgoingState(Name, id, store.OutUnknown, "")
		g.noteUnclear(id, writefail.StepSend, err)
		return
	case ran && neverReached(raw):
		// Its connection was never made (the send mutation is asked once):
		// as for the create, failed offline and nothing held. The group
		// stays.
		g.fail(id, wire.Offline, writefail.StepSend, err)
		return
	default:
		// The group stays (sendStatus names it); trying again is a send
		// into it by its chat ID. Meta refusing the message holds new chats
		// and groups a day, as a refused group does.
		if ran && !pushback(raw) {
			g.newChats.Hold(wire.Refused)
		}
		g.fail(id, wire.Refused, writefail.StepSend, err)
		return
	}
	lineID := g.storeSent(chat, msg, req.Text, "text", "", nil)
	g.settle(id, lineID)
	g.changed()
}

// markGroupAsked keeps whether a new group's CreateGroup is being asked,
// reporting whether it was kept.
func (g *Instagram) markGroupAsked(id string, asked bool) bool {
	b, err := json.Marshal(sendProgress{GroupAsked: asked}) // "{}" when not
	return err == nil && g.st.SetOutgoingMessage(Name, id, b) == nil
}

// groupChatOf is the chat a CreateGroup answer names: its thread key, which
// for a group is also its IG chat ID, the ID sendText takes (read at
// mautrix-meta v0.2611.0, newgroup_test.go's header). An answer without
// one, or whose thread names another, is not read.
func groupChatOf(resp *slidetypes.CreateGroupResponse) (string, bool) {
	if resp == nil {
		return "", false
	}
	id := resp.Data.ID
	key, err := strconv.ParseInt(id, 10, 64)
	if err != nil || key <= 0 || chatIDOf(key) != id {
		return "", false
	}
	if t := resp.Data.Thread; t != nil && (t.ThreadKey != "" && t.ThreadKey != id || t.ID != "" && t.ID != id) {
		return "", false
	}
	return id, true
}

// mayBeNewGroup reports whether chat, the thread Meta named for a new
// group of these people, may be that group: no thread the store holds
// leads to another chat, and a chat the store already holds under it (the
// socket may have listed it first) is a group whose people are all among
// these.
func (g *Instagram) mayBeNewGroup(chat string, igids []string) bool {
	if placed, ok := g.chatOfThread(chat); ok && placed != chat {
		return false
	}
	if held, ok := g.st.ChatFor(Name, chat); ok && held != chat {
		return false
	}
	c, ok, err := g.st.Chat(Name, chat)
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
		if !p.IsSelf && !slices.Contains(igids, p.ID) {
			return false
		}
	}
	return true
}

// storeNewGroup stores the group Meta made: its thread's ID both ways, as
// a listing would (a group's IG chat ID is its thread key), and the chat,
// a group of these people, named as the store already knows them, and him.
func (g *Instagram) storeNewGroup(chat string, igids []string) {
	if _, ok := g.chatOfThread(chat); !ok {
		_ = g.keep("thread."+chat, chat)
	}
	if _, ok := g.threadOfChat(chat); !ok {
		_ = g.keep("igid."+chat, chat)
	}
	parts := make([]store.Participant, 0, len(igids)+1)
	for _, igid := range igids {
		p := store.Participant{ID: igid}
		if known, ok := g.st.KnownParticipant(Name, igid); ok {
			p.Name, p.Handle = known.Name, known.Handle
		}
		parts = append(parts, p)
	}
	if self := g.self(); self != "" {
		parts = append(parts, store.Participant{ID: self, IsSelf: true})
	}
	_ = g.st.PutChat(Name, store.ChatInfo{ID: chat, Kind: "group", Participants: parts,
		LastActivityMs: g.clock.Now().UnixMilli()})
}
