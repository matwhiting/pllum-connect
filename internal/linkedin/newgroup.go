package linkedin

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/url"
	"slices"
	"strings"

	"github.com/google/uuid"
	"go.mau.fi/mautrix-linkedin/pkg/linkedingo"

	"github.com/matwhiting/pllum-connect/internal/network"
	"github.com/matwhiting/pllum-connect/internal/store"
	"github.com/matwhiting/pllum-connect/internal/wire"
	"github.com/matwhiting/pllum-connect/internal/writefail"
)

// Groups. GroupWith finds the group the store holds with exactly these
// people and him, each by their member ID (the participant ID the store
// gives them, "ACoAA…"), from the store only; it needs no flag.
//
// A send to several people (SendToGroup) goes into that group, if there is
// one, as an ordinary send counted nowhere. Otherwise it is a new group,
// only with --new-groups linkedin, which needs --new-chats linkedin
// (Options.NewGroups with Options.NewChats; else unsupported): 2 to 10
// people a LinkedIn listing already named (anyone else is notFound, and
// nothing is asked: a group never searches or looks a person up), no name
// (LinkedIn's conversationTitle is never sent), his text, and a clientID.
// Never during a pause (rateLimited, nothing counted).
//
// It is counted first (network.NewChats.TakeGroup: at most
// network.LinkedInNewGroupsPerDay a local day, each also one of the day's
// new chats, none during a hold), kept in the outbox under
// "li-pending:<origin token>" as any send, and sent in the background, one
// at a time with every send, by the patched NewGroupChat
// (PLLUM-CHANGES.md, change 5): his text, to these members, under that
// origin token, no title. It is the only request a new group makes, so the
// group never exists without his message, and the library tries it once
// (WithoutRetry; newgroup_test.go's header says what else could re-send
// it, and why nothing does). LinkedIn takes it only for first-degree
// connections: anyone else answers 403, which pauses LinkedIn as any 403
// does. Before it asks, the job reads the flag, the store and the hold
// again: a group with exactly these people stored meanwhile (another key's)
// takes the message as an ordinary send, its counts given back; a hold
// begun since asks nothing; and the hold is read once more right before
// the request.
//
// It settles as a new chat does: LinkedIn's answer is sent, the group
// stored then (an answer naming a conversation the store holds as another
// chat puts his line there and leaves that chat as it is; sendStatus names
// it either way); a 400, 404 or 422 is failed refused and holds new chats
// and groups a day; a pause status is failed rateLimited (the pause has
// held them, through queuePushedBack). Anything else once the request may
// have left the Mac is unknown, never asked again. A group whose one
// connection was never made, or that a hold, a pause or the run stopped
// before it was asked, is failed with nothing held, its counts given back,
// and its key may start it again.

// newGroupPrefix starts the chat a new group's send is kept under until
// LinkedIn answers: newgroup:<origin token>. It is no conversation, so
// nothing is ever sent to it.
const newGroupPrefix = "newgroup:"

var errNewChatHold = &wire.Error{Kind: wire.NewChatHold}

var (
	_ network.GroupFinder    = (*LinkedIn)(nil)
	_ network.NewGroupSender = (*LinkedIn)(nil)
)

// sendProgress is what a new group's send keeps of its ask (the row's
// Message): GroupAsked is kept before NewGroupChat is asked, so a try that
// finds it kept knows the ask began.
type sendProgress struct {
	GroupAsked bool `json:"groupAsked,omitempty"`
}

func progressOf(o store.Outgoing) sendProgress {
	var p sendProgress
	_ = json.Unmarshal(o.Message, &p)
	return p
}

// GroupWith is the newest writable LinkedIn group the store holds whose
// members other than him are exactly these people, by member ID. It reads
// the store only; nothing goes to LinkedIn.
func (l *LinkedIn) GroupWith(ctx context.Context, members []network.Recipient) (string, bool, error) {
	ids, err := l.memberIDs(members)
	if err != nil {
		return "", false, err
	}
	return l.heldGroup(ids)
}

// memberIDs is each member's member ID. A member by number, by anything
// but a member ID, or who is him, is a bad request.
func (l *LinkedIn) memberIDs(members []network.Recipient) ([]string, error) {
	self := l.self()
	ids := make([]string, len(members))
	for i, m := range members {
		id, err := memberOf(m)
		if err != nil {
			return nil, err
		}
		if id == self {
			return nil, errBadRequest
		}
		ids[i] = id
	}
	return ids, nil
}

// heldGroup is the newest LinkedIn conversation held as a group of exactly
// these people and him.
func (l *LinkedIn) heldGroup(ids []string) (string, bool, error) {
	each := make([][]string, len(ids))
	for i, id := range ids {
		each[i] = []string{id}
	}
	chat, ok, err := l.st.GroupWith(Name, each)
	if err != nil || !ok || !isConversation(chat) {
		return "", false, err
	}
	return chat, true, nil
}

// SendToGroup sends m (text only) to the people m.Group names (see the top
// of this file). It answers the group's chat ID when the store holds it,
// else "" (a new group, until LinkedIn answers). A repeat under the
// caller's key answers the send it made and asks nothing, whatever became
// of it, unless it failed with nothing asked (a new group never asked, or
// an ordinary send that failed), which makes a new send.
func (l *LinkedIn) SendToGroup(ctx context.Context, m network.Outgoing) (string, string, error) {
	if !l.newGroups || l.newChats == nil {
		return "", "", writefail.At(writefail.StepRequest, errUnsupported)
	}
	if m.Group == nil || m.ChatID != "" || m.To != nil || !m.Group.Valid() || m.Group.Name != "" ||
		m.ClientID == "" || strings.TrimSpace(m.Text) == "" || m.File != "" || m.ReplyTo != "" {
		return "", "", writefail.At(writefail.StepRequest, errBadRequest)
	}
	ids, err := l.memberIDs(m.Group.Members)
	if err != nil {
		return "", "", writefail.At(writefail.StepRequest, err)
	}
	l.ncmu.Lock()
	defer l.ncmu.Unlock()
	if id, chat, done, err := l.repeatGroup(m.ClientID, ids); err != nil || done {
		return id, chat, writefail.At(writefail.StepRequest, err)
	}
	if _, _, err := l.writeGate(); err != nil {
		return "", "", writefail.At(writefail.StepGate, err) // never during a pause
	}
	if chat, ok, err := l.heldGroup(ids); err != nil {
		return "", "", writefail.At(writefail.StepStore, err)
	} else if ok {
		m.ChatID, m.Group = chat, nil
		id, err := l.send(ctx, m, ids)
		return id, chat, err
	}
	for _, id := range ids {
		if _, ok := l.st.KnownParticipant(Name, id); !ok {
			return "", "", writefail.At(writefail.StepLookup, errNotFound) // no listing named them: nothing is asked
		}
	}
	if err := l.newChats.TakeGroup(); err != nil {
		return "", "", writefail.At(writefail.StepGate, err)
	}
	req := sendRequest{Text: m.Text, OriginToken: uuid.NewString(), NewGroup: true, Members: ids}
	body, err := json.Marshal(req)
	if err != nil {
		l.newChats.GiveGroup()
		return "", "", writefail.At(writefail.StepStore, errInternal)
	}
	id := pendingPrefix + req.OriginToken
	// No chat row yet: it is stored once LinkedIn answers with the message.
	if err := l.st.PutOutgoing(Name, store.Outgoing{ID: id, ChatID: newGroupPrefix + req.OriginToken, Kind: outMessage,
		Client: m.ClientID, MadeMs: l.clock.Now().UnixMilli(), Request: body}); err != nil {
		l.newChats.GiveGroup() // nothing kept, so nothing will be asked
		if rid, chat, done, rerr := l.repeatGroup(m.ClientID, ids); rerr == nil && done {
			return rid, chat, nil // another call with this key kept it first
		}
		return "", "", writefail.At(writefail.StepStore, err)
	}
	l.outbox.Enqueue(id)
	return id, "", nil
}

// repeatGroup answers a send to several people already kept under the
// caller's key: done is true for one to answer again, with its chat once
// the store holds one. A failed send that asked nothing (a new group never
// asked, or an ordinary send into a group, which Send frees as it frees any
// failed send's key) makes a new send. A key naming a send to one chat or
// person, or to other people, is a bad request.
func (l *LinkedIn) repeatGroup(client string, ids []string) (id, chat string, done bool, err error) {
	o, ok, err := l.st.OutgoingClient(Name, client)
	if err != nil || !ok {
		return "", "", false, writefail.At(writefail.StepStore, err) // nil when it is only not kept
	}
	var req sendRequest
	if o.Kind != outMessage || json.Unmarshal(o.Request, &req) != nil || len(req.Members) == 0 {
		return "", "", false, errBadRequest
	}
	if !sameMembers(req.Members, ids) {
		return "", "", false, errBadRequest
	}
	waiting := strings.HasPrefix(o.ChatID, newGroupPrefix)
	if o.State == store.OutFailed && (!req.NewGroup || waiting && !progressOf(o).GroupAsked) {
		return "", "", false, nil
	}
	if !waiting {
		if held, ok := l.st.ChatFor(Name, o.ChatID); ok && isConversation(held) {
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

// neverAskedGroup reports whether a row is a new group whose NewGroupChat
// was never asked: still waiting for its group, with no mark that the ask
// began.
func neverAskedGroup(o store.Outgoing) bool {
	if !strings.HasPrefix(o.ChatID, newGroupPrefix) || progressOf(o).GroupAsked {
		return false
	}
	var req sendRequest
	return json.Unmarshal(o.Request, &req) == nil && req.NewGroup
}

// deliverGroup sends a new group's one message, if it is still sending:
// the patched NewGroupChat, asked once (see the top of this file). Before
// it asks:
//   - without --new-groups (a send kept by a run that had it): failed
//     unsupported, nothing asked;
//   - asked before and never settled: unknown, never asked again;
//   - a group with exactly these people held by now (an earlier send's,
//     under another key): an ordinary send into it, the counts given back;
//   - held since it was kept: failed newChatHold, nothing asked, the counts
//     given back;
//   - not signed in, or paused: failed notConnected or rateLimited, nothing
//     asked, the counts given back.
func (l *LinkedIn) deliverGroup(base context.Context, id string, o store.Outgoing, req sendRequest) {
	if !l.newGroups || l.newChats == nil {
		l.fail(id, wire.Unsupported, writefail.StepRequest, nil)
		return
	}
	if progressOf(o).GroupAsked {
		_ = l.st.SetOutgoingState(Name, id, store.OutUnknown, "")
		return
	}
	if len(req.Members) < 2 || len(req.Members) > network.MaxGroupMembers || req.Text == "" {
		l.newChats.GiveGroup()
		l.fail(id, wire.Internal, writefail.StepStore, nil)
		return
	}
	// Made meanwhile (an earlier send, under another key, for the same
	// people): this send goes into it, as an ordinary send counted nowhere.
	// Sends go one at a time, so an earlier one has stored its group by now.
	if chat, ok, err := l.heldGroup(req.Members); err != nil {
		l.newChats.GiveGroup()
		l.fail(id, wire.Internal, writefail.StepStore, err) // nothing asked
		return
	} else if ok {
		body, err := json.Marshal(sendRequest{Text: req.Text, OriginToken: req.OriginToken, Members: req.Members})
		if err != nil || l.st.SetOutgoingChat(Name, id, chat, body) != nil {
			l.newChats.GiveGroup()
			l.fail(id, wire.Internal, writefail.StepStore, err) // nothing asked
			return
		}
		l.newChats.GiveGroup()
		l.deliver(base, id)
		return
	}
	// Held since it was kept (another group or new chat was refused, or
	// LinkedIn pushed back): asked nothing.
	if l.newChats.Held() {
		l.newChats.GiveGroup()
		l.fail(id, wire.NewChatHold, writefail.StepGate, nil)
		return
	}
	gen, cli := l.running()
	if cli == nil {
		kind := wire.NotConnected
		if _, blocked := l.pause.blocked(); blocked {
			kind = wire.RateLimited
		}
		l.newChats.GiveGroup()
		l.fail(id, kind, writefail.StepWriter, nil) // never asked
		return
	}
	// Kept before the ask: a try that finds it kept knows it was asked.
	if !l.markGroupAsked(id, true) {
		l.newChats.GiveGroup()
		l.fail(id, wire.Internal, writefail.StepStore, nil) // never asked
		return
	}
	ctx, cancel := writeCtx(base)
	defer cancel()
	participants := make([]linkedingo.URN, len(req.Members))
	for i, m := range req.Members {
		participants[i] = linkedingo.NewURN("urn:li:fsd_profile:" + m)
	}
	var resp *linkedingo.MessageSentResponse
	held := false
	ran, raw, err := l.askWhen(ctx, gen, func() bool { held = l.newChats.Held(); return !held }, func(ctx context.Context) (err error) {
		resp, err = cli.NewGroupChat(ctx, participants, req.Text, req.OriginToken)
		return err
	})
	switch {
	case err == nil:
	case !ran || neverReached(raw):
		// Nothing reached LinkedIn (a hold or a pause begun just now, the
		// run ended, or the one try's connection was never made): nothing
		// held, the counts given back, and the key may start it again once
		// its mark is taken off. If that can't be kept, it stays marked
		// asked: never asked again.
		kind, step := wire.Offline, writefail.StepCreate
		switch {
		case !ran && held:
			kind, step = wire.NewChatHold, writefail.StepGate
		case !ran:
			kind, step = wire.KindOf(err), askedStep(writefail.StepCreate, ran, err)
		}
		if l.markGroupAsked(id, false) {
			l.newChats.GiveGroup()
		}
		l.fail(id, kind, step, causeOf(ran, raw, err))
		return
	case wire.KindOf(err) == wire.RateLimited:
		l.fail(id, wire.RateLimited, writefail.StepCreate, raw) // LinkedIn pushed back: the pause has begun, and held new chats and groups
		return
	case refusedStatus(raw):
		l.newChats.Hold(wire.Refused)
		l.fail(id, wire.Refused, writefail.StepCreate, raw)
		return
	default:
		// It may have reached LinkedIn: never asked again.
		_ = l.st.SetOutgoingState(Name, id, store.OutUnknown, "")
		l.noteUnclear(id, writefail.StepCreate, raw)
		return
	}
	chat := ""
	if resp != nil {
		chat = urnString(resp.Data.ConversationURN)
	}
	if !isConversation(chat) {
		// LinkedIn took it but named no conversation: unknown, settled by
		// the chat's lines once a sync lists it.
		_ = l.st.SetOutgoingState(Name, id, store.OutUnknown, "")
		return
	}
	c, held, err := l.st.Chat(Name, chat)
	if err != nil {
		// The store can't say what the conversation is (it may be a
		// one-to-one held already): never stored as a group. It went:
		// unknown, settled by the chat's lines once a sync lists it.
		_ = l.st.SetOutgoingState(Name, id, store.OutUnknown, "")
		return
	}
	if held && !groupAmong(c, req.Members) {
		// LinkedIn answered with a conversation the store holds as another
		// chat (a one-to-one, a group with someone else in it): his line
		// goes in it, and the chat is left as it is.
	} else if err := l.storeNewGroup(chat, req.Members); err != nil {
		_ = l.st.SetOutgoingState(Name, id, store.OutUnknown, "")
		return
	}
	// The send now names the chat it went to (sendStatus chatID). It is
	// sent whether or not that can be kept.
	_ = l.st.SetOutgoingChat(Name, id, chat, o.Request)
	lineID := l.storeSent(chat, resp, req, nil)
	l.settle(id, lineID)
	l.changed()
}

// askWhen is ask, made only if may still holds once the run and the pause
// allow the request, right before it (LinkedIn's writes wait on no pace).
// When may fails nothing is asked: ran is false and err newChatHold.
func (l *LinkedIn) askWhen(ctx context.Context, gen int, may func() bool, fn func(ctx context.Context) error) (ran bool, raw, err error) {
	if err := l.gate(gen); err != nil {
		return false, nil, err
	}
	if !may() {
		return false, nil, errNewChatHold
	}
	return l.ask(ctx, gen, fn)
}

// neverReached reports whether a one-attempt request's error proves it
// never left the Mac: the patched library's "failed to send request: %w"
// directly around http.Client's *url.Error directly around a *net.OpError
// whose Op is "dial" (its one try's connection was never made). Anything
// else (a read or write cut once connected, a proxy's connect, a TLS
// handshake, a bare dial error in any other shape) may have left.
func neverReached(raw error) bool {
	ue, ok := errors.Unwrap(raw).(*url.Error)
	if !ok || ue == nil || !strings.HasPrefix(raw.Error(), "failed to send request: ") {
		return false
	}
	op, ok := ue.Err.(*net.OpError)
	return ok && op != nil && op.Op == "dial"
}

// markGroupAsked keeps whether a new group's NewGroupChat is being asked,
// reporting whether it was kept.
func (l *LinkedIn) markGroupAsked(id string, asked bool) bool {
	b, err := json.Marshal(sendProgress{GroupAsked: asked}) // "{}" when not
	return err == nil && l.st.SetOutgoingMessage(Name, id, b) == nil
}

// groupAmong reports whether a stored chat is a group whose people other
// than him are all among these (the stream may have listed the new group
// before LinkedIn's answer came).
func groupAmong(c store.Chat, ids []string) bool {
	if c.Kind != "group" {
		return false
	}
	for _, p := range c.Participants {
		if !p.IsSelf && !slices.Contains(ids, p.ID) {
			return false
		}
	}
	return true
}

// storeNewGroup stores the group LinkedIn took his first message in: these
// people, named as the store already knows them, and him.
func (l *LinkedIn) storeNewGroup(chat string, ids []string) error {
	parts := make([]store.Participant, 0, len(ids)+1)
	for _, id := range ids {
		p := store.Participant{ID: id}
		if known, ok := l.st.KnownParticipant(Name, id); ok {
			p.Name, p.Handle = known.Name, known.Handle
		}
		parts = append(parts, p)
	}
	if self := l.self(); self != "" {
		parts = append(parts, store.Participant{ID: self, IsSelf: true})
	}
	return l.st.PutChat(Name, store.ChatInfo{ID: chat, Kind: "group", Participants: parts,
		LastActivityMs: l.clock.Now().UnixMilli()})
}
