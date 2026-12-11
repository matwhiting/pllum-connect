package linkedin

import (
	"context"
	"encoding/json"
	"strings"

	"github.com/google/uuid"
	"go.mau.fi/mautrix-linkedin/pkg/linkedingo"

	"github.com/matwhiting/pllum-connect/internal/network"
	"github.com/matwhiting/pllum-connect/internal/store"
	"github.com/matwhiting/pllum-connect/internal/wire"
	"github.com/matwhiting/pllum-connect/internal/writefail"
)

// New chats: a one-to-one started with his first message, only with
// Options.NewChats (--new-chats linkedin); without it `send` with `to` and
// `chatWith` are unsupported.
//
// A person is named by their member ID (the profile ID the store gives
// them, "ACoAA…"), and must be one a listing already named (a group's
// member, say): anyone else is notFound, with nothing asked. A send to a
// person whose one-to-one is held is an ordinary send in it, counted
// nowhere. Otherwise it is a new chat: counted first (at most
// network.LinkedInNewChatsPerDay a local day, none during a hold), never
// during a pause (rateLimited, nothing counted), kept in the outbox under
// "li-pending:<origin token>" as any send, and sent in the background by
// the patched NewChat (PLLUM-CHANGES.md, change 4): his text, to that one
// member, under that origin token, no title, asked once, ever. It is the
// only request a new chat makes; LinkedIn takes it only for a first-degree
// connection (anyone else answers 403, which pauses LinkedIn as any 403
// does). The chat is stored only once LinkedIn answers with the message, so
// none is ever empty; until then `send` answers no chat ID.
//
// It settles as a send does: LinkedIn's answer is sent (the line its URN);
// a 400, 404 or 422 is failed refused and holds new chats a day; a pause
// status is failed rateLimited (the pause has held them, through
// queuePushedBack); anything else once asked is unknown, never asked again.
// A repeat under the caller's key answers the send it made, whatever became
// of it.

var (
	_ network.ChatFinder    = (*LinkedIn)(nil)
	_ network.NewChatSender = (*LinkedIn)(nil)
)

// ChatWith is the one-to-one the store holds with the person to names, by
// their member ID; it asks LinkedIn nothing.
func (l *LinkedIn) ChatWith(ctx context.Context, to network.Recipient) (string, bool, error) {
	if l.newChats == nil {
		return "", false, errUnsupported
	}
	person, err := memberOf(to)
	if err != nil {
		return "", false, err
	}
	return l.heldOneToOne(person)
}

// memberOf is the member ID a recipient names.
func memberOf(to network.Recipient) (string, error) {
	if to.Phone != "" || !isMemberID(to.UserID) || strings.ContainsAny(to.UserID, ":,()/ ") {
		return "", errBadRequest
	}
	return to.UserID, nil
}

// heldOneToOne is the newest LinkedIn conversation held with only this
// person and him.
func (l *LinkedIn) heldOneToOne(person string) (string, bool, error) {
	chat, ok, err := l.st.OneToOneWith(Name, person)
	if err != nil || !ok || !isConversation(chat) {
		return "", false, err
	}
	return chat, true, nil
}

// SendTo sends m (text only) to the person m.To names: into their held
// one-to-one, else as a new chat (above). It answers the chat's ID once
// the store holds the chat, else "".
func (l *LinkedIn) SendTo(ctx context.Context, m network.Outgoing) (string, string, error) {
	if l.newChats == nil {
		return "", "", writefail.At(writefail.StepRequest, errUnsupported)
	}
	if m.To == nil || m.ChatID != "" {
		return "", "", writefail.At(writefail.StepRequest, errBadRequest)
	}
	person, err := memberOf(*m.To)
	if err != nil {
		return "", "", writefail.At(writefail.StepRequest, err)
	}
	l.ncmu.Lock()
	defer l.ncmu.Unlock()
	if id, chat, done, err := l.repeatTo(m.ClientID, person); err != nil || done {
		return id, chat, writefail.At(writefail.StepRequest, err)
	}
	if _, _, err := l.writeGate(); err != nil {
		return "", "", writefail.At(writefail.StepGate, err) // never during a pause
	}
	if m.Text == "" || m.File != "" || m.ReplyTo != "" {
		return "", "", writefail.At(writefail.StepRequest, errBadRequest) // a new chat's first message is text
	}
	if person == l.self() {
		return "", "", writefail.At(writefail.StepRequest, errBadRequest)
	}
	if chat, ok, err := l.heldOneToOne(person); err != nil {
		return "", "", writefail.At(writefail.StepStore, err)
	} else if ok {
		m.ChatID, m.To = chat, nil
		id, err := l.Send(ctx, m)
		return id, chat, err
	}
	if _, ok := l.st.KnownParticipant(Name, person); !ok {
		return "", "", writefail.At(writefail.StepLookup, errNotFound) // no listing named them: nothing is asked
	}
	if m.ClientID != "" {
		if _, used, err := l.st.OutgoingClient(Name, m.ClientID); err != nil {
			return "", "", writefail.At(writefail.StepStore, err)
		} else if used {
			return "", "", writefail.At(writefail.StepRequest, errBadRequest) // the key names an ordinary send elsewhere
		}
	}
	if err := l.newChats.Take(); err != nil {
		return "", "", writefail.At(writefail.StepGate, err)
	}
	req := sendRequest{Text: m.Text, OriginToken: uuid.NewString(), NewChat: true, Person: person}
	body, err := json.Marshal(req)
	if err != nil {
		return "", "", writefail.At(writefail.StepStore, errInternal)
	}
	id := pendingPrefix + req.OriginToken
	// No chat row yet: it is stored once LinkedIn answers with the message.
	// The row's chat is the person's member ID until then.
	if err := l.st.PutOutgoing(Name, store.Outgoing{ID: id, ChatID: person, Kind: outMessage, Client: m.ClientID,
		MadeMs: l.clock.Now().UnixMilli(), Request: body}); err != nil {
		if rid, chat, done, rerr := l.repeatTo(m.ClientID, person); rerr == nil && done {
			return rid, chat, nil // another call with this key kept it first
		}
		return "", "", writefail.At(writefail.StepStore, err)
	}
	l.outbox.Enqueue(id)
	return id, "", nil
}

// repeatTo answers a new chat already kept under the caller's key: done is
// true for one to answer again, whatever became of it (it is never sent
// twice), with its chat once the store holds one. A key naming an ordinary
// send is left to Send (done false), and one naming another person's new
// chat is a bad request.
func (l *LinkedIn) repeatTo(client, person string) (id, chat string, done bool, err error) {
	if client == "" {
		return "", "", false, nil
	}
	o, ok, err := l.st.OutgoingClient(Name, client)
	if err != nil || !ok {
		return "", "", false, writefail.At(writefail.StepStore, err) // nil when it is only not kept
	}
	var req sendRequest
	if o.Kind != outMessage || json.Unmarshal(o.Request, &req) != nil {
		return "", "", false, errBadRequest
	}
	if !req.NewChat {
		return "", "", false, nil
	}
	if req.Person != person {
		return "", "", false, errBadRequest
	}
	if o.State == store.OutSent {
		chat, _, _ = l.heldOneToOne(person)
	}
	return o.ID, chat, true, nil
}

// deliverNew sends a new chat's one message, if it is still sending: the
// patched NewChat, asked once.
func (l *LinkedIn) deliverNew(base context.Context, id string, o store.Outgoing, req sendRequest) {
	if req.Text == "" || req.Person == "" || l.newChats == nil {
		l.fail(id, wire.Internal, writefail.StepStore, nil)
		return
	}
	gen, cli := l.running()
	if cli == nil {
		kind := wire.NotConnected
		if _, blocked := l.pause.blocked(); blocked {
			kind = wire.RateLimited
		}
		l.fail(id, kind, writefail.StepWriter, nil)
		return
	}
	ctx, cancel := writeCtx(base)
	defer cancel()
	var resp *linkedingo.MessageSentResponse
	participant := linkedingo.NewURN("urn:li:fsd_profile:" + req.Person)
	ran, raw, err := l.ask(ctx, gen, func(ctx context.Context) (err error) {
		resp, err = cli.NewChat(ctx, participant, req.Text, req.OriginToken)
		return err
	})
	switch {
	case err == nil:
	case !ran:
		l.fail(id, wire.KindOf(err), askedStep(writefail.StepCreate, ran, err), err) // never asked: a pause, or the run ended
		return
	case wire.KindOf(err) == wire.RateLimited:
		l.fail(id, wire.RateLimited, writefail.StepCreate, raw) // LinkedIn pushed back: the pause has begun, and held new chats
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
	if c, held, err := l.st.Chat(Name, chat); err == nil && held && !onlyWith(c, req.Person) {
		// LinkedIn answered with a conversation the store holds as another
		// chat (a group, someone else's): his line goes in it, and the chat
		// is left as it is.
	} else if err := l.storeNewChat(chat, req.Person); err != nil {
		_ = l.st.SetOutgoingState(Name, id, store.OutUnknown, "")
		return
	}
	lineID := l.storeSent(chat, resp, req, nil)
	l.settle(id, lineID)
	l.changed()
}

// storeNewChat stores the one-to-one LinkedIn took his first message in:
// the person, named as the store already knows them, and him.
func (l *LinkedIn) storeNewChat(chat, person string) error {
	p := store.Participant{ID: person}
	if known, ok := l.st.KnownParticipant(Name, person); ok {
		p = store.Participant{ID: person, Name: known.Name, Handle: known.Handle}
	}
	parts := []store.Participant{p}
	if self := l.self(); self != "" {
		parts = append(parts, store.Participant{ID: self, IsSelf: true})
	}
	return l.st.PutChat(Name, store.ChatInfo{ID: chat, Kind: "single", Participants: parts,
		LastActivityMs: l.clock.Now().UnixMilli()})
}

// onlyWith reports whether a stored chat is a one-to-one with no other
// person than this one (or none named yet).
func onlyWith(c store.Chat, person string) bool {
	if c.Kind == "group" {
		return false
	}
	for _, p := range c.Participants {
		if !p.IsSelf && p.ID != person {
			return false
		}
	}
	return true
}
