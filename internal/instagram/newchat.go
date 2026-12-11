package instagram

import (
	"context"
	"encoding/json"
	"strconv"
	"strings"

	"go.mau.fi/mautrix-meta/pkg/instameow"
	"go.mau.fi/mautrix-meta/pkg/instameow/slidetypes"
	"go.mau.fi/mautrix-meta/pkg/messagix/methods"

	"github.com/matwhiting/pllum-connect/internal/meta"
	"github.com/matwhiting/pllum-connect/internal/network"
	"github.com/matwhiting/pllum-connect/internal/store"
	"github.com/matwhiting/pllum-connect/internal/wire"
	"github.com/matwhiting/pllum-connect/internal/writefail"
)

// New chats: a one-to-one started with his first message, only with
// WithNewChats (--new-chats instagram); without it `send` with `to` and
// `chatWith` are unsupported.
//
// A person is named by their Instagram ID (the participant ID the store
// gives them). A one-to-one's chat is its thread key, the other person's
// FBID, so the person's FBID is looked up in the FBID → IGID map the
// listings keep: a person no thread has listed can't be reached, and
// nothing is asked for them.
//
// A send to a person whose one-to-one is held is an ordinary send in it,
// counted nowhere. Otherwise it is a new chat: counted first (at most
// network.InstagramNewChatsPerDay a local day, none during a hold), kept
// in the outbox as any send, and sent in the background as one job through
// the pace: FetchThreadID for the person's FBID (the route Instagram's web
// inbox opens for a one-to-one), then the text send mutation into the
// thread it names. Those two are the only requests a new chat makes. The
// chat is stored only once Meta takes the message, so none is ever empty;
// until then `send` answers no chat ID.
//
// Nothing is asked twice. A thread Meta does not name, one the store holds
// as another chat, or a send Meta refuses, fails the send `refused` and
// holds new chats a day (as any Meta
// pushback does, through queuePushedBack); an answer that may have reached
// Meta is `unknown`, never asked again. A repeat under the caller's key
// answers the send it made, whatever became of it.

// WithNewChats lets the network start new chats (--new-chats instagram).
// Call it before Start.
func (g *Instagram) WithNewChats() *Instagram {
	g.newChats = &network.NewChats{Values: g.values, Clock: networkClock{g}, PerDay: network.InstagramNewChatsPerDay}
	return g
}

var (
	_ network.ChatFinder    = (*Instagram)(nil)
	_ network.NewChatSender = (*Instagram)(nil)
)

// ChatWith is the one-to-one the store holds with the person to names, by
// their Instagram ID; it asks Meta nothing.
func (g *Instagram) ChatWith(ctx context.Context, to network.Recipient) (string, bool, error) {
	if g.newChats == nil {
		return "", false, errUnsupported
	}
	if to.UserID == "" || to.Phone != "" {
		return "", false, errBadRequest
	}
	fbid, ok, err := g.fbidOf(to.UserID)
	if err != nil || !ok {
		return "", false, err
	}
	return g.heldOneToOne(fbid)
}

// heldOneToOne is the one-to-one held with the person of this FBID.
func (g *Instagram) heldOneToOne(fbid int64) (string, bool, error) {
	chat, ok := g.st.ChatFor(Name, chatIDOf(fbid))
	if !ok {
		return "", false, nil
	}
	c, ok, err := g.st.Chat(Name, chat)
	if err != nil {
		return "", false, err
	}
	if !ok || c.Kind == "group" {
		return "", false, nil
	}
	return chat, true, nil
}

// fbidOf is the FBID of the person with this Instagram ID, from the map
// the listings keep ("user.<FBID>" → IGID); ok is false for a person no
// thread has listed (or two FBIDs claim).
func (g *Instagram) fbidOf(igid string) (int64, bool, error) {
	name, ok, err := g.st.NetworkValueNamed(Name, "user.", igid)
	if err != nil || !ok {
		return 0, false, err
	}
	fbid, err := strconv.ParseInt(strings.TrimPrefix(name, "user."), 10, 64)
	if err != nil || fbid <= 0 {
		return 0, false, nil
	}
	return fbid, true, nil
}

// SendTo sends m (text only) to the person m.To names: into their held
// one-to-one, else as a new chat (above). It answers the chat's ID once
// the store holds the chat, else "".
func (g *Instagram) SendTo(ctx context.Context, m network.Outgoing) (string, string, error) {
	if g.newChats == nil {
		return "", "", writefail.At(writefail.StepRequest, errUnsupported)
	}
	if m.To == nil || m.ChatID != "" || m.To.UserID == "" || m.To.Phone != "" {
		return "", "", writefail.At(writefail.StepRequest, errBadRequest)
	}
	igid := m.To.UserID
	g.ncmu.Lock()
	defer g.ncmu.Unlock()
	if id, chat, done, err := g.repeatTo(m.ClientID, igid); err != nil || done {
		return id, chat, writefail.At(writefail.StepRequest, err)
	}
	if err := g.writeGate(); err != nil {
		return "", "", writefail.At(writefail.StepGate, err)
	}
	if m.Text == "" || m.File != "" || m.ReplyTo != "" {
		return "", "", writefail.At(writefail.StepRequest, errBadRequest) // a new chat's first message is text
	}
	fbid, ok, err := g.fbidOf(igid)
	if err != nil {
		return "", "", writefail.At(writefail.StepStore, err)
	}
	if !ok {
		return "", "", writefail.At(writefail.StepLookup, errNotFound)
	}
	if fbid == g.viewer() {
		return "", "", writefail.At(writefail.StepRequest, errBadRequest)
	}
	if chat, ok, err := g.heldOneToOne(fbid); err != nil {
		return "", "", writefail.At(writefail.StepStore, err)
	} else if ok {
		m.ChatID, m.To = chat, nil
		id, err := g.Send(ctx, m)
		return id, chat, err
	}
	if m.ClientID != "" {
		if _, used, err := g.st.OutgoingClient(Name, m.ClientID); err != nil {
			return "", "", writefail.At(writefail.StepStore, err)
		} else if used {
			return "", "", writefail.At(writefail.StepRequest, errBadRequest) // the key names an ordinary send elsewhere
		}
	}
	if err := g.newChats.Take(); err != nil {
		return "", "", writefail.At(writefail.StepGate, err)
	}
	otid := otidFor(m.ClientID)
	if _, taken, err := g.st.Outgoing(Name, otidPrefix+itoa(otid)); err != nil {
		return "", "", writefail.At(writefail.StepStore, err)
	} else if taken {
		otid = methods.GenerateEpochID() // the key's number is a done send's
	}
	body, err := json.Marshal(sendRequest{Text: m.Text, Kind: "text", OTID: itoa(otid), NewChat: true, Person: igid})
	if err != nil {
		return "", "", writefail.At(writefail.StepStore, errInternal)
	}
	id := otidPrefix + itoa(otid)
	// No chat row yet: it is stored once Meta takes this message.
	if err := g.st.PutOutgoing(Name, store.Outgoing{ID: id, ChatID: chatIDOf(fbid), Kind: outMessage, Client: m.ClientID,
		MadeMs: g.clock.Now().UnixMilli(), Request: body}); err != nil {
		if rid, chat, done, rerr := g.repeatTo(m.ClientID, igid); rerr == nil && done {
			return rid, chat, nil // another call with this key kept it first
		}
		return "", "", writefail.At(writefail.StepStore, err)
	}
	g.outbox.Enqueue(id)
	return id, "", nil
}

// repeatTo answers a new chat already kept under the caller's key: done is
// true for one to answer again, whatever became of it (it is never sent
// twice). A key naming an ordinary send is left to Send (done false), and
// one naming another person's new chat is a bad request.
func (g *Instagram) repeatTo(client, igid string) (id, chat string, done bool, err error) {
	if client == "" {
		return "", "", false, nil
	}
	o, ok, err := g.st.OutgoingClient(Name, client)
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
	if req.Person != igid {
		return "", "", false, errBadRequest
	}
	if held, ok := g.st.ChatFor(Name, o.ChatID); ok {
		chat = held
	}
	return o.ID, chat, true, nil
}

// deliverNew sends a new chat's one message, if it is still sending:
// FetchThreadID for the person's FBID, then the text into the thread it
// names, each once, through the pace. The thread Meta names is checked
// against the threads the store has placed: one already placed as another
// chat (a group, someone else's) is refused and nothing is sent; one
// placed as the person's own one-to-one makes this an ordinary send into
// it, its count given back. The chat is stored only once Meta takes the
// message.
func (g *Instagram) deliverNew(id string, o store.Outgoing, req sendRequest) {
	fbid, err := strconv.ParseInt(o.ChatID, 10, 64)
	if err != nil || fbid <= 0 || req.Text == "" {
		g.fail(id, wire.Internal, writefail.StepStore, nil)
		return
	}
	ctx, cancel := g.writeCtx()
	defer cancel()
	gen, cli, w := g.writer()
	if w == nil {
		g.fail(id, wire.Refused, writefail.StepWriter, nil) // never asked
		return
	}
	var ids *instameow.ThreadIGIDs
	ran, raw, err := g.ask(ctx, gen, func(ctx context.Context) (err error) {
		ids, err = cli.FetchThreadID(ctx, fbid)
		return err
	})
	if err != nil || ids == nil || ids.ShortID == "" || ids.LongID == "" {
		// Nothing was sent. Meta not naming a thread for the person is a
		// refusal, which holds new chats a day; a pushback has held them
		// already (queuePushedBack).
		if err == nil || ran && !pushback(raw) {
			g.newChats.Hold(wire.Refused)
		}
		g.fail(id, wire.Refused, writefail.StepRoute, err)
		return
	}
	chat, existing := o.ChatID, false
	if placed, ok := g.chatOfThread(ids.ShortID); ok {
		if !g.ownOneToOne(placed, o.ChatID, req.Person) {
			// Meta named a thread the store holds as another chat: never
			// sent into, and new chats wait a day.
			g.newChats.Hold(wire.Refused)
			g.fail(id, wire.Refused, writefail.StepRoute, nil)
			return
		}
		if _, held := g.st.ChatFor(Name, placed); held {
			chat, existing = placed, true
		}
	}
	if !existing {
		// The thread's IDs, kept before the send (they are not a chat), so
		// an echo of a send that may have gone can still be placed.
		g.keepThread(chat, ids)
	}
	var msg slidetypes.SentMessage
	ran, raw, err = g.ask(ctx, gen, func(ctx context.Context) (err error) {
		msg, err = sendText(ctx, w, ids.ShortID, req.OTID, req.Text, "")
		return err
	})
	switch {
	case err == nil:
	case ran && unsure(raw):
		// It may have reached Meta: never asked again. Its echo may
		// still settle it.
		_ = g.st.SetOutgoingState(Name, id, store.OutUnknown, "")
		g.noteUnclear(id, writefail.StepSend, err)
		return
	default:
		if ran && !pushback(raw) {
			g.newChats.Hold(wire.Refused)
		}
		g.fail(id, wire.Refused, writefail.StepSend, err)
		return
	}
	if existing {
		// His one-to-one after all: an ordinary send, counted nowhere.
		g.newChats.Give()
		if chat != o.ChatID {
			_ = g.st.Alias(Name, o.ChatID, chat)
		}
	} else if err := g.storeNewChat(chat, req.Person); err != nil {
		// Sent, the chat not stored: it stays sending (and unknown after a
		// restart), never sent again; the echo or the next listing stores
		// the chat.
		return
	}
	lineID := g.storeSent(chat, msg, req.Text, "text", "", nil)
	g.settle(id, lineID)
	g.changed()
}

// ownOneToOne reports whether placed, the chat the store has placed a
// thread in, is the person's own one-to-one: the chat a new chat with them
// is keyed by, or a stored one-to-one whose only other person is them.
func (g *Instagram) ownOneToOne(placed, newChat, igid string) bool {
	if placed == newChat {
		return true
	}
	c, ok, err := g.st.Chat(Name, placed)
	if err != nil || !ok || c.Kind == "group" {
		return false
	}
	others := 0
	for _, p := range c.Participants {
		if p.IsSelf {
			continue
		}
		if p.ID != igid {
			return false
		}
		others++
	}
	return others == 1
}

// keepThread keeps a new chat's thread IDs both ways, as a listing would.
func (g *Instagram) keepThread(chat string, ids *instameow.ThreadIGIDs) {
	_ = g.keep("route."+chat, ids.ShortID+"\n"+ids.LongID)
	if _, ok := g.chatOfThread(ids.ShortID); !ok {
		_ = g.keep("thread."+ids.ShortID, chat)
	}
	if _, ok := g.threadOfChat(chat); !ok {
		_ = g.keep("igid."+chat, ids.ShortID)
	}
}

// storeNewChat stores the one-to-one Meta took his first message in: the
// person, named as the store already knows them, and him.
func (g *Instagram) storeNewChat(chat, igid string) error {
	person := store.Participant{ID: igid}
	if p, ok := g.st.KnownParticipant(Name, igid); ok {
		person = store.Participant{ID: igid, Name: p.Name, Handle: p.Handle}
	}
	parts := []store.Participant{person}
	if self := g.self(); self != "" {
		parts = append(parts, store.Participant{ID: self, IsSelf: true})
	}
	return g.st.PutChat(Name, store.ChatInfo{ID: chat, Kind: "single", Participants: parts,
		LastActivityMs: g.clock.Now().UnixMilli()})
}

// pushback reports whether a client error is Meta pushing back, which
// request has already passed to queuePushedBack (and so held new chats).
func pushback(err error) bool {
	switch kindOf(err) {
	case wire.Checkpoint, meta.ReconnectNeeded, meta.Banned, wire.RateLimited:
		return true
	}
	return false
}
