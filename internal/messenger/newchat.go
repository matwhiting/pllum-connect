package messenger

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"net"
	"slices"
	"strconv"
	"strings"

	"go.mau.fi/mautrix-meta/pkg/messagix/dgw"
	"go.mau.fi/mautrix-meta/pkg/messagix/methods"
	"go.mau.fi/mautrix-meta/pkg/messagix/socket"
	"go.mau.fi/mautrix-meta/pkg/messagix/table"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waMsgApplication"
	watypes "go.mau.fi/whatsmeow/types"

	"github.com/matwhiting/pllum-connect/internal/meta"
	"github.com/matwhiting/pllum-connect/internal/network"
	"github.com/matwhiting/pllum-connect/internal/store"
	"github.com/matwhiting/pllum-connect/internal/wire"
	"github.com/matwhiting/pllum-connect/internal/writefail"
)

// New chats: an encrypted one-to-one started with his first message, only
// with WithNewChats (--new-chats messenger); without it `send` with `to`
// and `chatWith` are unsupported, and the task gate (allowedWrite) refuses
// every thread-creation task.
//
// A person is named by their FBID (the participant ID the store gives
// them), and must be one a listing already named (a group's member, say):
// anyone else is notFound, with nothing asked. A send to a person whose
// one-to-one is held ("<FBID>@msgr", or an older thread aliased to it) is
// an ordinary send in it, counted nowhere. Otherwise it is a new chat, and
// it is encrypted or it is not sent: it needs the encrypted socket live
// (else notConnected), and it never goes as a SendMessageTask.
//
// A new chat is counted first (at most network.MessengerNewChatsPerDay a
// local day, none during a hold), kept in the outbox under its whatsmeow
// message ID, and sent in the background as one job, each request through
// the pace, as mautrix-meta v0.2611.0's connector opens one
// (ResolveIdentifier with createChat, then CreateWhatsAppDM, in
// pkg/connector/startchat.go): a CreateThreadTask for the person (sync
// group 1), a CreateWhatsAppThreadTask (an encrypted one-to-one in the
// inbox), the follow-up tasks its answer issues (LSIssueNewTask) that
// newChatSubtasks admits, and then the text by whatsmeow's SendFBMessage
// to "<FBID>@msgr", as an encrypted chat's send goes. The chat is stored
// only once Meta takes the message, so none is ever empty in the store:
// until then (and for good, if the message is not taken) a listing of the
// person's thread is not stored unless a line comes with it
// (heldBackEmpty); `send` answers no chat ID.
//
// Nothing is asked twice. A creation task or a message Meta turns down
// fails the send `refused` and holds new chats a day (a pushback has held
// them already, through queuePushedBack, with Instagram's); a message that
// may have reached Meta is `unknown`, never asked again; a socket that was
// down is notConnected, and holds nothing. A repeat under the caller's key
// answers the send it made, whatever became of it.

// newChatSubtasks are the follow-up tasks (LSIssueNewTask, by its label)
// a new chat runs when CreateWhatsAppThreadTask's answer issues them. The
// connector runs whatever Meta issues; mautrix-meta v0.2611.0 names none
// of them (an LSIssueNewTask's kind is only in Meta's answer, as its
// Context and queue name), so none is admitted: each is refused before the
// library and written on the diagnostics line by its queue name, digits
// made "#", and the new chat goes on to its message, as the connector goes
// on when CreateWhatsAppDM fails. Whether skipping them is safe is not
// known yet: a kind joins this list only once a hand test has seen Meta
// issue it and Matthew has ruled on it.
var newChatSubtasks = map[string]bool{}

// newChatTask reports whether a task is one a new chat may ask: its two
// creation tasks, and the admitted follow-up tasks.
func newChatTask(task socket.Task) bool {
	switch t := task.(type) {
	case *socket.CreateThreadTask, *socket.CreateWhatsAppThreadTask:
		return true
	case *table.LSIssueNewTask:
		return t != nil && newChatSubtasks[t.GetLabel()]
	}
	return false
}

// newChatKey marks a new chat's context: only under it does the task gate
// admit a new chat's tasks.
type newChatKey struct{}

// withNewChat is ctx marked as a new chat's.
func withNewChat(ctx context.Context) context.Context {
	return context.WithValue(ctx, newChatKey{}, true)
}

// inNewChat reports whether ctx is a new chat's.
func inNewChat(ctx context.Context) bool {
	on, _ := ctx.Value(newChatKey{}).(bool)
	return on
}

// WithNewChats lets the network start new chats (--new-chats messenger).
// Call it before Start.
func (m *Messenger) WithNewChats() *Messenger {
	m.newChats = &network.NewChats{Values: m.values, Clock: networkClock{m}, PerDay: network.MessengerNewChatsPerDay}
	return m
}

var (
	_ network.ChatFinder    = (*Messenger)(nil)
	_ network.NewChatSender = (*Messenger)(nil)
)

// ChatWith is the one-to-one the store holds with the person to names, by
// their FBID; it asks Meta nothing.
func (m *Messenger) ChatWith(ctx context.Context, to network.Recipient) (string, bool, error) {
	if m.newChats == nil {
		return "", false, errUnsupported
	}
	fbid, err := personFBID(to)
	if err != nil {
		return "", false, err
	}
	return m.heldOneToOne(fbid)
}

// personFBID is the FBID a recipient names: a positive decimal user ID.
func personFBID(to network.Recipient) (int64, error) {
	if to.UserID == "" || to.Phone != "" {
		return 0, errBadRequest
	}
	fbid, err := strconv.ParseInt(to.UserID, 10, 64)
	if err != nil || fbid <= 0 || keyID(fbid) != to.UserID {
		return 0, errBadRequest
	}
	return fbid, nil
}

// heldOneToOne is the one-to-one held with the person of this FBID: their
// "<FBID>@msgr" chat, or the one their older thread's key leads to.
func (m *Messenger) heldOneToOne(fbid int64) (string, bool, error) {
	for _, id := range []string{keyID(fbid) + oneToOneSuffix, keyID(fbid)} {
		chat, ok := m.st.ChatFor(Name, id)
		if !ok || chat != keyID(fbid)+oneToOneSuffix {
			continue
		}
		c, ok, err := m.st.Chat(Name, chat)
		if err != nil {
			return "", false, err
		}
		if ok && c.Kind != "group" {
			return chat, true, nil
		}
	}
	return "", false, nil
}

// encryptedLive reports whether the encrypted socket is up and Meta has not
// ended the encrypted session: a new chat goes only then.
func (m *Messenger) encryptedLive() bool {
	return m.e2eeConnected() && !m.encryptedEnded()
}

// SendTo sends m (text only) to the person o.To names: into their held
// one-to-one, else as a new chat (above). It answers the chat's ID once
// the store holds the chat, else "".
func (m *Messenger) SendTo(ctx context.Context, o network.Outgoing) (string, string, error) {
	if m.newChats == nil {
		return "", "", writefail.At(writefail.StepRequest, errUnsupported)
	}
	if o.To == nil || o.ChatID != "" {
		return "", "", writefail.At(writefail.StepRequest, errBadRequest)
	}
	fbid, err := personFBID(*o.To)
	if err != nil {
		return "", "", writefail.At(writefail.StepRequest, err)
	}
	person := keyID(fbid)
	m.ncmu.Lock()
	defer m.ncmu.Unlock()
	if id, chat, done, err := m.repeatTo(o.ClientID, person); err != nil || done {
		return id, chat, writefail.At(writefail.StepRequest, err)
	}
	if err := m.writeGate(); err != nil {
		return "", "", writefail.At(writefail.StepGate, err)
	}
	if o.Text == "" || o.File != "" || o.ReplyTo != "" {
		return "", "", writefail.At(writefail.StepRequest, errBadRequest) // a new chat's first message is text
	}
	if _, self := m.self(); self == fbid {
		return "", "", writefail.At(writefail.StepRequest, errBadRequest)
	}
	if chat, ok, err := m.heldOneToOne(fbid); err != nil {
		return "", "", writefail.At(writefail.StepStore, err)
	} else if ok {
		o.ChatID, o.To = chat, nil
		id, err := m.Send(ctx, o)
		return id, chat, err
	}
	if _, ok := m.st.KnownParticipant(Name, person); !ok {
		return "", "", writefail.At(writefail.StepLookup, errNotFound) // no listing named them: nothing is asked
	}
	if !m.encryptedLive() {
		return "", "", writefail.At(writefail.StepGate, errNotConnected) // encrypted or not sent
	}
	if o.ClientID != "" {
		if _, used, err := m.st.OutgoingClient(Name, o.ClientID); err != nil {
			return "", "", writefail.At(writefail.StepStore, err)
		} else if used {
			return "", "", writefail.At(writefail.StepRequest, errBadRequest) // the key names an ordinary send elsewhere
		}
	}
	if err := m.newChats.Take(); err != nil {
		return "", "", writefail.At(writefail.StepGate, err)
	}
	id := string(newMessageID())
	body, err := json.Marshal(sendRequest{Text: o.Text, Kind: "text", NewChat: true, Person: person})
	if err != nil {
		return "", "", writefail.At(writefail.StepStore, errInternal)
	}
	// From here until his message is taken, a listing of the person's
	// thread does not store it (heldBackEmpty): the creation tasks make it
	// on Meta before any message is in it.
	if err := m.keep(pendingKey(person+oneToOneSuffix), id); err != nil {
		return "", "", writefail.At(writefail.StepStore, err)
	}
	// No chat row yet: it is stored once Meta takes this message.
	if err := m.st.PutOutgoing(Name, store.Outgoing{ID: id, ChatID: person + oneToOneSuffix, Kind: outMessage, Client: o.ClientID,
		MadeMs: m.clock.Now().UnixMilli(), Request: body}); err != nil {
		if rid, chat, done, rerr := m.repeatTo(o.ClientID, person); rerr == nil && done {
			return rid, chat, nil // another call with this key kept it first
		}
		return "", "", writefail.At(writefail.StepStore, err)
	}
	m.sends.outbox.Enqueue(id)
	return id, "", nil
}

// repeatTo answers a new chat already kept under the caller's key: done is
// true for one to answer again, whatever became of it (it is never sent
// twice). A key naming an ordinary send is left to Send (done false), and
// one naming another person's new chat is a bad request.
func (m *Messenger) repeatTo(client, person string) (id, chat string, done bool, err error) {
	if client == "" {
		return "", "", false, nil
	}
	o, ok, err := m.st.OutgoingClient(Name, client)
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
	if held, ok := m.st.ChatFor(Name, o.ChatID); ok {
		chat = held
	}
	return o.ID, chat, true, nil
}

// deliverNew sends a new chat's one message, if it is still sending: the
// two creation tasks and the admitted follow-up tasks, then the encrypted
// message, each once, through the pace. The chat is stored only once Meta
// takes the message.
func (m *Messenger) deliverNew(id string, o store.Outgoing, req sendRequest) {
	fbid, err := strconv.ParseInt(req.Person, 10, 64)
	if err != nil || fbid <= 0 || req.Text == "" || m.newChats == nil {
		m.fail(id, wire.Internal, writefail.StepStore, nil)
		return
	}
	gen, w := m.writer()
	if w == nil {
		m.fail(id, wire.Refused, writefail.StepWriter, nil) // never asked
		return
	}
	if !m.encryptedLive() {
		m.fail(id, wire.NotConnected, writefail.StepGate, nil) // encrypted or not sent: nothing asked
		return
	}
	if _, ok := m.askNewChat(id, gen, w, &socket.CreateThreadTask{ThreadFBID: fbid, SyncGroup: 1}); !ok {
		return
	}
	resp, ok := m.askNewChat(id, gen, w, &socket.CreateWhatsAppThreadTask{
		WAJID:            fbid,
		OfflineThreadKey: methods.GenerateEpochID(),
		ThreadType:       table.ENCRYPTED_OVER_WA_ONE_TO_ONE,
		FolderType:       table.INBOX,
		BumpTimestampMS:  m.clock.Now().UnixMilli(),
	})
	if !ok {
		return
	}
	var skipped []string
	for _, sub := range resp.LSIssueNewTask {
		if sub == nil {
			continue
		}
		if !newChatTask(sub) {
			skipped = append(skipped, subtaskName(sub))
			continue
		}
		if _, ok := m.askNewChat(id, gen, w, sub); !ok {
			return
		}
	}
	if len(skipped) > 0 {
		slices.Sort(skipped)
		m.diagLine("new chat: " + strconv.Itoa(len(skipped)) + " follow-up tasks not asked: " + strings.Join(skipped, "; "))
	}
	if !m.encryptedLive() {
		m.fail(id, wire.NotConnected, writefail.StepGate, nil) // the encrypted side went while the thread was made: nothing sent
		return
	}

	jid := watypes.NewJID(req.Person, watypes.MessengerServer)
	s := &sender{m: m, gen: gen, w: w, o: o, req: req, p: progressOf(o), jid: jid}
	app, err := s.content(false)
	if err != nil {
		m.fail(id, wire.Internal, writefail.StepSend, err)
		return
	}
	ctx, cancel := m.writeCtx()
	defer cancel()
	var sent whatsmeow.SendResponse
	ran, raw, err := m.ask(ctx, gen, func(ctx context.Context) (err error) {
		if err := s.asking(); err != nil {
			return err // nothing asked
		}
		sent, err = w.SendFBMessage(ctx, jid, app, &waMsgApplication.MessageApplication_Metadata{}, whatsmeow.SendRequestExtra{ID: watypes.MessageID(id)})
		return err
	})
	if err != nil {
		switch {
		case ran && (unsure(raw) || errors.Is(raw, whatsmeow.ErrNotConnected)):
			// It may have reached Meta: unknown, never asked again. That
			// includes whatsmeow's "not connected", which SendFBMessage also
			// answers after the frame went out (a cut connection's
			// retryFrame finding no socket once its reconnect wait ends), so
			// for this first message it never proves nothing left.
			m.noteUnclear(id, writefail.StepSend, err)
			m.forget(id)
		case ran && notReached(raw):
			m.fail(id, wire.NotConnected, writefail.StepSend, err)
		default:
			if ran && !pushback(raw) {
				m.newChats.Hold(wire.Refused)
			}
			m.fail(id, wire.Refused, writefail.StepSend, err)
		}
		return
	}
	chat, ok, err := m.encryptedChatFor(jid)
	if err != nil || !ok {
		m.forget(id) // sent, the chat not stored: unknown, never sent again
		return
	}
	_ = m.keep(pendingKey(o.ChatID), "") // his line is in it: listings store it as any thread
	ms := sent.Timestamp.UnixMilli()
	if sent.Timestamp.IsZero() || ms <= 0 {
		ms = m.clock.Now().UnixMilli()
	}
	m.storeSent(chat, id, "text", req.Text, "", nil, ms)
	m.settle(id, id)
	m.changed()
}

// askNewChat asks Meta one of a new chat's tasks through the pace, under a
// new chat's context. ok is false when it was not taken: the send is then
// failed, and new chats held a day unless the socket was only down.
func (m *Messenger) askNewChat(id string, gen int, w msgrWriter, task socket.Task) (*table.LSTable, bool) {
	ctx, cancel := m.writeCtx()
	defer cancel()
	resp, ran, raw, err := m.execute(withNewChat(ctx), gen, w, task)
	if err == nil && (resp == nil || len(resp.LSIssueNewError) == 0) {
		if resp == nil {
			resp = &table.LSTable{}
		}
		return resp, true
	}
	switch {
	case err != nil && ran && notReached(raw):
		m.fail(id, wire.NotConnected, writefail.StepCreate, err)
		return nil, false
	case err == nil || ran && !pushback(raw):
		// Meta said no (an error answer, or an error row), or an answer
		// that may have made the thread: nothing is sent into it.
		m.newChats.Hold(wire.Refused)
	}
	m.fail(id, wire.Refused, writefail.StepCreate, cmp.Or(err, issueError(resp)))
	return nil, false
}

// issueError is the first error row of a task's answer, by its code; nil
// for none.
func issueError(resp *table.LSTable) error {
	if resp == nil {
		return nil
	}
	for _, e := range resp.LSIssueNewError {
		if e != nil {
			return taskRefused{code: e.ErrorCode}
		}
	}
	return nil
}

// pushback reports whether a client error is Meta pushing back, which
// request has already passed to queuePushedBack (and so held new chats).
func pushback(err error) bool {
	switch kindOf(err) {
	case wire.RateLimited, wire.Checkpoint, meta.ReconnectNeeded, meta.Banned, wire.RegistrationUnclear, wire.Unsupported:
		return true
	}
	return false
}

// notReached reports whether a request failed because a socket was not
// up: nothing reached Meta, and nothing Meta said.
func notReached(err error) bool {
	var op *net.OpError
	if errors.As(err, &op) && op.Op == "dial" {
		return true
	}
	return errors.Is(err, dgw.ErrSocketNotOpen) || errors.Is(err, dgw.ErrDial) ||
		errors.Is(err, whatsmeow.ErrNotConnected) || errors.Is(err, whatsmeow.ErrNotLoggedIn) ||
		errors.Is(err, whatsmeow.ErrClientIsNil)
}

// subtaskName is a follow-up task's kind, for the diagnostics line: the
// library's name for its label (else "unnamed") and Meta's queue name with
// every run of digits made "#" (sanitize), so a hand test can see which
// kinds Meta issues. Never its payload, an ID or a person's name.
func subtaskName(t *table.LSIssueNewTask) string {
	name := "unnamed"
	for n, l := range socket.TaskLabels {
		if l == t.GetLabel() {
			name = n
		}
	}
	queue := sanitize(t.QueueName)
	if len(queue) > 80 {
		queue = queue[:80]
	}
	return name + " (queue " + strconv.Quote(queue) + ")"
}

// pendingKey is the value that marks chat as a new chat's whose first
// message isn't taken yet (its outbox row's ID).
func pendingKey(chat string) string { return "ncpend." + chat }

// heldBackEmpty reports whether chat is a new chat's one-to-one whose first
// message has not been taken (still going, or failed or unclear) and that
// the store doesn't hold: a listing must not store it with none of his
// lines. It is stored when his message is taken, or when a line comes in
// it.
func (m *Messenger) heldBackEmpty(chat string) bool {
	if !strings.HasSuffix(chat, oneToOneSuffix) || m.value(pendingKey(chat)) == "" {
		return false
	}
	_, held := m.st.ChatFor(Name, chat)
	return !held
}
