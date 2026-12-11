package whatsapp

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"google.golang.org/protobuf/proto"

	"github.com/matwhiting/pllum-connect/internal/network"
	"github.com/matwhiting/pllum-connect/internal/store"
	"github.com/matwhiting/pllum-connect/internal/wire"
	"github.com/matwhiting/pllum-connect/internal/writefail"
)

// Groups by number. GroupWith finds the group the store holds with exactly
// these people and him, each by their number's JID or the LID the device
// maps it to (or WhatsApp's own form of a typed number), from the store and
// the device only; it needs no flag.
//
// A send to several people (SendToGroup) goes into that group, if there is
// one, as an ordinary send counted nowhere. Otherwise it is a new group,
// only with --new-groups whatsapp (WithNewGroups; else unsupported): 2 to
// 10 people the device already knows (his contact store, a LID mapped to
// the number, or WhatsApp's form of it from an earlier new chat; anyone
// else is notFound, and nothing is asked: a group never asks IsOnWhatsApp),
// a name of 1 to 25 characters, and his text. It is counted first
// (network.NewChats.TakeGroup: at most WhatsAppNewGroupsPerDay a local day,
// each also one of the day's new chats, none during a hold), kept in the
// outbox under the caller's key, and made in the background as one job:
// CreateGroup's request with only the name and the members' numbers, sent
// once with whatsmeow's own retry off (creategroup.go); the group is
// stored as soon as WhatsApp has made it (every member sees it then), then
// his message goes into it as any send. A member WhatsApp would not
// add (their privacy needs an invite) is not invited; the message goes to
// those added and sendStatus counts the rest as notAdded. A group nobody
// could be added to is failed refused, and holds new chats and groups a
// day, as does any refusal of the group or of its first message. A group
// whose ask may have reached WhatsApp without an answer (not connected
// included) is unknown, and like every group asked, never asked again; if
// its message fails, the group stays and a send into it (by chatID) is the
// way to try again. A group the helper stopped before asking is failed
// notConnected at the next start, keeping its counts.

// newGroupPrefix starts the chat a new group's send is kept under until
// WhatsApp has made the group: newgroup:<message ID>. It is no JID, so
// nothing is ever sent to it.
const newGroupPrefix = "newgroup:"

// maxGroupName is the longest name WhatsApp takes, in characters (whatsmeow:
// a longer one is refused with a 406).
const maxGroupName = 25

// groupRequest is what a new group's send keeps of the group in its
// request: the members as CreateGroup is asked them, the name, and once
// the group is made, how many members WhatsApp would not add.
type groupRequest struct {
	Members  []string `json:"members"`
	Name     string   `json:"name"`
	NotAdded int      `json:"notAdded,omitempty"`
}

var (
	_ network.GroupFinder    = (*WhatsApp)(nil)
	_ network.NewGroupSender = (*WhatsApp)(nil)
)

// GroupWith is the newest writable group the store holds whose members
// other than him are exactly these people (see the top of this file). It
// reads the store and the device's LID map only; nothing goes to WhatsApp.
func (w *WhatsApp) GroupWith(ctx context.Context, members []network.Recipient) (string, bool, error) {
	ids, _, err := w.memberSets(members)
	if err != nil {
		return "", false, err
	}
	return w.st.GroupWith(Name, ids)
}

// memberSets is each member as the person it names (a number's JID, or a
// LID as given) and the IDs the store may hold them under. Two members who
// are one person, or a member who is him, are a bad request.
func (w *WhatsApp) memberSets(members []network.Recipient) ([][]string, []types.JID, error) {
	ids := make([][]string, len(members))
	jids := make([]types.JID, len(members))
	seen := map[string]bool{}
	for i, m := range members {
		jid, err := recipientJID(m)
		if err != nil {
			return nil, nil, err
		}
		if w.isSelf(jid) || w.isSelf(w.known(jid)) {
			return nil, nil, errBadRequest
		}
		jids[i], ids[i] = jid, w.memberIDs(jid)
		for _, id := range ids[i] {
			if seen[id] {
				return nil, nil, errBadRequest
			}
			seen[id] = true
		}
	}
	return ids, jids, nil
}

// memberIDs are the IDs a person may be held under: as named, the LID or
// number the device maps that to, and WhatsApp's own form of a typed
// number with its counterpart.
func (w *WhatsApp) memberIDs(jid types.JID) []string {
	var out []string
	add := func(j types.JID) {
		if j.IsEmpty() || !isPerson(j) {
			return
		}
		if s := norm(j).String(); !slices.Contains(out, s) {
			out = append(out, s)
		}
	}
	add(jid)
	add(w.known(jid))
	if to, ok := w.st.AliasTarget(Name, norm(jid).String()); ok {
		if j, err := types.ParseJID(to); err == nil && isPerson(j) {
			add(j)
			add(w.known(norm(j)))
		}
	}
	return out
}

// validGroupName reports whether name, trimmed, is a name WhatsApp takes:
// 1 to 25 characters of UTF-8 on one line, with no control characters.
func validGroupName(name string) bool {
	if !utf8.ValidString(name) || name == "" || utf8.RuneCountInString(name) > maxGroupName {
		return false
	}
	for _, r := range name {
		if unicode.IsControl(r) || unicode.In(r, unicode.Zl, unicode.Zp) {
			return false
		}
	}
	return true
}

// SendToGroup sends m (text only) to the people m.Group names (see the top
// of this file). It answers the group's ID when the store holds it, else ""
// (a new group, until it is made). A repeat under the caller's key
// (m.ClientID, required) answers the send it made and asks nothing: a
// group going, made, refused or unknown. New groups go one at a time with
// new chats (ncmu), so a repeat that comes while the first is still being
// kept waits for it and answers it.
func (w *WhatsApp) SendToGroup(ctx context.Context, m network.Outgoing) (string, string, error) {
	if !w.newGroups {
		return "", "", errUnsupported
	}
	if m.Group == nil {
		return "", "", writefail.At(writefail.StepRequest, errBadRequest)
	}
	g := *m.Group
	g.Name = strings.TrimSpace(g.Name)
	m.Group = &g
	if m.ChatID != "" || m.To != nil || !m.Group.Valid() || !validGroupName(m.Group.Name) ||
		m.ClientID == "" || strings.TrimSpace(m.Text) == "" || m.File != "" || m.ReplyTo != "" {
		return "", "", writefail.At(writefail.StepRequest, errBadRequest)
	}
	ids, jids, err := w.memberSets(m.Group.Members)
	if err != nil {
		return "", "", writefail.At(writefail.StepRequest, err)
	}
	w.ncmu.Lock()
	defer w.ncmu.Unlock()
	if id, chat, done, err := w.repeatGroup(m.ClientID); err != nil || done {
		return id, chat, writefail.At(writefail.StepRequest, err)
	}
	if err := w.writeGate(); err != nil && err != errOffline {
		return "", "", writefail.At(writefail.StepGate, err)
	}
	if chat, ok, err := w.st.GroupWith(Name, ids); err != nil {
		return "", "", writefail.At(writefail.StepStore, err)
	} else if ok {
		m.ChatID, m.Group = chat, nil
		id, err := w.send(ctx, m, true)
		return id, chat, err
	}
	// A new group: it goes only while connected.
	if err := w.writeGate(); err != nil {
		return "", "", writefail.At(writefail.StepGate, err)
	}
	cli := w.client()
	if cli == nil {
		return "", "", writefail.At(writefail.StepWriter, errNotConnected)
	}
	members := make([]string, len(jids))
	for i, jid := range jids {
		target, known := w.knownOnWhatsApp(ctx, jid)
		if !known {
			return "", "", writefail.At(writefail.StepLookup, errNotFound) // nothing asked, nothing counted
		}
		if target.Server == types.HiddenUserServer {
			if pn := w.known(target); !pn.IsEmpty() {
				target = pn // each member by their number
			}
		}
		members[i] = norm(target).String()
	}
	if err := w.newChats.TakeGroup(); err != nil {
		return "", "", writefail.At(writefail.StepGate, err)
	}
	now := w.clock.Now()
	id := cli.GenerateMessageID()
	body, err := json.Marshal(sendRequest{Text: m.Text, Kind: "text", Group: &groupRequest{Members: members, Name: m.Group.Name}})
	if err != nil {
		return "", "", writefail.At(writefail.StepStore, errInternal)
	}
	if err := w.st.PutOutgoing(Name, store.Outgoing{ID: id, ChatID: newGroupPrefix + id, Kind: outMessage, Client: m.ClientID,
		MadeMs: now.UnixMilli(), Request: body}); err != nil {
		if id, chat, done, rerr := w.repeatGroup(m.ClientID); rerr == nil && done {
			return id, chat, nil // another call with this key kept it first
		}
		return "", "", writefail.At(writefail.StepStore, err)
	}
	w.smu.Lock()
	w.ownGroups[id] = true
	w.smu.Unlock()
	w.enqueue(sendJob{id: id, madeMs: now.UnixMilli(), deadline: now.Add(sendWait)})
	return id, "", nil
}

// unaskedGroup reports whether a row is a new group never asked: still
// waiting for its group, its message (kept before the ask) never built.
func unaskedGroup(o store.Outgoing) bool {
	return strings.HasPrefix(o.ChatID, newGroupPrefix) && len(o.Message) == 0
}

// failUnaskedGroups fails every new group an earlier run kept and never
// asked (the helper stopped inside its wait) with notConnected, as
// Instagram's and LinkedIn's are at their start: it is never made later,
// when Pllum has shown it Not confirmed and its count was taken on another
// day. Its counts are kept, and its key may start it again (repeatGroup).
// It runs at start, before any send can be kept; a store that can't be
// read leaves the rows to makeGroup, which fails them the same way.
func (w *WhatsApp) failUnaskedGroups() {
	rows, err := w.st.OutgoingSending(Name)
	if err != nil {
		return
	}
	for _, o := range rows {
		if unaskedGroup(o) {
			w.fail(o.ID, wire.NotConnected, writefail.StepStopped, nil)
		}
	}
}

// ownGroup reports whether this run's SendToGroup kept the new group id.
func (w *WhatsApp) ownGroup(id string) bool {
	w.smu.Lock()
	defer w.smu.Unlock()
	return w.ownGroups[id]
}

// repeatGroup answers a send to several people already kept under the
// caller's key: done is true for every one of them except a new group that
// failed before anything was asked (offline or not connected while it
// waited, or held since it was kept), which makes a new send. A key naming a send to one person is a
// bad request.
func (w *WhatsApp) repeatGroup(client string) (id, chat string, done bool, err error) {
	o, ok, err := w.st.OutgoingClient(Name, client)
	if err != nil || !ok {
		return "", "", false, writefail.At(writefail.StepStore, err) // nil when it is only not kept
	}
	var req sendRequest
	_ = json.Unmarshal(o.Request, &req)
	waiting := strings.HasPrefix(o.ChatID, newGroupPrefix)
	if o.Kind != outMessage || (req.Group == nil && !req.ToGroup && !inGroup(o.ChatID)) {
		return "", "", false, errBadRequest
	}
	if waiting && o.State == store.OutFailed &&
		(o.Fail == string(wire.Offline) || o.Fail == string(wire.NotConnected) || o.Fail == string(wire.NewChatHold)) {
		return "", "", false, nil
	}
	if !waiting {
		if held, ok := w.st.ChatFor(Name, o.ChatID); ok {
			chat = held
		}
	}
	return o.ID, chat, true, nil
}

// inGroup reports whether chat is a group's.
func inGroup(chat string) bool {
	j, err := types.ParseJID(chat)
	return err == nil && j.Server == types.GroupServer
}

// makeGroup is a new group's job before its message: CreateGroupOnce
// asked once (creategroup.go), the group stored at once, and the send as
// it now is (into the group, its message built). A group with exactly
// these people the store already holds (made by an earlier job under
// another key) is not made again: the send moves into it, its counts given
// back. It answers an error, with the send settled, when the message is
// not to go:
//   - without --new-groups (a send kept by a run that had it): failed
//     unsupported, nothing asked;
//   - asked before and never settled (a cut-off, a restart): unknown, never
//     asked again;
//   - kept by an earlier run and never asked (one the start did not fail):
//     failed notConnected, nothing asked, its counts kept;
//   - held since it was kept: failed newChatHold, nothing asked, its counts
//     given back;
//   - no answer in time, the connection cut off while waiting, "not
//     connected", or an answer (or an error) that is not WhatsApp's
//     refusal: unknown;
//   - WhatsApp answered with an error: failed refused (rateLimited for a
//     rate limit), and new chats and groups held a day;
//   - nobody could be added: the group stored, failed refused, held a day.
func (w *WhatsApp) makeGroup(ctx context.Context, cli waClient, o store.Outgoing, req sendRequest) (store.Outgoing, sendRequest, error) {
	if !w.newGroups {
		w.failRow(o.ID, wire.Unsupported, writefail.StepRequest)
		return o, req, writefail.At(writefail.StepRequest, errUnsupported)
	}
	if len(o.Message) > 0 {
		_ = w.st.SetOutgoingState(Name, o.ID, store.OutUnknown, "")
		return o, req, writefail.At(writefail.StepCreate, errUnclear)
	}
	if !w.ownGroup(o.ID) {
		// Kept by an earlier run and never asked (one the start could not
		// fail): failed notConnected, its counts kept, never made later.
		w.failRow(o.ID, wire.NotConnected, writefail.StepStopped)
		return o, req, writefail.At(writefail.StepStopped, errNotConnected)
	}
	participants := make([]types.JID, 0, len(req.Group.Members))
	ids := make([][]string, 0, len(req.Group.Members))
	for _, s := range req.Group.Members {
		j, err := types.ParseJID(s)
		if err != nil || !isPerson(j) {
			w.failRow(o.ID, wire.Internal, writefail.StepStore)
			return o, req, writefail.At(writefail.StepStore, errInternal)
		}
		participants = append(participants, j)
		ids = append(ids, w.memberIDs(j))
	}
	// Made meanwhile (an earlier job, under another key, for the same
	// people): this send goes into it, as an ordinary send counted nowhere.
	// Jobs run one at a time, so an earlier one has stored its group by now.
	if chat, ok, err := w.st.GroupWith(Name, ids); err != nil {
		return o, req, stepErr(writefail.StepStore, errUnclear, err) // nothing asked; tried again
	} else if ok {
		into := sendRequest{Text: req.Text, Kind: "text", ToGroup: true}
		body, err := json.Marshal(into)
		if err != nil {
			return o, req, writefail.At(writefail.StepStore, errInternal)
		}
		if err := w.st.SetOutgoingChat(Name, o.ID, chat, body); err != nil {
			return o, req, stepErr(writefail.StepStore, errUnclear, err) // nothing asked; tried again
		}
		w.newChats.GiveGroup()
		o.ChatID, o.Request = chat, body
		return o, into, nil
	}
	// Held since it was kept (another group or new chat was refused): asked
	// nothing, its counts given back.
	if w.newChats.Held() {
		w.newChats.GiveGroup()
		w.failRow(o.ID, wire.NewChatHold, writefail.StepGate)
		return o, req, writefail.At(writefail.StepGate, &wire.Error{Kind: wire.NewChatHold})
	}
	b, err := proto.Marshal(&waE2E.Message{Conversation: proto.String(req.Text)})
	if err != nil {
		w.failRow(o.ID, wire.Internal, writefail.StepStore)
		return o, req, writefail.At(writefail.StepStore, errInternal)
	}
	// Kept before the ask: a try that finds it kept knows it was asked.
	if err := w.st.SetOutgoingMessage(Name, o.ID, b); err != nil {
		return o, req, stepErr(writefail.StepStore, errUnclear, err) // nothing asked; tried again
	}
	o.Message = b
	info, err := cli.CreateGroupOnce(ctx, req.Group.Name, participants)
	if err != nil {
		var iq *whatsmeow.IQError
		if unclearSend(err) || !errors.As(err, &iq) {
			// No answer, one that can't be read, the one try's connection
			// cut (DisconnectedError), or anything else once the ask may
			// have gone. That includes "not connected": whatsmeow answers
			// it after a frame went out where it retries (retryFrame), and
			// it is no proof here either. The group may have been made:
			// unknown, never asked again.
			_ = w.st.SetOutgoingState(Name, o.ID, store.OutUnknown, "")
			return o, req, stepErr(writefail.StepCreate, errUnclear, err)
		}
		// WhatsApp answered with an error: refused.
		kind := wire.Refused
		if errors.Is(err, whatsmeow.ErrIQRateOverLimit) {
			kind = wire.RateLimited
		}
		w.newChats.Hold(kind)
		w.failRow(o.ID, kind, writefail.StepCreate)
		return o, req, stepErr(writefail.StepCreate, &wire.Error{Kind: kind}, err)
	}
	if info == nil || info.JID.Server != types.GroupServer || info.JID.User == "" {
		_ = w.st.SetOutgoingState(Name, o.ID, store.OutUnknown, "") // made, but not named
		return o, req, writefail.At(writefail.StepCreate, errUnclear)
	}
	group := norm(info.JID).String()
	parts, added := w.groupParticipants(info)
	req.Group.NotAdded = max(len(participants)-added, 0)
	body, err := json.Marshal(req)
	if err != nil {
		_ = w.st.SetOutgoingState(Name, o.ID, store.OutUnknown, "")
		return o, req, writefail.At(writefail.StepStore, errInternal)
	}
	title := cmp.Or(info.Name, req.Group.Name)
	stored := w.st.PutChat(Name, store.ChatInfo{ID: group, Kind: "group", Title: &title, Participants: parts})
	if err := w.st.SetOutgoingChat(Name, o.ID, group, body); err != nil {
		_ = w.st.SetOutgoingState(Name, o.ID, store.OutUnknown, "")
		w.changed()
		return o, req, stepErr(writefail.StepStore, errUnclear, err)
	}
	o.ChatID, o.Request = group, body
	if stored == nil {
		w.changed()
	}
	if added == 0 {
		w.newChats.Hold(wire.Refused)
		w.failRow(o.ID, wire.Refused, writefail.StepCreate)
		return o, req, writefail.At(writefail.StepCreate, errRefused) // nobody could be added
	}
	return o, req, nil
}

// groupParticipants are a new group's people as the store keeps them (him,
// and each member WhatsApp added, by number when known), and how many
// members were added. A member answered with an error was not added.
func (w *WhatsApp) groupParticipants(info *types.GroupInfo) ([]store.Participant, int) {
	var parts []store.Participant
	self, added := false, 0
	for _, p := range info.Participants {
		if w.isSelfAny(p.JID, p.PhoneNumber, p.LID) {
			if !self {
				parts = append(parts, store.Participant{ID: w.self(), IsSelf: true})
				self = true
			}
			continue
		}
		jid := p.PhoneNumber
		if jid.IsEmpty() {
			jid = p.JID
		}
		if p.Error != 0 || !isPerson(jid) {
			continue
		}
		added++
		parts = append(parts, store.Participant{ID: w.personID(jid), Name: w.titleOf(jid), Phone: w.phoneOf(jid)})
	}
	if !self && w.self() != "" {
		parts = append(parts, store.Participant{ID: w.self(), IsSelf: true})
	}
	return parts, added
}

// isSelfAny reports whether any of the JIDs set is his.
func (w *WhatsApp) isSelfAny(jids ...types.JID) bool {
	for _, j := range jids {
		if !j.IsEmpty() && w.isSelf(j) {
			return true
		}
	}
	return false
}
