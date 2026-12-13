package server

import (
	"context"
	"encoding/json"
	"time"

	"github.com/matwhiting/pllum-connect/internal/network"
	"github.com/matwhiting/pllum-connect/internal/wire"
)

// The additions to protocol 1 for networks signed in through a website
// (PROTOCOL.md). A network opts into the optional interfaces of package
// network; one without answers `unsupported`.

var (
	unsupported = &wire.Error{Kind: wire.Unsupported}
	// searchBusy answers a people search while another runs, on any
	// network: searchLimit with no untilMs, as a network's own one at a
	// time does.
	searchBusy = &wire.Error{Kind: wire.SearchLimit}
)

// ownMethod is the handler for a method that needs the server's store or
// clock as well as the network.
func (s *server) ownMethod(name string) (handler, bool) {
	switch name {
	case "sendStatus":
		return s.sendStatus, true
	case "messages":
		return s.messages, true
	case "signIn":
		return signIn, true
	case "encryptedHistory":
		return encryptedHistory, true
	case "restoreHistory":
		return restoreHistory, true
	case "contacts":
		return contacts, true
	case "chatWith":
		return chatWith, true
	case "groupWith":
		return groupWith, true
	case "searchPeople":
		return s.searchPeople, true
	case "searchesLeft":
		return s.searchesLeft, true
	case "gateCounts":
		// hidden: it exists only when the helper is started with --gate
		if s.deps.Gate {
			return gateCounts, true
		}
	}
	return nil, false
}

// sendStatus answers sendStatus: the state of a send, asked by message ID or
// by the caller's key. Once the send is sent, it also carries lineID, the
// line's own ID, when the network has kept one that differs from the ID the
// send was made with.
func (s *server) sendStatus(ctx context.Context, n network.Network, params json.RawMessage) (any, error) {
	var p struct {
		MessageID string `json:"messageID"`
		ClientID  string `json:"clientID"`
	}
	if err := decode(params, &p); err != nil {
		return nil, err
	}
	if (p.MessageID == "") == (p.ClientID == "") {
		return nil, badRequest
	}
	r := map[string]any{}
	id := p.MessageID
	if p.ClientID != "" {
		// asked by the caller's key: the send it names, when there is one
		var err error
		if id, err = n.SendFor(p.ClientID); err != nil {
			return nil, err
		}
		if id == "" {
			return map[string]any{"state": network.SendUnknown}, nil
		}
		r["messageID"] = id
	}
	st := n.SendState(id)
	r["state"] = st.State
	if st.Kind != "" {
		r["kind"] = wire.KindOf(&wire.Error{Kind: st.Kind})
	}
	// failStep is optional: the step a failed send failed at, when kept.
	if st.State == network.SendFailed && st.FailStep != "" {
		r["failStep"] = st.FailStep
	}
	// A send by address names the chat it went to once stored, and a new
	// group how many members the network would not add; each only when set.
	if st.ChatID != "" {
		r["chatID"] = st.ChatID
	}
	if st.NotAdded > 0 {
		r["notAdded"] = st.NotAdded
	}
	if st.State == network.SendSent {
		// lineID is optional, so a store that cannot say just leaves it out.
		if o, ok, err := s.store.Outgoing(n.Name(), id); err == nil && ok && o.LineID != "" && o.LineID != id {
			r["lineID"] = o.LineID
		}
	}
	return r, nil
}

// messages answers messages from the store, and, when the page reaches the
// oldest stored line of a chat whose history is not complete, asks the
// network (if it can) to fetch older lines. The answer does not wait for it.
// A page with before is Pllum reading older lines: a network that wants to
// know (network.ScrollBack) is told. A storeOnly page is the store alone:
// it never asks for older lines and tells the network nothing, so Pllum's
// background reads cost no network request and never hold a history queue.
func (s *server) messages(ctx context.Context, n network.Network, params json.RawMessage) (any, error) {
	page, p, err := messagesPage(s.store, n.Name(), params)
	if err != nil {
		return nil, err
	}
	if p.StoreOnly {
		return messagesResult(page), nil
	}
	told := false
	if !page.HasMore {
		told = s.askOlder(n, p.ChatID)
	}
	if p.Before != "" && !told {
		scrolledBack(n)
	}
	return messagesResult(page), nil
}

// scrolledBack tells n, if it wants to know, that Pllum read older lines.
func scrolledBack(n network.Network) {
	if sb, ok := n.(network.ScrollBack); ok {
		sb.ScrolledBack()
	}
}

// olderState is what the server remembers of a chat's FetchOlder calls.
type olderState struct {
	at      time.Time
	running bool
}

func (s *server) now() time.Time {
	if s.deps.Now != nil {
		return s.deps.Now()
	}
	return time.Now()
}

// askOlder calls the network's FetchOlder for the chat unless the network
// has none, the chat's history is complete, one is already running, or the
// last was under olderEvery ago. Before it starts one, it tells the network
// Pllum is reading older lines (scrolledBack), and reports that it did.
func (s *server) askOlder(n network.Network, chatID string) (told bool) {
	op, ok := n.(network.OlderPages)
	if !ok {
		return false
	}
	c, ok, err := s.store.Chat(n.Name(), chatID)
	if err != nil || !ok || c.HistoryComplete {
		return false
	}
	key := n.Name() + "\x00" + c.ID
	now := s.now()
	s.olderMu.Lock()
	st := s.older[key]
	if st.running || (!st.at.IsZero() && now.Sub(st.at) < olderEvery) {
		s.olderMu.Unlock()
		return false
	}
	s.older[key] = olderState{at: now, running: true}
	s.olderMu.Unlock()

	scrolledBack(n)

	s.inFlight.Add(1)
	go func() {
		defer s.inFlight.Done()
		defer func() {
			_ = recover() // a failed fetch is the network's to report, as a state
			s.olderMu.Lock()
			st := s.older[key]
			st.running = false
			s.older[key] = st
			s.olderMu.Unlock()
		}()
		_, _ = op.FetchOlder(s.ctx, c.ID)
	}()
	return true
}

// signIn answers a network's sign-in page. The cookie lists go out as lists,
// never null.
func signIn(ctx context.Context, n network.Network, _ json.RawMessage) (any, error) {
	sp, ok := n.(network.SignInPager)
	if !ok {
		return nil, unsupported
	}
	page := sp.SignIn()
	if page.Required == nil {
		page.Required = []string{}
	}
	if page.Optional == nil {
		page.Optional = []string{}
	}
	return page, nil
}

func encryptedHistory(ctx context.Context, n network.Network, _ json.RawMessage) (any, error) {
	eh, ok := n.(network.EncryptedHistory)
	if !ok {
		return nil, unsupported
	}
	return map[string]any{"state": eh.HistoryState()}, nil
}

// restoreHistory passes his PIN to the network ("" skips). The PIN goes no
// further than the network's call: it is not kept, logged or echoed.
func restoreHistory(ctx context.Context, n network.Network, params json.RawMessage) (any, error) {
	eh, ok := n.(network.EncryptedHistory)
	if !ok {
		return nil, unsupported
	}
	var p struct {
		PIN *string `json:"pin"`
	}
	if err := decode(params, &p); err != nil {
		return nil, err
	}
	if p.PIN == nil {
		return nil, badRequest
	}
	return wire.Empty, eh.RestoreHistory(ctx, []byte(*p.PIN))
}

// recipient is a person by one exact address, as `chatWith`, `send`'s `to`
// and a group's members give it.
type recipient struct {
	Phone  string `json:"phone"`
	UserID string `json:"userID"`
}

func (r recipient) network() network.Recipient {
	return network.Recipient{Phone: r.Phone, UserID: r.UserID}
}

// maxGroupWithMembers is the most members `groupWith` takes: a bound on one
// store read, far above any group Pllum starts (finding a held group is not
// otherwise capped).
const maxGroupWithMembers = 256

// groupWith answers the group the store holds with exactly these people and
// him, or null; read from the store alone, so nothing goes to the network,
// and needing no flag. Members are 2 or more, each one exact address, no two
// the same.
func groupWith(ctx context.Context, n network.Network, params json.RawMessage) (any, error) {
	var p struct {
		Members []recipient `json:"members"`
	}
	if err := decode(params, &p); err != nil {
		return nil, err
	}
	if len(p.Members) < 2 || len(p.Members) > maxGroupWithMembers {
		return nil, badRequest
	}
	members := make([]network.Recipient, len(p.Members))
	seen := make(map[network.Recipient]bool, len(p.Members))
	for i, m := range p.Members {
		members[i] = m.network()
		if !members[i].Valid() || seen[members[i]] {
			return nil, badRequest
		}
		seen[members[i]] = true
	}
	gf, ok := n.(network.GroupFinder)
	if !ok {
		return nil, unsupported
	}
	chat, found, err := gf.GroupWith(ctx, members)
	if err != nil {
		return nil, err
	}
	if !found {
		chat = ""
	}
	return map[string]any{"chatID": nullIfEmpty(chat)}, nil
}

// nullIfEmpty is s, or null when it is empty.
func nullIfEmpty(s string) any {
	if s == "" {
		return nil
	}
	return s
}

// chatWith answers the one-to-one the store holds with a person, by number
// or ID, or null; read from the store alone, so nothing goes to the network.
func chatWith(ctx context.Context, n network.Network, params json.RawMessage) (any, error) {
	var p recipient
	if err := decode(params, &p); err != nil {
		return nil, err
	}
	to := network.Recipient{Phone: p.Phone, UserID: p.UserID}
	if !to.Valid() {
		return nil, badRequest
	}
	cf, ok := n.(network.ChatFinder)
	if !ok {
		return nil, unsupported
	}
	chat, found, err := cf.ChatWith(ctx, to)
	if err != nil {
		return nil, err
	}
	if !found {
		chat = ""
	}
	return map[string]any{"chatID": nullIfEmpty(chat)}, nil
}

// contacts answers a network's own contact store (WhatsApp's linked device),
// read locally; the network makes no request for it. Empty fields go out as
// null, and no contacts as an empty list.
func contacts(ctx context.Context, n network.Network, _ json.RawMessage) (any, error) {
	cl, ok := n.(network.ContactLister)
	if !ok {
		return nil, unsupported
	}
	list, err := cl.Contacts(ctx)
	if err != nil {
		return nil, err
	}
	items := make([]map[string]any, 0, len(list))
	for _, c := range list {
		items = append(items, map[string]any{
			"id":           c.ID,
			"phone":        nullable(c.Phone),
			"name":         nullable(c.Name),
			"pushName":     nullable(c.PushName),
			"businessName": nullable(c.BusinessName),
		})
	}
	return map[string]any{"items": items}, nil
}

// gateCounts answers a network's gate counts (counts only), or unsupported
// for a network with no gate. Only registered with --gate (ownMethod).
func gateCounts(ctx context.Context, n network.Network, _ json.RawMessage) (any, error) {
	g, ok := n.(network.Gate)
	if !ok {
		return nil, unsupported
	}
	return g.GateCounts(), nil
}

// searcher is n's people search, when --people-search names n and n has
// one; else unsupported.
func (s *server) searcher(n network.Network) (network.PeopleSearcher, error) {
	ps, ok := n.(network.PeopleSearcher)
	if !ok || !s.deps.PeopleSearch[n.Name()] {
		return nil, unsupported
	}
	return ps, nil
}

// searchPeople asks the network one people search, as its own web app's
// new-message typeahead does, and answers what it returned (at most
// network.MaxSearchResults) and the searches left. A query CleanQuery
// refuses is badRequest before anything else. One search runs at a time
// across every network (each network also keeps its own one at a time):
// another while one runs is searchLimit, with no untilMs, and asks its
// network nothing. The query and the people go no further than this
// answer: nothing is kept or logged.
func (s *server) searchPeople(ctx context.Context, n network.Network, params json.RawMessage) (any, error) {
	var p struct {
		Query *string `json:"query"`
	}
	if err := decode(params, &p); err != nil {
		return nil, err
	}
	if p.Query == nil {
		return nil, badRequest
	}
	query, ok := network.CleanQuery(*p.Query)
	if !ok {
		return nil, badRequest
	}
	ps, err := s.searcher(n)
	if err != nil {
		return nil, err
	}
	if !s.searching.CompareAndSwap(false, true) {
		return nil, searchBusy
	}
	defer s.searching.Store(false)
	found, err := ps.SearchPeople(ctx, query)
	if err != nil {
		return nil, err
	}
	if len(found) > network.MaxSearchResults {
		found = found[:network.MaxSearchResults]
	}
	items := make([]map[string]any, 0, len(found))
	for _, f := range found {
		items = append(items, map[string]any{
			"id":       f.ID,
			"name":     f.Name,
			"username": nullable(f.Username),
			"detail":   nullable(f.Detail),
			"verified": f.Verified,
		})
	}
	return map[string]any{"items": items, "left": leftResult(ps.SearchesLeft())}, nil
}

// searchesLeft answers the network's searches left, read from the store;
// it sends nothing.
func (s *server) searchesLeft(ctx context.Context, n network.Network, _ json.RawMessage) (any, error) {
	ps, err := s.searcher(n)
	if err != nil {
		return nil, err
	}
	return leftResult(ps.SearchesLeft()), nil
}

// leftResult is a SearchesLeft on the wire: untilMs null when one may go now.
func leftResult(l network.SearchesLeft) map[string]any {
	var until any
	if !l.Until.IsZero() {
		until = l.Until.UnixMilli()
	}
	return map[string]any{"hour": l.Hour, "day": l.Day, "untilMs": until}
}
