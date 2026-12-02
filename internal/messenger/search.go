package messenger

import (
	"context"
	"slices"
	"strconv"
	"sync"
	"time"

	"go.mau.fi/mautrix-meta/pkg/messagix/socket"
	"go.mau.fi/mautrix-meta/pkg/messagix/table"

	"github.com/matwhiting/pllum-connect/internal/network"
	"github.com/matwhiting/pllum-connect/internal/wire"
)

// People search, only with WithPeopleSearch (--people-search messenger);
// without it searchPeople and searchesLeft are unsupported, nothing is
// asked, and the task gate (allowedWrite) refuses every search task.
//
// A search is what messenger.com's new-message typeahead sends as he types
// a name, as mautrix-meta v0.2611.0's connector copies it
// (MetaClient.SearchUsers, pkg/connector/startchat.go): a SearchUserTask
// with only the cleaned query, the nine SupportedTypes and SurfaceType 5,
// every other field null, and 10 ms after it began its Secondary copy, each
// over the main socket by ExecuteTasks. Both go in one turn of the pace and
// only when Pllum asks (his click), each once: ExecuteTasks writes one
// one-off stream on the socket and never asks again (messagix
// makeLSRequest, dgw DoOneOffStream), and the helper never asks either
// again. The secondary's answer is dropped, as the connector drops it; its
// error counts only when it is Meta pushing back. A primary that has failed
// before the secondary's 10 ms are up asks no secondary. The task gate
// admits the two only under a search's context mark, only as built here.
// The answer waits for the secondary to settle too (at most writeWait, if
// Meta is slow with it), so a slow secondary slows his result; it holds up
// no send, as the pace spaces requests and locks nothing.
//
// It is counted first (network.Searches: one at a time, SearchesPerHour an
// hour, SearchesPerDay a local day, none while any of Messenger's day-long
// holds is in force, whichever wrote it: its searches', its new chats',
// its history queue's), then asked through the pace, with the holds read
// again once its turn has come. It needs the main socket connected (the
// encrypted one need not be).
//
// What it found lives only in the answer: the answer's table is read for
// its search results and goes nowhere else (no ingest), so no person found
// is stored (no participant, chat or contact), written to the outbox or the
// diagnostics file, or logged; the diagnostics file gets counts only
// (network.Searches.Noted).
//
//	Meta answered                                   the people, counted
//	Meta answered with an error row (LSIssueNewError)  refused; Messenger's searches hold a day
//	the pace refused it, or a hold began meanwhile  its kind (searchLimit for a hold), given back
//	the main socket was not open                    offline, given back
//	no answer it could read (a timeout, a cut)      unclear, counted, never asked again
//	a pushback on either task (rate limit, ...)     its kind; Messenger's and Instagram's searches,
//	                                                new chats and queues hold a day (queuePushedBack)
//	any other error                                 refused; Messenger's searches hold a day

var _ network.PeopleSearcher = (*Messenger)(nil)

var errOffline = &wire.Error{Kind: wire.Offline}

// searchTypes are the kinds of result a search asks for, in the
// connector's order.
var searchTypes = []table.SearchType{
	table.SearchTypeContact, table.SearchTypeGroup, table.SearchTypePage, table.SearchTypeNonContact,
	table.SearchTypeIGContactFollowing, table.SearchTypeIGContactNonFollowing,
	table.SearchTypeIGNonContactFollowing, table.SearchTypeIGNonContactNonFollowing,
	table.SearchTypeCommunityMessagingThread,
}

const (
	// searchSurface is the typeahead's surface, as the connector sends it.
	searchSurface = 5
	// secondaryAfter is how long after the primary the secondary goes.
	secondaryAfter = 10 * time.Millisecond
)

// searchTasks are a search's two tasks for query: the primary and its
// secondary copy.
func searchTasks(query string) (primary, secondary *socket.SearchUserTask) {
	primary = &socket.SearchUserTask{
		Query:          query,
		SupportedTypes: slices.Clone(searchTypes),
		SurfaceType:    searchSurface,
	}
	copied := *primary
	copied.SupportedTypes = slices.Clone(searchTypes)
	copied.Secondary = true
	return primary, &copied
}

// searchTask reports whether a task is one a search may ask: a
// SearchUserTask (primary or secondary) with a query, exactly as
// searchTasks builds it.
func searchTask(task socket.Task) bool {
	t, ok := task.(*socket.SearchUserTask)
	return ok && t != nil && t.Query != "" && slices.Equal(t.SupportedTypes, searchTypes) && t.SurfaceType == searchSurface &&
		t.SessionID == nil && t.SelectedParticipants == nil && t.GroupID == nil && t.CommunityID == nil && t.QueryID == nil
}

// searchKey marks a people search's context: only under it does the task
// gate admit a search's tasks.
type searchKey struct{}

// withSearch is ctx marked as a people search's.
func withSearch(ctx context.Context) context.Context {
	return context.WithValue(ctx, searchKey{}, true)
}

// inSearch reports whether ctx is a people search's.
func inSearch(ctx context.Context) bool {
	on, _ := ctx.Value(searchKey{}).(bool)
	return on
}

// WithPeopleSearch lets the network search people (--people-search
// messenger). Call it before Start.
func (m *Messenger) WithPeopleSearch() *Messenger {
	m.peopleSearch = true
	return m
}

// SearchesLeft is how many searches may still go (network.Searches.Left);
// it reads the store only. Without the flag none may.
func (m *Messenger) SearchesLeft() network.SearchesLeft {
	if !m.peopleSearch {
		return network.SearchesLeft{}
	}
	return m.searches.Left()
}

// mainUp reports whether the main socket is connected, and whether the
// network is offline (signed in, its connection down).
func (m *Messenger) mainUp() (up, offline bool) {
	m.mu.Lock()
	state := m.state
	m.mu.Unlock()
	m.gauge.mu.Lock()
	up = m.gauge.counts.MainConnected
	m.gauge.mu.Unlock()
	return up, state == network.Offline
}

// SearchPeople asks Messenger's new-message typeahead for query (already
// network.CleanQuery's) once, and answers the people it found, in its
// order (see the top of this file).
func (m *Messenger) SearchPeople(ctx context.Context, query string) ([]network.FoundPerson, error) {
	if !m.peopleSearch {
		return nil, errUnsupported
	}
	if up, offline := m.mainUp(); !up {
		if offline {
			return nil, errOffline
		}
		return nil, errNotConnected
	}
	release, err := m.searches.Take()
	if err != nil {
		return nil, err
	}
	asked := false
	// Deferred, so a panic below can't leave a search running.
	defer func() { release(asked) }()

	gen, w := m.writer()
	if w == nil {
		return nil, errNotConnected
	}
	primary, secondary := searchTasks(query)
	wctx, cancel := m.writeCtx()
	defer cancel()
	// ctx is the server's: it ends only at shutdown (a request has no
	// cancel of its own), which ends the search too.
	stop := context.AfterFunc(ctx, cancel)
	defer stop()
	sctx := withSearch(wctx)
	if !allowedWrite(sctx, primary) || !allowedWrite(sctx, secondary) {
		return nil, errNotAllowed
	}

	var resp *table.LSTable
	held := false
	ran, raw, err := m.askWhen(sctx, gen, func() bool { held = m.searches.Held(); return !held }, func(ctx context.Context) (err error) {
		asked = true
		resp, err = askBoth(ctx, w, primary, secondary)
		return err
	})
	switch {
	case !ran && held:
		// A hold began while it waited for its turn (Meta pushed back on
		// either network): asked nothing.
		return nil, m.heldErr()
	case !ran:
		return nil, err // the pace's block, a wait cut short, or the run ended
	case err == nil && resp != nil && len(resp.LSIssueNewError) > 0:
		// Meta answered no.
		m.searches.Noted(network.SearchRefused)
		m.searches.Hold(wire.Refused)
		return nil, errRefused
	case err == nil:
		m.searches.Noted(network.SearchAnswered)
		return m.found(resp), nil
	case pushback(raw):
		// The request's pushedBack has held Messenger's and Instagram's
		// searches, new chats and queues (queuePushedBack).
		m.searches.Noted(network.SearchRefused)
		return nil, err
	case notReached(raw):
		// The main socket was not open: nothing reached Meta, so the count
		// is given back.
		asked = false
		return nil, errOffline
	case unsure(raw):
		// It may have reached Meta: counted, never asked again.
		m.searches.Noted(network.SearchUnclear)
		return nil, errUnclear
	default:
		m.searches.Noted(network.SearchRefused)
		m.searches.Hold(wire.Refused)
		return nil, errRefused
	}
}

// askBoth asks the primary task and, 10 ms after it began, the secondary,
// unless the primary has failed by then, as the connector sends them; it
// waits for both. Its answer is the primary's; its error is the primary's,
// or the secondary's when that one is Meta pushing back and the primary's
// isn't.
func askBoth(ctx context.Context, w msgrWriter, primary, secondary socket.Task) (*table.LSTable, error) {
	failed := make(chan struct{})
	var once sync.Once
	fail := func() { once.Do(func() { close(failed) }) }
	second := make(chan error, 1)
	go func() {
		t := time.NewTimer(secondaryAfter)
		defer t.Stop()
		select {
		case <-t.C:
		case <-failed:
			second <- nil // not asked
			return
		case <-ctx.Done():
			second <- nil
			return
		}
		select {
		case <-failed: // both came due at once: the primary's failure wins
			second <- nil
			return
		default:
		}
		_, err := w.ExecuteTasks(ctx, secondary) // its answer is dropped
		second <- err
	}()
	defer fail() // a panic below asks no secondary
	resp, err := w.ExecuteTasks(ctx, primary)
	if err != nil {
		fail()
	}
	if serr := <-second; serr != nil && pushback(serr) && !pushback(err) {
		return nil, serr
	}
	return resp, err
}

// heldErr is searchLimit until the searches may go again.
func (m *Messenger) heldErr() error {
	e := &wire.Error{Kind: wire.SearchLimit}
	if until := m.searches.Left().Until; !until.IsZero() {
		ms := until.UnixMilli()
		e.UntilMs = &ms
	}
	return e
}

// found is the people a search answered, in its order: the Messenger
// people he can message, as the connector keeps them (a one-to-one with an
// FBID that he can message, or with another user he hasn't blocked), and
// of those only Messenger contacts and non-contacts (no group, page,
// community or Instagram account), each by FBID, display name and context
// line; him left out, each person once, at most network.MaxSearchResults.
// Nothing else of the answer (a picture, another table) is read.
func (m *Messenger) found(resp *table.LSTable) []network.FoundPerson {
	out := []network.FoundPerson{}
	if resp == nil {
		return out
	}
	_, self := m.self()
	seen := map[int64]bool{}
	for _, r := range resp.LSInsertSearchResult {
		if len(out) == network.MaxSearchResults {
			break
		}
		if r == nil || (r.Type_ != table.SearchTypeContact && r.Type_ != table.SearchTypeNonContact) || !r.ThreadType.IsOneToOne() {
			continue
		}
		canMessage := r.CanViewerMessage || (r.OtherUserId != 0 && r.BlockedByViewerStatus == 0)
		fbid := r.GetFBID()
		if !canMessage || fbid <= 0 || fbid == self || seen[fbid] {
			continue
		}
		seen[fbid] = true
		out = append(out, network.FoundPerson{ID: strconv.FormatInt(fbid, 10), Name: r.DisplayName, Detail: r.ContextLine, Verified: r.IsVerified})
	}
	return out
}
