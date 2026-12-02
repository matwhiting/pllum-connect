package instagram

import (
	"context"

	"go.mau.fi/mautrix-meta/pkg/instameow/slidetypes"

	"github.com/matwhiting/pllum-connect/internal/network"
	"github.com/matwhiting/pllum-connect/internal/wire"
)

// People search, only with WithPeopleSearch (--people-search instagram);
// without it searchPeople and searchesLeft are unsupported and nothing is
// asked.
//
// A search is one request: SearchUsers, the GraphQL query
// IGDOmniPickerSearchResultsListQuery that instagram.com's new-message
// picker sends as he types a name, sent once (NoRetry, writes.go) and only
// when Pllum asks (his click). It is counted first (network.Searches: one
// at a time, SearchesPerHour an hour, SearchesPerDay a local day, none
// while any of Instagram's day-long holds is in force, whichever wrote it:
// its searches', its new chats' and groups', its history queue's), then
// asked through the pace, with the holds read again once its turn has
// come. The library's one exception stays, as for every
// GraphQL request here: Meta's "please reload the page" answer (1357004)
// reloads the inbox and asks once more (Meta refused the first). No
// picture or profile is fetched.
//
// What it found lives only in the answer: no person found is stored (no
// FBID map entry, participant, chat or contact), written to the outbox or
// the diagnostics file, or logged; the diagnostics file gets counts only
// (network.Searches.Noted).
//
//	Meta answered                                  the people, counted
//	the pace refused it, or a hold began meanwhile  its kind (searchLimit for a hold), given back
//	its connection was never made                   offline, given back
//	no answer it could read (5xx, timeout, a cut)   unclear, counted, never asked again
//	a pushback (rate limit, checkpoint, ...)        its kind; Instagram's and Messenger's searches,
//	                                                new chats and queues hold a day (queuePushedBack)
//	any other error answer, or a 4xx               refused; Instagram's searches hold a day

var _ network.PeopleSearcher = (*Instagram)(nil)

var errOffline = &wire.Error{Kind: wire.Offline}

// WithPeopleSearch lets the network search people (--people-search
// instagram). Call it before Start.
func (g *Instagram) WithPeopleSearch() *Instagram {
	g.peopleSearch = true
	return g
}

// SearchesLeft is how many searches may still go (network.Searches.Left);
// it reads the store only. Without the flag none may.
func (g *Instagram) SearchesLeft() network.SearchesLeft {
	if !g.peopleSearch {
		return network.SearchesLeft{}
	}
	return g.searches.Left()
}

// SearchPeople asks Instagram's new-message picker for query (already
// network.CleanQuery's) once, and answers the people it found, in its
// order: at most network.MaxSearchResults, him and a row without an ID left
// out (see the top of this file).
func (g *Instagram) SearchPeople(ctx context.Context, query string) ([]network.FoundPerson, error) {
	if !g.peopleSearch {
		return nil, errUnsupported
	}
	g.mu.Lock()
	state := g.state
	g.mu.Unlock()
	switch state {
	case network.Live, network.CatchingUp:
	case network.Offline:
		return nil, errOffline
	default:
		return nil, errNotConnected
	}
	release, err := g.searches.Take()
	if err != nil {
		return nil, err
	}
	asked := false
	// Deferred, so a panic below can't leave a search running.
	defer func() { release(asked) }()

	gen, cli, _ := g.running()
	if cli == nil {
		return nil, errNotConnected
	}
	wctx, cancel := g.writeCtx()
	defer cancel()
	// ctx is the server's: it ends only at shutdown (a request has no
	// cancel of its own), which ends the search too.
	stop := context.AfterFunc(ctx, cancel)
	defer stop()

	var resp *slidetypes.SearchResponse
	held := false
	ran, raw, err := g.askWhen(wctx, gen, func() bool { held = g.searches.Held(); return !held }, func(ctx context.Context) (err error) {
		asked = true
		resp, err = cli.SearchUsers(ctx, query)
		return err
	})
	switch {
	case !ran && held:
		// A hold began while it waited for its turn (Meta pushed back on
		// either network): asked nothing.
		return nil, g.heldErr()
	case !ran:
		return nil, err // the pace's block, a wait cut short, or the run ended
	case err == nil:
		g.searches.Noted(network.SearchAnswered)
		return g.found(resp), nil
	case pushback(raw):
		// Before unsure: a suspension or an ended session can come as a
		// redirect the library wraps as a failed request, and is its kind.
		// The request's pushedBack has held Instagram's and Messenger's
		// searches, new chats and queues (queuePushedBack).
		g.searches.Noted(network.SearchRefused)
		return nil, err
	case neverReached(raw):
		// The library's one try never made its connection: nothing reached
		// Meta, so the count is given back.
		asked = false
		return nil, errOffline
	case unsure(raw):
		// It may have reached Meta: counted, never asked again.
		g.searches.Noted(network.SearchUnclear)
		return nil, errUnclear
	default:
		g.searches.Noted(network.SearchRefused)
		g.searches.Hold(wire.Refused)
		return nil, errRefused
	}
}

// heldErr is searchLimit until the searches may go again.
func (g *Instagram) heldErr() error {
	e := &wire.Error{Kind: wire.SearchLimit}
	if until := g.searches.Left().Until; !until.IsZero() {
		ms := until.UnixMilli()
		e.UntilMs = &ms
	}
	return e
}

// found is the people a search answered, in its order: each by Instagram
// ID (pk), full name and username; him and a row without an ID left out,
// each person once, at most network.MaxSearchResults. Nothing else of the
// answer (a picture, his FBID) is read.
func (g *Instagram) found(resp *slidetypes.SearchResponse) []network.FoundPerson {
	out := []network.FoundPerson{}
	if resp == nil {
		return out
	}
	self, viewer := g.self(), g.viewer()
	seen := map[string]bool{}
	for _, r := range resp.Data.Results {
		if len(out) == network.MaxSearchResults {
			break
		}
		if r == nil || r.PK == "" || r.PK == self || (viewer != 0 && r.InteropMessagingUserFBID == viewer) || seen[r.PK] {
			continue
		}
		seen[r.PK] = true
		out = append(out, network.FoundPerson{ID: r.PK, Name: r.FullName, Username: r.Username, Verified: r.IsVerified})
	}
	return out
}
