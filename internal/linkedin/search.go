package linkedin

import (
	"context"
	"errors"
	"strings"

	"go.mau.fi/mautrix-linkedin/pkg/linkedingo"

	"github.com/matwhiting/pllum-connect/internal/network"
	"github.com/matwhiting/pllum-connect/internal/wire"
)

// People search, only with WithPeopleSearch (--people-search linkedin);
// without it searchPeople and searchesLeft are unsupported and nothing is
// asked.
//
// A search is one request: the patched Search (PLLUM-CHANGES.md, change
// 6), the messaging typeahead linkedin.com's New message sends as a name is
// typed, its query exactly the web's, tried once (WithoutRetry: DoRaw never
// loops on a network error or a 502 to 504; the library's http.Client
// follows no redirect), logging nothing, and only when Pllum asks (his
// click). Never during a pause (rateLimited, nothing asked or counted).
// It is counted first (network.Searches: one at a time, SearchesPerHour an
// hour, SearchesPerDay a local day, none while any of LinkedIn's day-long
// holds is in force: its searches', its new chats' and groups', its
// history queue's, network.NetworkHeld), then asked at once as a write is
// (ask: no pace), with the pause and the holds read again right before it.
// No picture, profile or contact info is fetched.
//
// What it found lives only in the answer: no person found is stored (no
// participant, chat or contact), written to the outbox or the diagnostics
// file, or logged; the diagnostics file gets counts only
// (network.Searches.Noted).
//
//	LinkedIn answered                              the people, counted
//	paused, the run ended, or a hold began         its kind (searchLimit for a hold), given back
//	its connection was never made                  offline, given back
//	a 403, 429 or 999                              rateLimited: LinkedIn pauses, and its searches,
//	                                               new chats and queue hold a day (queuePushedBack)
//	a 401, a 302, li_at deleted                    notConnected: the session ends, and the same hold
//	a 400, 404 or 422                              refused; LinkedIn's searches hold a day
//	anything else (5xx, timeout, a cut, an         unclear, counted, never asked again
//	unreadable answer, another 4xx)
//
// A person found is never a new chat's target: a new chat goes only to
// someone a listing named (newchat.go), and nothing found is stored, so a
// non-connection's 403 is never asked.

var _ network.PeopleSearcher = (*LinkedIn)(nil)

var (
	errOffline = &wire.Error{Kind: wire.Offline}
	errUnclear = &wire.Error{Kind: wire.Unclear}
)

// WithPeopleSearch lets the network search people (--people-search
// linkedin). Call it before Start.
func (l *LinkedIn) WithPeopleSearch() *LinkedIn {
	l.peopleSearch = true
	return l
}

// SearchesLeft is how many searches may still go (network.Searches.Left);
// it reads the store only. Without the flag none may.
func (l *LinkedIn) SearchesLeft() network.SearchesLeft {
	if !l.peopleSearch {
		return network.SearchesLeft{}
	}
	return l.searches.Left()
}

// SearchPeople asks LinkedIn's messaging typeahead for query (already
// network.CleanQuery's) once, and answers the members it found, in its
// order: at most network.MaxSearchResults, him and a row without an ID left
// out (see the top of this file).
func (l *LinkedIn) SearchPeople(ctx context.Context, query string) ([]network.FoundPerson, error) {
	if !l.peopleSearch {
		return nil, errUnsupported
	}
	// Never while paused, before anything is counted.
	if _, blocked := l.pause.blocked(); blocked {
		return nil, errRateLimited
	}
	l.mu.Lock()
	state := l.state
	l.mu.Unlock()
	switch state {
	case network.Live, network.CatchingUp:
	case network.Offline:
		return nil, errOffline
	default:
		return nil, errNotConnected
	}
	release, err := l.searches.Take()
	if err != nil {
		return nil, err
	}
	asked := false
	// Deferred, so a panic below can't leave a search running.
	defer func() { release(asked) }()

	gen, cli := l.running()
	if cli == nil {
		return nil, errNotConnected
	}
	wctx, cancel := writeCtx(ctx)
	defer cancel()

	var rows []linkedingo.SearchResult
	held := false
	ran, raw, err := l.askWhen(wctx, gen, func() bool { held = l.searches.Held(); return !held }, func(ctx context.Context) (err error) {
		asked = true
		rows, err = cli.Search(ctx, query)
		return err
	})
	switch {
	case !ran && held:
		// A hold began since it was counted: asked nothing.
		return nil, l.heldErr()
	case !ran:
		return nil, err // paused just now, or the run ended
	case err == nil:
		l.searches.Noted(network.SearchAnswered)
		return l.found(rows), nil
	case wire.KindOf(err) == wire.RateLimited:
		// LinkedIn pushed back: the pause has begun, and its pushedBack
		// has held the searches, new chats and queue a day.
		l.searches.Noted(network.SearchRefused)
		return nil, errRateLimited
	case sessionEnded(raw):
		// The request ended the session (endSession), which holds them
		// the same way.
		l.searches.Noted(network.SearchRefused)
		return nil, errNotConnected
	case neverReached(raw):
		// The one try never made its connection: nothing reached LinkedIn,
		// so the count is given back.
		asked = false
		return nil, errOffline
	case refusedStatus(raw):
		l.searches.Noted(network.SearchRefused)
		l.searches.Hold(wire.Refused)
		return nil, errRefused
	default:
		// It may have reached LinkedIn: counted, never asked again.
		l.searches.Noted(network.SearchUnclear)
		return nil, errUnclear
	}
}

// sessionEnded reports whether a request's error is LinkedIn ending the
// session (pause.check's reconnectNeeded).
func sessionEnded(raw error) bool {
	switch statusOf(raw) {
	case 401, 302:
		return true
	}
	return errors.Is(raw, linkedingo.ErrTokenInvalidated)
}

// heldErr is searchLimit until the searches may go again.
func (l *LinkedIn) heldErr() error {
	e := &wire.Error{Kind: wire.SearchLimit}
	if until := l.searches.Left().Until; !until.IsZero() {
		ms := until.UnixMilli()
		e.UntilMs = &ms
	}
	return e
}

// found is the members a search answered, in its order: each by member ID
// (the profile URN's ID, "ACoAA…"), first and last name, public ID as the
// username and headline as the detail; him, a row without an ID and a
// repeat left out, at most network.MaxSearchResults. Nothing else of the
// answer (a picture) is read.
func (l *LinkedIn) found(rows []linkedingo.SearchResult) []network.FoundPerson {
	out := []network.FoundPerson{}
	self := l.self()
	seen := map[string]bool{}
	for _, r := range rows {
		if len(out) == network.MaxSearchResults {
			break
		}
		id := profileID(r.ProfileURN)
		if id == "" || id == self || seen[id] {
			continue
		}
		seen[id] = true
		name := strings.TrimSpace(strings.TrimSpace(r.FirstName) + " " + strings.TrimSpace(r.LastName))
		out = append(out, network.FoundPerson{ID: id, Name: name,
			Username: strings.TrimSpace(r.PublicIdentifier), Detail: strings.TrimSpace(r.Headline)})
	}
	return out
}
