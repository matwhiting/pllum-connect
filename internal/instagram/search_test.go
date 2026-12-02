package instagram

// People search's tests. Every name, username, ID and query here is
// invented.

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/mautrix-meta/pkg/instameow"
	"go.mau.fi/mautrix-meta/pkg/instameow/slidetypes"
	"go.mau.fi/mautrix-meta/pkg/messagix/cookies"
	"go.mau.fi/mautrix-meta/pkg/messagix/graphql"
	"go.mau.fi/mautrix-meta/pkg/messagix/httpclient"
	"go.mau.fi/mautrix-meta/pkg/messagix/types"

	"github.com/matwhiting/pllum-connect/internal/diag"
	"github.com/matwhiting/pllum-connect/internal/network"
	"github.com/matwhiting/pllum-connect/internal/store"
	"github.com/matwhiting/pllum-connect/internal/wire"
)

// searchQuery is an invented query.
const searchQuery = "invented query"

func withPeopleSearch(h *harness) { h.g.WithPeopleSearch() }

// searchHarness is a signed-in network (catching up) with opts.
func searchHarness(t *testing.T, opts ...func(*harness)) *harness {
	t.Helper()
	h := openHarness(t, filepath.Join(t.TempDir(), "connect"), nil, opts...)
	h.login(validSession())
	_ = h.m.dispatch(&slidetypes.Connected{})
	return h
}

// foundRow is the n-th invented person a search finds.
func foundRow(n int) *slidetypes.SearchResult {
	return &slidetypes.SearchResult{
		InteropMessagingUserFBID: int64(1900000 + n),
		PK:                       fmt.Sprintf("1784900000000%04d", n),
		Username:                 fmt.Sprintf("invented.found%d", n),
		FullName:                 fmt.Sprintf("Invented Found %d", n),
		ProfilePicURL:            fmt.Sprintf("https://cdn.invalid/invented-%d.jpg", n),
	}
}

func searchAnswer(rows ...*slidetypes.SearchResult) func(string) (*slidetypes.SearchResponse, error) {
	return func(string) (*slidetypes.SearchResponse, error) {
		r := &slidetypes.SearchResponse{}
		r.Data.Results = rows
		return r, nil
	}
}

func (h *harness) search(query string) ([]network.FoundPerson, error) {
	return h.g.SearchPeople(context.Background(), query)
}

// heldADay checks the hold value key is kind, about a day from from.
func (h *harness) heldADay(key string, kind wire.Kind, from time.Time) {
	h.t.Helper()
	v, _, _ := h.st.NetworkValue(Name, key)
	ms, k, _ := strings.Cut(v, "\n")
	until, _ := strconv.ParseInt(ms, 10, 64)
	if k != string(kind) || time.UnixMilli(until).Before(from.Add(24*time.Hour-time.Minute)) {
		h.t.Errorf("%s is %q, want a day ahead, %s", key, v, kind)
	}
}

func (h *harness) notHeld(key string) {
	h.t.Helper()
	if v, _, _ := h.st.NetworkValue(Name, key); v != "" {
		h.t.Errorf("%s is %q, want no hold", key, v)
	}
}

func (h *harness) searchesLeft() network.SearchesLeft { return h.g.SearchesLeft() }

func TestInstagramSearchNeedsTheFlag(t *testing.T) {
	h := searchHarness(t) // no WithPeopleSearch
	h.m.search = searchAnswer(foundRow(1))
	n := h.m.mark()
	if _, err := h.search(searchQuery); wire.KindOf(err) != wire.Unsupported {
		t.Errorf("a search without the flag gave %v, want unsupported", err)
	}
	if got := h.m.namesSince(n); len(got) != 0 {
		t.Errorf("asked %v without the flag", got)
	}
	for _, key := range []string{"ps.hour", "ps.day", "ps.hold", "ps.seen"} {
		if v, _, _ := h.st.NetworkValue(Name, key); v != "" {
			t.Errorf("%s is %q without the flag, want nothing counted", key, v)
		}
	}
}

func TestInstagramSearchNeedsAConnection(t *testing.T) {
	h := openHarness(t, filepath.Join(t.TempDir(), "connect"), nil, withPeopleSearch)
	if _, err := h.search(searchQuery); wire.KindOf(err) != wire.NotConnected {
		t.Errorf("a search before sign-in gave %v, want notConnected", err)
	}
	h.login(validSession())
	_ = h.m.dispatch(&slidetypes.Connected{})
	_ = h.m.dispatch(&slidetypes.Disconnected{Error: errors.New("invented drop")})
	n := h.m.mark()
	if _, err := h.search(searchQuery); wire.KindOf(err) != wire.Offline {
		t.Errorf("a search while offline gave %v, want offline", err)
	}
	if got := h.m.namesSince(n); len(got) != 0 {
		t.Errorf("asked %v", got)
	}
	if l := h.searchesLeft(); l.Hour != network.SearchesPerHour || l.Day != network.SearchesPerDay {
		t.Errorf("left %+v, want nothing counted", l)
	}
}

func TestInstagramSearchAsksOnceThroughThePace(t *testing.T) {
	h := searchHarness(t, withPeopleSearch)
	mine := foundRow(0)
	mine.PK, mine.InteropMessagingUserFBID = selfIG, selfFBID
	nopk := foundRow(99)
	nopk.PK = ""
	rows := []*slidetypes.SearchResult{mine, nopk}
	for i := 1; i <= 25; i++ {
		rows = append(rows, foundRow(i))
	}
	rows[2].IsVerified = true
	h.m.search = searchAnswer(rows...)
	before := h.m.requests()
	got, err := h.search(searchQuery)
	if err != nil {
		t.Fatalf("SearchPeople: %v", err)
	}
	if args := h.m.argsOf("SearchUsers"); len(args) != 1 || args[0] != searchQuery {
		t.Fatalf("SearchUsers asked %q, want once with the query", args)
	}
	// Through the pace: 2 s or more after the request before it.
	all := h.m.requests()
	if len(all) != len(before)+1 || all[len(all)-1].name != "SearchUsers" {
		t.Fatalf("requests %v, want one more, the search", all)
	}
	gaps(t, all)
	if len(got) != network.MaxSearchResults {
		t.Fatalf("%d people, want %d", len(got), network.MaxSearchResults)
	}
	want := network.FoundPerson{ID: rows[2].PK, Name: rows[2].FullName, Username: rows[2].Username, Verified: true}
	if got[0] != want {
		t.Errorf("the first is %+v, want %+v", got[0], want)
	}
	for i, p := range got {
		if p.ID != rows[i+2].PK || p.ID == "" || p.ID == selfIG || p.Detail != "" {
			t.Errorf("person %d is %+v, want row %d in order", i, p, i+2)
		}
	}
	if l := h.searchesLeft(); l.Hour != network.SearchesPerHour-1 || l.Day != network.SearchesPerDay-1 {
		t.Errorf("left %+v, want one counted", l)
	}
	// An answer with no one is an empty list, counted.
	h.m.search = nil
	if got, err := h.search(searchQuery); err != nil || len(got) != 0 {
		t.Errorf("no one found gave %v, %v", got, err)
	}
	if l := h.searchesLeft(); l.Hour != network.SearchesPerHour-2 {
		t.Errorf("left %+v, want two counted", l)
	}
}

// Review Focus 1: the library never asks the search again by itself. The
// lowest layer: a real instameow client, made as the network makes it,
// against a server answering a 502, a 429 and a dropped connection.
func TestTheSearchDocIsNeverRetried(t *testing.T) {
	doc, ok := graphql.GraphQLDocs["IGDOmniPickerSearchResultsListQuery"]
	if !ok {
		t.Fatalf("no GraphQL doc IGDOmniPickerSearchResultsListQuery")
	}
	if !doc.NoRetry || doc.DocID == "" || doc.FriendlyName != "IGDOmniPickerSearchResultsListQuery" {
		t.Errorf("the search doc is %+v, want NoRetry and its other fields kept", doc)
	}
	for _, answer := range []string{"502", "429", "dropped"} {
		t.Run(answer, func(t *testing.T) {
			var asked atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				asked.Add(1)
				switch answer {
				case "502":
					w.WriteHeader(http.StatusBadGateway)
				case "429":
					w.WriteHeader(http.StatusTooManyRequests)
				default:
					conn, _, err := w.(http.Hijacker).Hijack()
					if err == nil {
						_ = conn.Close()
					}
				}
			}))
			defer srv.Close()
			to, _ := url.Parse(srv.URL)

			st, err := store.Open(filepath.Join(t.TempDir(), "connect"), testKey)
			if err != nil {
				t.Fatal(err)
			}
			defer st.Close()
			g := New(st, t.TempDir(), testKey, func(map[string]any) {})
			ck := &cookies.Cookies{Platform: types.Instagram}
			values := map[cookies.MetaCookieName]string{}
			for name, v := range validSession() {
				values[cookies.MetaCookieName(name)] = v
			}
			ck.UpdateValues(values)
			cli, ok := g.newClient(instameow.ClientParams{Cookies: ck, Log: zerolog.Nop(), DisableTyping: true}).(*instameow.Client)
			if !ok {
				t.Fatalf("the network makes no *instameow.Client")
			}
			cli.GetHTTP().SetTransportOverride(roundTripFunc(func(r *http.Request) (*http.Response, error) {
				r = r.Clone(r.Context())
				r.URL.Scheme, r.URL.Host = to.Scheme, to.Host
				return http.DefaultTransport.RoundTrip(r)
			}))
			ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
			defer cancel()
			began := time.Now()
			if _, err := cli.SearchUsers(ctx, searchQuery); err == nil {
				t.Errorf("the search succeeded")
			}
			if n := asked.Load(); n != 1 {
				t.Errorf("the search was POSTed %d times, want once", n)
			}
			if took := time.Since(began); took > 2*time.Second {
				t.Errorf("the search took %s, want no retry wait", took)
			}
		})
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestASearchDuringABlockAsksNothing(t *testing.T) {
	h := searchHarness(t, withPeopleSearch)
	h.m.search = searchAnswer(foundRow(1))
	h.g.pace.Fail(wire.RateLimited)
	n := h.m.mark()
	if _, err := h.search(searchQuery); wire.KindOf(err) != wire.RateLimited {
		t.Errorf("a search during a block gave %v, want rateLimited", err)
	}
	if got := h.m.namesSince(n); len(got) != 0 {
		t.Errorf("asked %v during the block", got)
	}
	if l := h.searchesLeft(); l.Hour != network.SearchesPerHour || l.Day != network.SearchesPerDay {
		t.Errorf("left %+v, want the count given back", l)
	}
	h.notHeld("ps.hold")

	// Held (Messenger pushed back: HoldQueue): searchLimit until the hold
	// ends, nothing asked or counted.
	h2 := searchHarness(t, withPeopleSearch)
	h2.g.HoldQueue(wire.RateLimited)
	n = h2.m.mark()
	_, err := h2.search(searchQuery)
	if wire.KindOf(err) != wire.SearchLimit {
		t.Fatalf("a search while held gave %v, want searchLimit", err)
	}
	if until := wire.UntilOf(err); until == nil || time.UnixMilli(*until).Before(h2.clock.Now().Add(24*time.Hour-time.Minute)) {
		t.Errorf("held until %v, want a day ahead", until)
	}
	if got := h2.m.namesSince(n); len(got) != 0 {
		t.Errorf("asked %v while held", got)
	}
}

// Review Focus 2: a pushback on a search holds Instagram's searches, new
// chats and queue, and Messenger's, for a day.
func TestAPushbackOnASearchHoldsBothMetaNetworks(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		kind wire.Kind
	}{
		{"a rate limit", httpclient.ErrRateLimited, wire.RateLimited},
		{"a checkpoint", httpclient.ErrCheckpointRequired, wire.Checkpoint},
	} {
		t.Run(tc.name, func(t *testing.T) {
			peer := &holdRecorder{}
			h := searchHarness(t, withNewChats, withQueue, withPeopleSearch, func(h *harness) { h.g.HoldWith(peer) })
			h.m.setErr("SearchUsers", tc.err)
			pushed := h.clock.Now()
			if _, err := h.search(searchQuery); wire.KindOf(err) != tc.kind {
				t.Errorf("the search gave %v, want %s", err, tc.kind)
			}
			if got := h.m.count("SearchUsers"); got != 1 {
				t.Errorf("SearchUsers asked %d times, want once", got)
			}
			for _, key := range []string{"ps.hold", "nc.hold", "hq.hold"} {
				h.heldADay(key, tc.kind, pushed)
			}
			if got := peer.got(); len(got) == 0 || got[len(got)-1] != tc.kind {
				t.Errorf("Messenger's queue, new chats and searches were held with %v, want %s", got, tc.kind)
			}
			if l := h.searchesLeft(); l.Hour != 0 || l.Day != 0 {
				t.Errorf("left %+v after a pushback, want none", l)
			}
			h.m.setErr("SearchUsers", nil)
			n := h.m.mark()
			if _, err := h.search(searchQuery); err == nil {
				t.Errorf("a search after the pushback was asked")
			}
			if got := h.m.namesSince(n); len(got) != 0 {
				t.Errorf("asked %v after the pushback", got)
			}
		})
	}
}

func TestARefusedSearchHoldsOnlySearches(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"an error answer", &types.ErrorResponse{ErrorCode: 1545999, ErrorSummary: "invented"}},
		{"a GraphQL error", errors.Join(&types.GraphQLError{Message: "invented", Code: 1545999})},
		{"a 400", fmt.Errorf("%w %d", httpclient.ErrUnexpectedError, 400)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			peer := &holdRecorder{}
			h := searchHarness(t, withNewChats, withQueue, withPeopleSearch, func(h *harness) { h.g.HoldWith(peer) })
			h.m.setErr("SearchUsers", tc.err)
			refused := h.clock.Now()
			if _, err := h.search(searchQuery); wire.KindOf(err) != wire.Refused {
				t.Errorf("the search gave %v, want refused", err)
			}
			h.heldADay("ps.hold", wire.Refused, refused)
			h.notHeld("nc.hold")
			h.notHeld("hq.hold")
			if got := peer.got(); len(got) != 0 {
				t.Errorf("Messenger was held with %v, want nothing", got)
			}
			if left := h.left(); left != network.InstagramNewChatsPerDay {
				t.Errorf("%d new chats left, want them untouched", left)
			}
			h.m.setErr("SearchUsers", nil)
			n := h.m.mark()
			_, err := h.search(searchQuery)
			if wire.KindOf(err) != wire.SearchLimit || wire.UntilOf(err) == nil {
				t.Errorf("a search after a refusal gave %v, want searchLimit with untilMs", err)
			}
			if got := h.m.namesSince(n); len(got) != 0 {
				t.Errorf("asked %v after a refusal", got)
			}
		})
	}
}

func TestALostAnswerIsUnclearAndCounted(t *testing.T) {
	requestFailed := func(op string, err error) error {
		return fmt.Errorf("%w: %w", httpclient.ErrRequestFailed,
			&url.Error{Op: "Post", URL: "https://meta.invalid/api/graphql/", Err: &net.OpError{Op: op, Net: "tcp", Err: err}})
	}
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"a 502", fmt.Errorf("%w %d", httpclient.ErrUnexpectedError, 502)},
		{"no answer in time", context.DeadlineExceeded},
		{"an answer it could not read", fmt.Errorf("%w: %w", httpclient.ErrResponseReadFailed, errors.New("invented"))},
		{"a connection cut after it was made", requestFailed("read", syscall.ECONNRESET)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := searchHarness(t, withNewChats, withPeopleSearch)
			h.m.setErr("SearchUsers", tc.err)
			if _, err := h.search(searchQuery); wire.KindOf(err) != wire.Unclear {
				t.Errorf("the search gave %v, want unclear", err)
			}
			if l := h.searchesLeft(); l.Hour != network.SearchesPerHour-1 || l.Day != network.SearchesPerDay-1 || !l.Until.IsZero() {
				t.Errorf("left %+v, want it counted and not held", l)
			}
			h.notHeld("ps.hold")
			h.notHeld("nc.hold")
			// Nothing asks it again: not a reconnect, not time, not a nudge.
			h.m.setErr("SearchUsers", nil)
			_ = h.m.dispatch(&slidetypes.Connected{})
			h.clock.Advance(time.Hour)
			h.g.Nudge()
			h.settle()
			if got := h.m.count("SearchUsers"); got != 1 {
				t.Errorf("SearchUsers asked %d times, want once", got)
			}
		})
	}

	// A connection never made (the library's one try failed to dial):
	// nothing reached Meta, so it is offline and given back.
	h := searchHarness(t, withPeopleSearch)
	h.m.setErr("SearchUsers", requestFailed("dial", syscall.ECONNREFUSED))
	if _, err := h.search(searchQuery); wire.KindOf(err) != wire.Offline {
		t.Errorf("a search whose connection was never made gave %v, want offline", err)
	}
	if l := h.searchesLeft(); l.Hour != network.SearchesPerHour || l.Day != network.SearchesPerDay {
		t.Errorf("left %+v, want it given back", l)
	}
	h.notHeld("ps.hold")
}

// Review Focus 3: nothing a search finds, nor its query, is kept, written
// or sent anywhere but the answer.
func TestASearchStoresNothing(t *testing.T) {
	h := searchHarness(t, withNewChats, withPeopleSearch)
	h.settle()
	rows := []*slidetypes.SearchResult{foundRow(1), foundRow(2)}
	h.m.search = searchAnswer(rows...)
	counts, err := h.st.Counts(Name)
	if err != nil {
		t.Fatal(err)
	}
	events := len(h.log.All())
	got, err := h.search(searchQuery)
	if err != nil || len(got) != 2 {
		t.Fatalf("SearchPeople = %v, %v", got, err)
	}
	if after, _ := h.st.Counts(Name); fmt.Sprint(after) != fmt.Sprint(counts) {
		t.Errorf("the store's counts went from %+v to %+v", counts, after)
	}
	for _, r := range rows {
		if name, ok, _ := h.st.NetworkValueNamed(Name, "user.", r.PK); ok {
			t.Errorf("the FBID map holds %s for a found person", name)
		}
		if v, ok, _ := h.st.NetworkValue(Name, "user."+strconv.FormatInt(r.InteropMessagingUserFBID, 10)); ok {
			t.Errorf("the FBID map holds %q for a found person", v)
		}
		if _, ok := h.st.KnownParticipant(Name, r.PK); ok {
			t.Errorf("a found person is a known participant")
		}
		if _, ok, _ := h.g.ChatWith(context.Background(), network.Recipient{UserID: r.PK}); ok {
			t.Errorf("a found person has a chat")
		}
	}
	if sending, _ := h.st.OutgoingSending(Name); len(sending) != 0 {
		t.Errorf("the outbox holds %d sends", len(sending))
	}
	for _, ev := range h.log.All()[events:] {
		if s := fmt.Sprint(ev); strings.Contains(s, "nvented Found") || strings.Contains(s, "invented.found") || strings.Contains(s, searchQuery) {
			t.Errorf("an event carries the search: %v", ev)
		}
	}
	b, err := os.ReadFile(filepath.Join(h.dir, Name, diag.FileName))
	if err != nil {
		t.Fatal(err)
	}
	text := string(b)
	for _, r := range rows {
		for _, s := range []string{r.PK, r.FullName, r.Username, strconv.FormatInt(r.InteropMessagingUserFBID, 10), r.ProfilePicURL} {
			if strings.Contains(text, s) {
				t.Errorf("the diagnostics file holds %q", s)
			}
		}
	}
	if strings.Contains(text, searchQuery) {
		t.Errorf("the diagnostics file holds the query")
	}
	lines := strings.Split(strings.TrimSpace(text), "\n")
	if _, last, _ := strings.Cut(lines[len(lines)-1], " "); last != "people search: 1 asked, 0 refused, 0 unclear" {
		t.Errorf("the day line is %q", last)
	}
}

// A search that panics (a library bug) leaves no search running.
func TestAPanickingSearchLeavesNoSearchRunning(t *testing.T) {
	h := searchHarness(t, withPeopleSearch)
	h.m.search = func(string) (*slidetypes.SearchResponse, error) { panic("invented") }
	func() {
		defer func() { _ = recover() }()
		_, _ = h.search(searchQuery)
	}()
	h.m.search = searchAnswer(foundRow(1))
	if got, err := h.search(searchQuery); err != nil || len(got) != 1 {
		t.Errorf("the next search gave %v, %v; want it asked", got, err)
	}
}

// Only SearchPeople asks SearchUsers: the package's code names it in the
// client's interface and in that one call, and the writer can't ask it.
func TestOnlySearchPeopleAsksSearchUsers(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	calls := 0
	for _, f := range files {
		if strings.HasSuffix(f, "_test.go") {
			continue
		}
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		for _, line := range strings.Split(string(b), "\n") {
			code, _, _ := strings.Cut(line, "//")
			if !strings.Contains(code, "SearchUsers(") {
				continue
			}
			switch {
			case f == "instagram.go" && strings.HasPrefix(strings.TrimSpace(code), "SearchUsers(ctx context.Context"):
			case f == "search.go" && strings.Contains(code, "cli.SearchUsers(ctx, query)"):
				calls++
			default:
				t.Errorf("%s names SearchUsers: %s", f, strings.TrimSpace(line))
			}
		}
	}
	if calls != 1 {
		t.Errorf("SearchPeople asks SearchUsers in %d places, want one", calls)
	}
	if _, ok := reflect.TypeFor[igWriter]().MethodByName("SearchUsers"); ok {
		t.Errorf("igWriter can search")
	}
}

// A Meta pushback met while search was off holds the network's searches
// too (its queue's and new chats' holds besides); search turned on within
// the day asks nothing.
func TestAPushbackBeforeSearchWasOnHoldsSearch(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "connect")
	h := openHarness(t, dir, nil, withNewChats, withQueue)
	pushed := h.clock.Now()
	h.g.HoldQueue(wire.RateLimited) // Messenger's pushback, or this network's
	m := h.m
	h.close()

	h2 := openHarness(t, dir, m, withPeopleSearch)
	h2.login(validSession())
	_ = h2.m.dispatch(&slidetypes.Connected{})
	h2.clock.Advance(time.Hour)
	n := h2.m.mark()
	_, err := h2.search(searchQuery)
	if wire.KindOf(err) != wire.SearchLimit {
		t.Fatalf("a search during the network's hold gave %v, want searchLimit", err)
	}
	if until := wire.UntilOf(err); until == nil || time.UnixMilli(*until).Before(pushed.Add(24*time.Hour-time.Minute)) {
		t.Errorf("held until %v, want the network's hold's end", until)
	}
	if got := h2.m.namesSince(n); len(got) != 0 {
		t.Errorf("asked %v during the network's hold", got)
	}
	if l := h2.searchesLeft(); l.Hour != 0 || l.Day != 0 {
		t.Errorf("left %+v during the network's hold, want none", l)
	}
}

// Ruling 7: a suspension or an ended session that comes as a redirect (the
// library wraps it as a failed request) is answered as its kind, counted
// refused, never unclear.
func TestARedirectPushbackIsItsKind(t *testing.T) {
	redirected := func(typ error) error {
		return fmt.Errorf("%w: %w", httpclient.ErrRequestFailed,
			&url.Error{Op: "Post", URL: "https://meta.invalid/api/graphql/", Err: httpclient.RedirectedError{Type: typ, URL: "https://meta.invalid/accounts/suspended/"}})
	}
	for _, typ := range []error{httpclient.ErrAccountSuspended, httpclient.ErrTokenInvalidated} {
		t.Run(typ.Error(), func(t *testing.T) {
			h := searchHarness(t, withPeopleSearch)
			h.m.setErr("SearchUsers", redirected(typ))
			pushed := h.clock.Now()
			_, err := h.search(searchQuery)
			if k := wire.KindOf(err); k == wire.Unclear || k != wire.NotConnected {
				t.Errorf("the search gave %v, want notConnected (the session's kind)", err)
			}
			v, _, _ := h.st.NetworkValue(Name, "ps.hold")
			ms, _, _ := strings.Cut(v, "\n")
			until, _ := strconv.ParseInt(ms, 10, 64)
			if time.UnixMilli(until).Before(pushed.Add(24*time.Hour - time.Minute)) {
				t.Errorf("ps.hold is %q, want a day ahead", v)
			}
			b, _ := os.ReadFile(filepath.Join(h.dir, Name, diag.FileName))
			if !strings.Contains(string(b), "people search: 1 asked, 1 refused, 0 unclear") {
				t.Errorf("the day line is not refused: %q", b)
			}
		})
	}
}

// With no history queue and no new chats, a Meta pushback met while search
// was off (a send's rate limit, say) still holds the network's searches a
// day: search turned on within the day asks nothing.
func TestAPushbackWithNothingElseOnHoldsSearch(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "connect")
	h := openHarness(t, dir, nil) // no queue, no new chats, no search
	pushed := h.clock.Now()
	h.g.queuePushedBack(wire.RateLimited)
	h.heldADay("ps.hold", wire.RateLimited, pushed)
	m := h.m
	h.close()

	h2 := openHarness(t, dir, m, withPeopleSearch)
	h2.login(validSession())
	_ = h2.m.dispatch(&slidetypes.Connected{})
	h2.m.search = searchAnswer(foundRow(1))
	h2.clock.Advance(time.Hour)
	n := h2.m.mark()
	_, err := h2.search(searchQuery)
	if wire.KindOf(err) != wire.SearchLimit {
		t.Fatalf("a search within the day of a pushback gave %v, want searchLimit", err)
	}
	if until := wire.UntilOf(err); until == nil || time.UnixMilli(*until).Before(pushed.Add(24*time.Hour-time.Minute)) {
		t.Errorf("held until %v, want the pushback's day", until)
	}
	if got := h2.m.namesSince(n); len(got) != 0 {
		t.Errorf("asked %v within the day of a pushback", got)
	}
}
