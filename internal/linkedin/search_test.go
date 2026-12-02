package linkedin

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"go.mau.fi/mautrix-linkedin/pkg/linkedingo"

	"github.com/matwhiting/pllum-connect/internal/diag"
	"github.com/matwhiting/pllum-connect/internal/network"
	"github.com/matwhiting/pllum-connect/internal/wire"
)

// People search's tests. Every ID, name, headline, public ID and search
// word here is invented.
//
// What the patched library asks (third_party/mautrix-linkedin,
// PLLUM-CHANGES.md change 6): Search is one GET of the messaging typeahead,
// tried once (WithoutRetry), never following a redirect, logging nothing;
// its own tests prove that at the HTTP layer (search_pllum_test.go). These
// prove the network asks it once, only when it may, and keeps nothing.

const searchWords = "zyx invented"

// searchRig is a live network with people search; chats gives it new
// chats too, queue the history queue.
func searchRig(t *testing.T, chats, queue bool) *rig {
	t.Helper()
	r := newRig(t)
	r.peopleSearch, r.newChats, r.queue = true, chats, queue
	r.restart()
	r.live()
	return r
}

// foundRow is the nth invented person the typeahead answers.
func foundRow(n int) linkedingo.SearchResult {
	return linkedingo.SearchResult{
		ProfileURN:       linkedingo.NewURN(fmt.Sprintf("urn:li:fsd_profile:ACoAAInventedFound%03d", n)),
		FirstName:        "Invented",
		LastName:         fmt.Sprintf("Found %d", n),
		PublicIdentifier: fmt.Sprintf("invented-found-%d", n),
		Headline:         fmt.Sprintf("Invented headline %d", n),
		ProfilePicture:   &linkedingo.VectorImage{RootURL: fmt.Sprintf("https://media.invalid/found-%d/", n)},
	}
}

func searchAnswer(rows ...linkedingo.SearchResult) func(string) ([]linkedingo.SearchResult, error) {
	return func(string) ([]linkedingo.SearchResult, error) { return rows, nil }
}

func (r *rig) search(q string) ([]network.FoundPerson, error) {
	return r.l.SearchPeople(context.Background(), q)
}

// asked is how many searches the kept hour holds.
func (r *rig) askedThisHour() int {
	v := r.value("ps.hour")
	if v == "" {
		return 0
	}
	return len(strings.Split(v, ","))
}

func TestLinkedInSearchNeedsTheFlag(t *testing.T) {
	r := newRig(t)
	r.newChats = true
	r.restart()
	r.live()
	n := len(r.f.callsNow())
	if _, err := r.search(searchWords); wire.KindOf(err) != wire.Unsupported {
		t.Errorf("a search without the flag gave %v, want unsupported", err)
	}
	if left := r.l.SearchesLeft(); left.Hour != 0 || left.Day != 0 {
		t.Errorf("without the flag %+v searches are left, want none", left)
	}
	r.idle()
	if got := r.f.namesSince(n); len(got) != 0 {
		t.Errorf("asked %v without the flag", got)
	}
	if r.askedThisHour() != 0 || r.value("ps.day") != "" {
		t.Errorf("a search without the flag was counted")
	}
}

func TestLinkedInSearchNeedsASignIn(t *testing.T) {
	r := newRig(t)
	r.peopleSearch = true
	r.restart()
	if _, err := r.search(searchWords); wire.KindOf(err) != wire.NotConnected {
		t.Errorf("a search before a sign-in gave %v, want notConnected", err)
	}
	if r.f.count("Search") != 0 || r.askedThisHour() != 0 {
		t.Errorf("a search before a sign-in was asked or counted")
	}
}

// Rule 14: never a request to LinkedIn while it is paused, and nothing
// counted.
func TestLinkedInSearchDuringAPauseAsksNothing(t *testing.T) {
	r := searchRig(t, false, false)
	r.l.pause.start()
	n := len(r.f.callsNow())
	if _, err := r.search(searchWords); wire.KindOf(err) != wire.RateLimited {
		t.Errorf("a search during a pause gave %v, want rateLimited", err)
	}
	r.idle()
	for _, name := range r.f.namesSince(n) {
		if name != "RealtimeDisconnect" {
			t.Errorf("%s was asked during the pause", name)
		}
	}
	if r.askedThisHour() != 0 || r.value("ps.day") != "" {
		t.Errorf("a search during the pause was counted: %q %q", r.value("ps.hour"), r.value("ps.day"))
	}
	// A pause an earlier run kept holds a restarted network's searches too.
	r.keep("pause", r.l.pause.String())
	r.restart()
	if _, err := r.search(searchWords); wire.KindOf(err) != wire.RateLimited {
		t.Errorf("a search during a kept pause gave %v, want rateLimited", err)
	}
	if r.f.count("Search") != 0 {
		t.Errorf("Search was asked during a pause")
	}
}

// Review Focus 2: a 403, 429 or 999 on a search pauses LinkedIn as any
// pushback does, and holds its searches, new chats and history queue a
// day: after the pause ends, and after a restart, no search goes.
func TestA403OnASearchPausesAndHolds(t *testing.T) {
	for _, code := range []int{403, 429, 999} {
		r := searchRig(t, true, true)
		r.f.setErr("Search", statusErr(code))
		pushed := r.clock.Now()
		if _, err := r.search(searchWords); wire.KindOf(err) != wire.RateLimited {
			t.Errorf("a %d on a search gave %v, want rateLimited", code, err)
		}
		if _, blocked := r.l.pause.blocked(); !blocked {
			t.Fatalf("a %d on a search did not pause LinkedIn", code)
		}
		r.waitState(network.Offline, wire.RateLimited)
		for _, key := range []string{"ps.hold", "nc.hold", "hq.hold"} {
			kind, until := r.heldFor(key)
			if kind != wire.RateLimited || until.Before(pushed.Add(24*time.Hour-time.Minute)) {
				t.Errorf("a %d: %s is %q, want a day ahead, rateLimited", code, key, r.value(key))
			}
		}
		if left := r.l.SearchesLeft(); left.Hour != 0 || left.Day != 0 || left.Until.Before(pushed.Add(24*time.Hour-time.Minute)) {
			t.Errorf("a %d: %+v left, want none for a day", code, left)
		}
		if r.left() != 0 {
			t.Errorf("a %d: %d new chats left, want 0", code, r.left())
		}
		if r.askedThisHour() != 1 {
			t.Errorf("a %d: the pushed-back search was not counted", code)
		}
		// The pause ends; a restart with search alone, an hour on.
		r.clock.Advance(time.Hour)
		r.f.setErr("Search", nil)
		r.newChats, r.queue = false, false
		r.restart()
		r.live()
		_, err := r.search(searchWords)
		var we *wire.Error
		if !errors.As(err, &we) || we.Kind != wire.SearchLimit || we.UntilMs == nil ||
			time.UnixMilli(*we.UntilMs).Before(pushed.Add(24*time.Hour-time.Minute)) {
			t.Errorf("a %d: a search an hour on gave %v, want searchLimit until a day after", code, err)
		}
		if got := r.f.count("Search"); got != 1 {
			t.Errorf("a %d: Search was asked %d times, want once", code, got)
		}
	}
}

// A pushback LinkedIn gave while search was off (no history queue or new
// chats either) still holds searches a day once search is turned on.
func TestALinkedInPushbackBeforeSearchWasOnHoldsSearch(t *testing.T) {
	r := newRig(t)
	c := r.live()
	pushed := r.clock.Now()
	r.f.setErr("GetConversationsBySyncToken", statusErr(429))
	c.dispatch(convDeleteless())
	r.waitState(network.Offline, wire.RateLimited)
	r.f.setErr("GetConversationsBySyncToken", nil)
	r.clock.Advance(time.Hour)
	r.peopleSearch = true
	r.restart()
	r.live()
	_, err := r.search(searchWords)
	var we *wire.Error
	if !errors.As(err, &we) || we.Kind != wire.SearchLimit || we.UntilMs == nil ||
		time.UnixMilli(*we.UntilMs).Before(pushed.Add(24*time.Hour-time.Minute)) {
		t.Errorf("a search after a pushback gave %v, want searchLimit until a day after it", err)
	}
	if r.f.count("Search") != 0 {
		t.Errorf("Search was asked during the hold")
	}
}

// Any of LinkedIn's day-long holds (new chats', the queue's, searches')
// holds its searches (network.Searches reads all three), whichever wrote
// it.
func TestAnyLinkedInHoldHoldsSearch(t *testing.T) {
	for _, key := range []string{"nc.hold", "hq.hold", "ps.hold"} {
		r := searchRig(t, false, false)
		until := r.clock.Now().Add(5 * time.Hour)
		r.keep(key, fmt.Sprintf("%d\n%s", until.UnixMilli(), wire.Refused))
		_, err := r.search(searchWords)
		var we *wire.Error
		if !errors.As(err, &we) || we.Kind != wire.SearchLimit || we.UntilMs == nil || *we.UntilMs != until.UnixMilli() {
			t.Errorf("%s: a search gave %v, want searchLimit until its end", key, err)
		}
		if r.f.count("Search") != 0 {
			t.Errorf("%s: Search was asked during the hold", key)
		}
	}
}

// LinkedIn's 400, 404 and 422 are a refusal: searches only are held a
// day, nothing else, and LinkedIn is not paused.
func TestA400OnASearchIsRefusedAndHolds(t *testing.T) {
	for _, code := range []int{400, 404, 422} {
		r := searchRig(t, true, false)
		r.f.setErr("Search", statusErr(code))
		if _, err := r.search(searchWords); wire.KindOf(err) != wire.Refused {
			t.Errorf("a %d gave %v, want refused", code, err)
		}
		if _, blocked := r.l.pause.blocked(); blocked {
			t.Errorf("a %d paused LinkedIn", code)
		}
		if kind, until := r.heldFor("ps.hold"); kind != wire.Refused || until.Before(r.clock.Now().Add(24*time.Hour-time.Minute)) {
			t.Errorf("after a %d ps.hold is %q, want refused a day", code, r.value("ps.hold"))
		}
		if v := r.value("nc.hold"); v != "" {
			t.Errorf("a %d held new chats: %q", code, v)
		}
		if _, err := r.search(searchWords); wire.KindOf(err) != wire.SearchLimit {
			t.Errorf("after a %d the next search gave %v, want searchLimit", code, err)
		}
		if got := r.f.count("Search"); got != 1 {
			t.Errorf("after a %d Search was asked %d times, want once", code, got)
		}
	}
}

// Anything else once it was asked is unclear: counted, nothing held, never
// asked again by the network (Pllum's Try again is a new search). A
// connection never made is offline, and given back. A session LinkedIn
// ended is notConnected, and holds searches as any pushback does.
func TestALostLinkedInAnswerIsUnclear(t *testing.T) {
	cut := fmt.Errorf("failed to send request: %w", &url.Error{Op: "Get", URL: "https://www.linkedin.invalid/",
		Err: &net.OpError{Op: "read", Net: "tcp", Err: syscall.ECONNRESET}})
	for _, tc := range []struct {
		why     string
		err     error
		kind    wire.Kind
		counted bool
		hold    wire.Kind
	}{
		{"a 502", statusErr(502), wire.Unclear, true, ""},
		{"a 503", statusErr(503), wire.Unclear, true, ""},
		{"a 504", statusErr(504), wire.Unclear, true, ""},
		{"a 500", statusErr(500), wire.Unclear, true, ""},
		{"a 409", statusErr(409), wire.Unclear, true, ""},
		{"a cut once connected", cut, wire.Unclear, true, ""},
		{"a timeout", context.DeadlineExceeded, wire.Unclear, true, ""},
		{"an unreadable answer", errors.New("failed to parse search response: invented"), wire.Unclear, true, ""},
		{"a connection never made", dialFailed(), wire.Offline, false, ""},
		{"a 401", statusErr(401), wire.NotConnected, true, reconnectNeeded},
	} {
		r := searchRig(t, false, false)
		r.f.setErr("Search", tc.err)
		if _, err := r.search(searchWords); wire.KindOf(err) != tc.kind {
			t.Errorf("%s gave %v, want %s", tc.why, err, tc.kind)
		}
		if got := r.askedThisHour(); (got == 1) != tc.counted {
			t.Errorf("%s: %d searches counted, want counted %v", tc.why, got, tc.counted)
		}
		if kind, _ := r.heldFor("ps.hold"); kind != tc.hold {
			t.Errorf("%s: ps.hold is %q, want %q", tc.why, r.value("ps.hold"), tc.hold)
		}
		if _, blocked := r.l.pause.blocked(); blocked {
			t.Errorf("%s paused LinkedIn", tc.why)
		}
		// Nothing asks it again: not a nudge, not an hour.
		r.l.Nudge()
		r.clock.Advance(time.Hour)
		r.idle()
		if got := r.f.count("Search"); got != 1 {
			t.Errorf("%s: Search was asked %d times, want once", tc.why, got)
		}
	}
	// After an unclear one the next search goes: nothing held.
	r := searchRig(t, false, false)
	r.f.setErr("Search", statusErr(502))
	_, _ = r.search(searchWords)
	r.f.setErr("Search", nil)
	if _, err := r.search(searchWords); err != nil {
		t.Errorf("the search after an unclear one gave %v", err)
	}
}

// Rows become people: by member ID, the name as first and last, the public
// ID as the username and the headline as the detail; him, a row without
// an ID and a repeat left out; at most 20, in LinkedIn's order.
func TestLinkedInSearchMapsMembers(t *testing.T) {
	r := searchRig(t, false, false)
	self := linkedingo.SearchResult{ProfileURN: linkedingo.NewURN("urn:li:fsd_profile:" + selfID), FirstName: "Invented", LastName: "Self"}
	noID := linkedingo.SearchResult{FirstName: "Invented", LastName: "Nobody"}
	firstOnly := linkedingo.SearchResult{ProfileURN: linkedingo.NewURN("urn:li:fsd_profile:ACoAAInventedFirstOnly"), FirstName: " Invented "}
	rows := []linkedingo.SearchResult{foundRow(1), self, noID, foundRow(1), firstOnly}
	for i := 2; i <= 30; i++ {
		rows = append(rows, foundRow(i))
	}
	r.f.search = searchAnswer(rows...)
	got, err := r.search(searchWords)
	if err != nil {
		t.Fatalf("SearchPeople: %v", err)
	}
	if len(got) != network.MaxSearchResults {
		t.Fatalf("%d people, want %d", len(got), network.MaxSearchResults)
	}
	want0 := network.FoundPerson{ID: "ACoAAInventedFound001", Name: "Invented Found 1", Username: "invented-found-1", Detail: "Invented headline 1"}
	if got[0] != want0 {
		t.Errorf("the first person is %+v, want %+v", got[0], want0)
	}
	if want1 := (network.FoundPerson{ID: "ACoAAInventedFirstOnly", Name: "Invented"}); got[1] != want1 {
		t.Errorf("the second person is %+v, want %+v", got[1], want1)
	}
	for i, p := range got[2:] {
		if want := fmt.Sprintf("ACoAAInventedFound%03d", i+2); p.ID != want {
			t.Errorf("person %d is %s, want %s (LinkedIn's order)", i+2, p.ID, want)
		}
		if p.ID == selfID || p.ID == "" {
			t.Errorf("person %d is %+v", i+2, p)
		}
	}
	if s := r.f.searches; len(s) != 1 || s[0] != searchWords {
		t.Errorf("Search was asked with %q, want once with the query", s)
	}
	if r.askedThisHour() != 1 {
		t.Errorf("the search was not counted")
	}
	// No one found is an empty list.
	r.f.search = searchAnswer()
	if got, err := r.search(searchWords); err != nil || got == nil || len(got) != 0 {
		t.Errorf("no one found gave %v, %v; want an empty list", got, err)
	}
	if left := r.l.SearchesLeft(); left.Hour != network.SearchesPerHour-2 || left.Day != network.SearchesPerDay-2 {
		t.Errorf("%+v left after two searches", left)
	}
}

func TestLinkedInSearchStoresNothing(t *testing.T) {
	r := searchRig(t, true, false)
	rows := []linkedingo.SearchResult{foundRow(1), foundRow(2)}
	r.f.search = searchAnswer(rows...)
	counts, err := r.st.Counts(Name)
	if err != nil {
		t.Fatal(err)
	}
	events := len(r.ev.All())
	got, err := r.search(searchWords)
	if err != nil || len(got) != 2 {
		t.Fatalf("SearchPeople = %v, %v", got, err)
	}
	r.idle()
	if after, _ := r.st.Counts(Name); fmt.Sprint(after) != fmt.Sprint(counts) {
		t.Errorf("the store's counts went from %+v to %+v", counts, after)
	}
	for _, p := range got {
		if _, ok := r.st.KnownParticipant(Name, p.ID); ok {
			t.Errorf("a found person is a known participant")
		}
		if _, ok, _ := r.l.ChatWith(context.Background(), network.Recipient{UserID: p.ID}); ok {
			t.Errorf("a found person has a chat")
		}
	}
	if sending, _ := r.st.OutgoingSending(Name); len(sending) != 0 {
		t.Errorf("the outbox holds %d sends", len(sending))
	}
	secret := []string{searchWords, "zyx", "ACoAAInventedFound", "Found 1", "Found 2", "invented-found", "Invented headline", "media.invalid"}
	for _, ev := range r.ev.All()[events:] {
		s := fmt.Sprint(ev)
		for _, x := range secret {
			if strings.Contains(s, x) {
				t.Errorf("an event carries %q: %v", x, ev)
			}
		}
	}
	for key, v := range map[string]string{"ps.hour": r.value("ps.hour"), "ps.day": r.value("ps.day"), "ps.seen": r.value("ps.seen")} {
		for _, x := range secret {
			if strings.Contains(v, x) {
				t.Errorf("%s holds %q", key, x)
			}
		}
	}
	b, err := os.ReadFile(filepath.Join(r.dir, Name, diag.FileName))
	if err != nil {
		t.Fatal(err)
	}
	text := string(b)
	for _, x := range secret {
		if strings.Contains(text, x) {
			t.Errorf("the diagnostics file holds %q", x)
		}
	}
	lines := strings.Split(strings.TrimSpace(text), "\n")
	if _, last, _ := strings.Cut(lines[len(lines)-1], " "); last != "people search: 1 asked, 0 refused, 0 unclear" {
		t.Errorf("the day line is %q", last)
	}
}

// A search that panics (a library bug) leaves no search running.
func TestAPanickingLinkedInSearchLeavesNoSearchRunning(t *testing.T) {
	r := searchRig(t, false, false)
	r.f.search = func(string) ([]linkedingo.SearchResult, error) { panic("invented") }
	func() {
		defer func() { _ = recover() }()
		_, _ = r.search(searchWords)
	}()
	r.f.search = searchAnswer(foundRow(1))
	if got, err := r.search(searchWords); err != nil || len(got) != 1 {
		t.Errorf("the next search gave %v, %v; want it asked", got, err)
	}
}

// Only SearchPeople asks Search: the package's code names it in the
// client's interface and in that one call.
func TestOnlySearchPeopleAsksSearch(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	calls := map[string]int{}
	for _, f := range files {
		if strings.HasSuffix(f, "_test.go") {
			continue
		}
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		calls[f] += strings.Count(string(b), ".Search(")
	}
	for f, n := range calls {
		if (f == "search.go" && n != 1) || (f != "search.go" && n != 0) {
			t.Errorf("%s calls Search %d times", f, n)
		}
	}
}
