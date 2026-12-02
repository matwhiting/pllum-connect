package messenger

// People search's tests. Every name, ID, line and query here is invented.

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/rs/zerolog"
	"go.mau.fi/mautrix-meta/pkg/messagix"
	"go.mau.fi/mautrix-meta/pkg/messagix/dgw"
	"go.mau.fi/mautrix-meta/pkg/messagix/httpclient"
	"go.mau.fi/mautrix-meta/pkg/messagix/socket"
	"go.mau.fi/mautrix-meta/pkg/messagix/table"

	"github.com/matwhiting/pllum-connect/internal/diag"
	"github.com/matwhiting/pllum-connect/internal/network"
	"github.com/matwhiting/pllum-connect/internal/wire"
)

// searchQuery is an invented query.
const searchQuery = "invented query"

func withPeopleSearch(h *harness) { h.m.WithPeopleSearch() }

// searchHarness is a signed-in network, both sockets up, with opts.
func searchHarness(t *testing.T, opts ...func(*harness)) *harness {
	t.Helper()
	h := newHarnessOver(t, filepath.Join(t.TempDir(), "connect"), newFakeMeta(), opts...)
	h.signIn(t)
	return h
}

func (h *harness) search(query string) ([]network.FoundPerson, error) {
	return h.m.SearchPeople(context.Background(), query)
}

// searchFound is an invented person a search finds: a Messenger contact
// one-to-one.
func searchFound(n int) *table.LSInsertSearchResult {
	fbid := int64(2100000 + n)
	return &table.LSInsertSearchResult{
		Query:            searchQuery,
		ResultId:         strconv.FormatInt(fbid, 10),
		Type_:            table.SearchTypeContact,
		ThreadType:       table.ONE_TO_ONE,
		DisplayName:      fmt.Sprintf("Invented Found %d", n),
		ProfilePicUrl:    fmt.Sprintf("https://cdn.invalid/invented-%d.jpg", n),
		ContextLine:      fmt.Sprintf("Invented context %d", n),
		CanViewerMessage: true,
	}
}

// answerSearch makes the primary search answer rows (and the secondary an
// empty table, as Meta's secondary answer carries nothing used).
func answerSearch(f *fakeMeta, rows ...*table.LSInsertSearchResult) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.taskAnswer = func(task socket.Task) *table.LSTable {
		if t, ok := task.(*socket.SearchUserTask); ok && !t.Secondary {
			return &table.LSTable{LSInsertSearchResult: rows}
		}
		return nil
	}
}

// searchTasksSince are the search tasks ExecuteTasks was handed since the
// first n tasks.
func (f *fakeMeta) searchTasksSince(n int) []*socket.SearchUserTask {
	var out []*socket.SearchUserTask
	for _, task := range f.written()[n:] {
		if t, ok := task.(*socket.SearchUserTask); ok {
			out = append(out, t)
		}
	}
	return out
}

// heldADay checks the hold value key is kind, about a day from from.
func (h *harness) heldADay(t *testing.T, key string, kind wire.Kind, from time.Time) {
	t.Helper()
	v, _, _ := h.st.NetworkValue(Name, key)
	ms, k, _ := strings.Cut(v, "\n")
	until, _ := strconv.ParseInt(ms, 10, 64)
	if k != string(kind) || time.UnixMilli(until).Before(from.Add(24*time.Hour-time.Minute)) {
		t.Errorf("%s is %q, want a day ahead, %s", key, v, kind)
	}
}

func (h *harness) notHeld(t *testing.T, key string) {
	t.Helper()
	if v, _, _ := h.st.NetworkValue(Name, key); v != "" {
		t.Errorf("%s is %q, want no hold", key, v)
	}
}

// untouched checks that nothing was counted.
func (h *harness) untouched(t *testing.T) {
	t.Helper()
	if l := h.m.SearchesLeft(); l.Hour != network.SearchesPerHour || l.Day != network.SearchesPerDay {
		t.Errorf("left %+v, want nothing counted", l)
	}
}

func TestMessengerSearchNeedsTheFlag(t *testing.T) {
	h := searchHarness(t) // no WithPeopleSearch
	answerSearch(h.f, searchFound(1))
	n := len(h.f.requests())
	if _, err := h.search(searchQuery); wire.KindOf(err) != wire.Unsupported {
		t.Errorf("a search without the flag gave %v, want unsupported", err)
	}
	if l := h.m.SearchesLeft(); l != (network.SearchesLeft{}) {
		t.Errorf("searches left without the flag %+v, want none", l)
	}
	if got := h.f.namesSince(n); len(got) != 0 {
		t.Errorf("asked %v without the flag", got)
	}
	for _, key := range []string{"ps.hour", "ps.day", "ps.hold", "ps.seen"} {
		if v, _, _ := h.st.NetworkValue(Name, key); v != "" {
			t.Errorf("%s is %q without the flag, want nothing counted", key, v)
		}
	}
}

func TestMessengerSearchNeedsTheMainSocket(t *testing.T) {
	h := newHarnessOver(t, filepath.Join(t.TempDir(), "connect"), newFakeMeta(), withPeopleSearch)
	if _, err := h.search(searchQuery); wire.KindOf(err) != wire.NotConnected {
		t.Errorf("a search before sign-in gave %v, want notConnected", err)
	}
	h.signIn(t)
	h.f.last().dispatch(&messagix.TransientDisconnectEvent{Err: errors.New("invented drop")})
	n := len(h.f.requests())
	if _, err := h.search(searchQuery); wire.KindOf(err) != wire.Offline {
		t.Errorf("a search with the main socket down gave %v, want offline", err)
	}
	if got := h.f.namesSince(n); len(got) != 0 {
		t.Errorf("asked %v", got)
	}
	h.untouched(t)
}

// The task gate: a search task passes it only under a search's mark, only
// as the connector builds it, and only with the flag; nothing else passes
// under that mark. Outside a search, without the flag and inside a new
// chat, it is refused before the library.
func TestTheGateAdmitsSearchOnlyInASearch(t *testing.T) {
	primary, secondary := searchTasks(searchQuery)
	plain := context.Background()
	inSearchCtx, inChat := withSearch(plain), withNewChat(plain)
	w := metaWriter{} // no client: a task through the gate ends at ErrClientIsNil
	for _, task := range []*socket.SearchUserTask{primary, secondary} {
		for name, ctx := range map[string]context.Context{"outside a search": plain, "in a new chat": inChat} {
			if _, err := w.ExecuteTasks(ctx, task); !errors.Is(err, errNotAllowed) {
				t.Errorf("%s the writer gave %v for a search task, want refused", name, err)
			}
		}
		if _, err := w.ExecuteTasks(inSearchCtx, task); !errors.Is(err, messagix.ErrClientIsNil) {
			t.Errorf("in a search the writer gave %v, want the task through the gate", err)
		}
		if _, err := w.ExecuteTasks(inSearchCtx, task, task); !errors.Is(err, errNotAllowed) {
			t.Errorf("two search tasks at once were taken")
		}
	}
	// Any other shape of the task, and any other task, is refused under the
	// mark: a group's or a thread's creation above all.
	odd := func(change func(t *socket.SearchUserTask)) *socket.SearchUserTask {
		t, _ := searchTasks(searchQuery)
		change(t)
		return t
	}
	one := int64(1)
	others := []socket.Task{
		odd(func(t *socket.SearchUserTask) { t.Query = "" }),
		odd(func(t *socket.SearchUserTask) { t.SurfaceType = 15 }),
		odd(func(t *socket.SearchUserTask) { t.SupportedTypes = t.SupportedTypes[:4] }),
		odd(func(t *socket.SearchUserTask) { t.SelectedParticipants = []int64{frankFBID} }),
		odd(func(t *socket.SearchUserTask) { t.GroupID = &one }),
		odd(func(t *socket.SearchUserTask) { t.CommunityID = &one }),
		odd(func(t *socket.SearchUserTask) { t.QueryID = &one }),
		odd(func(t *socket.SearchUserTask) { t.SessionID = "invented-session" }),
		(*socket.SearchUserTask)(nil),
		&socket.CreateGroupTask{}, &socket.CreateThreadTask{ThreadFBID: frankFBID, SyncGroup: 1},
		&socket.CreateWhatsAppThreadTask{WAJID: frankFBID}, &socket.FetchThreadsTask{}, &socket.GetContactsTask{},
	}
	for _, task := range others {
		if _, err := w.ExecuteTasks(inSearchCtx, task); !errors.Is(err, errNotAllowed) {
			t.Errorf("in a search %T %+v was taken: %v", task, task, err)
		}
	}
	// The reads' client never takes one.
	if _, err := (realClient{}).ExecuteTasks(inSearchCtx, primary); !errors.Is(err, errNotAllowed) {
		t.Errorf("the reads' client took a search task: %v", err)
	}

	// The network's own door (execute) asks a search task nowhere, with the
	// flag or without, marked or not: only SearchPeople asks one.
	for _, on := range []bool{false, true} {
		opts := []func(*harness){withNewChats}
		if on {
			opts = append(opts, withPeopleSearch)
		}
		h := searchHarness(t, opts...)
		gen, fw := h.m.writer()
		n := len(h.f.requests())
		for _, ctx := range []context.Context{plain, inSearchCtx, inChat, withSearch(inChat)} {
			for _, task := range []socket.Task{primary, secondary} {
				if _, ran, _, err := h.m.execute(ctx, gen, fw, task); ran || !errors.Is(err, errNotAllowed) {
					t.Errorf("flag %v: execute ran a search task %v, %v; want refused", on, ran, err)
				}
			}
		}
		// Without the flag SearchPeople asks nothing either.
		if !on {
			if _, err := h.search(searchQuery); wire.KindOf(err) != wire.Unsupported {
				t.Errorf("a search without the flag gave %v", err)
			}
		}
		if got := h.f.namesSince(n); len(got) != 0 {
			t.Errorf("flag %v: asked %v", on, got)
		}
	}
}

// Review Focus 1: the primary task, then 10 ms on its secondary copy, in
// one turn of the pace, exactly as mautrix-meta's connector builds them.
func TestMessengerSearchAsksPrimaryThenSecondary(t *testing.T) {
	h := searchHarness(t, withPeopleSearch)
	answerSearch(h.f, searchFound(1))
	before := h.f.requests()
	tasks := len(h.f.written())
	got, err := h.search(searchQuery)
	if err != nil || len(got) != 1 {
		t.Fatalf("SearchPeople = %v, %v", got, err)
	}
	asked := h.f.searchTasksSince(tasks)
	if len(asked) != 2 || len(h.f.written()) != tasks+2 {
		t.Fatalf("asked %d search tasks (%d tasks), want exactly two", len(asked), len(h.f.written())-tasks)
	}
	want := []table.SearchType{
		table.SearchTypeContact, table.SearchTypeGroup, table.SearchTypePage, table.SearchTypeNonContact,
		table.SearchTypeIGContactFollowing, table.SearchTypeIGContactNonFollowing,
		table.SearchTypeIGNonContactFollowing, table.SearchTypeIGNonContactNonFollowing,
		table.SearchTypeCommunityMessagingThread,
	}
	for i, task := range asked {
		if task.Secondary != (i == 1) {
			t.Errorf("task %d has Secondary %v, want the primary first", i, task.Secondary)
		}
		if task.Query != searchQuery || !reflect.DeepEqual(task.SupportedTypes, want) || task.SurfaceType != 5 {
			t.Errorf("task %d is %+v, want the query, the nine types and surface 5", i, task)
		}
		if task.SessionID != nil || task.SelectedParticipants != nil || task.GroupID != nil || task.CommunityID != nil || task.QueryID != nil {
			t.Errorf("task %d sets a field the connector leaves null: %+v", i, task)
		}
	}
	if asked[0].GetLabel() != "30" || asked[1].GetLabel() != "31" {
		t.Errorf("labels %s, %s; want the primary's then the secondary's", asked[0].GetLabel(), asked[1].GetLabel())
	}
	// One turn of the pace: both at once, 2 s or more after the request
	// before them.
	all := h.f.requests()
	if len(all) != len(before)+2 {
		t.Fatalf("requests %v, want two more", all[len(before):])
	}
	pair := all[len(before):]
	if pair[0].name != "SearchUserTask" || pair[1].name != "SearchUserSecondaryTask" || !pair[0].at.Equal(pair[1].at) {
		t.Errorf("the search went as %v, want the primary then the secondary in one turn", pair)
	}
	if len(before) > 0 {
		if d := pair[0].at.Sub(before[len(before)-1].at); d < 2*time.Second {
			t.Errorf("the search went %v after the request before it", d)
		}
	}
	if l := h.m.SearchesLeft(); l.Hour != network.SearchesPerHour-1 || l.Day != network.SearchesPerDay-1 {
		t.Errorf("left %+v, want one counted (one search, two tasks)", l)
	}
	// A primary that fails before its secondary's 10 ms are up asks no
	// secondary.
	h.f.setErr("SearchUserTask", errors.New("invented"))
	tasks = len(h.f.written())
	_, _ = h.search(searchQuery)
	if got := h.f.searchTasksSince(tasks); len(got) != 1 || got[0].Secondary {
		t.Errorf("after a primary that failed at once, asked %d tasks, want the primary alone", len(got))
	}
}

func TestMessengerSearchKeepsMessengerPeopleOnly(t *testing.T) {
	h := searchHarness(t, withPeopleSearch)
	contact := searchFound(1)
	contact.IsVerified = true
	nonContact := searchFound(2)
	nonContact.Type_, nonContact.CanViewerMessage, nonContact.OtherUserId = table.SearchTypeNonContact, false, 2100002
	nonContact.ResultId = "invented-result-2"
	group := searchFound(3)
	group.Type_, group.ThreadType, group.ResultId = table.SearchTypeGroup, table.GROUP_THREAD, "8800000000000077"
	page := searchFound(4)
	page.Type_ = table.SearchTypePage
	igNonContact := searchFound(5)
	igNonContact.Type_ = table.SearchTypeIGNonContactNonFollowing
	blocked := searchFound(6)
	blocked.Type_, blocked.CanViewerMessage, blocked.OtherUserId, blocked.BlockedByViewerStatus = table.SearchTypeNonContact, false, 2100006, 1
	himself := searchFound(7)
	himself.ResultId = strconv.FormatInt(selfFBID, 10)
	again := searchFound(1) // the contact a second time
	answerSearch(h.f, contact, nonContact, group, page, igNonContact, blocked, himself, again)
	got, err := h.search(searchQuery)
	if err != nil {
		t.Fatalf("SearchPeople: %v", err)
	}
	want := []network.FoundPerson{
		{ID: "2100001", Name: "Invented Found 1", Detail: "Invented context 1", Verified: true},
		{ID: "2100002", Name: "Invented Found 2", Detail: "Invented context 2"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("found %+v, want %+v", got, want)
	}

	// At most 20, in Meta's order.
	var rows []*table.LSInsertSearchResult
	for i := 1; i <= 25; i++ {
		rows = append(rows, searchFound(i))
	}
	answerSearch(h.f, rows...)
	got, err = h.search(searchQuery)
	if err != nil || len(got) != network.MaxSearchResults {
		t.Fatalf("25 rows gave %d people, %v; want %d", len(got), err, network.MaxSearchResults)
	}
	for i, p := range got {
		if p.ID != strconv.FormatInt(int64(2100001+i), 10) {
			t.Errorf("person %d is %s, want row %d", i, p.ID, i)
		}
	}
	// An answer with no one is an empty list, counted.
	answerSearch(h.f)
	if got, err := h.search(searchQuery); err != nil || got == nil || len(got) != 0 {
		t.Errorf("no one found gave %#v, %v", got, err)
	}
	if l := h.m.SearchesLeft(); l.Hour != network.SearchesPerHour-3 {
		t.Errorf("left %+v, want three counted", l)
	}
}

func TestAnIssuedErrorIsRefusedAndHeld(t *testing.T) {
	peer := &holdRecorder{}
	h := searchHarness(t, withNewChats, withQueue(false), withPeopleSearch, func(h *harness) { h.m.HoldWith(peer) })
	h.f.mu.Lock()
	h.f.taskAnswer = func(task socket.Task) *table.LSTable {
		if t, ok := task.(*socket.SearchUserTask); ok && !t.Secondary {
			return &table.LSTable{LSIssueNewError: []*table.LSIssueNewError{{ErrorTitle: "invented"}},
				LSInsertSearchResult: []*table.LSInsertSearchResult{searchFound(1)}}
		}
		return nil
	}
	h.f.mu.Unlock()
	refused := h.f.clock.Now()
	if got, err := h.search(searchQuery); wire.KindOf(err) != wire.Refused || got != nil {
		t.Errorf("an issued error gave %v, %v; want refused and no one", got, err)
	}
	h.heldADay(t, "ps.hold", wire.Refused, refused)
	h.notHeld(t, "nc.hold")
	h.notHeld(t, "hq.hold")
	if got := peer.got(); len(got) != 0 {
		t.Errorf("Instagram was held with %v, want nothing", got)
	}
	if left := h.left(); left != network.MessengerNewChatsPerDay {
		t.Errorf("%d new chats left, want them untouched", left)
	}
	n := len(h.f.requests())
	_, err := h.search(searchQuery)
	if wire.KindOf(err) != wire.SearchLimit || wire.UntilOf(err) == nil {
		t.Errorf("a search after a refusal gave %v, want searchLimit with untilMs", err)
	}
	if got := h.f.namesSince(n); len(got) != 0 {
		t.Errorf("asked %v after a refusal", got)
	}
	if !strings.Contains(h.diagText(t), "people search: 1 asked, 1 refused, 0 unclear") {
		t.Errorf("the day line is not refused:\n%s", h.diagText(t))
	}

	// An error issued to the secondary is its answer, dropped: the search
	// stands.
	h2 := searchHarness(t, withPeopleSearch)
	h2.f.mu.Lock()
	h2.f.taskAnswer = func(task socket.Task) *table.LSTable {
		t := task.(*socket.SearchUserTask)
		if t.Secondary {
			return &table.LSTable{LSIssueNewError: []*table.LSIssueNewError{{ErrorTitle: "invented"}}}
		}
		return &table.LSTable{LSInsertSearchResult: []*table.LSInsertSearchResult{searchFound(1)}}
	}
	h2.f.mu.Unlock()
	if got, err := h2.search(searchQuery); err != nil || len(got) != 1 {
		t.Errorf("an error issued to the secondary gave %v, %v; want the primary's people", got, err)
	}
	h2.notHeld(t, "ps.hold")
}

// Review Focus 2: a pushback on either task holds Messenger's searches, new
// chats and queue, and Instagram's (the peer), for a day.
func TestAPushbackOnTheSecondaryHoldsToo(t *testing.T) {
	for _, tc := range []struct {
		name, task string
		err        error
		kind       wire.Kind
		asked      int
	}{
		{"the secondary's rate limit", "SearchUserSecondaryTask", httpclient.ErrRateLimited, wire.RateLimited, 2},
		{"the secondary's checkpoint", "SearchUserSecondaryTask", httpclient.ErrCheckpointRequired, wire.Checkpoint, 2},
		{"the primary's rate limit", "SearchUserTask", httpclient.ErrRateLimited, wire.RateLimited, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			peer := &holdRecorder{}
			h := searchHarness(t, withNewChats, withQueue(false), withPeopleSearch, func(h *harness) { h.m.HoldWith(peer) })
			answerSearch(h.f, searchFound(1))
			h.f.setErr(tc.task, tc.err)
			pushed := h.f.clock.Now()
			tasks := len(h.f.written())
			got, err := h.search(searchQuery)
			if wire.KindOf(err) != tc.kind || got != nil {
				t.Errorf("the search gave %v, %v; want %s and no one", got, err, tc.kind)
			}
			if asked := h.f.searchTasksSince(tasks); len(asked) != tc.asked {
				t.Errorf("asked %d search tasks, want %d", len(asked), tc.asked)
			}
			for _, key := range []string{"ps.hold", "nc.hold", "hq.hold"} {
				h.heldADay(t, key, tc.kind, pushed)
			}
			if got := peer.got(); len(got) == 0 || got[len(got)-1] != tc.kind {
				t.Errorf("Instagram's queue, new chats and searches were held with %v, want %s", got, tc.kind)
			}
			if l := h.m.SearchesLeft(); l.Hour != 0 || l.Day != 0 {
				t.Errorf("left %+v after a pushback, want none", l)
			}
			if !strings.Contains(h.diagText(t), "people search: 1 asked, 1 refused, 0 unclear") {
				t.Errorf("the day line is not refused:\n%s", h.diagText(t))
			}
		})
	}
}

func TestMessengerSearchDuringABlockAsksNothing(t *testing.T) {
	// The pace blocked: rateLimited, nothing asked, the count given back.
	h := searchHarness(t, withPeopleSearch)
	answerSearch(h.f, searchFound(1))
	h.m.pace.Fail(wire.RateLimited)
	n := len(h.f.requests())
	if _, err := h.search(searchQuery); wire.KindOf(err) != wire.RateLimited {
		t.Errorf("a search during a block gave %v, want rateLimited", err)
	}
	if got := h.f.namesSince(n); len(got) != 0 {
		t.Errorf("asked %v during the block", got)
	}
	h.untouched(t)
	h.notHeld(t, "ps.hold")

	// Held: Instagram pushed back (HoldQueue), or a hold new chats wrote
	// while search was off (Ruling 7). searchLimit until it ends.
	for name, hold := range map[string]func(h *harness){
		"Instagram's pushback": func(h *harness) { h.m.HoldQueue(wire.RateLimited) },
		"new chats' hold": func(h *harness) {
			until := h.f.clock.Now().Add(24 * time.Hour).UnixMilli()
			if err := h.st.PutNetworkValue(Name, "nc.hold", strconv.FormatInt(until, 10)+"\nrefused"); err != nil {
				t.Fatal(err)
			}
		},
	} {
		h := searchHarness(t, withPeopleSearch)
		answerSearch(h.f, searchFound(1))
		hold(h)
		n := len(h.f.requests())
		_, err := h.search(searchQuery)
		if wire.KindOf(err) != wire.SearchLimit {
			t.Fatalf("%s: a search while held gave %v, want searchLimit", name, err)
		}
		if until := wire.UntilOf(err); until == nil || time.UnixMilli(*until).Before(h.f.clock.Now().Add(24*time.Hour-time.Minute)) {
			t.Errorf("%s: held until %v, want a day ahead", name, until)
		}
		if got := h.f.namesSince(n); len(got) != 0 {
			t.Errorf("%s: asked %v while held", name, got)
		}
	}

	// A hold that begins while the search waits its turn in the pace asks
	// nothing: the holds are read again once its turn has come.
	h3 := searchHarness(t, withPeopleSearch)
	answerSearch(h3.f, searchFound(1))
	sleep := h3.m.pace.Sleep
	h3.m.pace.Sleep = func(ctx context.Context, d time.Duration) error {
		h3.m.HoldQueue(wire.Checkpoint) // Instagram pushed back meanwhile
		return sleep(ctx, d)
	}
	n = len(h3.f.requests())
	if _, err := h3.search(searchQuery); wire.KindOf(err) != wire.SearchLimit {
		t.Errorf("a search held while it waited gave %v, want searchLimit", err)
	}
	if got := h3.f.namesSince(n); len(got) != 0 {
		t.Errorf("asked %v after a hold began", got)
	}
	h3.m.pace.Sleep = sleep
	if l := h3.m.SearchesLeft(); l.Hour != 0 {
		t.Errorf("left %+v during the hold", l)
	}
	if v, _, _ := h3.st.NetworkValue(Name, "ps.hour"); v != "" {
		t.Errorf("the hour's count is %q, want the search given back", v)
	}
}

func TestALostMessengerAnswerIsUnclear(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"no answer in time", context.DeadlineExceeded},
		{"no data in time", dgw.ErrReceiveTimeout},
		{"the stream closed first", dgw.ErrClosedBeforeTimeout},
		{"an answer it could not read", fmt.Errorf("failed to parse response: %w", errors.New("invented"))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := searchHarness(t, withNewChats, withPeopleSearch)
			h.f.setErr("SearchUserTask", tc.err)
			if _, err := h.search(searchQuery); wire.KindOf(err) != wire.Unclear {
				t.Errorf("the search gave %v, want unclear", err)
			}
			if l := h.m.SearchesLeft(); l.Hour != network.SearchesPerHour-1 || l.Day != network.SearchesPerDay-1 || !l.Until.IsZero() {
				t.Errorf("left %+v, want it counted and not held", l)
			}
			h.notHeld(t, "ps.hold")
			h.notHeld(t, "nc.hold")
			// Nothing asks it again: not a reconnect, not time, not a nudge.
			h.f.setErr("SearchUserTask", nil)
			h.f.last().dispatch(&messagix.ReconnectedEvent{})
			h.f.clock.Advance(time.Hour)
			h.m.Nudge()
			h.settle()
			if got := h.f.count("SearchUserTask"); got != 1 {
				t.Errorf("SearchUserTask asked %d times, want once", got)
			}
			if !strings.Contains(h.diagText(t), "people search: 1 asked, 0 refused, 1 unclear") {
				t.Errorf("the day line is not unclear:\n%s", h.diagText(t))
			}
		})
	}

	// The secondary lost: its answer is dropped anyway, so the search
	// stands.
	h := searchHarness(t, withPeopleSearch)
	answerSearch(h.f, searchFound(1))
	h.f.setErr("SearchUserSecondaryTask", context.DeadlineExceeded)
	if got, err := h.search(searchQuery); err != nil || len(got) != 1 {
		t.Errorf("a lost secondary gave %v, %v; want the primary's people", got, err)
	}

	// The socket not open: nothing reached Meta, so it is offline and given
	// back.
	h2 := searchHarness(t, withPeopleSearch)
	h2.f.setErr("SearchUserTask", dgw.ErrSocketNotOpen)
	if _, err := h2.search(searchQuery); wire.KindOf(err) != wire.Offline {
		t.Errorf("a search on a socket not open gave %v, want offline", err)
	}
	h2.untouched(t)
	h2.notHeld(t, "ps.hold")
}

// Review Focus 3: nothing a search finds, nor its query, is kept, written
// or sent anywhere but the answer; the answer's table goes nowhere else.
func TestMessengerSearchStoresNothing(t *testing.T) {
	h := searchHarness(t, withNewChats, withPeopleSearch)
	rows := []*table.LSInsertSearchResult{searchFound(1), searchFound(2)}
	stranger := int64(2100009)
	h.f.mu.Lock()
	h.f.taskAnswer = func(task socket.Task) *table.LSTable {
		if _, ok := task.(*socket.SearchUserTask); !ok {
			return nil
		}
		// Rows the answer might carry beside the results: none is stored.
		return &table.LSTable{
			LSInsertSearchResult:      rows,
			LSDeleteThenInsertContact: []*table.LSDeleteThenInsertContact{{Id: stranger, Name: "Invented Stranger"}},
			LSDeleteThenInsertThread:  []*table.LSDeleteThenInsertThread{thread(stranger, table.ONE_TO_ONE, h.f.clock.Now(), "inbox")},
		}
	}
	h.f.mu.Unlock()
	counts, err := h.st.Counts(Name)
	if err != nil {
		t.Fatal(err)
	}
	events := len(h.log.All())
	got, err := h.search(searchQuery)
	if err != nil || len(got) != 2 {
		t.Fatalf("SearchPeople = %v, %v", got, err)
	}
	h.settle()
	if after, _ := h.st.Counts(Name); fmt.Sprint(after) != fmt.Sprint(counts) {
		t.Errorf("the store's counts went from %+v to %+v", counts, after)
	}
	for _, id := range []string{rows[0].ResultId, rows[1].ResultId, keyID(stranger)} {
		if _, ok := h.st.KnownParticipant(Name, id); ok {
			t.Errorf("a found person (%s) is a known participant", id)
		}
		for _, chat := range []string{id, id + oneToOneSuffix} {
			if _, ok := h.st.ChatFor(Name, chat); ok {
				t.Errorf("a chat %s is held for a found person", chat)
			}
		}
		if _, ok, _ := h.m.ChatWith(context.Background(), network.Recipient{UserID: id}); ok {
			t.Errorf("a found person has a chat")
		}
	}
	if sending, _ := h.st.OutgoingSending(Name); len(sending) != 0 {
		t.Errorf("the outbox holds %d sends", len(sending))
	}
	for _, ev := range h.log.All()[events:] {
		if s := fmt.Sprint(ev); strings.Contains(s, "nvented Found") || strings.Contains(s, "Invented Stranger") || strings.Contains(s, searchQuery) {
			t.Errorf("an event carries the search: %v", ev)
		}
	}
	b, err := os.ReadFile(filepath.Join(h.dir, Name, diag.FileName))
	if err != nil {
		t.Fatal(err)
	}
	text := string(b)
	for _, r := range rows {
		for _, s := range []string{r.ResultId, r.DisplayName, r.ContextLine, r.ProfilePicUrl} {
			if strings.Contains(text, s) {
				t.Errorf("the diagnostics file holds %q", s)
			}
		}
	}
	if strings.Contains(text, searchQuery) || strings.Contains(text, "Invented Stranger") {
		t.Errorf("the diagnostics file holds the search")
	}
	lines := strings.Split(strings.TrimSpace(text), "\n")
	if _, last, _ := strings.Cut(lines[len(lines)-1], " "); last != "people search: 1 asked, 0 refused, 0 unclear" {
		t.Errorf("the day line is %q", last)
	}
}

// A search whose primary panics (a library bug) leaves no search running
// and asks no secondary.
func TestAPanickingMessengerSearchLeavesNoSearchRunning(t *testing.T) {
	h := searchHarness(t, withPeopleSearch)
	h.f.mu.Lock()
	h.f.taskAnswer = func(task socket.Task) *table.LSTable { panic("invented") }
	h.f.mu.Unlock()
	tasks := len(h.f.written())
	func() {
		defer func() { _ = recover() }()
		_, _ = h.search(searchQuery)
	}()
	time.Sleep(3 * secondaryAfter)
	if got := h.f.searchTasksSince(tasks); len(got) != 1 {
		t.Errorf("after a panic %d search tasks were asked, want the primary alone", len(got))
	}
	answerSearch(h.f, searchFound(1))
	if got, err := h.search(searchQuery); err != nil || len(got) != 1 {
		t.Errorf("the next search gave %v, %v; want it asked", got, err)
	}
}

// Only SearchPeople builds a search task: the package's code names the type
// only in search.go.
func TestOnlySearchPeopleBuildsASearchTask(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range files {
		if strings.HasSuffix(f, "_test.go") || f == "search.go" {
			continue
		}
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		for _, line := range strings.Split(string(b), "\n") {
			if code, _, _ := strings.Cut(line, "//"); strings.Contains(code, "SearchUserTask") {
				t.Errorf("%s names SearchUserTask: %s", f, strings.TrimSpace(line))
			}
		}
	}
}

// Review Focus 1, at the lowest layer the helper can reach: ExecuteTasks
// is the library's one call to its socket's DoOneOffStream (messagix
// v0.2611.0 threads.go and socket.go: no loop, no retry), and the socket
// writes a one-off stream's request once. Against a local socket that drops
// the connection on it, closes it with an error, or never answers, one
// request arrives, and the socket dials nothing again.
func TestASearchTaskIsWrittenOnce(t *testing.T) {
	marker := []byte("invented-search-marker")
	payload := append([]byte(`{"label":"30","payload":"`), append(marker, `"}`...)...)
	for _, answer := range []string{"dropped", "closed", "silent"} {
		t.Run(answer, func(t *testing.T) { writtenOnce(t, answer, payload, marker) })
	}
}

// writtenOnce sends payload as a one-off stream, the way ExecuteTasks
// does, over a local socket that answers it as answer says ("dropped": the
// connection dropped on it; "closed": closed with an error; "silent": no
// answer), and checks the request failed unclear, arrived once (the
// frames holding marker), and that the socket dialled nothing again.
func writtenOnce(t *testing.T, answer string, payload, marker []byte) {
	t.Helper()
	var asked, dials atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		dials.Add(1)
		c, err := websocket.Accept(w, r, &websocket.AcceptOptions{InsecureSkipVerify: true})
		if err != nil {
			return
		}
		defer c.CloseNow()
		for {
			typ, data, err := c.Read(context.Background())
			if err != nil {
				return
			}
			if typ != websocket.MessageBinary || !bytes.Contains(data, marker) {
				continue
			}
			asked.Add(1)
			switch answer {
			case "dropped":
				return
			case "closed":
				_ = c.Close(dgw.CloseStatusDGWServerError, "")
				return
			}
		}
	}))
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	up := make(chan struct{})
	s := dgw.NewSocket(dgw.SocketOptions{
		GetCookies: func() string { return "" },
		OnConnect:  func(context.Context, func(error)) error { close(up); return nil },
		WSURL:      "ws" + strings.TrimPrefix(srv.URL, "http"),
		Log:        zerolog.Nop(),
		Facebook:   true,
		UserID:     "2000001",
	})
	done := make(chan error, 1)
	go func() { done <- s.Connect(ctx) }()
	select {
	case <-up:
	case err := <-done:
		t.Fatalf("the socket did not connect: %v", err)
	}
	defer s.Disconnect()

	sctx, scancel := context.WithTimeout(ctx, 1500*time.Millisecond)
	defer scancel()
	if _, err := s.DoOneOffStream(sctx, payload, false); err == nil {
		t.Errorf("the request was answered")
	} else if !unsure(err) {
		t.Errorf("the request's error %v is not unclear", err)
	}
	time.Sleep(500 * time.Millisecond)
	if n := asked.Load(); n != 1 {
		t.Errorf("the request was written %d times, want once", n)
	}
	if n := dials.Load(); n != 1 {
		t.Errorf("the socket dialled %d times, want once", n)
	}
}

// With no history queue and no new chats, a Meta pushback met while search
// was off (a send's rate limit, say) still holds the network's searches a
// day: search turned on within the day asks nothing.
func TestAMessengerPushbackWithNothingElseOnHoldsSearch(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "connect")
	h := newHarnessOver(t, dir, newFakeMeta()) // no queue, no new chats, no search
	pushed := h.f.clock.Now()
	h.m.queuePushedBack(wire.RateLimited)
	h.heldADay(t, "ps.hold", wire.RateLimited, pushed)
	h.close()

	h2 := newHarnessOver(t, dir, newFakeMeta(), withPeopleSearch)
	h2.signIn(t)
	answerSearch(h2.f, searchFound(1))
	n := len(h2.f.requests())
	_, err := h2.search(searchQuery)
	if wire.KindOf(err) != wire.SearchLimit {
		t.Fatalf("a search within the day of a pushback gave %v, want searchLimit", err)
	}
	if until := wire.UntilOf(err); until == nil || time.UnixMilli(*until).Before(pushed.Add(24*time.Hour-time.Minute)) {
		t.Errorf("held until %v, want the pushback's day", until)
	}
	if got := h2.f.namesSince(n); len(got) != 0 {
		t.Errorf("asked %v within the day of a pushback", got)
	}
}
