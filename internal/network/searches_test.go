package network

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/matwhiting/pllum-connect/internal/diag"
	"github.com/matwhiting/pllum-connect/internal/store"
	"github.com/matwhiting/pllum-connect/internal/testkit"
	"github.com/matwhiting/pllum-connect/internal/wire"
)

// Every query in these tests is invented.

// searchesOn is a Searches over a real store's values for instagram, on
// clock: a new one on the same store is a restarted helper.
func searchesOn(st *store.Store, clock Clock) *Searches {
	return &Searches{Values: NewValues(st, "instagram"), Clock: clock}
}

// take is one Take that must pass, released as asked.
func take(t *testing.T, s *Searches, asked bool) {
	t.Helper()
	release, err := s.Take()
	if err != nil {
		t.Fatalf("Take = %v, want one to pass", err)
	}
	release(asked)
}

// wantLimit checks err is searchLimit, with untilMs at until (none for a
// zero until).
func wantLimit(t *testing.T, what string, err error, until time.Time) {
	t.Helper()
	if wire.KindOf(err) != wire.SearchLimit {
		t.Fatalf("%s: Take = %v, want searchLimit", what, err)
	}
	got := wire.UntilOf(err)
	switch {
	case until.IsZero() && got != nil:
		t.Errorf("%s: untilMs = %d, want none", what, *got)
	case !until.IsZero() && (got == nil || *got != until.UnixMilli()):
		t.Errorf("%s: untilMs = %v, want %d", what, got, until.UnixMilli())
	}
}

func wantLeft(t *testing.T, what string, s *Searches, hour, day int, until time.Time) {
	t.Helper()
	l := s.Left()
	if l.Hour != hour || l.Day != day || !l.Until.Equal(until) {
		t.Errorf("%s: Left = %d, %d until %v; want %d, %d until %v", what, l.Hour, l.Day, l.Until, hour, day, until)
	}
}

func TestSearchesAllowTenAnHour(t *testing.T) {
	st := openNewChatsStore(t)
	clock := testkit.NewClock(time.Date(2026, 6, 10, 9, 0, 0, 0, time.Local))
	s := searchesOn(st, clock)
	wantLeft(t, "at the start", s, SearchesPerHour, SearchesPerDay, time.Time{})
	first := clock.Now()
	for range 10 {
		take(t, s, true)
		clock.Advance(time.Minute)
	}
	_, err := s.Take()
	wantLimit(t, "the eleventh in an hour", err, first.Add(time.Hour))
	wantLeft(t, "after ten", s, 0, 20, first.Add(time.Hour))
	clock.Advance(first.Add(time.Hour).Sub(clock.Now())) // 60 minutes after the first
	wantLeft(t, "an hour after the first", s, 1, 20, time.Time{})
	take(t, s, true)
	_, err = s.Take()
	wantLimit(t, "the next before the second's hour", err, first.Add(time.Hour+time.Minute))
}

func TestSearchesAllowThirtyADay(t *testing.T) {
	st := openNewChatsStore(t)
	clock := testkit.NewClock(time.Date(2026, 6, 10, 9, 0, 0, 0, time.Local))
	s := searchesOn(st, clock)
	for i := range 30 {
		take(t, s, true)
		if i%10 == 9 {
			clock.Advance(time.Hour)
		}
	}
	midnight := time.Date(2026, 6, 11, 0, 0, 0, 0, time.Local)
	_, err := s.Take()
	wantLimit(t, "the thirty-first in a day", err, midnight)
	wantLeft(t, "after thirty", s, SearchesPerHour, 0, midnight)
	clock.Advance(midnight.Add(time.Second).Sub(clock.Now()))
	wantLeft(t, "the next local day", s, SearchesPerHour, SearchesPerDay, time.Time{})
	take(t, s, true)
}

// Review Focus 2: a restart resets neither count nor the hold.
func TestSearchesSurviveARestart(t *testing.T) {
	st := openNewChatsStore(t)
	clock := testkit.NewClock(time.Date(2026, 6, 10, 9, 0, 0, 0, time.Local))
	s := searchesOn(st, clock)
	first := clock.Now()
	for range 10 {
		take(t, s, true)
	}
	again := searchesOn(st, clock)
	wantLeft(t, "after a restart", again, 0, 20, first.Add(time.Hour))
	_, err := again.Take()
	wantLimit(t, "after a restart", err, first.Add(time.Hour))

	clock.Advance(time.Hour)
	again = searchesOn(st, clock)
	wantLeft(t, "an hour on, after a restart", again, 10, 20, time.Time{})

	s.Hold(wire.Refused)
	again = searchesOn(st, clock)
	if !again.Held() {
		t.Fatalf("a hold did not survive a restart")
	}
	_, err = again.Take()
	wantLimit(t, "held, after a restart", err, clock.Now().Add(SearchHoldFor))
}

// Review Focus 1: one search at a time.
func TestOneSearchAtATime(t *testing.T) {
	st := openNewChatsStore(t)
	clock := testkit.NewClock(time.Date(2026, 6, 10, 9, 0, 0, 0, time.Local))
	s := searchesOn(st, clock)
	release, err := s.Take()
	if err != nil {
		t.Fatal(err)
	}
	_, err = s.Take()
	wantLimit(t, "a second while one runs", err, time.Time{})
	wantLeft(t, "a refused second counted nothing", s, 9, 29, time.Time{})
	release(true)
	take(t, s, true)
	wantLeft(t, "after the second", s, 8, 28, time.Time{})
	// A release given back ends busy too.
	release, err = s.Take()
	if err != nil {
		t.Fatal(err)
	}
	release(false)
	take(t, s, true)
}

func TestANeverAskedSearchIsGivenBack(t *testing.T) {
	st := openNewChatsStore(t)
	clock := testkit.NewClock(time.Date(2026, 6, 10, 9, 0, 0, 0, time.Local))
	s := searchesOn(st, clock)
	take(t, s, true)
	release, err := s.Take()
	if err != nil {
		t.Fatal(err)
	}
	wantLeft(t, "while the second runs", s, 8, 28, time.Time{})
	release(false)
	wantLeft(t, "a never-asked search given back", s, 9, 29, time.Time{})
	release(false) // a second release changes nothing
	wantLeft(t, "a second release", s, 9, 29, time.Time{})
	if again := searchesOn(st, clock); again.Left().Hour != 9 || again.Left().Day != 29 {
		t.Errorf("the store kept %+v, want 9 and 29", again.Left())
	}

	release, err = s.Take()
	if err != nil {
		t.Fatal(err)
	}
	release(true)
	release(false) // after release(true), nothing is given back
	wantLeft(t, "an asked search kept", s, 8, 28, time.Time{})
}

func TestAHeldNetworkSearchesNothing(t *testing.T) {
	st := openNewChatsStore(t)
	clock := testkit.NewClock(time.Date(2026, 6, 10, 9, 0, 0, 0, time.Local))
	s := searchesOn(st, clock)
	if s.Held() {
		t.Fatalf("held before any hold")
	}
	s.Hold(wire.Refused)
	until := clock.Now().Add(SearchHoldFor)
	for _, d := range []time.Duration{0, time.Hour, 22 * time.Hour} {
		clock.Advance(d)
		_, err := s.Take()
		wantLimit(t, "held "+d.String(), err, until)
		wantLeft(t, "held "+d.String(), s, 0, 0, until)
		if !s.Held() {
			t.Errorf("not Held %v into the hold", d)
		}
	}
	for _, key := range []string{searchHourKey, searchDayKey} {
		if v := s.Values.Get(key); v != "" {
			t.Errorf("held Takes counted: %s is %q", key, v)
		}
	}
	clock.Advance(time.Hour) // 24 h after the hold
	if s.Held() {
		t.Errorf("still held 24 h on")
	}
	take(t, s, true)
}

func TestAnUnreadableCountLeavesNone(t *testing.T) {
	start := time.Date(2026, 6, 10, 9, 0, 0, 0, time.Local)
	for _, tc := range []struct {
		key, value string
		hour, day  int
		heals      time.Time
	}{
		{searchHourKey, "garbled", 0, SearchesPerDay, start.Add(time.Hour)},
		{searchHourKey, "1781078400000,x", 0, SearchesPerDay, start.Add(time.Hour)},
		{searchDayKey, "garbled", SearchesPerHour, 0, time.Date(2026, 6, 11, 0, 0, 0, 0, time.Local)},
		{searchDayKey, "2026-06-10\nx", SearchesPerHour, 0, time.Date(2026, 6, 11, 0, 0, 0, 0, time.Local)},
		{searchDayKey, "2026-06-10\n-1", SearchesPerHour, 0, time.Date(2026, 6, 11, 0, 0, 0, 0, time.Local)},
		{searchHoldKey, "garbled", 0, 0, start.Add(SearchHoldFor)},
	} {
		st := openNewChatsStore(t)
		clock := testkit.NewClock(start)
		s := searchesOn(st, clock)
		if err := s.Values.Put(tc.key, tc.value); err != nil {
			t.Fatal(err)
		}
		what := tc.key + " " + strings.ReplaceAll(tc.value, "\n", `\n`)
		wantLeft(t, what, s, tc.hour, tc.day, tc.heals)
		_, err := s.Take()
		wantLimit(t, what, err, tc.heals)
		// It leaves none only until its window would have ended, then a
		// search may go again.
		clock.Advance(tc.heals.Sub(clock.Now()))
		release, err := s.Take()
		if err != nil {
			t.Errorf("%s: at %v Take = %v, want it healed", what, tc.heals, err)
			continue
		}
		release(true)
	}
}

func TestCleanQuery(t *testing.T) {
	for in, want := range map[string]string{
		"  sam   lee ":          "sam lee",
		"sa":                    "sa",
		"@sam.lee":              "@sam.lee",
		"Zoë":                   "Zoë",
		"sam lee":               "sam lee",
		"12345":                 "12345", // too few digits for a number
		strings.Repeat("é", 64): strings.Repeat("é", 64),
	} {
		got, ok := CleanQuery(in)
		if !ok || got != want {
			t.Errorf("CleanQuery(%q) = %q, %v; want %q", in, got, ok, want)
		}
	}
	for _, in := range []string{
		"", "s", "   s  ", strings.Repeat("é", 65),
		"+64 21 555 0199", "021-555-0199", "(021) 555 0199", "021555",
		"sam@x.example", "write to sam@x.example",
		"sam\tlee", "sam\nlee", "sam\x00", "\xff\xfe",
	} {
		if got, ok := CleanQuery(in); ok {
			t.Errorf("CleanQuery(%q) = %q, want refused", in, got)
		}
	}
}

// Ruling 5: Left alone (no Take after it) keeps an unreadable count's
// repair, so the window it leaves none for starts when it was first read,
// and a later read doesn't start it over.
func TestLeftAloneKeepsAnUnreadableCountsRepair(t *testing.T) {
	start := time.Date(2026, 6, 10, 9, 0, 0, 0, time.Local)
	for _, tc := range []struct {
		key   string
		heals time.Time
	}{
		{searchHourKey, start.Add(time.Hour)},
		{searchDayKey, time.Date(2026, 6, 11, 0, 0, 0, 0, time.Local)},
		{searchHoldKey, start.Add(SearchHoldFor)},
	} {
		st := openNewChatsStore(t)
		clock := testkit.NewClock(start)
		s := searchesOn(st, clock)
		if err := s.Values.Put(tc.key, "garbled"); err != nil {
			t.Fatal(err)
		}
		if l := s.Left(); !l.Until.Equal(tc.heals) {
			t.Errorf("%s: Left = %+v, want none until %v", tc.key, l, tc.heals)
		}
		if v := s.Values.Get(tc.key); v == "garbled" {
			t.Errorf("%s: Left left the unreadable value as it was", tc.key)
		}
		// Read again later, by a restarted helper: the window still ends
		// where the first read put it.
		clock.Advance(30 * time.Minute)
		again := searchesOn(st, clock)
		if l := again.Left(); !l.Until.Equal(tc.heals) {
			t.Errorf("%s: 30 min on Left = %+v, want none until %v", tc.key, l, tc.heals)
		}
		clock.Advance(tc.heals.Sub(clock.Now()))
		release, err := again.Take()
		if err != nil {
			t.Errorf("%s: at %v Take = %v, want it healed", tc.key, tc.heals, err)
			continue
		}
		release(true)
	}
}

// Ruling 5: a number written with dots, slashes, dashes of any kind or
// invisible format characters is still a number.
func TestCleanQueryRefusesNumbersInAnyDress(t *testing.T) {
	for _, in := range []string{
		"021.555.0199", "021/555/0199", "+64 21.555.0199", "021–555–0199", "021—555—0199", "021‐555‐0199",
		"021‎555‎0199", "‪+64 21 555 0199‬", "021⁠555⁠0199", "021­5550199",
		"(021)/555.0199", "1/2/2026",
	} {
		if got, ok := CleanQuery(in); ok {
			t.Errorf("CleanQuery(%q) = %q, want refused", in, got)
		}
	}
	for in, want := range map[string]string{
		"sam.lee": "sam.lee",
		"12.345":  "12.345", // five digits
		"sam/lee": "sam/lee",
	} {
		if got, ok := CleanQuery(in); !ok || got != want {
			t.Errorf("CleanQuery(%q) = %q, %v; want %q", in, got, ok, want)
		}
	}
}

// The diagnostics day line: counts only, today's running totals after each
// search that was asked, starting over on a new local day.
func TestSearchesWriteTheDayLine(t *testing.T) {
	st := openNewChatsStore(t)
	clock := testkit.NewClock(time.Date(2026, 6, 10, 9, 0, 0, 0, time.Local))
	dir := t.TempDir()
	s := &Searches{Values: NewValues(st, "instagram"), Clock: clock, Dir: dir, Name: "instagram"}
	s.Noted(SearchAnswered)
	s.Noted(SearchRefused)
	s.Noted(SearchUnclear)
	// A restart keeps the day's counts.
	s = &Searches{Values: NewValues(st, "instagram"), Clock: clock, Dir: dir, Name: "instagram"}
	s.Noted(SearchAnswered)
	clock.Advance(24 * time.Hour)
	s.Noted(SearchUnclear)
	b, err := os.ReadFile(filepath.Join(dir, "instagram", diag.FileName))
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, line := range strings.Split(strings.TrimSpace(string(b)), "\n") {
		_, text, _ := strings.Cut(line, " ")
		got = append(got, text)
	}
	want := []string{
		"people search: 1 asked, 0 refused, 0 unclear",
		"people search: 2 asked, 1 refused, 0 unclear",
		"people search: 3 asked, 1 refused, 1 unclear",
		"people search: 4 asked, 1 refused, 1 unclear",
		"people search: 1 asked, 0 refused, 1 unclear",
	}
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Errorf("the day lines are\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	// Without a folder, nothing is written and nothing breaks.
	(&Searches{Values: NewValues(st, "messenger"), Clock: clock}).Noted(SearchAnswered)
}

// Ruling 7: a search goes only when none of the network's day-long holds
// is in force: its searches', its new chats' and groups' (nc.hold), or its
// history queue's (hq.hold), whichever feature wrote it, so a pushback met
// before search was on holds it too.
func TestAnyNetworkHoldHoldsSearches(t *testing.T) {
	start := time.Date(2026, 6, 10, 9, 0, 0, 0, time.Local)
	for _, key := range []string{newChatHoldKey, holdKey, searchHoldKey} {
		st := openNewChatsStore(t)
		clock := testkit.NewClock(start)
		s := searchesOn(st, clock)
		until := start.Add(20 * time.Hour)
		if err := s.Values.Put(key, strconv.FormatInt(until.UnixMilli(), 10)+"\n"+string(wire.RateLimited)); err != nil {
			t.Fatal(err)
		}
		if !s.Held() {
			t.Errorf("%s: not Held", key)
		}
		wantLeft(t, key, s, 0, 0, until)
		_, err := s.Take()
		wantLimit(t, key, err, until)
		if v := s.Values.Get(searchHourKey); v != "" {
			t.Errorf("%s: a held Take counted %q", key, v)
		}
		clock.Advance(20 * time.Hour)
		if s.Held() {
			t.Errorf("%s: still Held once it ended", key)
		}
		take(t, s, true)
	}
	// The latest of several holds is when searches may go again.
	st := openNewChatsStore(t)
	clock := testkit.NewClock(start)
	s := searchesOn(st, clock)
	_ = s.Values.Put(holdKey, strconv.FormatInt(start.Add(2*time.Hour).UnixMilli(), 10)+"\n"+string(wire.RateLimited))
	_ = s.Values.Put(newChatHoldKey, strconv.FormatInt(start.Add(5*time.Hour).UnixMilli(), 10)+"\n"+string(wire.Refused))
	wantLeft(t, "two holds", s, 0, 0, start.Add(5*time.Hour))
	// Another feature's hold that can't be read holds a day from now, and
	// is left for its owner to repair.
	_ = s.Values.Put(holdKey, "garbled")
	wantLeft(t, "an unreadable queue hold", s, 0, 0, start.Add(SearchHoldFor))
	if v := s.Values.Get(holdKey); v != "garbled" {
		t.Errorf("the queue's hold was rewritten to %q", v)
	}
}

// Ruling 7: a phone number is 6 or more digits once everything that is
// neither a letter nor a digit is passed over.
func TestCleanQueryRefusesAnyNumberWithoutLetters(t *testing.T) {
	for _, in := range []string{
		"021,555,0199", "021_555_0199", "021*555*0199", "021·555·0199", "＋64 21 555 0199", "#021 555 0199",
		"021~555~0199", "021'555'0199", "021:555:0199", "[021] 555 0199", "021 555 0199 ☎", "０２１５５５０１９９",
	} {
		if got, ok := CleanQuery(in); ok {
			t.Errorf("CleanQuery(%q) = %q, want refused", in, got)
		}
	}
	for in, want := range map[string]string{
		"sam_lee":   "sam_lee",
		"12,345":    "12,345",
		"r2d2_c3po": "r2d2_c3po",
	} {
		if got, ok := CleanQuery(in); !ok || got != want {
			t.Errorf("CleanQuery(%q) = %q, %v; want %q", in, got, ok, want)
		}
	}
}

// Ruling 7: a query holding a number anywhere is refused: any run of
// characters with no letter in it (digits, spaces and any other
// separators) that holds 6 or more digits.
func TestCleanQueryRefusesANumberInsideWords(t *testing.T) {
	for _, in := range []string{
		"sam 021,555,0199", "021 555 0199 sam", "sam 0215550199 lee", "call sam on +64 21 555 0199",
		"sam (021) 555-0199 lee", "sam 021.555.0", "v1.2.3.4.5.6", "Zoë 2026-12-02", "sam:021555", "sam０２１５５５",
	} {
		if got, ok := CleanQuery(in); ok {
			t.Errorf("CleanQuery(%q) = %q, want refused", in, got)
		}
	}
	for _, in := range []string{
		"sam_lee", "12,345", "sam 12345", "r2d2_c3po", "sam 021 lee 5550", "agent 007", "flat 12 b 3456", "v1.2.3.4.5", "Zoë 2026",
	} {
		if got, ok := CleanQuery(in); !ok || got != in {
			t.Errorf("CleanQuery(%q) = %q, %v; want it kept", in, got, ok)
		}
	}
}

// Invisible format characters (zero-width spaces, direction marks, a soft
// hyphen, a byte-order mark) are dropped before anything else, so the
// network is sent what its own web app would send; the zero-width joiner
// and non-joiner, which spell words and emoji in some scripts, stay. A
// query that is too short once they are dropped is refused.
func TestCleanQueryDropsFormatCharacters(t *testing.T) {
	for in, want := range map[string]string{
		"sam\u200blee":              "samlee",
		"\u2066sam lee\u2069":       "sam lee",
		"\u200esam\u00ad lee\ufeff": "sam lee",
		"sam \u200b lee":            "sam lee",
		"ab\u200ccd":                "ab\u200ccd",
		"ab\u200dcd":                "ab\u200dcd",
	} {
		if got, ok := CleanQuery(in); !ok || got != want {
			t.Errorf("CleanQuery(%q) = %q, %v; want %q", in, got, ok, want)
		}
	}
	for _, in := range []string{"s\u200b", "\u200b\u200b", "021\u200b555\u200b0199", "sam\u200b@x.example"} {
		if got, ok := CleanQuery(in); ok {
			t.Errorf("CleanQuery(%q) = %q, want refused", in, got)
		}
	}
}
