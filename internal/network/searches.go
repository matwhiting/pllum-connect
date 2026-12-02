package network

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/matwhiting/pllum-connect/internal/diag"
	"github.com/matwhiting/pllum-connect/internal/wire"
)

// How many people searches each network makes, only with --people-search:
// one at a time, at most SearchesPerHour in any rolling hour and
// SearchesPerDay in a local day.
const (
	SearchesPerHour = 10
	SearchesPerDay  = 30
)

// SearchHoldFor is how long a network's searches wait after it refused one
// (or, through its queue's hold, pushed back).
const SearchHoldFor = 24 * time.Hour

// MaxSearchResults is the most people one search answers with, in the
// network's order.
const MaxSearchResults = 20

// The values Searches keeps in the network's Values.
const (
	searchHourKey = "ps.hour" // the Unix ms of each search asked in the last hour, comma-separated
	searchDayKey  = "ps.day"  // <YYYY-MM-DD>\n<searches that local day>
	searchHoldKey = "ps.hold" // <until, Unix ms>\n<kind>
)

// Searches gates a network's people searches: one at a time, at most
// SearchesPerHour in any rolling hour and SearchesPerDay a local day, and
// none for SearchHoldFor after a Hold. The counts and the hold are kept in
// the network's values, so a restart keeps them; one that can't be read
// leaves none for its whole window (an hour, the day, a hold), then heals.
// Only "one at a time" is in memory. Its methods are safe from any
// goroutine. Searches never sees a query or a result.
type Searches struct {
	Values *Values
	Clock  Clock
	// Dir and Name are the data folder and the network whose diagnostics
	// file gets the day line (Noted); without them no line is written.
	Dir, Name string

	mu   sync.Mutex
	busy bool
}

var (
	errSearchBusy = &wire.Error{Kind: wire.SearchLimit}
	errSearchKey  = &wire.Error{Kind: wire.Internal}
)

// Take counts one search, in the hour and in the day, before any request
// is made for it. It refuses with searchLimit while another search runs
// (with no untilMs), during a hold, or once the hour's or the day's are
// used (with untilMs, when the next may go), and with internal when the
// counts can't be read or kept; none of these counts anything. The hold
// and both counts are read under one lock, and both counts are kept before
// it answers.
//
// release must be called once the search is over: release(false) when its
// request was never made (the pace refused it, there was no client), which
// gives the count back; release(true) once it was asked, whatever came of
// it, which keeps it. Either ends "one at a time"; a second call does
// nothing.
func (s *Searches) Take() (release func(asked bool), err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.busy {
		return nil, errSearchBusy
	}
	now := s.Clock.Now()
	st, err := s.read(now)
	if err != nil {
		return nil, errSearchKey
	}
	if left := st.left(now); !left.Until.IsZero() {
		s.keepRepair(st)
		ms := left.Until.UnixMilli()
		return nil, &wire.Error{Kind: wire.SearchLimit, UntilMs: &ms}
	}
	ms := now.UnixMilli()
	before := s.Values.Get(searchHourKey)
	if err := s.Values.Keep(searchHourKey, joinMs(append(st.hour, ms))); err != nil {
		return nil, errSearchKey
	}
	if err := s.Values.Keep(searchDayKey, st.day+"\n"+strconv.Itoa(st.count+1)); err != nil {
		// The hour's count is handed back; if even that fails, the hour has
		// one search more, which errs on the side of asking less.
		_ = s.Values.Keep(searchHourKey, before)
		return nil, errSearchKey
	}
	s.busy = true
	var once sync.Once
	return func(asked bool) {
		once.Do(func() {
			s.mu.Lock()
			defer s.mu.Unlock()
			s.busy = false
			if !asked {
				s.giveBack(ms, st.day)
			}
		})
	}, nil
}

// giveBack takes the search Take counted at ms, on day, off both counts. A
// count that can't be read, or a day that has passed, is left as it is.
func (s *Searches) giveBack(ms int64, day string) {
	now := s.Clock.Now()
	st, err := s.read(now)
	if err != nil {
		return
	}
	if _, garbled := st.repair[searchHourKey]; !garbled {
		if i := slices.Index(st.hour, ms); i >= 0 {
			_ = s.Values.Keep(searchHourKey, joinMs(slices.Delete(st.hour, i, i+1)))
		}
	}
	if _, garbled := st.repair[searchDayKey]; !garbled && st.day == day && st.count > 0 {
		_ = s.Values.Keep(searchDayKey, day+"\n"+strconv.Itoa(st.count-1))
	}
}

// Hold stops searches for SearchHoldFor from now, kept with kind.
func (s *Searches) Hold(kind wire.Kind) {
	s.mu.Lock()
	defer s.mu.Unlock()
	until := s.Clock.Now().Add(SearchHoldFor)
	_ = s.Values.Keep(searchHoldKey, strconv.FormatInt(until.UnixMilli(), 10)+"\n"+string(kind))
}

// Held reports whether searches are held now. A hold that can't be read
// holds.
func (s *Searches) Held() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	st, err := s.read(s.Clock.Now())
	return err != nil || st.holdUntil > 0
}

// Left is how many searches may still go this hour and this local day (0
// and 0 during a hold), and when the next may when none may now. Counts
// that can't be read from the store leave 0 and 0. A value that is there
// but can't be read is kept as the full window it was read as (as Take
// keeps it), so a later read doesn't start that window over.
func (s *Searches) Left() SearchesLeft {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.Clock.Now()
	st, err := s.read(now)
	if err != nil {
		return SearchesLeft{}
	}
	s.keepRepair(st)
	return st.left(now)
}

// keepRepair keeps each value st couldn't read as the full window it was
// read as, so it heals when that window ends. s.mu is held.
func (s *Searches) keepRepair(st searchState) {
	for key, v := range st.repair {
		_ = s.Values.Keep(key, v)
	}
}

// searchState is what the kept values say at a time.
type searchState struct {
	hour      []int64 // the searches asked within the hour before it, oldest first
	day       string  // its local date
	count     int     // the searches asked that local day
	holdUntil int64   // the hold's end (Unix ms) while one is in force, else 0
	// repair holds each value that couldn't be read, as the full window it
	// is read as: Take keeps it, so it heals when the window ends.
	repair map[string]string
}

// read reads the kept values at now. A value that is there but can't be
// read is read as a full window from now (the hour's searches all asked
// now, the day's all asked, a hold begun now); a store that can't be read
// is an error.
func (s *Searches) read(now time.Time) (searchState, error) {
	nowMs := now.UnixMilli()
	st := searchState{day: now.Local().Format(time.DateOnly), repair: map[string]string{}}

	hold, err := s.Values.Lookup(searchHoldKey)
	if err != nil {
		return st, err
	}
	if hold != "" {
		ms, _, _ := strings.Cut(hold, "\n")
		until, err := strconv.ParseInt(ms, 10, 64)
		if err != nil {
			until = now.Add(SearchHoldFor).UnixMilli()
			st.repair[searchHoldKey] = strconv.FormatInt(until, 10) + "\n" + string(wire.Internal)
		}
		if nowMs < until {
			st.holdUntil = until
		}
	}

	// The network's other day-long holds: its queue's and its new chats'
	// and groups', whichever wrote them and whether or not search was on.
	other, err := heldUntil(s.Values, now, holdKey, newChatHoldKey)
	if err != nil {
		return st, err
	}
	st.holdUntil = max(st.holdUntil, other)

	hour, err := s.Values.Lookup(searchHourKey)
	if err != nil {
		return st, err
	}
	if hour != "" {
		for _, f := range strings.Split(hour, ",") {
			ms, err := strconv.ParseInt(f, 10, 64)
			if err != nil {
				st.hour = slices.Repeat([]int64{nowMs}, SearchesPerHour)
				st.repair[searchHourKey] = joinMs(st.hour)
				break
			}
			if nowMs-ms < time.Hour.Milliseconds() {
				st.hour = append(st.hour, ms)
			}
		}
		slices.Sort(st.hour)
	}

	day, err := s.Values.Lookup(searchDayKey)
	if err != nil {
		return st, err
	}
	if day != "" {
		d, c, ok := strings.Cut(day, "\n")
		_, derr := time.Parse(time.DateOnly, d)
		count, cerr := strconv.Atoi(c)
		switch {
		case !ok || derr != nil || cerr != nil || count < 0:
			st.count = SearchesPerDay
			st.repair[searchDayKey] = st.day + "\n" + strconv.Itoa(SearchesPerDay)
		case d == st.day:
			st.count = count
		}
	}
	return st, nil
}

// left is what st leaves at now. Until is set exactly when none may go:
// the latest of the hold's end, the time enough of the hour's searches
// fall out of it, and the next local midnight once the day's are used.
func (st searchState) left(now time.Time) SearchesLeft {
	l := SearchesLeft{
		Hour: max(SearchesPerHour-len(st.hour), 0),
		Day:  max(SearchesPerDay-st.count, 0),
	}
	if st.holdUntil > 0 {
		l.Hour, l.Day = 0, 0
		l.Until = time.UnixMilli(st.holdUntil)
	}
	if n := len(st.hour); n >= SearchesPerHour {
		if t := time.UnixMilli(st.hour[n-SearchesPerHour]).Add(time.Hour); t.After(l.Until) {
			l.Until = t
		}
	}
	if st.count >= SearchesPerDay {
		y, m, d := now.Local().Date()
		if t := time.Date(y, m, d+1, 0, 0, 0, 0, time.Local); t.After(l.Until) {
			l.Until = t
		}
	}
	return l
}

func joinMs(ms []int64) string {
	parts := make([]string, len(ms))
	for i, m := range ms {
		parts[i] = strconv.FormatInt(m, 10)
	}
	return strings.Join(parts, ",")
}

// MaxQueryLength is the most characters (Unicode code points) a cleaned
// search query may have; MinQueryLength the fewest.
const (
	MinQueryLength = 2
	MaxQueryLength = 64
)

// CleanQuery is the query a people search sends, or false when none may
// be sent for it: valid UTF-8 with no control character (a tab or a
// newline included), its invisible format characters dropped (keptFormat
// aside), trimmed, each run of spaces inside it one space, 2 to 64 code
// points. Anything holding a phone number (a run of characters with no
// letter in it that holds 6 or more digits, whatever separates them) or an
// email address (a word with something before an "@" and a "." after it)
// is refused, as it would hand the network a number or an address; a
// "@username" is fine.
func CleanQuery(q string) (string, bool) {
	if !utf8.ValidString(q) {
		return "", false
	}
	for _, r := range q {
		if unicode.IsControl(r) {
			return "", false
		}
	}
	q = strings.Map(func(r rune) rune {
		if unicode.Is(unicode.Cf, r) && !keptFormat[r] {
			return -1
		}
		return r
	}, q)
	clean := strings.Join(strings.Fields(q), " ")
	if n := utf8.RuneCountInString(clean); n < MinQueryLength || n > MaxQueryLength {
		return "", false
	}
	if looksLikePhone(clean) || hasEmailAddress(clean) {
		return "", false
	}
	return clean, true
}

// keptFormat are the format characters a query keeps: the zero-width
// non-joiner and joiner, which spell words in some scripts (and emoji).
// Every other one (a zero-width space, a direction mark, a soft hyphen, a
// byte-order mark) is invisible, never typed on purpose, and dropped.
var keptFormat = map[rune]bool{0x200C: true, 0x200D: true}

// looksLikePhone reports whether q holds a phone number anywhere, however
// it is written: a run of characters with no letter in it (digits, spaces,
// punctuation and symbols of any kind, invisible format characters) that
// holds 6 or more decimal digits (any script's). A letter ends a run.
func looksLikePhone(q string) bool {
	digits := 0
	for _, r := range q {
		switch {
		case unicode.IsLetter(r):
			digits = 0
		case unicode.IsDigit(r):
			digits++
			if digits >= 6 {
				return true
			}
		}
	}
	return false
}

func hasEmailAddress(q string) bool {
	for _, word := range strings.Split(q, " ") {
		if local, domain, ok := strings.Cut(word, "@"); ok && local != "" && strings.Contains(domain, ".") {
			return true
		}
	}
	return false
}

// SearchOutcome is how a search that was asked ended, for the day line.
type SearchOutcome int

const (
	SearchAnswered SearchOutcome = iota // the network answered with people, or none
	SearchRefused                       // the network said no (a refusal or a pushback)
	SearchUnclear                       // no answer that could be read
)

// searchSeenKey keeps the day line's counts: <YYYY-MM-DD>\n<asked>\n
// <refused>\n<unclear>.
const searchSeenKey = "ps.seen"

// Noted counts one search that was asked, and how it ended, in the local
// day's counts (kept in the network's values, so a restart keeps them),
// and writes the day's totals so far to the network's diagnostics file
// (diag.SearchLine): counts only, never a query, a name or an ID. The
// newest line of a day is its total. A pushback counts as refused. Counts
// that can't be read start the day over; a line that can't be written is
// dropped (diagnostics never stop a search).
func (s *Searches) Noted(o SearchOutcome) {
	if s.Dir == "" || s.Name == "" {
		return
	}
	now := s.Clock.Now()
	day := now.Local().Format(time.DateOnly)
	var n [3]int // asked, refused, unclear
	s.mu.Lock()
	if f := strings.Split(s.Values.Get(searchSeenKey), "\n"); len(f) == 4 && f[0] == day {
		for i := range n {
			if v, err := strconv.Atoi(f[i+1]); err == nil && v >= 0 {
				n[i] = v
			}
		}
	}
	n[0]++
	switch o {
	case SearchRefused:
		n[1]++
	case SearchUnclear:
		n[2]++
	}
	_ = s.Values.Keep(searchSeenKey, day+"\n"+strconv.Itoa(n[0])+"\n"+strconv.Itoa(n[1])+"\n"+strconv.Itoa(n[2]))
	s.mu.Unlock()
	// Written outside the lock: a slow disk never holds up Take or Left.
	diag.For(s.Dir, s.Name).Line(now, fmt.Sprintf(diag.SearchLine, n[0], n[1], n[2]))
}

// A network keeps three day-long holds: its history queue's (hq.hold), its
// new chats' and groups' (nc.hold) and its people searches' (ps.hold).
// Instagram, Messenger and LinkedIn write ps.hold on every pushback, search
// on or not; hq.hold and nc.hold are written only while the queue or new
// chats are on. Each feature reads the others' as well as its own, so a
// pushback met while it was off still holds it:
//
//   - people searches (Searches.read) wait out all three;
//   - new chats and groups (NewChats.held) wait out their own, the queue's,
//     and the searches' unless that was only a search refusal
//     (pushbackHeldUntil): a plain refusal holds searches alone.
//
// Nobody rewrites another feature's hold: one that can't be read holds a
// day from each read, and its owner repairs it.

// pushbackHeldUntil is the latest end (Unix ms) of the network's holds
// besides new chats' own that are in force at now and hold new chats: its
// history queue's, and its searches' unless kept with the kind refused (a
// plain search refusal), or 0 for none. One that can't be read holds
// SearchHoldFor from now; a store that can't be read is an error.
func pushbackHeldUntil(v *Values, now time.Time) (int64, error) {
	keys := []string{holdKey}
	ps, err := v.Lookup(searchHoldKey)
	if err != nil {
		return 0, err
	}
	if _, kind, _ := strings.Cut(ps, "\n"); kind != string(wire.Refused) {
		keys = append(keys, searchHoldKey)
	}
	return heldUntil(v, now, keys...)
}

// heldUntil is the latest end (Unix ms) of the holds kept under keys that
// are in force at now, or 0 for none. One that can't be read holds
// SearchHoldFor from now.
func heldUntil(v *Values, now time.Time, keys ...string) (int64, error) {
	nowMs := now.UnixMilli()
	var latest int64
	for _, key := range keys {
		val, err := v.Lookup(key)
		if err != nil {
			return 0, err
		}
		if val == "" {
			continue
		}
		ms, _, _ := strings.Cut(val, "\n")
		until, err := strconv.ParseInt(ms, 10, 64)
		if err != nil {
			until = now.Add(SearchHoldFor).UnixMilli()
		}
		if until > nowMs && until > latest {
			latest = until
		}
	}
	return latest, nil
}
