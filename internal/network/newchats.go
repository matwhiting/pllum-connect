package network

import (
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/matwhiting/pllum-connect/internal/wire"
)

// Recipient is a person a new message is for, by one exact address: their
// number (Phone, "+" and digits) or their ID on the network (UserID).
// Exactly one is set.
type Recipient struct {
	Phone  string
	UserID string
}

// Valid reports whether exactly one address is set, and a number is "+"
// and 6 to 15 digits, the first not 0 (no country code starts with 0).
func (r Recipient) Valid() bool {
	if (r.Phone == "") == (r.UserID == "") {
		return false
	}
	if r.Phone == "" {
		return true
	}
	digits, ok := strings.CutPrefix(r.Phone, "+")
	if !ok || len(digits) < 6 || len(digits) > 15 || digits[0] == '0' {
		return false
	}
	for _, c := range digits {
		if c < '0' || c > '9' {
			return false
		}
	}
	return true
}

// MaxGroupMembers is the most people besides him a new group starts with.
// Finding a held group (GroupFinder) is not capped.
const MaxGroupMembers = 10

// NewGroup is several people a new message is for, as one group: 2 to
// MaxGroupMembers members, each by one exact address, and a name where the
// network takes one (empty for none; each network checks its own rule).
type NewGroup struct {
	Members []Recipient
	Name    string
}

// Valid reports whether the group has 2 to MaxGroupMembers members, each
// Valid and no two the same.
func (g NewGroup) Valid() bool {
	if len(g.Members) < 2 || len(g.Members) > MaxGroupMembers {
		return false
	}
	seen := make(map[Recipient]bool, len(g.Members))
	for _, m := range g.Members {
		if !m.Valid() || seen[m] {
			return false
		}
		seen[m] = true
	}
	return true
}

// How many new chats each network starts in a local day. Instagram's,
// Messenger's and LinkedIn's start none without --new-chats.
const (
	WhatsAppNewChatsPerDay  = 10
	InstagramNewChatsPerDay = 5
	MessengerNewChatsPerDay = 5
	LinkedInNewChatsPerDay  = 3
)

// How many new groups each network starts in a local day, only with
// --new-groups. Each new group is also one of the day's new chats.
const (
	WhatsAppNewGroupsPerDay  = 3
	InstagramNewGroupsPerDay = 2
	MessengerNewGroupsPerDay = 2
	LinkedInNewGroupsPerDay  = 1
)

// NewChatHoldFor is how long new chats and new groups wait after a refusal
// or a pushback.
const NewChatHoldFor = 24 * time.Hour

// The values NewChats keeps in the network's Values.
const (
	newChatDayKey  = "nc.day"  // <YYYY-MM-DD>\n<new chats that local day>
	newGroupDayKey = "ng.day"  // <YYYY-MM-DD>\n<new groups that local day>
	newChatHoldKey = "nc.hold" // <until, Unix ms>\n<kind>
)

// NewChats gates a network's new chats and new groups: at most PerDay new
// chats and GroupsPerDay new groups a local day, each group also one of the
// day's new chats, and none of either for a day after a refusal or a
// pushback (Hold), nor while the network's history queue or people searches
// are held by a pushback, whether or not new chats were on when it came
// (pushbackHeldUntil). All are kept in the network's values, so a restart
// keeps them. Its methods are safe from any goroutine.
type NewChats struct {
	Values       *Values
	Clock        Clock
	PerDay       int
	GroupsPerDay int // 0: no new groups

	mu sync.Mutex
}

var (
	errDailyCap    = &wire.Error{Kind: wire.DailyCap}
	errNewChatHold = &wire.Error{Kind: wire.NewChatHold}
	errNewChatsKey = &wire.Error{Kind: wire.Internal}
)

// Take counts one more new chat today, before any request is made for it:
// newChatHold during a hold, dailyCap once the day's are used, and internal
// when the count can't be read or kept (none of which counts anything).
func (n *NewChats) Take() error {
	n.mu.Lock()
	defer n.mu.Unlock()
	now := n.Clock.Now()
	held, err := n.held(now)
	if err != nil {
		return errNewChatsKey
	}
	if held {
		return errNewChatHold
	}
	day, count, err := n.count(now, newChatDayKey, n.PerDay)
	if err != nil {
		return errNewChatsKey
	}
	if count >= n.PerDay {
		return errDailyCap
	}
	if err := n.Values.Keep(newChatDayKey, day+"\n"+strconv.Itoa(count+1)); err != nil {
		return errNewChatsKey
	}
	return nil
}

// TakeGroup counts one more new group today, and one more new chat with
// it, before any request is made for it: newChatHold during a hold,
// dailyCap once the day's groups or the day's new chats are used, and
// internal when a count can't be read or kept (none of which counts
// anything). The hold and both counts are read under one lock, and both
// counts are kept before it answers.
func (n *NewChats) TakeGroup() error {
	n.mu.Lock()
	defer n.mu.Unlock()
	now := n.Clock.Now()
	held, err := n.held(now)
	if err != nil {
		return errNewChatsKey
	}
	if held {
		return errNewChatHold
	}
	day, chats, err := n.count(now, newChatDayKey, n.PerDay)
	if err != nil {
		return errNewChatsKey
	}
	_, groups, err := n.count(now, newGroupDayKey, n.GroupsPerDay)
	if err != nil {
		return errNewChatsKey
	}
	if groups >= n.GroupsPerDay || chats >= n.PerDay {
		return errDailyCap
	}
	before := n.Values.Get(newChatDayKey)
	if err := n.Values.Keep(newChatDayKey, day+"\n"+strconv.Itoa(chats+1)); err != nil {
		return errNewChatsKey
	}
	if err := n.Values.Keep(newGroupDayKey, day+"\n"+strconv.Itoa(groups+1)); err != nil {
		// The new chat is handed back; if even that fails, the day has one
		// new chat fewer, which errs on the side of asking less.
		_ = n.Values.Keep(newChatDayKey, before)
		return errNewChatsKey
	}
	return nil
}

// Give hands back one new chat counted today by a Take that turned out not
// to start one (the person's own one-to-one was found after all). A count
// that can't be read, or that belongs to an earlier day, is left as it is.
func (n *NewChats) Give() {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.give(n.Clock.Now(), newChatDayKey, n.PerDay)
}

// GiveGroup hands back one new group, and the new chat counted with it, by
// a TakeGroup that turned out not to start one (his group with exactly
// these people was found after all). Counts that can't be read, or that
// belong to an earlier day, are left as they are.
func (n *NewChats) GiveGroup() {
	n.mu.Lock()
	defer n.mu.Unlock()
	now := n.Clock.Now()
	if n.give(now, newGroupDayKey, n.GroupsPerDay) {
		n.give(now, newChatDayKey, n.PerDay)
	}
}

// give takes one off today's count under key, reporting whether it did.
func (n *NewChats) give(now time.Time, key string, perDay int) bool {
	day, count, err := n.count(now, key, perDay)
	if err != nil || count <= 0 || count > perDay {
		return false
	}
	return n.Values.Keep(key, day+"\n"+strconv.Itoa(count-1)) == nil
}

// Hold stops new chats for NewChatHoldFor from now, kept with kind.
func (n *NewChats) Hold(kind wire.Kind) {
	n.mu.Lock()
	defer n.mu.Unlock()
	until := n.Clock.Now().Add(NewChatHoldFor)
	_ = n.Values.Keep(newChatHoldKey, strconv.FormatInt(until.UnixMilli(), 10)+"\n"+string(kind))
}

// Held reports whether new chats and new groups are held now. A hold that
// can't be read holds. A job kept before a hold began reads it here before
// it asks anything.
func (n *NewChats) Held() bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	held, err := n.held(n.Clock.Now())
	return held || err != nil
}

// Left is how many new chats today may still start (0 during a hold).
func (n *NewChats) Left() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	now := n.Clock.Now()
	if held, err := n.held(now); err != nil || held {
		return 0
	}
	_, count, err := n.count(now, newChatDayKey, n.PerDay)
	if err != nil {
		return 0
	}
	return max(n.PerDay-count, 0)
}

// GroupsLeft is how many new groups today may still start by the day's
// group count (0 during a hold). Each also needs one of the day's new
// chats (Left), which it does not count.
func (n *NewChats) GroupsLeft() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	now := n.Clock.Now()
	if held, err := n.held(now); err != nil || held {
		return 0
	}
	_, count, err := n.count(now, newGroupDayKey, n.GroupsPerDay)
	if err != nil {
		return 0
	}
	return max(n.GroupsPerDay-count, 0)
}

// held reports whether new chats are held at now: by their own hold, or
// by any other of the network's holds a pushback writes (pushbackHeldUntil),
// whichever feature wrote it and whether or not new chats were on then.
// One that can't be read holds (fail closed).
func (n *NewChats) held(now time.Time) (bool, error) {
	v, err := n.Values.Lookup(newChatHoldKey)
	if err != nil {
		return true, err
	}
	if v != "" {
		ms, _, _ := strings.Cut(v, "\n")
		until, err := strconv.ParseInt(ms, 10, 64)
		if err != nil || now.UnixMilli() < until {
			return true, nil
		}
	}
	other, err := pushbackHeldUntil(n.Values, now)
	if err != nil {
		return true, err
	}
	return other > 0, nil
}

// count is today's local date and the count kept under key for it (new
// chats or new groups); an unreadable count is perDay, so none is left.
func (n *NewChats) count(now time.Time, key string, perDay int) (string, int, error) {
	today := now.Local().Format(time.DateOnly)
	v, err := n.Values.Lookup(key)
	if err != nil {
		return today, 0, err
	}
	d, c, ok := strings.Cut(v, "\n")
	if !ok || d != today {
		return today, 0, nil
	}
	count, err := strconv.Atoi(c)
	if err != nil || count < 0 {
		return today, perDay, nil // unreadable: none left today
	}
	return today, count, nil
}
