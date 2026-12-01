package network

import (
	"strconv"
	"testing"
	"time"

	"github.com/matwhiting/pllum-connect/internal/testkit"
	"github.com/matwhiting/pllum-connect/internal/wire"
)

// Every number and ID in these tests is invented.

func TestTakeGroupCountsAGroupAndANewChat(t *testing.T) {
	st := openNewChatsStore(t)
	clock := testkit.NewClock(time.Date(2026, 6, 10, 9, 0, 0, 0, time.Local))
	n := newChatsOn(t, st, clock, 3)
	n.GroupsPerDay = 2
	if n.GroupsLeft() != 2 {
		t.Fatalf("GroupsLeft = %d at the day's start, want 2", n.GroupsLeft())
	}
	for i := range 2 {
		if err := n.TakeGroup(); err != nil {
			t.Fatalf("TakeGroup %d = %v", i+1, err)
		}
	}
	if n.Left() != 1 {
		t.Errorf("Left = %d after two groups of three new chats, want 1", n.Left())
	}
	if n.GroupsLeft() != 0 {
		t.Errorf("GroupsLeft = %d after two of two, want 0", n.GroupsLeft())
	}
	if err := n.TakeGroup(); wire.KindOf(err) != wire.DailyCap {
		t.Fatalf("a third TakeGroup = %v, want dailyCap", err)
	}
	if n.Left() != 1 {
		t.Errorf("a refused TakeGroup counted a new chat: Left = %d, want 1", n.Left())
	}
	// A new helper on the same values agrees.
	again := newChatsOn(t, st, clock, 3)
	again.GroupsPerDay = 2
	if err := again.TakeGroup(); wire.KindOf(err) != wire.DailyCap {
		t.Fatalf("after a restart TakeGroup = %v, want dailyCap", err)
	}
	if again.Left() != 1 || again.GroupsLeft() != 0 {
		t.Errorf("after a restart Left = %d and GroupsLeft = %d, want 1 and 0", again.Left(), again.GroupsLeft())
	}
	// The next local day passes again.
	clock.Advance(time.Date(2026, 6, 11, 0, 0, 1, 0, time.Local).Sub(clock.Now()))
	if err := again.TakeGroup(); err != nil {
		t.Fatalf("the next day TakeGroup = %v", err)
	}
	if again.Left() != 2 || again.GroupsLeft() != 1 {
		t.Errorf("the next day after one group Left = %d and GroupsLeft = %d, want 2 and 1", again.Left(), again.GroupsLeft())
	}
}

func TestTakeGroupStopsWhenTheDaysNewChatsAreUsed(t *testing.T) {
	st := openNewChatsStore(t)
	clock := testkit.NewClock(time.Date(2026, 6, 10, 9, 0, 0, 0, time.Local))
	n := newChatsOn(t, st, clock, 2)
	n.GroupsPerDay = 2
	for i := range 2 {
		if err := n.Take(); err != nil {
			t.Fatalf("Take %d = %v", i+1, err)
		}
	}
	if err := n.TakeGroup(); wire.KindOf(err) != wire.DailyCap {
		t.Fatalf("TakeGroup with the day's new chats used = %v, want dailyCap", err)
	}
	if n.GroupsLeft() != 2 {
		t.Errorf("GroupsLeft = %d, want 2: a refused TakeGroup counts no group", n.GroupsLeft())
	}
	if v := n.Values.Get(newGroupDayKey); v != "" {
		t.Errorf("a refused TakeGroup kept %s = %q", newGroupDayKey, v)
	}
}

func TestAHoldStopsGroups(t *testing.T) {
	st := openNewChatsStore(t)
	clock := testkit.NewClock(time.Date(2026, 6, 10, 9, 0, 0, 0, time.Local))
	n := newChatsOn(t, st, clock, 10)
	n.GroupsPerDay = 3
	n.Hold(wire.Refused)
	for _, d := range []time.Duration{0, time.Hour, 22 * time.Hour} {
		clock.Advance(d)
		if err := n.TakeGroup(); wire.KindOf(err) != wire.NewChatHold {
			t.Fatalf("%v into the hold TakeGroup = %v, want newChatHold", d, err)
		}
		if n.GroupsLeft() != 0 {
			t.Errorf("GroupsLeft = %d during a hold, want 0", n.GroupsLeft())
		}
	}
	for _, key := range []string{newChatDayKey, newGroupDayKey} {
		if v := n.Values.Get(key); v != "" {
			t.Errorf("held TakeGroups counted: %s is %q", key, v)
		}
	}
	clock.Advance(time.Hour) // 24 h after the hold
	if n.Left() != 10 || n.GroupsLeft() != 3 {
		t.Errorf("after the hold Left = %d and GroupsLeft = %d, want 10 and 3", n.Left(), n.GroupsLeft())
	}
	if err := n.TakeGroup(); err != nil {
		t.Fatalf("after the hold TakeGroup = %v", err)
	}
}

func TestGiveGroupHandsBackTheGroupAndItsNewChat(t *testing.T) {
	st := openNewChatsStore(t)
	clock := testkit.NewClock(time.Date(2026, 6, 10, 9, 0, 0, 0, time.Local))
	n := newChatsOn(t, st, clock, 3)
	n.GroupsPerDay = 2
	n.GiveGroup() // nothing counted: nothing to give
	if n.Left() != 3 || n.GroupsLeft() != 2 {
		t.Fatalf("after a GiveGroup with none taken Left = %d and GroupsLeft = %d", n.Left(), n.GroupsLeft())
	}
	if err := n.TakeGroup(); err != nil {
		t.Fatal(err)
	}
	n.GiveGroup()
	if n.Left() != 3 || n.GroupsLeft() != 2 {
		t.Errorf("after a TakeGroup and a GiveGroup Left = %d and GroupsLeft = %d, want 3 and 2", n.Left(), n.GroupsLeft())
	}
	if err := n.TakeGroup(); err != nil {
		t.Fatal(err)
	}
	// Yesterday's count is never given back into today's.
	clock.Advance(24 * time.Hour)
	n.GiveGroup()
	if n.Left() != 3 || n.GroupsLeft() != 2 {
		t.Errorf("the next day after a GiveGroup Left = %d and GroupsLeft = %d, want 3 and 2", n.Left(), n.GroupsLeft())
	}
}

func TestNewGroupValid(t *testing.T) {
	people := func(n int) []Recipient {
		out := make([]Recipient, n)
		for i := range out {
			out[i] = Recipient{Phone: "+1000000" + strconv.Itoa(1000+i)}
		}
		return out
	}
	for _, tc := range []struct {
		name string
		g    NewGroup
		want bool
	}{
		{"none", NewGroup{}, false},
		{"one member", NewGroup{Members: people(1)}, false},
		{"two members", NewGroup{Members: people(2)}, true},
		{"ten members", NewGroup{Members: people(MaxGroupMembers)}, true},
		{"eleven members", NewGroup{Members: people(MaxGroupMembers + 1)}, false},
		{"a repeated member", NewGroup{Members: []Recipient{{Phone: "+10000001001"}, {Phone: "+10000001002"}, {Phone: "+10000001001"}}}, false},
		{"an invalid number", NewGroup{Members: []Recipient{{Phone: "+10000001001"}, {Phone: "+0123"}}}, false},
		{"a member with two addresses", NewGroup{Members: []Recipient{{Phone: "+10000001001"}, {Phone: "+10000001002", UserID: "2000022"}}}, false},
		{"user IDs", NewGroup{Members: []Recipient{{UserID: "2000011"}, {UserID: "2000022"}}, Name: "Invented Name"}, true},
	} {
		if got := tc.g.Valid(); got != tc.want {
			t.Errorf("%s: Valid = %v, want %v", tc.name, got, tc.want)
		}
	}
	if MaxGroupMembers != 10 {
		t.Errorf("MaxGroupMembers = %d, want 10", MaxGroupMembers)
	}
}

func TestHeldIsTheHold(t *testing.T) {
	clock := testkit.NewClock(time.Date(2026, 6, 10, 9, 0, 0, 0, time.Local))
	n := newChatsOn(t, openNewChatsStore(t), clock, 10)
	if n.Held() {
		t.Fatalf("a new count is held")
	}
	n.Hold(wire.Refused)
	clock.Advance(23 * time.Hour)
	if !n.Held() {
		t.Errorf("23 h into a hold, Held is false")
	}
	clock.Advance(time.Hour)
	if n.Held() {
		t.Errorf("after 24 h, Held is true")
	}
}
