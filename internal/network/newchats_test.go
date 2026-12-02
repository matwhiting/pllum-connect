package network

import (
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/matwhiting/pllum-connect/internal/store"
	"github.com/matwhiting/pllum-connect/internal/testkit"
	"github.com/matwhiting/pllum-connect/internal/wire"
)

// newChatsOn is a NewChats over a real store's values for network, on clock.
func newChatsOn(t *testing.T, st *store.Store, clock Clock, perDay int) *NewChats {
	t.Helper()
	return &NewChats{Values: NewValues(st, "whatsapp"), Clock: clock, PerDay: perDay}
}

func openNewChatsStore(t *testing.T) *store.Store {
	t.Helper()
	st, err := store.Open(filepath.Join(t.TempDir(), "connect"), [32]byte{9})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	return st
}

func TestNewChatsCapsADayAndKeepsIt(t *testing.T) {
	st := openNewChatsStore(t)
	clock := testkit.NewClock(time.Date(2026, 6, 10, 9, 0, 0, 0, time.Local))
	n := newChatsOn(t, st, clock, 2)
	if n.Left() != 2 {
		t.Fatalf("Left = %d at the day's start, want 2", n.Left())
	}
	for i := range 2 {
		if err := n.Take(); err != nil {
			t.Fatalf("Take %d = %v", i+1, err)
		}
	}
	if err := n.Take(); wire.KindOf(err) != wire.DailyCap {
		t.Fatalf("a third Take = %v, want dailyCap", err)
	}
	if n.Left() != 0 {
		t.Errorf("Left = %d past the cap", n.Left())
	}
	// A new helper on the same values still refuses.
	again := newChatsOn(t, st, clock, 2)
	if err := again.Take(); wire.KindOf(err) != wire.DailyCap {
		t.Fatalf("after a restart Take = %v, want dailyCap", err)
	}
	// The next local day passes again.
	clock.Advance(time.Date(2026, 6, 11, 0, 0, 1, 0, time.Local).Sub(clock.Now()))
	if err := again.Take(); err != nil {
		t.Fatalf("the next day Take = %v", err)
	}
	if again.Left() != 1 {
		t.Errorf("Left = %d after one the next day, want 1", again.Left())
	}
}

func TestNewChatsHoldADayAfterAPushback(t *testing.T) {
	st := openNewChatsStore(t)
	clock := testkit.NewClock(time.Date(2026, 6, 10, 9, 0, 0, 0, time.Local))
	n := newChatsOn(t, st, clock, 10)
	n.Hold(wire.RateLimited)
	for _, d := range []time.Duration{0, time.Hour, 22 * time.Hour} {
		clock.Advance(d)
		if err := n.Take(); wire.KindOf(err) != wire.NewChatHold {
			t.Fatalf("%v into the hold Take = %v, want newChatHold", d, err)
		}
	}
	// Across a new helper too, and a held Take counts nothing.
	again := newChatsOn(t, st, clock, 10)
	if err := again.Take(); wire.KindOf(err) != wire.NewChatHold {
		t.Fatalf("after a restart Take = %v, want newChatHold", err)
	}
	if again.Left() != 0 {
		t.Errorf("Left = %d during a hold, want 0", again.Left())
	}
	if v := again.Values.Get(newChatDayKey); v != "" {
		t.Errorf("held Takes counted: %s is %q", newChatDayKey, v)
	}
	clock.Advance(time.Hour)
	if again.Left() != 10 {
		t.Errorf("held Takes counted: Left = %d after the hold, want 10", again.Left())
	}
	if err := again.Take(); err != nil {
		t.Fatalf("after the day Take = %v", err)
	}
}

func TestNewChatsGiveBackOnlyTodaysCount(t *testing.T) {
	st := openNewChatsStore(t)
	clock := testkit.NewClock(time.Date(2026, 6, 10, 9, 0, 0, 0, time.Local))
	n := newChatsOn(t, st, clock, 2)
	n.Give() // nothing counted: nothing to give
	if n.Left() != 2 {
		t.Fatalf("Left = %d after a Give with none taken, want 2", n.Left())
	}
	if err := n.Take(); err != nil {
		t.Fatal(err)
	}
	n.Give()
	if n.Left() != 2 {
		t.Errorf("Left = %d after a Take and a Give, want 2", n.Left())
	}
	if err := n.Take(); err != nil {
		t.Fatal(err)
	}
	// Yesterday's count is never given back into today's.
	clock.Advance(24 * time.Hour)
	n.Give()
	if n.Left() != 2 {
		t.Errorf("Left = %d the next day after a Give, want 2", n.Left())
	}
}

// New chats and new groups refuse under any of the network's pushback
// holds, whichever feature wrote it and whether or not new chats were on
// then: the history queue's, and the people searches' when a pushback (not
// a plain search refusal, which holds searches alone) wrote it.
func TestNewChatsHoldUnderAnyPushbackHold(t *testing.T) {
	start := time.Date(2026, 6, 10, 9, 0, 0, 0, time.Local)
	until := start.Add(20 * time.Hour)
	for _, tc := range []struct {
		key  string
		kind wire.Kind
		held bool
	}{
		{holdKey, wire.RateLimited, true},
		{holdKey, wire.Internal, true},
		{searchHoldKey, wire.RateLimited, true},
		{searchHoldKey, wire.Checkpoint, true},
		{searchHoldKey, wire.Internal, true},
		{searchHoldKey, wire.Refused, false},
	} {
		st := openNewChatsStore(t)
		clock := testkit.NewClock(start)
		n := newChatsOn(t, st, clock, 10)
		n.GroupsPerDay = 3
		if err := n.Values.Put(tc.key, strconv.FormatInt(until.UnixMilli(), 10)+"\n"+string(tc.kind)); err != nil {
			t.Fatal(err)
		}
		name := tc.key + " " + string(tc.kind)
		if !tc.held {
			if n.Held() || n.Left() != 10 || n.GroupsLeft() != 3 {
				t.Errorf("%s: held %v, %d left, %d groups left; want new chats untouched", name, n.Held(), n.Left(), n.GroupsLeft())
			}
			if err := n.Take(); err != nil {
				t.Errorf("%s: Take = %v, want it to pass", name, err)
			}
			if err := n.TakeGroup(); err != nil {
				t.Errorf("%s: TakeGroup = %v, want it to pass", name, err)
			}
			continue
		}
		if !n.Held() || n.Left() != 0 || n.GroupsLeft() != 0 {
			t.Errorf("%s: held %v, %d left, %d groups left; want held, none left", name, n.Held(), n.Left(), n.GroupsLeft())
		}
		if err := n.Take(); wire.KindOf(err) != wire.NewChatHold {
			t.Errorf("%s: Take = %v, want newChatHold", name, err)
		}
		if err := n.TakeGroup(); wire.KindOf(err) != wire.NewChatHold {
			t.Errorf("%s: TakeGroup = %v, want newChatHold", name, err)
		}
		for _, key := range []string{newChatDayKey, newGroupDayKey} {
			if v := n.Values.Get(key); v != "" {
				t.Errorf("%s: a held Take counted %s %q", name, key, v)
			}
		}
		// Neither feature's hold is rewritten (each repairs its own).
		if v := n.Values.Get(newChatHoldKey); v != "" {
			t.Errorf("%s: new chats' own hold was written: %q", name, v)
		}
		clock.Advance(20 * time.Hour)
		if err := n.Take(); err != nil {
			t.Errorf("%s: once the hold ended Take = %v", name, err)
		}
	}
	// One that can't be read holds.
	for _, key := range []string{holdKey, searchHoldKey} {
		st := openNewChatsStore(t)
		n := newChatsOn(t, st, testkit.NewClock(start), 10)
		_ = n.Values.Put(key, "garbled")
		if err := n.Take(); wire.KindOf(err) != wire.NewChatHold {
			t.Errorf("an unreadable %s: Take = %v, want newChatHold", key, err)
		}
	}
}
