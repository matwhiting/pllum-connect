package store

import "testing"

// MessageCounts counts the lines that show in each one-to-one chat since a
// time, both sides, in one grouped query: groups, other networks, lines
// before the cutoff and lines that don't show are left out.
func TestMessageCountsGroupsOneToOnesOnly(t *testing.T) {
	s := openTest(t)
	cutoff := base + 1000

	// his one-to-one with the first person: two of theirs and one of his
	// since the cutoff, one of theirs before it, an empty notice row and a
	// deleted line that don't show
	put(t, s, text(phoneChat, "m-old", base, "invented early line"))
	put(t, s, text(phoneChat, "m-1", cutoff, "invented line one"))
	put(t, s, mine(phoneChat, "m-2", cutoff+10, "invented reply"))
	put(t, s, text(phoneChat, "m-3", cutoff+20, "invented line three"))
	put(t, s, Message{ID: "m-empty", ChatID: phoneChat, TimeMs: cutoff + 30, Kind: "notice"})
	gone := text(phoneChat, "m-gone", cutoff+40, "")
	gone.Deleted = true
	put(t, s, gone)

	// the second person: one line
	put(t, s, mine(otherChat, "o-1", cutoff+5, "invented hello"))

	// a group: never counted, however busy
	if err := s.PutChat(net, ChatInfo{ID: groupChat, Kind: "group"}); err != nil {
		t.Fatalf("PutChat: %v", err)
	}
	for i, id := range []string{"g-1", "g-2", "g-3"} {
		put(t, s, text(groupChat, id, cutoff+int64(i), "invented group line"))
	}

	// another network's chat with the same ID: not this network's
	if _, err := s.PutMessage("instagram", Message{ID: "i-1", ChatID: phoneChat, SenderID: phoneChat, TimeMs: cutoff,
		Text: "invented", Kind: "text", Source: SourceLive}); err != nil {
		t.Fatalf("PutMessage: %v", err)
	}

	counts, err := s.MessageCounts(net, cutoff)
	if err != nil {
		t.Fatalf("MessageCounts: %v", err)
	}
	want := map[string]int{phoneChat: 3, otherChat: 1}
	if len(counts) != len(want) {
		t.Fatalf("counts = %v, want %v", counts, want)
	}
	for chat, n := range want {
		if counts[chat] != n {
			t.Errorf("counts[%s] = %d, want %d", chat, counts[chat], n)
		}
	}

	// from the start of time, the early line counts too
	all, err := s.MessageCounts(net, 0)
	if err != nil || all[phoneChat] != 4 {
		t.Fatalf("since 0 = %v, %v", all, err)
	}

	// a network with nothing: an empty map, not nil, so it encodes as {}
	none, err := s.MessageCounts("linkedin", 0)
	if err != nil || none == nil || len(none) != 0 {
		t.Fatalf("an empty network = %v, %v", none, err)
	}
}
