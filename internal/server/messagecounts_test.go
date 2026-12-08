package server

import (
	"testing"

	"github.com/matwhiting/pllum-connect/internal/store"
)

// messageCounts answers each one-to-one chat's count of lines since sinceMs,
// from the store, with groups left out.
func TestMessageCountsAnswersOverTheWire(t *testing.T) {
	// Every number, ID and text here is invented.
	const one, two, group = "10000000001@s.whatsapp.net", "10000000002@s.whatsapp.net", "120000000000000001@g.us"
	const base = 1767225600000
	stores := make(chan *store.Store, 1)
	h := startWith(t, &fakeNetwork{name: "whatsapp"}, func(dir string, key [32]byte) (*store.Store, error) {
		st, err := store.Open(dir, key)
		if err == nil {
			stores <- st
		}
		return st, err
	})
	result(t, h.hello())
	st := <-stores
	if err := st.PutChat("whatsapp", store.ChatInfo{ID: group, Kind: "group"}); err != nil {
		t.Fatalf("PutChat: %v", err)
	}
	lines := []store.Message{
		{ID: "a-0", ChatID: one, SenderID: one, TimeMs: base - 1, Text: "invented before"},
		{ID: "a-1", ChatID: one, SenderID: one, TimeMs: base, Text: "invented one"},
		{ID: "a-2", ChatID: one, SenderID: "self", FromMe: true, TimeMs: base + 1, Text: "invented two"},
		{ID: "b-1", ChatID: two, SenderID: two, TimeMs: base + 2, Text: "invented three"},
		{ID: "g-1", ChatID: group, SenderID: one, TimeMs: base + 3, Text: "invented group"},
	}
	for _, m := range lines {
		m.Kind, m.Source = "text", store.SourceLive
		if _, err := st.PutMessage("whatsapp", m); err != nil {
			t.Fatalf("PutMessage: %v", err)
		}
	}

	r := result(t, h.call("mc1", "messageCounts", map[string]any{"sinceMs": base}))
	wantKeys(t, "messageCounts", r, "counts")
	counts, _ := r["counts"].(map[string]any)
	if len(counts) != 2 || counts[one] != float64(2) || counts[two] != float64(1) {
		t.Fatalf("counts = %v", r)
	}

	// no sinceMs is every line held
	r = result(t, h.call("mc2", "messageCounts", nil))
	if counts, _ := r["counts"].(map[string]any); counts[one] != float64(3) {
		t.Fatalf("counts since 0 = %v", r)
	}

	// a mistyped sinceMs is a bad request
	if k := kindOf(t, h.call("mc3", "messageCounts", map[string]any{"sinceMs": "yesterday"})); k != "badRequest" {
		t.Fatalf("a string sinceMs = %s, want badRequest", k)
	}
}
