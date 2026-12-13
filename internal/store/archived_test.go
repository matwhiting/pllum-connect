package store

import (
	"encoding/json"
	"testing"
)

// Every chat ID and text here is invented.

// archivedOf reads a chat's archived flag as the protocol's Chat carries it,
// both from chat and from the chat list.
func archivedOf(t *testing.T, s *Store, id string) *bool {
	t.Helper()
	c := chatOf(t, s, id)
	p, err := s.Chats(net, 0, "", 50)
	if err != nil {
		t.Fatal(err)
	}
	for _, it := range p.Items {
		if it.ID == id {
			if (it.Archived == nil) != (c.Archived == nil) || (it.Archived != nil && *it.Archived != *c.Archived) {
				t.Fatalf("the chat list's archived %v differs from the chat's %v", it.Archived, c.Archived)
			}
			return c.Archived
		}
	}
	t.Fatalf("the chat is not in the chat list")
	return nil
}

func TestPutChatArchivedTrueFalseAndNilKeeps(t *testing.T) {
	s := openTest(t)
	put(t, s, text(phoneChat, "3EB0A0001", base, "one"))
	if got := archivedOf(t, s, phoneChat); got != nil {
		t.Fatalf("a new chat reads archived %v, want unknown", *got)
	}
	steps := []struct {
		write *bool
		want  *bool
	}{
		{ptr(true), ptr(true)},
		{nil, ptr(true)}, // a write that says nothing keeps it
		{ptr(false), ptr(false)},
		{nil, ptr(false)},
		{ptr(true), ptr(true)},
	}
	for i, st := range steps {
		if err := s.PutChat(net, ChatInfo{ID: phoneChat, Archived: st.write, Title: ptr("Invented")}); err != nil {
			t.Fatal(err)
		}
		got := archivedOf(t, s, phoneChat)
		if got == nil || *got != *st.want {
			t.Fatalf("step %d: archived %v, want %v", i, got, *st.want)
		}
	}
	// A message coming in does not touch it either.
	put(t, s, text(phoneChat, "3EB0A0002", base+1000, "two"))
	if got := archivedOf(t, s, phoneChat); got == nil || !*got {
		t.Fatalf("a new line changed archived to %v", got)
	}
	// A chat made by PutChat with archived set holds it from the start.
	if err := s.PutChat(net, ChatInfo{ID: otherChat, Archived: ptr(false), LastActivityMs: base}); err != nil {
		t.Fatal(err)
	}
	if got := archivedOf(t, s, otherChat); got == nil || *got {
		t.Fatalf("a new chat written in the inbox reads archived %v", got)
	}
}

func TestChatJSONLeavesOutArchivedWhenUnknown(t *testing.T) {
	keys := func(c Chat) map[string]any {
		t.Helper()
		b, err := json.Marshal(c)
		if err != nil {
			t.Fatal(err)
		}
		var m map[string]any
		if err := json.Unmarshal(b, &m); err != nil {
			t.Fatal(err)
		}
		return m
	}
	m := keys(Chat{ID: phoneChat, Kind: "single"})
	if v, ok := m["archived"]; ok {
		t.Fatalf("an unknown archived state was sent as %v; it must be left out", v)
	}
	if v, ok := keys(Chat{ID: phoneChat, Kind: "single", Archived: ptr(true)})["archived"]; !ok || v != true {
		t.Fatalf("archived true was sent as %v (%v)", v, ok)
	}
	if v, ok := keys(Chat{ID: phoneChat, Kind: "single", Archived: ptr(false)})["archived"]; !ok || v != false {
		t.Fatalf("archived false was sent as %v (%v)", v, ok)
	}
}

func TestSchema13UpgradesWithArchivedUnknown(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(dir, testKey)
	if err != nil {
		t.Fatal(err)
	}
	put(t, s, text(phoneChat, "3EB0A0003", base, "one"))
	put(t, s, text(otherChat, "3EB0A0004", base+1000, "two"))
	put(t, s, mine(groupChat, "3EB0A0005", base+2000, "three"))
	if err := s.PutChat(net, ChatInfo{ID: phoneChat, Muted: ptr(true), Title: ptr("Invented")}); err != nil {
		t.Fatal(err)
	}
	// A schema-13 store: no archived column.
	for _, q := range []string{
		`ALTER TABLE chats DROP COLUMN archived`,
		`UPDATE meta SET value = '13' WHERE key = 'schema'`,
	} {
		if _, err := s.db.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	s.Close()

	s, err = Open(dir, testKey)
	if err != nil {
		t.Fatalf("reopening a schema-13 store: %v", err)
	}
	defer s.Close()
	var version string
	if err := s.db.QueryRow(`SELECT value FROM meta WHERE key = 'schema'`).Scan(&version); err != nil || version != "14" {
		t.Fatalf("schema after the upgrade = %q (%v), want 14", version, err)
	}
	p, err := s.Chats(net, 0, "", 50)
	if err != nil {
		t.Fatal(err)
	}
	if len(p.Items) != 3 {
		t.Fatalf("the upgrade kept %d chats, want 3", len(p.Items))
	}
	for _, c := range p.Items {
		if c.Archived != nil {
			t.Errorf("an upgraded chat reads archived %v, want unknown", *c.Archived)
		}
	}
	var nulls int
	if err := s.db.QueryRow(`SELECT count(*) FROM chats WHERE archived IS NULL`).Scan(&nulls); err != nil || nulls != 3 {
		t.Fatalf("%d upgraded rows hold NULL (%v), want 3", nulls, err)
	}
	if c := chatOf(t, s, phoneChat); !c.Muted || c.Title != "Invented" || len(all(t, s, phoneChat)) != 1 {
		t.Fatalf("the upgrade changed a chat: %+v", c)
	}
	// The upgraded store takes the flag.
	if err := s.PutChat(net, ChatInfo{ID: otherChat, Archived: ptr(true)}); err != nil {
		t.Fatal(err)
	}
	if got := chatOf(t, s, otherChat).Archived; got == nil || !*got {
		t.Fatalf("after the upgrade archived = %v, want true", got)
	}
}

func TestArchivedUnknownListsOnlyChatsNotYetHeard(t *testing.T) {
	s := openTest(t)
	put(t, s, text(phoneChat, "3EB0A0006", base, "one"))
	put(t, s, text(otherChat, "3EB0A0007", base+1000, "two"))
	put(t, s, text(groupChat, "3EB0A0008", base+2000, "three"))
	if err := s.PutChat(net, ChatInfo{ID: otherChat, Archived: ptr(false)}); err != nil {
		t.Fatal(err)
	}
	if err := s.PutChat("messenger", ChatInfo{ID: "1000001", LastActivityMs: base}); err != nil {
		t.Fatal(err)
	}
	got, err := s.ArchivedUnknown(net)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0] != phoneChat || got[1] != groupChat {
		t.Fatalf("ArchivedUnknown = %v, want the first chat and the group only", got)
	}
}

func TestArchivedFillOnlyNeverOverwritesAKnownState(t *testing.T) {
	s := openTest(t)
	put(t, s, text(phoneChat, "3EB0A0009", base, "one"))
	// Unknown: a fill-only write fills it.
	if err := s.PutChat(net, ChatInfo{ID: phoneChat, Archived: ptr(true), ArchivedFillOnly: true}); err != nil {
		t.Fatal(err)
	}
	if got := archivedOf(t, s, phoneChat); got == nil || !*got {
		t.Fatalf("a fill-only write to an unknown state gave %v, want true", got)
	}
	// Known: a fill-only write leaves it, whichever way it points.
	if err := s.PutChat(net, ChatInfo{ID: phoneChat, Archived: ptr(false)}); err != nil {
		t.Fatal(err)
	}
	if err := s.PutChat(net, ChatInfo{ID: phoneChat, Archived: ptr(true), ArchivedFillOnly: true, Title: ptr("Invented")}); err != nil {
		t.Fatal(err)
	}
	if got := archivedOf(t, s, phoneChat); got == nil || *got {
		t.Fatalf("a fill-only write overwrote a known state: %v, want false", got)
	}
	if c := chatOf(t, s, phoneChat); c.Title != "Invented" {
		t.Fatalf("the rest of a fill-only write was dropped: title %q", c.Title)
	}
	// A new chat made by a fill-only write holds it.
	if err := s.PutChat(net, ChatInfo{ID: otherChat, Archived: ptr(true), ArchivedFillOnly: true, LastActivityMs: base}); err != nil {
		t.Fatal(err)
	}
	if got := archivedOf(t, s, otherChat); got == nil || !*got {
		t.Fatalf("a new chat made by a fill-only write reads %v", got)
	}
}

func TestAMergeKeepsTheArchivedState(t *testing.T) {
	s := openTest(t)
	// The chat merged in knows its state; the target does not.
	put(t, s, text(lidChat, "3EB0A0010", base, "one"))
	put(t, s, text(phoneChat, "3EB0A0011", base+1000, "two"))
	if err := s.PutChat(net, ChatInfo{ID: lidChat, Archived: ptr(true)}); err != nil {
		t.Fatal(err)
	}
	if err := s.Alias(net, lidChat, phoneChat); err != nil {
		t.Fatal(err)
	}
	if got := archivedOf(t, s, phoneChat); got == nil || !*got {
		t.Fatalf("after a merge into an unknown chat archived = %v, want true", got)
	}
	// The target's own state wins over the merged chat's.
	put(t, s, text(groupChat, "3EB0A0012", base+2000, "three"))
	if err := s.PutChat(net, ChatInfo{ID: groupChat, Archived: ptr(true)}); err != nil {
		t.Fatal(err)
	}
	if err := s.PutChat(net, ChatInfo{ID: otherChat, Archived: ptr(false), LastActivityMs: base}); err != nil {
		t.Fatal(err)
	}
	if err := s.Alias(net, groupChat, otherChat); err != nil {
		t.Fatal(err)
	}
	if got := archivedOf(t, s, otherChat); got == nil || *got {
		t.Fatalf("after a merge the target's own state was lost: %v, want false", got)
	}
}
