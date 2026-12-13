package server

import (
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/matwhiting/pllum-connect/internal/store"
)

// call sends one request for the whatsapp network and waits for its answer,
// skipping events.
func (h *harness) call(id, method string, params map[string]any) map[string]any {
	h.t.Helper()
	p := map[string]any{"network": "whatsapp"}
	for k, v := range params {
		p[k] = v
	}
	b, err := json.Marshal(map[string]any{"id": id, "method": method, "params": p})
	if err != nil {
		h.t.Fatal(err)
	}
	h.send(string(b))
	for {
		m := h.next()
		if m["id"] == id {
			return m
		}
	}
}

func TestTheReadMethodsAnswerOverTheWire(t *testing.T) {
	// Every name, number, ID and text here is invented.
	const chat = "10000000001@s.whatsapp.net"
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
	// Beeper's copy, as a store from before the switch holds it: a placed
	// chat with two copied lines (the first one the network has since
	// delivered, which takes it over) and an unplaced chat.
	if _, err := st.SeedCopied("whatsapp", chat, "bc-1", []store.CopiedLine{
		{BeeperID: "bm-1", SenderID: "bs-1", TimeMs: base + 900, Text: "Lunch on Friday?"},
		{BeeperID: "bm-2", FromMe: true, TimeMs: base + 60_000, Text: "Yes, noon", ReplyToBeeperID: "bm-1",
			Reactions: []store.Reaction{{Emoji: "👍", SenderID: "bs-1"}}},
	}); err != nil {
		t.Fatalf("SeedCopied: %v", err)
	}
	if _, err := st.SeedCopied("whatsapp", "", "bc-2", []store.CopiedLine{{BeeperID: "bm-3", TimeMs: base - 1000, Text: "Old news"}}); err != nil {
		t.Fatalf("SeedCopied: %v", err)
	}
	title, phone := "Alex Example", "+10000000001"
	if err := st.PutChat("whatsapp", store.ChatInfo{ID: chat, Title: &title, Phone: &phone}); err != nil {
		t.Fatalf("PutChat: %v", err)
	}
	if _, err := st.PutMessage("whatsapp", store.Message{ID: "3EB0X0001", ChatID: chat, SenderID: chat,
		TimeMs: base, Text: "Lunch on Friday?", Kind: "text", Source: store.SourceLive}); err != nil {
		t.Fatalf("PutMessage: %v", err)
	}

	r := result(t, h.call("c1", "chats", map[string]any{"sinceMs": 0, "limit": 50}))
	items, _ := r["items"].([]any)
	if len(items) != 2 {
		t.Fatalf("chats = %v", r)
	}
	first, _ := items[0].(map[string]any)
	wantKeys(t, "a chat", first, "id", "kind", "title", "phone", "lastActivityMs", "lastMessageID", "lastFromMe",
		"unread", "muted", "readOnly", "participants", "historyFromMs", "historyComplete")
	if first["id"] != chat || first["lastMessageID"] != "beeper:bm-2" || first["lastFromMe"] != true || first["title"] != "Alex Example" {
		t.Fatalf("the newest chat is %v", first)
	}
	if _, ok := r["cursor"]; ok && r["cursor"] != nil {
		t.Errorf("one page has a cursor: %v", r["cursor"])
	}

	r = result(t, h.call("c2", "chat", map[string]any{"chatID": "unplaced:bc-2"}))
	if c, _ := r["chat"].(map[string]any); c["readOnly"] != true || c["title"] != nil {
		t.Fatalf("the unplaced chat = %v", r)
	}
	r = result(t, h.call("c3", "chat", map[string]any{"chatID": "10000000099@s.whatsapp.net"}))
	if v, ok := r["chat"]; !ok || v != nil {
		t.Fatalf("an unknown chat = %v, want chat: null", r)
	}

	r = result(t, h.call("m1", "messages", map[string]any{"chatID": chat, "limit": 50}))
	msgs, _ := r["items"].([]any)
	if len(msgs) != 2 || r["hasMore"] != false {
		t.Fatalf("messages = %v", r)
	}
	m0, _ := msgs[0].(map[string]any)
	m1, _ := msgs[1].(map[string]any)
	wantKeys(t, "a message", m0, "id", "chatID", "senderID", "senderName", "fromMe", "timeMs", "text", "kind",
		"hidden", "deleted", "edited", "replyTo", "media", "reactions", "seenMs")
	if m0["id"] != "3EB0X0001" || m1["id"] != "beeper:bm-2" || m1["replyTo"] != "3EB0X0001" || m0["seenMs"] != nil {
		t.Fatalf("messages = %v", msgs)
	}
	if rs, _ := m1["reactions"].([]any); len(rs) != 1 {
		t.Fatalf("the reply's reactions = %v", m1["reactions"])
	}

	r = result(t, h.call("s1", "search", map[string]any{"text": "noon", "chatIDs": []string{}, "limit": 10}))
	if found, _ := r["items"].([]any); len(found) != 1 || found[0].(map[string]any)["id"] != "beeper:bm-2" {
		t.Fatalf("search = %v", r)
	}
	r = result(t, h.call("s3", "search", map[string]any{"text": "old news", "chatIDs": []string{}, "limit": 10}))
	if found, _ := r["items"].([]any); len(found) != 1 || found[0].(map[string]any)["chatID"] != "unplaced:bc-2" {
		t.Fatalf("search of the unplaced chat = %v", r)
	}
	r = result(t, h.call("m2", "messages", map[string]any{"chatID": "unplaced:bc-2", "limit": 50}))
	if found, _ := r["items"].([]any); len(found) != 1 || found[0].(map[string]any)["id"] != "beeper:bm-3" {
		t.Fatalf("messages of the unplaced chat = %v", r)
	}
	r = result(t, h.call("s2", "search", map[string]any{"text": nil, "chatIDs": []string{chat}, "fromMe": true, "limit": 10}))
	if found, _ := r["items"].([]any); len(found) != 1 {
		t.Fatalf("his lines = %v", r)
	}

	r = result(t, h.call("f1", "findChats", map[string]any{"query": "alex", "limit": 5}))
	if found, _ := r["items"].([]any); len(found) != 1 {
		t.Fatalf("findChats = %v", r)
	}

	// The Beeper methods are gone: each is an unknown method.
	for i, m := range []string{"import", "beeperChats", "lineIDs", "chatByParticipant"} {
		if k := kindOf(t, h.call(fmt.Sprintf("gone%d", i), m, map[string]any{"beeperIDs": []string{"bm-1"},
			"participantID": "bs-1"})); k != "unknownMethod" {
			t.Errorf("%s = %s, want unknownMethod", m, k)
		}
	}

	r = result(t, h.call("n1", "counts", nil))
	wantKeys(t, "counts", r, "chats", "messages", "imported", "matched", "unplacedChats", "oldestMs", "nearMisses")
	for k, v := range r {
		if _, ok := v.(float64); !ok {
			t.Errorf("counts.%s = %v, not a number", k, v)
		}
	}
	if r["chats"] != float64(2) || r["messages"] != float64(3) || r["imported"] != float64(3) ||
		r["matched"] != float64(1) || r["unplacedChats"] != float64(1) || r["oldestMs"] != float64(base-1000) ||
		r["nearMisses"] != float64(0) {
		t.Fatalf("counts = %v", r)
	}

	// Malformed reads are badRequest.
	for i, bad := range []struct {
		method string
		params map[string]any
	}{
		{"messages", map[string]any{"limit": 10}},
		{"messages", map[string]any{"chatID": chat, "limit": 0}},
		{"messages", map[string]any{"chatID": chat, "limit": 10, "before": "nonsense"}},
		{"chats", map[string]any{"limit": 10, "cursor": "nonsense"}},
		{"chat", map[string]any{}},
		{"findChats", map[string]any{"query": "", "limit": 5}},
	} {
		if k := kindOf(t, h.call(fmt.Sprintf("bad%d", i), bad.method, bad.params)); k != "badRequest" {
			t.Errorf("%s %v = %s, want badRequest", bad.method, bad.params, k)
		}
	}
	if k := kindOf(t, h.call("nf", "messages", map[string]any{"chatID": "10000000099@s.whatsapp.net", "limit": 10})); k != "notFound" {
		t.Errorf("messages of an unknown chat = %s, want notFound", k)
	}
}

func wantKeys(t *testing.T, what string, m map[string]any, keys ...string) {
	t.Helper()
	var got []string
	for k := range m {
		got = append(got, k)
	}
	sort.Strings(got)
	sort.Strings(keys)
	if strings.Join(got, ",") != strings.Join(keys, ",") {
		t.Errorf("%s has %v, want %v", what, got, keys)
	}
}

func TestChatsSendHandleOnlyWhenKnown(t *testing.T) {
	// Every name, ID and handle here is invented.
	const chat = "120000000000000001@g.us"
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
	if err := st.PutChat("whatsapp", store.ChatInfo{ID: chat, Kind: "group", LastActivityMs: 1767225600000, Participants: []store.Participant{
		{ID: "17840000000000001", Name: "Pat Example", Handle: "pllum.test"}, {ID: "17840000000000002", Name: "Sam Example"}}}); err != nil {
		t.Fatalf("PutChat: %v", err)
	}
	r := result(t, h.call("c1", "chats", map[string]any{"sinceMs": 0, "limit": 50}))
	items, _ := r["items"].([]any)
	if len(items) != 1 {
		t.Fatalf("chats = %v", r)
	}
	ps, _ := items[0].(map[string]any)["participants"].([]any)
	if len(ps) != 2 {
		t.Fatalf("participants = %v", ps)
	}
	for i, p := range ps {
		wantKeys(t, fmt.Sprintf("participant %d", i), p.(map[string]any), "id", "name", "phone", "isSelf", "handle")
	}
	if got := ps[0].(map[string]any)["handle"]; got != "pllum.test" {
		t.Errorf("the first participant's handle = %v", got)
	}
	if got, ok := ps[1].(map[string]any)["handle"]; !ok || got != nil {
		t.Errorf("the second participant's handle = %v, want null", got)
	}
	r = result(t, h.call("c2", "chat", map[string]any{"chatID": chat}))
	if p := r["chat"].(map[string]any)["participants"].([]any)[0].(map[string]any); p["handle"] != "pllum.test" {
		t.Errorf("chat's participant = %v", p)
	}
}

func TestMessagesStoreOnlyNeverAsksTheNetwork(t *testing.T) {
	// Every ID and text here is invented.
	ig := newMetaNetwork()
	ig.olderCh = make(chan string, 8)
	sn := &scrollNetwork{metaNetwork: ig}
	h, st := startMetaAs(t, ig, sn, nil)
	const chat = "ig-chat-store-only"
	putLines(t, st, chat, 3)
	if c, ok, err := st.Chat("instagram", chat); err != nil || !ok || c.HistoryComplete {
		t.Fatalf("the chat must be held and not historyComplete: %+v %v %v", c, ok, err)
	}

	// The whole chat, reaching its oldest stored line, and then an older
	// page by cursor: each answered from the store, with nothing asked.
	r := result(t, igCall(h, "s1", "messages", map[string]any{"chatID": chat, "limit": 50, "storeOnly": true}))
	if items, _ := r["items"].([]any); len(items) != 3 || r["hasMore"] != false {
		t.Fatalf("storeOnly messages = %v", r)
	}
	first := result(t, igCall(h, "s2", "messages", map[string]any{"chatID": chat, "limit": 2, "storeOnly": true}))
	r = result(t, igCall(h, "s3", "messages", map[string]any{"chatID": chat, "limit": 2, "storeOnly": true,
		"before": first["oldestCursor"]}))
	if r["hasMore"] != false {
		t.Fatalf("the oldest storeOnly page = %v", r)
	}
	select {
	case got := <-ig.olderCh:
		t.Fatalf("a storeOnly page asked the network for older lines of %q", got)
	case <-time.After(200 * time.Millisecond):
	}
	if n := sn.scrolled.Load(); n != 0 {
		t.Errorf("a storeOnly page told the network it scrolled back %d times", n)
	}

	// storeOnly false is the plain read: it asks.
	result(t, igCall(h, "s4", "messages", map[string]any{"chatID": chat, "limit": 50, "storeOnly": false}))
	select {
	case got := <-ig.olderCh:
		if got != chat {
			t.Fatalf("FetchOlder for %q", got)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("storeOnly false did not ask for older lines at the oldest line")
	}
	if k := kindOf(t, igCall(h, "s5", "messages", map[string]any{"chatID": chat, "limit": 50, "storeOnly": "yes"})); k != "badRequest" {
		t.Errorf("storeOnly as a string = %s, want badRequest", k)
	}
}

func TestChatsCarryArchivedOnlyWhenKnown(t *testing.T) {
	// Every ID here is invented.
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
	yes, no := true, false
	for i, c := range []store.ChatInfo{
		{ID: "10000000001@s.whatsapp.net", Archived: &yes},
		{ID: "10000000002@s.whatsapp.net", Archived: &no},
		{ID: "10000000003@s.whatsapp.net"},
	} {
		c.LastActivityMs = 1767225600000 + int64(i)
		if err := st.PutChat("whatsapp", c); err != nil {
			t.Fatal(err)
		}
	}
	r := result(t, h.call("c1", "chats", map[string]any{"sinceMs": 0, "limit": 50}))
	got := map[string]any{}
	for _, it := range r["items"].([]any) {
		c := it.(map[string]any)
		if v, ok := c["archived"]; ok {
			got[c["id"].(string)] = v
		}
	}
	if len(got) != 2 || got["10000000001@s.whatsapp.net"] != true || got["10000000002@s.whatsapp.net"] != false {
		t.Fatalf("archived on the wire = %v; want true, false, and the unknown chat without the key", got)
	}
	c := result(t, h.call("c2", "chat", map[string]any{"chatID": "10000000001@s.whatsapp.net"}))["chat"].(map[string]any)
	if c["archived"] != true {
		t.Errorf("chat's archived = %v, want true", c["archived"])
	}
}
