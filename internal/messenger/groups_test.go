package messenger

// Finding his groups' tests. Every ID, name and text here is invented.

import (
	"context"
	"testing"

	"github.com/matwhiting/pllum-connect/internal/network"
	"github.com/matwhiting/pllum-connect/internal/store"
	"github.com/matwhiting/pllum-connect/internal/wire"
)

// ginaFBID is, with Frank, a member of groupOne in these tests.
const ginaFBID int64 = 2000088

// Ruling 6: Messenger finds the group he already has with exactly these
// people, by their FBIDs, from the store alone and with no flag, so a send
// into it (by its chat ID) reuses it. Without --new-groups messenger it
// starts no group (newgroup_test.go).
func TestMessengerGroupWithFindsHisGroupAndAsksNothing(t *testing.T) {
	f := newFakeMeta()
	withMembers(f, frankFBID, ginaFBID)
	h := newHarnessOver(t, t.TempDir()+"/connect", f) // no --new-chats, no --new-groups
	h.signIn(t)
	n := len(h.f.requests())
	people := func(fbids ...int64) []network.Recipient {
		var out []network.Recipient
		for _, id := range fbids {
			out = append(out, network.Recipient{UserID: keyID(id)})
		}
		return out
	}
	for _, members := range [][]int64{{frankFBID, ginaFBID}, {ginaFBID, frankFBID}} {
		chat, ok, err := h.m.GroupWith(context.Background(), people(members...))
		if err != nil || !ok || chat != keyID(groupOne) {
			t.Errorf("groupWith %v = %q, %v, %v; want groupOne", members, chat, ok, err)
		}
	}
	for _, members := range [][]int64{{frankFBID, ginaFBID, aliceFBID}, {frankFBID, aliceFBID}} {
		if chat, ok, err := h.m.GroupWith(context.Background(), people(members...)); ok || err != nil {
			t.Errorf("groupWith %v = %q, %v, %v; want none", members, chat, ok, err)
		}
	}
	for name, members := range map[string][]network.Recipient{
		"a phone":     {{UserID: keyID(frankFBID)}, {Phone: "+10000000001"}},
		"him":         people(frankFBID, selfFBID),
		"not an FBID": {{UserID: keyID(frankFBID)}, {UserID: "invented-person"}},
		"a leading 0": {{UserID: keyID(frankFBID)}, {UserID: "0" + keyID(ginaFBID)}},
	} {
		if _, _, err := h.m.GroupWith(context.Background(), members); wire.KindOf(err) != wire.BadRequest {
			t.Errorf("groupWith with %s gave %v, want badRequest", name, err)
		}
	}
	if got := h.f.namesSince(n); len(got) != 0 {
		t.Errorf("groupWith asked %v", got)
	}
	// Without the flags a send to several people is unsupported, asking
	// nothing, even to the people of his group.
	for _, members := range [][]network.Recipient{people(frankFBID, ginaFBID), people(frankFBID, aliceFBID)} {
		o := network.Outgoing{Group: &network.NewGroup{Members: members}, Text: canary + " hello", ClientID: "key-1"}
		if _, _, err := h.m.SendToGroup(context.Background(), o); wire.KindOf(err) != wire.Unsupported {
			t.Errorf("a send to %v without the flags gave %v, want unsupported", members, err)
		}
	}
	if got := h.f.namesSince(n); len(got) != 0 {
		t.Errorf("a send without the flags asked %v", got)
	}
}

// M3: an encrypted group ("<id>@g.us") is stored with no members until a
// listing names them, so groupWith does not find it: it answers none,
// never another group.
func TestMessengerGroupWithNeverFindsAnEncryptedGroupWithoutMembers(t *testing.T) {
	f := newFakeMeta()
	withMembers(f, frankFBID, ginaFBID)
	h := newHarnessOver(t, t.TempDir()+"/connect", f)
	h.signIn(t)
	const enc = "9900000000000077" + groupSuffix
	if err := h.st.PutChat(Name, store.ChatInfo{ID: enc, Kind: "group"}); err != nil {
		t.Fatal(err)
	}
	if c, ok, err := h.st.Chat(Name, enc); err != nil || !ok || len(c.Participants) != 0 {
		t.Fatalf("the encrypted group is %+v, %v, %v; want it held with no members", c, ok, err)
	}
	// Its people (as the network knows them, not the store) find nothing.
	members := []network.Recipient{{UserID: keyID(aliceFBID)}, {UserID: keyID(bobFBID)}}
	if chat, ok, err := h.m.GroupWith(context.Background(), members); ok || err != nil {
		t.Errorf("groupWith Alice and Bob = %q, %v, %v; want none", chat, ok, err)
	}
	// Frank and Gina still find their unencrypted group, not it.
	members = []network.Recipient{{UserID: keyID(frankFBID)}, {UserID: keyID(ginaFBID)}}
	if chat, ok, err := h.m.GroupWith(context.Background(), members); !ok || err != nil || chat != keyID(groupOne) {
		t.Errorf("groupWith Frank and Gina = %q, %v, %v; want groupOne", chat, ok, err)
	}
}
