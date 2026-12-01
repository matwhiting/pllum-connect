package messenger

// Finding his groups' tests. Every ID, name and text here is invented.

import (
	"context"
	"testing"

	"github.com/matwhiting/pllum-connect/internal/network"
	"github.com/matwhiting/pllum-connect/internal/wire"
)

// ginaFBID is, with Frank, a member of groupOne in these tests.
const ginaFBID int64 = 2000088

// Ruling 6: Messenger finds the group he already has with exactly these
// people, by their FBIDs, from the store alone and with no flag, so a send
// into it (by its chat ID) reuses it. It starts no group (Ruling 2).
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
	var n2 network.Network = h.m
	if _, ok := n2.(network.NewGroupSender); ok {
		t.Errorf("Messenger can start a group: its new groups are not made this phase")
	}
}
