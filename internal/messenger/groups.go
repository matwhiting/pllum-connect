package messenger

import (
	"context"

	"github.com/matwhiting/pllum-connect/internal/network"
)

// Groups. GroupWith finds the group the store holds with exactly these
// people and him, each by their FBID (the participant ID the store gives
// them), from the store only: it asks Meta nothing and needs no flag, so a
// send into it by its chat ID reuses a group he already has. It finds only
// a group whose members the store holds: an unencrypted group's, as the
// listings name them. An encrypted group ("<id>@g.us") is stored with no
// members when its first line makes it (encryptedChatFor), so until a
// listing names its people it is never found, and the answer is none,
// never another group. A send to several people (SendToGroup) and new
// groups, which are not end-to-end encrypted, are newgroup.go's, only with
// --new-groups messenger.

var _ network.GroupFinder = (*Messenger)(nil)

// GroupWith is the newest writable group the store holds whose members
// other than him are exactly these people, by FBID. A member by number,
// one not a positive decimal FBID, or one who is him, is a bad request.
func (m *Messenger) GroupWith(ctx context.Context, members []network.Recipient) (string, bool, error) {
	m.mu.Lock()
	self := m.fbid
	m.mu.Unlock()
	ids := make([][]string, len(members))
	for i, r := range members {
		fbid, err := personFBID(r)
		if err != nil {
			return "", false, err
		}
		if fbid == self {
			return "", false, errBadRequest
		}
		ids[i] = []string{keyID(fbid)}
	}
	return m.st.GroupWith(Name, ids)
}
