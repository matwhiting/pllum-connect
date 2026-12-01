package whatsapp

import (
	"context"
	"fmt"

	"go.mau.fi/whatsmeow"
	waBinary "go.mau.fi/whatsmeow/binary"
	wastore "go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
)

// A new group's create, asked once. whatsmeow's CreateGroup (group.go)
// sends its IQ without NoRetry, so a connection that drops while the
// create is outstanding and comes back within 5 seconds has the library
// send the same create frame again (request.go, sendIQ and retryFrame); a
// create has no key of its own, so that could make a second group.
// createGroupOnce builds the request CreateGroup builds for a name and
// members (the only things a new group sets) and sends it through
// DangerousInternals().SendIQ with NoRetry: a cut connection is then the
// library's DisconnectedError, and nothing is sent again.

// groupIQ is what createGroupOnce uses of whatsmeow's internals: one IQ
// (only ever with NoRetry), a member's stored privacy token and a LID's
// number (both read from the device database; nothing is asked), and the
// parse of the group WhatsApp answers with.
type groupIQ interface {
	SendIQ(ctx context.Context, q whatsmeow.DangerousInfoQuery) (*waBinary.Node, error)
	EnsureTCToken(ctx context.Context, jid types.JID) ([]byte, error)
	GetPNForLID(ctx context.Context, lid types.JID) (types.JID, error)
	ParseGroupNode(n *waBinary.Node) (*types.GroupInfo, error)
}

// liveGroupIQ is whatsmeow's own: its internals and the device's LID map.
type liveGroupIQ struct {
	*whatsmeow.DangerousInternalClient
	lids wastore.LIDStore
}

var _ groupIQ = liveGroupIQ{}

func (l liveGroupIQ) GetPNForLID(ctx context.Context, lid types.JID) (types.JID, error) {
	return l.lids.GetPNForLID(ctx, lid)
}

// liveClient is the real client: whatsmeow's, with a new group's create
// asked once.
type liveClient struct{ *whatsmeow.Client }

var _ waClient = liveClient{}

// CreateGroupOnce asks WhatsApp once for a group with this name and these
// members (see the top of this file).
func (c liveClient) CreateGroupOnce(ctx context.Context, name string, participants []types.JID) (*types.GroupInfo, error) {
	return createGroupOnce(ctx, liveGroupIQ{c.DangerousInternals(), c.Store.LIDs}, name, participants)
}

// createGroupOnce is CreateGroup (whatsmeow group.go, at the pinned
// v0.0.0-20261116172437-19d61352436f) for a request with only Name and
// Participants set, its IQ sent with NoRetry. Each participant carries its
// number when it is a LID, and its stored privacy token when one is held;
// then member_add_mode all_member_add, ephemeral 0 and join approval off.
// A failure before the IQ (a LID's number or a token that can't be read)
// sends nothing; every error comes back as the library gives it.
func createGroupOnce(ctx context.Context, iq groupIQ, name string, participants []types.JID) (*types.GroupInfo, error) {
	nodes := make([]waBinary.Node, len(participants), len(participants)+3)
	for i, p := range participants {
		p = p.ToNonAD()
		attrs := waBinary.Attrs{"jid": p}
		if p.Server == types.HiddenUserServer {
			pn, err := iq.GetPNForLID(ctx, p)
			if err != nil {
				return nil, fmt.Errorf("failed to get phone number for participant: %w", err)
			}
			if !pn.IsEmpty() {
				attrs["phone_number"] = pn
			}
		}
		nodes[i] = waBinary.Node{Tag: "participant", Attrs: attrs}
		token, err := iq.EnsureTCToken(ctx, p)
		if err != nil {
			return nil, fmt.Errorf("failed to get privacy token for participant: %w", err)
		}
		if len(token) > 0 {
			nodes[i].Content = []waBinary.Node{{Tag: "privacy", Content: token}}
		}
	}
	nodes = append(nodes,
		waBinary.Node{Tag: "member_add_mode", Content: string(types.GroupMemberAddModeAllMember)},
		waBinary.Node{Tag: "ephemeral", Attrs: waBinary.Attrs{"expiration": 0}},
		waBinary.Node{Tag: "membership_approval_mode", Content: []waBinary.Node{
			{Tag: "group_join", Attrs: waBinary.Attrs{"state": "off"}},
		}},
	)
	attrs := waBinary.Attrs{}
	if name != "" {
		attrs["subject"] = name
	}
	resp, err := iq.SendIQ(ctx, whatsmeow.DangerousInfoQuery{
		Namespace: "w:g2",
		Type:      whatsmeow.DangerousInfoQueryType("set"),
		To:        types.GroupServerJID,
		Content:   []waBinary.Node{{Tag: "create", Attrs: attrs, Content: nodes}},
		NoRetry:   true,
	})
	if err != nil {
		return nil, err
	}
	group, ok := resp.GetOptionalChildByTag("group")
	if !ok {
		return nil, &whatsmeow.ElementMissingError{Tag: "group", In: "response to create group query"}
	}
	return iq.ParseGroupNode(&group)
}
