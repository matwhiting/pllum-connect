package whatsapp

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"go.mau.fi/whatsmeow"
	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/types"
)

// A new group's create, asked once (I1 of the phase 4 review). Every
// number, LID, token and name here is invented.
//
// whatsmeow's own CreateGroup (group.go, at the pinned
// v0.0.0-20261116172437-19d61352436f) sends its IQ through sendIQ without
// NoRetry, so when the socket drops while the create is outstanding and
// comes back within 5 seconds, retryFrame (request.go) sends the same
// create frame again. A create has no key of its own, so that could make a
// second group. createGroupOnce builds the request CreateGroup builds for a
// name and members (nothing else is ever set) and sends it through
// DangerousInternals().SendIQ with NoRetry: a cut connection is then the
// library's DisconnectedError, never a second frame.

// fakeGroupIQ stands in for whatsmeow's internals: it keeps every IQ and
// answers with answer or err.
type fakeGroupIQ struct {
	queries []whatsmeow.DangerousInfoQuery
	answer  *waBinary.Node
	err     error
	tokens  map[types.JID][]byte
	pns     map[types.JID]types.JID
	parsed  []waBinary.Node
	tokErr  error
}

func (f *fakeGroupIQ) SendIQ(ctx context.Context, q whatsmeow.DangerousInfoQuery) (*waBinary.Node, error) {
	f.queries = append(f.queries, q)
	return f.answer, f.err
}

func (f *fakeGroupIQ) EnsureTCToken(ctx context.Context, jid types.JID) ([]byte, error) {
	return f.tokens[jid], f.tokErr
}

func (f *fakeGroupIQ) GetPNForLID(ctx context.Context, lid types.JID) (types.JID, error) {
	return f.pns[lid], nil
}

func (f *fakeGroupIQ) ParseGroupNode(n *waBinary.Node) (*types.GroupInfo, error) {
	f.parsed = append(f.parsed, *n)
	return &types.GroupInfo{JID: madeGroupJID(1)}, nil
}

var inventedToken = []byte("invented-privacy-token")

// createAnswer is WhatsApp's answer: the group made, as a group child.
func createAnswer() *waBinary.Node {
	return &waBinary.Node{Tag: "iq", Attrs: waBinary.Attrs{"type": "result"}, Content: []waBinary.Node{
		{Tag: "group", Attrs: waBinary.Attrs{"id": "120000000000000101"}},
	}}
}

func TestTheCreateIsCreateGroupsRequestAskedOnce(t *testing.T) {
	f := &fakeGroupIQ{
		answer: createAnswer(),
		tokens: map[types.JID][]byte{aliceLID: inventedToken},
		pns:    map[types.JID]types.JID{aliceLID: aliceJID},
	}
	info, err := createGroupOnce(context.Background(), f, groupName, []types.JID{bobJID, aliceLID})
	if err != nil {
		t.Fatalf("createGroupOnce: %v", err)
	}
	if info == nil || info.JID != madeGroupJID(1) {
		t.Errorf("answered %+v, want the parsed group", info)
	}
	if len(f.queries) != 1 {
		t.Fatalf("%d IQs, want one", len(f.queries))
	}
	q := f.queries[0]
	if !q.NoRetry {
		t.Errorf("the create was sent with retries: a reconnect within 5 s would send it again")
	}
	if q.Namespace != "w:g2" || q.Type != whatsmeow.DangerousInfoQueryType("set") || q.To != types.GroupServerJID ||
		q.ID != "" || !q.Target.IsEmpty() || q.SMaxID != "" || q.Timeout != 0 {
		t.Errorf("the IQ is %+v, want CreateGroup's (w:g2 set to g.us, the library's own ID and timeout)", q)
	}
	// CreateGroup's node for a name and members only (group.go
	// CreateGroup): each participant (a LID's carrying its number, read from
	// the device's LID map, and its stored privacy token when held), then
	// member_add_mode all_member_add, ephemeral 0, and join approval off.
	want := []waBinary.Node{{Tag: "create", Attrs: waBinary.Attrs{"subject": groupName}, Content: []waBinary.Node{
		{Tag: "participant", Attrs: waBinary.Attrs{"jid": bobJID}},
		{Tag: "participant", Attrs: waBinary.Attrs{"jid": aliceLID, "phone_number": aliceJID},
			Content: []waBinary.Node{{Tag: "privacy", Content: inventedToken}}},
		{Tag: "member_add_mode", Content: "all_member_add"},
		{Tag: "ephemeral", Attrs: waBinary.Attrs{"expiration": 0}},
		{Tag: "membership_approval_mode", Content: []waBinary.Node{
			{Tag: "group_join", Attrs: waBinary.Attrs{"state": "off"}},
		}},
	}}}
	if !reflect.DeepEqual(q.Content, want) {
		t.Errorf("the IQ's content is\n%#v\nwant CreateGroup's\n%#v", q.Content, want)
	}
	if len(f.parsed) != 1 || f.parsed[0].Tag != "group" {
		t.Errorf("parsed %v, want the answer's group", f.parsed)
	}
}

func TestTheCreatesFailuresComeBackAsTheLibraryGivesThem(t *testing.T) {
	cut := &whatsmeow.DisconnectedError{Action: "info query"}
	f := &fakeGroupIQ{err: cut}
	if _, err := createGroupOnce(context.Background(), f, groupName, []types.JID{bobJID, aliceJID}); !errors.Is(err, cut) {
		t.Errorf("a cut connection gave %v, want the library's DisconnectedError", err)
	}
	if len(f.queries) != 1 {
		t.Errorf("%d IQs, want one: nothing here tries again", len(f.queries))
	}
	// An answer with no group in it can't be read: the library's error.
	f = &fakeGroupIQ{answer: &waBinary.Node{Tag: "iq", Attrs: waBinary.Attrs{"type": "result"}}}
	var missing *whatsmeow.ElementMissingError
	if _, err := createGroupOnce(context.Background(), f, groupName, []types.JID{bobJID, aliceJID}); !errors.As(err, &missing) {
		t.Errorf("an answer naming no group gave %v, want ElementMissingError", err)
	}
	// A token that can't be read stops it before anything is sent.
	f = &fakeGroupIQ{tokErr: errors.New("invented token store failure")}
	if _, err := createGroupOnce(context.Background(), f, groupName, []types.JID{bobJID, aliceJID}); err == nil {
		t.Errorf("a token read failure gave no error")
	}
	if len(f.queries) != 0 {
		t.Errorf("%d IQs after a local failure, want none", len(f.queries))
	}
}

// The real client's create goes through whatsmeow's own SendIQ: a client
// that never connected reads the device (his ID, the tokens) and stops at
// the socket with ErrNotConnected, nothing sent.
func TestTheRealClientsCreateReachesWhatsmeowsSendIQ(t *testing.T) {
	r := newRig(t, true)
	r.start()
	cli := liveClient{newWhatsmeowClient(r.w.device())}
	_, err := cli.CreateGroupOnce(context.Background(), groupName, []types.JID{bobJID, aliceJID})
	if !errors.Is(err, whatsmeow.ErrNotConnected) {
		t.Errorf("a client never connected gave %v, want whatsmeow's ErrNotConnected", err)
	}
}
