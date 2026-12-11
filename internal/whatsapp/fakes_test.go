package whatsapp

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sort"
	"sync"
	"testing"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/appstate"
	"go.mau.fi/whatsmeow/proto/waAdv"
	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waHistorySync"
	"go.mau.fi/whatsmeow/proto/waWeb"
	wastore "go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/store/sqlstore"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
	"google.golang.org/protobuf/proto"

	"github.com/matwhiting/pllum-connect/internal/network"
	"github.com/matwhiting/pllum-connect/internal/store"
	"github.com/matwhiting/pllum-connect/internal/testkit"
)

// Every name, number, JID, ID and text in these tests is invented.

// testKey is an invented store key.
var testKey = func() (k [32]byte) {
	for i := range k {
		k[i] = byte(0x40 + i)
	}
	return k
}()

var (
	selfJID   = types.NewJID("10000000099", types.DefaultUserServer)
	selfLID   = types.NewJID("100000000000099", types.HiddenUserServer)
	aliceJID  = types.NewJID("10000000001", types.DefaultUserServer)
	aliceLID  = types.NewJID("100000000000001", types.HiddenUserServer)
	bobJID    = types.NewJID("10000000002", types.DefaultUserServer)
	groupJID  = types.NewJID("120000000000000001", types.GroupServer)
	listJID   = types.NewJID("1700000001", types.BroadcastServer)
	newsJID   = types.NewJID("120000000000000009", types.NewsletterServer)
	botJID    = types.NewJID("867051314767696", types.BotServer)
	statusJID = types.StatusBroadcastJID
)

// base is an invented moment, a whole second: 2026-01-01T00:00:00Z.
const base int64 = 1767225600000

// fakeClient stands in for whatsmeow's client: the adapter's events are
// dispatched to it by the test, and nothing reaches the network.
type fakeClient struct {
	mu          sync.Mutex
	dev         *wastore.Device
	parser      *whatsmeow.Client // a real client that never connects, for ParseWebMessage
	handlers    []whatsmeow.EventHandlerWithSuccessStatus
	qr          chan whatsmeow.QRChannelItem
	qrCtx       context.Context
	connects    int
	disconnects int
	connected   bool
	connectErr  error
	downloads   int
	history     map[string]*waHistorySync.HistorySync // by the notification's direct path
	block       chan struct{}                         // when set, a download waits for it or its context
	downloadErr error                                 // when set, every download fails with it
	receipts    []string                              // protocol receipts sent: "<type> <id>"
	onReceipt   func()                                // runs as a protocol receipt is sent

	// The writer's half (waWriter).
	idN         int
	sent        []sentMessage
	sendErr     error         // when set, SendMessage fails with it
	sendBlock   chan struct{} // when set, SendMessage waits for it or its context
	onSend      func(sentMessage)
	sendReturns int
	uploads     []upload
	marks       []markRead
	patches     []appstate.PatchInfo
	files       map[string][]byte // downloads by direct path
	fetches     []string          // direct paths asked for
	retries     []string          // media retry receipts: message IDs
	onRetry     func(info *types.MessageInfo, mediaKey []byte)
	logouts     int
	uploadErr   error // when set, Upload fails with it
	logoutErr   error // when set, Logout fails with it (after deleting, for whatsmeow's store-delete failure)
	appStateErr error // when set, SendAppState fails with it

	// IsOnWhatsApp: the numbers (digits) on WhatsApp, and every call's numbers.
	onWhatsApp map[string]bool
	checks     [][]string
	canonical  map[string]string // digits asked → the digits WhatsApp answers, when they differ
	checkErr   error             // when set, IsOnWhatsApp fails with it
	checkBlock chan struct{}     // when set, IsOnWhatsApp waits for it or its context

	// CreateGroupOnce: every request, and how it answers. A group made is
	// madeGroupJID(n) for the n-th group; each member is answered as asked
	// (by number, or as the LID answerLID gives for their digits), with the
	// error refuseAdd gives for their digits, and him as its superadmin.
	creates     []whatsmeow.ReqCreateGroup
	createErr   error         // when set, CreateGroupOnce fails with it
	createBlock chan struct{} // when set, CreateGroupOnce waits for it or its context
	refuseAdd   map[string]int
	answerLID   map[string]types.JID
}

type sentMessage struct {
	to  types.JID
	msg *waE2E.Message
	id  string
}

type upload struct {
	data []byte
	kind whatsmeow.MediaType
}

type markRead struct {
	ids          []string
	chat, sender types.JID
}

func newFakeClient(dev *wastore.Device) *fakeClient {
	return &fakeClient{
		dev:     dev,
		parser:  whatsmeow.NewClient(dev, waLog.Noop),
		history: map[string]*waHistorySync.HistorySync{},
		files:   map[string][]byte{},
	}
}

// IsOnWhatsApp answers from onWhatsApp, keeping each call's numbers.
func (f *fakeClient) IsOnWhatsApp(ctx context.Context, phones []string) ([]types.IsOnWhatsAppResponse, error) {
	f.mu.Lock()
	f.checks = append(f.checks, append([]string(nil), phones...))
	block := f.checkBlock
	f.mu.Unlock()
	if block != nil {
		select {
		case <-block:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.checkErr != nil {
		return nil, f.checkErr
	}
	var out []types.IsOnWhatsAppResponse
	for _, p := range phones {
		digits := p
		if len(digits) > 0 && digits[0] == '+' {
			digits = digits[1:]
		}
		if c, ok := f.canonical[digits]; ok {
			digits = c
		}
		out = append(out, types.IsOnWhatsAppResponse{Query: p, JID: types.NewJID(digits, types.DefaultUserServer), IsIn: f.onWhatsApp[digits]})
	}
	return out, nil
}

// checksMade are the IsOnWhatsApp calls so far, each call's numbers.
func (f *fakeClient) checksMade() [][]string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([][]string(nil), f.checks...)
}

// BuildReaction is whatsmeow's own, from a client that never connects.
func (f *fakeClient) BuildReaction(chat, sender types.JID, id types.MessageID, reaction string) *waE2E.Message {
	return f.parser.BuildReaction(chat, sender, id, reaction)
}

// GenerateMessageID makes invented IDs in turn.
func (f *fakeClient) GenerateMessageID() types.MessageID {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.idN++
	return fmt.Sprintf("3EB0F%016d", f.idN)
}

// SendMessage keeps what was sent, then waits, fails or is acknowledged at
// base plus a minute.
func (f *fakeClient) SendMessage(ctx context.Context, to types.JID, m *waE2E.Message, extra ...whatsmeow.SendRequestExtra) (whatsmeow.SendResponse, error) {
	sm := sentMessage{to: to, msg: proto.Clone(m).(*waE2E.Message)}
	if len(extra) == 1 {
		sm.id = extra[0].ID
	}
	f.mu.Lock()
	f.sent = append(f.sent, sm)
	on, block := f.onSend, f.sendBlock
	f.mu.Unlock()
	if on != nil {
		on(sm)
	}
	defer func() {
		f.mu.Lock()
		f.sendReturns++
		f.mu.Unlock()
	}()
	if block != nil {
		select {
		case <-block:
		case <-ctx.Done():
			return whatsmeow.SendResponse{}, ctx.Err()
		}
	}
	f.mu.Lock()
	err := f.sendErr
	f.mu.Unlock()
	if err != nil {
		return whatsmeow.SendResponse{}, err
	}
	return whatsmeow.SendResponse{ID: sm.id, Timestamp: time.UnixMilli(base + 60_000)}, nil
}

func (f *fakeClient) Upload(ctx context.Context, data []byte, kind whatsmeow.MediaType) (whatsmeow.UploadResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.uploadErr != nil {
		return whatsmeow.UploadResponse{}, f.uploadErr
	}
	f.uploads = append(f.uploads, upload{data: data, kind: kind})
	n := len(f.uploads)
	return whatsmeow.UploadResponse{
		URL: fmt.Sprintf("https://invented.example/u/%d", n), DirectPath: fmt.Sprintf("/v/up-%d", n),
		MediaKey: []byte("invented-media-key-32-bytes-long"), FileSHA256: []byte("sha"), FileEncSHA256: []byte("enc"),
		FileLength: uint64(len(data)),
	}, nil
}

func (f *fakeClient) MarkRead(ctx context.Context, ids []types.MessageID, ts time.Time, chat, sender types.JID, extra ...types.ReceiptType) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.marks = append(f.marks, markRead{ids: append([]string(nil), ids...), chat: chat, sender: sender})
	return nil
}

func (f *fakeClient) SendAppState(ctx context.Context, patch appstate.PatchInfo) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.patches = append(f.patches, patch)
	return f.appStateErr
}

// Download gives the file filed under the part's direct path, else 404.
func (f *fakeClient) Download(ctx context.Context, m whatsmeow.DownloadableMessage) ([]byte, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.fetches = append(f.fetches, m.GetDirectPath())
	if b, ok := f.files[m.GetDirectPath()]; ok {
		return append([]byte(nil), b...), nil
	}
	return nil, whatsmeow.ErrMediaDownloadFailedWith404
}

func (f *fakeClient) SendMediaRetryReceipt(ctx context.Context, info *types.MessageInfo, mediaKey []byte) error {
	f.mu.Lock()
	f.retries = append(f.retries, info.ID)
	on := f.onRetry
	f.mu.Unlock()
	if on != nil {
		on(info, mediaKey)
	}
	return nil
}

// Logout does what whatsmeow's does once WhatsApp agrees: disconnect and
// delete the device.
func (f *fakeClient) Logout(ctx context.Context) error {
	f.mu.Lock()
	f.logouts++
	f.connected = false
	err := f.logoutErr
	f.mu.Unlock()
	if err != nil {
		return err
	}
	return f.dev.Delete(ctx)
}

// madeGroupJID is the n-th group the fake makes (from 1).
func madeGroupJID(n int) types.JID {
	return types.NewJID(fmt.Sprintf("1200000000000001%02d", n), types.GroupServer)
}

// CreateGroupOnce keeps the request (as CreateGroup's name and
// participants), then waits, fails or makes the group.
func (f *fakeClient) CreateGroupOnce(ctx context.Context, name string, participants []types.JID) (*types.GroupInfo, error) {
	req := whatsmeow.ReqCreateGroup{Name: name, Participants: participants}
	kept := req
	kept.Participants = append([]types.JID(nil), req.Participants...)
	f.mu.Lock()
	f.creates = append(f.creates, kept)
	n, block := len(f.creates), f.createBlock
	f.mu.Unlock()
	if block != nil {
		select {
		case <-block:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.createErr != nil {
		return nil, f.createErr
	}
	info := &types.GroupInfo{JID: madeGroupJID(n), GroupName: types.GroupName{Name: req.Name}}
	info.Participants = append(info.Participants, types.GroupParticipant{JID: selfLID, LID: selfLID, PhoneNumber: selfJID,
		IsAdmin: true, IsSuperAdmin: true})
	for _, p := range req.Participants {
		gp := types.GroupParticipant{JID: p, PhoneNumber: p, Error: f.refuseAdd[p.User]}
		if lid, ok := f.answerLID[p.User]; ok {
			gp.JID, gp.LID = lid, lid
		}
		info.Participants = append(info.Participants, gp)
	}
	return info, nil
}

// createsMade are the CreateGroupOnce requests so far.
func (f *fakeClient) createsMade() []whatsmeow.ReqCreateGroup {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]whatsmeow.ReqCreateGroup(nil), f.creates...)
}

// writes is everything the fake was asked to write, as one count.
func (f *fakeClient) writes() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.sent) + len(f.uploads) + len(f.marks) + len(f.patches) + len(f.retries) + f.logouts + len(f.creates)
}

// with runs fn under the fake's lock, to set what it does next.
func (f *fakeClient) with(fn func()) {
	f.mu.Lock()
	defer f.mu.Unlock()
	fn()
}

func (f *fakeClient) uploadList() []upload {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]upload(nil), f.uploads...)
}

func (f *fakeClient) sentMessages() []sentMessage {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]sentMessage(nil), f.sent...)
}

func (f *fakeClient) AddEventHandlerWithSuccessStatus(h whatsmeow.EventHandlerWithSuccessStatus) uint32 {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.handlers = append(f.handlers, h)
	return uint32(len(f.handlers))
}

func (f *fakeClient) GetQRChannel(ctx context.Context) (<-chan whatsmeow.QRChannelItem, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.dev.ID != nil {
		return nil, whatsmeow.ErrQRStoreContainsID
	}
	f.qr = make(chan whatsmeow.QRChannelItem, 8)
	f.qrCtx = ctx
	return f.qr, nil
}

func (f *fakeClient) Connect() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.connects++
	if f.connectErr != nil {
		return f.connectErr
	}
	f.connected = true
	return nil
}

func (f *fakeClient) Disconnect() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.disconnects++
	f.connected = false
}

func (f *fakeClient) IsConnected() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.connected
}

// DownloadHistorySync gives the history the test filed under the
// notification's direct path, and (as whatsmeow does with synchronous
// storage) keeps its number–LID mappings and push names in the device store.
func (f *fakeClient) DownloadHistorySync(ctx context.Context, notif *waE2E.HistorySyncNotification, synchronousStorage bool) (*waHistorySync.HistorySync, error) {
	f.mu.Lock()
	f.downloads++
	block := f.block
	hs := f.history[notif.GetDirectPath()]
	f.mu.Unlock()
	if block != nil {
		select {
		case <-block:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	f.mu.Lock()
	failWith := f.downloadErr
	f.mu.Unlock()
	if failWith != nil {
		return nil, failWith
	}
	if hs == nil {
		return nil, whatsmeow.ErrMediaDownloadFailedWith404
	}
	if synchronousStorage {
		for _, m := range hs.GetPhoneNumberToLidMappings() {
			pn, _ := types.ParseJID(m.GetPnJID())
			lid, _ := types.ParseJID(m.GetLidJID())
			_ = f.dev.LIDs.PutLIDMapping(ctx, lid, pn)
		}
		for _, p := range hs.GetPushnames() {
			jid, _ := types.ParseJID(p.GetID())
			_, _, _ = f.dev.Contacts.PutPushName(ctx, jid, p.GetPushname())
		}
	}
	return proto.Clone(hs).(*waHistorySync.HistorySync), nil
}

func (f *fakeClient) SendProtocolMessageReceipt(ctx context.Context, id types.MessageID, msgType types.ReceiptType) error {
	f.mu.Lock()
	on := f.onReceipt
	f.mu.Unlock()
	if on != nil {
		on()
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.receipts = append(f.receipts, string(msgType)+" "+id)
	return nil
}

func (f *fakeClient) setDownloadErr(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.downloadErr = err
}

func (f *fakeClient) sentReceipts() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.receipts...)
}

func (f *fakeClient) ParseWebMessage(chat types.JID, webMsg *waWeb.WebMessageInfo) (*events.Message, error) {
	return f.parser.ParseWebMessage(chat, webMsg)
}

// deliver hands an encrypted message stanza to the adapter the way whatsmeow
// does with EnableDecryptedEventBuffer (message.go bufferedDecrypt and
// decryptMessages), using the real device store's event buffer: the first
// copy is "decrypted" (its plaintext kept in the buffer, as the session
// moves on), a redelivery replays the kept plaintext, and once the handlers
// succeed the plaintext is cleared, so a later copy is acked unhandled. It
// reports whether whatsmeow would ack the stanza.
func (f *fakeClient) deliver(hash [32]byte, evt *events.Message) (acked bool, err error) {
	ctx := context.Background()
	buf, err := f.dev.EventBuffer.GetBufferedEvent(ctx, hash)
	if err != nil {
		return false, err
	}
	if buf != nil && buf.Plaintext == nil {
		return true, nil // ErrEventAlreadyProcessed: acked, not dispatched
	}
	var plaintext []byte
	if buf != nil {
		plaintext = buf.Plaintext
	} else {
		if plaintext, err = proto.Marshal(evt.RawMessage); err != nil {
			return false, err
		}
		if err := f.dev.EventBuffer.DoDecryptionTxn(ctx, func(ctx context.Context) error {
			return f.dev.EventBuffer.PutBufferedEvent(ctx, hash, plaintext, evt.Info.Timestamp)
		}); err != nil {
			return false, err
		}
	}
	var m waE2E.Message
	if err := proto.Unmarshal(plaintext, &m); err != nil {
		return false, err
	}
	again := &events.Message{Info: evt.Info, RawMessage: &m}
	if !f.dispatch(again.UnwrapRaw()) {
		return false, nil // handler failed: no ack, the plaintext stays
	}
	return true, f.dev.EventBuffer.ClearBufferedEventPlaintext(ctx, hash)
}

// dispatch hands evt to the adapter as whatsmeow would, and reports whether
// every handler said it was handled (whatsmeow acks only then).
func (f *fakeClient) dispatch(evt any) bool {
	f.mu.Lock()
	hs := append([]whatsmeow.EventHandlerWithSuccessStatus(nil), f.handlers...)
	f.mu.Unlock()
	ok := true
	for _, h := range hs {
		ok = h(evt) && ok
	}
	return ok
}

func (f *fakeClient) counts() (connects, disconnects, downloads int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.connects, f.disconnects, f.downloads
}

// fakeClock runs timers only when the test moves it on, in order.
type fakeClock = testkit.Clock

func newFakeClock() *fakeClock { return testkit.NewOrderedClock(time.UnixMilli(base + 86_400_000)) }

// eventLog keeps every event the adapter emits.
type eventLog = testkit.Events

// rig is one adapter over a temporary store, with fake clients and a fake
// clock.
type rig struct {
	t       *testing.T
	dir     string
	st      *store.Store
	w       *WhatsApp
	clock   *fakeClock
	log     *eventLog
	mu      sync.Mutex
	clients []*fakeClient
	onMake  func(*fakeClient)
	groups  bool // each adapter made starts new groups (WithNewGroups)
}

// newRig makes an adapter; paired puts a linked device (selfJID) in the
// device database first, as a link in an earlier run would have.
func newRig(t *testing.T, paired bool) *rig {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "connect")
	st, err := store.Open(dir, testKey)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { st.Close() })
	if paired {
		pairDevice(t, dir)
	}
	r := &rig{t: t, dir: dir, st: st}
	r.fresh()
	return r
}

// fresh makes a new adapter on the rig's store and folder, as a restart does.
func (r *rig) fresh() {
	r.clock = newFakeClock()
	r.log = &eventLog{}
	w := New(r.st, r.dir, testKey, network.Emit(r.log.Emit).For("whatsapp"))
	w.clock = r.clock
	if r.groups {
		w.WithNewGroups()
	}
	w.newClient = func(dev *wastore.Device) waClient {
		fc := newFakeClient(dev)
		r.mu.Lock()
		r.clients = append(r.clients, fc)
		on := r.onMake
		r.mu.Unlock()
		if on != nil {
			on(fc)
		}
		return fc
	}
	r.w = w
	r.t.Cleanup(w.Stop)
}

// restart stops the adapter and starts a new one on the same store.
func (r *rig) restart() {
	r.w.Stop()
	r.mu.Lock()
	r.clients = nil
	r.mu.Unlock()
	r.fresh()
	r.start()
}

func (r *rig) start() {
	r.t.Helper()
	if err := r.w.Start(context.Background()); err != nil {
		r.t.Fatalf("Start: %v", err)
	}
}

// client is the newest fake client the adapter made.
func (r *rig) client() *fakeClient {
	r.t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.clients) == 0 {
		r.t.Fatalf("the adapter made no client")
	}
	return r.clients[len(r.clients)-1]
}

// live starts a paired adapter and brings it to live.
func (r *rig) live() *fakeClient {
	r.t.Helper()
	r.start()
	c := r.client()
	c.dispatch(&events.Connected{})
	c.dispatch(&events.OfflineSyncCompleted{})
	return c
}

// send dispatches evt and fails the test if the adapter did not handle it.
func (r *rig) send(evt any) {
	r.t.Helper()
	if !r.client().dispatch(evt) {
		r.t.Fatalf("the adapter did not handle a %T", evt)
	}
}

func (r *rig) messages(chatID string) []store.Message {
	r.t.Helper()
	page, err := r.st.Messages("whatsapp", chatID, "", 200)
	if err != nil {
		r.t.Fatalf("Messages: %v", err)
	}
	return page.Items
}

func (r *rig) message(chatID, id string) store.Message {
	r.t.Helper()
	for _, m := range r.messages(chatID) {
		if m.ID == id {
			return m
		}
	}
	r.t.Fatalf("no line %s in the chat", id)
	return store.Message{}
}

func (r *rig) chat(chatID string) store.Chat {
	r.t.Helper()
	c, ok, err := r.st.Chat("whatsapp", chatID)
	if err != nil || !ok {
		r.t.Fatalf("Chat: ok %v, err %v", ok, err)
	}
	return c
}

func (r *rig) chatIDs() []string {
	r.t.Helper()
	page, err := r.st.Chats("whatsapp", 0, "", 200)
	if err != nil {
		r.t.Fatal(err)
	}
	var ids []string
	for _, c := range page.Items {
		ids = append(ids, c.ID)
	}
	sort.Strings(ids)
	return ids
}

// pairDevice saves a linked device in <dir>/whatsapp/device.db. Pairing gives
// a device its signed identity; invented bytes stand in.
func pairDevice(t *testing.T, dir string) {
	t.Helper()
	ctx := context.Background()
	db, err := store.OpenDevice(filepath.Join(dir, "whatsapp", "device.db"), testKey)
	if err != nil {
		t.Fatalf("OpenDevice: %v", err)
	}
	defer db.Close()
	c := sqlstore.NewWithDB(db, "sqlite3", waLog.Noop)
	if err := c.Upgrade(ctx); err != nil {
		t.Fatalf("Upgrade: %v", err)
	}
	dev := c.NewDevice()
	linkDevice(t, dev)
}

// linkDevice gives dev the identity pairing would, and saves it.
func linkDevice(t *testing.T, dev *wastore.Device) {
	t.Helper()
	jid := selfJID
	jid.Device = 7
	dev.ID = &jid
	dev.LID = types.NewADJID(selfLID.User, 0, 7)
	dev.LID.Server = types.HiddenUserServer
	dev.Account = &waAdv.ADVSignedDeviceIdentity{
		Details:             []byte("invented-details"),
		AccountSignatureKey: make([]byte, 32),
		AccountSignature:    make([]byte, 64),
		DeviceSignature:     make([]byte, 64),
	}
	if err := dev.Save(context.Background()); err != nil {
		t.Fatalf("saving the device: %v", err)
	}
}

// eventually waits for cond (testkit.Eventually).
func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	testkit.Eventually(t, what, cond)
}

// msg builds a message event as whatsmeow dispatches it.
func msg(chat, sender types.JID, id string, ms int64, fromMe bool, m *waE2E.Message) *events.Message {
	evt := &events.Message{
		Info: types.MessageInfo{
			MessageSource: types.MessageSource{
				Chat:     chat,
				Sender:   sender,
				IsFromMe: fromMe,
				IsGroup:  chat.Server == types.GroupServer,
			},
			ID:        id,
			Timestamp: time.UnixMilli(ms),
		},
		RawMessage: m,
	}
	return evt.UnwrapRaw()
}

// textFrom is an incoming text from sender in chat.
func textFrom(chat, sender types.JID, id string, ms int64, body string) *events.Message {
	return msg(chat, sender, id, ms, false, &waE2E.Message{Conversation: proto.String(body)})
}

// textMine is a text he sent from his phone.
func textMine(chat types.JID, id string, ms int64, body string) *events.Message {
	return msg(chat, selfJID, id, ms, true, &waE2E.Message{Conversation: proto.String(body)})
}

// webMsg is one history message as the phone sends it.
func webMsg(chat, sender types.JID, id string, ms int64, fromMe bool, m *waE2E.Message) *waHistorySync.HistorySyncMsg {
	wm := &waWeb.WebMessageInfo{
		Key:              &waCommon.MessageKey{RemoteJID: proto.String(chat.String()), FromMe: proto.Bool(fromMe), ID: proto.String(id)},
		Message:          m,
		MessageTimestamp: proto.Uint64(uint64(ms / 1000)),
	}
	if chat.Server == types.GroupServer && !fromMe {
		wm.Key.Participant = proto.String(sender.String())
	}
	return &waHistorySync.HistorySyncMsg{Message: wm}
}

// historyNotif is the protocol message that tells of a history blob, filed
// under path in the fake.
func historyNotif(id, path string, ms int64) *events.Message {
	return msg(selfJID, selfJID, id, ms, true, &waE2E.Message{ProtocolMessage: &waE2E.ProtocolMessage{
		Type: waE2E.ProtocolMessage_HISTORY_SYNC_NOTIFICATION.Enum(),
		HistorySyncNotification: &waE2E.HistorySyncNotification{
			DirectPath: proto.String(path),
			SyncType:   waE2E.HistorySyncType_INITIAL_BOOTSTRAP.Enum(),
		},
	}})
}

var errCutOff = errors.New("cut off")
