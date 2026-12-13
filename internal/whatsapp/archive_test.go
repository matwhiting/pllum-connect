package whatsapp

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waHistorySync"
	"go.mau.fi/whatsmeow/proto/waSyncAction"
	wastore "go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"

	"github.com/matwhiting/pllum-connect/internal/store"
)

// The helper reads WhatsApp's archive state and never writes it. Every JID,
// ID and text here is invented.

var bobLID = types.NewJID("100000000000002", types.HiddenUserServer)

// archivedIn reads a held chat's archived flag: nil while unknown.
func (r *rig) archivedIn(chatID string) *bool {
	r.t.Helper()
	return r.chat(chatID).Archived
}

// requests is everything the fake client was asked to do on the network:
// writes, number checks, downloads and receipts.
func (f *fakeClient) requests() int {
	n := f.writes()
	f.mu.Lock()
	defer f.mu.Unlock()
	return n + len(f.checks) + f.downloads + len(f.fetches) + len(f.receipts)
}

func archiveEvent(jid types.JID, archived bool) *events.Archive {
	return &events.Archive{JID: jid, Action: &waSyncAction.ArchiveChatAction{Archived: proto.Bool(archived)}}
}

func TestArchiveEventSetsArchived(t *testing.T) {
	r := newRig(t, true)
	c := r.live()
	r.send(textFrom(aliceJID, aliceJID, "3EB0R1000000000000001", base+1000, "an invented line"))
	if got := r.archivedIn(aliceJID.String()); got != nil {
		t.Fatalf("a chat nobody archived reads archived %v, want unknown", *got)
	}
	r.clock.Advance(time.Hour) // let the line's changed event go
	before := len(r.log.Named("changed"))
	r.send(archiveEvent(aliceJID, true))
	if got := r.archivedIn(aliceJID.String()); got == nil || !*got {
		t.Fatalf("after an archive event archived = %v, want true", show(got))
	}
	r.clock.Advance(time.Hour)
	if len(r.log.Named("changed")) <= before {
		t.Errorf("an archive event did not tell Pllum to re-read")
	}
	// A full sync's archive event counts the same.
	r.send(&events.Archive{JID: aliceJID, FromFullSync: true, Action: &waSyncAction.ArchiveChatAction{Archived: proto.Bool(true)}})
	if got := r.archivedIn(aliceJID.String()); got == nil || !*got {
		t.Fatalf("after a full sync's archive event archived = %v, want true", show(got))
	}
	if n := c.writes(); n != 0 {
		t.Errorf("reading the archive state wrote %d things to WhatsApp", n)
	}
}

func TestUnarchiveEventClearsIt(t *testing.T) {
	r := newRig(t, true)
	c := r.live()
	r.send(textFrom(aliceJID, aliceJID, "3EB0R1000000000000002", base+1000, "an invented line"))
	r.send(archiveEvent(aliceJID, true))
	r.send(archiveEvent(aliceJID, false))
	if got := r.archivedIn(aliceJID.String()); got == nil || *got {
		t.Fatalf("after an unarchive event archived = %v, want false", show(got))
	}
	// Another event about the chat (a mute) leaves it as it is.
	r.send(&events.Mute{JID: aliceJID, Action: &waSyncAction.MuteAction{Muted: proto.Bool(true), MuteEndTimestamp: proto.Int64(-1)}})
	if got := r.archivedIn(aliceJID.String()); got == nil || *got {
		t.Fatalf("a mute changed archived to %v", show(got))
	}
	if n := c.writes(); n != 0 {
		t.Errorf("reading the archive state wrote %d things to WhatsApp", n)
	}
}

func TestArchiveForAChatNotHeldIsIgnored(t *testing.T) {
	r := newRig(t, true)
	r.live()
	r.send(textFrom(aliceJID, aliceJID, "3EB0R1000000000000003", base+1000, "an invented line"))
	r.send(archiveEvent(bobJID, true))
	if ids := r.chatIDs(); len(ids) != 1 || ids[0] != aliceJID.String() {
		t.Fatalf("an archive event for a chat not held made a chat: %v", ids)
	}
	if got := r.archivedIn(aliceJID.String()); got != nil {
		t.Fatalf("another chat's archive event touched this one: %v", *got)
	}
}

func TestHistoryConversationCarriesArchived(t *testing.T) {
	r := newRig(t, true)
	c := r.live()
	line := func(chat types.JID, id string, ms int64) []*waHistorySync.HistorySyncMsg {
		return []*waHistorySync.HistorySyncMsg{
			webMsg(chat, chat, id, ms, false, &waE2E.Message{Conversation: proto.String("an invented line")}),
		}
	}
	c.history["/v/archived"] = &waHistorySync.HistorySync{
		SyncType: waHistorySync.HistorySync_INITIAL_BOOTSTRAP.Enum(),
		Progress: proto.Uint32(10),
		Conversations: []*waHistorySync.Conversation{
			{ID: proto.String(aliceJID.String()), Archived: proto.Bool(true), Messages: line(aliceJID, "3EB0R2000000000000001", base+1000)},
			{ID: proto.String(bobJID.String()), Archived: proto.Bool(false), Messages: line(bobJID, "3EB0R2000000000000002", base+2000)},
			{ID: proto.String(groupJID.String()), Messages: line(groupJID, "3EB0R2000000000000003", base+3000)},
		},
	}
	r.send(historyNotif("3EB0N2000000000000010", "/v/archived", base+9000))
	eventually(t, "the bootstrap", func() bool {
		_, _, ok, _ := r.st.NextPendingHistory("whatsapp")
		return !ok
	})
	if got := r.archivedIn(aliceJID.String()); got == nil || !*got {
		t.Errorf("an archived history conversation reads archived %v, want true", show(got))
	}
	if got := r.archivedIn(bobJID.String()); got == nil || *got {
		t.Errorf("a history conversation in the inbox reads archived %v, want false", show(got))
	}
	if got := r.archivedIn(groupJID.String()); got != nil {
		t.Errorf("a history conversation that says nothing reads archived %v, want unknown", *got)
	}
	// A later conversation that says nothing keeps what was held.
	c.history["/v/later"] = &waHistorySync.HistorySync{
		SyncType: waHistorySync.HistorySync_RECENT.Enum(),
		Progress: proto.Uint32(20),
		Conversations: []*waHistorySync.Conversation{
			{ID: proto.String(aliceJID.String()), Messages: line(aliceJID, "3EB0R2000000000000004", base+4000)},
		},
	}
	r.send(historyNotif("3EB0N2000000000000011", "/v/later", base+10000))
	eventually(t, "the later batch", func() bool {
		_, _, ok, _ := r.st.NextPendingHistory("whatsapp")
		return !ok
	})
	if got := r.archivedIn(aliceJID.String()); got == nil || !*got {
		t.Errorf("a later conversation without the flag changed archived to %v", show(got))
	}
}

func TestBackfillReadsChatSettingsOnceAndAsksNothing(t *testing.T) {
	r := newRig(t, true)
	// Chats held before this helper knew the flag: every one unknown, but
	// one Pllum has since heard about.
	for _, m := range []store.Message{
		{ID: "3EB0R3000000000000001", ChatID: aliceJID.String(), SenderID: aliceJID.String(), TimeMs: base + 1000},
		{ID: "3EB0R3000000000000002", ChatID: bobJID.String(), SenderID: bobJID.String(), TimeMs: base + 2000},
		{ID: "3EB0R3000000000000003", ChatID: groupJID.String(), SenderID: aliceJID.String(), TimeMs: base + 3000},
		{ID: "3EB0R3000000000000004", ChatID: listJID.String(), SenderID: selfJID.String(), FromMe: true, TimeMs: base + 4000},
	} {
		m.Kind, m.Text, m.Source = "text", "an invented line", store.SourceLive
		if _, err := r.st.PutMessage("whatsapp", m); err != nil {
			t.Fatal(err)
		}
	}
	no := false
	if err := r.st.PutChat("whatsapp", store.ChatInfo{ID: listJID.String(), Archived: &no}); err != nil {
		t.Fatal(err)
	}
	r.start()
	dev := r.w.device()
	ctx := context.Background()
	// whatsmeow's own settings, as its app-state sync left them: Alice
	// archived; Bob's under his LID (the device knows it is him); the group
	// in the inbox; the broadcast list archived, though Pllum already holds
	// it as in the inbox.
	if err := dev.LIDs.PutLIDMapping(ctx, bobLID, bobJID); err != nil {
		t.Fatal(err)
	}
	for _, s := range []struct {
		jid      types.JID
		archived bool
	}{{aliceJID, true}, {bobLID, true}, {groupJID, false}, {listJID, true}} {
		if err := dev.ChatSettings.PutArchived(ctx, s.jid, s.archived); err != nil {
			t.Fatal(err)
		}
	}
	c := r.client()
	c.dispatch(&events.Connected{})
	eventually(t, "the backfill", func() bool {
		v, ok, _ := r.st.NetworkValue("whatsapp", "archivedBackfill")
		return ok && v != ""
	})
	for _, want := range []struct {
		chat string
		want *bool
	}{
		{aliceJID.String(), ptrTo(true)},
		{bobJID.String(), ptrTo(true)},
		{groupJID.String(), ptrTo(false)},
		{listJID.String(), ptrTo(false)}, // already known: not read over
	} {
		got := r.archivedIn(want.chat)
		if got == nil || *got != *want.want {
			t.Errorf("after the backfill a chat reads archived %v, want %v", got, *want.want)
		}
	}
	if n := c.requests(); n != 0 {
		t.Errorf("the backfill asked WhatsApp %d things; it is a local read", n)
	}

	// Once per store: a chat still unknown stays so across a restart, even
	// when whatsmeow's settings now hold it.
	if _, err := r.st.PutMessage("whatsapp", store.Message{ID: "3EB0R3000000000000005", ChatID: "10000000005@s.whatsapp.net",
		SenderID: "10000000005@s.whatsapp.net", TimeMs: base + 5000, Kind: "text", Text: "an invented line", Source: store.SourceLive}); err != nil {
		t.Fatal(err)
	}
	if err := dev.ChatSettings.PutArchived(ctx, types.NewJID("10000000005", types.DefaultUserServer), true); err != nil {
		t.Fatal(err)
	}
	r.restart()
	c = r.client()
	c.dispatch(&events.Connected{})
	c.dispatch(&events.OfflineSyncCompleted{})
	// Give a second backfill, were there one, its chance on the worker:
	// a history notification behind it is processed in order.
	c.history["/v/after"] = &waHistorySync.HistorySync{SyncType: waHistorySync.HistorySync_RECENT.Enum(), Progress: proto.Uint32(30)}
	r.send(historyNotif("3EB0N3000000000000001", "/v/after", base+9000))
	eventually(t, "the worker", func() bool {
		_, _, ok, _ := r.st.NextPendingHistory("whatsapp")
		return !ok
	})
	if got := r.archivedIn("10000000005@s.whatsapp.net"); got != nil {
		t.Fatalf("a second start read the settings again: archived %v", *got)
	}
}

func ptrTo[T any](v T) *T { return &v }

// historyOf queues one history blob holding conv and waits until it is
// processed.
func (r *rig) historyOf(c *fakeClient, path, notif string, ms int64, convs ...*waHistorySync.Conversation) {
	r.t.Helper()
	c.history[path] = &waHistorySync.HistorySync{
		SyncType: waHistorySync.HistorySync_FULL.Enum(), Progress: proto.Uint32(50), Conversations: convs,
	}
	r.send(historyNotif(notif, path, ms))
	eventually(r.t, "the history blob", func() bool {
		_, _, ok, _ := r.st.NextPendingHistory("whatsapp")
		return !ok
	})
}

func TestAStaleHistoryBlobLeavesANewerArchiveState(t *testing.T) {
	r := newRig(t, true)
	c := r.live()
	r.send(textFrom(aliceJID, aliceJID, "3EB0R4000000000000001", base+1000, "an invented line"))
	r.send(textFrom(bobJID, bobJID, "3EB0R4000000000000002", base+2000, "an invented line"))
	// App state says Alice is back in the inbox and Bob is archived.
	r.send(archiveEvent(aliceJID, false))
	r.send(archiveEvent(bobJID, true))
	// A blob built before that says the opposite.
	line := func(chat types.JID, id string, ms int64) []*waHistorySync.HistorySyncMsg {
		return []*waHistorySync.HistorySyncMsg{
			webMsg(chat, chat, id, ms, false, &waE2E.Message{Conversation: proto.String("an invented line")}),
		}
	}
	r.historyOf(c, "/v/stale", "3EB0N4000000000000001", base+9000,
		&waHistorySync.Conversation{ID: proto.String(aliceJID.String()), Archived: proto.Bool(true), Messages: line(aliceJID, "3EB0R4000000000000003", base+500)},
		&waHistorySync.Conversation{ID: proto.String(bobJID.String()), Archived: proto.Bool(false), Messages: line(bobJID, "3EB0R4000000000000004", base+600)},
	)
	if got := r.archivedIn(aliceJID.String()); got == nil || *got {
		t.Errorf("a stale blob archived a chat app state put back in the inbox: %v", show(got))
	}
	if got := r.archivedIn(bobJID.String()); got == nil || !*got {
		t.Errorf("a stale blob unarchived a chat app state archived: %v", show(got))
	}
}

// racingSettings is whatsmeow's chat settings with a hook that runs inside
// each read, after the old value is taken: a live archive event landing
// mid-backfill. failing makes every read fail.
type racingSettings struct {
	wastore.ChatSettingsStore
	mu      sync.Mutex
	reads   int
	during  func(types.JID)
	failing bool
}

func (s *racingSettings) GetChatSettings(ctx context.Context, chat types.JID) (types.LocalChatSettings, error) {
	s.mu.Lock()
	s.reads++
	during, failing := s.during, s.failing
	s.mu.Unlock()
	if failing {
		return types.LocalChatSettings{}, errors.New("invented settings failure")
	}
	got, err := s.ChatSettingsStore.GetChatSettings(ctx, chat)
	if during != nil {
		during(chat)
	}
	return got, err
}

func (s *racingSettings) readCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.reads
}

// heldUnknown stores one line in each chat, so each is held with its
// archive state unknown.
func heldUnknown(t *testing.T, r *rig, chats ...types.JID) {
	t.Helper()
	for i, chat := range chats {
		m := store.Message{ID: fmt.Sprintf("3EB0R5%015d", i), ChatID: chat.String(), SenderID: chat.String(),
			TimeMs: base + int64(i+1)*1000, Kind: "text", Text: "an invented line", Source: store.SourceLive}
		if _, err := r.st.PutMessage("whatsapp", m); err != nil {
			t.Fatal(err)
		}
	}
}

func TestTheBackfillNeverOverwritesALiveArchiveEvent(t *testing.T) {
	r := newRig(t, true)
	heldUnknown(t, r, aliceJID)
	r.start()
	dev := r.w.device()
	if err := dev.ChatSettings.PutArchived(context.Background(), aliceJID, true); err != nil {
		t.Fatal(err)
	}
	// The backfill reads Alice's old setting (archived); before it writes,
	// an unarchive event lands.
	rs := &racingSettings{ChatSettingsStore: dev.ChatSettings}
	rs.during = func(types.JID) {
		no := false
		if err := r.st.PutChat("whatsapp", store.ChatInfo{ID: aliceJID.String(), Archived: &no}); err != nil {
			t.Error(err)
		}
	}
	dev.ChatSettings = rs
	r.client().dispatch(&events.Connected{})
	eventually(t, "the backfill", func() bool {
		v, ok, _ := r.st.NetworkValue("whatsapp", "archivedBackfill")
		return ok && v != ""
	})
	if got := r.archivedIn(aliceJID.String()); got == nil || *got {
		t.Fatalf("the backfill wrote its old setting over a live unarchive: %v", show(got))
	}
}

func TestAFailingSettingsReadIsTriedOncePerRun(t *testing.T) {
	r := newRig(t, true)
	heldUnknown(t, r, aliceJID, bobJID)
	r.start()
	dev := r.w.device()
	rs := &racingSettings{ChatSettingsStore: dev.ChatSettings, failing: true}
	dev.ChatSettings = rs
	c := r.client()
	c.dispatch(&events.Connected{})
	c.dispatch(&events.OfflineSyncCompleted{})
	// More wake-ups of the worker in the same run.
	r.historyOf(c, "/v/k1", "3EB0N5000000000000001", base+9000)
	r.historyOf(c, "/v/k2", "3EB0N5000000000000002", base+9500)
	if n := rs.readCount(); n != 1 {
		t.Errorf("a failing backfill read the settings %d times in one run, want 1", n)
	}
	if v, _, _ := r.st.NetworkValue("whatsapp", "archivedBackfill"); v != "" {
		t.Fatalf("a failed backfill was marked done")
	}
	// The next start tries again, and with good settings completes.
	if err := dev.ChatSettings.(*racingSettings).ChatSettingsStore.PutArchived(context.Background(), aliceJID, true); err != nil {
		t.Fatal(err)
	}
	r.restart()
	r.client().dispatch(&events.Connected{})
	eventually(t, "the backfill on the next start", func() bool {
		v, ok, _ := r.st.NetworkValue("whatsapp", "archivedBackfill")
		return ok && v != ""
	})
	if got := r.archivedIn(aliceJID.String()); got == nil || !*got {
		t.Fatalf("the retried backfill gave %v, want true", show(got))
	}
}

func TestANewlyHeldChatTakesItsStoredArchiveSetting(t *testing.T) {
	r := newRig(t, true)
	c := r.live()
	dev := r.w.device()
	ctx := context.Background()
	// Archived on the phone before the store held it (its event was
	// dropped as not held); "keep chats archived" on, as WhatsApp's default.
	if err := dev.ChatSettings.PutArchived(ctx, aliceJID, true); err != nil {
		t.Fatal(err)
	}
	r.send(textFrom(aliceJID, aliceJID, "3EB0R6000000000000001", base+1000, "an invented line"))
	if got := r.archivedIn(aliceJID.String()); got == nil || !*got {
		t.Fatalf("a newly held chat archived on the phone reads %v, want true", show(got))
	}
	// A chat with no stored setting stays unknown.
	r.send(textFrom(bobJID, bobJID, "3EB0R6000000000000002", base+2000, "an invented line"))
	if got := r.archivedIn(bobJID.String()); got != nil {
		t.Fatalf("a newly held chat with no setting reads %v, want unknown", *got)
	}
	if n := c.requests(); n != 0 {
		t.Errorf("reading the stored setting asked WhatsApp %d things", n)
	}
}

func unarchiveSetting(on bool) *events.UnarchiveChatsSetting {
	return &events.UnarchiveChatsSetting{Action: &waSyncAction.UnarchiveChatsSetting{UnarchiveChats: proto.Bool(on)}}
}

func TestANewLineUnarchivesOnlyWhenChatsAreNotKeptArchived(t *testing.T) {
	r := newRig(t, true)
	r.live()
	r.send(textFrom(aliceJID, aliceJID, "3EB0R7000000000000001", base+1000, "an invented line"))
	r.send(archiveEvent(aliceJID, true))
	// Never told the setting: WhatsApp's default keeps chats archived.
	r.send(textFrom(aliceJID, aliceJID, "3EB0R7000000000000002", base+2000, "an invented line"))
	if got := r.archivedIn(aliceJID.String()); got == nil || !*got {
		t.Fatalf("with the setting unknown a new line unarchived the chat: %v", show(got))
	}
	// "Keep chats archived" on: still archived.
	r.send(unarchiveSetting(false))
	r.send(textFrom(aliceJID, aliceJID, "3EB0R7000000000000003", base+3000, "an invented line"))
	if got := r.archivedIn(aliceJID.String()); got == nil || !*got {
		t.Fatalf("with chats kept archived a new line unarchived the chat: %v", show(got))
	}
	// Off: his own line does nothing, an incoming one brings it back, as
	// his phone does.
	r.send(unarchiveSetting(true))
	r.send(textMine(aliceJID, "3EB0R7000000000000004", base+4000, "an invented answer"))
	if got := r.archivedIn(aliceJID.String()); got == nil || !*got {
		t.Fatalf("his own line unarchived the chat: %v", show(got))
	}
	r.send(textFrom(aliceJID, aliceJID, "3EB0R7000000000000005", base+5000, "an invented line"))
	if got := r.archivedIn(aliceJID.String()); got == nil || *got {
		t.Fatalf("with chats not kept archived a new line left the chat archived: %v", show(got))
	}
	// The setting is kept across a restart.
	r.send(archiveEvent(aliceJID, true))
	r.restart()
	c := r.client()
	c.dispatch(&events.Connected{})
	c.dispatch(&events.OfflineSyncCompleted{})
	r.send(textFrom(aliceJID, aliceJID, "3EB0R7000000000000006", base+6000, "an invented line"))
	if got := r.archivedIn(aliceJID.String()); got == nil || *got {
		t.Fatalf("after a restart the setting was forgotten: %v", show(got))
	}
}

// show prints an archived flag: true, false or unknown.
func show(b *bool) string {
	if b == nil {
		return "unknown"
	}
	return fmt.Sprint(*b)
}
