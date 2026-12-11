package server

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/matwhiting/pllum-connect/internal/diag"
	"github.com/matwhiting/pllum-connect/internal/network"
	"github.com/matwhiting/pllum-connect/internal/wire"
	"github.com/matwhiting/pllum-connect/internal/writefail"
)

// Every ID and text here is invented.

func diagLines(t *testing.T, dir, network string) []string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(dir, network, diag.FileName))
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	return strings.Split(strings.TrimSpace(string(b)), "\n")
}

func TestSendStatusCarriesTheFailedStep(t *testing.T) {
	h, wa := startGroups(t)
	wa.mu.Lock()
	wa.state = network.SendState{State: network.SendFailed, Kind: wire.Refused, FailStep: writefail.StepRoute}
	wa.mu.Unlock()
	r := result(t, h.call("a", "sendStatus", map[string]any{"messageID": "made-group"}))
	wantKeys(t, "sendStatus", r, "state", "kind", "failStep")
	if r["failStep"] != "route" || r["kind"] != "refused" {
		t.Errorf("sendStatus = %v, want refused at route", r)
	}
	// a failure with no step known, or a send not failed, has none
	wa.mu.Lock()
	wa.state = network.SendState{State: network.SendFailed, Kind: wire.Refused}
	wa.mu.Unlock()
	wantKeys(t, "sendStatus", result(t, h.call("b", "sendStatus", map[string]any{"messageID": "made-group"})), "state", "kind")
	wa.mu.Lock()
	wa.state = network.SendState{State: network.SendSending, FailStep: writefail.StepSend}
	wa.mu.Unlock()
	wantKeys(t, "sendStatus", result(t, h.call("c", "sendStatus", map[string]any{"messageID": "made-group"})), "state")
}

// A write refused while Pllum waits for its answer writes its line: the
// network marks the step, the server knows the write.
func TestAWriteRefusedAtOnceWritesItsLine(t *testing.T) {
	clock := time.Date(2026, time.March, 1, 9, 0, 0, 0, time.UTC)
	fake := &fakeNetwork{name: "whatsapp",
		reactErr: writefail.At(writefail.StepGate, writefail.Caused(&wire.Error{Kind: wire.RateLimited},
			fmt.Errorf("thread 1710347213870348 with someone@example.invalid: %w", context.DeadlineExceeded))),
		sendErr: writefail.At(writefail.StepFile, &wire.Error{Kind: wire.TooLarge}),
	}
	h := startNets(t, func(emit network.Emit) []network.Network {
		fake.rawEmit, fake.emit = emit, emit.For("whatsapp")
		return []network.Network{fake}
	}, nil, func() time.Time { return clock })
	result(t, h.hello())

	h.call("r1", "react", map[string]any{"chatID": "1@s.whatsapp.net", "messageID": "3EB0INVENTED", "emoji": "x", "transactionID": "t1"})
	h.call("u1", "markUnread", map[string]any{"chatID": "1@s.whatsapp.net"})
	h.call("s1", "send", map[string]any{"chatID": "1@s.whatsapp.net", "file": "/invented/photo.jpg"})
	h.call("b1", "setMuted", map[string]any{"chatID": "1@s.whatsapp.net"}) // no muted: a bad request
	h.call("ok", "markRead", map[string]any{"chatID": "1@s.whatsapp.net"}) // answered: no line

	got := diagLines(t, h.dir, "whatsapp")
	want := []string{
		"2026-03-01T09:00:00Z whatsapp react failed at gate as rateLimited: context.DeadlineExceeded",
		"2026-03-01T09:00:00Z whatsapp unread failed at other as notConnected: *wire.Error kind notConnected",
		"2026-03-01T09:00:00Z whatsapp send-file failed at file as tooLarge: *wire.Error kind tooLarge",
		"2026-03-01T09:00:00Z whatsapp mute failed at request as badRequest: *wire.Error kind badRequest",
	}
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("lines\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	// a read is not a write: it writes nothing
	h.call("m1", "messages", map[string]any{"chatID": ""})
	if n := len(diagLines(t, h.dir, "whatsapp")); n != 4 {
		t.Errorf("a read wrote a line: %d lines", n)
	}
}

// A reaction already in flight answers unclear but writes no line: the try
// in flight settles it.
func TestAWriteInFlightWritesNoLine(t *testing.T) {
	clock := time.Date(2026, time.March, 1, 9, 0, 0, 0, time.UTC)
	fake := &fakeNetwork{name: "whatsapp", reactErr: writefail.NoLine(&wire.Error{Kind: wire.Unclear})}
	h := startNets(t, func(emit network.Emit) []network.Network {
		fake.rawEmit, fake.emit = emit, emit.For("whatsapp")
		return []network.Network{fake}
	}, nil, func() time.Time { return clock })
	result(t, h.hello())
	if kind := kindOf(t, h.call("r1", "react", map[string]any{"chatID": "1@s.whatsapp.net", "messageID": "3EB0INVENTED", "emoji": "x", "transactionID": "t1"})); kind != "unclear" {
		t.Fatalf("react answered %q, want unclear", kind)
	}
	if got := diagLines(t, h.dir, "whatsapp"); len(got) != 0 {
		t.Fatalf("a reaction in flight wrote %q", got)
	}
}
