package messenger

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"go.mau.fi/mautrix-meta/pkg/messagix/socket"
	"go.mau.fi/mautrix-meta/pkg/messagix/table"
	"go.mau.fi/mautrix-meta/pkg/messagix/types"
	"go.mau.fi/whatsmeow"

	"github.com/matwhiting/pllum-connect/internal/network"
	"github.com/matwhiting/pllum-connect/internal/testkit"
	"github.com/matwhiting/pllum-connect/internal/wire"
	"github.com/matwhiting/pllum-connect/internal/writefail"
)

// Every ID, number, address and text here is invented.

// A send that fails in the background keeps the step it failed at, and
// writes one line naming the step and a cause scrubbed of everything
// private.
func TestAFailedSendKeepsItsStepAndWritesACleanLine(t *testing.T) {
	for _, tc := range []struct {
		name    string
		chat    string
		fail    string
		err     error
		answer  func(*socket.SendMessageTask) *table.LSTable
		file    bool
		step    string
		line    string
		allowed []string
	}{
		{"the upload fails", groupChat, "Upload", fmt.Errorf("%s: %w", testkit.LeakyURL, testkit.Leaky{}), nil, true,
			writefail.StepUpload, "messenger send-file failed at upload as refused: testkit.Leaky", nil},
		{"the encrypted upload fails", aliceChat, "UploadFB", &whatsmeow.IQError{Code: 403, Text: testkit.LeakyMessage()}, nil, true,
			writefail.StepUpload, "messenger send-file failed at upload as refused: *whatsmeow.IQError code 403", nil},
		{"Meta turns the task down", groupChat, "SendMessageTask", &types.ErrorResponse{ErrorCode: 1545999, ErrorDescription: testkit.LeakyMessage()},
			nil, false, writefail.StepSend, "messenger send failed at send as refused: *types.ErrorResponse code 1545999", []string{"1545999"}},
		{"Meta marks it failed", groupChat, "", nil, func(t *socket.SendMessageTask) *table.LSTable {
			return &table.LSTable{LSMarkOptimisticMessageFailed: []*table.LSMarkOptimisticMessageFailed{
				{OTID: fmt.Sprint(t.Otid), Message: testkit.LeakyMessage()}}}
		}, false, writefail.StepSend, "messenger send failed at send as refused: messenger.markedFailed", nil},
		{"the encrypted send is refused", aliceChat, "SendFBMessage", fmt.Errorf("%w %d: %s", whatsmeow.ErrServerReturnedError, 479, testkit.LeakyMessage()),
			nil, false, writefail.StepSend, "messenger send failed at send as refused: whatsmeow.ErrServerReturnedError code 479", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			h.signIn(t)
			if tc.fail != "" {
				h.f.setErr(tc.fail, tc.err)
			}
			if tc.answer != nil {
				h.f.mu.Lock()
				h.f.answer = tc.answer
				h.f.mu.Unlock()
			}
			o := network.Outgoing{ChatID: tc.chat, Text: canary + " words"}
			if tc.file {
				o.Text, o.File = "", writePhoto(t)
			}
			id := h.send(t, o)
			st := h.m.SendState(id)
			if st.State != network.SendFailed || st.Kind != wire.Refused || st.FailStep != tc.step {
				t.Fatalf("the send is %+v, want failed refused at %s", st, tc.step)
			}
			lines := testkit.FailureLines(t, h.dir, Name)
			if len(lines) != 1 || !strings.HasSuffix(lines[0], " "+tc.line) {
				t.Fatalf("lines %q, want one ending %q", lines, tc.line)
			}
			testkit.AssertClean(t, lines[0], tc.allowed...)
			if strings.Contains(lines[0], canary) {
				t.Fatalf("the line holds the message: %q", lines[0])
			}
		})
	}
}

// A write Pllum waits on returns its step on the error (the server writes
// its line).
func TestAWriteRefusedAtOnceNamesItsStep(t *testing.T) {
	ctx := context.Background()
	t.Run("a reaction Meta refuses", func(t *testing.T) {
		h := newHarness(t)
		h.signIn(t)
		h.f.last().dispatch(history(groupOne, false, line("mid.$invented-r1", aliceFBID, h.f.clock.Now(), canary)))
		h.f.setErr("SendReactionTask", &types.ErrorResponse{ErrorCode: 1545999, ErrorDescription: testkit.LeakyMessage()})
		err := h.m.React(ctx, groupChat, "mid.$invented-r1", "❤️", "txn-1")
		if writefail.StepOf(err) != writefail.StepSend || wire.KindOf(err) != wire.Refused {
			t.Fatalf("React = %v at %q", err, writefail.StepOf(err))
		}
		if got := writefail.Cause(writefail.CauseOf(err)); got != "*types.ErrorResponse code 1545999" {
			t.Fatalf("cause %q", got)
		}
		if o, ok, _ := h.st.OutgoingTxn(Name, "txn-1"); !ok || o.FailStep != writefail.StepSend {
			t.Fatalf("the reaction's row is %+v", o)
		}
	})
	t.Run("a read receipt Meta refuses", func(t *testing.T) {
		h := newHarness(t)
		h.signIn(t)
		h.f.last().dispatch(history(groupOne, false, line("mid.$invented-r1", aliceFBID, h.f.clock.Now(), canary)))
		h.f.setErr("ThreadMarkReadTask", &types.ErrorResponse{ErrorCode: 1545999})
		err := h.m.MarkRead(ctx, groupChat, "")
		if writefail.StepOf(err) != writefail.StepSend || wire.KindOf(err) != wire.Refused {
			t.Fatalf("MarkRead = %v at %q", err, writefail.StepOf(err))
		}
	})
	t.Run("a chat not held", func(t *testing.T) {
		h := newHarness(t)
		h.signIn(t)
		if err := h.m.SetMuted(ctx, "4000000000099", true); writefail.StepOf(err) != writefail.StepChat {
			t.Fatalf("SetMuted = %v at %q", err, writefail.StepOf(err))
		}
		if _, err := h.m.Send(ctx, network.Outgoing{ChatID: "4000000000099", Text: canary}); writefail.StepOf(err) != writefail.StepChat {
			t.Fatalf("Send = %v at %q", err, writefail.StepOf(err))
		}
	})
	t.Run("signed out", func(t *testing.T) {
		h := newHarness(t)
		_, err := h.m.Send(ctx, network.Outgoing{ChatID: groupChat, Text: canary})
		if writefail.StepOf(err) != writefail.StepGate || wire.KindOf(err) != wire.NotConnected {
			t.Fatalf("Send = %v at %q", err, writefail.StepOf(err))
		}
	})
}
