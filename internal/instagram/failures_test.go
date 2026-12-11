package instagram

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"go.mau.fi/mautrix-meta/pkg/messagix/types"

	"github.com/matwhiting/pllum-connect/internal/network"
	"github.com/matwhiting/pllum-connect/internal/testkit"
	"github.com/matwhiting/pllum-connect/internal/wire"
	"github.com/matwhiting/pllum-connect/internal/writefail"
)

// Every ID, number, address and text here is invented.

// leakyGraphQL is Meta's GraphQL error, its text full of private things,
// with a typed code.
func leakyGraphQL(code int) error {
	return &types.GraphQLError{Code: code, Message: testkit.LeakyMessage(), Summary: testkit.LeakyMessage(),
		DebugLink: testkit.LeakyURL, FbtraceID: testkit.LeakyID, MIDs: []string{testkit.LeakyID}}
}

// A send that fails in the background keeps the step it failed at, and
// writes one line naming the step and a cause scrubbed of everything
// private.
func TestAFailedSendKeepsItsStepAndWritesACleanLine(t *testing.T) {
	for _, tc := range []struct {
		name     string
		fail     string
		err      error
		file     bool
		step     string
		kind     wire.Kind
		line     string
		allowed  []string
		withText bool
	}{
		{"the thread's ID cannot be fetched", "FetchThreadID", leakyGraphQL(1675030), false, writefail.StepRoute, wire.Refused,
			"instagram send failed at route as refused: *types.GraphQLError code 1675030", []string{"1675030"}, false},
		{"the thread is not found", "FetchThreadID", fmt.Errorf("%s: %w", testkit.LeakyText, testkit.Leaky{}), false, writefail.StepRoute,
			wire.Refused, "instagram send failed at route as refused: testkit.Leaky", nil, false},
		{"the upload fails", "Upload", testkit.Leaky{}, true, writefail.StepUpload, wire.Refused,
			"instagram send-file failed at upload as refused: testkit.Leaky", nil, false},
		{"Meta turns the send down", "SendMessage", &types.ErrorResponse{ErrorCode: 1545999, ErrorDescription: testkit.LeakyMessage()},
			false, writefail.StepSend, wire.Refused, "instagram send failed at send as refused: *types.ErrorResponse code 1545999",
			[]string{"1545999"}, false},
		{"the file after its text is turned down", "SendMedia", leakyGraphQL(1545012), true, writefail.StepSend, wire.Unclear,
			"instagram send-file failed at send as unclear: *types.GraphQLError code 1545012", []string{"1545012"}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := signedIn(t)
			h.m.setErr(tc.fail, tc.err)
			out := network.Outgoing{Text: "invented words"}
			if tc.file {
				out.File = writePNG(t)
				if !tc.withText {
					out.Text = ""
				}
			}
			id := h.send(out)
			st := h.g.SendState(id)
			if st.State != network.SendFailed || st.Kind != tc.kind || st.FailStep != tc.step {
				t.Fatalf("the send is %+v, want failed %s at %s", st, tc.kind, tc.step)
			}
			lines := testkit.FailureLines(t, h.dir, Name)
			if len(lines) != 1 || !strings.HasSuffix(lines[0], " "+tc.line) {
				t.Fatalf("lines %q, want one ending %q", lines, tc.line)
			}
			testkit.AssertClean(t, lines[0], tc.allowed...)
		})
	}
}

// A write Pllum waits on returns its step on the error (the server writes
// its line); a reaction's row keeps it too.
func TestAWriteRefusedAtOnceNamesItsStep(t *testing.T) {
	ctx := context.Background()

	t.Run("mute with no route", func(t *testing.T) {
		h := signedIn(t)
		h.m.setErr("FetchThreadID", leakyGraphQL(1675030))
		err := h.g.SetMuted(ctx, aliceChat, true)
		if writefail.StepOf(err) != writefail.StepRoute || wire.KindOf(err) == "" {
			t.Fatalf("SetMuted = %v at %q", err, writefail.StepOf(err))
		}
		if got := writefail.Cause(writefail.CauseOf(err)); got != "*types.GraphQLError code 1675030" {
			t.Fatalf("cause %q", got)
		}
	})
	t.Run("read receipt validation", func(t *testing.T) {
		h := signedIn(t)
		h.incoming("mid.$invented-in1", start)
		h.m.setErr("MarkReadValidation", &types.ErrorResponse{ErrorCode: 1357031, ErrorDescription: testkit.LeakyMessage()})
		err := h.g.MarkRead(ctx, aliceChat, "")
		if writefail.StepOf(err) != writefail.StepConfirm || wire.KindOf(err) != wire.Refused {
			t.Fatalf("MarkRead = %v at %q", err, writefail.StepOf(err))
		}
		if got := writefail.Cause(writefail.CauseOf(err)); got != "types.ErrContentUnavailable code 1357031" && got != "*types.ErrorResponse code 1357031" {
			t.Fatalf("cause %q", got)
		}
	})
	t.Run("a reaction Meta refuses", func(t *testing.T) {
		h := signedIn(t)
		const target = "mid.$invented-r1"
		h.incoming(target, start)
		h.m.setErr("SendReaction", &types.ErrorResponse{ErrorCode: 1545999, ErrorDescription: testkit.LeakyMessage()})
		err := h.g.React(ctx, aliceChat, target, "👍", "txn-1")
		if writefail.StepOf(err) != writefail.StepSend || wire.KindOf(err) != wire.Refused {
			t.Fatalf("React = %v at %q", err, writefail.StepOf(err))
		}
		o, ok, _ := h.st.OutgoingTxn(Name, "txn-1")
		if !ok || o.FailStep != writefail.StepSend {
			t.Fatalf("the reaction's row is %+v", o)
		}
	})
	t.Run("a chat not held", func(t *testing.T) {
		h := signedIn(t)
		_, err := h.g.Send(ctx, network.Outgoing{ChatID: "4000000000099", Text: "invented"})
		if writefail.StepOf(err) != writefail.StepChat || wire.KindOf(err) != wire.NotFound {
			t.Fatalf("Send = %v at %q", err, writefail.StepOf(err))
		}
		if err := h.g.MarkUnread(ctx, "4000000000099"); writefail.StepOf(err) != writefail.StepChat {
			t.Fatalf("MarkUnread = %v at %q", err, writefail.StepOf(err))
		}
	})
	t.Run("signed out", func(t *testing.T) {
		h := newHarness(t)
		_, err := h.g.Send(ctx, network.Outgoing{ChatID: aliceChat, Text: "invented"})
		if writefail.StepOf(err) != writefail.StepGate || wire.KindOf(err) != wire.NotConnected {
			t.Fatalf("Send = %v at %q", err, writefail.StepOf(err))
		}
	})
}

// A send that keeps failing the same way writes one line a minute, and
// the next counts the ones it held back.
func TestFailuresAreRateLimited(t *testing.T) {
	h := signedIn(t)
	h.m.setErr("FetchThreadID", leakyGraphQL(1675030))
	for i := 0; i < 4; i++ {
		h.send(network.Outgoing{Text: "invented"})
	}
	if lines := testkit.FailureLines(t, h.dir, Name); len(lines) != 1 {
		t.Fatalf("lines %q, want 1", lines)
	}
	h.clock.Advance(writefail.Every)
	h.send(network.Outgoing{Text: "invented"})
	lines := testkit.FailureLines(t, h.dir, Name)
	if len(lines) != 2 || !strings.HasSuffix(lines[1], "; +3 more") {
		t.Fatalf("lines %q", lines)
	}
}

// A send that may have reached Meta stays as it is, and still writes its
// line, as unclear.
func TestASendThatMayHaveGoneWritesItsLine(t *testing.T) {
	h := signedIn(t)
	h.m.setErr("SendMessage", fmt.Errorf("%s: %w", testkit.LeakyText, context.DeadlineExceeded))
	id := h.send(network.Outgoing{Text: "invented slow"})
	if st := h.g.SendState(id); st.State != network.SendSending || st.FailStep != "" {
		t.Fatalf("the send is %+v, want sending with no step", st)
	}
	lines := testkit.FailureLines(t, h.dir, Name)
	if len(lines) != 1 || !strings.HasSuffix(lines[0], " instagram send failed at send as unclear: context.DeadlineExceeded") {
		t.Fatalf("lines %q", lines)
	}
	testkit.AssertClean(t, lines[0])
}

// A new chat's key already kept says why it can't be answered: under
// another person, Pllum's request; the store not answering, the store.
func TestARepeatedKeyNamesItsStep(t *testing.T) {
	h := newChatHarness(t, withNewChats)
	if _, _, err := h.sendTo(bobIG, "invented hello", "client-invented-1"); err != nil {
		t.Fatalf("SendTo: %v", err)
	}
	_, _, err := h.sendTo(aliceIG, "invented hello", "client-invented-1")
	if writefail.StepOf(err) != writefail.StepRequest || wire.KindOf(err) != wire.BadRequest {
		t.Fatalf("the key under another person = %v at %q", err, writefail.StepOf(err))
	}
	h.g.Stop()
	h.st.Close()
	_, _, err = h.g.SendTo(context.Background(), network.Outgoing{To: &network.Recipient{UserID: bobIG}, Text: "invented", ClientID: "client-invented-2"})
	if writefail.StepOf(err) != writefail.StepStore {
		t.Fatalf("a store that can't answer = %v at %q", err, writefail.StepOf(err))
	}
}
