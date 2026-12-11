package whatsapp

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"go.mau.fi/whatsmeow"

	"github.com/matwhiting/pllum-connect/internal/network"
	"github.com/matwhiting/pllum-connect/internal/testkit"
	"github.com/matwhiting/pllum-connect/internal/wire"
	"github.com/matwhiting/pllum-connect/internal/writefail"
)

// Every number, JID, ID and text here is invented.

func TestARefusedSendKeepsItsStepAndWritesACleanLine(t *testing.T) {
	r, c := withAlice(t)
	c.with(func() {
		c.sendErr = fmt.Errorf("%w %d: %s", whatsmeow.ErrServerReturnedError, 463, testkit.LeakyMessage())
	})
	id := r.sendOK(network.Outgoing{ChatID: aliceJID.String(), Text: "invented words"})
	st := r.settled(id)
	if st.State != network.SendFailed || st.Kind != wire.Refused || st.FailStep != writefail.StepSend {
		t.Fatalf("the send is %+v, want failed refused at send", st)
	}
	eventually(t, "the send's line", func() bool { return len(testkit.FailureLines(t, r.dir, Name)) > 0 })
	lines := testkit.FailureLines(t, r.dir, Name)
	want := "whatsapp send failed at send as refused: whatsmeow.ErrServerReturnedError code 463"
	if len(lines) != 1 || !strings.HasSuffix(lines[0], " "+want) {
		t.Fatalf("lines %q, want one ending %q", lines, want)
	}
	testkit.AssertClean(t, lines[0])
}

// A send left sending to go again (an upload that failed) writes its line
// as unclear, and its row keeps no step: it has not failed.
func TestAnUploadThatWillGoAgainWritesItsLine(t *testing.T) {
	r, c := withAlice(t)
	c.with(func() { c.uploadErr = &whatsmeow.DisconnectedError{Action: testkit.LeakyMessage()} })
	id := r.sendOK(network.Outgoing{ChatID: aliceJID.String(), File: writeJPEG(t, r.dir, 4, 4), Text: "invented"})
	eventually(t, "the upload's line", func() bool { return len(testkit.FailureLines(t, r.dir, Name)) == 1 })
	lines := testkit.FailureLines(t, r.dir, Name)
	if want := "whatsapp send-file failed at upload as unclear: *whatsmeow.DisconnectedError"; !strings.HasSuffix(lines[0], " "+want) {
		t.Fatalf("line %q, want it to end %q", lines[0], want)
	}
	testkit.AssertClean(t, lines[0])
	if st := r.w.SendState(id); st.State != network.SendSending || st.FailStep != "" {
		t.Fatalf("the send is %+v, want sending with no step", st)
	}
}

func TestANumberNotOnWhatsAppFailsAtLookup(t *testing.T) {
	r, _ := newChatRig(t)
	id, _ := r.sendTo(phoneTo(daveJID), "invented hello", "")
	if st := r.w.SendState(id); st.State != network.SendFailed || st.Kind != wire.NotOnNetwork || st.FailStep != writefail.StepLookup {
		t.Fatalf("the send is %+v, want failed notOnNetwork at lookup", st)
	}
	lines := testkit.FailureLines(t, r.dir, Name)
	if len(lines) != 1 || !strings.HasSuffix(lines[0], " whatsapp new-chat failed at lookup as notOnNetwork: none") {
		t.Fatalf("lines %q", lines)
	}
	testkit.AssertClean(t, lines[0])
}

func TestAWriteRefusedAtOnceNamesItsStep(t *testing.T) {
	ctx := context.Background()
	t.Run("a mute WhatsApp refuses", func(t *testing.T) {
		r, c := withAlice(t)
		c.with(func() { c.appStateErr = &whatsmeow.IQError{Code: 409, Text: testkit.LeakyMessage()} })
		err := r.w.SetMuted(ctx, aliceJID.String(), true)
		if writefail.StepOf(err) != writefail.StepSend || wire.KindOf(err) != wire.Refused {
			t.Fatalf("SetMuted = %v at %q", err, writefail.StepOf(err))
		}
		if got := writefail.Cause(writefail.CauseOf(err)); got != "*whatsmeow.IQError code 409" {
			t.Fatalf("cause %q", got)
		}
	})
	t.Run("a reaction the server refuses", func(t *testing.T) {
		r, c := withAlice(t)
		c.with(func() { c.sendErr = fmt.Errorf("%w %d", whatsmeow.ErrServerReturnedError, 479) })
		err := r.w.React(ctx, aliceJID.String(), "3EB0A0000000000000001", "👍", "txn-1")
		if writefail.StepOf(err) != writefail.StepSend || wire.KindOf(err) != wire.Refused {
			t.Fatalf("React = %v at %q", err, writefail.StepOf(err))
		}
		if o, ok, _ := r.st.OutgoingTxn(Name, "txn-1"); !ok || o.FailStep != writefail.StepSend {
			t.Fatalf("the reaction's row is %+v", o)
		}
		// Pllum waits on it: the server writes its line, not the network
		time.Sleep(20 * time.Millisecond)
		if lines := testkit.FailureLines(t, r.dir, Name); len(lines) != 0 {
			t.Fatalf("the network wrote %q", lines)
		}
	})
	t.Run("a reaction already in flight", func(t *testing.T) {
		r, c := withAlice(t)
		c.with(func() { c.sendErr = fmt.Errorf("%w %d", whatsmeow.ErrServerReturnedError, 479) })
		if err := r.w.React(ctx, aliceJID.String(), "3EB0A0000000000000001", "👍", "txn-1"); wire.KindOf(err) != wire.Refused {
			t.Fatalf("React = %v, want refused", err)
		}
		o, ok, _ := r.st.OutgoingTxn(Name, "txn-1")
		if !ok {
			t.Fatal("no row for the reaction")
		}
		// tried again while its first try still runs: unclear, and no line
		r.w.smu.Lock()
		r.w.inflight[o.ID] = true
		r.w.smu.Unlock()
		err := r.w.React(ctx, aliceJID.String(), "3EB0A0000000000000001", "👍", "txn-1")
		if wire.KindOf(err) != wire.Unclear || !writefail.IsNoLine(err) {
			t.Fatalf("React in flight = %v, want unclear with no line", err)
		}
	})
	t.Run("a chat not held", func(t *testing.T) {
		r, _ := withAlice(t)
		if _, err := r.w.Send(ctx, network.Outgoing{ChatID: "19990000000@s.whatsapp.net", Text: "invented"}); writefail.StepOf(err) != writefail.StepChat {
			t.Fatalf("Send = %v at %q", err, writefail.StepOf(err))
		}
	})
	t.Run("signed out", func(t *testing.T) {
		r := newRig(t, false)
		r.start()
		err := r.w.MarkRead(ctx, aliceJID.String(), "")
		if writefail.StepOf(err) != writefail.StepGate || wire.KindOf(err) != wire.NotConnected {
			t.Fatalf("MarkRead = %v at %q", err, writefail.StepOf(err))
		}
	})
}
