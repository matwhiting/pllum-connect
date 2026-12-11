package linkedin

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/matwhiting/pllum-connect/internal/network"
	"github.com/matwhiting/pllum-connect/internal/testkit"
	"github.com/matwhiting/pllum-connect/internal/wire"
	"github.com/matwhiting/pllum-connect/internal/writefail"
)

// Every ID, URN and text here is invented.

// leakyStatus is LinkedIn's typed status, wrapped in text full of private
// things.
func leakyStatus(code int) error {
	return fmt.Errorf("%s: %w", testkit.LeakyMessage(), statusErr(code))
}

func TestAFailedSendKeepsItsStepAndWritesACleanLine(t *testing.T) {
	for _, tc := range []struct {
		name  string
		fail  string
		err   error
		file  bool
		state string
		kind  wire.Kind
		step  string
		line  string
	}{
		{"LinkedIn refuses the message", "SendMessage", leakyStatus(422), false, network.SendFailed, wire.Refused, writefail.StepSend,
			"linkedin send failed at send as refused: *linkedingo.ResponseError status 422"},
		{"the upload is refused", "UploadMedia", leakyStatus(400), true, network.SendFailed, wire.Refused, writefail.StepUpload,
			"linkedin send-file failed at upload as refused: *linkedingo.ResponseError status 400"},
		{"the connection breaks under the message", "SendMessage",
			&url.Error{Op: "Post", URL: testkit.LeakyURL, Err: testkit.Leaky{}}, false, network.SendUnknown, "", writefail.StepSend,
			"linkedin send failed at send as unclear: *url.Error, testkit.Leaky"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRig(t)
			c := r.live()
			chat := r.heldChat(1)
			r.arrive(c, text(1, 5, person(aliceID, "Alice", "Invented"), start, "invented question"))
			r.f.setErr(tc.fail, tc.err)
			o := network.Outgoing{ChatID: chat, Text: "invented words"}
			if tc.file {
				o.File = filepath.Join(t.TempDir(), "on-disk.png")
				if err := os.WriteFile(o.File, pngBytes, 0o600); err != nil {
					t.Fatal(err)
				}
			}
			id := r.send(o)
			r.waitSend(id, tc.state, tc.kind)
			st := r.l.SendState(id)
			if want := map[bool]string{true: tc.step, false: ""}[tc.state == network.SendFailed]; st.FailStep != want {
				t.Fatalf("the send is %+v, want step %q", st, want)
			}
			lines := testkit.FailureLines(t, r.dir, Name)
			if len(lines) != 1 || !strings.HasSuffix(lines[0], " "+tc.line) {
				t.Fatalf("lines %q, want one ending %q", lines, tc.line)
			}
			testkit.AssertClean(t, lines[0])
		})
	}
}

func TestAWriteRefusedAtOnceNamesItsStep(t *testing.T) {
	ctx := context.Background()
	r := newRig(t)
	c := r.live()
	chat := r.heldChat(1)
	r.arrive(c, text(1, 5, person(aliceID, "Alice", "Invented"), start, "invented question"))

	r.f.setErr("SendReaction", leakyStatus(404))
	err := r.l.React(ctx, chat, msgURN(5), "👍", "txn-1")
	if writefail.StepOf(err) != writefail.StepSend || wire.KindOf(err) != wire.Refused {
		t.Fatalf("React = %v at %q", err, writefail.StepOf(err))
	}
	if got := writefail.Cause(writefail.CauseOf(err)); got != "*linkedingo.ResponseError status 404" {
		t.Fatalf("cause %q", got)
	}
	if o, ok, _ := r.st.OutgoingTxn(Name, "txn-1"); !ok || o.FailStep != writefail.StepSend {
		t.Fatalf("the reaction's row is %+v", o)
	}
	r.f.setErr("MarkConversationRead", leakyStatus(400))
	if err := r.l.MarkRead(ctx, chat, ""); writefail.StepOf(err) != writefail.StepSend || wire.KindOf(err) != wire.Refused {
		t.Fatalf("MarkRead = %v at %q", err, writefail.StepOf(err))
	}
	if err := r.l.SetMuted(ctx, convURN(99), true); writefail.StepOf(err) != writefail.StepChat {
		t.Fatalf("SetMuted = %v at %q", err, writefail.StepOf(err))
	}
	if lines := testkit.FailureLines(t, r.dir, Name); len(lines) != 0 {
		t.Fatalf("the network wrote %q: the server writes these", lines)
	}
}

// A write whose request was never asked failed before LinkedIn, not at
// its own step: at the gate for LinkedIn's pause, stopped when the run
// ended (a sign-out or a restart). One that was asked keeps its step.
func TestAWriteNeverAskedFailsAtGateOrStopped(t *testing.T) {
	for _, c := range []struct {
		step string
		ran  bool
		err  error
		want string
	}{
		{writefail.StepSend, false, errRateLimited, writefail.StepGate},
		{writefail.StepCreate, false, errRateLimited, writefail.StepGate},
		{writefail.StepSend, false, errNotConnected, writefail.StepStopped},
		{writefail.StepCreate, false, errNotConnected, writefail.StepStopped},
		{writefail.StepUpload, false, errNotConnected, writefail.StepStopped},
		{writefail.StepSend, true, statusErr(422), writefail.StepSend},
		{writefail.StepCreate, true, errRateLimited, writefail.StepCreate},
	} {
		if got := askedStep(c.step, c.ran, c.err); got != c.want {
			t.Errorf("askedStep(%s, ran %v, %v) = %q, want %q", c.step, c.ran, c.err, got, c.want)
		}
	}
	// marked on the error a write Pllum waits on returns, too
	if err := stepErr(writefail.StepSend, false, nil, errRateLimited); writefail.StepOf(err) != writefail.StepGate || wire.KindOf(err) != wire.RateLimited {
		t.Errorf("stepErr never asked = %v at %q", err, writefail.StepOf(err))
	}
}
