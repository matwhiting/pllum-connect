package writefail

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"syscall"
	"testing"
	"time"

	"go.mau.fi/mautrix-linkedin/pkg/linkedingo"
	"go.mau.fi/mautrix-meta/pkg/messagix/httpclient"
	"go.mau.fi/mautrix-meta/pkg/messagix/types"
	"go.mau.fi/whatsmeow"

	"github.com/matwhiting/pllum-connect/internal/diag"
	"github.com/matwhiting/pllum-connect/internal/wire"
)

// Every ID, number, address and text here is invented.

const (
	inventedID    = "1710347213870348"
	inventedPhone = "+64 21 555 0199"
	inventedEmail = "someone@example.invalid"
	inventedURL   = "https://example.invalid/direct/t/1710347213870348/"
	inventedText  = "see you at the invented cafe"
)

// leaky is an error whose message carries everything a line must never hold.
type leaky struct{}

func (leaky) Error() string {
	return "thread " + inventedID + " for " + inventedPhone + " " + inventedEmail + " at " + inventedURL + ": " + inventedText
}

func leakyText() string { return leaky{}.Error() }

func at(sec int) time.Time { return time.Date(2026, time.March, 1, 9, 0, sec, 0, time.UTC) }

func lines(t *testing.T, path string) []string {
	t.Helper()
	b, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	s := strings.TrimSpace(string(b))
	if s == "" {
		return nil
	}
	return strings.Split(s, "\n")
}

// assertClean fails when line holds anything a failure line must never
// hold: a run of 6 or more digits (allowed only where want names a typed
// code), an @, an address, or any of the invented text.
func assertClean(t *testing.T, line string, allowed ...string) {
	t.Helper()
	rest := line
	for _, a := range allowed {
		rest = strings.ReplaceAll(rest, a, "")
	}
	if regexp.MustCompile(`\d{6,}`).MatchString(rest) {
		t.Errorf("a run of 6+ digits in %q", line)
	}
	for _, bad := range []string{"@", "http", inventedID, inventedEmail, "invented cafe", "cafe", "555", "example"} {
		if strings.Contains(line, bad) {
			t.Errorf("%q holds %q", line, bad)
		}
	}
}

func TestStepAndCauseRideAlongWithoutChangingTheError(t *testing.T) {
	refused := &wire.Error{Kind: wire.Refused}
	raw := fmt.Errorf("wrapped: %w", context.DeadlineExceeded)
	err := At(StepRoute, Caused(refused, raw))
	if wire.KindOf(err) != wire.Refused {
		t.Fatalf("kind %q, want refused", wire.KindOf(err))
	}
	if errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("the cause leaked into errors.Is: behaviour would change")
	}
	if err.Error() != "refused" {
		t.Fatalf("Error() is %q", err.Error())
	}
	if StepOf(err) != StepRoute {
		t.Fatalf("step %q", StepOf(err))
	}
	if CauseOf(err) != raw {
		t.Fatalf("cause %v", CauseOf(err))
	}
	// the innermost step stays: an outer At does not move it
	if StepOf(At(StepSend, err)) != StepRoute {
		t.Fatalf("an outer At moved the step")
	}
	if At(StepSend, nil) != nil || Caused(nil, raw) != nil {
		t.Fatalf("a nil error must stay nil")
	}
	// a cause that carries its own gives that one
	if CauseOf(Caused(&wire.Error{Kind: wire.Unclear}, err)) != raw {
		t.Fatalf("a cause's own cause was lost")
	}
	if StepOf(refused) != "" || CauseOf(refused) != refused {
		t.Fatalf("an unmarked error has no step and is its own cause")
	}
}

// A write already being tried answers unclear but is no failure of its
// own: its line is never written, and it behaves as its kind otherwise.
func TestAWriteInFlightWritesNoLine(t *testing.T) {
	dir := t.TempDir()
	l := For(dir, "whatsapp")
	inFlight := NoLine(&wire.Error{Kind: wire.Unclear})
	if wire.KindOf(inFlight) != wire.Unclear || inFlight.Error() != "unclear" {
		t.Fatalf("NoLine changed the error: %v", inFlight)
	}
	if !IsNoLine(inFlight) || !IsNoLine(At(StepSend, inFlight)) || IsNoLine(&wire.Error{Kind: wire.Unclear}) || NoLine(nil) != nil {
		t.Fatalf("IsNoLine is wrong")
	}
	l.Record(at(0), React, inFlight)
	l.Record(at(1), React, At(StepSend, inFlight))
	if got := lines(t, diag.For(dir, "whatsapp").Path()); len(got) != 0 {
		t.Fatalf("a write in flight wrote %q", got)
	}
	// and it holds back nothing: the next real failure is written, with no count
	l.Record(at(2), React, At(StepSend, &wire.Error{Kind: wire.Refused}))
	if got := lines(t, diag.For(dir, "whatsapp").Path()); len(got) != 1 || strings.Contains(got[0], "more") {
		t.Fatalf("lines %q", got)
	}
}

func TestCauseNamesTypesCodesAndSentinelsOnly(t *testing.T) {
	opErr := &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}
	cases := []struct {
		name    string
		err     error
		want    []string
		allowed []string
	}{
		{"graphql", &types.GraphQLError{Message: leakyText(), Code: 1675030, ApiErrorCode: float64(2534022), Summary: leakyText(),
			DebugLink: inventedURL, FbtraceID: inventedID, MIDs: []string{inventedID}},
			[]string{"*types.GraphQLError", "code 1675030", "api 2534022"}, []string{"1675030", "2534022"}},
		{"error response", &types.ErrorResponse{ErrorCode: 1357004, ErrorDescription: leakyText(), RedirectTo: inventedURL},
			[]string{"*types.ErrorResponse", "code 1357004"}, []string{"1357004"}},
		{"joined graphql", (&types.ErrorResponse{Errors: []*types.GraphQLError{{Code: 1545012, Message: leakyText()}}}).AsError(),
			[]string{"*types.GraphQLError code 1545012"}, []string{"1545012"}},
		{"meta status", fmt.Errorf("%w %d", httpclient.ErrUnexpectedError, 503),
			[]string{"messagix.ErrUnexpectedError", "status 503"}, nil},
		{"meta rate limit", fmt.Errorf("wrapped %s: %w", inventedID, httpclient.ErrRateLimited),
			[]string{"messagix.ErrRateLimited", "status 429"}, nil},
		{"dial", fmt.Errorf("%w: %w", httpclient.ErrRequestFailed, &url.Error{Op: "Post", URL: inventedURL, Err: opErr}),
			[]string{"messagix.ErrRequestFailed", "*url.Error", "*net.OpError op dial", "errno"}, nil},
		{"deadline", fmt.Errorf("asking %s: %w", inventedEmail, context.DeadlineExceeded), []string{"context.DeadlineExceeded"}, nil},
		{"iq", fmt.Errorf("%s: %w", inventedPhone, &whatsmeow.IQError{Code: 406, Text: leakyText()}), []string{"*whatsmeow.IQError code 406"}, nil},
		{"wa sentinel", fmt.Errorf("%w: %s", whatsmeow.ErrServerReturnedError, leakyText()), []string{"whatsmeow.ErrServerReturnedError"}, nil},
		{"linkedin", fmt.Errorf("%s: %w", inventedURL, &linkedingo.ResponseError{StatusCode: 403}), []string{"*linkedingo.ResponseError status 403"}, nil},
		{"wire", &wire.Error{Kind: wire.RateLimited}, []string{"*wire.Error kind rateLimited"}, nil},
		{"plain", leaky{}, []string{"writefail.leaky"}, nil},
		{"string error", errors.New(leakyText()), []string{"*errors.errorString"}, nil},
		{"status method", statusOnly(502), []string{"writefail.statusOnly status 502"}, nil},
		{"code method", codeOnly(1545003), []string{"writefail.codeOnly code 1545003"}, []string{"1545003"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := Cause(c.err)
			for _, w := range c.want {
				if !strings.Contains(got, w) {
					t.Errorf("Cause = %q, want it to hold %q", got, w)
				}
			}
			assertClean(t, got, c.allowed...)
		})
	}
	if Cause(nil) != "none" {
		t.Errorf("Cause(nil) = %q", Cause(nil))
	}
}

// A library's appended number is a code only when it is short: an
// invented ID right after either library's fixed words is never printed,
// and neither is a 4- or 5-digit run after whatsmeow's (its ack codes are
// 3 digits).
func TestAnAppendedNumberIsACodeOnlyWhenShort(t *testing.T) {
	for _, c := range []struct {
		name string
		err  error
		want string
	}{
		{"meta, an ID after its words", fmt.Errorf("%w %s", httpclient.ErrUnexpectedError, inventedID), "messagix.ErrUnexpectedError"},
		{"meta, five digits", fmt.Errorf("%w %d", httpclient.ErrUnexpectedError, 50312), "messagix.ErrUnexpectedError"},
		{"meta, a status", fmt.Errorf("%w %d", httpclient.ErrUnexpectedError, 503), "messagix.ErrUnexpectedError status 503"},
		{"whatsmeow, an ID after its words", fmt.Errorf("%w %s", whatsmeow.ErrServerReturnedError, inventedID), "whatsmeow.ErrServerReturnedError"},
		{"whatsmeow, five digits", fmt.Errorf("%w %d", whatsmeow.ErrServerReturnedError, 47912), "whatsmeow.ErrServerReturnedError"},
		{"whatsmeow, four digits", fmt.Errorf("%w %d", whatsmeow.ErrServerReturnedError, 4791), "whatsmeow.ErrServerReturnedError"},
		{"whatsmeow, an ack code", fmt.Errorf("%w %d", whatsmeow.ErrServerReturnedError, 479), "whatsmeow.ErrServerReturnedError code 479"},
		{"whatsmeow, a wrapper's text after it", fmt.Errorf("%w: server returned error 55501", fmt.Errorf("%w %d", whatsmeow.ErrServerReturnedError, 479)),
			"whatsmeow.ErrServerReturnedError"},
	} {
		t.Run(c.name, func(t *testing.T) {
			if got := Cause(c.err); got != c.want {
				t.Errorf("Cause = %q, want %q", got, c.want)
			}
		})
	}
}

type statusOnly int

func (s statusOnly) Error() string   { return "status " + inventedID }
func (s statusOnly) HTTPStatus() int { return int(s) }

type codeOnly int64

func (c codeOnly) Error() string   { return "code " + inventedID }
func (c codeOnly) FailCode() int64 { return int64(c) }

// An ID in a message never reaches the line, even when it sits where a
// code would: only the typed field's number is printed.
func TestACodeComesOnlyFromItsTypedField(t *testing.T) {
	err := &types.GraphQLError{Message: "code " + inventedID, Code: 0, ApiErrorCode: "not a number " + inventedID}
	got := Cause(err)
	assertClean(t, got)
	if strings.Contains(got, "code") || strings.Contains(got, "api") {
		t.Errorf("Cause = %q names a code no typed field holds", got)
	}
	// a typed code that is too long to be a code is left out too
	big := Cause(&types.GraphQLError{Code: 1, ApiErrorCode: float64(17103472138703)})
	assertClean(t, big)
	if strings.Contains(big, "api") {
		t.Errorf("Cause = %q kept an over-long api code", big)
	}
}

func TestLineShapeAndRate(t *testing.T) {
	dir := t.TempDir()
	l := For(dir, "instagram")
	if For(dir, "instagram") != l {
		t.Fatalf("two writers of one network got two Logs")
	}
	raw := &types.GraphQLError{Code: 1675030, Message: leakyText()}
	err := At(StepRoute, Caused(&wire.Error{Kind: wire.Refused}, raw))
	l.Record(at(0), Send, err)
	path := filepath.Join(dir, "instagram", diag.FileName)
	got := lines(t, path)
	want := "2026-03-01T09:00:00Z instagram send failed at route as refused: *types.GraphQLError code 1675030"
	if len(got) != 1 || got[0] != want {
		t.Fatalf("line %q, want %q", got, want)
	}
	// the same write and step within a minute are dropped and counted
	for i := 1; i <= 3; i++ {
		l.Record(at(10*i), Send, err)
	}
	// another step, or another write kind, has its own minute
	l.Record(at(30), Send, At(StepUpload, &wire.Error{Kind: wire.Refused}))
	l.Record(at(30), React, err)
	// after the minute the next line says how many were dropped
	l.Record(at(61), Send, err)
	l.Record(at(62), Send, err) // dropped again; said on the next line, whenever that comes
	got = lines(t, path)
	if len(got) != 4 {
		t.Fatalf("%d lines, want 4: %q", len(got), got)
	}
	if !strings.Contains(got[1], "send failed at upload as refused: *wire.Error kind refused") {
		t.Errorf("line 2 %q", got[1])
	}
	if !strings.Contains(got[2], "react failed at route") {
		t.Errorf("line 3 %q", got[2])
	}
	if !strings.HasSuffix(got[3], "code 1675030; +3 more") {
		t.Errorf("line 4 %q, want the 3 dropped counted", got[3])
	}
	for _, line := range got {
		assertClean(t, line, "1675030")
	}
	// an unmarked error is at step other; a nil error writes nothing
	l.Record(at(200), Mute, &wire.Error{Kind: wire.Internal})
	l.Record(at(200), Mute, nil)
	got = lines(t, path)
	if len(got) != 5 || !strings.Contains(got[4], "instagram mute failed at other as internal: *wire.Error kind internal") {
		t.Fatalf("lines %q", got)
	}
}

func TestRecordStepTakesAKindAndRaw(t *testing.T) {
	dir := t.TempDir()
	l := For(dir, "whatsapp")
	l.RecordStep(at(0), SendFile, StepUpload, wire.Unclear, fmt.Errorf("%s: %w", inventedPhone, context.Canceled))
	got := lines(t, filepath.Join(dir, "whatsapp", diag.FileName))
	if len(got) != 1 || !strings.HasSuffix(got[0], "whatsapp send-file failed at upload as unclear: context.Canceled") {
		t.Fatalf("lines %q", got)
	}
	assertClean(t, got[0])
}

// A word from outside the fixed sets never reaches the file as it is.
func TestWordsAreKeptToTheirSets(t *testing.T) {
	dir := t.TempDir()
	l := For(dir, "linkedin")
	l.RecordStep(at(0), "send "+inventedEmail, "route "+inventedID, wire.Kind(inventedURL), nil)
	got := lines(t, filepath.Join(dir, "linkedin", diag.FileName))
	if len(got) != 1 {
		t.Fatalf("lines %q", got)
	}
	assertClean(t, got[0])
	if !strings.Contains(got[0], "linkedin other failed at other as internal: none") {
		t.Fatalf("line %q", got[0])
	}
}
