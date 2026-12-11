package testkit

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// The invented private things a leaky error carries: a failure line must
// hold none of them.
const (
	LeakyID    = "1710347213870348"
	LeakyPhone = "+64 21 555 0199"
	LeakyEmail = "someone@example.invalid"
	LeakyURL   = "https://example.invalid/direct/t/1710347213870348/"
	LeakyText  = "see you at the invented cafe"
)

// Leaky is an error whose text holds every kind of private thing a
// network's error might: an ID, a number, an address, a URL and words of a
// message.
type Leaky struct{}

func (Leaky) Error() string { return LeakyMessage() }

// LeakyMessage is Leaky's text, for a library error a test fills with it.
func LeakyMessage() string {
	return "thread " + LeakyID + " for " + LeakyPhone + " " + LeakyEmail + " at " + LeakyURL + ": " + LeakyText
}

// FailureLines are the failed-write lines in a network's diagnostics file
// under dir.
func FailureLines(t *testing.T, dir, network string) []string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(dir, network, "diagnostics.txt"))
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, l := range strings.Split(strings.TrimSpace(string(b)), "\n") {
		if strings.Contains(l, " failed at ") {
			out = append(out, l)
		}
	}
	return out
}

var sixDigits = regexp.MustCompile(`\d{6,}`)

// AssertClean fails when a failure line holds anything it must never
// hold: a run of 6 or more digits (except the typed codes allowed), an @,
// "http", or any of a leaky error's private things.
func AssertClean(t *testing.T, line string, allowedCodes ...string) {
	t.Helper()
	rest := line
	for _, c := range allowedCodes {
		rest = strings.ReplaceAll(rest, c, "")
	}
	if sixDigits.MatchString(rest) {
		t.Errorf("a run of 6+ digits in %q", line)
	}
	for _, bad := range []string{"@", "http", LeakyID, LeakyEmail, "example", "555", "invented cafe", "cafe"} {
		if strings.Contains(line, bad) {
			t.Errorf("%q holds %q", line, bad)
		}
	}
}
