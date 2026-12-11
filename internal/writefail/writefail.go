// Package writefail is every failed write's line in its network's
// diagnostics file (diag): which write it was, the step it failed at, the
// kind Pllum was told, and a scrubbed cause.
//
//	2026-12-11T00:23:55Z instagram send failed at route as refused: *types.GraphQLError code 1675030
//
// The cause is built only from typed fields: each error's Go type name (or,
// for a library's sentinel error, its Go name), an HTTP status, and a
// network's numeric error code. It never holds an error's text, so it never
// holds an ID, a number, an address, a name, a URL, a token or a word of a
// message. A write kind's step is written at most once a minute per
// network; the next line counts the ones dropped ("; +3 more").
package writefail

import (
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/matwhiting/pllum-connect/internal/diag"
	"github.com/matwhiting/pllum-connect/internal/wire"
)

// The write kinds.
const (
	Send     = "send"      // a message to a held chat
	SendFile = "send-file" // a message with a file
	NewChat  = "new-chat"  // a message that may start a one-to-one
	NewGroup = "new-group" // a message that may start a group
	React    = "react"     // a reaction, or taking one back
	Read     = "read"      // a read receipt
	Unread   = "unread"    // marking a chat unread
	Mute     = "mute"      // muting or unmuting
)

var writes = set(Send, SendFile, NewChat, NewGroup, React, Read, Unread, Mute)

// The steps a write fails at. Each network uses the ones it has
// (PROTOCOL.md, Diagnostics, lists them per network).
const (
	StepRequest = "request" // the request itself: bad, or a write the network does not have
	StepGate    = "gate"    // refused before asking: not signed in, paused, held, or over a cap
	StepChat    = "chat"    // the chat, or the line written about, is not held, or not one the network can write to
	StepFile    = "file"    // the file could not be read, is too large, or is not a kind that is sent
	StepStore   = "store"   // the helper's own store failed
	StepWriter  = "writer"  // no signed-in client to ask
	StepRoute   = "route"   // the network's own address for the chat could not be had
	StepLookup  = "lookup"  // the person a new chat is for could not be found
	StepCreate  = "create"  // the new chat or group could not be made
	StepUpload  = "upload"  // the file's upload
	StepSend    = "send"    // the write's own request
	StepConfirm = "confirm" // a second request the write needs after its own (Instagram's read receipt validation)
	StepStopped = "stopped" // the helper stopped (or was stopped) before or while it went
	StepOther   = "other"   // no step was marked
)

var steps = set(StepRequest, StepGate, StepChat, StepFile, StepStore, StepWriter, StepRoute, StepLookup, StepCreate,
	StepUpload, StepSend, StepConfirm, StepStopped, StepOther)

func set(words ...string) map[string]bool {
	m := make(map[string]bool, len(words))
	for _, w := range words {
		m[w] = true
	}
	return m
}

// Error is a write's error marked with the step it failed at and the
// underlying error that made it. It behaves as the error it wraps:
// Error() is its text, and Unwrap reaches it alone, so errors.Is, errors.As
// and wire.KindOf answer as before. The cause is read only by CauseOf.
type Error struct {
	step   string
	err    error
	cause  error
	noLine bool
}

func (e *Error) Error() string { return e.err.Error() }
func (e *Error) Unwrap() error { return e.err }

// At marks err with the step it failed at; one already marked keeps its
// step (the innermost mark is the step). A nil err is nil.
func At(step string, err error) error {
	if err == nil {
		return nil
	}
	if StepOf(err) != "" {
		return err
	}
	return &Error{step: step, err: err}
}

// Caused is err, carrying cause, the error that made it (a library's error
// the network turned into a kind), for the line only: nothing else sees
// it. A cause that carries one of its own gives that one. A nil err is
// nil; a nil cause is err as it is.
func Caused(err, cause error) error {
	if err == nil || cause == nil {
		return err
	}
	return &Error{err: err, cause: CauseOf(cause)}
}

// NoLine marks err as no failure of its own: a write already being tried,
// whose own try settles it and writes its line if it fails. Record writes
// nothing for it; everything else sees err as it is. A nil err is nil.
func NoLine(err error) error {
	if err == nil {
		return nil
	}
	return &Error{err: err, noLine: true}
}

// IsNoLine reports whether err is marked NoLine.
func IsNoLine(err error) bool {
	for e := err; e != nil; e = errors.Unwrap(e) {
		if m, ok := e.(*Error); ok && m.noLine {
			return true
		}
	}
	return false
}

// StepOf is the step err is marked with, or "".
func StepOf(err error) string {
	for e := err; e != nil; e = errors.Unwrap(e) {
		if m, ok := e.(*Error); ok && m.step != "" {
			return m.step
		}
	}
	return ""
}

// CauseOf is the cause err carries, or err itself when it carries none.
func CauseOf(err error) error {
	for e := err; e != nil; e = errors.Unwrap(e) {
		if m, ok := e.(*Error); ok && m.cause != nil {
			return m.cause
		}
	}
	return err
}

// Log is one network's failed-write lines, written to its diagnostics
// file. Every writer of one network shares one Log (For), so the rate
// holds across them.
type Log struct {
	network string
	file    *diag.File

	mu   sync.Mutex
	last map[string]time.Time // write+step → when its last line was written
	drop map[string]int       // write+step → lines dropped since
}

var (
	logsMu sync.Mutex
	logs   = map[string]*Log{}
)

// For is the failure log of network, in its diagnostics file under the
// data folder dir.
func For(dir, network string) *Log {
	f := diag.For(dir, network)
	logsMu.Lock()
	defer logsMu.Unlock()
	l, ok := logs[f.Path()]
	if !ok {
		l = &Log{network: network, file: f, last: map[string]time.Time{}, drop: map[string]int{}}
		logs[f.Path()] = l
	}
	return l
}

// Every is the least time between two lines of one write kind's step.
const Every = time.Minute

// Record writes the line for a write that failed with err: the step err is
// marked with (else other), the kind Pllum was told (wire.KindOf), and the
// cause it carries. A nil err, or one marked NoLine, writes nothing.
func (l *Log) Record(now time.Time, write string, err error) {
	if err == nil || IsNoLine(err) {
		return
	}
	l.RecordStep(now, write, StepOf(err), wire.KindOf(err), CauseOf(err))
}

// RecordStep writes the line for a write that failed at step as kind,
// made by raw (nil when nothing underlies the kind).
func (l *Log) RecordStep(now time.Time, write, step string, kind wire.Kind, raw error) {
	if l == nil {
		return
	}
	if !writes[write] {
		write = "other"
	}
	if !steps[step] {
		step = StepOther
	}
	kind = wire.KindOf(&wire.Error{Kind: kind})
	key := write + " " + step
	l.mu.Lock()
	if last, ok := l.last[key]; ok && now.Sub(last) < Every && !now.Before(last) {
		l.drop[key]++
		l.mu.Unlock()
		return
	}
	dropped := l.drop[key]
	l.last[key], l.drop[key] = now, 0
	l.mu.Unlock()

	line := fmt.Sprintf("%s %s failed at %s as %s: %s", word(l.network), write, step, kind, Cause(raw))
	if dropped > 0 {
		line += fmt.Sprintf("; +%d more", dropped)
	}
	l.file.Line(now, line)
}

// word keeps a network's name to letters, as every network's is.
func word(s string) string {
	return strings.Map(func(r rune) rune {
		if r >= 'a' && r <= 'z' {
			return r
		}
		return -1
	}, s)
}
