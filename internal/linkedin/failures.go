package linkedin

import (
	"encoding/json"

	"github.com/matwhiting/pllum-connect/internal/store"
	"github.com/matwhiting/pllum-connect/internal/wire"
	"github.com/matwhiting/pllum-connect/internal/writefail"
)

// LinkedIn's steps (writefail), in the order a write meets them:
//
//	request  Pllum's request is not one LinkedIn can take
//	gate     not signed in, LinkedIn's pause (before its request, too), or a new chat's or group's cap or hold
//	chat     the chat, or the line written about, is not held or not on LinkedIn
//	file     the file can't be read or is too large
//	store    the helper's own store failed
//	writer   no client was signed in (or LinkedIn paused) when its turn came
//	lookup   a new chat's or group's person was never named by a listing
//	create   NewChat or NewGroupChat, which carry the first message
//	upload   the file's upload
//	send     the message, the reaction, or marking read or unread
//	stopped  the helper stopped before its turn, a restart cut it off, or the run ended before its request

// failures is LinkedIn's failed-write lines.
func (l *LinkedIn) failures() *writefail.Log { return writefail.For(l.dir, Name) }

// fail marks a write the outbox sends failed with kind at step, and writes
// its line; cause is what made it (nil when nothing did).
func (l *LinkedIn) fail(id string, kind wire.Kind, step string, cause error) {
	o, ok, _ := l.st.Outgoing(Name, id)
	_ = l.st.FailOutgoing(Name, id, string(kind), step)
	if ok {
		l.failures().RecordStep(l.clock.Now(), writeOf(o), step, kind, writefail.CauseOf(cause))
	}
}

// failRow is fail without the line: its caller returns the error to
// Pllum, and the server writes the line.
func (l *LinkedIn) failRow(id string, kind wire.Kind, step string) {
	_ = l.st.FailOutgoing(Name, id, string(kind), step)
}

// noteUnclear writes the line of a write that may have reached LinkedIn
// all the same, left unknown and never sent again. Its row keeps no step:
// it has not failed.
func (l *LinkedIn) noteUnclear(id, step string, cause error) {
	if o, ok, _ := l.st.Outgoing(Name, id); ok {
		l.failures().RecordStep(l.clock.Now(), writeOf(o), step, wire.Unclear, writefail.CauseOf(cause))
	}
}

// writeOf is the write kind of an outbox row.
func writeOf(o store.Outgoing) string {
	if o.Kind == outReaction {
		return writefail.React
	}
	var req sendRequest
	_ = json.Unmarshal(o.Request, &req)
	switch {
	case req.NewGroup || len(req.Members) > 0:
		return writefail.NewGroup
	case req.NewChat:
		return writefail.NewChat
	case req.File != "":
		return writefail.SendFile
	}
	return writefail.Send
}

// causeOf is what made a request fail: the client's own error when it was
// asked, else why it was not.
func causeOf(ran bool, raw, err error) error {
	if ran && raw != nil {
		return raw
	}
	return err
}

// stepErr is writeErr marked with the step it failed at (askedStep),
// carrying what made it for the failure line.
func stepErr(step string, ran bool, raw, err error) error {
	return writefail.At(askedStep(step, ran, err), writefail.Caused(writeErr(ran, raw, err), causeOf(ran, raw, err)))
}

// askedStep is the step a write failed at when its request was step: step
// itself once the request was asked (ran), else why it never was, err from
// gate: LinkedIn's pause (gate), or the run ended, by a sign-out or a
// restart (stopped).
func askedStep(step string, ran bool, err error) string {
	switch {
	case ran:
		return step
	case wire.KindOf(err) == wire.RateLimited:
		return writefail.StepGate
	}
	return writefail.StepStopped
}
