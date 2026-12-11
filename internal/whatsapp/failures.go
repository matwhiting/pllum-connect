package whatsapp

import (
	"encoding/json"

	"github.com/matwhiting/pllum-connect/internal/store"
	"github.com/matwhiting/pllum-connect/internal/wire"
	"github.com/matwhiting/pllum-connect/internal/writefail"
)

// WhatsApp's steps (writefail), in the order a write meets them:
//
//	request  Pllum's request is not one WhatsApp can take
//	gate     not connected (or still offline when a send's minute ran out), or a new chat's or group's cap or hold
//	chat     the chat, or the line written about, is not held or not one WhatsApp writes to
//	file     the file can't be read or is too large
//	store    the helper's own store failed
//	writer   no client was signed in when its turn came
//	lookup   a new chat's number: IsOnWhatsApp said no, or could not be asked
//	create   CreateGroup, a new group's
//	upload   the file's upload
//	send     the message, the reaction, the read receipt, the unread mark or the mute
//	stopped  he signed out, or a restart cut it off, before it went

// failures is WhatsApp's failed-write lines.
func (w *WhatsApp) failures() *writefail.Log { return writefail.For(w.dir, Name) }

// failRow marks a send failed with kind at step, writing no line: the
// error the send returns carries the step, and whoever hears it (the send
// loop, or the server for a reaction Pllum waits on) writes the line.
func (w *WhatsApp) failRow(id string, kind wire.Kind, step string) {
	_ = w.st.FailOutgoing(Name, id, string(kind), step)
}

// fail marks a send nothing waits on failed with kind at step, and writes
// its line; cause is what made it (nil when nothing did).
func (w *WhatsApp) fail(id string, kind wire.Kind, step string, cause error) {
	o, ok, _ := w.st.Outgoing(Name, id)
	w.failRow(id, kind, step)
	if ok {
		w.failures().RecordStep(w.clock.Now(), writeOf(o), step, kind, writefail.CauseOf(cause))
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
	case req.Group != nil || req.ToGroup:
		return writefail.NewGroup
	case req.NewChat:
		return writefail.NewChat
	case req.File != "":
		return writefail.SendFile
	}
	return writefail.Send
}

// stepErr is err (a wire kind) marked with the step it failed at,
// carrying cause for the failure line.
func stepErr(step string, err, cause error) error {
	return writefail.At(step, writefail.Caused(err, cause))
}

// errInFlight answers a send already being tried: unclear, as before, and
// no failure of its own (the try in flight settles it), so it writes no
// line, whether the network or the server would write it.
var errInFlight = writefail.NoLine(&wire.Error{Kind: wire.Unclear})
