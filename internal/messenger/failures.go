package messenger

import (
	"encoding/json"

	"github.com/matwhiting/pllum-connect/internal/store"
	"github.com/matwhiting/pllum-connect/internal/wire"
	"github.com/matwhiting/pllum-connect/internal/writefail"
)

// Messenger's steps (writefail), in the order a write meets them:
//
//	request  Pllum's request is not one Messenger can take
//	gate     the pace, the sign-in, the encrypted side or a new chat's cap refused before any request
//	chat     the chat, or the line written about, is not held or not writable
//	file     the file can't be read or is too large
//	store    the helper's own store failed
//	writer   no client was signed in when its turn came
//	lookup   a new chat's person was never named by a listing
//	create   CreateThreadTask, CreateWhatsAppThreadTask or their follow-ups (a new chat), or CreateGroupTask (a new group)
//	upload   the file's upload (unencrypted or encrypted)
//	send     the message, the reaction, the read receipt or the mute
//	stopped  the helper stopped before its turn, or a restart cut it off

// The causes of a refusal Meta gave in an answer rather than an error,
// named by type so the failure line can say which (their text is Meta's,
// and never read).
type (
	// markedFailed: Meta marked the optimistic message failed.
	markedFailed struct{}
	// failedTask: Meta answered that the send's task failed.
	failedTask struct{}
	// taskRefused: an error row in answer to a new chat's or group's task,
	// with Meta's code.
	taskRefused struct{ code int64 }
)

func (markedFailed) Error() string    { return "marked failed" }
func (failedTask) Error() string      { return "task failed" }
func (e taskRefused) Error() string   { return "task refused" }
func (e taskRefused) FailCode() int64 { return e.code }

// failures is Messenger's failed-write lines.
func (m *Messenger) failures() *writefail.Log { return writefail.For(m.dir, Name) }

// fail marks a write still sending failed with kind at step, and writes
// its line; cause is what made it (nil when nothing did). One already
// settled (by its echo) stays as it is, and writes nothing.
func (m *Messenger) fail(id string, kind wire.Kind, step string, cause error) {
	o, ok, err := m.st.Outgoing(Name, id)
	if err == nil && ok && o.State != store.OutSending {
		return
	}
	_ = m.st.FailOutgoing(Name, id, string(kind), step)
	if ok {
		m.failures().RecordStep(m.clock.Now(), writeOf(o), step, kind, writefail.CauseOf(cause))
	}
}

// failRow is fail without the line: its caller returns the error to
// Pllum, and the server writes the line.
func (m *Messenger) failRow(id string, kind wire.Kind, step string) {
	if o, ok, err := m.st.Outgoing(Name, id); err == nil && ok && o.State != store.OutSending {
		return
	}
	_ = m.st.FailOutgoing(Name, id, string(kind), step)
}

// noteUnclear writes the line of a write that may have reached Meta all
// the same, and is left as it is (sending, or unknown): never sent again,
// so Pllum hears unclear or unknown. Its row keeps no step: it has not
// failed. Nothing is written without a cause (an answer still to come is
// no failure).
func (m *Messenger) noteUnclear(id, step string, cause error) {
	if cause == nil {
		return
	}
	if o, ok, _ := m.st.Outgoing(Name, id); ok {
		m.failures().RecordStep(m.clock.Now(), writeOf(o), step, wire.Unclear, writefail.CauseOf(cause))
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

// stepErr is writeErr marked with the step it failed at, carrying what
// made it for the failure line.
func stepErr(step string, ran bool, raw, err error) error {
	cause := err
	if ran {
		cause = raw
	}
	return writefail.At(step, writefail.Caused(writeErr(ran, raw, err), cause))
}
