package instagram

import (
	"encoding/json"

	"github.com/matwhiting/pllum-connect/internal/store"
	"github.com/matwhiting/pllum-connect/internal/wire"
	"github.com/matwhiting/pllum-connect/internal/writefail"
)

// Instagram's steps (writefail), in the order a write meets them:
//
//	request  Pllum's request is not one Instagram can take
//	gate     the pace or the sign-in refused before any request
//	chat     the chat, or the line written about, is not held or not writable
//	file     the file can't be read, is too large or isn't a photo or video
//	store    the helper's own store failed
//	writer   no client was signed in when its turn came
//	route    FetchThreadID: the chat's Instagram thread IDs (or a new chat's thread)
//	create   CreateGroup, a new group's
//	upload   the file's upload
//	send     the message, the reaction, the read receipt or the mute
//	confirm  MarkReadValidation, after the read receipt
//	stopped  the helper stopped before its turn, or a restart cut it off

// failures is Instagram's failed-write lines.
func (g *Instagram) failures() *writefail.Log { return writefail.For(g.dir, Name) }

// fail marks a write the outbox sends failed with kind at step, and writes
// its line; cause is what made it (nil when nothing did). Nothing waits on
// the answer, so the line is written here.
func (g *Instagram) fail(id string, kind wire.Kind, step string, cause error) {
	o, ok, _ := g.st.Outgoing(Name, id)
	_ = g.st.FailOutgoing(Name, id, string(kind), step)
	if ok {
		g.failures().RecordStep(g.clock.Now(), writeOf(o), step, kind, writefail.CauseOf(cause))
	}
}

// failRow marks a write failed with kind at step, writing no line: its
// caller returns the error to Pllum, and the server writes the line.
func (g *Instagram) failRow(id string, kind wire.Kind, step string) {
	_ = g.st.FailOutgoing(Name, id, string(kind), step)
}

// noteUnclear writes the line of a write that may have reached Meta all
// the same, and is left as it is (sending, or unknown): never sent again,
// so Pllum hears unclear or unknown. Its row keeps no step: it has not
// failed.
func (g *Instagram) noteUnclear(id, step string, cause error) {
	if o, ok, _ := g.st.Outgoing(Name, id); ok {
		g.failures().RecordStep(g.clock.Now(), writeOf(o), step, wire.Unclear, writefail.CauseOf(cause))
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
