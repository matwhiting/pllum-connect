// Package network is what each network the helper runs implements.
// Reads are answered from the shared store; a network only writes into it.
package network

import (
	"context"
	"fmt"
	"time"

	"github.com/matwhiting/pllum-connect/internal/meta"
	"github.com/matwhiting/pllum-connect/internal/wire"
)

// Emit writes one event line: {"event":"<name>","network":"<name>",…}.
// It is safe to call from any goroutine.
type Emit func(event map[string]any)

// For is the emit to give the network called name: each event goes out with
// "network" set to name, whatever the network put there. The server drops an
// event whose "network" is not one of its networks, so every network is made
// with its own emit.For(<its Name()>).
func (e Emit) For(name string) Emit {
	return func(event map[string]any) {
		stamped := make(map[string]any, len(event)+1)
		for k, v := range event {
			stamped[k] = v
		}
		stamped["network"] = name
		e(stamped)
	}
}

// State is a network's connection state, as `status` and the `state` event
// report it.
type State string

// The states of protocol 1.
const (
	NotConnected    State = "notConnected"
	Linking         State = "linking"
	Connecting      State = "connecting"
	CatchingUp      State = "catchingUp"
	Live            State = "live"
	Offline         State = "offline"
	ReconnectNeeded State = "reconnectNeeded"
	Outdated        State = "outdated"
	Banned          State = "banned"
)

// Status is what `status` answers. An empty SelfChatID is sent as null.
type Status struct {
	State      State
	SelfChatID string
	// Encrypted is how a network's end-to-end encrypted connection is
	// ("notRegistered", "connecting", "live", "failed"); empty for a
	// network that has none, and then left out.
	Encrypted string
}

// LoginParams are `login`'s params besides `network`.
type LoginParams struct {
	Method  string  // "qr", or "session" with Session
	Session Session // cookie name → value, for "session"; nil for "qr"
}

// Session is a website session: cookie name → value. The values sign him in,
// so it never prints them: every fmt verb, on it or on a struct holding it,
// gives "[session redacted]".
type Session map[string]string

const redacted = "[session redacted]"

func (Session) String() string   { return redacted }
func (Session) GoString() string { return redacted }

// Format covers the verbs String and GoString do not (%d, %x and the rest).
func (Session) Format(f fmt.State, _ rune) { _, _ = f.Write([]byte(redacted)) }

// The login methods of protocol 1.
const (
	LoginQR      = "qr"
	LoginSession = "session"
)

// Outgoing is one `send`: to a held chat (ChatID), to a person by their
// address on the network (To), which may start a new one-to-one, or to
// several people (Group), which may start a new group. Exactly one is set.
type Outgoing struct {
	ChatID   string
	To       *Recipient
	Group    *NewGroup
	Text     string
	ReplyTo  string // a message ID, or empty
	File     string // an absolute path, or empty
	FileName string
	// ClientID is the caller's own key for this send: a send repeated with
	// it (its answer was lost) gives the same message ID and sends nothing
	// more, unless the first one failed.
	ClientID string
}

// SendState is what `sendStatus` answers. Kind is set only when State is
// SendFailed, and FailStep with it when the network kept the step the send
// failed at (writefail's words). ChatID is the chat a send by address (To or Group) went to,
// once the store holds it, and NotAdded how many of a new group's members
// the network would not add; each is left out of the answer when unset.
type SendState struct {
	State    string
	Kind     wire.Kind
	FailStep string
	ChatID   string
	NotAdded int
}

// The send states of protocol 1.
const (
	SendSending = "sending"
	SendSent    = "sent"
	SendFailed  = "failed"
	SendUnknown = "unknown"
)

// Network is one network the helper runs. Errors returned are *wire.Error so
// they carry a fixed kind; anything else is sent as internal.
type Network interface {
	Name() string                    // "whatsapp"
	Start(ctx context.Context) error // connects if signed in; returns at once
	Status() Status                  // State, SelfChatID
	Login(ctx context.Context, p LoginParams) error
	CancelLogin()
	Logout(ctx context.Context) error
	Nudge()
	Send(ctx context.Context, m Outgoing) (messageID string, err error)
	SendState(messageID string) SendState
	// SendFor is the message ID of the send kept under the caller's key,
	// or "" when there is none; an error when it can't say.
	SendFor(clientID string) (string, error)
	React(ctx context.Context, chatID, messageID, emoji, transactionID string) error
	MarkRead(ctx context.Context, chatID, through string) error
	MarkUnread(ctx context.Context, chatID string) error
	SetMuted(ctx context.Context, chatID string, muted bool) error
	Media(ctx context.Context, chatID, messageID string) (path string, err error)
	Stop()
}

// The interfaces below are optional: a network implements the ones it has,
// and server checks for them with a type assertion, answering `unsupported`
// (or doing nothing) for a network without. Step 2's Network is unchanged.

// SignInPager is a network that signs in through a website: `signIn` answers
// with its page, and Pllum shows it and sends the cookies back as a `login`
// of method "session".
type SignInPager interface {
	SignIn() meta.SignInPage
}

// OlderPages is a network that can fetch history older than what the store
// holds. server calls FetchOlder when `messages` reaches the oldest stored
// line of a chat that is not historyComplete, at most once per chat per 10 s,
// and not again while one is running; never for a `messages` with storeOnly.
// It returns how many lines it added.
type OlderPages interface {
	FetchOlder(ctx context.Context, chatID string) (added int, err error)
}

// ScrollBack is a network that wants to know when Pllum reads older lines
// of a chat (a messages page with before, or one that reached the oldest
// stored line; never a storeOnly page), so its history queue can step aside. It carries no chat:
// the queue yields for the whole network.
type ScrollBack interface {
	ScrolledBack()
}

// ChatFinder is a network that can say, from its store alone, which held
// one-to-one is with a person: by their number (WhatsApp: the number's chat,
// or the LID it maps to) or their ID on the network. It asks the network
// nothing. ok is false when no one-to-one with them is held.
type ChatFinder interface {
	ChatWith(ctx context.Context, to Recipient) (chatID string, ok bool, err error)
}

// NewChatSender is a network that sends to a person by address (m.To set,
// m.ChatID empty): into the one-to-one held with them, else as a new chat,
// counted against the network's daily cap (NewChats). chatID is the chat it
// went to, empty when there is none (the address is not on the network).
type NewChatSender interface {
	SendTo(ctx context.Context, m Outgoing) (messageID, chatID string, err error)
}

// GroupFinder is a network that can say, from its store alone, which held
// group is with exactly these people and him: a writable group chat whose
// members other than him are exactly members, each by any ID the network
// may hold them under, the newest if several. It asks the network nothing,
// and needs no flag. ok is false when no such group is held.
type GroupFinder interface {
	GroupWith(ctx context.Context, members []Recipient) (chatID string, ok bool, err error)
}

// NewGroupSender is a network that sends to several people (m.Group set,
// m.ChatID and m.To empty): into the group held with exactly them, else as
// a new group, counted against the network's daily caps (NewChats.TakeGroup)
// and only when --new-groups names the network (else unsupported). chatID
// is the group it went to, empty until the store holds it.
type NewGroupSender interface {
	SendToGroup(ctx context.Context, m Outgoing) (messageID, chatID string, err error)
}

// QueueHolder is a network whose history queue, new chats and people
// searches another network's pushback holds too: Instagram and Messenger
// are both Meta's (one account provider, one Mac), so a pushback on either
// quiets both queues and both networks' new chats and searches. Holding one
// this way is the receiving end only: it never passes the hold on.
type QueueHolder interface {
	HoldQueue(kind wire.Kind)
}

// EncryptedHistory is a network whose end-to-end encrypted history is
// restored with a PIN. HistoryState is "noBackup", "needsPIN", "restored" or
// "skipped". RestoreHistory takes the PIN as typed; an empty pin skips the
// restore. A wrong PIN is a *wire.Error of kind PinWrong (with
// AttemptsRemaining when known); too many is PinLimit.
type EncryptedHistory interface {
	HistoryState() string
	RestoreHistory(ctx context.Context, pin []byte) error
}

// Gate is a network with a gate: counts, and only counts, that say whether
// it can move off Beeper (Messenger's encrypted chats, step 3's Task B0).
// The server answers the hidden method `gateCounts` with them only when the
// helper is started with --gate; otherwise the method does not exist.
type Gate interface {
	GateCounts() any
}

// Contact is one person in a network's own contact store, as the linked
// device holds it. ID is how the network names the person as a sender or
// member; Phone is a real phone number in E.164 with its "+", or empty when
// none is known (a WhatsApp LID is never one). Any other field may be empty.
type Contact struct {
	ID           string
	Phone        string
	Name         string // the name he saved the person under on his phone
	PushName     string // the name the person gave themselves
	BusinessName string
}

// ContactLister is a network whose linked device keeps a contact store of
// its own (WhatsApp). Contacts reads it as it is, sorted by ID, and makes no
// request to the network. Before sign-in it is a *wire.Error of kind
// NotConnected.
type ContactLister interface {
	Contacts(ctx context.Context) ([]Contact, error)
}

// FoundPerson is one person a people search returned, as the network gave
// them: ID is how the network names them (Instagram's ID, Messenger's
// FBID, LinkedIn's member ID); Username and Detail may be empty. It lives
// only in the request's memory: nothing of it is stored or logged.
type FoundPerson struct {
	ID, Name, Username, Detail string
	Verified                   bool
}

// SearchesLeft is how many people searches the network may still make:
// this rolling hour and this local day. Until is zero when one may go now,
// else when the next may (a hold's end, the hour's oldest search plus an
// hour, or the next local midnight, whichever is latest).
type SearchesLeft struct {
	Hour, Day int
	Until     time.Time
}

// PeopleSearcher is a network that searches people as its own web app's
// new-message typeahead does: one request per search, never retried,
// counted by its Searches (at most one at a time, SearchesPerHour and
// SearchesPerDay), and only when --people-search names it. query is already
// CleanQuery's. SearchesLeft reads the counts and sends nothing.
type PeopleSearcher interface {
	SearchPeople(ctx context.Context, query string) ([]FoundPerson, error)
	SearchesLeft() SearchesLeft
}
