package store

import (
	"database/sql"
	"errors"
	"strings"
)

// The outbox's states.
const (
	OutSending = "sending" // made and kept; not yet acknowledged
	OutSent    = "sent"    // the network acknowledged it
	OutFailed  = "failed"  // it did not go; Fail says why
	// OutUnknown: it may have reached the network, and is never sent again
	// (a Meta send cut off by a restart); a late answer may still settle it.
	OutUnknown = "unknown"
)

// Outgoing is one write a network makes, kept under the ID it made before
// sending. Request is the network's own record of what to send; Message is
// what it built from it (an upload done, a quote filled), kept before the
// send is tried, so a send cut off by a crash goes again unchanged.
type Outgoing struct {
	ID     string
	ChatID string
	Kind   string // what is sent: "message" or "reaction"
	State  string // OutSending, OutSent or OutFailed
	Fail   string // the error kind, when failed
	// FailStep is the step a failed write failed at (writefail's words),
	// when the network said; empty otherwise.
	FailStep string
	Txn      string // the caller's transaction ID, when it gave one
	Client   string // the caller's own key for a send, when it gave one
	LineID   string // the ID of the line the send became, once the network says; empty until then
	MadeMs   int64
	Request  []byte
	Message  []byte
}

// PutOutgoing keeps a new write as sending, or as failed (o.State OutFailed,
// with o.Fail) for one refused before it could go, kept so its key answers
// the same. An ID already kept is an error: each write has its own. So is a
// send key another row still holds, unless that row failed: the key moves
// to the new row, as the failed send is done.
func (s *Store) PutOutgoing(network string, o Outgoing) error {
	if network == "" || o.ID == "" || o.ChatID == "" || o.Kind == "" {
		return errBadRequest
	}
	return s.write(func(tx *sql.Tx) error {
		chat, err := resolve(tx, network, o.ChatID)
		if err != nil {
			return err
		}
		if o.Client != "" {
			if _, err := tx.Exec(`UPDATE outgoing SET client_id = NULL WHERE network = ? AND client_id = ? AND state = ?`,
				network, o.Client, OutFailed); err != nil {
				return err
			}
		}
		state, fail, step := OutSending, "", ""
		if o.State == OutFailed {
			state, fail, step = OutFailed, o.Fail, o.FailStep
		}
		_, err = tx.Exec(`INSERT INTO outgoing (network, msg_id, chat_id, kind, state, fail, fail_step, txn, made_ms, request, message, client_id)
				VALUES (?, ?, ?, ?, ?, NULLIF(?, ''), NULLIF(?, ''), NULLIF(?, ''), ?, ?, ?, NULLIF(?, ''))`,
			network, o.ID, chat, o.Kind, state, fail, step, o.Txn, o.MadeMs, nilIfEmpty(o.Request), nilIfEmpty(o.Message), o.Client)
		return err
	})
}

// SetOutgoingMessage keeps what the network built for a write.
func (s *Store) SetOutgoingMessage(network, id string, message []byte) error {
	if network == "" || id == "" || len(message) == 0 {
		return errBadRequest
	}
	return s.write(func(tx *sql.Tx) error {
		_, err := tx.Exec(`UPDATE outgoing SET message = ? WHERE network = ? AND msg_id = ?`, message, network, id)
		return err
	})
}

// SetOutgoingChat moves a write to the chat it turned out to be for (a new
// group's send, once the network has made the group), with its request as
// it now is, in one write.
func (s *Store) SetOutgoingChat(network, id, chatID string, request []byte) error {
	if network == "" || id == "" || chatID == "" || len(request) == 0 || strings.HasPrefix(chatID, unplacedPrefix) {
		return errBadRequest
	}
	return s.write(func(tx *sql.Tx) error {
		chat, err := resolve(tx, network, chatID)
		if err != nil {
			return err
		}
		_, err = tx.Exec(`UPDATE outgoing SET chat_id = ?, request = ? WHERE network = ? AND msg_id = ?`, chat, request, network, id)
		return err
	})
}

// SetOutgoingState moves a write to sent, failed (with the error kind, and
// no step: FailOutgoing keeps one) or unknown, or back to sending.
func (s *Store) SetOutgoingState(network, id, state, fail string) error {
	if network == "" || id == "" || (state != OutSending && state != OutSent && state != OutFailed && state != OutUnknown) {
		return errBadRequest
	}
	if state != OutFailed {
		fail = ""
	}
	return s.setOutgoingState(network, id, state, fail, "")
}

// FailOutgoing moves a write to failed with the error kind and the step it
// failed at.
func (s *Store) FailOutgoing(network, id, fail, step string) error {
	if network == "" || id == "" || fail == "" {
		return errBadRequest
	}
	return s.setOutgoingState(network, id, OutFailed, fail, step)
}

func (s *Store) setOutgoingState(network, id, state, fail, step string) error {
	return s.write(func(tx *sql.Tx) error {
		_, err := tx.Exec(`UPDATE outgoing SET state = ?, fail = NULLIF(?, ''), fail_step = NULLIF(?, '') WHERE network = ? AND msg_id = ?`,
			state, fail, step, network, id)
		return err
	})
}

// SetOutgoingLine keeps the ID of the line a send became, when it is not the
// ID the send was made with (a network that learns the line's own ID only
// after the send was acknowledged). An empty lineID clears it.
func (s *Store) SetOutgoingLine(network, id, lineID string) error {
	if network == "" || id == "" {
		return errBadRequest
	}
	return s.write(func(tx *sql.Tx) error {
		_, err := tx.Exec(`UPDATE outgoing SET line_id = NULLIF(?, '') WHERE network = ? AND msg_id = ?`, lineID, network, id)
		return err
	})
}

const outgoingColumns = `msg_id, chat_id, kind, state, COALESCE(fail, ''), COALESCE(txn, ''), made_ms, request, message,
	COALESCE(client_id, ''), COALESCE(line_id, ''), COALESCE(fail_step, '')`

func scanOutgoing(row interface{ Scan(...any) error }) (Outgoing, error) {
	var o Outgoing
	err := row.Scan(&o.ID, &o.ChatID, &o.Kind, &o.State, &o.Fail, &o.Txn, &o.MadeMs, &o.Request, &o.Message, &o.Client, &o.LineID, &o.FailStep)
	return o, err
}

func (s *Store) oneOutgoing(q string, args ...any) (Outgoing, bool, error) {
	if err := s.ready(); err != nil {
		return Outgoing{}, false, err
	}
	o, err := scanOutgoing(s.db.QueryRow(q, args...))
	if errors.Is(err, sql.ErrNoRows) {
		return Outgoing{}, false, nil
	}
	if err != nil {
		return Outgoing{}, false, dbErr(err)
	}
	return o, true, nil
}

// Outgoing is the write kept under id; ok is false when there is none.
func (s *Store) Outgoing(network, id string) (Outgoing, bool, error) {
	return s.oneOutgoing(`SELECT `+outgoingColumns+` FROM outgoing WHERE network = ? AND msg_id = ?`, network, id)
}

// OutgoingTxn is the write kept for a caller's transaction ID.
func (s *Store) OutgoingTxn(network, txn string) (Outgoing, bool, error) {
	if txn == "" {
		return Outgoing{}, false, nil
	}
	return s.oneOutgoing(`SELECT `+outgoingColumns+` FROM outgoing WHERE network = ? AND txn = ?
			ORDER BY made_ms DESC, rowid DESC LIMIT 1`, network, txn)
}

// OutgoingClient is the send kept for a caller's send key.
func (s *Store) OutgoingClient(network, client string) (Outgoing, bool, error) {
	if client == "" {
		return Outgoing{}, false, nil
	}
	return s.oneOutgoing(`SELECT `+outgoingColumns+` FROM outgoing WHERE network = ? AND client_id = ?`, network, client)
}

// OutgoingSending is every write still sending, oldest first.
func (s *Store) OutgoingSending(network string) ([]Outgoing, error) {
	if err := s.ready(); err != nil {
		return nil, err
	}
	rows, err := s.db.Query(`SELECT `+outgoingColumns+` FROM outgoing WHERE network = ? AND state = ?
			ORDER BY made_ms, rowid`, network, OutSending)
	if err != nil {
		return nil, dbErr(err)
	}
	defer rows.Close()
	var out []Outgoing
	for rows.Next() {
		o, err := scanOutgoing(rows)
		if err != nil {
			return nil, dbErr(err)
		}
		out = append(out, o)
	}
	return out, dbErr(rows.Err())
}

// Line is one held line as a network needs it to write about it: to quote
// it, react to it, mark it read or fetch its media.
type Line struct {
	ID       string
	ChatID   string
	SenderID string
	FromMe   bool
	TimeMs   int64
	Kind     string
	Text     string
	Raw      []byte
}

const lineColumns = `msg_id, chat_id, sender_id, from_me, ts_ms, kind, COALESCE(text, ''), raw`

func scanLine(row interface{ Scan(...any) error }) (Line, error) {
	var l Line
	err := row.Scan(&l.ID, &l.ChatID, &l.SenderID, &l.FromMe, &l.TimeMs, &l.Kind, &l.Text, &l.Raw)
	return l, err
}

// Line is a line the chat (or the chat an alias names) holds; ok is false
// for one it does not hold, or holds only as news about it (an early row).
func (s *Store) Line(network, chatID, msgID string) (Line, bool, error) {
	if err := s.ready(); err != nil {
		return Line{}, false, err
	}
	chat, err := resolve(s.db, network, chatID)
	if err != nil {
		return Line{}, false, dbErr(err)
	}
	l, err := scanLine(s.db.QueryRow(`SELECT `+lineColumns+` FROM messages
			WHERE network = ? AND chat_id = ? AND msg_id = ? AND early = 0`, network, chat, msgID))
	if errors.Is(err, sql.ErrNoRows) {
		return Line{}, false, nil
	}
	if err != nil {
		return Line{}, false, dbErr(err)
	}
	return l, true, nil
}

// unreadLine is the SQL test for a line that counts as unread once it is
// after the read marker: an incoming line that shows, arrived directly, and
// is not one an older-history page brought. It is the one rule: the unread
// count (refreshAt), Unread (what a MarkRead marks) and NewestIncoming use
// it.
const unreadLine = visible + ` AND from_me = 0 AND source <> 'beeper' AND copied = 0 AND older = 0`

// NewestIncoming is the chat's newest incoming line that shows and is not
// one an older-history page brought (it could never be unread), Beeper's
// copies included.
func (s *Store) NewestIncoming(network, chatID string) (Line, bool, error) {
	if err := s.ready(); err != nil {
		return Line{}, false, err
	}
	chat, err := resolve(s.db, network, chatID)
	if err != nil {
		return Line{}, false, dbErr(err)
	}
	l, err := scanLine(s.db.QueryRow(`SELECT `+lineColumns+` FROM messages
			WHERE network = ? AND chat_id = ? AND `+visible+` AND from_me = 0 AND older = 0
			ORDER BY ts_ms DESC, rid DESC LIMIT 1`, network, chat))
	if errors.Is(err, sql.ErrNoRows) {
		return Line{}, false, nil
	}
	if err != nil {
		return Line{}, false, dbErr(err)
	}
	return l, true, nil
}

// Unread is the chat's unread lines up to and including throughMs, oldest
// first: the lines its unread count counts, no newer.
func (s *Store) Unread(network, chatID string, throughMs int64) ([]Line, error) {
	if err := s.ready(); err != nil {
		return nil, err
	}
	chat, err := resolve(s.db, network, chatID)
	if err != nil {
		return nil, dbErr(err)
	}
	rows, err := s.db.Query(`SELECT `+lineColumns+` FROM messages
			WHERE network = ? AND chat_id = ? AND `+unreadLine+` AND ts_ms <= ?
			AND ts_ms > (SELECT read_through_ms FROM chats WHERE network = ? AND chat_id = ?)
			ORDER BY ts_ms, rid`, network, chat, throughMs, network, chat)
	if err != nil {
		return nil, dbErr(err)
	}
	defer rows.Close()
	var out []Line
	for rows.Next() {
		l, err := scanLine(rows)
		if err != nil {
			return nil, dbErr(err)
		}
		out = append(out, l)
	}
	return out, dbErr(rows.Err())
}

// LineAfter is the line just after msgID in the chat (by time, then by
// arrival); ok is false when msgID is the newest or not held.
func (s *Store) LineAfter(network, chatID, msgID string) (Line, bool, error) {
	if err := s.ready(); err != nil {
		return Line{}, false, err
	}
	chat, err := resolve(s.db, network, chatID)
	if err != nil {
		return Line{}, false, dbErr(err)
	}
	l, err := scanLine(s.db.QueryRow(`SELECT `+lineColumns+` FROM messages
			WHERE network = ? AND chat_id = ? AND early = 0 AND (ts_ms, rid) >
				(SELECT ts_ms, rid FROM messages WHERE network = ? AND chat_id = ? AND msg_id = ? AND early = 0)
			ORDER BY ts_ms, rid LIMIT 1`, network, chat, network, chat, msgID))
	if errors.Is(err, sql.ErrNoRows) {
		return Line{}, false, nil
	}
	if err != nil {
		return Line{}, false, dbErr(err)
	}
	return l, true, nil
}

// OwnReaction is his reaction to a line, if he has one.
func (s *Store) OwnReaction(network, chatID, msgID string) (string, bool, error) {
	if err := s.ready(); err != nil {
		return "", false, err
	}
	chat, err := resolve(s.db, network, chatID)
	if err != nil {
		return "", false, dbErr(err)
	}
	var emoji string
	err = s.db.QueryRow(`SELECT emoji FROM reactions WHERE network = ? AND chat_id = ? AND msg_id = ? AND from_me = 1
			LIMIT 1`, network, chat, msgID).Scan(&emoji)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, dbErr(err)
	}
	return emoji, true, nil
}
