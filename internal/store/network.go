package store

import (
	"database/sql"
	"errors"
	"strings"
)

// PutPendingHistory keeps one history notification (as the network's own
// bytes) until it has been downloaded and stored, so it survives a restart
// between WhatsApp's acknowledgement and the download. The same bytes already
// waiting are not kept twice.
func (s *Store) PutPendingHistory(network string, blob []byte) error {
	if network == "" || len(blob) == 0 {
		return errBadRequest
	}
	return s.write(func(tx *sql.Tx) error {
		_, err := tx.Exec(`INSERT INTO pending_history (network, id, blob)
				SELECT ?1, COALESCE((SELECT MAX(id) FROM pending_history WHERE network = ?1), 0) + 1, ?2
				WHERE NOT EXISTS (SELECT 1 FROM pending_history WHERE network = ?1 AND blob = ?2)`,
			network, blob)
		return err
	})
}

// NextPendingHistory is the oldest history notification still waiting; ok
// is false when none is.
func (s *Store) NextPendingHistory(network string) (id int64, blob []byte, ok bool, err error) {
	if err := s.ready(); err != nil {
		return 0, nil, false, err
	}
	err = s.db.QueryRow(`SELECT id, blob FROM pending_history WHERE network = ? ORDER BY id LIMIT 1`,
		network).Scan(&id, &blob)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil, false, nil
	}
	if err != nil {
		return 0, nil, false, dbErr(err)
	}
	return id, blob, true, nil
}

// DeletePendingHistory drops a history notification once its lines are
// stored.
func (s *Store) DeletePendingHistory(network string, id int64) error {
	return s.write(func(tx *sql.Tx) error {
		_, err := tx.Exec(`DELETE FROM pending_history WHERE network = ? AND id = ?`, network, id)
		return err
	})
}

// LineTime is the time of a line the chat (or the chat an alias names)
// holds and shows; ok is false for a line it does not hold, or holds only as
// news about the line (an early row).
func (s *Store) LineTime(network, chatID, msgID string) (ms int64, ok bool) {
	if s.ready() != nil || chatID == "" || msgID == "" {
		return 0, false
	}
	chat, err := resolve(s.db, network, chatID)
	if err != nil {
		return 0, false
	}
	err = s.db.QueryRow(`SELECT ts_ms FROM messages
			WHERE network = ? AND chat_id = ? AND msg_id = ? AND early = 0 AND ts_ms > 0`,
		network, chat, msgID).Scan(&ms)
	if err != nil {
		return 0, false
	}
	return ms, true
}

// OldestLine is the time and ID of the oldest line a chat (or the chat an
// alias names) holds whose ID starts with idPrefix (a network's own lines,
// not another's in the same chat); ok is false when it holds none.
func (s *Store) OldestLine(network, chatID, idPrefix string) (ms int64, id string, ok bool) {
	if s.ready() != nil || chatID == "" {
		return 0, "", false
	}
	chat, err := resolve(s.db, network, chatID)
	if err != nil {
		return 0, "", false
	}
	err = s.db.QueryRow(`SELECT ts_ms, msg_id FROM messages
			WHERE network = ? AND chat_id = ? AND early = 0 AND ts_ms > 0 AND substr(msg_id, 1, ?) = ?
			ORDER BY ts_ms, rid LIMIT 1`,
		network, chat, len(idPrefix), idPrefix).Scan(&ms, &id)
	if err != nil {
		return 0, "", false
	}
	return ms, id, true
}

// Raw is what the network kept with a line to fetch its media later. A line
// the chat does not hold is notFound; one held with nothing kept is empty.
func (s *Store) Raw(network, chatID, msgID string) ([]byte, error) {
	if err := s.ready(); err != nil {
		return nil, err
	}
	if chatID == "" || msgID == "" {
		return nil, errBadRequest
	}
	chat, err := resolve(s.db, network, chatID)
	if err != nil {
		return nil, dbErr(err)
	}
	var raw []byte
	err = s.db.QueryRow(`SELECT raw FROM messages WHERE network = ? AND chat_id = ? AND msg_id = ?`,
		network, chat, msgID).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, errNotFound
	}
	if err != nil {
		return nil, dbErr(err)
	}
	return raw, nil
}

// ChatOrder is the place of a chat (or the chat an alias names) in the order
// chats were made: a chat made earlier has a lower order. ok is false for a
// chat the store does not hold.
func (s *Store) ChatOrder(network, chatID string) (order int64, ok bool) {
	if s.ready() != nil || chatID == "" {
		return 0, false
	}
	chat, err := resolve(s.db, network, chatID)
	if err != nil {
		return 0, false
	}
	if err := s.db.QueryRow(`SELECT rid FROM chats WHERE network = ? AND chat_id = ?`, network, chat).Scan(&order); err != nil {
		return 0, false
	}
	return order, true
}

// NetworkValue is a value a network keeps for itself (its client's state,
// where it got to), in the meta table under "<network>.<name>"; ok is false
// when none is kept.
func (s *Store) NetworkValue(network, name string) (value string, ok bool, err error) {
	if err := s.ready(); err != nil {
		return "", false, err
	}
	if network == "" || name == "" {
		return "", false, errBadRequest
	}
	err = s.db.QueryRow(`SELECT value FROM meta WHERE key = ?`, network+"."+name).Scan(&value)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, dbErr(err)
	}
	return value, true, nil
}

// NetworkValueNamed is the name of the one value of the network's, under
// prefix, that holds value (a reverse lookup of a map the network keeps as
// "<prefix><key>" → value); ok is false when none holds it, or more than
// one does (it would be a guess).
func (s *Store) NetworkValueNamed(network, prefix, value string) (name string, ok bool, err error) {
	if err := s.ready(); err != nil {
		return "", false, err
	}
	if network == "" || prefix == "" || value == "" {
		return "", false, errBadRequest
	}
	from := network + "." + prefix
	rows, err := s.db.Query(`SELECT key FROM meta WHERE key >= ? AND key < ? AND value = ? LIMIT 2`,
		from, from+"\uffff", value)
	if err != nil {
		return "", false, dbErr(err)
	}
	defer rows.Close()
	var keys []string
	for rows.Next() {
		var k string
		if err := rows.Scan(&k); err != nil {
			return "", false, dbErr(err)
		}
		keys = append(keys, k)
	}
	if err := rows.Err(); err != nil {
		return "", false, dbErr(err)
	}
	if len(keys) != 1 {
		return "", false, nil
	}
	return strings.TrimPrefix(keys[0], network+"."), true, nil
}

// PutNetworkValue keeps a network's value under "<network>.<name>"; an
// empty value removes it.
func (s *Store) PutNetworkValue(network, name, value string) error {
	if network == "" || name == "" {
		return errBadRequest
	}
	return s.write(func(tx *sql.Tx) error {
		if value == "" {
			_, err := tx.Exec(`DELETE FROM meta WHERE key = ?`, network+"."+name)
			return err
		}
		_, err := tx.Exec(`INSERT OR REPLACE INTO meta (key, value) VALUES (?, ?)`, network+"."+name, value)
		return err
	})
}

// SeenThrough marks his lines in a chat (or the chat an alias names) sent at
// or before throughMs as seen then, for a network whose read receipts say
// "read up to this time" rather than naming lines. A line already seen keeps
// its time.
func (s *Store) SeenThrough(network, chatID string, throughMs int64) error {
	return s.SeenThroughAt(network, chatID, throughMs, throughMs)
}

// LineState is what shows of one row: enough for a network to tell whether
// a write changed it (a hidden notice or an early row becoming a line, a
// different text or kind, an edit, a revoke) or was the same line again.
type LineState struct {
	Kind, Text                     string
	Hidden, Early, Deleted, Edited bool
}

// LineState is what shows of a row the chat (or the chat an alias names)
// holds, early rows included; ok is false when it holds none by that ID.
func (s *Store) LineState(network, chatID, msgID string) (LineState, bool) {
	if s.ready() != nil || chatID == "" || msgID == "" {
		return LineState{}, false
	}
	return lineState(s.db, network, chatID, msgID)
}

// lineState is LineState read through q.
func lineState(q querier, network, chatID, msgID string) (LineState, bool) {
	chat, err := resolve(q, network, chatID)
	if err != nil {
		return LineState{}, false
	}
	var st LineState
	err = q.QueryRow(`SELECT kind, COALESCE(text, ''), hidden, early, deleted, edited FROM messages
			WHERE network = ? AND chat_id = ? AND msg_id = ?`,
		network, chat, msgID).Scan(&st.Kind, &st.Text, &st.Hidden, &st.Early, &st.Deleted, &st.Edited)
	if err != nil {
		return LineState{}, false
	}
	return st, true
}

// SettlePlaceholder hides a line the chat (or the chat an alias names) holds
// under msgID only while it stands in for a message that couldn't be read
// (kind undecryptable or unavailable) and shows: news about another line
// (a reaction, an edit, an unsend) has come under that ID, so the message
// will never come back as a line of its own. A line of any other kind is
// left as it is. settled reports whether it hid one; settling again does
// nothing. The chat's newest line and unread count follow.
func (s *Store) SettlePlaceholder(network, chatID, msgID string) (settled bool, err error) {
	if network == "" || chatID == "" || msgID == "" {
		return false, errBadRequest
	}
	err = s.write(func(tx *sql.Tx) error {
		chat, ok, err := settlePlaceholder(tx, network, chatID, msgID)
		if err != nil || !ok {
			return err
		}
		settled = true
		return refresh(tx, network, chat)
	})
	if err != nil {
		return false, err
	}
	return settled, nil
}

// settlePlaceholder is SettlePlaceholder in tx, naming the chat; the chat
// is not refreshed here.
func settlePlaceholder(tx *sql.Tx, network, chatID, msgID string) (chat string, settled bool, err error) {
	chat, err = resolve(tx, network, chatID)
	if err != nil {
		return "", false, err
	}
	res, err := tx.Exec(`UPDATE messages SET hidden = 1
			WHERE network = ? AND chat_id = ? AND msg_id = ? AND hidden = 0
			AND kind IN ('undecryptable', 'unavailable')`, network, chat, msgID)
	if err != nil {
		return "", false, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return "", false, err
	}
	return chat, n > 0, nil
}

// HoldsUnreadable reports whether a chat (or the chat an alias names) still
// shows a line from someone that stands in for a message that couldn't be
// read (kind undecryptable or unavailable): not taken over by the message,
// not settled, not deleted.
func (s *Store) HoldsUnreadable(network, chatID string) bool {
	if s.ready() != nil || chatID == "" {
		return false
	}
	chat, err := resolve(s.db, network, chatID)
	if err != nil {
		return false
	}
	var one int
	err = s.db.QueryRow(`SELECT 1 FROM messages
			WHERE network = ? AND chat_id = ? AND from_me = 0 AND early = 0 AND hidden = 0 AND deleted = 0
			AND kind IN ('undecryptable', 'unavailable') LIMIT 1`, network, chat).Scan(&one)
	return err == nil
}

// ArchivedUnknown is every chat of the network whose archived state the
// store has not been told (archived NULL), by chat ID. Chats Beeper's copy
// alone holds are left out: no network names them.
func (s *Store) ArchivedUnknown(network string) ([]string, error) {
	if err := s.ready(); err != nil {
		return nil, err
	}
	if network == "" {
		return nil, errBadRequest
	}
	rows, err := s.db.Query(`SELECT chat_id FROM chats WHERE network = ? AND archived IS NULL AND chat_id NOT LIKE ? ORDER BY chat_id`,
		network, unplacedPrefix+"%")
	if err != nil {
		return nil, dbErr(err)
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, dbErr(err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return nil, dbErr(err)
	}
	return ids, nil
}
