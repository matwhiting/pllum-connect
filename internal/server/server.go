// Package server speaks protocol 1 over a pair of streams: it reads one
// request per line, answers each on its own goroutine, and writes responses
// and events one line at a time. See PROTOCOL.md.
package server

import (
	"bufio"
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"path/filepath"
	"runtime/debug"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/matwhiting/pllum-connect/internal/diag"
	"github.com/matwhiting/pllum-connect/internal/network"
	"github.com/matwhiting/pllum-connect/internal/sealed"
	"github.com/matwhiting/pllum-connect/internal/store"
	"github.com/matwhiting/pllum-connect/internal/wire"
	"github.com/matwhiting/pllum-connect/internal/writefail"
)

// Version is the helper's version, set at build time with
// -ldflags "-X github.com/matwhiting/pllum-connect/internal/server.Version=…".
// When it is empty, hello reports the module version Go stamped, else "dev".
var Version = ""

// Commit is the commit the helper was built from, set at build time with
// -ldflags "-X github.com/matwhiting/pllum-connect/internal/server.Commit=…"
// (Pllum's build stamps connect.lock's commit, and builds with -buildvcs=false).
// When it is empty, hello reports the commit Go stamped, else "unknown".
var Commit = ""

// shutdownGrace is how long Serve waits, once input ends, for the networks to
// stop and the requests in flight to finish. The contract allows 5 s in all.
const shutdownGrace = 3 * time.Second

// Deps are what Serve needs to answer hello: the store opened with the key
// hello carries, and the networks made over it.
type Deps struct {
	Dir      string // the data folder; each network keeps its files under it
	Open     func(key [32]byte) (*store.Store, error)
	Networks func(st *store.Store, dir string, key [32]byte, emit network.Emit) []network.Network
	// Now is the clock for the 10 s between two FetchOlder calls on a chat
	// and for the day the Beeper merges line is written for (diag.Merges);
	// nil is time.Now. It exists so a test needs no real waiting.
	Now func() time.Time
	// Gate is true when the helper was started with --gate: only then is
	// the hidden method `gateCounts` answered (network.Gate).
	Gate bool
	// PeopleSearch are the networks --people-search names: only these
	// answer `searchPeople` and `searchesLeft` (network.PeopleSearcher);
	// every other is unsupported, and asked nothing.
	PeopleSearch map[string]bool
}

// olderEvery is the least time between two FetchOlder calls on one chat.
const olderEvery = 10 * time.Second

// Serve answers requests from in until in ends, a shutdown request arrives or
// ctx is cancelled, then stops the networks and returns within 5 s. It
// returns nil for those three, and the read error if in fails otherwise.
func Serve(ctx context.Context, in io.Reader, out io.Writer, deps Deps) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	s := &server{
		ctx:      ctx,
		deps:     deps,
		out:      &lineWriter{w: out},
		networks: map[string]network.Network{},
		older:    map[string]olderState{},
	}
	lr := &lineReader{lines: make(chan line)}
	go lr.run(in, ctx.Done())

	for {
		select {
		case <-ctx.Done():
			s.stop(cancel)
			return nil
		case l, ok := <-lr.lines:
			if !ok {
				s.stop(cancel)
				if errors.Is(lr.err, io.EOF) {
					return nil
				}
				return lr.err
			}
			if s.handleLine(l) {
				s.stop(cancel)
				return nil
			}
		}
	}
}

type server struct {
	ctx      context.Context
	deps     Deps
	out      *lineWriter
	ready    bool         // hello agreed; touched only by Serve's loop
	store    *store.Store // set by hello, before any request can read it
	networks map[string]network.Network
	order    []network.Network
	inFlight sync.WaitGroup

	// searching is set while a people search runs on any network: one at
	// a time across them all (searchPeople).
	searching atomic.Bool

	// FetchOlder calls: when each chat was last asked, and which are running.
	olderMu sync.Mutex
	older   map[string]olderState

	// Events wait in held until hello's answer is out, so none precedes it.
	evMu    sync.Mutex
	evOpen  bool
	held    []map[string]any
	evNames map[string]bool // the networks an event may name
}

// handleLine answers one line, and reports whether the helper should stop.
func (s *server) handleLine(l line) (stop bool) {
	if l.tooLong {
		s.fail("", wire.BadRequest)
		return false
	}
	b := bytes.TrimSpace(l.b)
	if len(b) == 0 {
		return false
	}
	var req wire.Request
	if err := json.Unmarshal(b, &req); err != nil || req.ID == "" || req.Method == "" {
		var idOnly struct {
			ID string `json:"id"`
		}
		_ = json.Unmarshal(b, &idOnly)
		s.fail(idOnly.ID, wire.BadRequest)
		return false
	}
	params := bytes.TrimSpace(req.Params)
	if len(params) == 0 || bytes.Equal(params, []byte("null")) {
		params = []byte("{}")
	}
	if params[0] != '{' {
		s.fail(req.ID, wire.BadRequest)
		return false
	}

	if req.Method == "hello" {
		s.hello(req.ID, params)
		return false
	}
	if !s.ready {
		s.fail(req.ID, wire.BadRequest)
		return false
	}
	if req.Method == "shutdown" {
		s.answer(req.ID, wire.Empty)
		return true
	}
	h, ok := s.ownMethod(req.Method)
	if !ok {
		h, ok = methods[req.Method]
	}
	if !ok {
		h, ok = s.readMethod(req.Method)
	}
	if !ok {
		s.fail(req.ID, wire.UnknownMethod)
		return false
	}
	var p struct {
		Network string `json:"network"`
	}
	if err := json.Unmarshal(params, &p); err != nil || p.Network == "" {
		s.fail(req.ID, wire.BadRequest)
		return false
	}
	n, ok := s.networks[p.Network]
	if !ok {
		s.fail(req.ID, wire.UnknownNetwork)
		return false
	}

	s.inFlight.Add(1)
	go func() {
		defer s.inFlight.Done()
		result, err := s.call(h, n, params)
		if err != nil {
			s.recordWrite(n, req.Method, params, err)
			s.failWith(req.ID, err)
			return
		}
		s.answer(req.ID, result)
	}()
	return false
}

// recordWrite writes the line of a write refused while Pllum waits for its
// answer (writefail): the write kind its method and params name, the step
// the network marked (request for one the server refused itself), the kind
// Pllum is told. A write that fails later, in the network's own time,
// writes its line there. A method that is not a write writes nothing, and
// neither does a write already in flight (writefail.NoLine).
func (s *server) recordWrite(n network.Network, method string, params json.RawMessage, err error) {
	write := writeKind(method, params)
	if write == "" {
		return
	}
	if err == badRequest || err == unsupported {
		err = writefail.At(writefail.StepRequest, err)
	}
	writefail.For(s.deps.Dir, n.Name()).Record(s.now(), write, err)
}

// writeKind is the write kind of a write method's request, or "".
func writeKind(method string, params json.RawMessage) string {
	switch method {
	case "send":
		var p struct {
			To    json.RawMessage `json:"to"`
			Group json.RawMessage `json:"group"`
			File  string          `json:"file"`
		}
		_ = json.Unmarshal(params, &p)
		switch {
		case len(p.Group) > 0 && string(p.Group) != "null":
			return writefail.NewGroup
		case len(p.To) > 0 && string(p.To) != "null":
			return writefail.NewChat
		case p.File != "":
			return writefail.SendFile
		}
		return writefail.Send
	case "react":
		return writefail.React
	case "markRead":
		return writefail.Read
	case "markUnread":
		return writefail.Unread
	case "setMuted":
		return writefail.Mute
	}
	return ""
}

// call runs one handler, turning a panic into internal.
func (s *server) call(h handler, n network.Network, params json.RawMessage) (result any, err error) {
	defer func() {
		if recover() != nil {
			result, err = nil, &wire.Error{Kind: wire.Internal}
		}
	}()
	return h(s.ctx, n, params)
}

func (s *server) hello(id string, params json.RawMessage) {
	if s.ready {
		s.fail(id, wire.BadRequest)
		return
	}
	s.evMu.Lock()
	s.held = nil // anything held by an earlier, failed hello
	s.evMu.Unlock()
	var p struct {
		Protocol *int   `json:"protocol"`
		StoreKey string `json:"storeKey"`
		App      string `json:"app"`
	}
	if err := json.Unmarshal(params, &p); err != nil || p.Protocol == nil {
		s.fail(id, wire.BadRequest)
		return
	}
	if *p.Protocol != wire.Protocol {
		s.fail(id, wire.Outdated)
		return
	}
	key, ok := parseKey(p.StoreKey)
	if !ok {
		s.fail(id, wire.StoreKey)
		return
	}
	nets, err := s.open(key)
	if err != nil {
		s.fail(id, wire.KindOf(err))
		return
	}

	names := []string{}
	for _, n := range nets {
		if n == nil {
			continue
		}
		if _, dup := s.networks[n.Name()]; dup {
			continue
		}
		s.networks[n.Name()] = n
		s.order = append(s.order, n)
		names = append(names, n.Name())
	}
	s.ready = true
	version, commit := buildInfo()
	s.answer(id, map[string]any{
		"protocol": wire.Protocol,
		"version":  version,
		"commit":   commit,
		"networks": names,
	})
	s.releaseEvents(names)

	// Started after hello's answer, so no event comes before it.
	for _, n := range s.order {
		if err := s.start(n); err != nil {
			s.emit(map[string]any{
				"event":   "state",
				"network": n.Name(),
				"state":   n.Status().State,
				"kind":    wire.KindOf(err),
			})
		}
	}

	// Once a day, each network's count of Beeper copies merged goes to its
	// diagnostics file. It ends with the requests, before the store closes.
	if s.deps.Dir != "" && s.store != nil && len(names) > 0 {
		merges := diag.NewMerges(s.store, s.deps.Dir, names)
		s.inFlight.Add(1)
		go func() {
			defer s.inFlight.Done()
			defer func() { _ = recover() }()
			merges.Run(s.ctx, s.now)
		}()
	}
}

// open opens the store and makes the networks, turning a panic into internal.
func (s *server) open(key [32]byte) (nets []network.Network, err error) {
	defer func() {
		if recover() != nil {
			nets, err = nil, &wire.Error{Kind: wire.Internal}
		}
	}()
	if s.deps.Open == nil {
		return nil, &wire.Error{Kind: wire.Internal}
	}
	st, err := s.deps.Open(key)
	if err != nil {
		return nil, err
	}
	s.store = st
	// Media kept in the clear before files were sealed is sealed now, once
	// the key has opened the store (so a wrong key never touches it) and
	// before any network can write there. A file that fails stays as it was
	// and is tried again at the next start.
	if s.deps.Dir != "" {
		_, _ = sealed.SealLegacy(filepath.Join(s.deps.Dir, "media"), sealed.Key(key))
	}
	if s.deps.Networks == nil {
		return nil, nil
	}
	return s.deps.Networks(st, s.deps.Dir, key, s.emit), nil
}

func (s *server) start(n network.Network) (err error) {
	defer func() {
		if recover() != nil {
			err = &wire.Error{Kind: wire.Internal}
		}
	}()
	return n.Start(s.ctx)
}

// stop cancels every request, stops the networks and waits for both, but
// never longer than shutdownGrace. Nothing is written after it returns.
func (s *server) stop(cancel context.CancelFunc) {
	cancel()
	done := make(chan struct{})
	go func() {
		for _, n := range s.order {
			stopNetwork(n)
		}
		s.inFlight.Wait()
		if s.store != nil {
			s.store.Close()
		}
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(shutdownGrace):
	}
	s.out.close()
}

func stopNetwork(n network.Network) {
	defer func() { _ = recover() }()
	n.Stop()
}

func (s *server) answer(id string, result any) {
	if result == nil {
		result = wire.Empty
	}
	if !s.out.write(wire.Response{ID: id, Result: result}) {
		s.fail(id, wire.Internal)
	}
}

func (s *server) fail(id string, kind wire.Kind) {
	s.out.write(wire.Response{ID: id, Error: &wire.ErrorBody{Kind: kind}})
}

// failWith answers with err's kind, and, for a wrong PIN, the tries left,
// and for a search's limit, when another may go.
func (s *server) failWith(id string, err error) {
	body := &wire.ErrorBody{Kind: wire.KindOf(err)}
	if n := wire.AttemptsOf(err); n != nil && *n >= 0 {
		body.AttemptsRemaining = n
	}
	if ms := wire.UntilOf(err); ms != nil && *ms > 0 {
		body.UntilMs = ms
	}
	s.out.write(wire.Response{ID: id, Error: body})
}

// emit writes one event line; networks call it from any goroutine. Until
// hello's answer is out it holds the event back. An event whose "network" is
// not one of the helper's networks is dropped: networks emit through
// network.Emit.For, which stamps their name.
func (s *server) emit(event map[string]any) {
	s.evMu.Lock()
	defer s.evMu.Unlock()
	if !s.evOpen {
		s.held = append(s.held, event)
		return
	}
	s.writeEvent(event)
}

// releaseEvents writes the held events, in order, and lets later ones through.
func (s *server) releaseEvents(names []string) {
	s.evMu.Lock()
	defer s.evMu.Unlock()
	s.evNames = map[string]bool{}
	for _, n := range names {
		s.evNames[n] = true
	}
	for _, ev := range s.held {
		s.writeEvent(ev)
	}
	s.held = nil
	s.evOpen = true
}

// writeEvent writes event if it names one of the networks; s.evMu is held.
func (s *server) writeEvent(event map[string]any) {
	if name, _ := event["network"].(string); !s.evNames[name] {
		return
	}
	s.out.write(event)
}

// parseKey reads hello's storeKey: 64 hex digits, 32 bytes.
func parseKey(s string) (key [32]byte, ok bool) {
	if len(s) != hex.EncodedLen(len(key)) {
		return key, false
	}
	if _, err := hex.Decode(key[:], []byte(s)); err != nil {
		return [32]byte{}, false
	}
	return key, true
}

// buildInfo is hello's version and commit.
func buildInfo() (version, commit string) {
	version, commit = Version, "unknown"
	if Commit != "" {
		commit = Commit
	}
	bi, ok := debug.ReadBuildInfo()
	if !ok {
		if version == "" {
			version = "dev"
		}
		return version, commit
	}
	if version == "" {
		version = bi.Main.Version
	}
	if version == "" || version == "(devel)" {
		version = "dev"
	}
	for _, kv := range bi.Settings {
		if Commit == "" && kv.Key == "vcs.revision" && kv.Value != "" {
			commit = kv.Value
		}
	}
	return version, commit
}

// lineWriter writes whole lines to out, one at a time, until closed.
type lineWriter struct {
	mu     sync.Mutex
	w      io.Writer
	closed bool
}

// write marshals v and writes it as one line. It reports false only when v
// could not be marshalled; a failed or closed output drops the line quietly
// (Pllum has gone, and end of input follows).
func (lw *lineWriter) write(v any) bool {
	b, err := json.Marshal(v)
	if err != nil {
		return false
	}
	if len(b) > wire.MaxLine {
		return false
	}
	b = append(b, '\n')
	lw.mu.Lock()
	defer lw.mu.Unlock()
	if !lw.closed {
		_, _ = lw.w.Write(b)
	}
	return true
}

func (lw *lineWriter) close() {
	lw.mu.Lock()
	defer lw.mu.Unlock()
	lw.closed = true
}

// line is one input line without its newline, or a marker that the line was
// longer than wire.MaxLine and has been skipped.
type line struct {
	b       []byte
	tooLong bool
}

type lineReader struct {
	lines chan line
	err   error // set before lines is closed
}

// run reads lines until in ends or done closes. An over-long line is skipped
// to its newline without holding more than MaxLine bytes of it.
func (lr *lineReader) run(in io.Reader, done <-chan struct{}) {
	defer close(lr.lines)
	r := bufio.NewReaderSize(in, 64<<10)
	for {
		l, err := readLine(r)
		if err != nil {
			lr.err = err
			return
		}
		select {
		case lr.lines <- l:
		case <-done:
			lr.err = io.EOF
			return
		}
	}
}

func readLine(r *bufio.Reader) (line, error) {
	var buf []byte
	tooLong := false
	for {
		chunk, err := r.ReadSlice('\n')
		if !tooLong {
			if len(buf)+len(chunk) > wire.MaxLine+1 {
				tooLong, buf = true, nil
			} else {
				buf = append(buf, chunk...)
			}
		}
		switch {
		case errors.Is(err, bufio.ErrBufferFull):
			continue
		case err == nil:
			// buf ends with the newline.
		case errors.Is(err, io.EOF) && (len(buf) > 0 || tooLong):
			// A last line with no newline is still a line.
		default:
			return line{}, err
		}
		buf = bytes.TrimSuffix(buf, []byte("\n"))
		buf = bytes.TrimSuffix(buf, []byte("\r"))
		if len(buf) > wire.MaxLine {
			tooLong, buf = true, nil
		}
		return line{b: buf, tooLong: tooLong}, nil
	}
}

// handler answers one method for one network.
type handler func(ctx context.Context, n network.Network, params json.RawMessage) (any, error)

// methods are the network methods; hello and shutdown are Serve's own.
var methods = map[string]handler{
	"status": func(ctx context.Context, n network.Network, _ json.RawMessage) (any, error) {
		st := n.Status()
		out := map[string]any{"state": st.State, "selfChatID": nullable(st.SelfChatID)}
		if st.Encrypted != "" {
			out["encrypted"] = st.Encrypted
		}
		return out, nil
	},
	"login": func(ctx context.Context, n network.Network, params json.RawMessage) (any, error) {
		var p struct {
			Method  string          `json:"method"`
			Session network.Session `json:"session"`
		}
		if err := decode(params, &p); err != nil {
			return nil, err
		}
		switch p.Method {
		case network.LoginQR:
		case network.LoginSession:
			if len(p.Session) == 0 {
				return nil, badRequest
			}
		default:
			return nil, badRequest
		}
		return wire.Empty, n.Login(ctx, network.LoginParams{Method: p.Method, Session: p.Session})
	},
	"cancelLogin": func(ctx context.Context, n network.Network, _ json.RawMessage) (any, error) {
		n.CancelLogin()
		return wire.Empty, nil
	},
	"logout": func(ctx context.Context, n network.Network, _ json.RawMessage) (any, error) {
		return wire.Empty, n.Logout(ctx)
	},
	"nudge": func(ctx context.Context, n network.Network, _ json.RawMessage) (any, error) {
		n.Nudge()
		return wire.Empty, nil
	},
	"send": func(ctx context.Context, n network.Network, params json.RawMessage) (any, error) {
		var p struct {
			ChatID string     `json:"chatID"`
			To     *recipient `json:"to"`
			Group  *struct {
				Members []recipient `json:"members"`
				Name    string      `json:"name"`
			} `json:"group"`
			Text     string `json:"text"`
			ReplyTo  string `json:"replyTo"`
			File     string `json:"file"`
			FileName string `json:"fileName"`
			ClientID string `json:"clientID"`
		}
		if err := decode(params, &p); err != nil {
			return nil, err
		}
		if p.Group != nil {
			// To several people: into their group, or a new one. Text only,
			// and never empty: a group is not made without his message. The
			// caller's key is required, so an answer lost and asked again
			// can never make a second group.
			g := network.NewGroup{Name: p.Group.Name}
			for _, m := range p.Group.Members {
				g.Members = append(g.Members, m.network())
			}
			if p.ChatID != "" || p.To != nil || !g.Valid() || strings.TrimSpace(p.Text) == "" || p.ClientID == "" ||
				p.File != "" || p.ReplyTo != "" {
				return nil, badRequest
			}
			ng, ok := n.(network.NewGroupSender)
			if !ok {
				return nil, unsupported
			}
			id, chat, err := ng.SendToGroup(ctx, network.Outgoing{Group: &g, Text: p.Text, ClientID: p.ClientID})
			if err != nil {
				return nil, err
			}
			return map[string]any{"messageID": id, "chatID": nullIfEmpty(chat)}, nil
		}
		if p.To != nil {
			// To a person by address: into their chat, or a new one.
			to := p.To.network()
			if p.ChatID != "" || !to.Valid() || p.File != "" || p.ReplyTo != "" {
				return nil, badRequest
			}
			ns, ok := n.(network.NewChatSender)
			if !ok {
				return nil, unsupported
			}
			id, chat, err := ns.SendTo(ctx, network.Outgoing{To: &to, Text: p.Text, ClientID: p.ClientID})
			if err != nil {
				return nil, err
			}
			return map[string]any{"messageID": id, "chatID": nullIfEmpty(chat)}, nil
		}
		if p.ChatID == "" || (p.File != "" && !filepath.IsAbs(p.File)) {
			return nil, badRequest
		}
		id, err := n.Send(ctx, network.Outgoing{ChatID: p.ChatID, Text: p.Text, ReplyTo: p.ReplyTo, File: p.File, FileName: p.FileName,
			ClientID: p.ClientID})
		if err != nil {
			return nil, err
		}
		return map[string]any{"messageID": id}, nil
	},
	"react": func(ctx context.Context, n network.Network, params json.RawMessage) (any, error) {
		var p struct {
			ChatID        string  `json:"chatID"`
			MessageID     string  `json:"messageID"`
			Emoji         *string `json:"emoji"`
			TransactionID string  `json:"transactionID"`
		}
		if err := decode(params, &p); err != nil {
			return nil, err
		}
		if p.ChatID == "" || p.MessageID == "" || p.Emoji == nil || p.TransactionID == "" {
			return nil, badRequest
		}
		return wire.Empty, n.React(ctx, p.ChatID, p.MessageID, *p.Emoji, p.TransactionID)
	},
	"markRead": func(ctx context.Context, n network.Network, params json.RawMessage) (any, error) {
		var p struct {
			ChatID  string `json:"chatID"`
			Through string `json:"through"`
		}
		if err := decode(params, &p); err != nil {
			return nil, err
		}
		if p.ChatID == "" {
			return nil, badRequest
		}
		return wire.Empty, n.MarkRead(ctx, p.ChatID, p.Through)
	},
	"markUnread": func(ctx context.Context, n network.Network, params json.RawMessage) (any, error) {
		chatID, err := chatIDOf(params)
		if err != nil {
			return nil, err
		}
		return wire.Empty, n.MarkUnread(ctx, chatID)
	},
	"setMuted": func(ctx context.Context, n network.Network, params json.RawMessage) (any, error) {
		var p struct {
			ChatID string `json:"chatID"`
			Muted  *bool  `json:"muted"`
		}
		if err := decode(params, &p); err != nil {
			return nil, err
		}
		if p.ChatID == "" || p.Muted == nil {
			return nil, badRequest
		}
		return wire.Empty, n.SetMuted(ctx, p.ChatID, *p.Muted)
	},
	"media": func(ctx context.Context, n network.Network, params json.RawMessage) (any, error) {
		var p struct {
			ChatID    string `json:"chatID"`
			MessageID string `json:"messageID"`
		}
		if err := decode(params, &p); err != nil {
			return nil, err
		}
		if p.ChatID == "" || p.MessageID == "" {
			return nil, badRequest
		}
		path, err := n.Media(ctx, p.ChatID, p.MessageID)
		if err != nil {
			return nil, err
		}
		return map[string]any{"path": path}, nil
	},
}

var badRequest = &wire.Error{Kind: wire.BadRequest}

// decode reads params into p; a malformed or mistyped param is badRequest.
func decode(params json.RawMessage, p any) error {
	if err := json.Unmarshal(params, p); err != nil {
		return badRequest
	}
	return nil
}

func chatIDOf(params json.RawMessage) (string, error) {
	var p struct {
		ChatID string `json:"chatID"`
	}
	if err := decode(params, &p); err != nil {
		return "", err
	}
	if p.ChatID == "" {
		return "", badRequest
	}
	return p.ChatID, nil
}

// nullable sends an empty string as null.
func nullable(s string) any {
	if s == "" {
		return nil
	}
	return s
}

// readMethod is the handler for a read method: these are answered from the
// store for every network, so the network itself is only named.
func (s *server) readMethod(name string) (handler, bool) {
	r, ok := reads[name]
	if !ok {
		return nil, false
	}
	return func(ctx context.Context, n network.Network, params json.RawMessage) (any, error) {
		return r(s.store, n.Name(), params)
	}, true
}

// messagesPage reads one page of a chat's lines, and says which chat it is
// and the before it was asked with ("" for the newest page).
// messagesParams are a messages request's parameters. StoreOnly (optional,
// false when missing) asks for the store alone: the page is answered with
// nothing asked of the network, not even older lines.
type messagesParams struct {
	ChatID    string `json:"chatID"`
	Before    string `json:"before"`
	Limit     int    `json:"limit"`
	StoreOnly bool   `json:"storeOnly"`
}

func messagesPage(st *store.Store, network string, params json.RawMessage) (page store.MessagePage, p messagesParams, err error) {
	if err := decode(params, &p); err != nil {
		return store.MessagePage{}, p, err
	}
	if p.ChatID == "" {
		return store.MessagePage{}, p, badRequest
	}
	page, err = st.Messages(network, p.ChatID, p.Before, p.Limit)
	return page, p, err
}

func messagesResult(page store.MessagePage) map[string]any {
	r := map[string]any{"items": page.Items, "hasMore": page.HasMore}
	if page.OldestCursor != "" {
		r["oldestCursor"] = page.OldestCursor
	}
	return r
}

// readHandler answers one read method from the store.
type readHandler func(st *store.Store, network string, params json.RawMessage) (any, error)

// reads are the methods answered from the store alone. (messages is
// answered by ownMethod, which also asks for older lines.)
var reads = map[string]readHandler{
	"chats": func(st *store.Store, network string, params json.RawMessage) (any, error) {
		var p struct {
			SinceMs int64  `json:"sinceMs"`
			Cursor  string `json:"cursor"`
			Limit   int    `json:"limit"`
		}
		if err := decode(params, &p); err != nil {
			return nil, err
		}
		page, err := st.Chats(network, p.SinceMs, p.Cursor, p.Limit)
		if err != nil {
			return nil, err
		}
		r := map[string]any{"items": page.Items}
		if page.Cursor != "" {
			r["cursor"] = page.Cursor
		}
		return r, nil
	},
	"chat": func(st *store.Store, network string, params json.RawMessage) (any, error) {
		chatID, err := chatIDOf(params)
		if err != nil {
			return nil, err
		}
		c, ok, err := st.Chat(network, chatID)
		if err != nil {
			return nil, err
		}
		if !ok {
			return map[string]any{"chat": nil}, nil
		}
		return map[string]any{"chat": c}, nil
	},
	"search": func(st *store.Store, network string, params json.RawMessage) (any, error) {
		var p struct {
			Text     *string  `json:"text"`
			ChatIDs  []string `json:"chatIDs"`
			FromMe   *bool    `json:"fromMe"`
			SenderID string   `json:"senderID"`
			AfterMs  int64    `json:"afterMs"`
			BeforeMs int64    `json:"beforeMs"`
			Limit    int      `json:"limit"`
			Cursor   string   `json:"cursor"`
		}
		if err := decode(params, &p); err != nil {
			return nil, err
		}
		q := store.Query{ChatIDs: p.ChatIDs, FromMe: p.FromMe, SenderID: p.SenderID,
			AfterMs: p.AfterMs, BeforeMs: p.BeforeMs, Limit: p.Limit, Cursor: p.Cursor}
		if p.Text != nil {
			q.Text = *p.Text
		}
		page, err := st.Search(network, q)
		if err != nil {
			return nil, err
		}
		r := map[string]any{"items": page.Items}
		if page.Cursor != "" {
			r["cursor"] = page.Cursor
		}
		return r, nil
	},
	"findChats": func(st *store.Store, network string, params json.RawMessage) (any, error) {
		var p struct {
			Query string `json:"query"`
			Limit int    `json:"limit"`
		}
		if err := decode(params, &p); err != nil {
			return nil, err
		}
		items, err := st.FindChats(network, p.Query, p.Limit)
		if err != nil {
			return nil, err
		}
		return map[string]any{"items": items}, nil
	},
	"counts": func(st *store.Store, network string, _ json.RawMessage) (any, error) {
		return st.Counts(network)
	},
	// messageCounts is each one-to-one chat's count of lines that show
	// since sinceMs, both sides; never a group. Pllum sorts its people by it.
	"messageCounts": func(st *store.Store, network string, params json.RawMessage) (any, error) {
		var p struct {
			SinceMs int64 `json:"sinceMs"`
		}
		if err := decode(params, &p); err != nil {
			return nil, err
		}
		counts, err := st.MessageCounts(network, p.SinceMs)
		if err != nil {
			return nil, err
		}
		return map[string]any{"counts": counts}, nil
	},
}
