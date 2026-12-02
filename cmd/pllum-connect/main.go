// Command pllum-connect is Pllum's network helper. Pllum starts it, writes
// requests to its standard input and reads responses and events from its
// standard output, one JSON object per line (PROTOCOL.md). It writes nothing
// else anywhere: every logger is off before anything runs.
//
// Exit codes: 0 at end of input or after shutdown; 2 for bad arguments;
// 3 when another copy already holds the data folder; 1 otherwise.
package main

import (
	"context"
	"errors"
	"flag"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/matwhiting/pllum-connect/internal/instagram"
	"github.com/matwhiting/pllum-connect/internal/linkedin"
	"github.com/matwhiting/pllum-connect/internal/mediacache"
	"github.com/matwhiting/pllum-connect/internal/messenger"
	"github.com/matwhiting/pllum-connect/internal/network"
	"github.com/matwhiting/pllum-connect/internal/quiet"
	"github.com/matwhiting/pllum-connect/internal/server"
	"github.com/matwhiting/pllum-connect/internal/store"
	"github.com/matwhiting/pllum-connect/internal/whatsapp"
)

const (
	exitOK     = 0
	exitFailed = 1
	exitUsage  = 2
	exitLocked = 3
)

func main() {
	// Everything the helper makes is his alone: files 0600, folders 0700,
	// including those SQLite makes later (0666 less the umask).
	syscall.Umask(0o077)
	quiet.Init()
	os.Exit(run(os.Args[1:]))
}

func run(args []string) int {
	flags := flag.NewFlagSet("pllum-connect", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	data := flags.String("data", "", "the data folder (made 0700)")
	// --gate is Messenger's gate (step 3, Task B0), run by a Debug Pllum
	// only: it adds the hidden method gateCounts.
	gate := flags.Bool("gate", false, "answer gateCounts")
	// --history-queue runs the background history queue on Instagram,
	// Messenger and LinkedIn: off unless passed.
	historyQueue := flags.Bool("history-queue", false, "run the background history queue")
	// --new-chats lets the networks it names start a one-to-one with his
	// first message: off for each unless named.
	newChatsList := flags.String("new-chats", "", "the networks that may start new chats: instagram, messenger, linkedin")
	// --new-groups lets the networks it names start a group with his first
	// message: off for each unless named.
	newGroupsList := flags.String("new-groups", "", "the networks that may start new groups: whatsapp, instagram, messenger, linkedin")
	// --people-search lets the networks it names search people when Pllum
	// asks: off for each unless named.
	peopleSearchList := flags.String("people-search", "", "the networks that may search people: instagram, messenger, linkedin")
	if err := flags.Parse(args); err != nil || *data == "" || flags.NArg() != 0 {
		return exitUsage
	}
	newChats, ok := parseNewChats(*newChatsList)
	if !ok {
		return exitUsage
	}
	newGroups, ok := parseNewGroups(*newGroupsList, newChats)
	if !ok {
		return exitUsage
	}
	peopleSearch, ok := parsePeopleSearch(*peopleSearchList)
	if !ok {
		return exitUsage
	}
	dir, err := filepath.Abs(*data)
	if err != nil {
		return exitUsage
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return exitFailed
	}
	if err := os.Chmod(dir, 0o700); err != nil {
		return exitFailed
	}

	lock, err := lockFolder(dir)
	if errors.Is(err, errLocked) {
		return exitLocked
	}
	if err != nil {
		return exitFailed
	}
	defer lock.Close()

	// With SIGPIPE ignored, a write to a closed stdout fails instead of
	// killing the helper mid-write; end of input then stops it cleanly.
	signal.Ignore(syscall.SIGPIPE)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	deps := server.Deps{
		Dir: dir,
		Open: func(key [32]byte) (*store.Store, error) {
			return store.Open(dir, key)
		},
		Networks: func(st *store.Store, dir string, key [32]byte, emit network.Emit) []network.Network {
			return networks(st, dir, key, emit, options{gate: *gate, historyQueue: *historyQueue, newChats: newChats, newGroups: newGroups,
				peopleSearch: peopleSearch})
		},
		Gate:         *gate,
		PeopleSearch: peopleSearch,
	}
	if err := server.Serve(ctx, os.Stdin, os.Stdout, deps); err != nil {
		return exitFailed
	}
	return exitOK
}

// options are the flags that change which networks do what.
type options struct {
	gate         bool            // --gate: Messenger's gate
	historyQueue bool            // --history-queue: Instagram's, Messenger's and LinkedIn's history queue
	newChats     map[string]bool // --new-chats: the networks that may start a new chat
	// newGroups (--new-groups) are the networks that may start a new group;
	// each network reads its own name here and turns its groups on.
	newGroups map[string]bool
	// peopleSearch (--people-search) are the networks that may search
	// people; each network that can reads its own name here and turns its
	// search on. The server also answers searchPeople and searchesLeft only
	// on these (server.Deps.PeopleSearch).
	peopleSearch map[string]bool
}

// newChatNetworks are the networks --new-chats may name. WhatsApp's new
// chats need no flag.
var newChatNetworks = map[string]bool{instagram.Name: true, messenger.Name: true, linkedin.Name: true}

// parseNewChats reads --new-chats, a comma list of newChatNetworks (spaces
// around a name allowed); ok is false for any other name, or an empty one
// in a list.
func parseNewChats(list string) (map[string]bool, bool) {
	return parseNetworks(list, newChatNetworks)
}

// peopleSearchNetworks are the networks --people-search may name: those
// with a people search. WhatsApp has none.
var peopleSearchNetworks = map[string]bool{instagram.Name: true, messenger.Name: true, linkedin.Name: true}

// parsePeopleSearch reads --people-search, a comma list of
// peopleSearchNetworks (spaces around a name allowed); ok is false for any
// other name, or an empty one in a list.
func parsePeopleSearch(list string) (map[string]bool, bool) {
	return parseNetworks(list, peopleSearchNetworks)
}

// parseNetworks reads a comma list of the networks allowed names (spaces
// around a name allowed); ok is false for any other name, or an empty one
// in a list.
func parseNetworks(list string, allowed map[string]bool) (map[string]bool, bool) {
	out := map[string]bool{}
	if list == "" {
		return out, true
	}
	for _, name := range strings.Split(list, ",") {
		name = strings.TrimSpace(name)
		if !allowed[name] {
			return nil, false
		}
		out[name] = true
	}
	return out, true
}

// newGroupNetworks are the networks --new-groups may name. Each but
// WhatsApp needs the same name in --new-chats (its one-to-ones first).
var newGroupNetworks = map[string]bool{whatsapp.Name: true, instagram.Name: true, messenger.Name: true, linkedin.Name: true}

// noNewGroups are the networks --new-groups may name that never start a
// group in this build. Messenger's would not be end-to-end encrypted (the
// library makes only an unencrypted Messenger group, and every new Messenger
// chat is encrypted from its first message), so the name is accepted, and
// checked like the others, but turns nothing on: Pllum naming it never stops
// the helper, and a Messenger group stays unsupported. Finding his existing
// Messenger groups needs no flag and is unaffected.
var noNewGroups = map[string]bool{messenger.Name: true}

// parseNewGroups reads --new-groups, a comma list of newGroupNetworks
// (spaces around a name allowed); ok is false for any other name, an empty
// one in a list, or a network other than WhatsApp that newChats does not
// name. The answer leaves out noNewGroups.
func parseNewGroups(list string, newChats map[string]bool) (map[string]bool, bool) {
	out := map[string]bool{}
	if list == "" {
		return out, true
	}
	for _, name := range strings.Split(list, ",") {
		name = strings.TrimSpace(name)
		if !newGroupNetworks[name] || (name != whatsapp.Name && !newChats[name]) {
			return nil, false
		}
		if !noNewGroups[name] {
			out[name] = true
		}
	}
	return out, true
}

// networks are the networks the helper runs. opts.gate is --gate;
// opts.historyQueue (--history-queue) gives Instagram, Messenger and
// LinkedIn their background history queue, which none runs without it;
// opts.newChats (--new-chats) lets each network it names start new chats,
// opts.newGroups (--new-groups) new groups, and opts.peopleSearch
// (--people-search) search people.
func networks(st *store.Store, dir string, key [32]byte, emit network.Emit, opts options) []network.Network {
	// One media folder, counted once, for every network.
	media := mediacache.New(dir, key)
	m := messenger.New(st, dir, key, emit.For(messenger.Name)).WithMedia(media)
	if opts.gate {
		m.WithGate()
	}
	ig := instagram.New(st, dir, key, emit.For(instagram.Name)).WithMedia(media)
	if opts.historyQueue {
		m.WithHistoryQueue()
		ig.WithHistoryQueue()
	}
	if opts.newChats[instagram.Name] {
		ig.WithNewChats()
		if opts.newGroups[instagram.Name] {
			ig.WithNewGroups() // its groups need its new chats
		}
	}
	if opts.newChats[messenger.Name] {
		m.WithNewChats()
	}
	if opts.peopleSearch[instagram.Name] {
		ig.WithPeopleSearch()
	}
	if opts.peopleSearch[messenger.Name] {
		m.WithPeopleSearch()
	}
	if opts.historyQueue || opts.newChats[instagram.Name] || opts.newChats[messenger.Name] ||
		opts.peopleSearch[instagram.Name] || opts.peopleSearch[messenger.Name] {
		// Both are Meta's: a pushback on either holds both queues and both
		// networks' new chats and people searches.
		ig.HoldWith(m)
		m.HoldWith(ig)
	}
	wa := whatsapp.New(st, dir, key, emit.For(whatsapp.Name)).WithMedia(media)
	if opts.newGroups[whatsapp.Name] {
		wa.WithNewGroups()
	}
	// Its groups need its new chats (Options.NewGroups alone turns nothing on).
	li := linkedin.New(st, dir, key, emit.For(linkedin.Name), linkedin.Options{Media: media, HistoryQueue: opts.historyQueue,
		NewChats: opts.newChats[linkedin.Name], NewGroups: opts.newGroups[linkedin.Name]})
	if opts.peopleSearch[linkedin.Name] {
		li.WithPeopleSearch()
	}
	return []network.Network{wa, ig, m, li}
}

var errLocked = errors.New("locked")

// lockFolder takes an exclusive flock on <dir>/connect.lock, so only one
// helper runs per data folder. The lock lasts until the file is closed or the
// process ends.
func lockFolder(dir string) (*os.File, error) {
	f, err := os.OpenFile(filepath.Join(dir, "connect.lock"), os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, errLocked
		}
		return nil, err
	}
	return f, nil
}
