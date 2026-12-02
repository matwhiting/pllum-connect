package main

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/matwhiting/pllum-connect/internal/instagram"
	"github.com/matwhiting/pllum-connect/internal/linkedin"
	"github.com/matwhiting/pllum-connect/internal/messenger"
	"github.com/matwhiting/pllum-connect/internal/network"
	"github.com/matwhiting/pllum-connect/internal/store"
	"github.com/matwhiting/pllum-connect/internal/wire"
)

const testKeyHex = "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f"

func buildHelper(t *testing.T) string {
	t.Helper()
	goTool, err := exec.LookPath("go")
	if err != nil {
		t.Fatalf("the go tool is not on PATH: %v", err)
	}
	bin := filepath.Join(t.TempDir(), "pllum-connect")
	cmd := exec.Command(goTool, "build", "-o", bin, ".")
	cmd.Env = append(os.Environ(), "CGO_ENABLED=0")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("building the helper: %v\n%s", err, out)
	}
	return bin
}

func TestASecondCopyOnTheSameFolderExitsLocked(t *testing.T) {
	bin := buildHelper(t)
	data := filepath.Join(t.TempDir(), "connect")

	first := exec.Command(bin, "--data", data)
	firstIn, err := first.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	firstOut, err := first.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	var firstErr bytes.Buffer
	first.Stderr = &firstErr
	if err := first.Start(); err != nil {
		t.Fatal(err)
	}
	defer first.Process.Kill()

	// Once the first copy answers hello it holds the lock.
	io.WriteString(firstIn, `{"id":"h","method":"hello","params":{"protocol":1,"storeKey":"`+testKeyHex+`","app":"0.0.1-test"}}`+"\n")
	answered := make(chan string, 1)
	go func() {
		line, _ := bufio.NewReader(firstOut).ReadString('\n')
		answered <- line
	}()
	select {
	case line := <-answered:
		if !strings.Contains(line, `"result"`) {
			t.Fatalf("the first copy did not answer hello: %s", line)
		}
		// Every network runs: hello lists them, in order.
		if !strings.Contains(line, `"networks":["whatsapp","instagram","messenger","linkedin"]`) {
			t.Errorf("hello's networks are not whatsapp, instagram, messenger and linkedin: %s", line)
		}
	case <-time.After(10 * time.Second):
		t.Fatalf("the first copy did not answer hello within 10 s")
	}

	info, err := os.Stat(data)
	if err != nil {
		t.Fatal(err)
	}
	if perm := info.Mode().Perm(); perm != 0o700 {
		t.Errorf("the data folder is %o, want 700", perm)
	}
	// hello opened the store: every file in the folder is his alone.
	entries, err := os.ReadDir(data)
	if err != nil {
		t.Fatal(err)
	}
	files := 0
	for _, e := range entries {
		fi, err := e.Info()
		if err != nil {
			t.Fatal(err)
		}
		if !fi.IsDir() {
			files++
			if perm := fi.Mode().Perm(); perm != 0o600 {
				t.Errorf("%s is %o, want 600", e.Name(), perm)
			}
		}
	}
	if files < 2 {
		t.Errorf("the folder holds %d files, want the lock and the store", files)
	}

	second := exec.Command(bin, "--data", data)
	var secondOut, secondErr bytes.Buffer
	second.Stdout = &secondOut
	second.Stderr = &secondErr
	second.Stdin = strings.NewReader(`{"id":"h","method":"hello","params":{"protocol":1,"storeKey":"` + testKeyHex + `","app":"0.0.1-test"}}` + "\n")
	err = second.Run()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 3 {
		t.Fatalf("the second copy ended with %v, want exit code 3", err)
	}
	if secondOut.Len() != 0 || secondErr.Len() != 0 {
		t.Errorf("the second copy wrote %d bytes to stdout and %d to stderr, want none", secondOut.Len(), secondErr.Len())
	}

	// End of input: the first copy exits 0, quietly.
	firstIn.Close()
	waited := make(chan error, 1)
	go func() { waited <- first.Wait() }()
	select {
	case err := <-waited:
		if err != nil {
			t.Fatalf("the first copy ended with %v at end of input, want exit 0", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("the first copy did not exit within 5 s of end of input")
	}
	if firstErr.Len() != 0 {
		t.Errorf("the first copy wrote %d bytes to stderr, want none", firstErr.Len())
	}
}

func TestNoDataFolderIsAUsageError(t *testing.T) {
	bin := buildHelper(t)
	cmd := exec.Command(bin)
	var errOut bytes.Buffer
	cmd.Stderr = &errOut
	err := cmd.Run()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 2 {
		t.Fatalf("no --data ended with %v, want exit code 2", err)
	}
}

// The hidden gateCounts exists only in a helper started with --gate, and
// answers counts before any sign-in (nothing is asked of Meta).
func TestGateCountsOnlyWithTheGateFlag(t *testing.T) {
	bin := buildHelper(t)
	for _, gate := range []bool{false, true} {
		args := []string{"--data", filepath.Join(t.TempDir(), "connect")}
		if gate {
			args = append(args, "--gate")
		}
		cmd := exec.Command(bin, args...)
		var out, errOut bytes.Buffer
		cmd.Stdout, cmd.Stderr = &out, &errOut
		cmd.Stdin = strings.NewReader(`{"id":"h","method":"hello","params":{"protocol":1,"storeKey":"` + testKeyHex + `","app":"0.0.1-test"}}` + "\n" +
			`{"id":"g","method":"gateCounts","params":{"network":"messenger"}}` + "\n")
		if err := cmd.Run(); err != nil {
			t.Fatalf("gate %v: the helper ended with %v", gate, err)
		}
		var answer string
		for _, line := range strings.Split(out.String(), "\n") {
			if strings.Contains(line, `"id":"g"`) {
				answer = line
			}
		}
		switch {
		case !gate && !strings.Contains(answer, `"kind":"unknownMethod"`):
			t.Errorf("without --gate, gateCounts answered %q, want unknownMethod", answer)
		case gate && !strings.Contains(answer, `"registered":false`):
			t.Errorf("with --gate, gateCounts answered %q, want counts", answer)
		}
		if errOut.Len() != 0 {
			t.Errorf("gate %v: the helper wrote %d bytes to stderr, want none", gate, errOut.Len())
		}
	}
}

func TestTheHistoryQueueFlagIsAccepted(t *testing.T) {
	bin := buildHelper(t)
	cmd := exec.Command(bin, "--data", filepath.Join(t.TempDir(), "connect"), "--history-queue")
	cmd.Stdin = strings.NewReader("")
	var errOut bytes.Buffer
	cmd.Stderr = &errOut
	if err := cmd.Run(); err != nil {
		t.Fatalf("--history-queue ended with %v, want exit 0", err)
	}
	if errOut.Len() != 0 {
		t.Errorf("the helper wrote %d bytes to stderr, want none", errOut.Len())
	}
	err := exec.Command(bin, "--data", filepath.Join(t.TempDir(), "connect"), "--history-queues").Run()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 2 {
		t.Errorf("an unknown flag ended with %v, want exit code 2", err)
	}
}

// historyQueuer is a network that may run the history queue.
type historyQueuer interface{ HistoryQueue() bool }

func TestTheHistoryQueueIsOffWithoutTheFlag(t *testing.T) {
	dir := t.TempDir()
	var key [32]byte
	st, err := store.Open(dir, key)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	emit := network.Emit(func(map[string]any) {})
	for _, on := range []bool{false, true} {
		queues := map[string]bool{}
		for _, n := range networks(st, dir, key, emit, options{historyQueue: on}) {
			if q, ok := n.(historyQueuer); ok {
				queues[n.Name()] = q.HistoryQueue()
			}
			n.Stop()
		}
		for _, name := range []string{"instagram", "messenger", "linkedin"} {
			got, ok := queues[name]
			if !ok {
				t.Fatalf("%s cannot say whether it runs the queue", name)
			}
			if got != on {
				t.Errorf("with --history-queue %v, %s runs the queue: %v", on, name, got)
			}
		}
		if _, ok := queues["whatsapp"]; ok {
			t.Errorf("whatsapp has a history queue")
		}
	}
}

// Whatever the flags, a Meta pushback on Instagram holds Messenger's
// queue, new chats and people searches and the other way round: a hold
// written while a feature is off still holds it once it is turned on.
func TestTheMetaQueuesHoldEachOther(t *testing.T) {
	dir := t.TempDir()
	var key [32]byte
	st, err := store.Open(dir, key)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	emit := network.Emit(func(map[string]any) {})
	for _, opts := range []options{
		{},
		{newChats: map[string]bool{"linkedin": true}},
		{historyQueue: true},
		{newChats: map[string]bool{"instagram": true}},
		{newChats: map[string]bool{"messenger": true}},
		{peopleSearch: map[string]bool{"linkedin": true}},
		{peopleSearch: map[string]bool{"instagram": true}},
		{peopleSearch: map[string]bool{"messenger": true}},
	} {
		byName := map[string]network.Network{}
		for _, n := range networks(st, dir, key, emit, opts) {
			byName[n.Name()] = n
			defer n.Stop()
		}
		ig, m := byName["instagram"].(*instagram.Instagram), byName["messenger"].(*messenger.Messenger)
		if ig.HeldWith() != network.QueueHolder(m) || m.HeldWith() != network.QueueHolder(ig) {
			t.Errorf("%+v: Instagram holds %v and Messenger %v, want each other", opts, ig.HeldWith(), m.HeldWith())
		}
	}
}

// Started with no flag at all, a Meta pushback on either network holds the
// other's people searches: started again within the day with
// --people-search naming the other, it has none left until the hold ends.
func TestAMetaPushbackWithNoFlagsHoldsTheOthersSearches(t *testing.T) {
	for _, pushed := range []string{"instagram", "messenger"} {
		t.Run(pushed, func(t *testing.T) {
			dir := t.TempDir()
			var key [32]byte
			st, err := store.Open(dir, key)
			if err != nil {
				t.Fatal(err)
			}
			defer st.Close()
			emit := network.Emit(func(map[string]any) {})
			byName := map[string]network.Network{}
			for _, n := range networks(st, dir, key, emit, options{}) {
				byName[n.Name()] = n
			}
			ig, m := byName["instagram"].(*instagram.Instagram), byName["messenger"].(*messenger.Messenger)
			other := "messenger"
			// What a pushback on the network does to the other Meta network.
			if pushed == "instagram" {
				if ig.HeldWith() == nil {
					t.Fatalf("Instagram holds no other network with no flags")
				}
				ig.HeldWith().HoldQueue(wire.RateLimited)
			} else {
				other = "instagram"
				if m.HeldWith() == nil {
					t.Fatalf("Messenger holds no other network with no flags")
				}
				m.HeldWith().HoldQueue(wire.RateLimited)
			}
			for _, n := range byName {
				n.Stop()
			}

			for _, n := range networks(st, dir, key, emit, options{peopleSearch: map[string]bool{other: true}}) {
				defer n.Stop()
				if n.Name() != other {
					continue
				}
				left := n.(network.PeopleSearcher).SearchesLeft()
				if left.Hour != 0 || left.Day != 0 || left.Until.Before(time.Now().Add(23*time.Hour)) {
					t.Errorf("%s's searches left after %s's pushback: %+v, want none for a day", other, pushed, left)
				}
			}
		})
	}
}

// newChatTester is a network that may start new chats (2b's networks).
type newChatTester interface {
	network.NewChatSender
	network.ChatFinder
}

// Without --new-chats, Instagram, Messenger and LinkedIn start no new chat
// and find none by address: each answers unsupported (or has no way to),
// and nothing is asked of any network. WhatsApp's need no flag.
func TestNewChatsFlagIsOffByDefault(t *testing.T) {
	dir := t.TempDir()
	var key [32]byte
	st, err := store.Open(dir, key)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	ctx := context.Background()
	for _, n := range networks(st, dir, key, network.Emit(func(map[string]any) {}), options{historyQueue: true}) {
		defer n.Stop()
		if n.Name() == "whatsapp" {
			if _, ok := n.(newChatTester); !ok {
				t.Errorf("whatsapp starts no new chats")
			}
			continue
		}
		nc, ok := n.(newChatTester)
		if !ok {
			continue // no way to start one at all
		}
		to := network.Recipient{UserID: "17840000000000022"}
		if _, _, err := nc.SendTo(ctx, network.Outgoing{To: &to, Text: "invented hello", ClientID: "client-invented-1"}); wire.KindOf(err) != wire.Unsupported {
			t.Errorf("%s: send to a person without the flag gave %v, want unsupported", n.Name(), err)
		}
		if _, _, err := nc.ChatWith(ctx, to); wire.KindOf(err) != wire.Unsupported {
			t.Errorf("%s: chatWith without the flag gave %v, want unsupported", n.Name(), err)
		}
	}
	if opts, ok := parseNewChats(""); !ok || len(opts) != 0 {
		t.Errorf("no --new-chats named %v, %v; want none", opts, ok)
	}
}

// --new-chats turns on exactly the networks it names: each named one no
// longer answers unsupported (nothing is signed in, so it refuses for that
// instead), and each other one still does.
func TestNewChatsFlagTurnsOnOnlyTheNetworksItNames(t *testing.T) {
	dir := t.TempDir()
	var key [32]byte
	st, err := store.Open(dir, key)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	ctx := context.Background()
	for _, named := range []string{"instagram", "messenger", "linkedin"} {
		for _, n := range networks(st, dir, key, network.Emit(func(map[string]any) {}), options{newChats: map[string]bool{named: true}}) {
			defer n.Stop()
			nc, ok := n.(newChatTester)
			if !ok || n.Name() == "whatsapp" {
				continue
			}
			to := network.Recipient{UserID: "2000022"}
			_, _, err := nc.SendTo(ctx, network.Outgoing{To: &to, Text: "invented hello", ClientID: "client-invented-1"})
			_, _, cerr := nc.ChatWith(ctx, to)
			on := wire.KindOf(err) != wire.Unsupported && wire.KindOf(cerr) != wire.Unsupported
			if on != (n.Name() == named) {
				t.Errorf("--new-chats %s: %s answered %v and %v", named, n.Name(), err, cerr)
			}
		}
	}
}

func TestUnknownNewChatsNetworkStopsTheStart(t *testing.T) {
	for list, want := range map[string]bool{
		"instagram": true, "instagram,messenger,linkedin": true, "messenger, linkedin": true,
		"whatsapp": false, "instagram,email": false, "Instagram": false, "instagram,": false, ",": false,
	} {
		if _, ok := parseNewChats(list); ok != want {
			t.Errorf("--new-chats %q accepted %v, want %v", list, ok, want)
		}
	}
	bin := buildHelper(t)
	cmd := exec.Command(bin, "--data", filepath.Join(t.TempDir(), "connect"), "--new-chats", "instagram")
	cmd.Stdin = strings.NewReader("")
	var errOut bytes.Buffer
	cmd.Stderr = &errOut
	if err := cmd.Run(); err != nil {
		t.Fatalf("--new-chats instagram ended with %v, want exit 0", err)
	}
	if errOut.Len() != 0 {
		t.Errorf("the helper wrote %d bytes to stderr, want none", errOut.Len())
	}
	err := exec.Command(bin, "--data", filepath.Join(t.TempDir(), "connect"), "--new-chats", "whatsapp").Run()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 2 {
		t.Errorf("--new-chats whatsapp ended with %v, want exit code 2", err)
	}
}

// Without --new-groups no network starts a group: each that could answers
// unsupported, and the flag names none.
func TestNewGroupsFlagIsOffByDefault(t *testing.T) {
	dir := t.TempDir()
	var key [32]byte
	st, err := store.Open(dir, key)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	all := map[string]bool{"instagram": true, "messenger": true, "linkedin": true}
	tried := groupsAnswer(t, networks(st, dir, key, network.Emit(func(map[string]any) {}), options{historyQueue: true, newChats: all}),
		func(name string) wire.Kind { return wire.Unsupported })
	if !tried["whatsapp"] || !tried["instagram"] || !tried["messenger"] || !tried["linkedin"] {
		t.Errorf("every network was not asked: %v", tried)
	}
	if groups, ok := parseNewGroups("", all); !ok || len(groups) != 0 {
		t.Errorf("no --new-groups named %v, %v; want none", groups, ok)
	}
	var none options
	if len(none.newGroups) != 0 {
		t.Errorf("the default options name groups: %v", none.newGroups)
	}
}

// Instagram's, Messenger's and LinkedIn's groups need that network's new
// chats too; WhatsApp's need no other flag.
func TestNewGroupsNeedsNewChatsOnMeta(t *testing.T) {
	for _, tc := range []struct {
		groups, chats string
		want          bool
	}{
		{"whatsapp", "", true},
		{"instagram", "", false},
		{"instagram", "instagram", true},
		{"instagram", "messenger", false},
		{"linkedin", "", false},
		{"linkedin", "linkedin", true},
		{"messenger", "", false},
		{"messenger", "messenger", true},
		{"whatsapp,instagram,linkedin", "instagram,linkedin", true},
		{"whatsapp,instagram,linkedin", "instagram", false},
	} {
		chats, ok := parseNewChats(tc.chats)
		if !ok {
			t.Fatalf("--new-chats %q refused", tc.chats)
		}
		if _, ok := parseNewGroups(tc.groups, chats); ok != tc.want {
			t.Errorf("--new-groups %q with --new-chats %q accepted %v, want %v", tc.groups, tc.chats, ok, tc.want)
		}
	}
	bin := buildHelper(t)
	err := exec.Command(bin, "--data", filepath.Join(t.TempDir(), "connect"), "--new-groups", "instagram").Run()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 2 {
		t.Errorf("--new-groups instagram alone ended with %v, want exit code 2", err)
	}
	cmd := exec.Command(bin, "--data", filepath.Join(t.TempDir(), "connect"), "--new-groups", "instagram", "--new-chats", "instagram")
	cmd.Stdin = strings.NewReader("")
	var errOut bytes.Buffer
	cmd.Stderr = &errOut
	if err := cmd.Run(); err != nil {
		t.Fatalf("--new-groups instagram --new-chats instagram ended with %v, want exit 0", err)
	}
	if errOut.Len() != 0 {
		t.Errorf("the helper wrote %d bytes to stderr, want none", errOut.Len())
	}
}

func TestUnknownNewGroupsNetworkStopsTheStart(t *testing.T) {
	all := map[string]bool{"instagram": true, "messenger": true, "linkedin": true}
	for list, want := range map[string]bool{
		"whatsapp": true, "whatsapp,instagram,messenger,linkedin": true, "whatsapp, linkedin": true,
		"imessage": false, "whatsapp,email": false, "WhatsApp": false, "whatsapp,": false, ",": false,
	} {
		if _, ok := parseNewGroups(list, all); ok != want {
			t.Errorf("--new-groups %q accepted %v, want %v", list, ok, want)
		}
	}
	bin := buildHelper(t)
	cmd := exec.Command(bin, "--data", filepath.Join(t.TempDir(), "connect"), "--new-groups", "whatsapp")
	cmd.Stdin = strings.NewReader("")
	if err := cmd.Run(); err != nil {
		t.Fatalf("--new-groups whatsapp ended with %v, want exit 0", err)
	}
	err := exec.Command(bin, "--data", filepath.Join(t.TempDir(), "connect"), "--new-groups", "imessage").Run()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 2 {
		t.Errorf("--new-groups imessage ended with %v, want exit code 2", err)
	}
}

// --new-groups messenger (with --new-chats messenger) reaches Messenger: a
// group there is no longer unsupported (it is notConnected, as nothing is
// signed in), and every other network's still is. Handed the option
// without its new chats, Messenger starts none.
func TestNewGroupsMessengerTurnsOnMessengerOnly(t *testing.T) {
	chats := map[string]bool{"instagram": true, "messenger": true, "linkedin": true}
	groups, ok := parseNewGroups("messenger", chats)
	if !ok || !groups["messenger"] || len(groups) != 1 {
		t.Fatalf("--new-groups messenger with --new-chats messenger gave %v, %v", groups, ok)
	}
	dir := t.TempDir()
	var key [32]byte
	st, err := store.Open(dir, key)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	tried := groupsAnswer(t, networks(st, dir, key, network.Emit(func(map[string]any) {}), options{newChats: chats, newGroups: groups}),
		func(name string) wire.Kind {
			if name == "messenger" {
				return wire.NotConnected
			}
			return wire.Unsupported
		})
	if !tried["messenger"] || !tried["whatsapp"] || !tried["instagram"] || !tried["linkedin"] {
		t.Errorf("every network was not asked: %v", tried)
	}
	nets := networks(st, dir, key, network.Emit(func(map[string]any) {}),
		options{newChats: map[string]bool{"instagram": true}, newGroups: map[string]bool{"messenger": true}})
	for _, n := range nets {
		// Finding his Messenger groups needs no flag (Ruling 6).
		if _, ok := n.(network.GroupFinder); n.Name() == "messenger" && !ok {
			t.Errorf("Messenger can't find his groups")
		}
	}
	tried = groupsAnswer(t, nets, func(name string) wire.Kind { return wire.Unsupported })
	if !tried["messenger"] {
		t.Errorf("Messenger was not asked: %v", tried)
	}
	bin := buildHelper(t)
	err = exec.Command(bin, "--data", filepath.Join(t.TempDir(), "connect"), "--new-groups", "messenger").Run()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 2 {
		t.Errorf("--new-groups messenger alone ended with %v, want exit code 2", err)
	}
}

// --new-groups whatsapp reaches WhatsApp: a group there is no longer
// unsupported (it is notConnected, as nothing is signed in), and every
// other network's still is.
func TestNewGroupsWhatsAppTurnsOnWhatsAppOnly(t *testing.T) {
	dir := t.TempDir()
	var key [32]byte
	st, err := store.Open(dir, key)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	groups, ok := parseNewGroups("whatsapp", nil)
	if !ok {
		t.Fatalf("--new-groups whatsapp was refused")
	}
	tried := groupsAnswer(t, networks(st, dir, key, network.Emit(func(map[string]any) {}),
		options{newChats: map[string]bool{"instagram": true, "messenger": true, "linkedin": true}, newGroups: groups}),
		func(name string) wire.Kind {
			if name == "whatsapp" {
				return wire.NotConnected
			}
			return wire.Unsupported
		})
	if !tried["whatsapp"] || !tried["instagram"] || !tried["linkedin"] {
		t.Errorf("WhatsApp, Instagram and LinkedIn were not all asked: %v", tried)
	}
}

// --new-groups instagram (with --new-chats instagram) reaches Instagram: a
// group there is no longer unsupported (it is notConnected, as nothing is
// signed in), and every other network's still is.
func TestNewGroupsInstagramTurnsOnInstagramOnly(t *testing.T) {
	dir := t.TempDir()
	var key [32]byte
	st, err := store.Open(dir, key)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	chats := map[string]bool{"instagram": true, "messenger": true, "linkedin": true}
	groups, ok := parseNewGroups("instagram", chats)
	if !ok {
		t.Fatalf("--new-groups instagram with --new-chats instagram was refused")
	}
	tried := groupsAnswer(t, networks(st, dir, key, network.Emit(func(map[string]any) {}),
		options{newChats: chats, newGroups: groups}),
		func(name string) wire.Kind {
			if name == "instagram" {
				return wire.NotConnected
			}
			return wire.Unsupported
		})
	if !tried["whatsapp"] || !tried["instagram"] || !tried["linkedin"] {
		t.Errorf("WhatsApp, Instagram and LinkedIn were not all asked: %v", tried)
	}
}

// --new-groups linkedin (with --new-chats linkedin) reaches LinkedIn: a
// group there is no longer unsupported (it is notConnected, as nothing is
// signed in), and every other network's still is. Handed the option
// without its new chats, LinkedIn starts none.
func TestNewGroupsLinkedInTurnsOnLinkedInOnly(t *testing.T) {
	dir := t.TempDir()
	var key [32]byte
	st, err := store.Open(dir, key)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	chats := map[string]bool{"instagram": true, "messenger": true, "linkedin": true}
	groups, ok := parseNewGroups("linkedin", chats)
	if !ok || !groups["linkedin"] || len(groups) != 1 {
		t.Fatalf("--new-groups linkedin with --new-chats linkedin gave %v, %v", groups, ok)
	}
	tried := groupsAnswer(t, networks(st, dir, key, network.Emit(func(map[string]any) {}),
		options{newChats: chats, newGroups: groups}),
		func(name string) wire.Kind {
			if name == "linkedin" {
				return wire.NotConnected
			}
			return wire.Unsupported
		})
	if !tried["linkedin"] {
		t.Errorf("LinkedIn was not asked: %v", tried)
	}
	tried = groupsAnswer(t, networks(st, dir, key, network.Emit(func(map[string]any) {}),
		options{newChats: map[string]bool{"instagram": true}, newGroups: map[string]bool{"linkedin": true}}),
		func(name string) wire.Kind { return wire.Unsupported })
	if !tried["linkedin"] {
		t.Errorf("LinkedIn was not asked: %v", tried)
	}
}

// groupsAnswer asks each network that can start groups for one, with two
// invented people as that network names them, and checks the kind of its
// answer; it gives the networks asked. Each network is stopped after.
func groupsAnswer(t *testing.T, nets []network.Network, want func(name string) wire.Kind) map[string]bool {
	t.Helper()
	tried := map[string]bool{}
	for _, n := range nets {
		defer n.Stop()
		ng, ok := n.(network.NewGroupSender)
		if !ok {
			continue // no way to start one at all
		}
		// Only WhatsApp's groups take a name. LinkedIn's members are member
		// IDs; Instagram's and Messenger's take these as their IDs.
		g := &network.NewGroup{Members: []network.Recipient{{UserID: "2000011"}, {UserID: "2000022"}}}
		switch n.Name() {
		case "whatsapp":
			g.Name = "Invented Name"
			g.Members = []network.Recipient{{Phone: "+10000000001"}, {Phone: "+10000000002"}}
		case "linkedin":
			g.Members = []network.Recipient{{UserID: "ACoAAInventedOne0001"}, {UserID: "ACoAAInventedTwo0001"}}
		}
		tried[n.Name()] = true
		_, _, err := ng.SendToGroup(context.Background(), network.Outgoing{Group: g, Text: "invented hello", ClientID: "client-invented-1"})
		if k := wire.KindOf(err); k != want(n.Name()) {
			t.Errorf("%s: a group gave %v, want %s", n.Name(), err, want(n.Name()))
		}
	}
	return tried
}

// askHelper runs the helper with args, says hello, sends each request line
// (its id the line's index as "r<i>"), and returns each answer by id and
// what it wrote on standard error.
func askHelper(t *testing.T, bin string, args []string, requests ...string) (map[string]string, int) {
	t.Helper()
	cmd := exec.Command(bin, append([]string{"--data", filepath.Join(t.TempDir(), "connect")}, args...)...)
	in := `{"id":"h","method":"hello","params":{"protocol":1,"storeKey":"` + testKeyHex + `","app":"0.0.1-test"}}` + "\n"
	for i, r := range requests {
		in += `{"id":"r` + string(rune('0'+i)) + `",` + r + "}\n"
	}
	cmd.Stdin = strings.NewReader(in)
	var out, errOut bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errOut
	if err := cmd.Run(); err != nil {
		t.Fatalf("%v: the helper ended with %v", args, err)
	}
	answers := map[string]string{}
	for _, line := range strings.Split(out.String(), "\n") {
		for i := range requests {
			id := `"id":"r` + string(rune('0'+i)) + `"`
			if strings.Contains(line, id) {
				answers["r"+string(rune('0'+i))] = line
			}
		}
	}
	return answers, errOut.Len()
}

// Without --people-search no network searches: searchPeople and
// searchesLeft are unsupported on every one, and the flag names none.
func TestPeopleSearchIsOffByDefault(t *testing.T) {
	if names, ok := parsePeopleSearch(""); !ok || len(names) != 0 {
		t.Errorf("no --people-search named %v, %v; want none", names, ok)
	}
	bin := buildHelper(t)
	var requests []string
	for _, n := range []string{"whatsapp", "instagram", "messenger", "linkedin"} {
		requests = append(requests,
			`"method":"searchPeople","params":{"network":"`+n+`","query":"sam lee"}`,
			`"method":"searchesLeft","params":{"network":"`+n+`"}`)
	}
	answers, stderr := askHelper(t, bin, nil, requests...)
	for i, r := range requests {
		if a := answers["r"+string(rune('0'+i))]; !strings.Contains(a, `"kind":"unsupported"`) {
			t.Errorf("without --people-search, %s answered %q, want unsupported", r, a)
		}
	}
	if stderr != 0 {
		t.Errorf("the helper wrote %d bytes to stderr, want none", stderr)
	}
}

// --people-search instagram reaches Instagram's search (notConnected, as
// nothing is signed in); without it Instagram's stays unsupported.
func TestPeopleSearchInstagramTurnsOnInstagramsSearch(t *testing.T) {
	dir := t.TempDir()
	var key [32]byte
	st, err := store.Open(dir, key)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	emit := network.Emit(func(map[string]any) {})
	for _, on := range []bool{false, true} {
		for _, n := range networks(st, dir, key, emit, options{peopleSearch: map[string]bool{"instagram": on}}) {
			defer n.Stop()
			ig, ok := n.(*instagram.Instagram)
			if !ok {
				continue
			}
			if err := ig.Start(context.Background()); err != nil {
				t.Fatal(err)
			}
			want := wire.Unsupported
			if on {
				want = wire.NotConnected
			}
			if _, err := ig.SearchPeople(context.Background(), "invented query"); wire.KindOf(err) != want {
				t.Errorf("--people-search instagram %v: SearchPeople gave %v, want %s", on, err, want)
			}
		}
	}
}

// --people-search messenger reaches Messenger's search (notConnected, as
// nothing is signed in); without it Messenger's stays unsupported.
func TestPeopleSearchMessengerTurnsOnMessengersSearch(t *testing.T) {
	dir := t.TempDir()
	var key [32]byte
	st, err := store.Open(dir, key)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	emit := network.Emit(func(map[string]any) {})
	for _, on := range []bool{false, true} {
		for _, n := range networks(st, dir, key, emit, options{peopleSearch: map[string]bool{"messenger": on}}) {
			defer n.Stop()
			m, ok := n.(*messenger.Messenger)
			if !ok {
				continue
			}
			if err := m.Start(context.Background()); err != nil {
				t.Fatal(err)
			}
			want := wire.Unsupported
			if on {
				want = wire.NotConnected
			}
			if _, err := m.SearchPeople(context.Background(), "invented query"); wire.KindOf(err) != want {
				t.Errorf("--people-search messenger %v: SearchPeople gave %v, want %s", on, err, want)
			}
		}
	}
}

// --people-search linkedin reaches LinkedIn's search (notConnected, as
// nothing is signed in); without it LinkedIn's stays unsupported.
func TestPeopleSearchLinkedInTurnsOnLinkedInsSearch(t *testing.T) {
	dir := t.TempDir()
	var key [32]byte
	st, err := store.Open(dir, key)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	emit := network.Emit(func(map[string]any) {})
	for _, on := range []bool{false, true} {
		for _, n := range networks(st, dir, key, emit, options{peopleSearch: map[string]bool{"linkedin": on}}) {
			defer n.Stop()
			li, ok := n.(*linkedin.LinkedIn)
			if !ok {
				continue
			}
			if err := li.Start(context.Background()); err != nil {
				t.Fatal(err)
			}
			want := wire.Unsupported
			if on {
				want = wire.NotConnected
			}
			if _, err := li.SearchPeople(context.Background(), "invented query"); wire.KindOf(err) != want {
				t.Errorf("--people-search linkedin %v: SearchPeople gave %v, want %s", on, err, want)
			}
		}
	}
}

func TestUnknownPeopleSearchNetworkStopsTheStart(t *testing.T) {
	for list, want := range map[string]bool{
		"instagram": true, "instagram,messenger,linkedin": true, "messenger, linkedin": true, "": true,
		"whatsapp": false, "instagram,email": false, "Instagram": false, "instagram,": false, ",": false, "imessage": false,
	} {
		names, ok := parsePeopleSearch(list)
		if ok != want {
			t.Errorf("--people-search %q accepted %v, want %v", list, ok, want)
		}
		if ok && list == "messenger, linkedin" && (len(names) != 2 || !names["messenger"] || !names["linkedin"]) {
			t.Errorf("--people-search %q named %v", list, names)
		}
	}
	bin := buildHelper(t)
	cmd := exec.Command(bin, "--data", filepath.Join(t.TempDir(), "connect"), "--people-search", "instagram,messenger,linkedin")
	cmd.Stdin = strings.NewReader("")
	var errOut bytes.Buffer
	cmd.Stderr = &errOut
	if err := cmd.Run(); err != nil {
		t.Fatalf("--people-search instagram,messenger,linkedin ended with %v, want exit 0", err)
	}
	if errOut.Len() != 0 {
		t.Errorf("the helper wrote %d bytes to stderr, want none", errOut.Len())
	}
	err := exec.Command(bin, "--data", filepath.Join(t.TempDir(), "connect"), "--people-search", "whatsapp").Run()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 2 {
		t.Errorf("--people-search whatsapp ended with %v, want exit code 2", err)
	}
}
