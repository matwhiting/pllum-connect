package store

import (
	"path/filepath"
	"testing"
)

// Every ID and value here is invented.

func TestANetworkKeepsItsOwnValues(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "connect")
	s, err := Open(dir, testKey)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok, err := s.NetworkValue("instagram", "seq"); ok || err != nil {
		t.Fatalf("a value nothing kept: ok %v, err %v", ok, err)
	}
	if err := s.PutNetworkValue("instagram", "seq", "4242"); err != nil {
		t.Fatal(err)
	}
	if err := s.PutNetworkValue("messenger", "seq", "7"); err != nil {
		t.Fatal(err)
	}
	if v, ok, err := s.NetworkValue("instagram", "seq"); v != "4242" || !ok || err != nil {
		t.Errorf("NetworkValue = %q, %v, %v; want 4242", v, ok, err)
	}
	// It is the network's own: another's of the same name is apart, and the
	// store's schema version is out of reach.
	if v, _, _ := s.NetworkValue("messenger", "seq"); v != "7" {
		t.Errorf("messenger's seq = %q, want 7", v)
	}
	if err := s.PutNetworkValue("", "schema", "1"); err == nil {
		t.Errorf("a value with no network was kept")
	}
	if _, _, err := s.NetworkValue("instagram", ""); err == nil {
		t.Errorf("a value with no name was read")
	}
	// It survives a reopen, and an empty value removes it.
	s.Close()
	if s, err = Open(dir, testKey); err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if v, ok, _ := s.NetworkValue("instagram", "seq"); v != "4242" || !ok {
		t.Errorf("after a reopen NetworkValue = %q, %v", v, ok)
	}
	if err := s.PutNetworkValue("instagram", "seq", ""); err != nil {
		t.Fatal(err)
	}
	if _, ok, _ := s.NetworkValue("instagram", "seq"); ok {
		t.Errorf("an empty value did not remove it")
	}
}

func TestSeenThroughMarksHisLinesUpToTheTime(t *testing.T) {
	s := openTest(t)
	mine := func(id string, ms int64) Message {
		m := text(phoneChat, id, ms, "mine")
		m.FromMe, m.SenderID = true, "self"
		return m
	}
	put(t, s, mine("3EB0S0001", base+1000))
	put(t, s, mine("3EB0S0002", base+2000))
	put(t, s, text(phoneChat, "3EB0S0003", base+1500, "theirs"))
	put(t, s, mine("3EB0S0004", base+3000))
	seenAt := func(id string) int64 {
		t.Helper()
		page, err := s.Messages(net, phoneChat, "", 50)
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range page.Items {
			if m.ID == id {
				return m.SeenMs
			}
		}
		t.Fatalf("no line %s", id)
		return 0
	}
	if err := s.SeenThrough(net, phoneChat, base+2000); err != nil {
		t.Fatal(err)
	}
	if seenAt("3EB0S0001") != base+2000 || seenAt("3EB0S0002") != base+2000 {
		t.Errorf("his lines up to the time were not seen")
	}
	if seenAt("3EB0S0003") != 0 || seenAt("3EB0S0004") != 0 {
		t.Errorf("their line, or his later one, was marked seen")
	}
	// A later receipt keeps the first time.
	if err := s.SeenThrough(net, phoneChat, base+5000); err != nil {
		t.Fatal(err)
	}
	if seenAt("3EB0S0001") != base+2000 || seenAt("3EB0S0004") != base+5000 {
		t.Errorf("a later receipt moved a seen time, or missed the newer line")
	}
	if err := s.SeenThrough(net, phoneChat, 0); err == nil {
		t.Errorf("a zero time was accepted")
	}
}

func TestANetworkValueIsFoundByWhatItHolds(t *testing.T) {
	s := openTest(t)
	for name, v := range map[string]string{"user.1000011": "17840000000000011", "user.1000022": "17840000000000022",
		"thread.1000033": "17840000000000011", "user.1000044": "17840000000000044", "user.1000045": "17840000000000044"} {
		if err := s.PutNetworkValue("instagram", name, v); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.PutNetworkValue("messenger", "user.1000099", "17840000000000099"); err != nil {
		t.Fatal(err)
	}
	if name, ok, err := s.NetworkValueNamed("instagram", "user.", "17840000000000011"); name != "user.1000011" || !ok || err != nil {
		t.Errorf("NetworkValueNamed = %q, %v, %v; want user.1000011 (not thread.)", name, ok, err)
	}
	if _, ok, err := s.NetworkValueNamed("instagram", "user.", "17840000000000099"); ok || err != nil {
		t.Errorf("another network's value was found: %v, %v", ok, err)
	}
	if _, ok, err := s.NetworkValueNamed("instagram", "user.", "17840000000000044"); ok || err != nil {
		t.Errorf("a value two names hold was found: %v, %v", ok, err)
	}
	if _, _, err := s.NetworkValueNamed("instagram", "", "x"); err == nil {
		t.Errorf("an empty prefix was read")
	}
}

func TestAKnownParticipantIsFoundByID(t *testing.T) {
	s := openTest(t)
	if err := s.PutChat("instagram", ChatInfo{ID: "7700000000000001", Kind: "group", Participants: []Participant{
		{ID: "17840000000000022", Name: "Bob Invented", Handle: "bob.invented"}, {ID: "17840000000000099", IsSelf: true},
	}}); err != nil {
		t.Fatal(err)
	}
	if p, ok := s.KnownParticipant("instagram", "17840000000000022"); !ok || p.Name != "Bob Invented" || p.Handle != "bob.invented" {
		t.Errorf("KnownParticipant = %+v, %v", p, ok)
	}
	if _, ok := s.KnownParticipant("instagram", "17840000000000099"); ok {
		t.Errorf("he was found as a participant")
	}
	if _, ok := s.KnownParticipant("messenger", "17840000000000022"); ok {
		t.Errorf("another network's participant was found")
	}
}

func TestAOneToOneIsFoundByThePersonInIt(t *testing.T) {
	s := openTest(t)
	self := Participant{ID: "ACoAAInventedSelf", IsSelf: true}
	for _, c := range []ChatInfo{
		{ID: "urn:invented:group", Kind: "group", LastActivityMs: 30, Participants: []Participant{{ID: "ACoAAInventedBob"}, {ID: "ACoAAInventedCarol"}, self}},
		{ID: "urn:invented:two", Kind: "single", LastActivityMs: 20, Participants: []Participant{{ID: "ACoAAInventedBob"}, {ID: "ACoAAInventedCarol"}, self}},
		{ID: "urn:invented:bob-old", Kind: "single", LastActivityMs: 10, Participants: []Participant{{ID: "ACoAAInventedBob"}, self}},
		{ID: "urn:invented:bob-new", Kind: "single", LastActivityMs: 15, Participants: []Participant{{ID: "ACoAAInventedBob"}, self}},
	} {
		if err := s.PutChat("linkedin", c); err != nil {
			t.Fatal(err)
		}
	}
	if chat, ok, err := s.OneToOneWith("linkedin", "ACoAAInventedBob"); chat != "urn:invented:bob-new" || !ok || err != nil {
		t.Errorf("OneToOneWith Bob = %q, %v, %v; want the newer one-to-one", chat, ok, err)
	}
	for _, who := range []string{"ACoAAInventedCarol", "ACoAAInventedSelf", "ACoAAInventedNobody"} {
		if chat, ok, err := s.OneToOneWith("linkedin", who); ok || err != nil {
			t.Errorf("OneToOneWith %s = %q, %v, %v; want none", who, chat, ok, err)
		}
	}
	if _, ok, _ := s.OneToOneWith("instagram", "ACoAAInventedBob"); ok {
		t.Errorf("another network's chat was found")
	}
}
