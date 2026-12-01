// Pllum Connect's tests of its NewGroupChat, and of every one-attempt
// request never following a redirect (PLLUM-CHANGES.md, change 5). Every
// request goes to a fake round-tripper: nothing leaves the Mac, and every
// URN, cookie and text here is invented.

package linkedingo

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"
)

// pllumPeople are n invented profile URNs.
func pllumPeople(n int) []URN {
	out := make([]URN, n)
	for i := range out {
		out[i] = NewURN(fmt.Sprintf("urn:li:fsd_profile:ACoAAInventedPerson%02d", i+1))
	}
	return out
}

func TestNewGroupChatSendsEveryParticipantAndHisText(t *testing.T) {
	cli, _ := pllumTestClient(t, "")
	rt := &bodyTransport{status: http.StatusOK, body: pllumNewChatAnswer}
	cli.http.Transport = rt
	// One given as a messaging participant: it goes as its profile.
	people := []URN{
		NewURN("urn:li:fsd_profile:ACoAAInventedPerson01"),
		NewURN("urn:li:msg_messagingParticipant:urn:li:fsd_profile:ACoAAInventedPerson02"),
	}
	resp, err := cli.NewGroupChat(context.Background(), people, "invented group hello", "origin-token-invented")
	if err != nil {
		t.Fatalf("NewGroupChat: %v", err)
	}
	if resp.Data.ConversationURN.IsEmpty() {
		t.Errorf("the answer's conversation was not read")
	}
	if len(rt.bodies) != 1 {
		t.Fatalf("%d requests, want 1", len(rt.bodies))
	}
	var sent struct {
		Message struct {
			Body struct {
				Text string `json:"text"`
			} `json:"body"`
			OriginToken     string `json:"originToken"`
			ConversationURN string `json:"conversationUrn"`
		} `json:"message"`
		MailboxURN        string   `json:"mailboxUrn"`
		HostRecipientURNs []string `json:"hostRecipientUrns"`
		ConversationTitle *string  `json:"conversationTitle"`
		Dedupe            *bool    `json:"dedupeByClientGeneratedToken"`
	}
	if err := json.Unmarshal([]byte(rt.bodies[0]), &sent); err != nil {
		t.Fatalf("the body is not JSON: %v", err)
	}
	if sent.Message.Body.Text != "invented group hello" || strings.Contains(rt.bodies[0], "New chat") {
		t.Errorf("the message's text is %q", sent.Message.Body.Text)
	}
	if sent.Message.OriginToken != "origin-token-invented" {
		t.Errorf("the origin token is %q, want the caller's", sent.Message.OriginToken)
	}
	want := []string{"urn:li:fsd_profile:ACoAAInventedPerson01", "urn:li:fsd_profile:ACoAAInventedPerson02"}
	if strings.Join(sent.HostRecipientURNs, " ") != strings.Join(want, " ") {
		t.Errorf("the recipients are %v, want %v", sent.HostRecipientURNs, want)
	}
	if sent.ConversationTitle != nil || strings.Contains(rt.bodies[0], "conversationTitle") || sent.Message.ConversationURN != "" {
		t.Errorf("the request names a title %v or a conversation %q", sent.ConversationTitle, sent.Message.ConversationURN)
	}
	if sent.MailboxURN != "urn:li:fsd_profile:ACoAAInventedSelf" {
		t.Errorf("the mailbox is %q, want his", sent.MailboxURN)
	}
	// The same request as NewChat's otherwise: never deduped by the token.
	if sent.Dedupe == nil || *sent.Dedupe {
		t.Errorf("dedupeByClientGeneratedToken is %v, want false as NewChat sends it", sent.Dedupe)
	}
}

// The same request NewChat makes, but for several people.
func TestNewGroupChatIsNewChatsRequestForSeveral(t *testing.T) {
	reqs := map[string]*http.Request{}
	for _, name := range []string{"one", "group"} {
		cli, _ := pllumTestClient(t, "")
		rt := &bodyTransport{status: http.StatusOK, body: pllumNewChatAnswer}
		var mu sync.Mutex
		cli.http.Transport = roundTripFunc(func(req *http.Request) (*http.Response, error) {
			mu.Lock()
			reqs[name] = req
			mu.Unlock()
			return rt.RoundTrip(req)
		})
		var err error
		if name == "one" {
			_, err = cli.NewChat(context.Background(), pllumPeople(1)[0], "x", "t")
		} else {
			_, err = cli.NewGroupChat(context.Background(), pllumPeople(2), "x", "t")
		}
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
	}
	one, group := reqs["one"], reqs["group"]
	if one.Method != group.Method || one.URL.String() != group.URL.String() {
		t.Errorf("the group asks %s %s, NewChat %s %s", group.Method, group.URL, one.Method, one.URL)
	}
	for _, h := range []string{"Content-Type", "Csrf-Token", "X-Restli-Protocol-Version", "Referer"} {
		if one.Header.Get(h) != group.Header.Get(h) {
			t.Errorf("header %s: the group sends %q, NewChat %q", h, group.Header.Get(h), one.Header.Get(h))
		}
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func TestNewGroupChatIsNeverRetried(t *testing.T) {
	for _, answer := range []*countedAnswer{{status: http.StatusBadGateway}, {status: http.StatusServiceUnavailable}, {status: http.StatusGatewayTimeout}, nil} {
		cli, rt := pllumCountingClient(t, answer, &countedAnswer{status: http.StatusOK, body: `{}`})
		began := time.Now()
		_, err := cli.NewGroupChat(context.Background(), pllumPeople(2), "invented text", "origin-token-invented")
		if err == nil {
			t.Errorf("answer %+v: NewGroupChat succeeded", answer)
		}
		var re *ResponseError
		if answer != nil && (!errors.As(err, &re) || re.StatusCode != answer.status) {
			t.Errorf("NewGroupChat's error is %v, want a *ResponseError with %d", err, answer.status)
		}
		if answer == nil && !errors.Is(err, errInventedNetwork) {
			t.Errorf("NewGroupChat's error is %v, want the network's", err)
		}
		if n := rt.count(); n != 1 {
			t.Errorf("answer %+v: NewGroupChat made %d requests, want 1", answer, n)
		}
		if took := time.Since(began); took >= time.Second {
			t.Errorf("NewGroupChat took %s, want under 1 s (no retry wait)", took)
		}
	}
}

func TestNewGroupChatRefusesOneOrElevenParticipants(t *testing.T) {
	cli, rt := pllumCountingClient(t, &countedAnswer{status: http.StatusOK, body: `{}`})
	two := pllumPeople(2)
	for _, tc := range []struct {
		why         string
		who         []URN
		text, token string
	}{
		{"none", nil, "x", "t"},
		{"one", pllumPeople(1), "x", "t"},
		{"eleven", pllumPeople(11), "x", "t"},
		{"an empty one", []URN{two[0], {}}, "x", "t"},
		{"the same one twice", []URN{two[0], two[0]}, "x", "t"},
		{"the same one twice, as a participant", []URN{two[0], two[0].WithPrefix("urn", "li", "msg_messagingParticipant", "urn", "li", "fsd_profile")}, "x", "t"},
		{"no text", two, "", "t"},
		{"no token", two, "x", ""},
	} {
		if _, err := cli.NewGroupChat(context.Background(), tc.who, tc.text, tc.token); !errors.Is(err, ErrNewChatRequest) {
			t.Errorf("%s: NewGroupChat gave %v, want ErrNewChatRequest", tc.why, err)
		}
	}
	if n := rt.count(); n != 0 {
		t.Errorf("%d requests, want none", n)
	}
	for _, n := range []int{2, 10} {
		if _, err := cli.NewGroupChat(context.Background(), pllumPeople(n), "x", "t"); err != nil {
			t.Errorf("%d people: %v", n, err)
		}
	}
	if n := rt.count(); n != 2 {
		t.Errorf("%d requests for 2 and 10 people, want 2", n)
	}
}

// redirectTransport answers the first request with a redirect of status
// to another LinkedIn path, and every later one with 200, counting them
// and keeping each one's method and body.
type redirectTransport struct {
	status int
	mu     sync.Mutex
	seen   []string
}

func (t *redirectTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	var b []byte
	if req.Body != nil {
		b, _ = io.ReadAll(req.Body)
		_ = req.Body.Close()
	}
	t.mu.Lock()
	t.seen = append(t.seen, req.Method+" "+req.URL.Path+" "+string(b))
	first := len(t.seen) == 1
	t.mu.Unlock()
	if first {
		return &http.Response{
			StatusCode: t.status,
			Header:     http.Header{"Location": {"https://www.linkedin.com/voyager/api/invented-elsewhere"}},
			Body:       io.NopCloser(strings.NewReader("")),
			Request:    req,
		}, nil
	}
	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": {"application/json"}},
		Body:       io.NopCloser(strings.NewReader(`{}`)),
		Request:    req,
	}, nil
}

func (t *redirectTransport) requests() []string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return append([]string(nil), t.seen...)
}

// Go's http.Client follows a 307 or 308 by sending the same POST, body
// and all, again; a one-attempt request (a send, a new chat, a new group)
// never does: the redirect comes back as LinkedIn's answer.
func TestOneAttemptRequestsNeverFollowARedirect(t *testing.T) {
	conv := NewURN("urn:li:msg_conversation:(urn:li:fsd_profile:ACoAAInventedSelf,2-aW52ZW50ZWQ=)")
	asks := map[string]func(cli *Client) error{
		"NewGroupChat": func(cli *Client) error {
			_, err := cli.NewGroupChat(context.Background(), pllumPeople(2), "invented text", "origin-token-invented")
			return err
		},
		"NewChat": func(cli *Client) error {
			_, err := cli.NewChat(context.Background(), pllumPeople(1)[0], "invented text", "origin-token-invented")
			return err
		},
		"SendMessage": func(cli *Client) error {
			_, err := cli.SendMessage(context.Background(), conv, SendMessageBody{Text: "invented text"}, nil, "origin-token-invented")
			return err
		},
	}
	for name, ask := range asks {
		for _, status := range []int{http.StatusTemporaryRedirect, http.StatusPermanentRedirect} {
			cli, _ := pllumTestClient(t, "")
			rt := &redirectTransport{status: status}
			cli.http.Transport = rt
			err := ask(cli)
			if got := rt.requests(); len(got) != 1 {
				t.Errorf("%s answered %d: %d requests, want 1 (%v)", name, status, len(got), got)
			}
			var re *ResponseError
			if !errors.As(err, &re) || re.StatusCode != status {
				t.Errorf("%s answered %d gave %v, want a *ResponseError with %d", name, status, err, status)
			}
		}
	}
}
