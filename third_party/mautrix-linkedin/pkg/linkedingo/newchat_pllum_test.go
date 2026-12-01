// Pllum Connect's tests of its NewChat (PLLUM-CHANGES.md, change 4). Every
// request goes to a fake round-tripper: nothing leaves the Mac, and every
// URN, cookie and text here is invented.

package linkedingo

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"
)

// bodyTransport answers every request with status and body, and keeps each
// request's body as sent.
type bodyTransport struct {
	mu     sync.Mutex
	bodies []string
	status int
	body   string
}

func (t *bodyTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	var b []byte
	if req.Body != nil {
		b, _ = io.ReadAll(req.Body)
		_ = req.Body.Close()
	}
	t.mu.Lock()
	t.bodies = append(t.bodies, string(b))
	t.mu.Unlock()
	return &http.Response{
		StatusCode: t.status,
		Header:     http.Header{"Content-Type": {"application/json"}},
		Body:       io.NopCloser(strings.NewReader(t.body)),
		Request:    req,
	}, nil
}

const pllumNewChatAnswer = `{"value":{"entityUrn":"urn:li:msg_message:(urn:li:fsd_profile:ACoAAInventedSelf,2-aW52ZW50ZWQtbWVzc2FnZQ==)",
	"conversationUrn":"urn:li:msg_conversation:(urn:li:fsd_profile:ACoAAInventedSelf,2-aW52ZW50ZWQtbmV3)"}}`

func TestPllumNewChatCarriesHisTextToOnePerson(t *testing.T) {
	cli, _ := pllumTestClient(t, "")
	rt := &bodyTransport{status: http.StatusOK, body: pllumNewChatAnswer}
	cli.http.Transport = rt
	resp, err := cli.NewChat(context.Background(), NewURN("urn:li:fsd_profile:ACoAAInventedPerson"), "invented first hello", "origin-token-invented")
	if err != nil {
		t.Fatalf("NewChat: %v", err)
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
		HostRecipientURNs []string `json:"hostRecipientUrns"`
		ConversationTitle *string  `json:"conversationTitle"`
		Dedupe            bool     `json:"dedupeByClientGeneratedToken"`
	}
	if err := json.Unmarshal([]byte(rt.bodies[0]), &sent); err != nil {
		t.Fatalf("the body is not JSON: %v", err)
	}
	if sent.Message.Body.Text != "invented first hello" || strings.Contains(rt.bodies[0], "New chat") {
		t.Errorf("the message's text is %q", sent.Message.Body.Text)
	}
	if sent.Message.OriginToken != "origin-token-invented" {
		t.Errorf("the origin token is %q, want the caller's", sent.Message.OriginToken)
	}
	if len(sent.HostRecipientURNs) != 1 || sent.HostRecipientURNs[0] != "urn:li:fsd_profile:ACoAAInventedPerson" {
		t.Errorf("the recipients are %v, want the one person", sent.HostRecipientURNs)
	}
	if sent.ConversationTitle != nil || sent.Message.ConversationURN != "" {
		t.Errorf("the request names a title %v or a conversation %q", sent.ConversationTitle, sent.Message.ConversationURN)
	}
}

func TestPllumNewChatIsOneAttemptOnA502(t *testing.T) {
	cli, rt := pllumCountingClient(t, &countedAnswer{status: http.StatusBadGateway}, &countedAnswer{status: http.StatusOK, body: `{}`})
	began := time.Now()
	_, err := cli.NewChat(context.Background(), NewURN("urn:li:fsd_profile:ACoAAInventedPerson"), "invented text", "origin-token-invented")
	var re *ResponseError
	if !errors.As(err, &re) || re.StatusCode != http.StatusBadGateway {
		t.Fatalf("NewChat's error is %v, want a *ResponseError with 502", err)
	}
	if n := rt.count(); n != 1 {
		t.Errorf("NewChat made %d requests, want 1", n)
	}
	if took := time.Since(began); took >= time.Second {
		t.Errorf("NewChat took %s, want under 1 s (no retry wait)", took)
	}
}

func TestPllumNewChatAsksNothingWithoutItsParts(t *testing.T) {
	cli, rt := pllumCountingClient(t, &countedAnswer{status: http.StatusOK, body: `{}`})
	person := NewURN("urn:li:fsd_profile:ACoAAInventedPerson")
	for _, tc := range []struct {
		who         URN
		text, token string
	}{{URN{}, "x", "t"}, {person, "", "t"}, {person, "x", ""}} {
		if _, err := cli.NewChat(context.Background(), tc.who, tc.text, tc.token); !errors.Is(err, ErrNewChatRequest) {
			t.Errorf("NewChat(%v, %q, %q) gave %v", tc.who, tc.text, tc.token, err)
		}
	}
	if n := rt.count(); n != 0 {
		t.Errorf("%d requests, want none", n)
	}
}
