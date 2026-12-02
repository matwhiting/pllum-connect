// Pllum Connect's tests of its one-attempt, silent Search (PLLUM-CHANGES.md,
// change 6). Every request goes to a fake round-tripper: nothing leaves the
// Mac, and every URN, name, headline and search word here is invented.

package linkedingo

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"
)

// pllumSearchWords are invented search words, and the forms they take in
// a URL.
const pllumSearchWords = "zyx invented"

var pllumSearchForms = []string{"zyx", "zyx+invented", "zyx%20invented"}

// pllumSearchAnswer is an invented typeahead answer: three profiles (one
// with a public ID and a headline as text, one with a headline as
// attributed text, one with neither) and a group thread the search skips.
const pllumSearchAnswer = `{"data":{},"included":[
	{"$type":"com.linkedin.voyager.dash.identity.profile.Profile","entityUrn":"urn:li:fsd_profile:ACoAAInventedFound1",
	 "firstName":"Invented","lastName":"Found One","publicIdentifier":"invented-found-one","headline":"Invented headline one"},
	{"$type":"com.linkedin.voyager.dash.identity.profile.Profile","entityUrn":"urn:li:fsd_profile:ACoAAInventedFound2",
	 "firstName":"Invented","lastName":"Found Two","publicIdentifier":"invented-found-two","headline":{"text":"Invented headline two"}},
	{"$type":"com.linkedin.voyager.dash.identity.profile.Profile","entityUrn":"urn:li:fsd_profile:ACoAAInventedFound3",
	 "firstName":"Invented","lastName":"Found Three"},
	{"$type":"com.linkedin.messenger.Conversation","entityUrn":"urn:li:msg_conversation:invented-group"}
]}`

func TestSearchSendsTheWebsQuery(t *testing.T) {
	cli, rt := pllumTestClient(t, pllumSearchAnswer)
	if _, err := cli.Search(context.Background(), "sam lee"); err != nil {
		t.Fatalf("Search: %v", err)
	}
	if len(rt.reqs) != 1 {
		t.Fatalf("%d requests, want 1", len(rt.reqs))
	}
	req := rt.reqs[0]
	want := "includeWebMetadata=true&variables=(keyword:sam%20lee,types:List(CONNECTIONS,GROUP_THREADS,PEOPLE,COWORKERS))&queryId=voyagerMessagingDashMessagingTypeahead.7f566173ac0c94b510b3dc2b2a6763d4"
	if req.URL.RawQuery != want {
		t.Errorf("the query is\n%s\nwant\n%s", req.URL.RawQuery, want)
	}
	if req.Method != http.MethodGet || req.URL.Host != "www.linkedin.com" || req.URL.Path != "/voyager/api/graphql" {
		t.Errorf("asked %s %s%s", req.Method, req.URL.Host, req.URL.Path)
	}
	if got := req.Header.Get("accept"); got != "application/vnd.linkedin.normalized+json+2.1" {
		t.Errorf("accept is %q", got)
	}
	if req.Header.Get("csrf-token") == "" || req.Header.Get("X-RestLI-Protocol-Version") != "2.0.0" {
		t.Errorf("the request lacks the CSRF or LinkedIn headers: %v", req.Header)
	}
}

func TestSearchIsTriedOnce(t *testing.T) {
	for _, answer := range []*countedAnswer{{status: http.StatusBadGateway}, {status: http.StatusServiceUnavailable}, {status: http.StatusGatewayTimeout}, nil} {
		cli, rt := pllumCountingClient(t, answer, &countedAnswer{status: http.StatusOK, body: pllumSearchAnswer})
		began := time.Now()
		got, err := cli.Search(context.Background(), pllumSearchWords)
		if err == nil {
			t.Errorf("answer %+v: Search succeeded with %d results", answer, len(got))
		}
		var re *ResponseError
		if answer != nil && (!errors.As(err, &re) || re.StatusCode != answer.status) {
			t.Errorf("Search's error is %v, want a *ResponseError with %d", err, answer.status)
		}
		if answer == nil && !errors.Is(err, errInventedNetwork) {
			t.Errorf("Search's error is %v, want the network's", err)
		}
		if n := rt.count(); n != 1 {
			t.Errorf("answer %+v: Search made %d requests, want 1", answer, n)
		}
		if took := time.Since(began); took >= time.Second {
			t.Errorf("Search took %s, want under 1 s (no retry wait)", took)
		}
	}
}

// A redirect answering the search comes back as LinkedIn's answer, never
// followed.
func TestSearchNeverFollowsARedirect(t *testing.T) {
	for _, status := range []int{http.StatusTemporaryRedirect, http.StatusPermanentRedirect} {
		cli, _ := pllumTestClient(t, "")
		rt := &redirectTransport{status: status}
		cli.http.Transport = rt
		_, err := cli.Search(context.Background(), pllumSearchWords)
		if got := rt.requests(); len(got) != 1 {
			t.Errorf("a %d: %d requests, want 1", status, len(got))
		}
		var re *ResponseError
		if !errors.As(err, &re) || re.StatusCode != status {
			t.Errorf("a %d gave %v, want a *ResponseError with %d", status, err, status)
		}
	}
}

// No logger, on the context or the default one, ever gets the search
// words, the URL that carries them, or the answer: whether LinkedIn
// answered people, no one, an error, or nothing.
func TestSearchLogsNothing(t *testing.T) {
	answers := map[string][]*countedAnswer{
		"people":        {{status: http.StatusOK, body: pllumSearchAnswer}},
		"no one":        {{status: http.StatusOK, body: `{"data":{},"included":[{"$type":"com.linkedin.messenger.Conversation","entityUrn":"urn:li:msg_conversation:invented-group"}]}`}},
		"an unreadable": {{status: http.StatusOK, body: `{"included":"invented-unreadable"}`}},
		"a 400":         {{status: http.StatusBadRequest, body: `{"invented":"refusal"}`}},
		"a 502":         {{status: http.StatusBadGateway}, {status: http.StatusOK, body: pllumSearchAnswer}},
		"the network":   {nil, {status: http.StatusOK, body: pllumSearchAnswer}},
	}
	body := []string{"ACoAAInventedFound", "Found One", "invented-found", "headline", "invented-group", "invented-unreadable", "refusal"}
	for name, answer := range answers {
		var buf bytes.Buffer
		logger := zerolog.New(&buf).Level(zerolog.TraceLevel)
		prev := zerolog.DefaultContextLogger
		zerolog.DefaultContextLogger = &logger
		for _, ctx := range []context.Context{logger.WithContext(context.Background()), context.Background()} {
			cli, _ := pllumCountingClient(t, answer...)
			_, _ = cli.Search(ctx, pllumSearchWords)
		}
		zerolog.DefaultContextLogger = prev
		logged := buf.String()
		for _, s := range append(append([]string{}, pllumSearchForms...), body...) {
			if strings.Contains(logged, s) {
				t.Errorf("%s: a log line holds %q:\n%s", name, s, logged)
			}
		}
	}
}

// The search's error never carries the URL with the search words: a
// failed connection names only the path.
func TestSearchErrorsHoldNoSearchWords(t *testing.T) {
	cli, _ := pllumCountingClient(t, nil)
	_, err := cli.Search(context.Background(), pllumSearchWords)
	if err == nil {
		t.Fatal("Search succeeded over a failing network")
	}
	for _, s := range pllumSearchForms {
		if strings.Contains(err.Error(), s) {
			t.Errorf("the error %q holds %q", err, s)
		}
	}
	if !strings.HasPrefix(err.Error(), "failed to send request: ") || !errors.Is(err, errInventedNetwork) {
		t.Errorf("the error %q lost its shape", err)
	}
}

func TestSearchReadsPublicIDAndHeadline(t *testing.T) {
	cli, _ := pllumTestClient(t, pllumSearchAnswer)
	got, err := cli.Search(context.Background(), pllumSearchWords)
	if err != nil {
		t.Fatalf("Search: %v", err)
	}
	want := []SearchResult{
		{ProfileURN: NewURN("urn:li:fsd_profile:ACoAAInventedFound1"), FirstName: "Invented", LastName: "Found One",
			PublicIdentifier: "invented-found-one", Headline: "Invented headline one"},
		{ProfileURN: NewURN("urn:li:fsd_profile:ACoAAInventedFound2"), FirstName: "Invented", LastName: "Found Two",
			PublicIdentifier: "invented-found-two", Headline: "Invented headline two"},
		{ProfileURN: NewURN("urn:li:fsd_profile:ACoAAInventedFound3"), FirstName: "Invented", LastName: "Found Three"},
	}
	if len(got) != len(want) {
		t.Fatalf("%d results, want %d: %+v", len(got), len(want), got)
	}
	for i := range want {
		g, w := got[i], want[i]
		if g.ProfileURN.String() != w.ProfileURN.String() || g.FirstName != w.FirstName || g.LastName != w.LastName ||
			g.PublicIdentifier != w.PublicIdentifier || g.Headline != w.Headline {
			t.Errorf("result %d is %+v, want %+v", i, g, w)
		}
	}
	// A key in a shape the search doesn't know is left empty, never a
	// failed search.
	cli, _ = pllumTestClient(t, `{"included":[{"$type":"com.linkedin.voyager.dash.identity.profile.Profile",
		"entityUrn":"urn:li:fsd_profile:ACoAAInventedFound4","firstName":"Invented","lastName":"Found Four",
		"publicIdentifier":42,"headline":["invented"]}]}`)
	got, err = cli.Search(context.Background(), pllumSearchWords)
	if err != nil || len(got) != 1 || got[0].PublicIdentifier != "" || got[0].Headline != "" || got[0].LastName != "Found Four" {
		t.Errorf("odd shapes gave %+v, %v", got, err)
	}
}
