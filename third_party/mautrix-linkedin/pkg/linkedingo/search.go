// mautrix-linkedin - A Matrix-LinkedIn puppeting bridge.
//
// Modified by Pllum Connect on 2026-12-02: Search is tried once
// (WithoutRetry), logs nothing (not the search words, the URL that carries
// them, or the answer), keeps the search words out of a failed
// connection's error, and reads each profile's public ID and headline (see
// PLLUM-CHANGES.md at the root of this copy).
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU Affero General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU Affero General Public License for more details.
//
// You should have received a copy of the GNU Affero General Public License
// along with this program.  If not, see <https://www.gnu.org/licenses/>.

package linkedingo

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"

	"github.com/rs/zerolog"
)

const searchProfileType = "com.linkedin.voyager.dash.identity.profile.Profile"

type SearchResult struct {
	ProfileURN     URN
	FirstName      string
	LastName       string
	ProfilePicture *VectorImage
	// PublicIdentifier is the profile's public ID (its linkedin.com/in/
	// address), and Headline its headline: each empty when the answer
	// carries none, or carries it in a shape not read here.
	PublicIdentifier string
	Headline         string
}

type searchResponse struct {
	Included []searchProfile `json:"included,omitempty"`
}

type searchProfile struct {
	Type           string                `json:"$type,omitempty"`
	EntityURN      URN                   `json:"entityUrn,omitempty"`
	FirstName      string                `json:"firstName,omitempty"`
	LastName       string                `json:"lastName,omitempty"`
	ProfilePicture *searchProfilePicture `json:"profilePicture,omitempty"`
	// Read leniently: a shape not known here is empty, never a failed
	// search.
	PublicIdentifier searchText `json:"publicIdentifier,omitempty"`
	Headline         searchText `json:"headline,omitempty"`
}

// searchText is a profile's text as the answer may give it: a string, or
// attributed text ({"text": …}). Anything else is empty.
type searchText string

func (t *searchText) UnmarshalJSON(b []byte) error {
	var s string
	if json.Unmarshal(b, &s) == nil {
		*t = searchText(s)
		return nil
	}
	var a struct {
		Text string `json:"text"`
	}
	if json.Unmarshal(b, &a) == nil {
		*t = searchText(a.Text)
		return nil
	}
	*t = ""
	return nil
}

type searchProfilePicture struct {
	DisplayImageReferenceResolutionResult struct {
		VectorImage *VectorImage `json:"vectorImage,omitempty"`
	} `json:"displayImageReferenceResolutionResult,omitempty"`
}

func (p *searchProfilePicture) vectorImage() *VectorImage {
	if p == nil {
		return nil
	}
	return p.DisplayImageReferenceResolutionResult.VectorImage
}

// Search asks the messaging typeahead (what linkedin.com's New message
// sends as a name is typed) once. Nothing is logged: the request runs
// under a logger that writes nowhere, whatever logger ctx carries, since
// the library logs every request's URL, and this one's carries the search
// words.
func (c *Client) Search(ctx context.Context, keywords string) ([]SearchResult, error) {
	ctx = zerolog.New(io.Discard).WithContext(ctx)

	var raw json.RawMessage
	_, err := c.newAuthedRequest(http.MethodGet, linkedInVoyagerGraphQLURL).
		WithCSRF().
		WithXLIHeaders().
		WithRawQuery(fmt.Sprintf(
			"includeWebMetadata=true&variables=(keyword:%s,types:List(CONNECTIONS,GROUP_THREADS,PEOPLE,COWORKERS))&queryId=%s",
			strings.ReplaceAll(url.QueryEscape(keywords), "+", "%20"), graphQLQueryIDVoyagerMessagingTypeahead,
		)).
		WithHeader("accept", contentTypeJSONLinkedInNormalized).
		WithoutRetry().
		Do(ctx, &raw)
	if err != nil {
		// A failed connection's *url.Error names the URL, search words and
		// all: it is kept to the address without its query. DoRaw's only
		// such error is doRawRetry's "failed to send request: %w" directly
		// around it, whose text was made with the URL in it, so that is
		// made again, the same shape.
		var ue *url.Error
		if errors.As(err, &ue) && ue != nil {
			ue.URL = linkedInVoyagerGraphQLURL
			err = fmt.Errorf("failed to send request: %w", ue)
		}
		return nil, err
	}

	var response searchResponse
	if err := json.Unmarshal(raw, &response); err != nil {
		return nil, fmt.Errorf("failed to parse search response: %w", err)
	}

	results := []SearchResult{}
	for _, inc := range response.Included {
		if inc.Type != searchProfileType {
			continue
		}
		results = append(results, SearchResult{
			ProfileURN:       inc.EntityURN,
			FirstName:        inc.FirstName,
			LastName:         inc.LastName,
			ProfilePicture:   inc.ProfilePicture.vectorImage(),
			PublicIdentifier: string(inc.PublicIdentifier),
			Headline:         string(inc.Headline),
		})
	}
	return results, nil
}
