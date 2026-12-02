# Pllum Connect's changes to mautrix-linkedin

This folder is a copy of `go.mau.fi/mautrix-linkedin` at
`v0.2609.1-0.20261103213510-3127fea810c0` (commit `3127fea`, 2026-11-03):
its `go.mod`, `go.sum`, `LICENSE`, `LICENSE.exceptions` and `pkg/linkedingo/`,
nothing else. Pllum Connect builds against it through
`replace go.mau.fi/mautrix-linkedin => ./third_party/mautrix-linkedin` in its
own `go.mod`. It is AGPL-3.0-or-later, as the original is (see `LICENSE`), and
every file changed here says so at its top.

Every change, and nothing else:

## 1. Conversations paged by their cursor, by folder (2026-11-19, 2026-11-23)

- `pkg/linkedingo/conversations.go` gains
  `func (c *Client) GetConversationsWithNextCursor(ctx context.Context, category, cursor string) (*CollectionResponse[ConversationCursorMetadata, Conversation], error)`
  and the query ID it uses,
  `graphQLQueryIDMessengerConversationsWithNextCursor`
  (`messengerConversations.9501074288a12f3ae9e3c7ea243bccbf`, the ID of
  mautrix/linkedin PR #122).
- Why: LinkedIn ignores `lastUpdatedBefore`, so `GetConversationsUpdatedBefore`
  answers the same newest 20 conversations on every page (mautrix/linkedin
  issue #56). Pllum's read-only spike on 2026-11-19 paged the same
  by-category query (primary inbox, 20 a page) by the response's
  `metadata.nextCursor`, sent back URL-escaped as the GraphQL variable
  `nextCursor`, with this query ID: 15 pages, 300 distinct conversations.
  An empty cursor asks for the first page.
- The folder (2026-11-23): `category` goes into the query's predicate,
  `(predicateUnions:List((conversationCategoryPredicate:(category:<category>))))`,
  built by `conversationCategoryQuery`; an empty `category` is
  `PRIMARY_INBOX`, which the first version of the method asked alone. Pllum
  Connect lists `INBOX` and `ARCHIVE` with it (conversations LinkedIn returns
  carry `categories` such as `INBOX`, `PRIMARY_INBOX`, `SECONDARY_INBOX`,
  `INMAIL`, `SPAM`). A cursor belongs to the category it came from.
- Test: `pkg/linkedingo/conversations_pllum_test.go` (a fake round-tripper;
  no request leaves the machine), including that the category variable goes
  into the predicate.
- Drop it when the library pages conversations itself.

## 2. A send is tried once (2026-11-19)

- `pkg/linkedingo/request.go`: `authedRequest` gains `noRetry bool` and
  `func (a *authedRequest) WithoutRetry() *authedRequest`; in `DoRaw`, both
  `if retryCount >= 5 {` (the network-error branch and the 502/503/504
  branch) become `if retryCount >= 5 || a.noRetry {`.
- `pkg/linkedingo/messages.go`: `SendMessage` adds `.WithoutRetry()` to its
  request chain.
- Why: `DoRaw` tries a request that fails on the network, or gets a 502, 503
  or 504, up to five more times (waiting 2 s, doubling), and `SendMessage`
  went through that loop with the same `originToken` and
  `dedupeByClientGeneratedToken: false`, so one send could reach LinkedIn up
  to six times. Now a network error on a send comes back at once, and a 502
  to 504 as a `*ResponseError`. Pllum Connect reads both as unclear and never
  sends again; Pllum's outbox settles the send by the chat's lines. Every
  other request (uploads, reactions, marks, reads) keeps the library's
  retries: a repeat of those changes nothing.
- Test: `pkg/linkedingo/request_pllum_test.go` (a counting round-tripper; no
  request leaves the machine).
- Drop it when the library can send without retrying.

## 3. A heartbeat pushed back stops the stream (2026-11-19)

- `pkg/linkedingo/realtime.go`: in `runHeartbeatsLoop`, the heartbeat's
  answer is kept; its body is closed, and an answer outside 2xx stops the
  stream with `fmt.Errorf("heartbeat: %w", &ResponseError{StatusCode: …})`.
  `readRealtimeStream` returns that cause, and `realtimeConnectLoop` hands it
  to the `TransientDisconnect` handler.
- Why: the loop checked only `DoRaw`'s error, which is nil for any status but
  a 502 to 504 the library gave up on, and it never closed the body. So a
  403, 429, 999 or 302 that only the heartbeat met went unseen, and the
  heartbeat went on every minute. Pllum Connect pauses every LinkedIn request
  on a 403, 429 or 999 and ends the session on a 302; with this change its
  `TransientDisconnect` handler sees the heartbeat's answer like any other.
- Test: `pkg/linkedingo/realtime_pllum_test.go` (a fake round-tripper; no
  request leaves the machine).
- Drop it when the library reads the heartbeat's status itself.

## 4. A new chat carries his message, to one person, once (2026-12-01)

- `pkg/linkedingo/messages.go`: `NewChat` becomes
  `func (c *Client) NewChat(ctx context.Context, participant URN, text string, originToken string) (*MessageSentResponse, error)`.
  It sends `text` in place of the library's fixed "New chat", under the
  caller's `originToken` in place of a new UUID, to exactly one participant
  (its profile URN, as `AsFsdProfile`), with no conversation title, and adds
  `.WithoutRetry()` to its request chain, as `SendMessage` has (change 2).
  With no participant, text or origin token it asks nothing and returns
  `ErrNewChatRequest`. The `uuid` import it no longer needs goes.
- Why: the library's `NewChat` opened every conversation with the words "New
  chat" as its first message, so a first message from Pllum would have
  been two messages, the first one not his. It also made its own origin
  token, so Pllum Connect could not keep the send under the ID it answers
  with (`li-pending:<origin token>`), and it went through `DoRaw`'s retry
  loop, so one new chat could reach LinkedIn up to six times. Pllum Connect
  asks it once, ever, only with `--new-chats linkedin`, at most three a
  local day, and starts only one-to-ones.
- Test: `pkg/linkedingo/newchat_pllum_test.go` (fake round-trippers; no
  request leaves the machine): the body holds his text and the caller's
  origin token, one recipient and no title, never "New chat"; a 502 is one
  request; missing parts ask nothing.
- Drop it when the library's `NewChat` takes the first message and the
  origin token and can send without retrying.

## 5. A new group carries his message, to 2 to 10 people, once (2026-12-02)

- `pkg/linkedingo/messages.go` gains
  `func (c *Client) NewGroupChat(ctx context.Context, participants []URN, text string, originToken string) (*MessageSentResponse, error)`.
  It is change 4's `NewChat` request for several people: one POST to the
  messaging API's `createMessage`, with `text` as the first message, under
  the caller's `originToken`, every participant in `hostRecipientUrns` (each
  as its profile URN, `AsFsdProfile`), the same mailbox, headers and
  `dedupeByClientGeneratedToken: false`, no conversation title, and
  `.WithoutRetry()` (change 2). With fewer than 2 or more than 10
  participants, an empty one, the same person twice, or no text or origin
  token it asks nothing and returns `ErrNewChatRequest`.
- Why: the library starts a conversation only through its `NewChat`, which
  took one person; a group of several needs every person in
  `hostRecipientUrns` of the one request, so the group never exists
  without his message (one request, not a create and then a send).
  Without `WithoutRetry` the request would go through `DoRaw`'s retry loop,
  so one new group could reach LinkedIn up to six times. Nothing else
  re-sends it: the library's `http.Client` follows no redirect
  (`checkHTTPRedirect` answers `http.ErrUseLastResponse`), and Go's
  transport re-sends a POST only when none of it was written (HTTP/1) or
  the server said it never processed it (HTTP/2). Pllum Connect asks it
  once, ever, only with `--new-groups linkedin` (and `--new-chats
  linkedin`), at most one a local day.
- Test: `pkg/linkedingo/messages_group_pllum_test.go` (fake
  round-trippers; no request leaves the machine): the body holds every
  person, his text and the caller's origin token, no title, never "New
  chat"; it is `NewChat`'s request otherwise; a 502, 503, 504 or a network
  error is one request; 1 or 11 people, an empty or repeated one, no text
  or no token ask nothing; and a 307 or 308 answering it, `NewChat` or
  `SendMessage` is one request, never followed.
- Drop it when the library starts groups with a first message and the
  origin token and can send without retrying.

## 6. A search is tried once and logs nothing (2026-12-02)

- `pkg/linkedingo/search.go`: `Search` adds `.WithoutRetry()` (change 2)
  to its request chain and runs it under a logger that writes nowhere
  (`zerolog.New(io.Discard)` on its context, whatever logger the caller's
  context carries, the default context logger included). Its own two log
  lines that carried the search words (`Str("keywords", …)`) and the raw
  answer (`RawJSON("response", …)`) go, with the counts line that hung off
  the first. A failed connection's `*url.Error`, which names the URL and so
  the search words, is kept to the address without its query, and
  `DoRaw`'s `"failed to send request: %w"` around it made again in the same
  shape (`errors.Is`/`errors.As` find what they found before).
  `SearchResult` gains `PublicIdentifier string` and `Headline string`,
  read from each profile entity's `publicIdentifier` and `headline` keys
  (a string, or attributed text `{"text": …}`); either is empty when the
  answer carries none, and a value in any other shape is empty too, never a
  failed search. The query string, headers, query ID and result types are
  unchanged.
- Why: `DoRaw` tries a request that fails on the network, or gets a 502,
  503 or 504, up to five more times, so one search could reach LinkedIn up
  to six times: a burst a person typing in linkedin.com's New message never
  makes. And the library logged the search words on every log line of the
  search, the raw answer (names, headlines, IDs) when it found no one, and,
  in `DoRaw`, the request's URL, which carries the search words, on every
  request. Pllum Connect's search text and results are never logged
  (`internal/quiet` already silences zerolog; this keeps them out of any
  logger the library is later given). Pllum Connect asks it once per
  search, only with `--people-search linkedin`, at most 10 an hour and 30 a
  day, never while LinkedIn is paused, and shows the public ID and headline
  as the found person's username and detail. The entity keys are LinkedIn's
  dash profile's, as the library's own profile reads use
  (`publicIdentifier`), and were not checked against a recorded typeahead
  answer; a key LinkedIn does not send leaves its field empty. "Once" is the
  library's and Pllum Connect's: Go's own HTTP/1 transport may still re-send
  this GET a single time when a kept-alive connection it reused turns out to
  be dead before any of LinkedIn's answer arrives, as a browser does on a
  stale connection; it never does so for the POSTs that write (changes 2, 4
  and 5) once any byte of one was written.
- Test: `pkg/linkedingo/search_pllum_test.go` (fake round-trippers; no
  request leaves the machine): the query is exactly the web's; a 502, 503,
  504 or a network error is one request, and a 307 or 308 one request,
  never followed; no logger (the context's or the default) gets the search
  words, the URL or the answer, whatever LinkedIn answers; a failed
  connection's error holds no search words and keeps its shape; the public
  ID and headline are read in both shapes, and are empty when absent or odd.
- Drop it when the library searches once and logs no keywords.
