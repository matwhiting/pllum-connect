# Pllum Connect

Pllum's network helper: Go, AGPL-3.0, public. The contract is [PROTOCOL.md](PROTOCOL.md); how to build, run and test is in [README.md](README.md). Pllum's own rules for the helper (what it may write to each network, and when) live in Pllum's `CLAUDE.md`, rule 14.

## Rules

- Every failed write records the step it failed at and a scrubbed cause (`internal/writefail`): on the outbox row (`fail_step`, answered as `failStep`) and as one line in the network's diagnostics file. Never the raw error string: the cause is built only from typed fields (error types, HTTP statuses, the network's numeric codes). A new write path marks its steps with `writefail.At` and keeps the library's error with `writefail.Caused`.
- Nothing private in a log, a diagnostics line, an error or a test fixture: no message text, ID, JID, number, address, name, URL or token. Fixtures are invented.
- `go test ./...` before every commit.
