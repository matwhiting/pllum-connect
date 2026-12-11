package writefail

import (
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"reflect"
	"strconv"
	"strings"
	"syscall"

	"go.mau.fi/mautrix-linkedin/pkg/linkedingo"
	"go.mau.fi/mautrix-meta/pkg/messagix"
	"go.mau.fi/mautrix-meta/pkg/messagix/dgw"
	"go.mau.fi/mautrix-meta/pkg/messagix/httpclient"
	"go.mau.fi/mautrix-meta/pkg/messagix/types"
	"go.mau.fi/whatsmeow"

	"github.com/matwhiting/pllum-connect/internal/wire"
)

// Cause is err described from typed fields only: each error in its chain
// by its Go type (a library's sentinel by its Go name instead), with the
// numbers its type holds (an HTTP status, a network's error code and
// subcode, an errno, a kind), in chain order, wrappers left out. It never
// reads an error's text, with two exceptions, each only the number a
// library appends to its own fixed words, and only when it is short enough
// to be a code (3 digits at most): Meta's "unexpected HTTP status N" and
// whatsmeow's "server returned error N" (neither keeps the number in a
// field). nil is "none".
func Cause(err error) string {
	if err == nil {
		return "none"
	}
	c := &causer{seen: map[string]bool{}, top: err}
	c.walk(err, 0)
	if len(c.parts) == 0 {
		return "none"
	}
	return strings.Join(c.parts, ", ")
}

// The most a cause names, and the deepest it looks.
const (
	maxParts = 6
	maxDepth = 12
)

type causer struct {
	parts []string
	seen  map[string]bool
	top   error
}

func (c *causer) add(part string) {
	if part == "" || c.seen[part] || len(c.parts) >= maxParts {
		return
	}
	c.seen[part] = true
	c.parts = append(c.parts, part)
}

func (c *causer) walk(err error, depth int) {
	if err == nil || depth > maxDepth || len(c.parts) >= maxParts {
		return
	}
	if name, ok := sentinelName(err); ok {
		// a sentinel is named, with the number its library appends to it;
		// nothing under it says more
		c.add(strings.TrimSpace(name + " " + c.appended(err)))
		return
	}
	if !wrapper(err) {
		c.add(strings.TrimSpace(typeName(err) + " " + strings.Join(fields(err), " ")))
	}
	if er, ok := err.(*types.ErrorResponse); ok && er != nil {
		for _, g := range er.Errors {
			if g != nil {
				c.walk(g, depth+1)
			}
		}
	}
	switch u := err.(type) {
	case interface{ Unwrap() []error }:
		for _, e := range u.Unwrap() {
			c.walk(e, depth+1)
		}
	case interface{ Unwrap() error }:
		c.walk(u.Unwrap(), depth+1)
	}
}

// appended is the number a library appends to its sentinel, when the
// sentinel is one that has it.
func (c *causer) appended(sentinel error) string {
	switch sentinel {
	case httpclient.ErrRateLimited:
		return "status 429"
	case httpclient.ErrUnexpectedError:
		if n, ok := after(c.top, httpclient.ErrUnexpectedError.Error()+" ", 3); ok && n >= 100 && n <= 599 {
			return "status " + strconv.Itoa(n)
		}
	case whatsmeow.ErrServerReturnedError:
		if n, ok := after(c.top, whatsmeow.ErrServerReturnedError.Error()+" ", 3); ok {
			return "code " + strconv.Itoa(n)
		}
	}
	return ""
}

// after is the number of at most max digits that follows prefix where it
// last appears in err's text, ended by the text's end or a non-digit.
func after(err error, prefix string, max int) (int, bool) {
	msg := err.Error()
	i := strings.LastIndex(msg, prefix)
	if i < 0 {
		return 0, false
	}
	rest := msg[i+len(prefix):]
	end := 0
	for end < len(rest) && rest[end] >= '0' && rest[end] <= '9' {
		end++
	}
	if end == 0 || end > max {
		return 0, false
	}
	n, err := strconv.Atoi(rest[:end])
	return n, err == nil
}

// wrapper reports whether err only wraps others, saying nothing itself.
func wrapper(err error) bool {
	switch typeName(err) {
	case "*fmt.wrapError", "*fmt.wrapErrors", "*errors.joinError", "*writefail.Error":
		return true
	}
	return false
}

// typeName is err's Go type. No name says "http", so no line can be
// mistaken for one holding an address: net/http's types are "web." and
// messagix/httpclient's sentinels "messagix.".
func typeName(err error) string {
	return strings.ReplaceAll(fmt.Sprintf("%T", err), "http", "web")
}

// statuser is an error that holds an HTTP status (meta.StatusError).
type statuser interface{ HTTPStatus() int }

// coder is a network's own error type holding a code the network answered
// with in a typed field (Messenger's error rows).
type coder interface{ FailCode() int64 }

// fields are the numbers err's own type holds.
func fields(err error) []string {
	var out []string
	code := func(label string, n int) {
		if n != 0 {
			out = append(out, label+" "+strconv.Itoa(n))
		}
	}
	switch e := err.(type) {
	case *wire.Error:
		if e != nil {
			out = append(out, "kind "+string(wire.KindOf(e)))
		}
	case *types.GraphQLError:
		if e != nil {
			code("code", e.Code)
			if n, ok := number(e.ApiErrorCode); ok {
				code("api", n)
			}
		}
	case *types.ErrorResponse:
		if e != nil {
			code("code", e.ErrorCode)
		}
	case *whatsmeow.IQError:
		if e != nil {
			code("code", e.Code)
		}
	case whatsmeow.DownloadHTTPError:
		if e.Response != nil {
			code("status", e.StatusCode)
		}
	case *linkedingo.ResponseError:
		if e != nil {
			code("status", e.StatusCode)
		}
	case *net.OpError:
		if e != nil {
			switch e.Op {
			case "dial", "read", "write", "accept", "close":
				out = append(out, "op "+e.Op)
			}
		}
	case syscall.Errno:
		code("errno", int(e))
	}
	if s, ok := err.(statuser); ok {
		code("status", s.HTTPStatus())
	}
	if c, ok := err.(coder); ok {
		code("code", int(c.FailCode()))
	}
	if ne, ok := err.(net.Error); ok && ne.Timeout() {
		out = append(out, "timeout")
	}
	return out
}

// number is a code a JSON field holds as a number (or as digits), when it
// is short enough to be one: at most 10 digits.
func number(v any) (int, bool) {
	switch n := v.(type) {
	case float64:
		if n == float64(int64(n)) && n > -1e10 && n < 1e10 {
			return int(n), true
		}
	case int:
		if n > -1e10 && n < 1e10 {
			return n, true
		}
	case string:
		if n != "" && len(n) <= 10 && strings.Trim(n, "0123456789") == "" {
			i, err := strconv.Atoi(n)
			return i, err == nil
		}
	}
	return 0, false
}

// sentinel is a library's error value, by its Go name.
type sentinel struct {
	err  error
	name string
}

var sentinels = []sentinel{
	{context.Canceled, "context.Canceled"},
	{context.DeadlineExceeded, "context.DeadlineExceeded"},
	{io.EOF, "io.EOF"},
	{io.ErrUnexpectedEOF, "io.ErrUnexpectedEOF"},
	{os.ErrNotExist, "os.ErrNotExist"},
	{os.ErrPermission, "os.ErrPermission"},
	{os.ErrDeadlineExceeded, "os.ErrDeadlineExceeded"},
	{net.ErrClosed, "net.ErrClosed"},

	{httpclient.ErrTokenInvalidated, "messagix.ErrTokenInvalidated"},
	{httpclient.ErrTokenInvalidatedRedirect, "messagix.ErrTokenInvalidatedRedirect"},
	{httpclient.ErrChallengeRequired, "messagix.ErrChallengeRequired"},
	{httpclient.ErrCheckpointRequired, "messagix.ErrCheckpointRequired"},
	{httpclient.ErrConsentRequired, "messagix.ErrConsentRequired"},
	{httpclient.ErrAccountSuspended, "messagix.ErrAccountSuspended"},
	{httpclient.ErrRequestFailed, "messagix.ErrRequestFailed"},
	{httpclient.ErrResponseReadFailed, "messagix.ErrResponseReadFailed"},
	{httpclient.ErrUnexpectedError, "messagix.ErrUnexpectedError"},
	{httpclient.ErrRateLimited, "messagix.ErrRateLimited"},
	{httpclient.ErrPageInternalServerError, "messagix.ErrPageInternalServerError"},
	{httpclient.ErrMaxRetriesReached, "messagix.ErrMaxRetriesReached"},
	{httpclient.ErrTooManyRedirects, "messagix.ErrTooManyRedirects"},
	{httpclient.ErrUserIDIsZero, "messagix.ErrUserIDIsZero"},
	{httpclient.ErrVersionIDNotFound, "messagix.ErrVersionIDNotFound"},
	{dgw.ErrSocketNotOpen, "dgw.ErrSocketNotOpen"},
	{dgw.ErrSocketAlreadyOpen, "dgw.ErrSocketAlreadyOpen"},
	{dgw.ErrDial, "dgw.ErrDial"},
	{dgw.ErrPongTimeout, "dgw.ErrPongTimeout"},
	{dgw.ErrUnauthorized, "dgw.ErrUnauthorized"},
	{dgw.ErrAckTimeout, "dgw.ErrAckTimeout"},
	{dgw.ErrClosedBeforeTimeout, "dgw.ErrClosedBeforeTimeout"},
	{dgw.ErrAlreadyClosed, "dgw.ErrAlreadyClosed"},
	{dgw.ErrReceiveTimeout, "dgw.ErrReceiveTimeout"},
	{messagix.ErrFatalSocketSyncError, "messagix.ErrFatalSocketSyncError"},
	{messagix.ErrCachedStateTooOld, "messagix.ErrCachedStateTooOld"},
	{types.ErrPleaseLogIn, "types.ErrPleaseLogIn"},
	{types.ErrPleaseReloadPage, "types.ErrPleaseReloadPage"},
	{types.ErrContentUnavailable, "types.ErrContentUnavailable"},

	{whatsmeow.ErrClientIsNil, "whatsmeow.ErrClientIsNil"},
	{whatsmeow.ErrNoSession, "whatsmeow.ErrNoSession"},
	{whatsmeow.ErrIQTimedOut, "whatsmeow.ErrIQTimedOut"},
	{whatsmeow.ErrNotConnected, "whatsmeow.ErrNotConnected"},
	{whatsmeow.ErrNotLoggedIn, "whatsmeow.ErrNotLoggedIn"},
	{whatsmeow.ErrMessageTimedOut, "whatsmeow.ErrMessageTimedOut"},
	{whatsmeow.ErrNoPrivacyToken, "whatsmeow.ErrNoPrivacyToken"},
	{whatsmeow.ErrNotInGroup, "whatsmeow.ErrNotInGroup"},
	{whatsmeow.ErrGroupNotFound, "whatsmeow.ErrGroupNotFound"},
	{whatsmeow.ErrMediaNotAvailableOnPhone, "whatsmeow.ErrMediaNotAvailableOnPhone"},
	{whatsmeow.ErrBroadcastListUnsupported, "whatsmeow.ErrBroadcastListUnsupported"},
	{whatsmeow.ErrUnknownServer, "whatsmeow.ErrUnknownServer"},
	{whatsmeow.ErrRecipientADJID, "whatsmeow.ErrRecipientADJID"},
	{whatsmeow.ErrServerReturnedError, "whatsmeow.ErrServerReturnedError"},
	{whatsmeow.ErrNoPermissionInGroup, "whatsmeow.ErrNoPermissionInGroup"},
	{whatsmeow.ErrRecipientNotOnWhatsApp, "whatsmeow.ErrRecipientNotOnWhatsApp"},
	{whatsmeow.ErrMediaDownloadFailedWith403, "whatsmeow.ErrMediaDownloadFailedWith403"},
	{whatsmeow.ErrMediaDownloadFailedWith404, "whatsmeow.ErrMediaDownloadFailedWith404"},
	{whatsmeow.ErrMediaDownloadFailedWith410, "whatsmeow.ErrMediaDownloadFailedWith410"},
	{whatsmeow.ErrIQBadRequest, "whatsmeow.ErrIQBadRequest"},
	{whatsmeow.ErrIQNotAuthorized, "whatsmeow.ErrIQNotAuthorized"},
	{whatsmeow.ErrIQForbidden, "whatsmeow.ErrIQForbidden"},
	{whatsmeow.ErrIQNotFound, "whatsmeow.ErrIQNotFound"},
	{whatsmeow.ErrIQNotAllowed, "whatsmeow.ErrIQNotAllowed"},
	{whatsmeow.ErrIQNotAcceptable, "whatsmeow.ErrIQNotAcceptable"},
	{whatsmeow.ErrIQGone, "whatsmeow.ErrIQGone"},
	{whatsmeow.ErrIQResourceLimit, "whatsmeow.ErrIQResourceLimit"},
	{whatsmeow.ErrIQLocked, "whatsmeow.ErrIQLocked"},
	{whatsmeow.ErrIQRateOverLimit, "whatsmeow.ErrIQRateOverLimit"},
	{whatsmeow.ErrIQInternalServerError, "whatsmeow.ErrIQInternalServerError"},
	{whatsmeow.ErrIQServiceUnavailable, "whatsmeow.ErrIQServiceUnavailable"},
	{whatsmeow.ErrIQPartialServerError, "whatsmeow.ErrIQPartialServerError"},

	{linkedingo.ErrTokenInvalidated, "linkedingo.ErrTokenInvalidated"},
}

// sentinelName is err's Go name when err is one of the sentinels itself
// (the same value, not one that matches it).
func sentinelName(err error) (string, bool) {
	if !reflect.TypeOf(err).Comparable() {
		return "", false
	}
	for _, s := range sentinels {
		if reflect.TypeOf(s.err) == reflect.TypeOf(err) && s.err == err {
			return s.name, true
		}
	}
	return "", false
}
