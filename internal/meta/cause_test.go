package meta

import (
	"context"
	"errors"
	"testing"

	"go.mau.fi/mautrix-meta/pkg/messagix/types"

	"github.com/matwhiting/pllum-connect/internal/wire"
	"github.com/matwhiting/pllum-connect/internal/writefail"
)

// Every value here is invented.

type mapValues map[string]string

func (m mapValues) Get(name string) string    { return m[name] }
func (m mapValues) Keep(name, v string) error { m[name] = v; return nil }

// A request Meta refused is the kind it was, as before, and carries
// Meta's own error for the failure line alone.
func TestARefusedRequestCarriesMetasErrorForTheLine(t *testing.T) {
	c := newClock()
	s := &Session{Pace: c.pace(), Values: mapValues{}, KindOf: func(error) wire.Kind { return wire.Internal },
		Terminal: func(wire.Kind) bool { return false }}
	raw := &types.GraphQLError{Code: 1675030, Message: "thread 1710347213870348"}
	err := s.Request(context.Background(), func() bool { return true }, func(context.Context) error { return raw },
		func() {}, func(wire.Kind) {})
	if wire.KindOf(err) != wire.Internal || err.Error() != "internal" {
		t.Fatalf("err = %v (%s)", err, wire.KindOf(err))
	}
	var ge *types.GraphQLError
	if errors.As(err, &ge) {
		t.Fatalf("Meta's error reached errors.As: behaviour would change")
	}
	if writefail.CauseOf(err) != raw {
		t.Fatalf("the cause is %v, want Meta's error", writefail.CauseOf(err))
	}
	if got := writefail.Cause(writefail.CauseOf(err)); got != "*types.GraphQLError code 1675030" {
		t.Fatalf("Cause = %q", got)
	}
}

func TestAStatusErrorNamesItsStatus(t *testing.T) {
	if got := writefail.Cause(StatusError(503)); got != "meta.StatusError status 503" {
		t.Fatalf("Cause = %q", got)
	}
}
