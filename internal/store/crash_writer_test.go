//go:build !crashcanary

package store

import (
	"context"

	"github.com/lalobeq/alumia-agent-v2/internal/protocol"
)

// childAppend is what the crash-test child writes with: the real thing. It
// stores batch b, and says so only once Append has returned, as the listener
// acknowledges a message only once Append has returned.
//
// Its counterparts under the crashcanary tag are deliberately broken, so that
// `make crash-canary` can show the crash assertions failing. A test that has
// only ever passed is not known to work — green is also what it would be if the
// assertions were vacuous.
func childAppend(ctx context.Context, s *Store, b int, recs []protocol.Record, acked func(b int)) error {
	if _, err := s.Append(ctx, "crash", protocol.FuncPassing, recs, nil); err != nil {
		return err
	}
	acked(b)
	return nil
}
