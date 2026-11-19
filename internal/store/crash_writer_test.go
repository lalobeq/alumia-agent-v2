//go:build !crashcanary

package store

import (
	"context"

	"github.com/lalobeq/alumia-agent-v2/internal/protocol"
)

// childAppend is what the crash-test child writes with: the real thing.
//
// Its counterpart under the crashcanary tag is deliberately broken, so that
// `make crash-canary` can show the crash assertions failing. A test that has
// only ever passed is not known to work — green is also what it would be if the
// assertions were vacuous.
func childAppend(ctx context.Context, s *Store, recs []protocol.Record) error {
	_, err := s.Append(ctx, "crash", protocol.FuncPassing, recs, nil)
	return err
}
