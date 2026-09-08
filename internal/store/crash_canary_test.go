//go:build crashcanary

package store

import (
	"context"
	"time"

	"github.com/lalobeq/alumia-agent-v2/internal/protocol"
)

// childAppend, deliberately broken: each record is committed on its own rather
// than the batch being one transaction.
//
// It breaks the *store*, not the test. A canary that weakened an assertion
// would prove nothing at all; this leaves every assertion exactly as it is and
// hands it a writer that genuinely violates the property, so what fails is the
// batch-boundary check finding a transaction that committed halfway.
//
// Nothing in this file is compiled into an ordinary build or an ordinary test
// run. It exists only under `make crash-canary`, which requires the crash test
// to fail and reports a problem if it passes.
func childAppend(ctx context.Context, s *Store, recs []protocol.Record) error {
	received := time.Now().UnixMilli()
	for _, r := range recs {
		id := EventID("crash", protocol.FuncPassing, r)
		if _, err := s.db.ExecContext(ctx, insertEvent,
			id, "crash", protocol.FuncPassing, canonical(r), received); err != nil {
			return err
		}
	}
	return nil
}
