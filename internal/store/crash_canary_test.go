//go:build crashcanary

package store

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/lalobeq/alumia-agent-v2/internal/protocol"
)

// canaryEnv picks which broken writer childAppend is: "split" or "early".
// `make crash-canary` runs the crash test once with each, and requires each to
// fail on the check written for it.
const canaryEnv = "ALUMIA_CRASH_CANARY"

// childAppend, deliberately broken, in one of two ways.
//
// "split" commits each record on its own rather than the batch as one
// transaction, so the batch check finds a transaction that committed halfway.
//
// "early" says each batch is stored one batch before it stores it, as a queue
// that answers at once and writes in the background would. The kill then always
// finds a batch acknowledged and not on disk. Saying the same batch just before
// storing it is the plainer break, and was caught in only about six rounds of
// ten, because a kill during the commit's flush still leaves the batch in the
// operating system's hands; one batch ahead is caught in every round, so the
// canary does not fail to fail by chance.
//
// Each breaks the *writer*, not the test. A canary that weakened an assertion
// would prove nothing at all; these leave every assertion exactly as it is and
// hand it a writer that genuinely breaks the property.
//
// Nothing in this file is compiled into an ordinary build or an ordinary test
// run. It exists only under `make crash-canary`, which requires the crash test
// to fail and reports a problem if it passes.
func childAppend(ctx context.Context, s *Store, b int, recs []protocol.Record, acked func(b int)) error {
	switch mode := os.Getenv(canaryEnv); mode {
	case "split":
		received := time.Now().UnixMilli()
		for _, r := range recs {
			id := EventID("crash", protocol.FuncPassing, r)
			if _, err := s.db.ExecContext(ctx, insertEvent,
				id, "crash", protocol.FuncPassing, canonical(r), received); err != nil {
				return err
			}
		}
		acked(b)
		return nil
	case "early":
		acked(b + 1)
		_, err := s.Append(ctx, "crash", protocol.FuncPassing, recs, nil)
		return err
	default:
		return fmt.Errorf("%s=%q: want split or early", canaryEnv, mode)
	}
}
