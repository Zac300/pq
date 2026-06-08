package pq

import (
	"context"
	"sync"
	"testing"

	"github.com/lib/pq/internal/pqtest"
)

// TestTransactionPoolingUnnamedStatement exercises the unnamed prepared
// statement under concurrent load with two query shapes that have the SAME
// parameter count but DIFFERENT result-column counts and mixed column types (so
// the driver emits explicit per-column result-format codes in Bind).
//
// Behind PgBouncer in transaction pooling mode (the pgbouncer-transaction CI
// lane, PGPORT=6433, pool_size=2, server_round_robin) the implicit transaction
// boundary between Parse and Bind lets consecutive statements rotate between
// backends. Without terminating the unnamed Parse/Describe with a Flush instead
// of a Sync (see (*conn).prepareTo), the Bind lands on a backend that never saw
// the Parse and the query fails with one of:
//
//	pq: prepared statement "" does not exist
//	pq: bind message supplies N parameters, but prepared statement "" requires M
//	pq: bind message has N result formats but query has M columns
//
// Against a direct PostgreSQL connection there is no pooler to split the
// statement, so this is just a concurrency smoke test; its regression value is
// in the transaction-mode lane.
func TestTransactionPoolingUnnamedStatement(t *testing.T) {
	pqtest.SkipCockroach(t)

	// Two shapes, both with one bind parameter, returning 5 vs 10 columns of
	// mixed integer/text/uuid types.
	const (
		q5  = `SELECT $1::int4 a, 'x'::text b, 2::int8 c, 'y'::text d, '00000000-0000-0000-0000-000000000000'::uuid e`
		q10 = `SELECT $1::int4 a, 'a'::text b, 2::int8 c, 'b'::text d, '00000000-0000-0000-0000-000000000000'::uuid e, 4::int8 f, 'c'::text g, 5::int2 h, 'd'::text i, 6::int4 j`
	)

	db := pqtest.MustDB(t)
	db.SetMaxOpenConns(10)

	ctx := context.Background()
	const workers, perWorker = 16, 100

	scanN := func(q string, n int) error {
		vals := make([]any, n)
		ptrs := make([]any, n)
		for i := range ptrs {
			ptrs[i] = &vals[i]
		}
		return db.QueryRowContext(ctx, q, 1).Scan(ptrs...)
	}

	var wg sync.WaitGroup
	errc := make(chan error, workers*perWorker)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			q, n := q5, 5
			if w%2 == 0 {
				q, n = q10, 10
			}
			for i := 0; i < perWorker; i++ {
				if err := scanN(q, n); err != nil {
					errc <- err
				}
			}
		}(w)
	}
	wg.Wait()
	close(errc)

	var first error
	failed := 0
	for err := range errc {
		failed++
		if first == nil {
			first = err
		}
	}
	if failed > 0 {
		t.Fatalf("%d/%d unnamed-statement queries failed under concurrent load; first error: %v",
			failed, workers*perWorker, first)
	}
}
