//go:build iceflow_pg_restart

package main

import (
	"testing"
	"time"

	"github.com/gostdlib/base/context"
	"github.com/jackc/pgx/v5"
)

// TestReferenceStatsIsolation compares the full upstream statistics transcript on its own socket-only PostgreSQL
// cluster. A private database alone cannot isolate shared SLRU counters or cluster-wide prepared transaction names.
// Before the cluster stops, a fresh connection checks for outstanding prepared transactions and leftover runner schemas.
func TestReferenceStatsIsolation(t *testing.T) {
	t.Parallel()
	tester, spans := privateIsolationInputs(t)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	dsn, _ := privatePostgres(t, ctx)
	const base = "src/test/isolation/"
	item := isolationCase{ID: "stats", Source: spans[base+"specs/stats.spec"], Expected: spans[base+"expected/stats.out"]}
	result, err := runIsolation(ctx, isolationArgs{dsn: dsn, cache: ".cache/upstream", tester: tester, test: item})
	if err != nil || len(result.Permutations) != 56 || result.OutputSHA256 != item.Expected.SHA256 {
		t.Fatalf("%s: %d permutations, output %s: %v", item.ID, len(result.Permutations), result.OutputSHA256, err)
	}
	observer, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if err := observer.Close(cleanup); err != nil {
			t.Error(err)
		}
	}()
	var prepared, schemas int
	err = observer.QueryRow(ctx, `SELECT (SELECT count(*) FROM pg_catalog.pg_prepared_xacts),
		(SELECT count(*) FROM pg_catalog.pg_namespace WHERE starts_with(nspname::text, 'iceflow_conformance_'))`).Scan(&prepared, &schemas)
	if err != nil || prepared != 0 || schemas != 0 {
		t.Fatalf("after stats isolation: %d prepared transactions, %d runner schemas: %v", prepared, schemas, err)
	}
}
