//go:build iceflow_local_case && iceflow_pg_restart

package main

import "testing"

// TestPrivateOracleActionBoundary checks transaction ownership on its own socket-only PostgreSQL server.
func TestPrivateOracleActionBoundary(t *testing.T) {
	t.Parallel()
	dsn, _ := privatePostgres(t, t.Context())
	oracleActionBoundary(t, dsn)
}

// TestPrivateLocalReadCase uses a socket-only PostgreSQL 18.0 server owned by this test, regardless of
// the configured reference DSN. It runs serially because the fixture configures child process environments.
func TestPrivateLocalReadCase(t *testing.T) {
	t.Setenv("ICEFLOW_TEST_PG_DSN", "")
	dsn, _ := privatePostgres(t, t.Context())
	localReadCase(t, dsn)
}
