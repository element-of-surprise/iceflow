//go:build iceflow_pg_restart

package main

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/gostdlib/base/context"
	"github.com/gostdlib/base/errors"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// privateIsolationTester requires an explicit path to the native tester built from the pinned source.
func privateIsolationTester(t *testing.T) string {
	t.Helper()
	tester := os.Getenv("ICEFLOW_TEST_PG_ISOLATIONTESTER")
	if !filepath.IsAbs(tester) {
		t.Fatal("ICEFLOW_TEST_PG_ISOLATIONTESTER must name an absolute path to the pinned PostgreSQL 18.0 tester")
	}
	return tester
}

// privateIsolationInputs checks the pinned corpus and returns complete locked file spans and the native tester.
func privateIsolationInputs(t *testing.T) (string, map[string]sourceSpan) {
	t.Helper()
	tester := privateIsolationTester(t)
	const cache = ".cache/upstream"
	lock, err := readJSON[corpusLock]("upstream.lock.json")
	if err != nil {
		t.Fatal(err)
	}
	if err := verifyCorpus(t.Context(), cache, lock); err != nil {
		t.Fatal(err)
	}
	spans := make(map[string]sourceSpan)
	for _, file := range lock.Files {
		spans[file.Path] = sourceSpan{Path: file.Path, First: 1, Last: file.Lines, SHA256: file.SHA256}
	}
	return tester, spans
}

// TestReferenceRoleIsolation runs upstream schedules that create cluster-wide roles. Only a private cluster may
// run them: a fresh database alone cannot isolate role names. Each case uses its own database; the database
// ACL schedule must run in the same database named by its unmodified GRANT and REVOKE statements.
func TestReferenceRoleIsolation(t *testing.T) {
	t.Parallel()
	tester, spans := privateIsolationInputs(t)
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	dsn, _ := privatePostgres(t, ctx)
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
	for _, test := range []struct {
		spec, role string
		count      int
	}{
		{"truncate-conflict", "regress_truncate_conflict", 8},
		{"cluster-conflict", "regress_cluster_conflict", 2},
		{"cluster-conflict-partition", "regress_cluster_part", 4},
		{"vacuum-conflict", "regress_vacuum_conflict", 16},
		{"intra-grant-inplace-db", "regress_temp_grantee", 1},
	} {
		base := "src/test/isolation/"
		item := isolationCase{ID: test.spec, Source: spans[base+"specs/"+test.spec+".spec"],
			Expected: spans[base+"expected/"+test.spec+".out"], FreshDatabase: true}
		target := dsn
		if test.spec == "intra-grant-inplace-db" {
			if _, err := observer.Exec(ctx, "CREATE DATABASE isolation_regression TEMPLATE template0"); err != nil {
				t.Fatal(err)
			}
			// The fixture owns the whole cluster and its cleanup, including this database on failure.
			target += " dbname=isolation_regression"
			item.FreshDatabase = false
		}
		result, err := runIsolation(ctx, isolationArgs{dsn: target, cache: ".cache/upstream", tester: tester, test: item})
		if err != nil || len(result.Permutations) != test.count || result.OutputSHA256 != item.Expected.SHA256 {
			t.Fatalf("%s: %d permutations, output %s: %v", test.spec, len(result.Permutations), result.OutputSHA256, err)
		}

		var absent bool
		if err := observer.QueryRow(ctx, "SELECT NOT EXISTS (SELECT FROM pg_roles WHERE rolname=$1)", test.role).Scan(&absent); err != nil || !absent {
			t.Fatalf("%s: role remains or teardown could not be checked: %v", test.spec, err)
		}
		if !item.FreshDatabase {
			if _, err := observer.Exec(ctx, "DROP DATABASE isolation_regression"); err != nil {
				t.Fatal(err)
			}
		}
	}
}

// TestReferencePreparedTransactions checks the pinned two-phase regression across its native reconnect. A separate
// session observes the final rows, resolved DDL and absence of prepared work before running the upstream teardown.
// A two-table control distinguishes preparation, resolution and visibility to an existing snapshot.
func TestReferencePreparedTransactions(t *testing.T) {
	t.Parallel()
	const src = "src/test/regress/sql/prepared_xacts.sql"
	const out = "src/test/regress/expected/prepared_xacts.out"
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	owner := privateOwner(t, ctx)
	privateTranscript(t, ctx, owner.Config(), owner.Config().User,
		sourceSpan{src, 1, 159, "f2a5ef1b3a5f307ad75b979bdd1d0ddc7198b57580a1ef729b8987fa079ed9e4"},
		sourceSpan{out, 1, 265, "b1b0221b3a860a169a3223ff65a5dd8db853d0ae0872fde5b58e421bd76758b4"})
	var resolved bool
	if err := owner.QueryRow(ctx, `SELECT ARRAY(SELECT a FROM pxtest2 ORDER BY a) = ARRAY[1,3]
		AND ARRAY(SELECT a FROM pxtest4 ORDER BY a) = ARRAY[1,2]
		AND to_regclass('pxtest3') IS NULL AND NOT EXISTS (SELECT FROM pg_prepared_xacts)`).Scan(&resolved); err != nil || !resolved {
		t.Fatalf("unexpected committed rows, tables or outstanding prepared transactions: %t, %v", resolved, err)
	}
	privateTranscript(t, ctx, owner.Config(), owner.Config().User,
		sourceSpan{src, 160, 164, "cde74592156cbaf17ce2a84a6a748e3faf49a22e7ec2a9004ef9335bf17ec52a"},
		sourceSpan{out, 266, 270, "1e8063ee1ee4c68ef5aa85651d56cf2a7140035f78fc6f57c848c65ef0628bb3"})
	checkPreparedPair(t, ctx, owner)
}

// checkPreparedPair prepares two inserts, then has a second connection resolve them while a reader holds its snapshot.
// A late rollback reports a missing name after either resolution, but resolves a different transaction after name reuse.
func checkPreparedPair(t *testing.T, ctx context.Context, writer *pgx.Conn) {
	t.Helper()
	resolver, err := pgx.ConnectConfig(ctx, writer.Config())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		stop, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if err := resolver.Close(stop); err != nil {
			t.Error(err)
		}
	})
	if _, err := writer.Exec(ctx, "CREATE TABLE px_left(n integer PRIMARY KEY); CREATE TABLE px_right(n integer PRIMARY KEY)"); err != nil {
		t.Fatal(err)
	}
	check := func(conn *pgx.Conn, want int) {
		t.Helper()
		var left, right int
		if err := conn.QueryRow(ctx, `SELECT (SELECT count(*) FROM px_left WHERE n=1),
			(SELECT count(*) FROM px_right WHERE n=2)`).Scan(&left, &right); err != nil || left != want || right != want {
			t.Fatalf("prepared pair: counts (%d,%d), want (%d,%d): %v", left, right, want, want, err)
		}
	}
	for _, test := range []struct {
		resolve string
		want    int
	}{
		{"ROLLBACK PREPARED 'fixture_pair'", 0},
		{"COMMIT PREPARED 'fixture_pair'", 1},
	} {
		if _, err := writer.Exec(ctx, "BEGIN; INSERT INTO px_left VALUES (1); INSERT INTO px_right VALUES (2)"); err != nil {
			t.Fatal(err)
		}
		check(writer, 1)
		if _, err := writer.Exec(ctx, "PREPARE TRANSACTION 'fixture_pair'"); err != nil {
			t.Fatal(err)
		}
		if _, err := writer.Exec(ctx, "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY"); err != nil {
			t.Fatal(err)
		}
		check(writer, 0)
		check(resolver, 0)
		if _, err := resolver.Exec(ctx, test.resolve); err != nil {
			t.Fatal(test.resolve, err)
		}
		_, err := resolver.Exec(ctx, "ROLLBACK PREPARED 'fixture_pair'")
		var failure *pgconn.PgError
		if !errors.As(err, &failure) || failure.Code != "42704" {
			t.Fatalf("late rollback after %s: expected missing prepared transaction, got %v", test.resolve, err)
		}
		check(resolver, test.want)
		check(writer, 0)
		if _, err := writer.Exec(ctx, "COMMIT"); err != nil {
			t.Fatal(err)
		}
		check(writer, test.want)
	}
	if _, err := writer.Exec(ctx, "BEGIN; DELETE FROM px_left; DELETE FROM px_right"); err != nil {
		t.Fatal(err)
	}
	check(writer, 0)
	if _, err := writer.Exec(ctx, "PREPARE TRANSACTION 'fixture_pair'"); err != nil {
		t.Fatal(err)
	}
	check(resolver, 1)
	if _, err := resolver.Exec(ctx, "ROLLBACK PREPARED 'fixture_pair'"); err != nil {
		t.Fatal("rollback of reused prepared name:", err)
	}
	check(writer, 1)
	var pending bool
	if err := writer.QueryRow(ctx, "SELECT EXISTS (SELECT FROM pg_prepared_xacts WHERE gid='fixture_pair')").Scan(&pending); err != nil || pending {
		t.Fatalf("after rollback of replacement: pending=%t, err=%v", pending, err)
	}
}

// TestReferencePreparedIsolation compares the complete SSI, concurrent index build and statistics schedules
// on a private cluster. Prepared transaction names and notification SLRU counters are cluster-wide, so
// a separate database on a shared server is insufficient.
func TestReferencePreparedIsolation(t *testing.T) {
	t.Parallel()
	tester, spans := privateIsolationInputs(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	dsn, _ := privatePostgres(t, ctx)
	for _, test := range []struct {
		spec  string
		count int
	}{
		{"prepared-transactions-cic", 1},
		{"prepared-transactions", 1432},
		{"stats", 56},
	} {
		const base = "src/test/isolation/"
		item := isolationCase{ID: test.spec, Source: spans[base+"specs/"+test.spec+".spec"],
			Expected: spans[base+"expected/"+test.spec+".out"], FreshDatabase: true}
		result, err := runIsolation(ctx, isolationArgs{dsn: dsn, cache: ".cache/upstream", tester: tester, test: item})
		if err != nil || len(result.Permutations) != test.count || result.OutputSHA256 != item.Expected.SHA256 {
			t.Fatalf("%s: %d permutations, output %s: %v", test.spec, len(result.Permutations), result.OutputSHA256, err)
		}

	}
}

// TestReferenceNotifyIsolation compares all six notification schedules with the pinned transcript.
// The notification queue usage witness needs a private cluster, not just a fresh database.
func TestReferenceNotifyIsolation(t *testing.T) {
	t.Parallel()
	tester, spans := privateIsolationInputs(t)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	dsn, _ := privatePostgres(t, ctx)
	const base = "src/test/isolation/"
	item := isolationCase{ID: "async-notify", Source: spans[base+"specs/async-notify.spec"], Expected: spans[base+"expected/async-notify.out"]}
	result, err := runIsolation(ctx, isolationArgs{dsn: dsn, cache: ".cache/upstream", tester: tester, test: item})
	if err != nil || len(result.Permutations) != 6 || result.OutputSHA256 != item.Expected.SHA256 {
		t.Fatalf("%s: %d permutations, output %s: %v", item.ID, len(result.Permutations), result.OutputSHA256, err)
	}
}
