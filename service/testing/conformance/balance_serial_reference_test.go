//go:build iceflow_pg_restart

package main

import (
	"testing"
	"time"

	"github.com/gostdlib/base/context"
	"github.com/gostdlib/base/errors"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// TestReferenceBalanceControls checks both collected histories and refuses altered timing even with the same verdict.
func TestReferenceBalanceControls(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	dsn, _ := privatePostgres(t, ctx)
	report, err := balanceReference(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		h     balanceHistory
		early bool
	}{{report.Anomaly, true}, {report.Serial, false}} {
		h := test.h
		if err := checkBalanceControl(h, test.early); err != nil {
			t.Fatal("collected control refused", err)
		}
		h.Reader.Invoke, h.Second.Return = h.Second.Return, h.Reader.Invoke
		err := checkBalanceHistory(h)
		if test.early && !errors.Is(err, errBalanceOrder) || !test.early && err != nil {
			t.Fatalf("altered control must retain its generic verdict, early=%t: %v", test.early, err)
		}
		if checkBalanceControl(h, test.early) == nil {
			t.Fatalf("accepted the wrong reader schedule, early=%t", test.early)
		}
	}
}

// TestReferenceSerializableBalances varies when the read-only transaction begins and first reads.
// An early BEGIN alone must not produce the snapshot or serialization failure of an early committed read.
// Rolling back a reader that saw the intermediate balances lets the second writer finish only if the reader rolls
// back before the conflicting UPDATE; ending that same reader after the refusal does not recover the writer.
// A marker written by the second writer before the conflict must commit with X or disappear on rollback.
// After a serialization failure, an explicit fresh transaction on that connection must see committed Y and may reuse
// the rolled-back marker key. A peer must see neither the new debit nor the marker until that transaction commits.
// Separate one-row relations keep unrelated balances from sharing a PostgreSQL predicate lock on the same relation.
func TestReferenceSerializableBalances(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	first := privateOwner(t, ctx)
	second, reader := privatePeer(t, ctx, first), privatePeer(t, ctx, first)
	exec := func(c *pgx.Conn, sql, want string) {
		t.Helper()
		tag, err := c.Exec(ctx, sql)
		if err != nil || tag.String() != want {
			t.Fatalf("%s: got %s, %v; want %s", sql, tag, err, want)
		}
	}
	check := func(c *pgx.Conn, x, y int) {
		t.Helper()
		var gotX, gotY int
		err := c.QueryRow(ctx, "SELECT x.n,y.n FROM x CROSS JOIN y").Scan(&gotX, &gotY)
		if err != nil || gotX != x || gotY != y {
			t.Fatalf("got balances (%d,%d), %v; want (%d,%d)", gotX, gotY, err, x, y)
		}
	}
	checkMarker := func(c *pgx.Conn, want int) {
		t.Helper()
		var got int
		err := c.QueryRow(ctx, "SELECT count(*) FROM marker").Scan(&got)
		if err != nil || got != want {
			t.Fatalf("marker count: got %d, %v; want %d", got, err, want)
		}
	}
	exec(first, "CREATE TABLE x(n int NOT NULL); CREATE TABLE y(n int NOT NULL); CREATE TABLE marker(n int PRIMARY KEY)", "CREATE TABLE")
	tests := []struct {
		name           string
		beginEarly     bool
		earlyEnd       string
		endAfterUpdate bool
		wantErr        bool
	}{
		{"Error: early reader commits before second writer changes X", true, "COMMIT", false, true},
		{"Success: early reader rolls back before second writer changes X", true, "ROLLBACK", false, false},
		{"Error: early reader rolls back after second writer attempts to change X", true, "ROLLBACK", true, true},
		{"Success: late reader sees both writers", false, "", false, false},
		{"Success: reader begins early but first reads after both writers commit", true, "", false, false},
	}
	const begin = "BEGIN ISOLATION LEVEL SERIALIZABLE"
	for _, test := range tests {
		exec(first, "TRUNCATE x,y,marker; INSERT INTO x VALUES (0); INSERT INTO y VALUES (0)", "INSERT 0 1")
		exec(second, begin, "BEGIN")
		check(second, 0, 0)
		exec(second, "INSERT INTO marker VALUES (1)", "INSERT 0 1")
		checkMarker(second, 1)
		checkMarker(first, 0)
		exec(first, begin, "BEGIN")
		exec(first, "UPDATE y SET n=n+20 WHERE n=0", "UPDATE 1")
		exec(first, "COMMIT", "COMMIT")
		if test.beginEarly {
			exec(reader, begin+" READ ONLY", "BEGIN")
		}
		if test.earlyEnd != "" {
			check(reader, 0, 20)
			if !test.endAfterUpdate {
				exec(reader, test.earlyEnd, test.earlyEnd)
			}
		}
		tag, err := second.Exec(ctx, "UPDATE x SET n=n-11 WHERE n=0")
		if test.endAfterUpdate {
			exec(reader, test.earlyEnd, test.earlyEnd)
		}
		if test.wantErr {
			var failure *pgconn.PgError
			if !errors.As(err, &failure) || failure.Code != "40001" {
				t.Fatalf("%s: expected serialization failure at UPDATE, got %s, %v", test.name, tag, err)
			}
			if test.endAfterUpdate {
				_, err := second.Exec(ctx, "SELECT 1")
				if !errors.As(err, &failure) || failure.Code != "25P02" {
					t.Fatalf("%s: expected writer to remain aborted after reader rollback, got %v", test.name, err)
				}
			}
			exec(second, "ROLLBACK", "ROLLBACK")
			checkMarker(second, 0)
			checkMarker(first, 0)
			check(first, 0, 20)
			exec(second, begin, "BEGIN")
			check(second, 0, 20)
			exec(second, "INSERT INTO marker VALUES (1)", "INSERT 0 1")
			exec(second, "UPDATE x SET n=n-11 WHERE n=0", "UPDATE 1")
			check(first, 0, 20)
			checkMarker(first, 0)
			exec(second, "COMMIT", "COMMIT")
			check(first, -11, 20)
			checkMarker(first, 1)
			continue
		}
		if err != nil || tag.String() != "UPDATE 1" {
			t.Fatalf("%s: update: %s, %v", test.name, tag, err)
		}
		exec(second, "COMMIT", "COMMIT")
		checkMarker(first, 1)
		if !test.beginEarly || test.earlyEnd != "" {
			exec(reader, begin+" READ ONLY", "BEGIN")
		}
		check(reader, -11, 20)
		exec(reader, "COMMIT", "COMMIT")
		check(first, -11, 20)
	}
}
