//go:build iceflow_pg_restart

package main

import (
	"slices"
	"testing"
	"time"

	"github.com/gostdlib/base/context"
	"github.com/gostdlib/base/errors"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// TestReferenceRelationControls checks that both serial controls and the repeatable-read anomaly reach the report.
func TestReferenceRelationControls(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	dsn, _ := privatePostgres(t, ctx)
	report, err := relationReference(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name          string
		h             relationHistory
		parent, child int
	}{
		{"Success: overlapping writers miss the peer write", report.Anomaly, 1, 0},
		{"Success: insert precedes delete", report.Serial, 1, 1},
		{"Success: delete precedes insert", report.Reverse, 0, 0},
	} {
		if len(test.h.Insert.Parent) != test.parent || len(test.h.Delete.Child) != test.child || len(test.h.Children) != 1 {
			t.Errorf("%s: unexpected report: %+v", test.name, test.h)
		}
	}
}

// TestReferenceSerializableRelation ends either of two racing guarded writers first, by commit or rollback.
// When both tentative writes return the same ID, committing the first makes the second commit fail with a serialization
// error. Delaying either guarded statement until after the other writer commits moves the failure to the statement.
// Before rollback the failed transaction refuses another read, while an independent reader sees only the winner.
// Rolling back the first writer instead lets the second commit under either schedule. No foreign key is declared.
// One read-only transaction retains both original relations while fresh reads, including on the losing
// connection after its failed commit, see only the winner's effects. In a fresh serializable transaction the losing
// writer's guarded statement then affects no rows: the parent is gone or the child is present.
func TestReferenceSerializableRelation(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	observer := privateOwner(t, ctx)
	if _, err := observer.Exec(ctx, "CREATE TABLE parent(id int PRIMARY KEY); CREATE TABLE child(parent_id int NOT NULL)"); err != nil {
		t.Fatal(err)
	}
	peers := [2]*pgx.Conn{privatePeer(t, ctx, observer), privatePeer(t, ctx, observer)}
	pinned := privatePeer(t, ctx, observer)
	check := func(c *pgx.Conn, parents, children []int32) {
		t.Helper()
		var p, k []int32
		err := c.QueryRow(ctx, "SELECT ARRAY(SELECT id FROM parent ORDER BY id), ARRAY(SELECT parent_id FROM child ORDER BY parent_id)").Scan(&p, &k)
		if err != nil || !slices.Equal(p, parents) || !slices.Equal(k, children) {
			t.Fatalf("parent/child rows: got (%v,%v), %v; want (%v,%v)", p, k, err, parents, children)
		}
	}
	scalar := func(c *pgx.Conn, sql string, want int) {
		t.Helper()
		var got int
		err := c.QueryRow(ctx, sql).Scan(&got)
		if err != nil || got != want {
			t.Fatalf("%s: got %d, %v; want %d", sql, got, err, want)
		}
	}
	one, empty := []int32{1}, []int32{}
	writes := [...]string{
		"INSERT INTO child SELECT id FROM parent WHERE id=1 RETURNING parent_id",
		"DELETE FROM parent WHERE id=1 AND NOT EXISTS (SELECT 1 FROM child WHERE parent_id=1) RETURNING id",
	}
	for _, test := range []struct {
		name              string
		first             int
		firstEnd          string
		parents, children []int32
		lateSecond        bool
		wantErr           bool
	}{
		{"Error: insert commits and delete aborts", 0, "COMMIT", one, one, false, true},
		{"Error: delete commits and insert aborts", 1, "COMMIT", empty, empty, false, true},
		{"Success: insert rolls back and delete commits", 0, "ROLLBACK", empty, empty, false, false},
		{"Success: delete rolls back and insert commits", 1, "ROLLBACK", one, one, false, false},
		{"Error: delete statement after insert commits", 0, "COMMIT", one, one, true, true},
		{"Success: delete statement after insert rolls back", 0, "ROLLBACK", empty, empty, true, false},
		{"Error: insert statement after delete commits", 1, "COMMIT", empty, empty, true, true},
		{"Success: insert statement after delete rolls back", 1, "ROLLBACK", one, one, true, false},
	} {
		if _, err := observer.Exec(ctx, "TRUNCATE parent,child; INSERT INTO parent VALUES (1)"); err != nil {
			t.Fatal(err)
		}
		if _, err := pinned.Exec(ctx, "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY"); err != nil {
			t.Fatal(err)
		}
		check(pinned, one, empty)
		for _, c := range peers {
			if _, err := c.Exec(ctx, "BEGIN ISOLATION LEVEL SERIALIZABLE"); err != nil {
				t.Fatal(err)
			}
			scalar(c, "SELECT id FROM parent WHERE id=1", 1)
		}
		scalar(peers[1], "SELECT count(*) FROM child WHERE parent_id=1", 0)
		for i, c := range peers {
			if !test.lateSecond || i == test.first {
				scalar(c, writes[i], 1)
			}
		}
		check(observer, one, empty)
		tag, err := peers[test.first].Exec(ctx, test.firstEnd)
		if err != nil || tag.String() != test.firstEnd {
			t.Fatalf("%s: first %s: %s, %v", test.name, test.firstEnd, tag, err)
		}
		if test.firstEnd == "COMMIT" {
			check(observer, test.parents, test.children)
		} else {
			check(observer, one, empty)
		}
		check(pinned, one, empty)
		loser := test.first
		second := peers[1-test.first]
		end := "COMMIT"
		if test.lateSecond {
			stmt := writes[1-test.first]
			if test.wantErr {
				var id int
				err := second.QueryRow(ctx, stmt).Scan(&id)
				var failure *pgconn.PgError
				if !errors.As(err, &failure) || failure.Code != "40001" {
					t.Fatalf("%s: expected serialization failure at guarded statement, got %v", test.name, err)
				}
				if _, err := second.Exec(ctx, "SELECT 1"); !errors.As(err, &failure) || failure.Code != "25P02" {
					t.Fatalf("%s: expected failed transaction to refuse a read before rollback, got %v", test.name, err)
				}
				check(observer, test.parents, test.children)
				end = "ROLLBACK"
			} else {
				scalar(second, stmt, 1)
			}
		}
		tag, err = second.Exec(ctx, end)
		if test.wantErr {
			loser = 1 - test.first
		}
		if test.wantErr && !test.lateSecond {
			var failure *pgconn.PgError
			if !errors.As(err, &failure) || failure.Code != "40001" {
				t.Fatalf("%s: expected serialization failure at second commit, got %v", test.name, err)
			}
		} else if err != nil || tag.String() != end {
			t.Fatalf("%s: second %s: %s, %v", test.name, end, tag, err)
		}
		check(peers[loser], test.parents, test.children)
		check(observer, test.parents, test.children)
		check(pinned, one, empty)
		if _, err := pinned.Exec(ctx, "COMMIT"); err != nil {
			t.Fatal(err)
		}
		check(pinned, test.parents, test.children)
		if _, err := peers[loser].Exec(ctx, "BEGIN ISOLATION LEVEL SERIALIZABLE"); err != nil {
			t.Fatal(err)
		}
		tag, err = peers[loser].Exec(ctx, writes[loser])
		if err != nil || tag.RowsAffected() != 0 {
			t.Fatalf("%s: fresh guarded write: %s, %v", test.name, tag, err)
		}
		if tag, err := peers[loser].Exec(ctx, "COMMIT"); err != nil || tag.String() != "COMMIT" {
			t.Fatalf("%s: fresh commit: %s, %v", test.name, tag, err)
		}
		check(observer, test.parents, test.children)
	}
}
