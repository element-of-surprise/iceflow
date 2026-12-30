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

// privatePeer opens another session on the owner's private database and closes it before the owner's cleanup.
func privatePeer(t *testing.T, ctx context.Context, owner *pgx.Conn) *pgx.Conn {
	t.Helper()
	c, err := pgx.ConnectConfig(ctx, owner.Config())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		stop, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if err := c.Close(stop); err != nil {
			t.Error(err)
		}
	})
	return c
}

// TestReferenceSkewControls checks named schedules against collected repeatable-read histories. Changing report order
// preserves the evidence; changing writer labels or moving an invocation across a commit does not.
func TestReferenceSkewControls(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	dsn, _ := privatePostgres(t, ctx)
	report, err := skewReference(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		h       skewHistory
		overlap bool
	}{{report.Serial, false}, {report.Anomaly, true}} {
		h := test.h
		first, second := h.Commits[0], h.Commits[1]
		h.Commits = []skewAttempt{second, first}
		if err := checkSkewControl(h, test.overlap); err != nil {
			t.Fatalf("reordered control, overlap=%t: %v", test.overlap, err)
		}
		if test.overlap {
			h.Commits[0], h.Commits[1] = first, second
			h.Commits[0].Session, h.Commits[1].Session = "s2", "s1"
		} else {
			h.Commits[0].Invoke, h.Commits[1].Return = first.Return, second.Invoke
		}
		err := checkSkewHistory(h)
		if test.overlap && !errors.Is(err, errSkewOrder) || !test.overlap && err != nil {
			t.Fatalf("altered control must retain its generic verdict, overlap=%t: %v", test.overlap, err)
		}
		if checkSkewControl(h, test.overlap) == nil {
			t.Fatalf("accepted altered control, overlap=%t", test.overlap)
		}
	}
}

// TestReferenceSerializableSkew checks each writer's private row set after both provisional updates but before commit.
// In each commit order the losing session's next read sees the winner, while a repeatable-read observer retains the
// original rows across both commit attempts and sees the winner only after ending its snapshot. A fresh transaction
// on the losing connection re-evaluates the same predicate against both matching rows, not just its prior write set.
// A second observer begins at the same isolation level but first reads after the winner commits; it retains the
// winner's rows across the retry commit, then sees the retry's rows after ending its own snapshot.
func TestReferenceSerializableSkew(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	observer := privateOwner(t, ctx)
	if _, err := observer.Exec(ctx, "CREATE TABLE fruit(id integer PRIMARY KEY, value text NOT NULL)"); err != nil {
		t.Fatal(err)
	}
	writers := [2]*pgx.Conn{privatePeer(t, ctx, observer), privatePeer(t, ctx, observer)}
	pinned := privatePeer(t, ctx, observer)
	late := privatePeer(t, ctx, observer)
	check := func(c *pgx.Conn, want map[int]string) {
		t.Helper()
		rows, err := c.Query(ctx, "SELECT id,value FROM fruit")
		if err != nil {
			t.Fatal(err)
		}
		got, err := pgx.CollectRows(rows, pgx.RowToStructByPos[skewRow])
		if err != nil || !skewRowsEqual(got, want) {
			t.Fatalf("committed rows: got %v, want %v: %v", got, want, err)
		}
	}
	tests := []struct {
		name   string
		winner int
	}{
		{"Success: pear writer commits first", 0},
		{"Success: apple writer commits first", 1},
	}
	byWriter := [2]map[int]string{{5: "apple", 7: "apple", 11: "banana"}, {5: "pear", 7: "pear", 11: "banana"}}
	ops := [...]struct {
		id          int
		before, new string
	}{{7, "pear", "apple"}, {5, "apple", "pear"}}
	const update = "UPDATE fruit SET value=$1 WHERE value=$2 RETURNING OLD.id,OLD.value,NEW.value"
	type change struct {
		ID          int
		Before, New string
	}
	for _, test := range tests {
		final := byWriter[test.winner]
		if _, err := observer.Exec(ctx, "TRUNCATE fruit; INSERT INTO fruit VALUES (5,'apple'),(7,'pear'),(11,'banana')"); err != nil {
			t.Fatal(err)
		}
		original := map[int]string{5: "apple", 7: "pear", 11: "banana"}
		if _, err := pinned.Exec(ctx, "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY"); err != nil {
			t.Fatal(err)
		}
		check(pinned, original)
		if _, err := late.Exec(ctx, "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY"); err != nil {
			t.Fatal(err)
		}
		for i, op := range ops {
			if _, err := writers[i].Exec(ctx, "BEGIN ISOLATION LEVEL SERIALIZABLE"); err != nil {
				t.Fatal(err)
			}
			rows, err := writers[i].Query(ctx, update, op.new, op.before)
			if err != nil {
				t.Fatal(err)
			}
			got, err := pgx.CollectExactlyOneRow(rows, pgx.RowToStructByPos[change])
			if err != nil || got.ID != op.id || got.Before != op.before || got.New != op.new {
				t.Fatalf("%s: writer %d provisional update: %v, %v", test.name, i, got, err)
			}
		}
		for i, writer := range writers {
			check(writer, byWriter[i])
		}
		check(observer, original)
		tag, err := writers[test.winner].Exec(ctx, "COMMIT")
		if err != nil || tag.String() != "COMMIT" {
			t.Fatalf("%s: winner: %s, %v", test.name, tag, err)
		}
		check(observer, final)
		check(pinned, original)
		check(late, final)
		_, err = writers[1-test.winner].Exec(ctx, "COMMIT")
		var failure *pgconn.PgError
		if !errors.As(err, &failure) || failure.Code != "40001" {
			t.Fatalf("%s: expected serialization failure at commit, got %v", test.name, err)
		}
		check(writers[1-test.winner], final)
		check(observer, final)
		check(pinned, original)
		if _, err := pinned.Exec(ctx, "COMMIT"); err != nil {
			t.Fatal(err)
		}
		check(pinned, final)
		loser := 1 - test.winner
		retry, op := writers[loser], ops[loser]
		if _, err := retry.Exec(ctx, "BEGIN ISOLATION LEVEL SERIALIZABLE"); err != nil {
			t.Fatal(err)
		}
		rows, err := retry.Query(ctx, update, op.new, op.before)
		if err != nil {
			t.Fatal(test.name, err)
		}
		changed, err := pgx.CollectRows(rows, pgx.RowToStructByPos[change])
		if err != nil || len(changed) != 2 {
			t.Fatalf("%s: fresh transaction returned %v, %v", test.name, changed, err)
		}
		seen := map[int]bool{}
		for _, row := range changed {
			if (row.ID != 5 && row.ID != 7) || seen[row.ID] || row.Before != op.before || row.New != op.new {
				t.Fatalf("%s: unexpected retry transitions: %v", test.name, changed)
			}
			seen[row.ID] = true
		}
		check(observer, final)
		if tag, err := retry.Exec(ctx, "COMMIT"); err != nil || tag.String() != "COMMIT" {
			t.Fatalf("%s: fresh transaction commit: %s, %v", test.name, tag, err)
		}
		check(observer, byWriter[loser])
		check(late, final)
		if _, err := late.Exec(ctx, "COMMIT"); err != nil {
			t.Fatal(err)
		}
		check(late, byWriter[loser])
	}
}
