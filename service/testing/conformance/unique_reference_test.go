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

// TestReferenceUniqueConflict checks the original nullable-key upsert and NULLS NOT DISTINCT transcripts.
// Supplemental upserts target an existing row twice or revisit a row inserted by the same statement.
// An independent connection checks after each cardinality violation that no preceding insert or update survived.
// For a repeated existing key, a filtered first conflict permits the second update, but filtering the second
// conflict does not undo the cardinality violation after an actual first update.
func TestReferenceUniqueConflict(t *testing.T) {
	t.Parallel()
	const src = "src/test/regress/sql/constraints.sql"
	const out = "src/test/regress/expected/constraints.out"
	const drop = "968f936731d88e692097ea2ec361893fcc2be53f6c5705c9f620355647865691"
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	owner := privateOwner(t, ctx)
	writer, err := pgx.ConnectConfig(ctx, owner.Config())
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		stop, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if err := writer.Close(stop); err != nil {
			t.Error(err)
		}
	}()
	tests := []struct {
		name               string
		source, transcript sourceSpan
		teardown, echoed   int
		keys               []*int32
		values             []string
		conflictKey        *int32
		original           string
	}{
		{"Success: cardinality failure leaves both existing keys unchanged",
			sourceSpan{src, 304, 319, "4667bbf6d5dfdff8040fe4c65ad547440b0b4950307010fc1668f35674951adf"},
			sourceSpan{out, 441, 468, "e11836cc6ee78498aeaf320c4dd936d38d23cdedeb659d3193343272d75851c1"},
			321, 469, []*int32{new(int32(1)), new(int32(2)), new(int32(4)), new(int32(5)), new(int32(6)), nil, nil},
			[]string{"one", "two", "four", "five-upsert-update", "six-upsert-insert", "seven", "six"}, new(int32(1)), "one"},
		{"Success: duplicate NULL refusal and DO NOTHING retain just the first NULL",
			sourceSpan{src, 323, 334, "059e5314a0606f86b9e5d4e407c09387fe9a5659ad6ecf2e942ce92fb6c4e583"},
			sourceSpan{out, 470, 492, "c1b302ad522a43a9113d692aab72b016855010fe1bea4797e666caed311386e0"},
			336, 493, []*int32{new(int32(1)), new(int32(2)), new(int32(4)), new(int32(5)), nil},
			[]string{"one", "two", "four", "one", "six"}, nil, "six"},
	}
	for _, test := range tests {
		privateTranscript(t, ctx, owner.Config(), owner.Config().User, test.source, test.transcript)
		for _, step := range []struct {
			name            string
			first, repeated *int32
		}{
			{"insert before repeated update", new(int32(100)), test.conflictKey},
			{"update before repeated insert", test.conflictKey, new(int32(100))},
		} {
			_, err := writer.Exec(ctx, `INSERT INTO unique_tbl(i,t) VALUES ($1,'changed'),($2,'first'),($2,'second')
				ON CONFLICT (i) DO UPDATE SET t=excluded.t`, step.first, step.repeated)
			var failure *pgconn.PgError
			if !errors.As(err, &failure) || failure.Code != "21000" {
				t.Fatalf("%s, %s: expected cardinality violation during upsert, got %v", test.name, step.name, err)
			}
			var same bool
			err = owner.QueryRow(ctx, `SELECT array_agg(i ORDER BY i,t COLLATE "C") IS NOT DISTINCT FROM $1::integer[]
				AND array_agg(t ORDER BY i,t COLLATE "C") IS NOT DISTINCT FROM $2::text[] FROM unique_tbl`,
				test.keys, test.values).Scan(&same)
			if err != nil || !same {
				t.Fatalf("%s, %s: committed rows differ: %v", test.name, step.name, err)
			}
		}
		const filtered = `INSERT INTO unique_tbl(i,t) VALUES ($1,$2),($1,$3)
			ON CONFLICT (i) DO UPDATE SET t=excluded.t WHERE excluded.t='apply' RETURNING i,t`
		var failure *pgconn.PgError
		if _, err := writer.Exec(ctx, filtered, test.conflictKey, "apply", "skip"); !errors.As(err, &failure) || failure.Code != "21000" {
			t.Fatalf("%s: filtering the second conflict after updating the row: %v", test.name, err)
		}
		var value string
		const readKey = `SELECT t FROM unique_tbl WHERE i IS NOT DISTINCT FROM $1::integer`
		if err := owner.QueryRow(ctx, readKey, test.conflictKey).Scan(&value); err != nil || value != test.original {
			t.Fatalf("%s: failed filtered upsert left value %q: %v", test.name, value, err)
		}
		var once bool
		if err := writer.QueryRow(ctx, `WITH changed AS (`+filtered+`)
			SELECT count(*)=1 AND bool_and(i IS NOT DISTINCT FROM $1 AND t='apply') FROM changed`,
			test.conflictKey, "skip", "apply").Scan(&once); err != nil || !once {
			t.Fatalf("%s: filtering the first conflict did not return exactly one updated row: %v", test.name, err)
		}
		if err := owner.QueryRow(ctx, readKey, test.conflictKey).Scan(&value); err != nil || value != "apply" {
			t.Fatalf("%s: filtered upsert committed value %q: %v", test.name, value, err)
		}
		privateTranscript(t, ctx, owner.Config(), owner.Config().User,
			sourceSpan{src, test.teardown, test.teardown, drop}, sourceSpan{out, test.echoed, test.echoed, drop})
		var gone bool
		if err := owner.QueryRow(ctx, "SELECT to_regclass('public.unique_tbl') IS NULL").Scan(&gone); err != nil || !gone {
			t.Fatalf("%s: teardown did not remove the table: %v", test.name, err)
		}
	}

}

// TestReferencePartitionedUnique checks immediate and deferred partition-local uniqueness against the pinned transcript.
// Releasing a savepoint leaves its deferred duplicate visible only to the writer until commit fails, undoing
// even the key inserted before the savepoint. Other transactions check restoration of both rows and constraint timing
// when rolling back to a savepoint established in deferred mode. Moving a duplicate to an occupied key shifts the
// violation to the destination leaf; undoing the move restores the source violation. A separate connection sees
// only the original rows until a move to a free key commits.
func TestReferencePartitionedUnique(t *testing.T) {
	t.Parallel()
	const src = "src/test/regress/sql/constraints.sql"
	const out = "src/test/regress/expected/constraints.out"
	const drop = "a437398be44542872caa9b29948a7897e9841504e35795e5f7a1fed8a4276b0b"
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	owner := privateOwner(t, ctx)
	privateTranscript(t, ctx, owner.Config(), owner.Config().User,
		sourceSpan{src, 431, 444, "5702bdd1ff812870854920d9ed1c51ef6ff0a28aa05171eba317dd73c1b87b3a"},
		sourceSpan{out, 601, 625, "95985caca8074e8afa7a88df3e0471f261e15c8385ba47f58b763d152db1ab06"})
	writer, err := pgx.ConnectConfig(ctx, owner.Config())
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		stop, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if err := writer.Close(stop); err != nil {
			t.Error(err)
		}
	}()
	tx, err := writer.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `SET CONSTRAINTS parted_uniq_tbl_i_key DEFERRED;
		INSERT INTO parted_uniq_tbl VALUES (2); SAVEPOINT duplicate_batch`); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO parted_uniq_tbl VALUES (1), (21), (21)`); err != nil {
		t.Fatalf("deferred insert failed before commit: %v", err)
	}
	if _, err := tx.Exec(ctx, `RELEASE SAVEPOINT duplicate_batch`); err != nil {
		t.Fatalf("savepoint release validated the deferred duplicate: %v", err)
	}
	var provisional bool
	if err := tx.QueryRow(ctx, `SELECT ARRAY(SELECT i FROM parted_uniq_tbl ORDER BY i) = ARRAY[1,2,21,21]`).Scan(&provisional); err != nil || !provisional {
		t.Fatalf("writer lost provisional keys after savepoint release: %t, %v", provisional, err)
	}
	var rows int64
	if err := owner.QueryRow(ctx, `SELECT count(*) FROM parted_uniq_tbl`).Scan(&rows); err != nil || rows != 0 {
		t.Fatalf("savepoint release exposed provisional keys: rows=%d err=%v", rows, err)
	}
	var failure *pgconn.PgError
	if err := tx.Commit(ctx); !errors.As(err, &failure) || failure.Code != "23505" || failure.ConstraintName != "parted_uniq_tbl_2_i_key" {
		t.Fatalf("expected second partition's unique violation at commit: %v", err)
	}
	if err := owner.QueryRow(ctx, `SELECT count(*) FROM parted_uniq_tbl`).Scan(&rows); err != nil || rows != 0 {
		t.Fatalf("expected both failed transactions to leave both partitions empty: rows=%d err=%v", rows, err)
	}
	tx, err = writer.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `SET CONSTRAINTS parted_uniq_tbl_i_key DEFERRED;
		INSERT INTO parted_uniq_tbl VALUES (1), (21);
		SAVEPOINT clean;
		INSERT INTO parted_uniq_tbl VALUES (21)`); err != nil {
		t.Fatalf("duplicate was not deferred: %v", err)
	}
	if _, err := tx.Exec(ctx, `SET CONSTRAINTS parted_uniq_tbl_i_key IMMEDIATE`); !errors.As(err, &failure) ||
		failure.Code != "23505" || failure.ConstraintName != "parted_uniq_tbl_2_i_key" {
		t.Fatalf("expected retroactive validation to reject the second partition's duplicate: %v", err)
	}
	if _, err := tx.Exec(ctx, `ROLLBACK TO SAVEPOINT clean; SET CONSTRAINTS parted_uniq_tbl_i_key IMMEDIATE`); err != nil {
		t.Fatalf("valid pre-savepoint keys failed revalidation: %v", err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO parted_uniq_tbl VALUES (21)`); !errors.As(err, &failure) ||
		failure.Code != "23505" || failure.ConstraintName != "parted_uniq_tbl_2_i_key" {
		t.Fatalf("expected the duplicate to fail at INSERT in immediate mode: %v", err)
	}
	if _, err := tx.Exec(ctx, `ROLLBACK TO SAVEPOINT clean`); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO parted_uniq_tbl VALUES (21)`); err != nil {
		t.Fatalf("the same insert failed after savepoint rollback should have restored deferred mode: %v", err)
	}
	if _, err := tx.Exec(ctx, `ROLLBACK TO SAVEPOINT clean`); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	var repaired bool
	if err := owner.QueryRow(ctx, `SELECT ARRAY(SELECT i FROM parted_uniq_tbl ORDER BY i) = ARRAY[1,21]`).Scan(&repaired); err != nil || !repaired {
		t.Fatalf("savepoint recovery failed to commit exactly the two original keys: %t, %v", repaired, err)
	}
	tx, err = writer.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `SET CONSTRAINTS parted_uniq_tbl_i_key DEFERRED`); err != nil {
		t.Fatal(err)
	}
	var inserted string
	if err := tx.QueryRow(ctx, `INSERT INTO parted_uniq_tbl VALUES (21) RETURNING ctid::text`).Scan(&inserted); err != nil {
		t.Fatal("inserting deferred duplicate:", err)
	}
	const leaves = `SELECT ARRAY(SELECT i FROM parted_uniq_tbl_1 ORDER BY i) = $1::integer[]
		AND ARRAY(SELECT i FROM parted_uniq_tbl_2 ORDER BY i) = $2::integer[]`
	checkLeaves := func(first, second []int32) {
		t.Helper()
		var same bool
		if err := owner.QueryRow(ctx, leaves, first, second).Scan(&same); err != nil || !same {
			t.Fatalf("expected committed leaf keys %v and %v: %v", first, second, err)
		}
	}
	checkLeaves([]int32{1}, []int32{21})
	// A ctid is local to one leaf. The source key restricts the update to the second leaf.
	move := func(key int32) {
		t.Helper()
		var destination string
		if err := tx.QueryRow(ctx, `UPDATE parted_uniq_tbl SET i=$2 WHERE i=21 AND ctid=$1::text::tid
			RETURNING tableoid::regclass::text`, inserted, key).Scan(&destination); err != nil || destination != "parted_uniq_tbl_1" {
			t.Fatalf("moving the duplicate to key %d returned destination %q: %v", key, destination, err)
		}
	}
	if _, err := tx.Exec(ctx, `SAVEPOINT before_move`); err != nil {
		t.Fatal(err)
	}
	move(1)
	for _, constraint := range []string{"parted_uniq_tbl_1_i_key", "parted_uniq_tbl_2_i_key"} {
		_, err := tx.Exec(ctx, `SET CONSTRAINTS parted_uniq_tbl_i_key IMMEDIATE`)
		if !errors.As(err, &failure) || failure.Code != "23505" || failure.ConstraintName != constraint {
			t.Fatalf("expected retroactive violation on %s: %v", constraint, err)
		}
		checkLeaves([]int32{1}, []int32{21})
		if _, err := tx.Exec(ctx, `ROLLBACK TO SAVEPOINT before_move`); err != nil {
			t.Fatal(err)
		}
	}
	move(2)
	if _, err := tx.Exec(ctx, `SET CONSTRAINTS parted_uniq_tbl_i_key IMMEDIATE`); err != nil {
		t.Fatal("repaired duplicate failed retroactive validation:", err)
	}
	checkLeaves([]int32{1}, []int32{21})
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	checkLeaves([]int32{1, 2}, []int32{21})
	privateTranscript(t, ctx, owner.Config(), owner.Config().User, sourceSpan{src, 445, 445, drop}, sourceSpan{out, 626, 626, drop})
}
