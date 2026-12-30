//go:build iceflow_pg_restart

package main

import (
	"slices"
	"testing"
	"time"

	"github.com/gostdlib/base/context"
	"github.com/gostdlib/base/errors"
	"github.com/jackc/pgx/v5/pgconn"
)

// TestReferenceCheckEnforcement compares the two upstream CHECK schedules with their native transcript.
// A separate connection observes both committed row multisets and enforcement flags. Supplemental multirow inserts
// distinguish a CHECK yielding UNKNOWN from FALSE and verify that a rejected statement leaves no partial rows.
func TestReferenceCheckEnforcement(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	owner := privateOwner(t, ctx)
	privateTranscript(t, ctx, owner.Config(), owner.Config().User,
		sourceSpan{"src/test/regress/sql/constraints.sql", 58, 80, "741e981b4b4665c90158bc3335d45b50b6e7e1630e7eec9532ac74e742ca206c"},
		sourceSpan{"src/test/regress/expected/constraints.out", 68, 108, "809d1dcae7e00d777d421bbbe320696b512cee9d3488aa8e6054012d1ecc1b3d"})
	var enforced, declared []int32
	var checkFlag, neFlag bool
	err := owner.QueryRow(ctx, `SELECT ARRAY(SELECT x FROM public.check_tbl ORDER BY x),
		ARRAY(SELECT x FROM public.ne_check_tbl ORDER BY x),
		(SELECT conenforced FROM pg_constraint WHERE conrelid='public.check_tbl'::regclass AND contype='c' AND conname='check_con'),
		(SELECT conenforced FROM pg_constraint WHERE conrelid='public.ne_check_tbl'::regclass AND contype='c' AND conname='check_con')
	`).Scan(&enforced, &declared, &checkFlag, &neFlag)
	if err != nil || !checkFlag || neFlag || !slices.Equal(enforced, []int32{4, 5, 6}) ||
		!slices.Equal(declared, []int32{1, 2, 3, 4, 5, 6}) {
		t.Fatalf("committed CHECK rows %v / %v, enforcement flags %t / %t: %v", enforced, declared, checkFlag, neFlag, err)
	}
	writer := privatePeer(t, ctx, owner)
	for _, test := range []struct {
		name, insert string
		wantErr      bool
	}{
		{"Success: UNKNOWN and TRUE both pass CHECK", `INSERT INTO check_tbl VALUES (NULL), (7)`, false},
		{"Error: FALSE rejects the whole statement", `INSERT INTO check_tbl VALUES (NULL), (8), (3)`, true},
	} {
		_, err := writer.Exec(ctx, test.insert)
		var failure *pgconn.PgError
		if test.wantErr {
			if !errors.As(err, &failure) || failure.Code != "23514" || failure.ConstraintName != "check_con" || failure.TableName != "check_tbl" {
				t.Fatalf("%s: expected the enforced table's named CHECK violation, got %v", test.name, err)
			}
		} else if err != nil {
			t.Fatal(test.name, err)
		}
		var same bool
		if err := owner.QueryRow(ctx, `SELECT ARRAY(SELECT x FROM check_tbl ORDER BY x NULLS LAST)
			IS NOT DISTINCT FROM ARRAY[4,5,6,7,NULL]::integer[]`).Scan(&same); err != nil || !same {
			t.Fatalf("%s: expected just 4, 5, 6, 7 and one NULL after the statement: %v", test.name, err)
		}
	}
}

// TestReferenceNotNullValidation checks new-row enforcement, repair, validation and primary-key promotion on
// the parent alone. A separate connection observes committed rows and constraints before and after the repair.
func TestReferenceNotNullValidation(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	owner := privateOwner(t, ctx)
	const src = "src/test/regress/sql/constraints.sql"
	const out = "src/test/regress/expected/constraints.out"
	privateTranscript(t, ctx, owner.Config(), owner.Config().User,
		sourceSpan{src, 820, 838, "714ff6d8429ca522c45566f9ec3504a85097a71aa826176c7c2b836867e6674b"},
		sourceSpan{out, 1377, 1419, "c955ef7a4e81c160b7584d83901e07733c867d53726677d80614fbed33756e84"})
	var rows, constraint bool
	err := owner.QueryRow(ctx, `SELECT
			(SELECT count(*) = 2 AND count(*) FILTER (WHERE a IS NULL AND b = 1) = 1
				AND count(*) FILTER (WHERE a = 300 AND b = 3) = 1 FROM public.notnull_tbl1),
			(SELECT count(*) = 1 AND count(*) FILTER (WHERE conname = 'nn' AND contype = 'n'
				AND conenforced AND NOT convalidated AND NOT connoinherit AND conkey = ARRAY[1]::smallint[]) = 1
				FROM pg_catalog.pg_constraint WHERE conrelid = 'public.notnull_tbl1'::regclass)`).Scan(&rows, &constraint)
	if err != nil || !rows || !constraint {
		t.Fatalf("committed rows match=%t, constraint matches=%t: %v", rows, constraint, err)
	}
	privateTranscript(t, ctx, owner.Config(), owner.Config().User,
		sourceSpan{src, 858, 861, "f8fa83c1d0560021a17dd7346efcac4522d9ed0236482c7e8e3db198f451738f"},
		sourceSpan{out, 1453, 1457, "b12e731a756da733c44935bd8495a463e9439c2ad811110e25caf4d428e30cf3"})
	const addPK = "1c68e905a3166d30b92bdd2f484d8169a2fe3e83c56abffb77cabee368e345c3"
	privateTranscript(t, ctx, owner.Config(), owner.Config().User, sourceSpan{src, 864, 865, addPK}, sourceSpan{out, 1464, 1465, addPK})
	err = owner.QueryRow(ctx, `SELECT
		(SELECT count(*) = 2 AND count(*) FILTER (WHERE a = 100 AND b = 1) = 1
			AND count(*) FILTER (WHERE a = 300 AND b = 3) = 1 FROM public.notnull_tbl1),
		(SELECT count(*) = 2 AND count(*) FILTER (WHERE contype = 'n' AND conname = 'nn') = 1
			AND count(*) FILTER (WHERE contype = 'p') = 1 AND bool_and(convalidated AND conenforced
			AND conkey = ARRAY[1]::smallint[]) FROM pg_catalog.pg_constraint
			WHERE conrelid = 'public.notnull_tbl1'::regclass)`).Scan(&rows, &constraint)
	if err != nil || !rows || !constraint {
		t.Fatalf("repaired rows match=%t, validated constraints match=%t: %v", rows, constraint, err)
	}
}

// TestReferenceNotNullAttachment observes the child's validation and attachment on an independent connection
// after each upstream ATTACH. Dropping the parent must then remove the attached child as well.
func TestReferenceNotNullAttachment(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	owner := privateOwner(t, ctx)
	const src = "src/test/regress/sql/constraints.sql"
	const out = "src/test/regress/expected/constraints.out"
	const attach = "751a1f74d8f1e95a846597f2baa4fc6e5bdd2e4aad9493d43d84c7b481fa9e3e"
	tests := []struct {
		name        string
		sql, result sourceSpan
		attached    bool
	}{
		{"Error: unvalidated child remains independent",
			sourceSpan{src, 937, 941, "dfc38e35a15cb6094314ca9ceb79bf60c9c0e0b264873ea541ec4ff954500f52"},
			sourceSpan{out, 1568, 1573, "22897f07b71f7b18eb7d0735a293ac070d8495bb54c0a337868f3a71b5919541"}, false},
		{"Success: validated child joins the parent", sourceSpan{src, 942, 943, attach}, sourceSpan{out, 1574, 1575, attach}, true},
	}
	for _, test := range tests {
		privateTranscript(t, ctx, owner.Config(), owner.Config().User, test.sql, test.result)
		var attached, validated bool
		err := owner.QueryRow(ctx, `SELECT EXISTS (SELECT FROM pg_catalog.pg_inherits
				WHERE inhparent='public.pp_nn'::regclass AND inhrelid='public.pp_nn_1'::regclass),
				(SELECT convalidated FROM pg_catalog.pg_constraint WHERE conrelid='public.pp_nn_1'::regclass
					AND contype='n' AND conkey=ARRAY[1]::smallint[])`).Scan(&attached, &validated)
		if err != nil || attached != test.attached || validated != test.attached {
			t.Fatalf("%s: attached=%t validated=%t: %v", test.name, attached, validated, err)
		}
	}
	const drop = "bb1fab2c249e64296d21dd98c10b1f01236782b44777bb0f6e752473c9c9b742"
	privateTranscript(t, ctx, owner.Config(), owner.Config().User, sourceSpan{src, 944, 944, drop}, sourceSpan{out, 1576, 1576, drop})
	var gone bool
	if err := owner.QueryRow(ctx, `SELECT to_regclass('public.pp_nn') IS NULL AND to_regclass('public.pp_nn_1') IS NULL`).Scan(&gone); err != nil || !gone {
		t.Fatalf("parent and child gone=%t: %v", gone, err)
	}
}
