//go:build iceflow_pg_restart

package main

import (
	"math"
	"testing"
	"time"

	"github.com/gostdlib/base/context"
)

// TestReferenceForeignSignedZero checks PostgreSQL's cascade of a representation-only composite-key update.
// It checks exact binary64 values after the pinned commits and across nested savepoints. Releasing the inner
// savepoint must not preserve its cascade when the outer one rolls back. Numeric equality cannot distinguish the signs.
func TestReferenceForeignSignedZero(t *testing.T) {
	t.Parallel()
	const src = "src/test/regress/sql/foreign_key.sql"
	const out = "src/test/regress/expected/foreign_key.out"
	const negative uint64 = 1 << 63
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	owner := privateOwner(t, ctx)
	checkBits := func(name string, first, second uint64) {
		t.Helper()
		var a, b, x, y float64
		err := owner.QueryRow(ctx, `SELECT (SELECT a FROM pktable2), (SELECT b FROM pktable2),
			(SELECT x FROM fktable2), (SELECT y FROM fktable2)`).Scan(&a, &b, &x, &y)
		got := [4]uint64{math.Float64bits(a), math.Float64bits(b), math.Float64bits(x), math.Float64bits(y)}
		if err != nil || got != [4]uint64{first, second, first, second} {
			t.Fatalf("%s: key bits %016x: %v", name, got, err)
		}
	}
	tests := []struct {
		name        string
		sql, result sourceSpan
		first       uint64
	}{
		{"Success: both composite keys start negative", sourceSpan{src, 1211, 1221, "ce767eb79588517f11d1a8fb6b3f8519f5c47ab2c716516e4890b5cb67d1878a"},
			sourceSpan{out, 1624, 1642, "3a8f9a36fe32055423213a739419b7e9d47ffb81ebe9860677b3346e6f9e1a33"}, negative},
		{"Success: cascade changes only the first component", sourceSpan{src, 1223, 1227, "61ad6bd24ad192f7b8b8f51a50cd62b427fcafe64e2c3b672149018a8ac0ef73"},
			sourceSpan{out, 1643, 1656, "1faa5c325d7a20cfb791bd1641596d202cc4f23e8c72b3e2e87193081726df7e"}, 0},
	}
	for _, test := range tests {
		privateTranscript(t, ctx, owner.Config(), owner.Config().User, test.sql, test.result)
		checkBits(test.name, test.first, negative)
	}
	if _, err := owner.Exec(ctx, `BEGIN; SAVEPOINT before_second; UPDATE pktable2 SET b = '0'`); err != nil {
		t.Fatal(err)
	}
	checkBits("second component cascaded inside savepoint", 0, 0)
	if _, err := owner.Exec(ctx, `SAVEPOINT reverse_first; UPDATE pktable2 SET a = '-0'; RELEASE SAVEPOINT reverse_first`); err != nil {
		t.Fatal(err)
	}
	checkBits("released inner cascade still visible inside outer savepoint", negative, 0)
	if _, err := owner.Exec(ctx, `ROLLBACK TO before_second`); err != nil {
		t.Fatal(err)
	}
	checkBits("outer rollback restores both signs on parent and child", 0, negative)
	if _, err := owner.Exec(ctx, `COMMIT`); err != nil {
		t.Fatal(err)
	}
	checkBits("only the first cascade remains committed", 0, negative)
	const drop = "2f0c7c47107f2cee010ec54964eb46090ee2b00281d573ce6b410b7b7cc37f4b"
	privateTranscript(t, ctx, owner.Config(), owner.Config().User, sourceSpan{src, 1229, 1229, drop}, sourceSpan{out, 1657, 1657, drop})
	var gone bool
	if err := owner.QueryRow(ctx, `SELECT to_regclass('pktable2') IS NULL AND to_regclass('fktable2') IS NULL`).Scan(&gone); err != nil || !gone {
		t.Fatal("signed-zero fixture survived teardown", err)
	}
}
