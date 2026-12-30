//go:build iceflow_pg_restart

package main

import (
	"bytes"
	"slices"
	"testing"
	"time"

	"github.com/gostdlib/base/context"
	"github.com/gostdlib/base/errors"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// TestReferencePreparedTempObjects checks the pinned temporary-object PREPARE refusals, including after reconnect.
// A refused mixed transaction loses both writes. An unrelated permanent insert remains prepared and can still commit.
// The same session can then prepare a permanent-only write while it still owns the temporary table.
func TestReferencePreparedTempObjects(t *testing.T) {
	t.Parallel()
	const base = "src/test/regress/"
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	owner := privateOwner(t, ctx)
	if _, err := owner.Exec(ctx, `CREATE TABLE prepare_control(n integer)`); err != nil {
		t.Fatal(err)
	}
	if _, err := owner.Exec(ctx, `BEGIN; INSERT INTO prepare_control VALUES (7); PREPARE TRANSACTION 'permanent_control'`); err != nil {
		t.Fatal(err)
	}
	privateTranscript(t, ctx, owner.Config(), owner.Config().User,
		sourceSpan{base + "sql/temp.sql", 259, 313, "f39cea5b4cd39fe09c68b6f83d844180e151487583e6d86a22d546d41eaf0db3"},
		sourceSpan{base + "expected/temp.out", 342, 412, "32f8573cabc52738ef5be4757085635052f70c9db50c4adcccabd316f96a49b7"})
	if _, err := owner.Exec(ctx, `CREATE TEMP TABLE prepare_local(n integer); INSERT INTO prepare_local VALUES (1)`); err != nil {
		t.Fatal(err)
	}
	if _, err := owner.Exec(ctx, `BEGIN; INSERT INTO prepare_control VALUES (9); UPDATE prepare_local SET n=2`); err != nil {
		t.Fatal(err)
	}
	_, prepareErr := owner.Exec(ctx, `PREPARE TRANSACTION 'mixed_control'`)
	var failure *pgconn.PgError
	if !errors.As(prepareErr, &failure) || failure.Code != "0A000" {
		t.Fatalf("mixed PREPARE: want feature_not_supported, got %v", prepareErr)
	}
	var local int
	if err := owner.QueryRow(ctx, `SELECT n FROM prepare_local`).Scan(&local); err != nil || local != 1 {
		t.Fatalf("local row after refused PREPARE: want 1, got %d: %v", local, err)
	}
	var onlyControl, invisible bool
	err := owner.QueryRow(ctx, `SELECT ARRAY(SELECT gid FROM pg_prepared_xacts) = ARRAY['permanent_control'],
		NOT EXISTS (SELECT FROM prepare_control)`).Scan(&onlyControl, &invisible)
	if err != nil || !onlyControl || !invisible {
		t.Fatalf("after temporary-object refusals: only control prepared=%t, row invisible=%t: %v", onlyControl, invisible, err)
	}
	if _, err := owner.Exec(ctx, `COMMIT PREPARED 'permanent_control'`); err != nil {
		t.Fatal(err)
	}
	var committed bool
	if err := owner.QueryRow(ctx, `SELECT ARRAY(SELECT n FROM prepare_control) = ARRAY[7]
		AND NOT EXISTS (SELECT FROM pg_prepared_xacts)`).Scan(&committed); err != nil || !committed {
		t.Fatalf("control row committed and no prepared transactions left=%t: %v", committed, err)
	}
	if _, err := owner.Exec(ctx, `BEGIN; INSERT INTO prepare_control VALUES (11); PREPARE TRANSACTION 'mixed_control'`); err != nil {
		t.Fatal(err)
	}
	peer := privatePeer(t, ctx, owner)
	if _, err := peer.Exec(ctx, `COMMIT PREPARED 'mixed_control'`); err != nil {
		t.Fatal(err)
	}
	var permanentRows, localRows []int32
	if err := owner.QueryRow(ctx, `SELECT ARRAY(SELECT n FROM prepare_control ORDER BY n),
		ARRAY(SELECT n FROM prepare_local)`).Scan(&permanentRows, &localRows); err != nil ||
		!slices.Equal(permanentRows, []int32{7, 11}) || !slices.Equal(localRows, []int32{1}) {
		t.Fatalf("after permanent-only prepare: permanent=%v, local=%v, error=%v", permanentRows, localRows, err)
	}
}

// TestReferenceTempBuffers checks the pinned PostgreSQL transcript for cursor recovery after savepoint rollback
// and row preservation after rolling back DROP or TRUNCATE. The temporary buffers belong only to that session.
func TestReferenceTempBuffers(t *testing.T) {
	t.Parallel()
	const base = "src/test/regress/"
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	owner := privateOwner(t, ctx)
	privateTranscript(t, ctx, owner.Config(), owner.Config().User,
		sourceSpan{base + "sql/temp.sql", 316, 420, "5d6091346a6b994a3a207d7b50de4f2415c0a5e84766949a2e1667162355188a"},
		sourceSpan{base + "expected/temp.out", 413, 568, "1bf97c2b27d2ac8602f741fdf9565e6d780c43223f6531b8d199f0b70651cfcf"})
}

// TestReferenceTempHierarchy compares pinned temporary-table transcripts across reconnect and commit boundaries.
// Within a session, it checks a large CHECK expression and the ON COMMIT actions of partition and inheritance trees.
func TestReferenceTempHierarchy(t *testing.T) {
	t.Parallel()
	const base = "src/test/regress/"
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	owner := privateOwner(t, ctx)
	tests := []struct{ source, expected sourceSpan }{
		{sourceSpan{base + "sql/temp.sql", 46, 52, "ed2005209b4f458dfb1366f8613343a4056b6221938616efe06e34015cd15c33"},
			sourceSpan{base + "expected/temp.out", 43, 49, "258c934f6ed16bb5bfb1ffc265587f90bca3f542c6a903a330bdbb0bf3d8756e"}},
		{sourceSpan{base + "sql/temp.sql", 104, 118, "7cf3e3fbf2e215688102a3dce18010cd419c7cc68b9dc4a77ef74d496fec1d8c"},
			sourceSpan{base + "expected/temp.out", 116, 135, "6dab96d6e096dd35dd0141e60d5fd2f704bf2b155f488d39bac8bfb34fef2606"}},
		{sourceSpan{base + "sql/temp.sql", 185, 257, "96e0e8be37481e7a0934537aae48ba553afd268f0836c1b3fc43d1b43b4b1348"},
			sourceSpan{base + "expected/temp.out", 239, 341, "6a773530a7248ff2342217e005a7bb3c98dd26d79b909cf84d47200bb90af8e4"}},
	}
	for _, test := range tests {
		privateTranscript(t, ctx, owner.Config(), owner.Config().User, test.source, test.expected)
	}
}

// TestReferenceNestedSavepoints replays the pinned DDL and whole-tree savepoint histories, including repeated rollback
// to one savepoint. Another connection checks the exact committed rows before teardown and the table's absence afterward.
func TestReferenceNestedSavepoints(t *testing.T) {
	t.Parallel()
	const base = "src/test/regress/"
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	owner := privateOwner(t, ctx)
	privateTranscript(t, ctx, owner.Config(), owner.Config().User,
		sourceSpan{base + "sql/transactions.sql", 120, 255, "867059f11fa2c363f9ed5ba0c88338b4054b1ce743bc93091498c579274492c5"},
		sourceSpan{base + "expected/transactions.out", 184, 400, "b560fdb57414ce957bf2b7b401902e26c3f80e4c1a482249bdf83e4fa69b74a4"})
	var first, second, empty, absent bool
	err := owner.QueryRow(ctx, `SELECT
		(SELECT array_agg(a ORDER BY a) FROM public.trans_foo) IS NOT DISTINCT FROM ARRAY[1,3],
		(SELECT array_agg(a ORDER BY a) FROM public.trans_barbaz) IS NOT DISTINCT FROM ARRAY[1],
		NOT EXISTS (SELECT FROM public.trans_baz),
		to_regclass('public.trans_bar') IS NULL AND to_regclass('public.trans_foobar') IS NULL`).Scan(&first, &second, &empty, &absent)
	if err != nil || !first || !second || !empty || !absent {
		t.Fatalf("committed savepoint state: foo=%t barbaz=%t baz empty=%t dropped tables absent=%t: %v", first, second, empty, absent, err)
	}
	var rows []int32
	if err := owner.QueryRow(ctx, `SELECT ARRAY(SELECT a FROM public.savepoints ORDER BY a)`).Scan(&rows); err != nil ||
		!slices.Equal(rows, []int32{1, 2, 6, 7, 8, 9, 11, 12, 15, 16, 17, 18, 22}) {
		t.Fatalf("committed rows after whole-tree savepoint histories: %v, %v", rows, err)
	}
	privateTranscript(t, ctx, owner.Config(), owner.Config().User,
		sourceSpan{base + "sql/transactions.sql", 257, 273, "3f05c1b34c5ade36f6c87842d3132d285ebab1af0f6cf198b5006bc75153e816"},
		sourceSpan{base + "expected/transactions.out", 401, 431, "37e338bb46637950494b47e65adf2e5990f8a790805fa1aecb0390cb24080ba9"})
	if err := owner.QueryRow(ctx, `SELECT to_regclass('public.savepoints') IS NULL`).Scan(&absent); err != nil || !absent {
		t.Fatalf("savepoint fixture teardown: absent=%t, err=%v", absent, err)
	}
}

// TestReferenceCursorSavepoints checks the pinned fetch positions and failed-portal lifetime across savepoint rollback.
// The only tenk1 input used is its unique2 integer domain, generated in reverse order so the cursor must order it.
// Rolling back a same-name cursor replacement removes the replacement without reopening the closed original.
func TestReferenceCursorSavepoints(t *testing.T) {
	t.Parallel()
	const base = "src/test/regress/"
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	owner := privateOwner(t, ctx)
	if _, err := owner.Exec(ctx, `CREATE TABLE tenk1 AS SELECT generate_series(9999,0,-1) AS unique2`); err != nil {
		t.Fatal(err)
	}
	privateTranscript(t, ctx, owner.Config(), owner.Config().User,
		sourceSpan{base + "sql/transactions.sql", 275, 294, "28c455d0bd26e7153b56355fa240f33cd751bd75f35e4b7ca8983f33f402cb29"},
		sourceSpan{base + "expected/transactions.out", 432, 496, "54613182d4981e03c06c60eed5131fe25b742894389a818ce31a1022e6f0795b"})
	if _, err := owner.Exec(ctx, `BEGIN; DECLARE reused CURSOR FOR SELECT 1; SAVEPOINT swap;
		CLOSE reused; DECLARE reused CURSOR FOR SELECT 2`); err != nil {
		t.Fatal(err)
	}
	var n int
	if err := owner.QueryRow(ctx, "FETCH NEXT FROM reused").Scan(&n); err != nil || n != 2 {
		t.Fatalf("replacement cursor: got %d, want 2: %v", n, err)
	}
	if _, err := owner.Exec(ctx, "ROLLBACK TO swap"); err != nil {
		t.Fatal(err)
	}
	err := owner.QueryRow(ctx, "FETCH NEXT FROM reused").Scan(&n)
	var failure *pgconn.PgError
	if !errors.As(err, &failure) || failure.Code != "34000" {
		t.Fatalf("fetch after rolling back cursor replacement: got %v, want invalid cursor name", err)
	}
	if _, err := owner.Exec(ctx, "ROLLBACK TO swap; DECLARE reused CURSOR FOR SELECT 3"); err != nil {
		t.Fatal(err)
	}
	if err := owner.QueryRow(ctx, "FETCH NEXT FROM reused").Scan(&n); err != nil || n != 3 {
		t.Fatalf("fresh cursor: got %d, want 3: %v", n, err)
	}
	if _, err := owner.Exec(ctx, "COMMIT"); err != nil {
		t.Fatal(err)
	}
}

// TestReferenceHeldCursor replays PostgreSQL's held-cursor commit, cursor inventory and CLOSE ALL transcripts,
// then checks scroll materialization and a held array fetched after its source table was dropped.
// A peer replaces an unread row between fetches. A later deferred commit failure removes its transaction's new
// held cursor and write, but leaves the earlier committed cursor at its original position.
// The binary cursor needs a scannable fixture relation, but the group never fetches data from it.
func TestReferenceHeldCursor(t *testing.T) {
	t.Parallel()
	const base = "src/test/regress/"
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	owner := privateOwner(t, ctx)
	if _, err := owner.Exec(ctx, `CREATE TABLE tenk1(unique2 integer)`); err != nil {
		t.Fatal(err)
	}
	privateTranscript(t, ctx, owner.Config(), owner.Config().User,
		sourceSpan{base + "sql/portals.sql", 282, 349, "63f322286f6f1a3a04565c8b41c13273ee6cd45c230d1c643cebd74780a8d581"},
		sourceSpan{base + "expected/portals.out", 865, 956, "b74776f8d97dbd4b68f0a0891abc455b5ebf0dbf622c0e729bf9e52fdfba8e1e"})
	privateTranscript(t, ctx, owner.Config(), owner.Config().User,
		sourceSpan{base + "sql/test_setup.sql", 77, 85, "4544d8fe6d41fc14700a45f28db706ab197bc781dc4ac391f2f0bfb2e5ca88a6"},
		sourceSpan{base + "expected/test_setup.out", 62, 69, "653f7069932580a0be0f030c16ebb2ece85583bcf9bd33299240efe13827df22"})
	privateTranscript(t, ctx, owner.Config(), owner.Config().User,
		sourceSpan{base + "sql/portals.sql", 558, 607, "278975b813b041e38068cb1e156b62cde7a1090926c1cb7cd99cdd6b585b138b"},
		sourceSpan{base + "expected/portals.out", 1448, 1563, "c4016d849bf508b84088e16304d40d66c675a8561f8ae4b8c5a3b512283aeade"})
	var gone bool
	if err := owner.QueryRow(ctx, `SELECT to_regclass('public.toasted_data') IS NULL
		AND to_regprocedure('public.nochange(integer)') IS NULL`).Scan(&gone); err != nil || !gone {
		t.Fatalf("cursor source table or rolled-back LIMIT function survived: gone=%t err=%v", gone, err)
	}
	peer := privatePeer(t, ctx, owner)
	if _, err := owner.Exec(ctx, `CREATE TABLE held_pair(id int PRIMARY KEY DEFERRABLE INITIALLY DEFERRED, n int NOT NULL);
		INSERT INTO held_pair VALUES (1,10),(2,20);
		BEGIN; DECLARE held_rows NO SCROLL CURSOR WITH HOLD FOR SELECT n FROM held_pair ORDER BY id`); err != nil {
		t.Fatal(err)
	}
	var n int
	if err := owner.QueryRow(ctx, "FETCH NEXT FROM held_rows").Scan(&n); err != nil || n != 10 {
		t.Fatalf("first fetch: got %d, want 10: %v", n, err)
	}
	if _, err := owner.Exec(ctx, "COMMIT"); err != nil {
		t.Fatal(err)
	}
	if _, err := peer.Exec(ctx, `BEGIN; DELETE FROM held_pair WHERE id=2; INSERT INTO held_pair VALUES (2,200); COMMIT`); err != nil {
		t.Fatal(err)
	}
	if _, err := owner.Exec(ctx, `BEGIN; INSERT INTO held_pair VALUES (2,999);
		DECLARE doomed CURSOR WITH HOLD FOR SELECT n FROM held_pair WHERE n=999`); err != nil {
		t.Fatal(err)
	}
	if err := owner.QueryRow(ctx, "FETCH NEXT FROM doomed").Scan(&n); err != nil || n != 999 {
		t.Fatalf("new cursor before commit: got %d, want uncommitted 999: %v", n, err)
	}
	var failure *pgconn.PgError
	if _, err := owner.Exec(ctx, "COMMIT"); !errors.As(err, &failure) || failure.Code != "23505" {
		t.Fatalf("commit of duplicate key: got %v, want unique violation", err)
	}
	if err := owner.QueryRow(ctx, "FETCH NEXT FROM doomed").Scan(&n); !errors.As(err, &failure) || failure.Code != "34000" {
		t.Fatalf("fetch after failed creating commit: got %v, want invalid cursor name rather than EOF", err)
	}
	if err := peer.QueryRow(ctx, "SELECT count(*) FROM held_pair WHERE n=999").Scan(&n); err != nil || n != 0 {
		t.Fatalf("peer found %d rows from the failed commit, want none: %v", n, err)
	}
	if err := owner.QueryRow(ctx, "SELECT n FROM held_pair WHERE id=2").Scan(&n); err != nil || n != 200 {
		t.Fatalf("fresh read: got %d, want replacement 200: %v", n, err)
	}
	if err := owner.QueryRow(ctx, "FETCH NEXT FROM held_rows").Scan(&n); err != nil || n != 20 {
		t.Fatalf("held fetch: got %d, want original 20: %v", n, err)
	}
	if err := owner.QueryRow(ctx, "FETCH NEXT FROM held_rows").Scan(&n); err != pgx.ErrNoRows {
		t.Fatalf("expected exhausted held cursor: %v", err)
	}
	if _, err := owner.Exec(ctx, "CLOSE held_rows"); err != nil {
		t.Fatal(err)
	}
}

// TestReferencePositionedMutation replays PostgreSQL's positioned updates, deletes and refusals, including
// index-only scans of the pinned onek data and rewinds across inherited tables. A second connection checks rollback.
func TestReferencePositionedMutation(t *testing.T) {
	t.Parallel()
	const base = "src/test/regress/"
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	owner := privateOwner(t, ctx)
	setup, err := spanBytes(ctx, ".cache/upstream", sourceSpan{base + "sql/test_setup.sql", 118, 135, "77caf67f72431a8da4f8007a870177bdaaa3d972dd0649942e29045ac2315032"})
	if err != nil {
		t.Fatal(err)
	}
	data, err := spanBytes(ctx, ".cache/upstream", sourceSpan{base + "data/onek.data", 1, 1000, "1f59332622392237c33d997e605177db5d77dc09b370599005223b0adf901b5c"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := owner.Exec(ctx, string(setup)); err != nil {
		t.Fatal(err)
	}
	if tag, err := owner.PgConn().CopyFrom(ctx, bytes.NewReader(data), "COPY onek FROM STDIN"); err != nil || tag.RowsAffected() != 1000 {
		t.Fatalf("load pinned onek: %v, %v", tag, err)
	}
	if _, err := owner.Exec(ctx, `CREATE INDEX onek_stringu1 ON onek USING btree(stringu1 name_ops);
		CREATE TABLE tenk1(unique1 int); CREATE TABLE tenk2(unique1 int)`); err != nil {
		t.Fatal(err)
	}
	if _, err := owner.Exec(ctx, `VACUUM ANALYZE onek`); err != nil {
		t.Fatal(err)
	}
	privateTranscript(t, ctx, owner.Config(), owner.Config().User,
		sourceSpan{base + "sql/portals.sql", 351, 556, "898a64c4a5b248d83cf0ed3f1bb6c48fb3de067443781e4e1a2e7edb5df2f2aa"},
		sourceSpan{base + "expected/portals.out", 957, 1447, "fb8f526c83e2b06d1b407e4411ddc16a119d07348b6b72a0f31b211cf9399f24"})
	var restored bool
	if err := owner.QueryRow(ctx, `SELECT (SELECT count(*) FROM onek WHERE stringu1='DZAAAA')=1
		AND to_regclass('public.current_check') IS NULL AND to_regclass('public.cursor') IS NULL`).Scan(&restored); err != nil || !restored {
		t.Fatalf("positioned mutation teardown or rolled-back delete: restored=%t, err=%v", restored, err)
	}
}

// TestReferenceImplicitTransactions preserves the original multi-command Query boundaries in the pinned
// implicit-transaction and AND CHAIN groups. A separate connection checks committed state and teardown.
// A two-session control distinguishes the characteristics inherited by a chain from the snapshot it replaces.
func TestReferenceImplicitTransactions(t *testing.T) {
	t.Parallel()
	const src = "src/test/regress/sql/transactions.sql"
	const out = "src/test/regress/expected/transactions.out"
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	owner := privateOwner(t, ctx)
	privateTranscript(t, ctx, owner.Config(), owner.Config().User,
		sourceSpan{src, 531, 623, "a2cdec983df194ad89ef8593b13346923c1ceae74b7061d2cdd913328700c247"},
		sourceSpan{out, 976, 1189, "019669832d032651ddedbf8435e0f4cc41fe0071d8ff0c3ee18c78f260544103"})
	var same bool
	if err := owner.QueryRow(ctx, `SELECT array_agg(a ORDER BY a) IS NOT DISTINCT FROM ARRAY[7,15,17]
		FROM public.trans_abc`).Scan(&same); err != nil || !same {
		t.Fatalf("unexpected committed rows after chained transactions: match=%t, err=%v", same, err)
	}
	const drop = "51be8c229438e9f14c76fdb50b36e81d2cd10b45d26a55807d6cbc27efa37f23"
	privateTranscript(t, ctx, owner.Config(), owner.Config().User, sourceSpan{src, 625, 625, drop}, sourceSpan{out, 1190, 1190, drop})
	var gone bool
	if err := owner.QueryRow(ctx, `SELECT NOT EXISTS (SELECT FROM pg_class WHERE relname IN ('trans_abc','i_table'))`).Scan(&gone); err != nil || !gone {
		t.Fatalf("transaction fixture relations survived teardown: gone=%t, err=%v", gone, err)
	}
	checkChainedSnapshot(t, ctx, owner)
}

// checkChainedSnapshot observes one committed counter through a read-only repeatable-read transaction.
// Each chain boundary must retain the transaction characteristics but expose the writer's newer committed value.
func checkChainedSnapshot(t *testing.T, ctx context.Context, writer *pgx.Conn) {
	t.Helper()
	reader, err := pgx.ConnectConfig(ctx, writer.Config())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		stop, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if err := reader.Close(stop); err != nil {
			t.Error(err)
		}
	})
	if _, err := writer.Exec(ctx, "CREATE TABLE chain_counter(n integer NOT NULL); INSERT INTO chain_counter VALUES (0)"); err != nil {
		t.Fatal(err)
	}
	if _, err := reader.Exec(ctx, "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY"); err != nil {
		t.Fatal(err)
	}
	check := func(want int) {
		t.Helper()
		var n int
		var isolation, readOnly string
		if err := reader.QueryRow(ctx, `SELECT n, current_setting('transaction_isolation'), current_setting('transaction_read_only')
			FROM chain_counter`).Scan(&n, &isolation, &readOnly); err != nil || n != want || isolation != "repeatable read" || readOnly != "on" {
			t.Fatalf("counter=%d want %d, isolation=%q read-only=%q: %v", n, want, isolation, readOnly, err)
		}
	}
	check(0)
	for i, boundary := range []string{"COMMIT AND CHAIN", "ROLLBACK AND CHAIN"} {
		if tag, err := writer.Exec(ctx, "UPDATE chain_counter SET n=n+1"); err != nil || tag.RowsAffected() != 1 {
			t.Fatalf("%s: writer update %v: %v", boundary, tag, err)
		}
		check(i)
		if _, err := reader.Exec(ctx, boundary); err != nil {
			t.Fatal(boundary, err)
		}
		check(i + 1)
	}
	if _, err := reader.Exec(ctx, "COMMIT"); err != nil {
		t.Fatal(err)
	}
}
