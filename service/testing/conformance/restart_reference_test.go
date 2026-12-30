//go:build iceflow_pg_restart

package main

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gostdlib/base/context"
	"github.com/gostdlib/base/errors"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// privatePostgres starts a socket-only PostgreSQL 18.0 cluster in a fresh directory, never using the reference DSN.
// It returns the private DSN and an immediate-restart operation. Cleanup joins the server before removing its data.
func privatePostgres(t *testing.T, ctx context.Context) (string, func()) {
	t.Helper()
	return privateRestart(t, ctx, "immediate")
}

// privateRestart initializes a socket-only private cluster with the supplied initdb settings. Its restart callback
// waits for pg_ctl to finish stopping the server in the specified mode before starting it on the same data directory.
func privateRestart(t *testing.T, ctx context.Context, mode string, settings ...string) (string, func()) {
	t.Helper()
	bin := os.Getenv("ICEFLOW_TEST_PG_BIN")
	if !filepath.IsAbs(bin) {
		t.Fatal("ICEFLOW_TEST_PG_BIN must name an absolute PostgreSQL 18.0 bin directory")
	}
	run := func(call context.Context, tool string, args ...string) error {
		cmd := exec.CommandContext(call, filepath.Join(bin, tool), args...)
		cmd.Env = []string{"PATH=" + bin + ":/usr/bin:/bin", "LC_ALL=C"}
		out, err := cmd.CombinedOutput()
		if err != nil {
			return fmt.Errorf("%s: %w: %s", tool, err, out)
		}
		if len(args) == 1 && args[0] == "--version" && strings.TrimSpace(string(out)) != tool+" (PostgreSQL) 18.0" {
			return fmt.Errorf("unexpected %s version: %s", tool, out)
		}
		return nil
	}
	for _, tool := range []string{"initdb", "postgres", "pg_ctl"} {
		if err := run(ctx, tool, "--version"); err != nil {
			t.Fatal(err)
		}
	}
	// Keep the socket path below the Unix platform limit, independent of the test runner's temporary path.
	dir, err := os.MkdirTemp("/tmp", "if-pg-restart-")
	if err != nil {
		t.Fatal(err)
	}
	data := filepath.Join(dir, "data")
	startUncertain := false
	t.Cleanup(func() {
		// If startup timed out it may nonetheless have launched the server. Never remove a live data directory.
		if _, err := os.Stat(filepath.Join(data, "postmaster.pid")); err == nil {
			cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
			defer cancel()
			if err := run(cleanup, "pg_ctl", "-D", data, "-m", "fast", "-w", "-t", "20", "stop"); err != nil {
				t.Errorf("retaining private cluster %s: %v", dir, err)
				return
			}
		} else if !os.IsNotExist(err) {
			t.Error(err)
			return
		} else if startUncertain {
			t.Errorf("startup did not confirm an outcome; retaining private cluster %s", dir)
			return
		}
		if err := os.RemoveAll(dir); err != nil {
			t.Error(err)
		}
	})
	args := []string{"-D", data, "-U", "iceflow_ref", "-A", "trust", "--no-locale", "-E", "UTF8",
		"--set=listen_addresses=", "--set=port=5432", "--set=unix_socket_directories=" + dir, "--set=max_prepared_transactions=3"}
	if err := run(ctx, "initdb", append(args, settings...)...); err != nil {
		t.Fatal(err)
	}
	start := func() {
		t.Helper()
		startUncertain = true
		if err := run(ctx, "pg_ctl", "-D", data, "-l", filepath.Join(dir, "postgres.log"), "-w", "-t", "20", "start"); err != nil {
			t.Fatal(err)
		}
		startUncertain = false
	}
	start()
	dsn := "host=" + dir + " port=5432 dbname=postgres user=iceflow_ref sslmode=disable"
	cfg, err := oracleConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Host != dir || cfg.Port != 5432 || cfg.Database != "postgres" || cfg.User != "iceflow_ref" {
		t.Fatal("reference connection must select the private fixture")
	}
	return dsn, func() {
		t.Helper()
		if err := run(ctx, "pg_ctl", "-D", data, "-m", mode, "-w", "-t", "20", "stop"); err != nil {
			t.Fatal(err)
		}
		start()
	}
}

// TestReferenceDecodingRestart checks SQL logical decoding across a fast shutdown, not a crash. A consumed commit
// must not replay, an unconsumed commit must survive, and an aborted insert must never enter the decoded stream.
// With two-phase decoding disabled, prepared writes to two tables become visible together only on COMMIT PREPARED.
func TestReferenceDecodingRestart(t *testing.T) {
	t.Parallel()
	checkDecodingRestart(t, "fast")
}

// TestReferenceDecodingImmediate checks that a checkpointed slot resumes after immediate shutdown without skipping
// an unread commit or decoding an unfinished transaction. It does not require uncheckpointed acknowledgments to survive.
func TestReferenceDecodingImmediate(t *testing.T) {
	t.Parallel()
	checkDecodingRestart(t, "immediate")
}

// checkDecodingRestart compares the decoded changes and committed rows across three restarts of one private cluster.
// Peeking at the pending commit must not acknowledge it. In immediate mode only previously consumed work is checkpointed.
func checkDecodingRestart(t *testing.T, mode string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	dsn, restart := privateRestart(t, ctx, mode, "--set=wal_level=logical")
	connect := func() *pgx.Conn {
		t.Helper()
		c, err := pgx.Connect(ctx, dsn)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
			if err := c.Close(cleanup); err != nil {
				t.Error(err)
			}
		})
		return c
	}
	c := connect()
	exec := func(sql string) {
		t.Helper()
		if _, err := c.Exec(ctx, sql); err != nil {
			t.Fatal(err)
		}
	}
	consume := func(want ...string) {
		t.Helper()
		rows, err := c.Query(ctx, `SELECT data FROM pg_logical_slot_get_changes('ref_slot', NULL, NULL,
			'include-xids', '0', 'skip-empty-xacts', '1')`)
		if err != nil {
			t.Fatal(err)
		}
		got, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil || !slices.Equal(got, want) {
			t.Fatalf("decoded %q, want %q: %v", got, want, err)
		}
	}
	exec("CREATE TABLE decoded(id integer); CREATE TABLE decoded_peer(id integer)")
	exec("SELECT pg_create_logical_replication_slot('ref_slot', 'test_decoding')")
	exec("INSERT INTO decoded VALUES (1)")
	consume("BEGIN", "table public.decoded: INSERT: id[integer]:1", "COMMIT")
	if mode == "immediate" {
		exec("CHECKPOINT")
	}
	exec("BEGIN; INSERT INTO decoded VALUES (2); ROLLBACK")
	exec("INSERT INTO decoded VALUES (3)")
	unread := []string{"BEGIN", "table public.decoded: INSERT: id[integer]:3", "COMMIT"}
	confirmed := func() string {
		t.Helper()
		var lsn string
		if err := c.QueryRow(ctx, `SELECT confirmed_flush_lsn::text FROM pg_replication_slots
			WHERE slot_name = 'ref_slot'`).Scan(&lsn); err != nil {
			t.Fatal(err)
		}
		return lsn
	}
	beforePeek := confirmed()
	var peeked []string
	if err := c.QueryRow(ctx, `SELECT ARRAY(SELECT data FROM pg_logical_slot_peek_changes('ref_slot', NULL, NULL,
		'include-xids', '0', 'skip-empty-xacts', '1'))`).Scan(&peeked); err != nil || !slices.Equal(peeked, unread) {
		t.Fatalf("peek returned %q, want %q: %v", peeked, unread, err)
	}
	if after := confirmed(); after != beforePeek {
		t.Fatalf("peek advanced confirmed flush position from %s to %s", beforePeek, after)
	}
	exec("BEGIN; INSERT INTO decoded VALUES (7); INSERT INTO decoded_peer VALUES (70)")
	restart()
	c = connect()
	consume(unread...)
	consume()
	exec("INSERT INTO decoded VALUES (4)")
	consume("BEGIN", "table public.decoded: INSERT: id[integer]:4", "COMMIT")
	if mode == "immediate" {
		exec("CHECKPOINT")
	}
	exec("BEGIN; INSERT INTO decoded VALUES (5); INSERT INTO decoded_peer VALUES (50); PREPARE TRANSACTION 'keep_pair'")
	exec("BEGIN; INSERT INTO decoded VALUES (6); INSERT INTO decoded_peer VALUES (60); PREPARE TRANSACTION 'drop_pair'")
	consume()
	restart()
	c = connect()
	consume()
	exec("ROLLBACK PREPARED 'drop_pair'")
	consume()
	exec("COMMIT PREPARED 'keep_pair'")
	consume("BEGIN", "table public.decoded: INSERT: id[integer]:5", "table public.decoded_peer: INSERT: id[integer]:50", "COMMIT")
	if mode == "immediate" {
		exec("CHECKPOINT")
	}
	restart()
	c = connect()
	consume()
	var main, peer []int32
	if err := c.QueryRow(ctx, `SELECT ARRAY(SELECT id FROM decoded ORDER BY id),
		ARRAY(SELECT id FROM decoded_peer ORDER BY id)`).Scan(&main, &peer); err != nil ||
		!slices.Equal(main, []int32{1, 3, 4, 5}) || !slices.Equal(peer, []int32{50}) {
		t.Fatalf("%s restart: unexpected committed rows %v and %v: %v", mode, main, peer, err)
	}
}

// TestReferencePreparedCascades resolves two disjoint prepared deletes on opposite sides of an immediate restart.
// At each boundary a fresh statement observes all three FK levels and both GIDs in a single snapshot. NOWAIT probes
// distinguish visible rows retained under prepared-delete locks from unrelated rows and rows unlocked by rollback.
// It then prepares a parent key update that propagates through a composite foreign key. Its old lineage remains
// visible after restart and to a reader spanning resolution; a new snapshot sees all three levels change together.
// After another restart a new leaf must still reference one complete child key, not components from different rows.
func TestReferencePreparedCascades(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	dsn, restart := privatePostgres(t, ctx)
	connect := func() *pgx.Conn {
		t.Helper()
		c, err := pgx.Connect(ctx, dsn)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
			if err := c.Close(cleanup); err != nil {
				t.Error(err)
			}
		})
		return c
	}
	writer, reader := connect(), connect()
	exec := func(sql string) {
		t.Helper()
		if _, err := writer.Exec(ctx, sql); err != nil {
			t.Fatal(err)
		}
	}
	check := func(c *pgx.Conn, parents, children, leaves []int32, pending ...string) {
		t.Helper()
		var p, ch, l []int32
		var gids []string
		err := c.QueryRow(ctx, `SELECT ARRAY(SELECT id FROM p ORDER BY id),
			ARRAY(SELECT id FROM ch ORDER BY id), ARRAY(SELECT id FROM leaf ORDER BY id),
			ARRAY(SELECT gid FROM pg_prepared_xacts ORDER BY gid)`).Scan(&p, &ch, &l, &gids)
		if err != nil || !slices.Equal(p, parents) || !slices.Equal(ch, children) ||
			!slices.Equal(l, leaves) || !slices.Equal(gids, pending) {
			t.Fatalf("got parents=%v children=%v leaves=%v pending=%v, err=%v; want %v %v %v %v",
				p, ch, l, gids, err, parents, children, leaves, pending)
		}
	}
	exec(`CREATE TABLE p(id int PRIMARY KEY);
		CREATE TABLE ch(id int PRIMARY KEY, parent int NOT NULL REFERENCES p ON DELETE CASCADE ON UPDATE CASCADE, UNIQUE(parent,id));
		CREATE TABLE leaf(id int PRIMARY KEY, parent int NOT NULL, ancestor int NOT NULL,
			FOREIGN KEY(ancestor,parent) REFERENCES ch(parent,id) ON DELETE CASCADE ON UPDATE CASCADE);
		INSERT INTO p VALUES (1),(2),(3);
		INSERT INTO ch VALUES (10,1),(11,1),(20,2),(30,3);
		INSERT INTO leaf VALUES (101,10,1),(102,10,1),(111,11,1),(201,20,2),(301,30,3)`)
	allP, allCh, allL := []int32{1, 2, 3}, []int32{10, 11, 20, 30}, []int32{101, 102, 111, 201, 301}
	keptP, keptCh, keptL := []int32{2, 3}, []int32{20, 30}, []int32{201, 301}
	lockLeaf := func(id int32, blocked bool) {
		t.Helper()
		var got int32
		err := reader.QueryRow(ctx, "SELECT id FROM leaf WHERE id=$1 FOR UPDATE NOWAIT", id).Scan(&got)
		if blocked {
			var pgerr *pgconn.PgError
			if !errors.As(err, &pgerr) || pgerr.Code != "55P03" {
				t.Fatalf("leaf %d: expected lock_not_available, got %v", id, err)
			}
		} else if err != nil || got != id {
			t.Fatalf("expected to lock leaf %d, got %d: %v", id, got, err)
		}
	}
	exec("BEGIN; DELETE FROM p WHERE id=1")
	check(writer, keptP, keptCh, keptL)
	exec("PREPARE TRANSACTION 'remove_one'")
	exec("BEGIN; DELETE FROM p WHERE id=2")
	check(writer, []int32{1, 3}, []int32{10, 11, 30}, []int32{101, 102, 111, 301}, "remove_one")
	exec("PREPARE TRANSACTION 'keep_two'")
	check(reader, allP, allCh, allL, "keep_two", "remove_one")
	restart()
	writer, reader = connect(), connect()
	check(reader, allP, allCh, allL, "keep_two", "remove_one")
	lockLeaf(101, true)
	lockLeaf(201, true)
	lockLeaf(301, false)
	exec("COMMIT PREPARED 'remove_one'")
	check(reader, keptP, keptCh, keptL, "keep_two")
	restart()
	writer, reader = connect(), connect()
	check(reader, keptP, keptCh, keptL, "keep_two")
	lockLeaf(201, true)
	exec("ROLLBACK PREPARED 'keep_two'")
	check(reader, keptP, keptCh, keptL)
	lockLeaf(201, false)
	restart()
	writer, reader = connect(), connect()
	check(reader, keptP, keptCh, keptL)

	lineage := func(c *pgx.Conn, key int32) {
		t.Helper()
		var roots, parents, ancestors []int32
		err := c.QueryRow(ctx, `SELECT ARRAY(SELECT id FROM p ORDER BY id),
			ARRAY(SELECT parent FROM ch ORDER BY id), ARRAY(SELECT ancestor FROM leaf ORDER BY id)`).Scan(&roots, &parents, &ancestors)
		want := []int32{key, 3}
		if err != nil || !slices.Equal(roots, []int32{min(key, 3), max(key, 3)}) ||
			!slices.Equal(parents, want) || !slices.Equal(ancestors, want) {
			t.Fatalf("rekey %d: roots %v, parent keys %v, ancestor keys %v: %v", key, roots, parents, ancestors, err)
		}
	}
	exec("BEGIN; UPDATE p SET id=22 WHERE id=2")
	lineage(writer, 22)
	lineage(reader, 2)
	exec("PREPARE TRANSACTION 'rekey_two'")
	restart()
	writer, reader = connect(), connect()
	check(reader, keptP, keptCh, keptL, "rekey_two")
	lockLeaf(201, true)
	if _, err := reader.Exec(ctx, "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY"); err != nil {
		t.Fatal(err)
	}
	lineage(reader, 2)
	exec("COMMIT PREPARED 'rekey_two'")
	lineage(writer, 22)
	lineage(reader, 2)
	if _, err := reader.Exec(ctx, "COMMIT"); err != nil {
		t.Fatal(err)
	}
	lineage(reader, 22)
	restart()
	reader = connect()
	check(reader, []int32{3, 22}, keptCh, keptL)
	lineage(reader, 22)
	lockLeaf(201, false)
	if _, err := reader.Exec(ctx, `INSERT INTO leaf VALUES (202,20,3)`); err == nil {
		t.Fatal("recovered composite FK accepted keys from two different parents")
	} else {
		var pgerr *pgconn.PgError
		if !errors.As(err, &pgerr) || pgerr.Code != "23503" {
			t.Fatalf("expected composite foreign-key violation, got %v", err)
		}
	}
	check(reader, []int32{3, 22}, keptCh, keptL)
	if _, err := reader.Exec(ctx, `INSERT INTO leaf VALUES (202,20,22)`); err != nil {
		t.Fatal("recovered composite FK refused the matching rekeyed parent", err)
	}
	check(reader, []int32{3, 22}, keptCh, []int32{201, 202, 301})
}

// TestReferenceImmediateRestart checks balances, transfer keys and prepared table creation across immediate shutdowns.
// A committed key still causes a deferred uniqueness failure at commit; a key left uncommitted can be reused.
// Prepared inserts remain invisible until explicitly resolved, and their commit and rollback survive another restart.
// A serializable reader whose snapshot predates that resolution retains its original view until its transaction ends.
// A deferred foreign-key failure at PREPARE leaves no prepared transaction or partial transfer. Reusing the same
// identifier after repairing the missing parent can prepare, survive restart, and publish both relations together.
// A restart during an uncommitted deletion must recover that committed pair and its deferred FK enforcement.
// A competing PREPARE cannot replace a recovered, unresolved transaction with the same GID. Once the GID
// has been resolved and the server restarted, neither resolution command can replay it.
// Releasing a savepoint keeps its deferred duplicate-key check at PREPARE. Rolling it back discards that check
// and its parent and child deletes; only the outer transfer survives preparation, resolution and restart.
// This is not a power failure or an upstream TAP result.
func TestReferenceImmediateRestart(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	dsn, restart := privatePostgres(t, ctx)
	cfg, err := oracleConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	cfg.RuntimeParams = map[string]string{"statement_timeout": "10s"}
	connect := func() *pgx.Conn {
		t.Helper()
		c, err := pgx.ConnectConfig(ctx, cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
			if err := c.Close(cleanup); err != nil {
				t.Error(err)
			}
		})
		return c
	}
	writer := connect()
	var durable bool
	if err := writer.QueryRow(ctx, `SELECT current_setting('server_version_num') = '180000'
		AND current_setting('fsync') = 'on' AND current_setting('synchronous_commit') = 'on'
		AND current_setting('full_page_writes') = 'on' AND current_setting('listen_addresses') = ''`).Scan(&durable); err != nil || !durable {
		t.Fatalf("durable PostgreSQL 18.0 settings: %t, %v", durable, err)
	}
	execSQL := func(sql string) {
		t.Helper()
		if _, err := writer.Exec(ctx, sql); err != nil {
			t.Fatal(err)
		}
	}
	check := func(c *pgx.Conn, a, b int, wantKeys ...int32) {
		t.Helper()
		var left, right int
		var keys []int32
		err := c.QueryRow(ctx, `SELECT (SELECT balance FROM debit), (SELECT balance FROM credit),
			ARRAY(SELECT id FROM transfers ORDER BY id)`).Scan(&left, &right, &keys)
		if err != nil || left != a || right != b || !slices.Equal(keys, wantKeys) {
			t.Fatalf("transfer state: got (%d,%d,%v), %v; want (%d,%d,%v)", left, right, keys, err, a, b, wantKeys)
		}
	}
	checkPrepared := func(c *pgx.Conn, want ...string) {
		t.Helper()
		var ids []string
		err := c.QueryRow(ctx, `SELECT ARRAY(SELECT gid FROM pg_prepared_xacts ORDER BY gid)`).Scan(&ids)
		if err != nil || !slices.Equal(ids, want) {
			t.Fatalf("prepared transactions: got %v, %v; want %v", ids, err, want)
		}
	}
	execSQL("CREATE TABLE debit(balance int); CREATE TABLE credit(balance int); INSERT INTO debit VALUES (100); INSERT INTO credit VALUES (0)")
	execSQL("CREATE TABLE transfers(id int PRIMARY KEY DEFERRABLE INITIALLY DEFERRED)")
	execSQL("CHECKPOINT")
	execSQL("BEGIN; UPDATE debit SET balance=60; UPDATE credit SET balance=40; INSERT INTO transfers VALUES (1); COMMIT")
	execSQL("BEGIN; INSERT INTO transfers VALUES (3); CREATE TABLE finish_detail(id int PRIMARY KEY); INSERT INTO finish_detail VALUES (3); PREPARE TRANSACTION 'finish'")
	execSQL("BEGIN; INSERT INTO transfers VALUES (4); CREATE TABLE undo_detail(id int PRIMARY KEY); INSERT INTO undo_detail VALUES (4); PREPARE TRANSACTION 'undo'")
	execSQL("BEGIN; UPDATE debit SET balance=20; UPDATE credit SET balance=80; INSERT INTO transfers VALUES (2)")
	check(writer, 20, 80, 1, 2)
	check(connect(), 60, 40, 1)
	restart()

	writer = connect()
	observer := connect()
	check(observer, 60, 40, 1)
	checkPrepared(observer, "finish", "undo")
	checkDetails := func(c *pgx.Conn, committed bool) {
		t.Helper()
		var finish, undo bool
		err := c.QueryRow(ctx, `SELECT to_regclass('public.finish_detail') IS NOT NULL, to_regclass('public.undo_detail') IS NOT NULL`).Scan(&finish, &undo)
		if err != nil || finish != committed || undo {
			t.Fatalf("prepared table visibility: finish=%t undo=%t err=%v; want %t false", finish, undo, err, committed)
		}
		if committed {
			var ids []int32
			if err := c.QueryRow(ctx, `SELECT ARRAY(SELECT id FROM public.finish_detail ORDER BY id)`).Scan(&ids); err != nil || !slices.Equal(ids, []int32{3}) {
				t.Fatalf("prepared table contents: got %v, %v; want [3]", ids, err)
			}
		}
	}
	checkDetails(observer, false)
	reader := connect()
	if _, err := reader.Exec(ctx, "BEGIN ISOLATION LEVEL SERIALIZABLE READ ONLY"); err != nil {
		t.Fatal(err)
	}
	check(reader, 60, 40, 1)
	execSQL("COMMIT PREPARED 'finish'")
	checkPrepared(observer, "undo")
	checkDetails(observer, true)
	check(observer, 60, 40, 1, 3)
	execSQL("ROLLBACK PREPARED 'undo'")
	checkPrepared(observer)
	checkDetails(observer, true)
	check(reader, 60, 40, 1)
	if _, err := reader.Exec(ctx, "COMMIT"); err != nil {
		t.Fatal(err)
	}
	check(reader, 60, 40, 1, 3)
	execSQL("BEGIN; UPDATE debit SET balance=50; UPDATE credit SET balance=50; INSERT INTO transfers VALUES (1)")
	check(writer, 50, 50, 1, 1, 3)
	_, err = writer.Exec(ctx, "COMMIT")
	if code, ok := pgErrorCode(err); !ok || code != "unique_violation" {
		t.Fatalf("expected deferred unique_violation at COMMIT, got %v", err)
	}
	check(observer, 60, 40, 1, 3)
	execSQL(`CREATE TABLE transfer_detail(id int PRIMARY KEY, parent_id int NOT NULL
		REFERENCES finish_detail(id) DEFERRABLE INITIALLY DEFERRED)`)
	checkRepair := func(c *pgx.Conn, committed bool) {
		t.Helper()
		var parents, children, references []int32
		err := c.QueryRow(ctx, `SELECT ARRAY(SELECT id FROM finish_detail ORDER BY id),
			ARRAY(SELECT id FROM transfer_detail ORDER BY id),
			ARRAY(SELECT parent_id FROM transfer_detail ORDER BY id)`).Scan(&parents, &children, &references)
		wantParents := []int32{3}
		var wantChildren, wantReferences []int32
		if committed {
			wantParents, wantChildren, wantReferences = []int32{3, 5}, []int32{17}, []int32{5}
		}
		if err != nil || !slices.Equal(parents, wantParents) || !slices.Equal(children, wantChildren) || !slices.Equal(references, wantReferences) {
			t.Fatalf("prepared FK state: got parents %v, children %v, references %v, err %v; want %v, %v, %v",
				parents, children, references, err, wantParents, wantChildren, wantReferences)
		}
	}
	execSQL("BEGIN; UPDATE debit SET balance=0; INSERT INTO transfer_detail VALUES (17,5)")
	_, err = writer.Exec(ctx, "PREPARE TRANSACTION 'repair'")
	if code, ok := pgErrorCode(err); !ok || code != "foreign_key_violation" {
		t.Fatalf("expected deferred foreign_key_violation at PREPARE, got %v", err)
	}
	checkPrepared(observer)
	check(observer, 60, 40, 1, 3)
	checkRepair(observer, false)
	execSQL("BEGIN; UPDATE debit SET balance=50; UPDATE credit SET balance=50; INSERT INTO transfers VALUES (2); COMMIT")
	check(observer, 50, 50, 1, 2, 3)
	execSQL("BEGIN; INSERT INTO transfer_detail VALUES (17,5); INSERT INTO finish_detail VALUES (5); PREPARE TRANSACTION 'repair'")
	checkPrepared(observer, "repair")
	checkRepair(observer, false)
	restart()
	observer = connect()
	check(observer, 50, 50, 1, 2, 3)
	checkPrepared(observer, "repair")
	checkDetails(observer, true)
	checkRepair(observer, false)
	writer = connect()
	execSQL("BEGIN; UPDATE debit SET balance=0; INSERT INTO transfers VALUES (9)")
	_, err = writer.Exec(ctx, "PREPARE TRANSACTION 'repair'")
	var pgerr *pgconn.PgError
	if !errors.As(err, &pgerr) || pgerr.Code != "42710" {
		t.Fatalf("expected duplicate_object for a recovered prepared GID, got %v", err)
	}
	checkPrepared(observer, "repair")
	check(observer, 50, 50, 1, 2, 3)
	checkRepair(observer, false)
	execSQL("COMMIT PREPARED 'repair'")
	checkPrepared(observer)
	checkRepair(observer, true)
	execSQL("BEGIN; DELETE FROM transfer_detail WHERE id=17; DELETE FROM finish_detail WHERE id=5")
	checkRepair(writer, false)
	checkRepair(observer, true)
	restart()
	observer, writer = connect(), connect()
	checkPrepared(observer)
	check(observer, 50, 50, 1, 2, 3)
	checkRepair(observer, true)
	for _, command := range []string{"COMMIT PREPARED 'repair'", "ROLLBACK PREPARED 'repair'"} {
		_, err := writer.Exec(ctx, command)
		if !errors.As(err, &pgerr) || pgerr.Code != "42704" {
			t.Fatalf("%s: expected undefined_object after durable resolution, got %v", command, err)
		}
		checkPrepared(observer)
		check(observer, 50, 50, 1, 2, 3)
		checkRepair(observer, true)
	}
	execSQL("BEGIN; DELETE FROM finish_detail WHERE id=5")
	_, err = writer.Exec(ctx, "COMMIT")
	if code, ok := pgErrorCode(err); !ok || code != "foreign_key_violation" {
		t.Fatalf("expected recovered deferred FK to refuse parent deletion at COMMIT, got %v", err)
	}
	checkRepair(observer, true)
	execSQL("BEGIN; UPDATE debit SET balance=40; UPDATE credit SET balance=60; INSERT INTO transfers VALUES (9); SAVEPOINT keep_pair")
	execSQL("INSERT INTO transfers VALUES (3); RELEASE SAVEPOINT keep_pair")
	check(writer, 40, 60, 1, 2, 3, 3, 9)
	_, err = writer.Exec(ctx, "PREPARE TRANSACTION 'savepoint_transfer'")
	if !errors.As(err, &pgerr) || pgerr.Code != "23505" || pgerr.ConstraintName != "transfers_pkey" {
		t.Fatalf("expected transfers_pkey to refuse PREPARE after RELEASE SAVEPOINT, got %v", err)
	}
	checkPrepared(observer)
	check(observer, 50, 50, 1, 2, 3)
	execSQL("BEGIN; UPDATE debit SET balance=40; UPDATE credit SET balance=60; INSERT INTO transfers VALUES (9); SAVEPOINT keep_pair")
	execSQL("INSERT INTO transfers VALUES (3); DELETE FROM transfer_detail WHERE id=17; DELETE FROM finish_detail WHERE id=5")
	checkRepair(writer, false)
	check(writer, 40, 60, 1, 2, 3, 3, 9)
	execSQL("ROLLBACK TO SAVEPOINT keep_pair")
	checkRepair(writer, true)
	check(writer, 40, 60, 1, 2, 3, 9)
	execSQL("PREPARE TRANSACTION 'savepoint_transfer'")
	restart()
	observer, writer = connect(), connect()
	checkPrepared(observer, "savepoint_transfer")
	check(observer, 50, 50, 1, 2, 3)
	checkRepair(observer, true)
	execSQL("COMMIT PREPARED 'savepoint_transfer'")
	checkPrepared(observer)
	check(observer, 40, 60, 1, 2, 3, 9)
	checkRepair(observer, true)
	restart()
	observer = connect()
	checkPrepared(observer)
	check(observer, 40, 60, 1, 2, 3, 9)
	checkRepair(observer, true)
}
