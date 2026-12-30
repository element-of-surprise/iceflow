//go:build iceflow_pg_restart

package main

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/gostdlib/base/context"
	"github.com/jackc/pgx/v5"
)

// TestReferenceInsertSelfConflict compares the pinned DO NOTHING and DO UPDATE transcripts at each original
// isolation level. A separate session checks all committed rows after each group and the final table removal.
func TestReferenceInsertSelfConflict(t *testing.T) {
	t.Parallel()
	const src = "src/test/regress/sql/insert_conflict.sql"
	const out = "src/test/regress/expected/insert_conflict.out"
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	owner := privateOwner(t, ctx)
	for _, test := range []struct {
		name        string
		sql, result sourceSpan
	}{
		{"Success: DO NOTHING keeps the first row at all three isolation levels",
			sourceSpan{src, 429, 443, "3c1253c482e2115e787c0e20cd839d90e7de0de2312e7d80ee89f1e44f939502"},
			sourceSpan{out, 712, 722, "d17f09d70093a75ae9367eda13ed348ab5a2ae64ad6930732a7d3a876fa808d0"}},
		{"Error: DO UPDATE refuses to affect a row twice at all three isolation levels",
			sourceSpan{src, 445, 457, "7da471acc5d342d9e031141d9ca84981053cb44cdd1781c09a2929bf946f7442"},
			sourceSpan{out, 723, 745, "807b7dad2056c5c75c45cc3240dbbc6a096f0496e3a72ef89dcca33ecd02252a"}},
	} {
		privateTranscript(t, ctx, owner.Config(), owner.Config().User, test.sql, test.result)
		var same bool
		if err := owner.QueryRow(ctx, `SELECT array_agg(ARRAY[f1,f2] ORDER BY f1) IS NOT DISTINCT FROM
			ARRAY[[1,1],[2,1],[3,1]] FROM selfconflict`).Scan(&same); err != nil || !same {
			t.Fatalf("%s: unexpected committed rows: %t, %v", test.name, same, err)
		}
	}
	const drop = "83a5ca638c34488fc621ca93e7b9a0aa266ba3024f88cca8a030da35486e130d"
	privateTranscript(t, ctx, owner.Config(), owner.Config().User, sourceSpan{src, 459, 459, drop}, sourceSpan{out, 746, 746, drop})
	var gone bool
	if err := owner.QueryRow(ctx, `SELECT to_regclass('public.selfconflict') IS NULL`).Scan(&gone); err != nil || !gone {
		t.Fatalf("self-conflict table survived teardown: gone=%t, err=%v", gone, err)
	}
}

// TestReferenceSchemaAuthorization runs the entire pinned schema-authorization transcript on a private cluster.
// A separate connection checks that neither the fixture role nor any named schema survived teardown.
func TestReferenceSchemaAuthorization(t *testing.T) {
	t.Parallel()
	const base = "src/test/regress/"
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	owner := privateOwner(t, ctx)
	privateTranscript(t, ctx, owner.Config(), owner.Config().User,
		sourceSpan{base + "sql/create_schema.sql", 1, 70, "a33cdfc52a49c5bf3cf168e6cb927aae3557507ddd8a4077dff7c481c4254492"},
		sourceSpan{base + "expected/create_schema.out", 1, 98, "688b0f8a8b59264aaf22e3ff8431666afca85d0f908a34e5d1bbe4985dadee7f"})
	var gone bool
	if err := owner.QueryRow(ctx, `SELECT to_regrole('regress_create_schema_role') IS NULL
		AND to_regnamespace('regress_create_schema_role') IS NULL AND to_regnamespace('regress_schema_1') IS NULL
		AND to_regnamespace('schema_not_existing') IS NULL`).Scan(&gone); err != nil || !gone {
		t.Fatalf("schema authorization fixture not clean: gone=%t, err=%v", gone, err)
	}
}

// TestReferenceGrantCascade replays the pinned delegated-grant transcript on a private cluster. The downstream
// login executes the same prepared read after a refused restrictive revocation and after the successful cascade.
func TestReferenceGrantCascade(t *testing.T) {
	t.Parallel()
	const src = "src/test/regress/sql/privileges.sql"
	const out = "src/test/regress/expected/privileges.out"
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	owner := privateOwner(t, ctx)
	if _, err := owner.Exec(ctx, `CREATE ROLE regress_priv_user1 LOGIN; CREATE ROLE regress_priv_user2 LOGIN;
		CREATE ROLE regress_priv_user3 LOGIN; CREATE ROLE regress_priv_group1;
		GRANT CREATE ON SCHEMA public TO regress_priv_user1`); err != nil {
		t.Fatal(err)
	}
	privateTranscript(t, ctx, owner.Config(), owner.Config().User,
		sourceSpan{src, 1146, 1165, "f519f159fa66f2b805b9080863e2bb2da47c907841f581c48ed3eb5f5d410f30"},
		sourceSpan{out, 1795, 1815, "f67f26b8f029f6a9abd158c697e72d15a1be254d1ab1295437341875af1ce413"})
	if _, err := owner.Exec(ctx, "INSERT INTO public.atest4 VALUES(42)"); err != nil {
		t.Fatal(err)
	}
	cfg := owner.Config()
	cfg.User = "regress_priv_user3"
	reader, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if err := reader.Close(cleanup); err != nil {
			t.Error(err)
		}
	}()
	q, err := reader.Prepare(ctx, "delegated_read", "SELECT a FROM public.atest4")
	if err != nil {
		t.Fatal(err)
	}
	var value int
	if err := reader.QueryRow(ctx, q.Name).Scan(&value); err != nil || value != 42 {
		t.Fatalf("read after refused revocation: %d, %v", value, err)
	}
	privateTranscript(t, ctx, owner.Config(), "regress_priv_user1",
		sourceSpan{src, 1166, 1170, "fd084f3d7d0b625af3b73a6daf4974c620161a02dd8bb6eb076e7d7c08be2016"},
		sourceSpan{out, 1816, 1834, "cc0373e27baea7219ca49ce4747af7af9a08e976ab7b4a4e7dbea223299bcd71"})
	err = reader.QueryRow(ctx, q.Name).Scan(&value)
	if code, ok := pgErrorCode(err); !ok || code != "insufficient_privilege" {
		t.Fatalf("delegated read after cascade: got %v, want insufficient_privilege", err)
	}
}

// TestReferenceTablePrivileges runs pinned table and column privilege excerpts as nonowners on one private cluster.
// The owner checks the committed rows around COPY and after the column-granted conflict updates.
// This tests neither Iceflow ACLs nor identity providers.
func TestReferenceTablePrivileges(t *testing.T) {
	t.Parallel()
	const base = "src/test/regress/"
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	owner := privateOwner(t, ctx)
	if _, err := owner.Exec(ctx, `CREATE ROLE regress_priv_user2 LOGIN NOSUPERUSER NOINHERIT;
		CREATE ROLE regress_priv_user3 LOGIN; CREATE ROLE regress_priv_user4 LOGIN;
		CREATE ROLE regress_priv_user6 LOGIN; CREATE ROLE regress_priv_user7 LOGIN;
		GRANT pg_read_all_data TO regress_priv_user6; GRANT pg_write_all_data TO regress_priv_user7;
		CREATE TABLE atest1 (a int, b text); CREATE TABLE atest2 (col1 varchar(10), col2 boolean);
		GRANT ALL ON atest1 TO regress_priv_user2; GRANT SELECT ON atest2 TO regress_priv_user2;
		GRANT SELECT ON atest1 TO regress_priv_user3, regress_priv_user4;
		GRANT UPDATE ON atest2 TO regress_priv_user3; GRANT INSERT ON atest2 TO regress_priv_user4`); err != nil {
		t.Fatal(err)
	}
	privateTranscript(t, ctx, owner.Config(), "regress_priv_user2",
		sourceSpan{base + "sql/privileges.sql", 241, 260, "b1022b2041fa9939ce08880e1d70d8caa920ecd84615c72560b91262cf7ec77d"},
		sourceSpan{base + "expected/privileges.out", 333, 381, "9ffc2e8f7a6af817aec224c2b432d610a89862892f34dd3ae7a31504d8f1c354"})
	privateTranscript(t, ctx, owner.Config(), "regress_priv_user6",
		sourceSpan{base + "sql/privileges.sql", 263, 265, "a5c112dbb2774f257fc186c646b47f19ce2a35b4f2ba0553f2d8fe6b1c9b755a"},
		sourceSpan{base + "expected/privileges.out", 383, 396, "d73d77d7c206d07afbd4c1904d26b38bbd7c1835542e833c519af7d6eb5014cb"})
	privateTranscript(t, ctx, owner.Config(), "regress_priv_user7",
		sourceSpan{base + "sql/privileges.sql", 268, 272, "a7e009ff3752719137a2f96f75515d6f6d4cc43e904940f4e5932597db61f83f"},
		sourceSpan{base + "expected/privileges.out", 398, 404, "fbbd57736f86f65a51298abde4c226e0d9f3562e3b9ebd4aba138e7edcd8d390"})
	privateTranscript(t, ctx, owner.Config(), "regress_priv_user3",
		sourceSpan{base + "sql/privileges.sql", 280, 302, "ea2deae09b29432dd96c5c6492d2ab863898ba969e0e2553accd2940dd04b57a"},
		sourceSpan{base + "expected/privileges.out", 413, 457, "2531dbf8935ab8b0bbb334029629b3e2ad90c8cf47d902b6cf0373d97ee65f45"})
	var same bool
	if err := owner.QueryRow(ctx, `SELECT count(*) = 2 AND count(*) FILTER (WHERE a=1 AND b='two') = 2
		AND NOT EXISTS (SELECT FROM atest2) FROM atest1`).Scan(&same); err != nil || !same {
		t.Fatalf("unexpected committed rows after denied writes: %t, %v", same, err)
	}
	privateTranscript(t, ctx, owner.Config(), "regress_priv_user4",
		sourceSpan{base + "sql/privileges.sql", 305, 308, "99acefce5d44d484f6514a0b43430937ed9ca7312b2e19c6243474e527d9a37b"},
		sourceSpan{base + "expected/privileges.out", 459, 466, "e5467bf5ce68a45b608203eb76b1ba1856c8f5b3a3a736d6db3f68a6ff26aafa"})
	if err := owner.QueryRow(ctx, `SELECT count(*) = 1 AND count(*) FILTER (WHERE col1='bar' AND col2) = 1
		FROM atest2`).Scan(&same); err != nil || !same {
		t.Fatalf("unexpected committed COPY rows: %t, %v", same, err)
	}
	checkColumnPrivileges(t, ctx, owner)
}

// checkColumnPrivileges runs the column-grant excerpts against the preceding table fixture and observes the
// committed conflict row before and after the writer gains permission to read the arbiter column.
func checkColumnPrivileges(t *testing.T, ctx context.Context, owner *pgx.Conn) {
	t.Helper()
	const base = "src/test/regress/"
	if _, err := owner.Exec(ctx, `CREATE TABLE atest5 (one int, two int UNIQUE, three int, four int UNIQUE);
		INSERT INTO atest5 VALUES (1,2,3);
		GRANT SELECT (one), INSERT (two), UPDATE (three) ON atest5 TO regress_priv_user4`); err != nil {
		t.Fatal(err)
	}
	privateTranscript(t, ctx, owner.Config(), "regress_priv_user4",
		sourceSpan{base + "sql/privileges.sql", 492, 529, "e1f6f3cd870090b82208ad24ebd37211c40f6dc4098f93fdbd3b9bd11834b6a9"},
		sourceSpan{base + "expected/privileges.out", 763, 873, "c0a199b6a7696de934234e611bb5aca73fb21dbe61c575a62559fbfb37ed25de"})
	if _, err := owner.Exec(ctx, `GRANT SELECT (two) ON atest5 TO regress_priv_user4`); err != nil {
		t.Fatal(err)
	}
	privateTranscript(t, ctx, owner.Config(), "regress_priv_user4",
		sourceSpan{base + "sql/privileges.sql", 543, 570, "70b028c05374358be883f3b9a9f6d00b1bbb8e61143a54d340491dc73d937325"},
		sourceSpan{base + "expected/privileges.out", 887, 926, "50efecc6b1f890266526225ed82469f1be34ad697570c5c69c0bbd87301d55b0"})
	var same bool
	if err := owner.QueryRow(ctx, `SELECT array_agg(ARRAY[one,two,three,four] ORDER BY two) IS NOT DISTINCT FROM
		ARRAY[[NULL,1,10,NULL],[1,2,10,NULL],[NULL,3,10,NULL],[NULL,6,NULL,NULL]] FROM atest5`).Scan(&same); err != nil || !same {
		t.Fatalf("unexpected committed rows after column-granted writes: %t, %v", same, err)
	}
	for _, step := range []struct {
		grant    string
		src, out sourceSpan
		want     *int32
	}{
		{"GRANT INSERT (four) ON atest5 TO regress_priv_user4",
			sourceSpan{base + "sql/privileges.sql", 576, 578, "5b8332efcc6ed88f3c30b3f9ad6570d3217f1dd6adf5e38df0b5189b5efe97cc"},
			sourceSpan{base + "expected/privileges.out", 930, 934, "6bcabba25ae495ad41ecc558a7328fd07902e30278f543bc9611f67bae44e6bb"}, nil},
		{"GRANT SELECT (four) ON atest5 TO regress_priv_user4",
			sourceSpan{base + "sql/privileges.sql", 584, 585, "062e076b3f79f52b5a5de7de03154508b2a67184b25c3f15d690f3698188066e"},
			sourceSpan{base + "expected/privileges.out", 938, 939, "062e076b3f79f52b5a5de7de03154508b2a67184b25c3f15d690f3698188066e"}, new(int32(3))},
	} {
		if _, err := owner.Exec(ctx, step.grant); err != nil {
			t.Fatal(err)
		}
		privateTranscript(t, ctx, owner.Config(), "regress_priv_user4", step.src, step.out)
		if err := owner.QueryRow(ctx, `SELECT three IS NOT DISTINCT FROM $1::integer FROM atest5 WHERE four=4`, step.want).Scan(&same); err != nil || !same {
			t.Fatalf("wrong conflict row after %s: %t, %v", step.grant, same, err)
		}
	}
}

// TestReferenceMergePrivileges replays the pinned MERGE grants and role switches verbatim on a private cluster.
// The final upstream DELETE runs as the table owner. A separate local comparison runs it as the grantee
// before and after granting SELECT on the target predicate, then reuses the successful prepared statement after
// revocation. An independent observer checks the committed rows.
func TestReferenceMergePrivileges(t *testing.T) {
	t.Parallel()
	const base = "src/test/regress/"
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	owner := privateOwner(t, ctx)
	if _, err := owner.Exec(ctx, `CREATE ROLE regress_priv_user1 NOSUPERUSER;
		CREATE ROLE regress_priv_user4 NOSUPERUSER; GRANT CREATE ON SCHEMA public TO regress_priv_user1`); err != nil {
		t.Fatal(err)
	}
	privateTranscript(t, ctx, owner.Config(), owner.Config().User,
		sourceSpan{base + "sql/privileges.sql", 597, 703, "79ab62fd80be62a562852d1043fc2910eafb2c6e4ac7c9445eef2ac9b29ad1d4"},
		sourceSpan{base + "expected/privileges.out", 954, 1051, "d80ba512dcb57111685128dbbcbdc00c61664b725394ebe39e55c48147f355c0"})
	var unchanged bool
	const originalRows = `SELECT
		(SELECT array_agg(ARRAY[a::text,b] ORDER BY a) FROM mtarget) = ARRAY[['1','init1'],['2','init2']]
		AND (SELECT array_agg(ARRAY[a::text,b] ORDER BY a) FROM msource) = ARRAY[['1','source1'],['2','source2'],['3','source3']]`
	if err := owner.QueryRow(ctx, originalRows).Scan(&unchanged); err != nil || !unchanged {
		t.Fatalf("committed tables differ after MERGE refusals and rollbacks: %t, %v", unchanged, err)
	}
	grantee, err := pgx.ConnectConfig(ctx, owner.Config())
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if err := grantee.Close(closeCtx); err != nil {
			t.Error(err)
		}
	}()
	if _, err := grantee.Exec(ctx, "SET SESSION AUTHORIZATION regress_priv_user4"); err != nil {
		t.Fatal(err)
	}
	const remove = `MERGE INTO mtarget t USING msource s ON t.a = s.a
		WHEN MATCHED AND t.b IS NOT NULL THEN DELETE`
	_, err = grantee.Exec(ctx, remove)
	if code, ok := pgErrorCode(err); !ok || code != "insufficient_privilege" {
		t.Fatalf("MERGE with DELETE but without predicate SELECT: got %v, want insufficient_privilege", err)
	}
	if _, err := owner.Exec(ctx, "GRANT SELECT (b) ON mtarget TO regress_priv_user4"); err != nil {
		t.Fatal(err)
	}
	statement, err := grantee.Prepare(ctx, "conditional_delete", remove)
	if err != nil {
		t.Fatal(err)
	}
	tag, err := grantee.Exec(ctx, statement.Name)
	if err != nil || tag.RowsAffected() != 2 {
		t.Fatalf("MERGE after predicate SELECT grant: got %v, %v; want two deleted rows", tag, err)
	}
	if err := owner.QueryRow(ctx, `SELECT NOT EXISTS (SELECT FROM mtarget)
		AND (SELECT array_agg(ARRAY[a::text,b] ORDER BY a) FROM msource) = ARRAY[['1','source1'],['2','source2'],['3','source3']]`).Scan(&unchanged); err != nil || !unchanged {
		t.Fatalf("unexpected committed tables after grantee DELETE: %t, %v", unchanged, err)
	}
	if _, err := owner.Exec(ctx, `INSERT INTO mtarget VALUES (1,'init1'),(2,'init2');
		REVOKE SELECT (b) ON mtarget FROM regress_priv_user4`); err != nil {
		t.Fatal(err)
	}
	_, err = grantee.Exec(ctx, statement.Name)
	if code, ok := pgErrorCode(err); !ok || code != "insufficient_privilege" {
		t.Fatalf("prepared MERGE after predicate SELECT revocation: got %v, want insufficient_privilege", err)
	}
	if err := owner.QueryRow(ctx, originalRows).Scan(&unchanged); err != nil || !unchanged {
		t.Fatalf("revoked prepared MERGE changed committed rows: %t, %v", unchanged, err)
	}
}

// TestReferenceNamespaces compares the namespace transcript and the temporary search path transcript, including
// table, function and domain resolution. An independent connection checks which permanent objects survive.
func TestReferenceNamespaces(t *testing.T) {
	t.Parallel()
	const base = "src/test/regress/"
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	owner := privateOwner(t, ctx)
	privateTranscript(t, ctx, owner.Config(), owner.Config().User,
		sourceSpan{base + "sql/namespace.sql", 1, 100, "92dd359eb0fce0d4208210d8d3ceb65476d31ffd1f18152612a117fb86285669"},
		sourceSpan{base + "expected/namespace.out", 1, 160, "0c2405ff82b6b11b5149295956a0b8b9c6e45b7091e60d9aea958975b891edc0"})
	var remaining int
	err := owner.QueryRow(ctx, `SELECT count(*) FROM pg_catalog.pg_namespace WHERE nspname IN
		('test_ns_schema_1', 'test_ns_schema_2', 'test_ns_schema_renamed', 'test_maint_search_path')`).Scan(&remaining)
	if err != nil || remaining != 0 {
		t.Fatalf("namespace teardown: %d fixture schemas remain: %v", remaining, err)
	}
	privateTranscript(t, ctx, owner.Config(), owner.Config().User,
		sourceSpan{base + "sql/temp.sql", 141, 183, "b8c750be8f370ffef4ccb12411575c80946e07bebf5f31527822eec1a7dc4457"},
		sourceSpan{base + "expected/temp.out", 166, 238, "4ba04c31d4f56d0375bc33a03654d092de283f3d8a68f0d043dedf5dc7e6282f"})
	var tableAbsent bool
	var resolved string
	err = owner.QueryRow(ctx, `SELECT to_regclass('public.whereami') IS NULL, public.whoami()`).Scan(&tableAbsent, &resolved)
	if err != nil || !tableAbsent || resolved != "public" {
		t.Fatalf("after temporary search path session: public table absent=%t, public function returned %q: %v", tableAbsent, resolved, err)
	}
}

// TestReferenceTruncate compares the entire native TRUNCATE regression transcript on a private server, including
// trigger timing, transactional identity restart, inheritance and partition cascades. Before teardown an independent
// connection checks which leaves own the surviving rows and whether the referencing tree is empty.
func TestReferenceTruncate(t *testing.T) {
	t.Parallel()
	const base = "src/test/regress/"
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	owner := privateOwner(t, ctx)
	privateTranscript(t, ctx, owner.Config(), owner.Config().User,
		sourceSpan{base + "sql/truncate.sql", 1, 328, "1649fa4433b9dd426064c5d03a540462b5b18617b901e0b29fcd7078e113d4d7"},
		sourceSpan{base + "expected/truncate.out", 1, 593, "3026ec6b010bf548d285b79963e6ebac4231255bb7e9316bd2e32ab686fb7808"})
	var values, leaves, empty bool
	err := owner.QueryRow(ctx, `SELECT array_agg(a ORDER BY a) = ARRAY[15,20,25],
		array_agg(tableoid ORDER BY a) = ARRAY['trunc_a22'::regclass::oid,'trunc_a3'::regclass::oid,'trunc_a3'::regclass::oid],
		NOT EXISTS (SELECT FROM ref_c) FROM trunc_a`).Scan(&values, &leaves, &empty)
	if err != nil || !values || !leaves || !empty {
		t.Fatalf("committed partition cascade: rows match=%t leaves match=%t referencing tree empty=%t: %v", values, leaves, empty, err)
	}
	const dropHash = "9a0f0c57d1758f4366547d4bff1723cac13b2d4ad70329ad84e0f05029cde210"
	privateTranscript(t, ctx, owner.Config(), owner.Config().User,
		sourceSpan{base + "sql/truncate.sql", 329, 329, dropHash}, sourceSpan{base + "expected/truncate.out", 594, 594, dropHash})
}

// TestReferenceCopyDML compares the complete COPY mutation transcript at autocommit boundaries. An independent
// connection checks the five committed rows after the rewrite refusals and after the triggered mutations.
func TestReferenceCopyDML(t *testing.T) {
	t.Parallel()
	const src = "src/test/regress/sql/copydml.sql"
	const out = "src/test/regress/expected/copydml.out"
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	owner := privateOwner(t, ctx)
	for _, test := range []struct{ sql, expected sourceSpan }{
		{sourceSpan{src, 1, 72, "2107f7cd266a1d5516180de89606df6286d268d03dd8ec9e93216c5bd9069253"},
			sourceSpan{out, 1, 86, "f444c9d70dda9290483deabc454c5c846ef7dc1c1a914f1570ce52bb2b5834fa"}},
		{sourceSpan{src, 73, 93, "e965614a965276c8e0a22dab102736ac505094abb1f2f50b6bf6ddb062b44f96"},
			sourceSpan{out, 87, 114, "06cb64b3bd8939745df4215663556b0810a841a138f65f23d22296eff02dda69"}},
	} {
		privateTranscript(t, ctx, owner.Config(), owner.Config().User, test.sql, test.expected)
		var same bool
		if err := owner.QueryRow(ctx, `SELECT array_agg(id ORDER BY id) = ARRAY[1,2,3,4,5]
			AND array_agg(t ORDER BY id) = ARRAY['a','b','c','d','e'] FROM copydml_test`).Scan(&same); err != nil || !same {
			t.Fatalf("after source line %d: unexpected committed rows: %v", test.sql.Last, err)
		}
	}
	privateTranscript(t, ctx, owner.Config(), owner.Config().User,
		sourceSpan{src, 94, 95, "cb2fd21fe8890f3201c194a7d6bda4b037bd638f46ec337f14cc0e6c2ee2039e"},
		sourceSpan{out, 115, 116, "cb2fd21fe8890f3201c194a7d6bda4b037bd638f46ec337f14cc0e6c2ee2039e"})
	var gone bool
	if err := owner.QueryRow(ctx, `SELECT to_regclass('copydml_test') IS NULL AND to_regprocedure('qqq_trig()') IS NULL`).
		Scan(&gone); err != nil || !gone {
		t.Fatalf("COPY fixture teardown: objects absent=%t: %v", gone, err)
	}
}

// TestReferenceDictionaryFixtures compares the complete PostgreSQL text-search dictionary transcript, then checks
// from another session that the final configuration drop committed without removing the retained configurations.
func TestReferenceDictionaryFixtures(t *testing.T) {
	t.Parallel()
	const base = "src/test/regress/"
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	owner := privateOwner(t, ctx)
	privateTranscript(t, ctx, owner.Config(), owner.Config().User,
		sourceSpan{base + "sql/tsdicts.sql", 1, 283, "20c4cf49aa43976d2722d923851155f9937aac074cbe457b676653ad7c9c2dd2"},
		sourceSpan{base + "expected/tsdicts.out", 1, 723, "965d3370082fe2135f02a7c53b307147aaaa68f96e689c00a940bf222ed51ccb"})
	var retained, dropped int
	err := owner.QueryRow(ctx, `SELECT count(*) FILTER (WHERE cfgname IN ('ispell_tst','hunspell_tst','synonym_tst','thesaurus_tst')),
		count(*) FILTER (WHERE cfgname = 'dummy_tst') FROM pg_ts_config WHERE cfgnamespace = 'public'::regnamespace`).Scan(&retained, &dropped)
	if err != nil || retained != 4 || dropped != 0 {
		t.Fatalf("committed text-search configurations: retained=%d dropped-name matches=%d: %v", retained, dropped, err)
	}
}

// TestReferenceTypedTables compares the complete native typed-table transcript, including psql descriptions,
// dependency drops and implicit casts. A separate connection checks the committed row and the three final type bindings.
func TestReferenceTypedTables(t *testing.T) {
	t.Parallel()
	const base = "src/test/regress/"
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	owner := privateOwner(t, ctx)
	privateTranscript(t, ctx, owner.Config(), owner.Config().User,
		sourceSpan{base + "sql/typed_table.sql", 1, 79, "aa38139da27bd6975873c070aab2ed6e173c1e0c1b9325dddd13b47c096af330"},
		sourceSpan{base + "expected/typed_table.out", 1, 142, "1c311fd98119f4a76a10c50ba90a9d55f63962311cccb4758a6f3e003ade0e59"})
	var rows, matches, bindings int
	if err := owner.QueryRow(ctx, `SELECT count(*), count(*) FILTER (WHERE id=1 AND name='test' AND namelen(persons)=4),
		(SELECT count(*) FROM pg_class WHERE oid IN ('persons'::regclass, 'persons2'::regclass, 'persons3'::regclass)
		 AND reloftype='person_type'::regtype) FROM persons`).Scan(&rows, &matches, &bindings); err != nil || rows != 1 || matches != 1 || bindings != 3 {
		t.Fatalf("committed rows=%d matching=%d typed tables=%d: %v", rows, matches, bindings, err)
	}
}

// TestReferenceGroupDependencies replays the complete PostgreSQL functional-dependency transcript in one session,
// including rejected constraint drops under dependent views and prepared-plan invalidation after a successful drop.
func TestReferenceGroupDependencies(t *testing.T) {
	t.Parallel()
	const base = "src/test/regress/"
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	owner := privateOwner(t, ctx)
	privateTranscript(t, ctx, owner.Config(), owner.Config().User,
		sourceSpan{base + "sql/functional_deps.sql", 1, 210, "343b5a7f02d4beb3748c57a85ad2875e07c73e039def8d60bf423797f046ff97"},
		sourceSpan{base + "expected/functional_deps.out", 1, 232, "17ac662c34dd24c3208fbec08dfe15e049f05b582798e296852b06d7f218cb21"})
}

// TestReferenceIndexVisibility compares both complete upstream transcripts: repeated rolled-back inserts under
// index scans, and bitmap AND/OR counts around VACUUM FREEZE. A separate connection checks teardown after each.
func TestReferenceIndexVisibility(t *testing.T) {
	t.Parallel()
	const base = "src/test/regress/"
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	owner := privateOwner(t, ctx)
	for _, test := range []struct {
		objects  []string
		src, out sourceSpan
	}{
		{[]string{"clean_aborted_self", "clean_aborted_self_key"},
			sourceSpan{base + "sql/mvcc.sql", 1, 44, "54c43f7ff36236c6dbb583dfc1aed628bdba130826f91e7f113b6d8707803e6e"},
			sourceSpan{base + "expected/mvcc.out", 1, 42, "cd1e66c00b5a42744af4ea16f25a2d0b524caa72cb7d3f16ee836ade031ab48e"}},
		{[]string{"bmscantest", "i_bmtest_a", "i_bmtest_b"},
			sourceSpan{base + "sql/bitmapops.sql", 1, 47, "1e8618e4457209bccae235bb49c55db101ce143adbc16a32d44341aa78df0b9c"},
			sourceSpan{base + "expected/bitmapops.out", 1, 48, "6e4166f6767d3271432473275d4cf4c37eae53479c5026344e60228d578b1c01"}},
	} {
		privateTranscript(t, ctx, owner.Config(), owner.Config().User, test.src, test.out)
		for _, name := range test.objects {
			var gone bool
			if err := owner.QueryRow(ctx, "SELECT to_regclass($1) IS NULL", name).Scan(&gone); err != nil || !gone {
				t.Fatalf("%s: checking absence of %s after teardown: %v", test.src.Path, name, err)
			}
		}
	}
}

// TestReferenceCommandVisibility keeps the temporary table, cursor, savepoints and row locks in the same native
// PostgreSQL session. A second session observes the persistent account after the outer rollback and before teardown.
func TestReferenceCommandVisibility(t *testing.T) {
	t.Parallel()
	const src = "src/test/regress/sql/combocid.sql"
	const out = "src/test/regress/expected/combocid.out"
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	owner := privateOwner(t, ctx)
	privateTranscript(t, ctx, owner.Config(), owner.Config().User,
		sourceSpan{src, 1, 110, "5a9a68486652270c4c6d46111871831aec27423e5d3b94f051877db9ac80f6f3"},
		sourceSpan{out, 1, 168, "e06fc4dd7a720b0477952fe225d2cbbd84acb1ad76b1e3e3cc4d710ba0fa489c"})
	var restored bool
	if err := owner.QueryRow(ctx, `SELECT count(*)=1 AND count(*) FILTER (WHERE id=1 AND balance=0)=1 FROM testcase`).
		Scan(&restored); err != nil || !restored {
		t.Fatalf("committed account after outer rollback: restored=%t, err=%v", restored, err)
	}
	const drop = "9ee11c6a75846f866e641cc6b8749f27bc4c6af9fb452623fb0a1aa9a9d820dc"
	privateTranscript(t, ctx, owner.Config(), owner.Config().User, sourceSpan{src, 111, 111, drop}, sourceSpan{out, 169, 169, drop})
}

// TestReferenceVacuumIndexes replays the pinned parallel VACUUM transcript, including both index-size controls.
// A different connection checks every reinserted key and the three retained index registrations, not worker activity.
func TestReferenceVacuumIndexes(t *testing.T) {
	t.Parallel()
	const base = "src/test/regress/"
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	owner := privateOwner(t, ctx)
	privateTranscript(t, ctx, owner.Config(), owner.Config().User,
		sourceSpan{base + "sql/vacuum_parallel.sql", 1, 46, "232aae372722a292c674bcb1f2232aba3f57be7f67807462157cd02c17b1440c"},
		sourceSpan{base + "expected/vacuum_parallel.out", 1, 49, "3ce0b7e1a43557bb832df55b4cbb98ffb3753beea2ba905cf49943368c626f65"})
	var rows, indexes bool
	if err := owner.QueryRow(ctx, `SELECT
		(SELECT count(*)=10000 AND count(DISTINCT a)=10000 AND min(a)=1 AND max(a)=10000 FROM parallel_vacuum_table),
		(SELECT count(*)=3 AND bool_and(indisvalid AND indisready AND indislive) FROM pg_index
			WHERE indrelid='parallel_vacuum_table'::regclass AND indexrelid IN
			('regular_sized_index'::regclass,'typically_sized_index'::regclass,'vacuum_in_leader_small_index'::regclass))`).
		Scan(&rows, &indexes); err != nil || !rows || !indexes {
		t.Fatalf("unexpected state after VACUUM and reinsertion: rows=%t indexes=%t err=%v", rows, indexes, err)
	}
}

// TestReferenceTimeZoneView compares the full TIMETZ transcript, including the view's definition and rows under
// transaction-local UTC. A separate observer checks that rollback removed the view but kept the base offsets.
func TestReferenceTimeZoneView(t *testing.T) {
	t.Parallel()
	const base = "src/test/regress/"
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	owner := privateOwner(t, ctx)
	if _, err := owner.Exec(ctx, "ALTER DATABASE postgres SET intervalstyle = 'postgres_verbose'"); err != nil {
		t.Fatal(err)
	}
	privateTranscript(t, ctx, owner.Config(), owner.Config().User,
		sourceSpan{base + "sql/timetz.sql", 1, 108, "35b80fe866e9eff0ff23f4d100fddbfa5d52db0c54d705fb5e5160f004f4292d"},
		sourceSpan{base + "expected/timetz.out", 1, 328, "08f0aa98270b120a459af4940cee0f8ed4e64f86c79327b641f831d62e87c860"})
	var same bool
	if err := owner.QueryRow(ctx, `SELECT to_regclass('public.timetz_local_view') IS NULL AND count(*) = 12
		AND count(*) FILTER (WHERE f1::text = '15:36:39-04') = 1
		AND count(*) FILTER (WHERE f1::text = '15:36:39-05') = 1 FROM public.timetz_tbl`).Scan(&same); err != nil || !same {
		t.Fatalf("unexpected committed TIMETZ table or view after rollback: %t, %v", same, err)
	}
}

// TestReferenceTimestampInputs compares the upstream input and calendar cases through the first complete table scan.
// A separate observer checks both committed inventories, including rounding, infinities, BC and AD dates and leap day.
func TestReferenceTimestampInputs(t *testing.T) {
	t.Parallel()
	const base = "src/test/regress/"
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	owner := privateOwner(t, ctx)
	privateTranscript(t, ctx, owner.Config(), owner.Config().User,
		sourceSpan{base + "sql/timestamp.sql", 1, 104, "72c3a7f86f511a7762e69d96ebbe53d0f0d7cbd4a392b46a32177d991a03a1ce"},
		sourceSpan{base + "expected/timestamp.out", 1, 158, "931af26dcf67f7cc4673cadf1e833a14afcbfc3ae5ec9ab08e3071ea9f8c1c35"})
	var same bool
	if err := owner.QueryRow(ctx, `SELECT count(*) = 34 AND count(*) FILTER (WHERE NOT isfinite(d1)) = 2
		AND count(*) FILTER (WHERE d1 = timestamp '1997-02-10 17:32:02') = 1 FROM timestamp_tbl`).Scan(&same); err != nil || !same {
		t.Fatalf("unexpected committed rows after refused timestamp: %t, %v", same, err)
	}
	privateTranscript(t, ctx, owner.Config(), owner.Config().User,
		sourceSpan{base + "sql/timestamp.sql", 105, 147, "fa7122a7bacb763e6989ce447a14fec9ef140ef59fa44dcbfb0cab107cd856f8"},
		sourceSpan{base + "expected/timestamp.out", 159, 273, "2f4cdb2e011f88ae8784df9520c82151558661af2883fb2b3c02b5370045bde8"})
	if err := owner.QueryRow(ctx, `SELECT count(*) = 65
		AND count(*) FILTER (WHERE d1 = timestamp '0097-02-16 17:32:01 BC') = 1
		AND count(*) FILTER (WHERE d1 = timestamp '0097-02-16 17:32:01 AD') = 1
		AND count(*) FILTER (WHERE d1 = timestamp '1996-02-29 17:32:01') = 1
		FROM timestamp_tbl`).Scan(&same); err != nil || !same {
		t.Fatalf("unexpected committed calendar timestamps after range refusals: %t, %v", same, err)
	}
}

// TestReferenceTimestampZoneInputs compares the pinned instant-input transcript through both timestamp range limits.
// The observer checks the committed row count, winter and summer New York instants and the accepted leap day.
func TestReferenceTimestampZoneInputs(t *testing.T) {
	t.Parallel()
	const base = "src/test/regress/"
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	owner := privateOwner(t, ctx)
	privateTranscript(t, ctx, owner.Config(), owner.Config().User,
		sourceSpan{base + "sql/timestamptz.sql", 1, 196, "4b14c1d04c1616d4b6541c71bf9a40333c60d3eedbfacdfdc27c4bc4bec30015"},
		sourceSpan{base + "expected/timestamptz.out", 1, 459, "c9ab69476daf35513c482fee8fa41f90735467f43a0dfa90a4a9138d3dcfd0d3"})
	var same bool
	if err := owner.QueryRow(ctx, `SELECT count(*) = 66
		AND count(*) FILTER (WHERE d1 = timestamptz '1996-03-01 01:32:01+00') = 1
		AND count(*) FILTER (WHERE d1 = timestamptz '1997-02-10 22:32:01+00') = 1
		AND count(*) FILTER (WHERE d1 = timestamptz '1997-07-10 21:32:01+00') = 1
		FROM timestamptz_tbl`).Scan(&same); err != nil || !same {
		t.Fatalf("unexpected committed instants after refused zone: %t, %v", same, err)
	}
}

// privateOwner opens an observer on a fresh socket-only cluster and closes it before cluster teardown.
func privateOwner(t *testing.T, ctx context.Context) *pgx.Conn {
	t.Helper()
	dsn, _ := privatePostgres(t, ctx)
	cfg, err := oracleConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	owner, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if err := owner.Close(cleanup); err != nil {
			t.Error(err)
		}
	})
	return owner
}

// privateTranscript runs the verified excerpt with pg_regress's psql table-display settings and compares exact bytes.
func privateTranscript(t *testing.T, ctx context.Context, cfg *pgx.ConnConfig, role string, src, expected sourceSpan) {
	t.Helper()
	const cache = ".cache/upstream"
	lock, err := readJSON[corpusLock]("upstream.lock.json")
	if err != nil {
		t.Fatal(err)
	}
	if err := verifyCorpus(ctx, cache, lock); err != nil {
		t.Fatal(err)
	}
	sql, err := spanBytes(ctx, cache, src)
	if err != nil {
		t.Fatal(err)
	}
	want, err := spanBytes(ctx, cache, expected)
	if err != nil {
		t.Fatal(err)
	}
	psql := filepath.Join(os.Getenv("ICEFLOW_TEST_PG_BIN"), "psql")
	cmd := exec.CommandContext(ctx, psql, "-X", "-a", "-q", "-w", "-h", cfg.Host, "-p", strconv.Itoa(int(cfg.Port)),
		"-d", cfg.Database, "-U", role, "-v", "HIDE_TABLEAM=on", "-v", "HIDE_TOAST_COMPRESSION=on")
	cmd.Env = []string{"LC_ALL=C", "PGCLIENTENCODING=UTF8", "PGTZ=America/Los_Angeles", "PGDATESTYLE=Postgres, MDY"}
	cmd.Stdin = bytes.NewReader(sql)
	got, err := cmd.CombinedOutput()
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("%s: transcript differs from pinned output: %v\n%s", src.Path, err, got)
	}
}
