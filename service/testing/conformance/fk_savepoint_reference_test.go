//go:build iceflow_pg_restart

package main

import (
	"slices"
	"testing"
	"time"

	"github.com/gostdlib/base/context"
)

// TestReferenceForeignEnforcement checks the native FK enforcement and MATCH FULL transcripts. An independent
// session observes the parent and child rows and enforcement flag after failed validation and after repair.
func TestReferenceForeignEnforcement(t *testing.T) {
	t.Parallel()
	const src = "src/test/regress/sql/foreign_key.sql"
	const out = "src/test/regress/expected/foreign_key.out"
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	owner := privateOwner(t, ctx)
	for _, test := range []struct {
		name        string
		sql, result sourceSpan
		enforced    bool
	}{
		{"Error: existing orphans prevent enforcement",
			sourceSpan{src, 1, 23, "632f69c9fdd1fd554c7dd0cce5adeabfaf30f5ec6c21c5ddf9d9979c2304d4ff"},
			sourceSpan{out, 1, 27, "e430108c5b381b40edc97589805ec5e3263cd9248797d8f8aae9109ee65ea6a6"}, false},
		{"Success: repaired parent keys permit enforcement and subsequent orphans are refused",
			sourceSpan{src, 25, 32, "d74d2679ba7ac3ad8c297b1fca33aa26365db893ac1de1e745db12085fb32436"},
			sourceSpan{out, 28, 36, "22ddceaaba776368bf42eb1a9e913f802c77bea9de8951e1b7d70e8ed127bcce"}, true},
	} {
		privateTranscript(t, ctx, owner.Config(), owner.Config().User, test.sql, test.result)
		var same bool
		if err := owner.QueryRow(ctx, `SELECT conenforced = $1 AND
			ARRAY(SELECT ptest1 FROM pktable ORDER BY ptest1) = CASE WHEN $1 THEN ARRAY[1,2] ELSE ARRAY[]::int[] END AND
			ARRAY(SELECT ARRAY[ftest1,ftest2] FROM fktable ORDER BY ftest1) = ARRAY[[1,2],[2,3]]
			FROM pg_constraint WHERE conrelid='fktable'::regclass AND conname='fktable_ftest1_fkey'`, test.enforced).Scan(&same); err != nil || !same {
			t.Fatalf("%s: wrong committed keys or enforcement state: %t, %v", test.name, same, err)
		}
	}
	privateTranscript(t, ctx, owner.Config(), owner.Config().User,
		sourceSpan{src, 34, 278, "0280b06e686d52d9bfb8fd0fbd7b7f6dbdb7f849846d51dd4959c27b435f1e4f"},
		sourceSpan{out, 37, 420, "7bf59f40d152342804b296edd7c1f95ed7708d6249dce65ee6830df6e772f66b"})
	var gone bool
	if err := owner.QueryRow(ctx, `SELECT to_regclass('pktable') IS NULL AND to_regclass('fktable') IS NULL`).Scan(&gone); err != nil || !gone {
		t.Fatalf("foreign enforcement fixture survived teardown: %t, %v", gone, err)
	}
}

// TestReferenceForeignAttachment checks validation of a composite foreign key during partition attachment.
// An independent connection checks the proposed child's rows, inheritance link and constraint after refusal and repair.
func TestReferenceForeignAttachment(t *testing.T) {
	t.Parallel()
	const src = "src/test/regress/sql/foreign_key.sql"
	const out = "src/test/regress/expected/foreign_key.out"
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	owner := privateOwner(t, ctx)
	for _, test := range []struct {
		name        string
		sql, result sourceSpan
		attached    bool
	}{
		{"Error: existing orphan prevents attachment",
			sourceSpan{src, 1339, 1366, "5b702d9dbb12d54f57ee8c3317aef5e16f89a7f238beb2b1a6ebed0fa2aca702"},
			sourceSpan{out, 1829, 1864, "5a0f6f1224b6f63dc41b5a83f69d660f5796492bd70dc49dfa3ac9cd5c988cf9"}, false},
		{"Success: removing the orphan permits validated attachment",
			sourceSpan{src, 1368, 1388, "fd9295515eb6f2935897525b3412df70a96aed2cf18302fd00024f91cf32ae4b"},
			sourceSpan{out, 1865, 1896, "e6d25fdaa7bb2ba6a0c3c64338cdfadbadc0e956eb106f8572b20b35bd5d3c44"}, true},
	} {
		privateTranscript(t, ctx, owner.Config(), owner.Config().User, test.sql, test.result)
		var attached, valid, linked, rows bool
		err := owner.QueryRow(ctx, `SELECT EXISTS (SELECT FROM pg_catalog.pg_inherits
			WHERE inhrelid='fk_partitioned_fk_2'::regclass AND inhparent='fk_partitioned_fk'::regclass),
			child.convalidated, child.conparentid=parent.oid,
			(SELECT CASE WHEN $1 THEN count(*)=0 ELSE count(*)=1 AND count(*) FILTER (WHERE a=1000 AND b=1000)=1 END
				FROM fk_partitioned_fk_2) AND NOT EXISTS (SELECT FROM fk_partitioned_fk)
			FROM pg_catalog.pg_constraint child, pg_catalog.pg_constraint parent
			WHERE child.conrelid='fk_partitioned_fk_2'::regclass AND parent.conrelid='fk_partitioned_fk'::regclass
				AND child.confrelid='fk_notpartitioned_pk'::regclass AND parent.confrelid=child.confrelid
				AND child.contype='f' AND parent.contype='f'`, test.attached).Scan(&attached, &valid, &linked, &rows)
		if err != nil || attached != test.attached || valid != test.attached || linked != test.attached || !rows {
			t.Fatalf("%s: attached=%t validated=%t linked=%t expected rows=%t: %v", test.name, attached, valid, linked, rows, err)
		}
	}
	const drop = "8e17fc819242a4dbe895b961ecc127563d3ab8dc1e0cb021184924b2f16e75f9"
	privateTranscript(t, ctx, owner.Config(), owner.Config().User, sourceSpan{src, 1390, 1390, drop}, sourceSpan{out, 1897, 1897, drop})
	var gone bool
	if err := owner.QueryRow(ctx, `SELECT to_regclass('fk_partitioned_fk_2') IS NULL AND
		to_regclass('fk_partitioned_fk') IS NULL AND to_regclass('fk_notpartitioned_pk') IS NULL`).Scan(&gone); err != nil || !gone {
		t.Fatalf("foreign attachment fixture survived teardown: %t, %v", gone, err)
	}
}

// TestReferenceForeignAttachmentRollback compares native psql's constraint descriptions inside each transaction.
// An independent connection checks that refusal and rollback preserve both enforcement flags and the detached child.
func TestReferenceForeignAttachmentRollback(t *testing.T) {
	t.Parallel()
	const src = "src/test/regress/sql/foreign_key.sql"
	const out = "src/test/regress/expected/foreign_key.out"
	const setup = "73a99277260347d073b6ba1fb26946af64967b0e17a85c388511ddba27debe0f"
	const cascade = "f9922ae359850970c6ea875f8f748de5583b49cb0c21326937a0ef8b889a5fdf"
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	owner := privateOwner(t, ctx)
	cfg := owner.Config()
	privateTranscript(t, ctx, cfg, cfg.User, sourceSpan{src, 1432, 1442, setup}, sourceSpan{out, 1970, 1980, setup})
	privateTranscript(t, ctx, cfg, cfg.User, sourceSpan{src, 1517, 1521, cascade}, sourceSpan{out, 2096, 2100, cascade})
	privateTranscript(t, ctx, cfg, cfg.User,
		sourceSpan{src, 1531, 1551, "ebcd6dc9afc2463e1da28781f37c38a602bec6e0586dcf487a6e11a39bf530a8"},
		sourceSpan{out, 2122, 2158, "a6744f18b93e631949295c2d4ed395f779f17f97676abebd15f8d842a1c5e262"})
	tests := []struct {
		name        string
		sql, result sourceSpan
	}{
		{"Error: mismatched enforcement prevents attachment",
			sourceSpan{src, 1553, 1556, "77a99fa5fa7f8193bca02786d9360cb31b837a03361672ec4d13e2d8a6088feb"},
			sourceSpan{out, 2159, 2163, "599268dd2c75be1cdeff8b2b58e806e8e68d46e0ca62500a4faae87057064220"}},
		{"Success: rolling back child enforcement undoes attachment",
			sourceSpan{src, 1557, 1563, "86f754c74347340723e11ac2b1367176bb1a141b18079fc3c9ea5ae7414af369"},
			sourceSpan{out, 2164, 2179, "b622d0138010a0d07fd8a3868fa3933b1d92949038606667bcb6773d67f74b8b"}},
		{"Success: rolling back parent nonenforcement undoes attachment",
			sourceSpan{src, 1564, 1569, "960fbd6805c7be0a0cc56c0bd49e385647329abac61a42253d8ee71cb6b558a9"},
			sourceSpan{out, 2180, 2194, "2f468cf75268374aa231191eec73a559ab401b06288204e9870c0a7a06f94b1b"}},
	}
	for _, test := range tests {
		privateTranscript(t, ctx, cfg, cfg.User, test.sql, test.result)
		var restored bool
		err := owner.QueryRow(ctx, `SELECT NOT EXISTS
			(SELECT FROM pg_inherits WHERE inhrelid='fk_partitioned_fk_2'::regclass)
			AND (SELECT count(*)=1 AND bool_and(NOT conenforced AND conparentid=0 AND conname='fk_part_con')
				FROM pg_constraint WHERE conrelid='fk_partitioned_fk_2'::regclass AND contype='f')
			AND (SELECT count(*)=1 AND bool_and(conenforced)
				FROM pg_constraint WHERE conrelid='fk_partitioned_fk'::regclass AND contype='f')`).Scan(&restored)
		if err != nil || !restored {
			t.Fatalf("%s: wrong committed constraint or partition state: %t, %v", test.name, restored, err)
		}
	}
	const drop = "8cecb25df3a8bad2f61413c0b231ffd29b113850bedf5ed9c61f97b6fa78c198"
	privateTranscript(t, ctx, cfg, cfg.User, sourceSpan{src, 1570, 1570, drop}, sourceSpan{out, 2195, 2195, drop})
}

// TestReferenceForeignCloneOwnership follows two child FK identities through detach and reattach. A separate
// session checks their catalog parentage, probes the nested child's composite FK, and verifies committed rows at each stage.
func TestReferenceForeignCloneOwnership(t *testing.T) {
	t.Parallel()
	const src = "src/test/regress/sql/foreign_key.sql"
	const out = "src/test/regress/expected/foreign_key.out"
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	owner := privateOwner(t, ctx)
	cfg := owner.Config()
	tests := []struct {
		name        string
		sql, result sourceSpan
		attached    bool
	}{
		{"Success: both child FKs inherit from the root",
			sourceSpan{src, 2329, 2363, "62d6deb2cffd207e0890394187cdacfcd8a90aa4bd31786020da1bf4f8b7e2e0"},
			sourceSpan{out, 3310, 3355, "0fe5206a396328191c24691f1fa40171b54fa6745201d303cc62e7824994a529"}, true},
		{"Success: detached children retain independent enforcing FKs",
			sourceSpan{src, 2365, 2371, "bb89e1bd52da9e2015c7eaeb9e0dcfcc325dca20d604654557916bb390407bb7"},
			sourceSpan{out, 3356, 3377, "c66a4a919453f470b26eb3057b78112905c593ffde6d860604aee6b156cf94f3"}, false},
		{"Success: reattachment adopts the same constraints",
			sourceSpan{src, 2373, 2383, "d1351d7a04e60f65b80525b4518f374d7917f7410150779811ec86180cdcb8a5"},
			sourceSpan{out, 3378, 3404, "0aba16e7930be91b3042cd0b1c4241c39f3312397e6e1b96e994cf83eb212317"}, true},
	}
	var original []uint32
	for _, test := range tests {
		privateTranscript(t, ctx, cfg, cfg.User, test.sql, test.result)
		tx, err := owner.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		var leaf bool
		err = tx.QueryRow(ctx, `INSERT INTO fkpart12.fk_r_2 (id,p_id,p_jd) VALUES (2,1,1)
			RETURNING tableoid='fkpart12.fk_r_2_1'::regclass`).Scan(&leaf)
		if err != nil || !leaf {
			t.Fatalf("%s: valid composite reference routed to nested leaf=%t: %v", test.name, leaf, err)
		}
		_, err = tx.Exec(ctx, `UPDATE fkpart12.fk_r_2 SET p_jd=2 WHERE id=2`)
		if code, ok := pgErrorCode(err); !ok || code != "foreign_key_violation" {
			t.Fatalf("%s: changing only the second referenced key must fail at UPDATE: %v", test.name, err)
		}
		if err := tx.Rollback(ctx); err != nil {
			t.Fatal(err)
		}
		var ids []uint32
		var ok bool
		err = owner.QueryRow(ctx, `SELECT array_agg(c.oid ORDER BY c.conrelid), count(DISTINCT c.conrelid)=2
			AND bool_and(c.conparentid=CASE WHEN $1 THEN (SELECT oid FROM pg_constraint WHERE
				conrelid='fkpart12.fk_r'::regclass AND contype='f' AND conparentid=0) ELSE 0::oid END)
			AND ARRAY(SELECT id FROM fkpart12.fk_r)=CASE WHEN $1 THEN ARRAY[1] ELSE ARRAY[]::int[] END
			AND ARRAY(SELECT ARRAY[id,p_id,p_jd] FROM fkpart12.fk_r_1)=ARRAY[[1,1,1]]
			AND NOT EXISTS(TABLE fkpart12.fk_r_2)
			AND ARRAY(SELECT ARRAY[id,jd] FROM fkpart12.fk_p)=ARRAY[[1,1]]
			FROM pg_constraint c WHERE c.contype='f' AND c.confrelid='fkpart12.fk_p'::regclass
			AND c.conrelid IN ('fkpart12.fk_r_1'::regclass,'fkpart12.fk_r_2'::regclass)`, test.attached).Scan(&ids, &ok)
		if err != nil || !ok || len(ids) != 2 || original != nil && !slices.Equal(ids, original) {
			t.Fatalf("%s: wrong committed keys, FK identities or parentage: %v (original %v), %t, %v", test.name, ids, original, ok, err)
		}
		if original == nil {
			original = ids
			// Each excerpt uses a fresh psql session in this private cluster. Carry forward the script's SET search_path.
			if _, err := owner.Exec(ctx, "ALTER ROLE CURRENT_USER SET search_path TO fkpart12"); err != nil {
				t.Fatal(err)
			}
		}
	}
	const drop = "7c0d6573d8ac1d3c9ba3cb2d995b18e3bc1f8a58bf98e8124e768d773b7e480c"
	privateTranscript(t, ctx, cfg, cfg.User, sourceSpan{src, 2385, 2388, drop}, sourceSpan{out, 3405, 3408, drop})
}

// TestReferenceForeignPendingLeaf checks the native refusal to drop a root FK while its leaf has a pending trigger.
// A separate session verifies that the surviving FK rejects an orphan at commit, rolling back a valid parent/child
// pair in the same transaction as well as the orphan.
func TestReferenceForeignPendingLeaf(t *testing.T) {
	t.Parallel()
	const src = "src/test/regress/sql/foreign_key.sql"
	const out = "src/test/regress/expected/foreign_key.out"
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	owner := privateOwner(t, ctx)
	cfg := owner.Config()
	privateTranscript(t, ctx, cfg, cfg.User,
		sourceSpan{src, 2152, 2161, "cddcdac15eea5728b9eebd734cb3b4190a13b3093baca2c947104c7b023ab3d4"},
		sourceSpan{out, 3053, 3063, "96f41d2870a185da2cb375407b5c394e5a4121144e1ce8097819485db9e4cd4c"})
	tx, err := owner.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if tag, err := tx.Exec(ctx, "INSERT INTO fkpart8.tbl1 VALUES (3)"); err != nil || tag.RowsAffected() != 1 {
		t.Fatalf("provisional parent insert: %v, %v", tag, err)
	}
	if tag, err := tx.Exec(ctx, "INSERT INTO fkpart8.tbl2 VALUES (3),(2)"); err != nil || tag.RowsAffected() != 2 {
		t.Fatalf("expected both child inserts before deferred validation: %v, %v", tag, err)
	}
	if err := tx.Commit(ctx); err != nil {
		if code, ok := pgErrorCode(err); !ok || code != "foreign_key_violation" {
			t.Fatalf("unexpected orphan commit error: %v", err)
		}
	} else {
		t.Fatal("orphan committed after refused constraint drop")
	}
	var restored bool
	if err := owner.QueryRow(ctx, `SELECT ARRAY(TABLE fkpart8.tbl1)=ARRAY[1] AND NOT EXISTS(TABLE fkpart8.tbl2)
		AND NOT EXISTS(TABLE fkpart8.tbl2_p1)`).Scan(&restored); err != nil || !restored {
		t.Fatalf("wrong committed rows after refused constraint drop and orphan commit: %t, %v", restored, err)
	}
	privateTranscript(t, ctx, cfg, cfg.User,
		sourceSpan{src, 2162, 2162, "7a7f0ab6801e0c2b77cb46f622f9e014fb4f4ea07d24725dd80f8286c0fadecd"},
		sourceSpan{out, 3064, 3067, "2db0d7800cf353b1f2dd57be7330278417b67f8284fa8fdaa75b141d0a6e9c10"})
}

// TestReferenceForeignCrossPartition compares six native transactions moving or replacing referenced keys.
// A separate session checks the committed keys in all four leaves and their referencing tables after each transaction.
func TestReferenceForeignCrossPartition(t *testing.T) {
	t.Parallel()
	const src = "src/test/regress/sql/foreign_key.sql"
	const out = "src/test/regress/expected/foreign_key.out"
	const setup = "de3623c336d1ee6c6305de4db922df638a10a6b4748045e3e18ed4ef3bf2e60f"
	const replace = "9a9c87954be77b13d042ebe8b9c7db92153089f54a1976fde0c85d50682498ce"
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	owner := privateOwner(t, ctx)
	cfg := owner.Config()
	tests := []struct {
		name        string
		sql, result sourceSpan
		moved       bool
		immediate   []int32
	}{
		{"Success: referenced keys replaced before commit",
			sourceSpan{src, 2180, 2199, setup}, sourceSpan{out, 3094, 3113, setup}, false, nil},
		{"Error: unreplaced zero refuses both parents' changes at commit",
			sourceSpan{src, 2201, 2207, "ca74a67bce81b3545dce56bad06c50a1e4e97e61034a453753576b011f08a5a6"},
			sourceSpan{out, 3114, 3122, "03a187c44485d95200087ad9a27ca6361ec2195bc35bd7a96fbaa5fbabd43065"}, false, nil},
		{"Error: replacing zero alone leaves negative keys missing at commit",
			sourceSpan{src, 2209, 2214, "aaff01c812274e62f1fec57f76c70d31ce61159a17b3b1597115a885041fea81"},
			sourceSpan{out, 3123, 3130, "7b1cc8a13486a4e5e44ce6de8934a52dd439a0690cf68e45afed59fd9b204976"}, false, nil},
		{"Success: both parents retain replacements and moved keys",
			sourceSpan{src, 2216, 2221, replace}, sourceSpan{out, 3131, 3136, replace}, true, nil},
		{"Error: immediate reference refuses the update before commit",
			sourceSpan{src, 2223, 2229, "1bc6efa3630f694a03323b84b57ee68a2778114ac8a48c169428bde689e1ddcd"},
			sourceSpan{out, 3137, 3145, "d9d478bb9815ce28dc8909a92b8c8be10b6ac119721706a1ca1e2c838cda056e"}, true, []int32{-2, -1}},
		{"Error: unchanged immediate key lets the update reach the deferred refusal at commit",
			sourceSpan{src, 2231, 2238, "433977dd41bbb65b845a9ef345c6bab71d410b85a339bc730fe0ce5904096435"},
			sourceSpan{out, 3146, 3155, "458c9ef012d06c01735be817cfa0636adb9f1ac473a352cc94f0a8a9da74936d"}, true, []int32{0}},
	}
	for _, test := range tests {
		privateTranscript(t, ctx, cfg, cfg.User, test.sql, test.result)
		var ok bool
		err := owner.QueryRow(ctx, `SELECT ARRAY(TABLE fkpart10.tbl1_p1)=ARRAY[0]
			AND ARRAY(SELECT f1 FROM fkpart10.tbl1_p2 ORDER BY f1)=CASE WHEN $1 THEN ARRAY[1,2,3] ELSE ARRAY[1,2] END
			AND ARRAY(SELECT f1 FROM fkpart10.tbl2 ORDER BY f1)=ARRAY[0,1]
			AND ARRAY(SELECT f1 FROM fkpart10.tbl3_p1 ORDER BY f1)=ARRAY[-2,-1,0]
			AND ARRAY(SELECT f1 FROM fkpart10.tbl3_p2 ORDER BY f1)=CASE WHEN $1 THEN ARRAY[1,2] ELSE ARRAY[]::int[] END
			AND ARRAY(SELECT f1 FROM fkpart10.tbl4 ORDER BY f1)=ARRAY[-2,-1]`, test.moved).Scan(&ok)
		if err != nil || !ok {
			t.Fatalf("%s: wrong committed keys in partition trees: %t, %v", test.name, ok, err)
		}
		if test.immediate != nil {
			err := owner.QueryRow(ctx, `SELECT ARRAY(SELECT f1 FROM fkpart10.tbl5 ORDER BY f1)=$1::int[]`, test.immediate).Scan(&ok)
			if err != nil || !ok {
				t.Fatalf("%s: wrong committed immediate references: %t, %v", test.name, ok, err)
			}
		}
	}
	privateTranscript(t, ctx, cfg, cfg.User,
		sourceSpan{src, 2240, 2240, "b4883d08f38e03ac04490db24d4d2dc4abfb4610df70c9e5b6c4a40748981da3"},
		sourceSpan{out, 3156, 3162, "d8e8b5454d8a4a1a8f11f9374f726be630506aa37ee55c6a3696f87bacd56a9c"})
}

// TestReferenceForeignCascadeMovement checks the pinned root, ancestor and leaf FK actions and trigger notices.
// An independent session checks committed keys down both cascade paths and the payloads of moved parent rows.
func TestReferenceForeignCascadeMovement(t *testing.T) {
	t.Parallel()
	const src = "src/test/regress/sql/foreign_key.sql"
	const out = "src/test/regress/expected/foreign_key.out"
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	owner := privateOwner(t, ctx)
	cfg := owner.Config()
	tests := []struct {
		name        string
		sql, result sourceSpan
		keys        []int32
		direct      []int32 // nil after the direct child table is dropped; empty after its row is deleted.
	}{
		{"Success: both parent moves cascade through the intermediate child",
			sourceSpan{src, 2242, 2279, "ca9d42f77a18aea8adcfc95c1f9168b6465c45aac15c062817925ada98740fe0"},
			sourceSpan{out, 3163, 3224, "c556e1566aa912c71ea817e3f48c1267ae8efcf4579ab652e97d3b4e4b8c79a1"}, []int32{2, 4}, []int32{2, 4}},
		{"Error: referenced ancestor prevents a root update without partial cascades",
			sourceSpan{src, 2281, 2291, "bf1e0572b6a6c149173a659146672a9ece2d6354e1c590576e468496321fca3c"},
			sourceSpan{out, 3225, 3237, "c069f856c0edf9da08473e57f3fc9e05f2ae3efee7b44dda09312d8042603672"}, []int32{2, 4}, []int32{2}},
		{"Success: targeting the referenced ancestor permits the move",
			sourceSpan{src, 2292, 2297, "b7c4620a633162bd2a3a746709c2aa9598c5f39e3600a576e8e3de5524ac73d7"},
			sourceSpan{out, 3238, 3266, "beb9b54b43c47ca8a261c1bfc8ecb9f25529d0e6dc8c55ea88307591c234d3a1"}, []int32{1, 4}, []int32{1}},
		{"Success: leaving the referenced leaf deletes only its direct reference",
			sourceSpan{src, 2299, 2307, "900c8b1e5f197d7eac1d37d9b005dab85264c4f0f2f94ee994a30db55e27f74a"},
			sourceSpan{out, 3267, 3279, "14c08d8f5337b81204f753aa9fd133b447af9afeaf9b2646196f7fc1702ae2cf"}, []int32{2, 4}, []int32{}},
		{"Success: row triggers distinguish leaf moves from an in-place child update",
			sourceSpan{src, 2308, 2325, "27e5a54d37d9cf475b7d041c357a8868d1565d0b9bdf53af19b50f5929f573b8"},
			sourceSpan{out, 3280, 3303, "34709c45da28442f45715ed6e4e184638f0a7842be2e949a81f5cacc890ae003"}, []int32{1, 3}, nil},
	}
	for _, test := range tests {
		privateTranscript(t, ctx, cfg, cfg.User, test.sql, test.result)
		var ok bool
		err := owner.QueryRow(ctx, `SELECT ARRAY(SELECT a FROM fkpart11.pk ORDER BY b)=$1::int[]
			AND ARRAY(SELECT b FROM fkpart11.pk ORDER BY b)=ARRAY['xxx','yyy']
			AND ARRAY(SELECT a FROM fkpart11.fk_parted ORDER BY a)=$1
			AND ARRAY(SELECT a FROM fkpart11.fk_another ORDER BY a)=$1`, test.keys).Scan(&ok)
		if err != nil || !ok {
			t.Fatalf("%s: wrong committed keys or parent payload: %t, %v", test.name, ok, err)
		}
		if test.direct != nil {
			err := owner.QueryRow(ctx, `SELECT ARRAY(SELECT a FROM fkpart11.fk ORDER BY a)=$1::int[]`, test.direct).Scan(&ok)
			if err != nil || !ok {
				t.Fatalf("%s: wrong direct references: %t, %v", test.name, ok, err)
			}
		}
	}
	privateTranscript(t, ctx, cfg, cfg.User,
		sourceSpan{src, 2327, 2327, "18917ce9a13c2cbbf46f1b07492d20f4ed259c3827c02b4ea8e5871f4ce6b910"},
		sourceSpan{out, 3304, 3309, "209b64b5799f666bd897712da78413f377f1aaab09f24699561bb637f716fd89"})
}

// TestReferenceForeignSelfPartition compares the native self-FK transcript, including both constraint-tree listings.
// A separate session checks the committed references and their visibility through the root after each stage.
func TestReferenceForeignSelfPartition(t *testing.T) {
	t.Parallel()
	const src = "src/test/regress/sql/foreign_key.sql"
	const out = "src/test/regress/expected/foreign_key.out"
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	owner := privateOwner(t, ctx)
	cfg := owner.Config()
	tests := []struct {
		name        string
		sql, result sourceSpan
		attached    bool
	}{
		{"Success: attached leaves retain the referencing and referenced rows after refusals",
			sourceSpan{src, 1670, 1713, "94897f625009dd60ee33c2f41d4f2f1de30262fda700e79230bd041dc8c81b2d"},
			sourceSpan{out, 2347, 2413, "4536ff86e527e32235622800b2e2c61c58da93cab3652f056be86c6db64f4aec"}, true},
		{"Success: detached leaf still enforces the reference in both directions",
			sourceSpan{src, 1715, 1719, "5f0da2fbbc58168a06c649705155bcc28fc273b76a285e024c05f76b9a4ad0d9"},
			sourceSpan{out, 2414, 2421, "091d7edd76cc88d10687edc94e76bc1d26795db950f1be74bf0c5a293f44c354"}, false},
		{"Success: repeated reattachment restores root visibility and the constraint tree",
			sourceSpan{src, 1721, 1743, "1b777e742e7170f2738e6cf294631cc2c264712eafc8a74d7feb5b577b54c0fe"},
			sourceSpan{out, 2422, 2458, "4a53e98f7c49441251590fbf44c80ff1ff157f12b27045901896db281049610e"}, true},
	}
	for _, test := range tests {
		privateTranscript(t, ctx, cfg, cfg.User, test.sql, test.result)
		var same bool
		err := owner.QueryRow(ctx, `SELECT
			ARRAY(SELECT ARRAY[id,id_abc] FROM part1_self_fk ORDER BY id)
				IS NOT DISTINCT FROM ARRAY[[1,NULL],[2,NULL],[3,NULL]]::bigint[]
			AND ARRAY(SELECT ARRAY[id,id_abc] FROM part2_self_fk ORDER BY id)
				= ARRAY[[10,1],[11,2],[12,3]]::bigint[]
			AND ARRAY(SELECT id FROM parted_self_fk ORDER BY id)
				= CASE WHEN $1 THEN ARRAY[1,2,3,10,11,12] ELSE ARRAY[1,2,3] END::bigint[]`, test.attached).Scan(&same)
		if err != nil || !same {
			t.Fatalf("%s: wrong committed keys or root visibility: %t, %v", test.name, same, err)
		}
	}
}

// TestReferenceForeignPartitionInheritance compares the pinned constraint inheritance, trigger and deferral transcripts.
// An independent session checks committed catalog or row state between stages, including both deferred commits.
func TestReferenceForeignPartitionInheritance(t *testing.T) {
	t.Parallel()
	const src = "src/test/regress/sql/foreign_key.sql"
	const out = "src/test/regress/expected/foreign_key.out"
	const insert = "de041e08982fbfec42db46eabd2b88d25b5889c835032185712afa8ec82616ce"
	const remove = "b40426deefd54ecfbf4c120bdc0c8a3d936a4a36e127820e6516bda29013c5ec"
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	owner := privateOwner(t, ctx)
	cfg := owner.Config()
	tests := []struct {
		name        string
		sql, result sourceSpan
		check       string
	}{
		{"Success: existing and new partitions each inherit exactly one parent FK",
			sourceSpan{src, 1748, 1780, "97234e2ede7655e81c64207320bfeaafa758f64198bb310f3cf17355d91f6fc0"},
			sourceSpan{out, 2460, 2538, "e4a9aa804f2577f4705d918af71f0fda06d88fbe3174b988c3def7e9443111fe"},
			`SELECT count(*)=7 AND count(DISTINCT p.relid)=7 AND bool_and(
				CASE WHEN p.level=0 THEN c.conparentid=0 ELSE parent.conrelid IS NOT DISTINCT FROM p.parentrelid END)
				FROM pg_partition_tree('fkpart0.fk_part') p JOIN pg_constraint c ON c.conrelid=p.relid
				LEFT JOIN pg_constraint parent ON parent.oid=c.conparentid WHERE c.contype='f'`},
		{"Success: attached subtree rejects both orphan insert and referenced delete",
			sourceSpan{src, 1782, 1793, "d0f9f257c9629e9c4c574e566143558a2bfc3db526c24dd24fbbb77a3d52c34d"},
			sourceSpan{out, 2539, 2554, "2ee87c1b32322fd2856b214f9b4f30b1c18f219f1e16b5e0bb24583f4b0f747e"},
			`SELECT ARRAY(TABLE fkpart1.pkey)=ARRAY[1] AND ARRAY(TABLE fkpart1.fk_part)=ARRAY[1]`},
		{"Success: detached subtree protects its key and its new leaf rejects the orphan",
			sourceSpan{src, 1794, 1797, "0ece8f76d01b70fefdf387286aaf27b183ae7654dd44a86f353a7e39d2952b5b"},
			sourceSpan{out, 2555, 2562, "e17c7750844730cb0a19219a9ffe21f783c69a02565a971453ddcad582f4a38d"},
			`SELECT ARRAY(TABLE fkpart1.pkey)=ARRAY[1] AND NOT EXISTS(TABLE fkpart1.fk_part)
				AND ARRAY(TABLE fkpart1.fk_part_1_1)=ARRAY[1] AND NOT EXISTS(TABLE fkpart1.fk_part_1_2)`},
		{"Success: dropping the detached FK removes only the subtree constraints",
			sourceSpan{src, 1799, 1811, "0f86a18c23e0102ba100232118e75c4267284b787959d4c0de46397f028a6e54"},
			sourceSpan{out, 2563, 2578, "a6275138cb95ae96f6cf09695d689f64c510544586dc90c1a665df0465b586cf"},
			`SELECT count(*)=1 AND bool_and(conrelid='fkpart2.fk_part'::regclass)
				FROM pg_constraint WHERE contype='f' AND connamespace='fkpart2'::regnamespace`},
		{"Success: child-before-parent insert commits in the nested leaf",
			sourceSpan{src, 1813, 1824, insert}, sourceSpan{out, 2579, 2590, insert},
			`SELECT ARRAY(TABLE fkpart3.pkey)=ARRAY[1] AND ARRAY(TABLE fkpart3.fk_part)=ARRAY[1]
				AND ARRAY(TABLE fkpart3.fk_part_1_1)=ARRAY[1]`},
		{"Success: parent-before-child delete commits both deletions",
			sourceSpan{src, 1825, 1829, remove}, sourceSpan{out, 2591, 2595, remove},
			`SELECT NOT EXISTS(TABLE fkpart3.pkey) AND NOT EXISTS(TABLE fkpart3.fk_part)`},
		{"Success: upstream teardown removes all four schemas",
			sourceSpan{src, 1831, 1831, "6cabe7871ff68d49ccde337fbcc8a0350ee9d8278c7ac24472bb7a38528bb246"},
			sourceSpan{out, 2596, 2607, "774a9a3819fcfb1cb2365e95a36d680198f15ab23b3a5f874fa8b1ecb58a1859"},
			`SELECT NOT EXISTS(SELECT FROM pg_namespace WHERE nspname IN ('fkpart0','fkpart1','fkpart2','fkpart3'))`},
	}
	for _, test := range tests {
		privateTranscript(t, ctx, cfg, cfg.User, test.sql, test.result)
		var ok bool
		if err := owner.QueryRow(ctx, test.check).Scan(&ok); err != nil || !ok {
			t.Fatalf("%s: committed state mismatch: %t, %v", test.name, ok, err)
		}
	}
}

// TestReferenceForeignActions checks three pinned composite-FK action schedules using native PostgreSQL output,
// including rejected DDL. A separate connection checks the final selective delete's committed rows before teardown.
func TestReferenceForeignActions(t *testing.T) {
	t.Parallel()
	const src = "src/test/regress/sql/foreign_key.sql"
	const out = "src/test/regress/expected/foreign_key.out"
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	owner := privateOwner(t, ctx)
	privateTranscript(t, ctx, owner.Config(), owner.Config().User,
		sourceSpan{src, 398, 533, "fc0c9e9fdb991f07fc0d27a57f5a0019d152d8d46ae1d6171c3b419f285d9155"},
		sourceSpan{out, 605, 861, "24f3e67e23aa01e8527737fbee563f4a2778cc062c8582679cde16715c9b5b76"})
	var same bool
	if err := owner.QueryRow(ctx, `SELECT
		ARRAY(SELECT ARRAY[tid,id] FROM pktable ORDER BY tid,id) IS NOT DISTINCT FROM ARRAY[[1,0]]
		AND ARRAY(SELECT ARRAY[tid,id,fk_id_del_set_null,fk_id_del_set_default] FROM fktable ORDER BY id)
			IS NOT DISTINCT FROM ARRAY[[1,1,NULL,NULL],[1,2,NULL,0]]`).Scan(&same); err != nil || !same {
		t.Fatalf("unexpected committed rows after column-selective delete: %t, %v", same, err)
	}
	const drop = "4639cf8374a3e7dae52d3569b24d1753f4ad852a53294cd9227177d153dd547e"
	privateTranscript(t, ctx, owner.Config(), owner.Config().User, sourceSpan{src, 535, 536, drop}, sourceSpan{out, 862, 863, drop})
	var gone bool
	if err := owner.QueryRow(ctx, `SELECT to_regclass('pktable') IS NULL AND to_regclass('fktable') IS NULL`).Scan(&gone); err != nil || !gone {
		t.Fatalf("foreign action fixture survived teardown: %t, %v", gone, err)
	}
}

// TestReferenceForeignSavepoint compares pinned PostgreSQL transactions without flattening their savepoints.
// A separate connection checks the persistent fixture's committed rows and constraint after each transaction.
// The temporary-table transcript stays in one psql session through savepoint release, rollback and ALTER CONSTRAINT.
func TestReferenceForeignSavepoint(t *testing.T) {
	t.Parallel()
	const src = "src/test/regress/sql/foreign_key.sql"
	const out = "src/test/regress/expected/foreign_key.out"
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	owner := privateOwner(t, ctx)
	for _, test := range []struct {
		name        string
		sql, result sourceSpan
	}{
		{"Success: rolled-back child deletion restores a valid reference",
			sourceSpan{src, 1175, 1187, "cef98be3fbfdccf9c542461a01d9d668d9f2ee55db59804bc8b45f197544b35e"},
			sourceSpan{out, 1590, 1601, "43661584c288b37f2ba93f1c22edb0c6d6a5cc1b5f723ebec1297bcf7c19766b"}},
		{"Error: restored orphan is rejected at commit",
			sourceSpan{src, 1189, 1194, "040f970a0620b77e7091f54f8fcd7d7759481e950c89e15eb30e29ebfc6543fd"},
			sourceSpan{out, 1602, 1609, "9ef76b4b72e202148b866707dbc0b49b1cc33f430b5fd2ce1e2186da4ef298e5"}},
		{"Error: pending child insert prevents dropping its constraint",
			sourceSpan{src, 1196, 1202, "f3ebb1ffbb7a2b2c5c82a3e373a161a98734c71599a4d6cc7928c3c002a6811a"},
			sourceSpan{out, 1610, 1617, "449a910f7550b969f749899e7038a686f734be6ab56696c3abfda3113af3402b"}},
		{"Error: pending parent delete prevents dropping the child constraint",
			sourceSpan{src, 1204, 1207, "b71e4f0b9a35c420efc8756d8deae73307d73a557284a7263c4f1d5ec95ed5aa"},
			sourceSpan{out, 1618, 1622, "1fc408b1eea305cc733fa64a4096fbede211e30394c73005175c539241f10e8b"}},
	} {
		privateTranscript(t, ctx, owner.Config(), owner.Config().User, test.sql, test.result)
		var same bool
		if err := owner.QueryRow(ctx, `SELECT
			(SELECT array_agg(f1) FROM pktable2) IS NOT DISTINCT FROM ARRAY[1] AND
			(SELECT array_agg(f1) FROM fktable2) IS NOT DISTINCT FROM ARRAY[1] AND
			EXISTS (SELECT FROM pg_constraint WHERE conrelid='fktable2'::regclass
				AND confrelid='pktable2'::regclass AND contype='f' AND condeferrable AND condeferred)`).Scan(&same); err != nil || !same {
			t.Fatalf("%s: wrong committed rows or FK after transaction: %t, %v", test.name, same, err)
		}
	}
	const drop = "2f0c7c47107f2cee010ec54964eb46090ee2b00281d573ce6b410b7b7cc37f4b"
	privateTranscript(t, ctx, owner.Config(), owner.Config().User, sourceSpan{src, 1209, 1209, drop}, sourceSpan{out, 1623, 1623, drop})
	var gone bool
	if err := owner.QueryRow(ctx, `SELECT to_regclass('pktable2') IS NULL AND to_regclass('fktable2') IS NULL`).Scan(&gone); err != nil || !gone {
		t.Fatal("foreign-key fixture survived teardown", err)
	}
	privateTranscript(t, ctx, owner.Config(), owner.Config().User,
		sourceSpan{src, 915, 1034, "436accbd2e354ce4bc89ab9d55720fd0a36b626246d3872f3e1d4998ddca729c"},
		sourceSpan{out, 1267, 1372, "89105519d4f4f94cc7090475a884f4934baf806f44893926d46756de6cd01693"})
}
