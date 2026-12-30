//go:build iceflow_pg_restart

package main

import (
	"slices"
	"testing"
	"time"

	"github.com/gostdlib/base/context"
)

// TestReferenceAliasReturning compares the five OLD/NEW alias refusals with PostgreSQL's pinned transcript.
// A regular table with the upstream column types and defaults lets a separate session check each committed state.
func TestReferenceAliasReturning(t *testing.T) {
	t.Parallel()
	const src = "src/test/regress/sql/returning.sql"
	const out = "src/test/regress/expected/returning.out"
	const seed = "3233baf9e036144157acde0693d3024bc0ec3e14a8068f1bdbda0264a7f1886b"
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	owner := privateOwner(t, ctx)
	if _, err := owner.Exec(ctx, `CREATE TABLE public.foo(f1 serial, f2 text, f3 int DEFAULT 42, f4 bigint DEFAULT 99)`); err != nil {
		t.Fatal(err)
	}
	cfg := owner.Config()
	tests := []struct {
		name        string
		sql, result sourceSpan
	}{
		{"Success: seed three committed rows", sourceSpan{src, 193, 194, seed}, sourceSpan{out, 420, 421, seed}},
		{"Error: unknown row qualifier", sourceSpan{src, 197, 197, "52ac08f5b51f1192ace73345351384840efa290601295d0ff936d0ac680d41e0"},
			sourceSpan{out, 423, 426, "a3a91c30d039101e2d899252fcba75c5c46091a5c851a0637538ea363118ace5"}},
		{"Error: alias collides with the target", sourceSpan{src, 198, 198, "523775df46aa8cc9f92895a5173af6d6db48d5f7c3433f694025bf72f1e68623"},
			sourceSpan{out, 427, 430, "7108e87b1ec43fb66ba6184a3bc677af33c3b51cf2140bfb311cfc9b43605c3b"}},
		{"Error: repeated OLD", sourceSpan{src, 199, 199, "b16aa5c914ec2456022ce34edefc592bd27704c3a4dce8116c0514d356767b8a"},
			sourceSpan{out, 431, 434, "5cd2d1b3c42b81398d64a9fea3a361da046623a4a0467127c36aa52793673725"}},
		{"Error: repeated NEW", sourceSpan{src, 200, 200, "da47b1e5b1e7bc61f26c59c5cdad8b8651da3aafd26e79e2415a1d920acbddef"},
			sourceSpan{out, 435, 438, "bb67a2a494cf1f9a2105c61186c11bdd1d16eda6d144de5b1277c6010f272210"}},
		{"Error: OLD and NEW share an alias", sourceSpan{src, 201, 201, "6b39290ff18f1686e1f82bcf31e6a16df30e3bd160653a6578290ee5988a1644"},
			sourceSpan{out, 439, 442, "af14e2ba5ad6a93cde36fee1546f3fb3bc60891cc5a7ece099baf3dd386943b9"}},
	}
	want := []string{"(1,xxx,10,20)", "(2,more,42,141)", "(3,zoo2,57,99)"}
	for _, test := range tests {
		privateTranscript(t, ctx, cfg, cfg.User, test.sql, test.result)
		var rows []string
		err := owner.QueryRow(ctx, `SELECT ARRAY(SELECT f::text FROM public.foo f ORDER BY f1)`).Scan(&rows)
		if err != nil || !slices.Equal(rows, want) {
			t.Fatalf("%s: committed rows %v, want %v: %v", test.name, rows, want, err)
		}
	}
}

// TestReferenceZeroColumnReturning checks OLD and NEW system columns against PostgreSQL's pinned transcript.
// An independent session counts committed zero-column rows after the refused insert, successful insert and delete.
func TestReferenceZeroColumnReturning(t *testing.T) {
	t.Parallel()
	const src = "src/test/regress/sql/returning.sql"
	const out = "src/test/regress/expected/returning.out"
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	owner := privateOwner(t, ctx)
	cfg := owner.Config()
	tests := []struct {
		name        string
		sql, result sourceSpan
		rows        int
	}{
		{"Error: star expansion returns no columns and no row commits",
			sourceSpan{src, 328, 330, "667f8166bf7a195ea69e9989069f8eb22b0eacc72f687cb9802613ec450e5348"},
			sourceSpan{out, 804, 809, "cfd4932a6db3e14ffc3a6ca8249ba502af069b1c675ff7917fdabb28ca536c5d"}, 0},
		{"Success: insert returns the new tuple identity",
			sourceSpan{src, 331, 333, "c0b0c45a61a7b6305de83c25b2b26cd98d04239996d6c482084d84445364653f"},
			sourceSpan{out, 810, 817, "6713e2ccf067b2584318475ad84667f0514c537cd59d22b5bbb78d8ccb62d92c"}, 1},
		{"Success: delete returns the old tuple identity",
			sourceSpan{src, 334, 336, "e35f4734fe4a8f5aa39d79ed5caf774d8be054d0b4692809b5ea4a3918184f59"},
			sourceSpan{out, 818, 825, "f8865ab53c1dabe8207540269c6b89f4745cfbd6cfa66740f9e08907d2fb202f"}, 0},
	}
	for _, test := range tests {
		privateTranscript(t, ctx, cfg, cfg.User, test.sql, test.result)
		var got int
		if err := owner.QueryRow(ctx, `SELECT count(*) FROM public.zerocol`).Scan(&got); err != nil || got != test.rows {
			t.Fatalf("%s: committed rows %d, want %d: %v", test.name, got, test.rows, err)
		}
	}
	const drop = "5e1498c507f1388a18e5bf58a7ab512598f7dc19d54e7eb20f7472f76c5991af"
	privateTranscript(t, ctx, cfg, cfg.User, sourceSpan{src, 337, 337, drop}, sourceSpan{out, 826, 826, drop})
}

// TestReferenceQualifiedReturning compares duplicate RETURNING labels and their positional values when an UPDATE
// names the old row, new row and schema-qualified target. A second connection observes the committed row at each stage.
func TestReferenceQualifiedReturning(t *testing.T) {
	t.Parallel()
	const src = "src/test/regress/sql/returning.sql"
	const out = "src/test/regress/expected/returning.out"
	const setup = "02030519ec056ca431759cf9c048d9d5e0ffe317b06c3266a0aff2d969501e41"
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	owner := privateOwner(t, ctx)
	cfg := owner.Config()
	tests := []struct {
		name        string
		sql, result sourceSpan
		wantB       int32
	}{
		{"Success: inserted value before the update", sourceSpan{src, 339, 341, setup}, sourceSpan{out, 827, 829, setup}, 10},
		{"Success: only the old-row reference returns the previous value",
			sourceSpan{src, 342, 342, "378caacaba029518d276971e7a258e5946f5e12b46cef177e84f6cc6465c2abc"},
			sourceSpan{out, 830, 835, "c3f137cb00c7cec8f5e74e284f4b53b0b232d179ae8e02916e54cf8d1cc9494c"}, 20},
	}
	for _, test := range tests {
		privateTranscript(t, ctx, cfg, cfg.User, test.sql, test.result)
		var matches bool
		err := owner.QueryRow(ctx, `SELECT count(*)=1 AND count(*) FILTER (WHERE a=1 AND b=$1)=1 FROM public.tt`, test.wantB).Scan(&matches)
		if err != nil || !matches {
			t.Fatalf("%s: expected exactly (1,%d) committed: %v", test.name, test.wantB, err)
		}
	}
	const drop = "31e9f06c8ad456cdae3ef9bf7be272be40f8dd90815cd3d55c1f7d029433c4ff"
	privateTranscript(t, ctx, cfg, cfg.User, sourceSpan{src, 343, 343, drop}, sourceSpan{out, 836, 836, drop})
}

// TestReferencePartitionReturning compares the pinned OLD/NEW transcript across differently ordered partitions
// and a view update. A separate session observes every committed leaf and logical row after each move.
func TestReferencePartitionReturning(t *testing.T) {
	t.Parallel()
	const src = "src/test/regress/sql/returning.sql"
	const out = "src/test/regress/expected/returning.out"
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	owner := privateOwner(t, ctx)
	cfg := owner.Config()
	tests := []struct {
		name        string
		sql, result sourceSpan
		rows        []string
	}{
		{"Success: insert into four leaves",
			sourceSpan{src, 345, 357, "749e05ae600781d487863b93af59ee056b55b29890d71de3072b8b2f71805daf"},
			sourceSpan{out, 837, 856, "f5153528ae99c188ea26cd019139d5f9aba20c3b9ddc6853dabbb32326ebb62e"},
			[]string{"foo_part_s1:1:17.1:P1", "foo_part_s2:2:17.2:P2", "foo_part_d1:3:17.3:P3", "foo_part_d2:4:17.4:P4"}},
		{"Success: move between leaves with parent column order",
			sourceSpan{src, 359, 361, "dec219d4c57bf892d455362525c98fb642c9b0f222a157bd5e80aabac927b6f2"},
			sourceSpan{out, 857, 864, "e215f097c12ff727e0df2c9b1a5a2948504cbde4c044968b10f1056238bbc1bd"},
			[]string{"foo_part_s2:2:18.1:P1->P2", "foo_part_s2:2:17.2:P2", "foo_part_d1:3:17.3:P3", "foo_part_d2:4:17.4:P4"}},
		{"Success: move from reordered columns to parent column order",
			sourceSpan{src, 363, 365, "77601a8907ae0e4c75c20b9b9ffdc00c4817d5bb3a543251fb7fd259c4b99bb8"},
			sourceSpan{out, 865, 872, "e1a06af4d33518f4fee7432d058be8307efd55069fc86a08ef0e7a858cf98857"},
			[]string{"foo_part_s2:2:18.1:P1->P2", "foo_part_s2:2:17.2:P2", "foo_part_s1:1:18.3:P3->P1", "foo_part_d2:4:17.4:P4"}},
		{"Success: move back into reordered columns",
			sourceSpan{src, 367, 369, "c239c90f0a518899e29cd1f60f7e2364ecfa3864acbf013c6071bb09a972cccf"},
			sourceSpan{out, 873, 880, "568764b3ad67187653478cfa3b0e48dfda436f2700e4405c21aabdbdb758a1ae"},
			[]string{"foo_part_s2:2:18.1:P1->P2", "foo_part_s2:2:17.2:P2", "foo_part_d1:3:19.3:P3->P1->P3", "foo_part_d2:4:17.4:P4"}},
		{"Success: move between differently reordered leaves",
			sourceSpan{src, 371, 373, "190b07d5f4f8ba589ef953d5392485b48b4903ba34ee311cae6cc03153864bb0"},
			sourceSpan{out, 881, 888, "1eb8a5db40a01767b1cf131e7521c7cd7772497bfa6377413266b40c8021fa1f"},
			[]string{"foo_part_s2:2:18.1:P1->P2", "foo_part_s2:2:17.2:P2", "foo_part_d2:4:20.3:P3->P1->P3->P4", "foo_part_d2:4:17.4:P4"}},
		{"Success: move through a view with old and new computed columns",
			sourceSpan{src, 375, 379, "41a2b654315ea514fdeacbbe04f37f4f0fc45d41a66f88b2848037938bb460d6"},
			sourceSpan{out, 889, 898, "759de3de26b01a4b9f1fd6d69ebf01c7d22c29448d4482efdbefbd37bc52955f"},
			[]string{"foo_part_s2:2:18.1:P1->P2", "foo_part_s1:1:17.2:P2->P1", "foo_part_d2:4:20.3:P3->P1->P3->P4", "foo_part_d2:4:17.4:P4"}},
		{"Success: delete returns the old rows and empties every leaf",
			sourceSpan{src, 381, 383, "e2da175cb1516a929d8f7ad18188ad74893fca923707381b79fbc32980500834"},
			sourceSpan{out, 899, 909, "3f8c51f20ab0e1fdc089f3e03c8760cf27c98304a29e8698be51619176640fe5"}, nil},
	}
	for _, test := range tests {
		privateTranscript(t, ctx, cfg, cfg.User, test.sql, test.result)
		var got []string
		err := owner.QueryRow(ctx, `SELECT ARRAY(SELECT concat_ws(':', tableoid::regclass, a, b, c)
			FROM public.foo_parted ORDER BY c COLLATE "C")`).Scan(&got)
		if err != nil || !slices.Equal(got, test.rows) {
			t.Fatalf("%s: committed rows %v, want %v: %v", test.name, got, test.rows, err)
		}
	}
	privateTranscript(t, ctx, cfg, cfg.User,
		sourceSpan{src, 385, 385, "a0529f3d699f470470300f87658e1f67fc65c810e074217839a4e5f41c5a1586"},
		sourceSpan{out, 910, 911, "1f6318868ee460e060734e8af8fce0ba2c2129b95bebe9de7c0ffe54b9b0db21"})
}
