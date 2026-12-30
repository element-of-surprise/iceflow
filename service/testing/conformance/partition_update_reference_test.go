//go:build iceflow_pg_restart

package main

import (
	"testing"
	"time"

	"github.com/gostdlib/base/context"
)

// TestReferencePartitionUpdate replays the pinned list-partition trigger and multi-match join transcript.
// A second connection checks the committed physical leaves and row count after each movement or suppression.
func TestReferencePartitionUpdate(t *testing.T) {
	t.Parallel()
	const src = "src/test/regress/sql/update.sql"
	const out = "src/test/regress/expected/update.out"
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	owner := privateOwner(t, ctx)
	cfg := owner.Config()
	tests := []struct {
		name        string
		sql, result sourceSpan
		leaf10      string
		leaf70      string
	}{
		{"Success: update trigger routes the changed row into the second leaf",
			sourceSpan{src, 568, 612, "0a741483f2f68ed58eb4e287bc869286add3a7c912ac934e843fdc9b060cc6c3"},
			sourceSpan{out, 892, 954, "dd78a8b7b3b67e92aa6b6cd2f55777a3f18fa1e5fada47408f2615ab94c2f8af"}, "sub_part2", "sub_part2"},
		{"Success: delete trigger suppresses both halves of the move",
			sourceSpan{src, 614, 624, "c1d2170f866ce5e3c629abc2b5d11eabf69e6d315fce47b35a7b6da17f9963ec"},
			sourceSpan{out, 955, 974, "3f6de0432a5306ce3c3ad72f0be76205dc15d2eb0d4d581f8d61ba6560523605"}, "sub_part2", "sub_part2"},
		{"Success: removing the trigger permits the reverse move",
			sourceSpan{src, 625, 629, "ac5ece85ad9001dc79ddfe1711d8f9b7db4e0676205cf0706025866edd93504d"},
			sourceSpan{out, 975, 987, "4e2b3d49635ef69df37c1a6f073c51ba1b5c0e34ea46308988ad91e5944e8be8"}, "sub_part2", "sub_part1"},
		{"Success: repeated join matches route each target once",
			sourceSpan{src, 631, 638, "aa9870d529a5e85e77d71b3b7dc3cbf9c46782fe730981cb9de6c1c6d9836927"},
			sourceSpan{out, 988, 1003, "8955d6f4ac4032e3da779abab1a3a2e979991f771229e73652f556c94b7a6dca"}, "list_part1", "list_part1"},
	}
	for _, test := range tests {
		privateTranscript(t, ctx, cfg, cfg.User, test.sql, test.result)
		var same bool
		err := owner.QueryRow(ctx, `SELECT count(*)=4 AND
			array_agg(tableoid::regclass::text ORDER BY c)=ARRAY[$1,'list_part1','list_part1',$2]::text[]
			AND array_agg(c ORDER BY c)=ARRAY[10,50,60,70]::bigint[] FROM list_parted`, test.leaf10, test.leaf70).Scan(&same)
		if err != nil || !same {
			t.Fatalf("%s: committed rows in expected leaves=%t, err=%v", test.name, same, err)
		}
	}
	const drop = "07abe1f8e450a1a88125843bd891d7f5ca298f87956974d146e95e02bbc00609"
	privateTranscript(t, ctx, cfg, cfg.User, sourceSpan{src, 640, 641, drop}, sourceSpan{out, 1004, 1005, drop})
}
