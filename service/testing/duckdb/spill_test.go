package duckdb_test

import (
	"bytes"
	"crypto/md5"
	"crypto/sha256"
	"encoding/json"
	"maps"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	duck "github.com/duckdb/duckdb-go/v2"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/cache"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/disk"
	"github.com/element-of-surprise/iceflow/service/internal/staging"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/sizes"
	"github.com/gostdlib/db/safe"
	"github.com/gostdlib/db/sqldb"
)

// spillNoIO refuses every Blob call by panic: a post-upload cache publication must use only its lent source.
type spillNoIO struct{ blob.Store }

// spillInventory records the names and identities of every regular spill file. A missing directory returns nil.
func spillInventory(t *testing.T, dir string) map[string]os.FileInfo {
	t.Helper()
	files, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	got := make(map[string]os.FileInfo, len(files))
	for _, f := range files {
		info, err := f.Info()
		if err != nil {
			t.Fatal(err)
		}
		if !info.Mode().IsRegular() {
			t.Fatalf("unexpected nonregular spill entry %q", f.Name())
		}
		got[f.Name()] = info
	}
	return got
}

// spillSource tracks how much fixture content the cache consumed.
type spillSource struct{ *bytes.Reader }

// ReadContext returns the next bytes unless the cache has canceled its read.
func (s spillSource) ReadContext(ctx context.Context, p []byte) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	return s.Read(p)
}

// TestDisposableSpillIsolation charges two native spill ceilings, staging and the public cache to one fixture ledger.
// The first close must leave the other's named files and rows intact. A replacement staging file takes the first
// grant's space alongside a cache publication only after verified cleanup. The second grant stays charged until the open
// Rows close and scratch disappears. This is caller-driven accounting, not an instance owner or a physical quota.
func TestDisposableSpillIsolation(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	const n = 1 << 20
	const marker = "fixture-owned"
	const content = "retain across native close"
	const spillBytes = 96 * sizes.MiB
	const stageBytes = 4 * sizes.KiB
	const capacity = 2*spillBytes + stageBytes
	ledger, err := disk.New(ctx, disk.Args{QuotaBytes: capacity + sizes.MiB, HeadroomBytes: sizes.MiB})
	if err != nil {
		t.Fatal(err)
	}
	scope, err := staging.NewScope(ctx, staging.ScopeArgs{Parent: t.TempDir(), Ledger: ledger, MaxFiles: 3})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := scope.Close(ctx); err != nil {
			t.Error(err)
		}
	})
	stage, err := scope.NewFile(ctx, stageBytes)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := stage.Write(ctx, []byte(content)); err != nil || n != len(content) {
		t.Fatalf("stage write: %d, %v", n, err)
	}
	full := func() {
		t.Helper()
		if f, err := scope.NewFile(ctx, 1); err == nil {
			t.Fatal("admitted another staged byte past the ledger capacity", f.Close(ctx))
		} else if e, ok := errors.AsType[errors.Error](err); !ok || e.Type != errors.TypeResourceExhausted {
			t.Fatalf("expected shared capacity refusal, got %v", err)
		}
	}
	type instance struct {
		db        *sqldb.DB
		dir, salt string
		marker    os.FileInfo
		grant     disk.Reservation
	}
	open := func(salt string, precreate bool) *instance {
		t.Helper()
		dir := filepath.Join(t.TempDir(), "spill")
		s := &instance{dir: dir, salt: salt}
		grant, err := ledger.Reserve(ctx, spillBytes)
		if err != nil {
			t.Fatal(err)
		}
		s.grant = grant
		if precreate {
			if err := os.Mkdir(dir, 0700); err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(dir, marker)
			if err := os.WriteFile(path, []byte(content), 0600); err != nil {
				t.Fatal(err)
			}
			var err error
			s.marker, err = os.Stat(path)
			if err != nil {
				t.Fatal(err)
			}
		}
		settings := url.Values{"threads": {"1"}, "memory_limit": {"16MiB"}, "temp_directory": {dir}, "max_temp_directory_size": {strconv.FormatInt(spillBytes, 10) + "B"}}
		db, err := sqldb.Open("duckdb", "?"+settings.Encode(), sqldb.NewDialect(sqldb.QuestionMark, sqldb.DoubleQuoteIdent))
		if err != nil {
			t.Fatal(err)
		}
		s.db = db
		t.Cleanup(func() {
			if s.db != nil {
				if err := s.db.Close(); err != nil {
					t.Error(err)
				}
			}
		})
		db.SetMaxOpenConns(1)
		// Use SET after Open so the driver's unordered DSN option loop cannot disable directory configuration.
		if _, err := db.Exec(ctx, safe.NewSafe("SET enable_external_access = false")); err != nil {
			t.Fatal(err)
		}
		var external bool
		var scratch, memory, cap string
		err = db.QueryRow(ctx, safe.NewSafe("SELECT current_setting('enable_external_access'), current_setting('temp_directory'), current_setting('memory_limit'), current_setting('max_temp_directory_size')")).Scan(&external, &scratch, &memory, &cap)
		if err != nil || external || scratch != dir || memory != "16.0 MiB" || cap != "96.0 MiB" {
			t.Fatalf("%s settings: external %t directory %q memory %q cap %q: %v", salt, external, scratch, memory, cap, err)
		}
		_, err = db.Exec(ctx, safe.NewSafe("CREATE TABLE probe AS SELECT i, md5(? || i::VARCHAR) AS k FROM range(?) r(i)"), salt, n)
		if err != nil {
			t.Fatalf("populate %s: %v", salt, err)
		}
		return s
	}
	inventory := func(s *instance) map[string]os.FileInfo { return spillInventory(t, s.dir) }
	populated := func(files map[string]os.FileInfo) bool {
		for name, info := range files {
			if name != marker && info.Size() > 0 {
				return true
			}
		}
		return false
	}
	sameFile := func(a, b os.FileInfo) bool { return os.SameFile(a, b) && a.Size() == b.Size() }
	check := func(s *instance) {
		t.Helper()
		var count, matched, distinctIDs int64
		err := s.db.QueryRow(ctx, safe.NewSafe("SELECT count(*), count(*) FILTER (WHERE k = md5(? || i::VARCHAR)), bit_count(bitstring_agg(i, 0::BIGINT, 1048575::BIGINT)) FROM probe"), s.salt).Scan(&count, &matched, &distinctIDs)
		if err != nil || count != n || matched != n || distinctIDs != n {
			t.Fatalf("%s read: rows %d matched %d distinct IDs %d: %v", s.salt, count, matched, distinctIDs, err)
		}
	}
	first, second := open("first", false), open("second", true)
	full()
	cacheDir := t.TempDir()
	const cacheBytes = 4 * sizes.KiB
	c, err := cache.New(ctx, cache.Args{Store: spillNoIO{}, Directory: cacheDir, MemoryBytes: sizes.KiB, DiskBytes: cacheBytes,
		Entries: 1, Handles: 1, Flights: 1, Waiters: 1, FetchTimeout: time.Minute, Ledger: ledger})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := c.Close(context.WithoutCancel(ctx)); err != nil {
			t.Error(err)
		}
	})
	payload := bytes.Repeat([]byte{0x73}, cacheBytes)
	source := spillSource{bytes.NewReader(payload)}
	pub := cache.PublishArgs{Object: model.ObjectRef{Location: "fixture/confirmed", Size: int64(len(payload)),
		Digest: sha256.Sum256(payload)}, Source: source}
	err = c.Publish(ctx, pub)
	if e, ok := errors.AsType[errors.Error](err); !ok || e.Type != errors.TypeResourceExhausted || source.Len() != len(payload) {
		t.Fatal("cache should refuse shared disk pressure before reading the confirmed object", err, source.Len())
	}
	check(first)
	before := inventory(second)
	if !populated(inventory(first)) || !populated(before) {
		t.Fatal("expected populated files in both private spill directories")
	}
	err = first.db.Close()
	first.db = nil
	if err != nil {
		t.Fatal(err)
	}
	if got := inventory(first); got != nil {
		t.Fatalf("first close left its native-created directory: %v", got)
	}
	if err := first.grant.Release(ctx); err != nil {
		t.Fatal(err)
	}
	replacement, err := scope.NewFile(ctx, spillBytes-cacheBytes)
	if err != nil {
		t.Fatal("first native ceiling did not return to the shared account", err)
	}
	if err := c.Publish(ctx, pub); err != nil || source.Len() != 0 {
		t.Fatal("cache did not reuse the remaining released space", err, source.Len())
	}
	full()
	after := inventory(second)
	if !maps.EqualFunc(before, after, sameFile) {
		t.Fatalf("first close changed second directory: before %v after %v", before, after)
	}
	check(second)
	// Do not exhaust this result: database/sql automatically closes Rows at EOF.
	rows, err := second.db.Query(ctx, safe.NewSafe("SELECT i, k = md5(? || i::VARCHAR) FROM probe WHERE i < 3 ORDER BY i"), second.salt)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := rows.Close(); err != nil {
			t.Error(err)
		}
	}()
	read := func(want int64) {
		t.Helper()
		if !rows.Next() {
			t.Fatalf("missing row %d: %v", want, rows.Err())
		}
		var id int64
		var matches bool
		if err := rows.Scan(&id, &matches); err != nil || id != want || !matches {
			t.Fatalf("row %d: got %d match %t: %v", want, id, matches, err)
		}
	}
	read(0)
	held := inventory(second)
	if !populated(held) {
		t.Fatal("no populated scratch with outstanding Rows")
	}
	err = second.db.Close()
	second.db = nil
	if err != nil {
		t.Fatal(err)
	}
	if got := inventory(second); !maps.EqualFunc(held, got, sameFile) {
		t.Fatalf("database close with outstanding Rows changed scratch files: before %v after %v", held, got)
	}
	read(1)
	full()
	if err := rows.Close(); err != nil {
		t.Fatal(err)
	}
	if got := inventory(second); len(got) != 1 || got[marker] == nil || !sameFile(second.marker, got[marker]) {
		t.Fatalf("closing Rows did not leave only the original fixture marker: %v", got)
	}
	if data, err := os.ReadFile(filepath.Join(second.dir, marker)); err != nil || string(data) != content {
		t.Fatalf("fixture marker changed: %q, %v", data, err)
	}
	if err := second.grant.Release(ctx); err != nil {
		t.Fatal(err)
	}
	reused, err := ledger.Reserve(ctx, spillBytes)
	if err != nil {
		t.Fatal("second ceiling unavailable after Rows and scratch cleanup", err)
	}
	full()
	data := make([]byte, len(content))
	if n, err := stage.ReadAt(ctx, data, 0); err != nil || n != len(data) || string(data) != content {
		t.Fatal("native cleanup changed the independently staged file", n, err)
	}
	if err := errors.Join(reused.Release(ctx), replacement.Close(ctx), stage.Close(ctx)); err != nil {
		t.Fatal(err)
	}
	if err := c.Publish(ctx, pub); err != nil {
		t.Fatal("native cleanup lost the resident entry; its publication source is already exhausted", err)
	}
	files, err := filepath.Glob(filepath.Join(cacheDir, "*", "*"))
	if err != nil || len(files) != 1 {
		t.Fatal("expected one cache spill after native and staging cleanup", files, err)
	}
	if data, err := os.ReadFile(files[0]); err != nil || !bytes.Equal(data, payload) {
		t.Fatal("native or staging cleanup changed the confirmed cache bytes", err)
	}
	if r, err := ledger.Reserve(ctx, capacity-cacheBytes+1); err == nil {
		t.Fatal("the resident cache spill lost its charge", r.Release(ctx))
	} else if e, ok := errors.AsType[errors.Error](err); !ok || e.Type != errors.TypeResourceExhausted {
		t.Fatal(err)
	}
	if err := c.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if files, err := os.ReadDir(cacheDir); err != nil || len(files) != 0 {
		t.Fatal("cache close left its private scope or files behind", files, err)
	}
	all, err := ledger.Reserve(ctx, capacity)
	if err != nil {
		t.Fatal("remaining fixture charges after all owners closed", err)
	}
	if err := all.Release(ctx); err != nil {
		t.Fatal(err)
	}
}

// TestDisposableSpill contrasts a native sort, nullable grouping, exact decimal aggregates, distinct-count HAVING, DISTINCT,
// partitioned windows, composite missing-parent probes, MERGE match counts and ordinary and null-safe joins at three
// scratch limits. It checks each
// window row's rank, peer count, following row and sum over a frame that drops all but one preceding row.
// Refusal must leave the session's temporary table readable. The explicit rollback fixture also checks a second
// table that received the first table's provisional value. Native close must leave no populated scratch file.
// The peak metric is not a physical quota or a ledger charge.
func TestDisposableSpill(t *testing.T) {
	t.Parallel()
	const n = 1048576
	const pivot = 17
	key := md5.Sum([]byte(strconv.Itoa(pivot)))
	rank := 0
	for i := range n {
		h := md5.Sum([]byte(strconv.Itoa(i)))
		if c := bytes.Compare(h[:], key[:]); c < 0 || c == 0 && i < pivot {
			rank++
		}
	}
	sortQuery := safe.NewSafe("SELECT i FROM range(?) r(i) ORDER BY md5(i::VARCHAR), i OFFSET ? LIMIT 1")
	sortArgs := []any{n, rank}
	joinQuery := safe.NewSafe(`SELECT count(*) FROM
		(SELECT CASE WHEN i % 4 <> 0 THEN md5((i // 2)::VARCHAR) END AS k FROM range(?) l(i)) lhs
		JOIN (SELECT CASE WHEN i % 4 <> 0 THEN md5((i // 2)::VARCHAR) END AS k FROM range(?, ?) r(i)) rhs
		ON lhs.k = rhs.k`)
	// Each four overlapping positions contain a NULL, a singleton and a duplicate pair: 1 + 2*2 matches.
	joinArgs := []any{n, n / 2, n + n/2}
	fullQuery := safe.NewSafe(`SELECT CAST(
		count(*) FILTER (WHERE l.i IS NOT NULL AND r.i IS NOT NULL) = ? AND
		count(*) FILTER (WHERE r.i IS NULL) = ? AND count(*) FILTER (WHERE l.i IS NULL) = ? AS BIGINT)
		FROM (SELECT i, CASE WHEN i % 4 <> 0 THEN md5((i // 2)::VARCHAR) END AS k FROM range(?) t(i)) l
		FULL JOIN (SELECT i, CASE WHEN i % 4 <> 0 THEN md5((i // 2)::VARCHAR) END AS k FROM range(?, ?) t(i)) r
		ON l.k = r.k`)
	// The right range omits the first n/4 left rows and shares the same upper bound.
	// Its NULL keys are unmatched even in the overlap; use the non-NULL input ordinals to classify each output.
	const overlap = 3 * n / 4
	fullArgs := []any{5 * overlap / 4, n - overlap + overlap/4, overlap / 4, n, n / 4, n}
	nullJoin := safe.NewSafe(`SELECT CAST(
		count(*) FILTER (WHERE l.k IS NULL AND r.k IS NULL) = 6 AND
		count(*) FILTER (WHERE l.i = r.i AND l.k IS NOT NULL) = ? AND count(*) = ? AS BIGINT)
		FROM (SELECT i, CASE WHEN i >= 2 THEN md5(i::VARCHAR) END AS k FROM range(?) t(i)) l
		JOIN (SELECT i, CASE WHEN i < ? THEN md5(i::VARCHAR) END AS k FROM range(?, ?) t(i)) r
		ON l.k IS NOT DISTINCT FROM r.k`)
	// NULL keys lie outside the overlap: two left inputs match three right inputs in addition to the shared ordinals.
	nullArgs := []any{n / 2, n/2 + 6, n, n + n/2 - 3, n / 2, n + n/2}
	foreignQuery := safe.NewSafe(`SELECT CAST(count(*) = ? AND sum(i) = ? AS BIGINT)
		FROM (SELECT i, CASE WHEN i % 4 <> 0 THEN md5((i // 4)::VARCHAR) END AS a,
			CASE WHEN i % 4 <> 3 THEN i % 4 END AS b FROM range(?) t(i)) child
		WHERE child.a IS NOT NULL AND child.b IS NOT NULL AND NOT EXISTS (
			SELECT 1 FROM (SELECT md5(k::VARCHAR) AS a, 1 + k % 2 AS b FROM range(?) t(k)) parent
			WHERE child.a = parent.a AND child.b = parent.b)`)
	// One non-NULL pair per quartet has no parent: ordinal 4k+2 in even quartets, 4k+1 in odd ones.
	const parents = n / 4
	foreignArgs := []any{parents, 2*int64(parents)*(parents-1) + 3*parents/2, n, parents}
	mergeQuery := safe.NewSafe(`SELECT count(*) FROM (
		SELECT s.i, count(t.pos) AS matches, CASE WHEN count(t.pos) = 1 THEN min(t.pos) END AS only_pos
		FROM (SELECT i, md5(i::VARCHAR) AS k FROM range(?) r(i)) s
		LEFT JOIN (SELECT j AS pos, md5((4*(j//3) + CASE WHEN j%3 = 0 THEN 0 ELSE 2 END)::VARCHAR) AS k
			FROM range(?) r(j)) t ON s.k = t.k GROUP BY s.i
	) observed WHERE matches = CASE i%4 WHEN 0 THEN 1 WHEN 2 THEN 2 ELSE 0 END
		AND only_pos IS NOT DISTINCT FROM CASE WHEN i%4 = 0 THEN 3*(i//4) END`)
	// Three consecutive target positions match four source rows: one exact position, no match, two matches, none.
	const mergeSources = n / 4
	mergeArgs := []any{mergeSources, 3 * mergeSources / 4}
	groupQuery := safe.NewSafe(`SELECT sum(c*c) FROM (
		SELECT count(*) AS c FROM (
			SELECT CASE WHEN i % 4 <> 0 THEN md5((i // 2)::VARCHAR) END AS k FROM range(?) r(i)
		) keys GROUP BY k
	) groups`)
	// One NULL group of n/4 rows; each four input rows add a singleton and a pair.
	const groupSquares = (n/4)*(n/4) + 5*n/4
	havingQuery := safe.NewSafe(`SELECT CAST(count(*) = ? AND sum(ordinal) = ? AS BIGINT) FROM (
		SELECT min(k) AS ordinal FROM (
			SELECT i % ? AS k, i // ? AS pass FROM range(?) t(i)
		) keys GROUP BY md5(k::VARCHAR)
		HAVING count(DISTINCT CASE k % 4 WHEN 0 THEN NULL WHEN 1 THEN 0 WHEN 2 THEN pass % 2 ELSE pass END) = 2
	) retained`)
	// Each key occurs once in each of four disjoint passes. Only keys 2,6,10,... have two distinct non-NULL values.
	const havingKeys = 1 << 17
	const retained = havingKeys / 4
	havingArgs := []any{retained, int64(2) * retained * retained, havingKeys, havingKeys, 4 * havingKeys}
	decimalQuery := safe.NewSafe(`SELECT count(*) FROM (
		SELECT min(k) AS ordinal, count(*) AS inputs, count(v) AS present, min(v) AS lo, max(v) AS hi
		FROM (SELECT k, CASE WHEN k % 4 = 0 THEN NULL
			WHEN pass = 0 THEN CAST(? AS DECIMAL(38,2)) WHEN pass = 3 THEN CAST(? AS DECIMAL(38,2))
			ELSE CAST(? AS DECIMAL(38,2)) END AS v
			FROM (SELECT i % ? AS k, i // ? AS pass FROM range(?) t(i)) passes
		) vals GROUP BY md5(k::VARCHAR)
	) groups WHERE inputs = 4 AND CASE WHEN ordinal % 4 = 0 THEN present = 0 AND lo IS NULL AND hi IS NULL
		ELSE present = 4 AND lo::VARCHAR = ? AND hi::VARCHAR = ? END`)
	// All three values would round to the same binary64 value. Every fourth group has only NULLs.
	const decimalKeys = 1 << 18
	const whole = "-999999999999999999999999999999999999."
	const low, mid, high = whole + "99", whole + "98", whole + "97"
	decimalArgs := []any{low, high, mid, decimalKeys, decimalKeys, 4 * decimalKeys, low, high}
	sumQuery := safe.NewSafe(`SELECT count(*) FROM (
		SELECT min(k) AS ordinal, count(*) AS inputs, sum(v) AS total, sum(DISTINCT v) AS unique_total
		FROM (SELECT k, CASE WHEN k % 4 = 0 THEN NULL
			WHEN pass < 2 THEN CAST(? AS DECIMAL(38,2)) WHEN pass = 2 THEN CAST(? AS DECIMAL(38,2))
			ELSE CAST(0.01 AS DECIMAL(38,2)) END AS v
			FROM (SELECT i % ? AS k, i // ? AS pass FROM range(?) t(i)) passes
		) vals GROUP BY md5(k::VARCHAR)
	) groups WHERE inputs = 4 AND CASE WHEN ordinal % 4 = 0 THEN total IS NULL AND unique_total IS NULL
		ELSE total::VARCHAR = ? AND unique_total::VARCHAR = '0.01' END`)
	// Two equal positive amounts on separate passes, their negative, and one cent; all partial sums fit precision 38.
	const amount = "1000000000000000000000000000000000"
	sumArgs := []any{amount + ".00", "-" + amount + ".00", decimalKeys, decimalKeys, 4 * decimalKeys, amount + ".01"}
	distinctQuery := safe.NewSafe(`SELECT CAST(count(*) = ? AND count(k) = ? AS BIGINT) FROM (
		SELECT DISTINCT CASE WHEN i % 4 <> 0 THEN md5((i // 2)::VARCHAR) END AS k FROM range(?) t(i)
	) keys`)
	// Each quartet contributes two distinct non-NULL keys, but all quartets share one NULL.
	distinctArgs := []any{n/2 + 1, n / 2, n}
	windowQuery := safe.NewSafe(`SELECT count(*) FROM (
		SELECT i, row_number() OVER (PARTITION BY k ORDER BY i DESC) AS position,
			lead(i) OVER (PARTITION BY k ORDER BY i DESC) AS following_ordinal,
			count(*) OVER (PARTITION BY k ORDER BY i // 8 DESC RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS through_peers,
			sum(i) OVER (PARTITION BY k ORDER BY i DESC ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS adjacent
		FROM (SELECT i, CASE WHEN i % 4 <> 0 THEN md5((i // 4)::VARCHAR) END AS k FROM range(?) t(i)) keys
	) ranked WHERE position = CASE WHEN i % 4 = 0 THEN ? - i // 4 ELSE 4 - i % 4 END
		AND through_peers = CASE WHEN i % 4 = 0 THEN ? - 2 * (i // 8) ELSE 3 END
		AND following_ordinal IS NOT DISTINCT FROM CASE
			WHEN i = 0 OR i % 4 = 1 THEN NULL WHEN i % 4 = 0 THEN i-4 ELSE i-1 END
		AND adjacent = CASE WHEN i = ? OR i % 4 = 3 THEN i WHEN i % 4 = 0 THEN 2*i+4 ELSE 2*i+1 END`)
	// In the NULL partition the RANGE frame advances by two peers at once. Each other partition is one three-row peer group.
	// In descending order a predecessor is four ordinals away for the NULL key, one for the other keys.
	windowArgs := []any{n, n / 4, n / 4, n - 4}
	tests := []spillCase{
		{"Success: bounded sort spill", sortQuery, sortArgs, 64 * sizes.MiB, pivot, false},
		{"Error: sort exceeds a positive spill ceiling", sortQuery, sortArgs, sizes.MiB, 0, true},
		{"Error: sort without spill space", sortQuery, sortArgs, 0, 0, true},
		{"Success: bounded join spill", joinQuery, joinArgs, 128 * sizes.MiB, 5 * n / 8, false},
		{"Error: join exceeds a positive spill ceiling", joinQuery, joinArgs, sizes.MiB, 0, true},
		{"Error: join without spill space", joinQuery, joinArgs, 0, 0, true},
		{"Success: bounded full join preserves unmatched inputs", fullQuery, fullArgs, 128 * sizes.MiB, 1, false},
		{"Error: full join exceeds a positive spill ceiling", fullQuery, fullArgs, sizes.MiB, 0, true},
		{"Error: full join without spill space", fullQuery, fullArgs, 0, 0, true},
		{"Success: spilled null-safe join matches every NULL pair", nullJoin, nullArgs, 128 * sizes.MiB, 1, false},
		{"Error: null-safe join exceeds a positive spill ceiling", nullJoin, nullArgs, sizes.MiB, 0, true},
		{"Error: null-safe join without spill space", nullJoin, nullArgs, 0, 0, true},
		{"Success: spilled composite probe counts only unmatched complete child keys", foreignQuery, foreignArgs, 128 * sizes.MiB, 1, false},
		{"Error: composite probe exceeds a positive spill ceiling", foreignQuery, foreignArgs, sizes.MiB, 0, true},
		{"Error: composite probe without spill space", foreignQuery, foreignArgs, 0, 0, true},
		{"Success: spilled MERGE match scan returns an ordinal only for singleton matches", mergeQuery, mergeArgs, 256 * sizes.MiB, mergeSources, false},
		{"Error: MERGE match scan exceeds a positive spill ceiling", mergeQuery, mergeArgs, sizes.MiB, 0, true},
		{"Error: MERGE match scan without spill space", mergeQuery, mergeArgs, 0, 0, true},
		{"Success: bounded aggregate spill", groupQuery, []any{n}, 128 * sizes.MiB, groupSquares, false},
		{"Error: aggregate exceeds a positive spill ceiling", groupQuery, []any{n}, sizes.MiB, 0, true},
		{"Error: aggregate without spill space", groupQuery, []any{n}, 0, 0, true},
		{"Success: spilled HAVING counts distinct values across input passes", havingQuery, havingArgs, 128 * sizes.MiB, 1, false},
		{"Error: distinct-count HAVING exceeds a positive spill ceiling", havingQuery, havingArgs, sizes.MiB, 0, true},
		{"Error: distinct-count HAVING without spill space", havingQuery, havingArgs, 0, 0, true},
		{"Success: spilled decimal extrema retain adjacent cents and all-NULL groups", decimalQuery, decimalArgs, 256 * sizes.MiB, decimalKeys, false},
		{"Error: decimal extrema exceed a positive spill ceiling", decimalQuery, decimalArgs, sizes.MiB, 0, true},
		{"Error: decimal extrema without spill space", decimalQuery, decimalArgs, 0, 0, true},
		{"Success: spilled decimal sums distinguish repeated and distinct amounts", sumQuery, sumArgs, 256 * sizes.MiB, decimalKeys, false},
		{"Error: decimal sums exceed a positive spill ceiling", sumQuery, sumArgs, sizes.MiB, 0, true},
		{"Error: decimal sums without spill space", sumQuery, sumArgs, 0, 0, true},
		{"Success: spilled DISTINCT retains exactly one NULL", distinctQuery, distinctArgs, 128 * sizes.MiB, 1, false},
		{"Error: DISTINCT exceeds a positive spill ceiling", distinctQuery, distinctArgs, sizes.MiB, 0, true},
		{"Error: DISTINCT without spill space", distinctQuery, distinctArgs, 0, 0, true},
		{"Success: bounded window spill preserves every partition rank", windowQuery, windowArgs, 128 * sizes.MiB, n, false},
		{"Error: window exceeds a positive spill ceiling", windowQuery, windowArgs, sizes.MiB, 0, true},
		{"Error: window without spill space", windowQuery, windowArgs, 0, 0, true},
	}
	for _, test := range tests {
		test.check(t, false)
	}
	rollback := spillCase{"Error: sort exhausts spill after linked edits to two tables", sortQuery, sortArgs, sizes.MiB, 0, true}
	rollback.check(t, true)
}

// spillCase selects a single query, its native temporary-space ceiling and the expected result or refusal.
type spillCase struct {
	name    string
	query   safe.Query
	args    []any
	cap     int64
	want    int64
	wantErr bool
}

// check closes this case's database and inspects its spill directory before the next case opens another database.
// With edit set, it observes an update and its dependent insert before forcing the refusal, then verifies both
// tables' original contents after rollback on the same session.
func (test spillCase) check(t *testing.T, edit bool) {
	t.Helper()
	dir := t.TempDir()
	spill, profile := filepath.Join(dir, "spill"), filepath.Join(dir, "profile.json")
	settings := url.Values{"threads": {"1"}, "memory_limit": {"32MiB"}, "temp_directory": {spill}, "max_temp_directory_size": {strconv.FormatInt(test.cap, 10) + "B"}}
	db, err := sqldb.Open("duckdb", "?"+settings.Encode(), sqldb.NewDialect(sqldb.QuestionMark, sqldb.DoubleQuoteIdent))
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
		if used, err := populatedScratch(spill); err != nil || used {
			t.Errorf("%s: populated scratch after native close: %t, %v", test.name, used, err)
		}
	}()
	db.SetMaxOpenConns(1)
	if test.wantErr {
		if _, err := db.Exec(t.Context(), safe.NewSafe("CREATE TEMP TABLE session_marker AS SELECT 17 AS value")); err != nil {
			t.Fatal(err)
		}
	}
	if edit {
		if _, err := db.Exec(t.Context(), safe.NewSafe("CREATE TEMP TABLE audit AS SELECT value FROM session_marker")); err != nil {
			t.Fatal(test.name, err)
		}
	}
	if _, err := db.Exec(t.Context(), safe.NewSafe("SET enable_profiling = 'json'")); err != nil {
		t.Fatalf("%s: enable profiler: %v", test.name, err)
	}
	if _, err := db.Exec(t.Context(), safe.NewSafe("SET profiling_output = ?"), profile); err != nil {
		t.Fatalf("%s: set profile destination: %v", test.name, err)
	}
	var got int64
	run := db.QueryRow
	var tx *sqldb.Tx
	auditMatches := safe.NewSafe(`SELECT count(*) = ? AND count(*) FILTER (WHERE value = 17) = 1
		AND count(*) FILTER (WHERE value = 23) = ? FROM audit`)
	if edit {
		tx, err = db.BeginTx(t.Context(), nil)
		if err != nil {
			t.Fatal(test.name, err)
		}
		defer func() {
			if tx != nil {
				if err := tx.Rollback(); err != nil {
					t.Error(test.name, err)
				}
			}
		}()
		run = tx.QueryRow
		if err := run(t.Context(), safe.NewSafe("UPDATE session_marker SET value = 23 RETURNING value")).Scan(&got); err != nil || got != 23 {
			t.Fatal(test.name, "provisional update", got, err)
		}
		if _, err := tx.Exec(t.Context(), safe.NewSafe("INSERT INTO audit SELECT value FROM session_marker")); err != nil {
			t.Fatal(test.name, "dependent insert", err)
		}
		var matches bool
		if err := run(t.Context(), auditMatches, 2, 1).Scan(&matches); err != nil || !matches {
			t.Fatal(test.name, "provisional audit rows", err)
		}
	}
	err = run(t.Context(), test.query, test.args...).Scan(&got)
	if test.wantErr {
		var d *duck.Error
		if !errors.As(err, &d) || d.Type != duck.ErrorTypeOutOfMemory {
			t.Fatalf("%s: expected native out-of-memory refusal without a result, got %d, %v", test.name, got, err)
		}
		if tx != nil {
			err := tx.Rollback()
			tx = nil
			if err != nil {
				t.Fatal(test.name, "rollback after native refusal", err)
			}
		}
		if err := db.QueryRow(t.Context(), safe.NewSafe("SELECT value FROM session_marker")).Scan(&got); err != nil || got != 17 {
			t.Fatalf("%s: session-local marker unreadable after refusal: %d, %v", test.name, got, err)
		}
		if edit {
			var restored bool
			if err := db.QueryRow(t.Context(), auditMatches, 1, 0).Scan(&restored); err != nil || !restored {
				t.Fatal(test.name, "rollback did not restore the original audit row", err)
			}
		}
		return
	}
	if err != nil || got != test.want {
		t.Fatalf("%s: got %d, want %d: %v", test.name, got, test.want, err)
	}
	raw, err := os.ReadFile(profile)
	if err != nil {
		t.Fatal(err)
	}
	var metrics struct {
		System struct {
			Peak uint64 `json:"peak_temp_dir_size"`
		} `json:"system"`
	}
	if err := json.Unmarshal(raw, &metrics); err != nil || metrics.System.Peak == 0 || metrics.System.Peak > uint64(test.cap) {
		t.Fatalf("%s: invalid native peak spill %d, %v", test.name, metrics.System.Peak, err)
	}
	t.Logf("%s: DuckDB reported %d peak temporary bytes under its %d-byte limit", test.name, metrics.System.Peak, test.cap)
}
