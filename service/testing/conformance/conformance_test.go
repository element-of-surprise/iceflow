package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/gostdlib/base/context"
	"github.com/gostdlib/base/errors"
	"github.com/gostdlib/base/values/isset"
	"github.com/gostdlib/base/values/sizes"
)

// BenchmarkSortRows measures unordered-result normalization without database, JSON or cell conversion costs.
func BenchmarkSortRows(b *testing.B) {
	for _, n := range []int{1, 1024} {
		b.Run(fmt.Sprintf("rows=%d", n), func(b *testing.B) {
			src := make([][]isset.String, n)
			for i := range src {
				key := (i * 509) % 127
				src[i] = make([]isset.String, 2)
				if i%11 != 0 {
					src[i][0] = src[i][0].Set(fmt.Sprintf("%03d", key))
				}
				src[i][1] = src[i][1].Set(fmt.Sprint(key % 5))
			}
			rows := make([][]isset.String, n)
			b.ReportAllocs()
			for b.Loop() {
				copy(rows, src)
				sortRows(rows)
			}
		})
	}
}

// TestCorpusFlags keeps backend, evidence and inventory options scoped to commands that honor them.
func TestCorpusFlags(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name, command string
		args          []string
		wantErr       bool
	}{
		{"Success: compare names its target and report", "compare", []string{"-target", "./target", "-report", "report"}, false},
		{"Success: compare selects one group for its target", "compare", []string{"-case", "one", "-target", "./target"}, false},
		{"Error: compare cannot select multiple groups", "compare", []string{"-case", "one", "-case", "two", "-target", "./target"}, true},
		{"Error: compare cannot select a target through PATH", "compare", []string{"-target", "target"}, true},
		{"Error: compare has no default target", "compare", nil, true},
		{"Success: select exact reference case", "reference", []string{"-case", "one", "-isolation-tester", "./tester"}, false},
		{"Success: regenerate lock from local archive", "fetch", []string{"-archive", "pin.tar.bz2", "-write-lock"}, false},
		{"Error: reference cannot compare a target", "reference", []string{"-target", "./target"}, true},
		{"Error: verification cannot emit a report", "verify", []string{"-report", "report"}, true},
		{"Error: stamping cannot regenerate a lock", "stamp", []string{"-write-lock"}, true},
		{"Error: regression comparison cannot run an isolation tester", "compare", []string{"-isolation-tester", "./tester"}, true},
	} {
		if _, err := parseCorpusFlags(test.command, test.args); (err != nil) != test.wantErr {
			t.Errorf("%s: err %v, wantErr %t", test.name, err, test.wantErr)
		}
	}
}

// TestIsolationTesterPath distinguishes a caller-selected executable path from a name that exec would search for.
func TestIsolationTesterPath(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name, path string
		wantErr    bool
	}{
		{"Success: explicit current directory", "./isolationtester", false},
		{"Success: relative build directory", "build/isolationtester", false},
		{"Success: absolute build path", filepath.Join(t.TempDir(), "isolationtester"), false},
		{"Error: bare name could launch a different binary", "isolationtester", true},
	} {
		args := isolationArgs{dsn: "local", cache: "cache", tester: test.path, test: isolationCase{ID: "spec"}}
		if err := args.validate(); (err != nil) != test.wantErr {
			t.Errorf("%s: err %v, wantErr %t", test.name, err, test.wantErr)
		}
	}
}

// TestTranscriptMatch checks exact output and the first failing byte offset across arbitrary write boundaries.
func TestTranscriptMatch(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name    string
		writes  []string
		wantErr bool
		short   bool
		offset  int
	}{
		{"Success: arbitrary chunk boundaries", []string{"a", "", "bc"}, false, false, 3},
		{"Error: truncated transcript", []string{"ab"}, false, true, 2},
		{"Error: changed byte in later chunk", []string{"a", "bx"}, true, false, 2},
		{"Error: extra diagnostic after complete match", []string{"abc", "\n"}, true, false, 3},
		{"Error: extra byte in the matching chunk", []string{"abc\n"}, true, false, 3},
	} {
		m := transcriptMatch{expected: []byte("abc")}
		var err error
		for _, p := range test.writes {
			if _, err = m.Write([]byte(p)); err != nil {
				break
			}
		}
		if m.offset != test.offset || (err != nil) != test.wantErr || err == nil && (m.offset != len(m.expected)) != test.short ||
			test.wantErr && !errors.Is(err, transcriptMismatch(test.offset)) {
			t.Errorf("%s: offset %d, err %v", test.name, m.offset, err)
		}
	}
}

// TestTesterDigest checks the digest of a multi-buffer binary file and refuses non-file inputs without a digest.
func TestTesterDigest(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	path := filepath.Join(dir, "tester")
	body := bytes.Repeat([]byte{0, 0xff, '\n'}, 32*sizes.KiB)
	if err := os.WriteFile(path, body, 0600); err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name, path, want string
		wantErr          bool
	}{
		{"Success: every binary byte is hashed", path, digest(body), false},
		{"Error: null device is not an empty binary", os.DevNull, "", true},
		{"Error: missing selected build", filepath.Join(dir, "missing"), "", true},
	} {
		got, err := testerDigest(t.Context(), test.path)
		if got != test.want || (err != nil) != test.wantErr {
			t.Errorf("%s: digest %q, err %v", test.name, got, err)
		}
	}
}

// TestTesterImageDigest checks that changed or canceled executable input cannot supply reference provenance.
func TestTesterImageDigest(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name string
		size int64
		stop bool
		left int
	}{
		{"Error: growth reads only the first excess byte", 1, false, 2},
		{"Error: executable ends before its observed size", 5, false, 0},
		{"Error: final executable bytes arrive with cancellation", 4, true, 0},
	} {
		ctx, cancel := context.WithCancel(t.Context())
		r := strings.NewReader("abcd")
		sum, err := testerImageDigest(ctx, corpusRead(func(p []byte) (int, error) {
			n, err := r.Read(p)
			if test.stop {
				cancel()
				err = io.EOF
			}
			return n, err
		}), test.size)
		cancel()
		if sum != "" || err == nil || test.stop && !errors.Is(err, context.Canceled) || r.Len() != test.left {
			t.Errorf("%s: digest %q, unread %d, err %v", test.name, sum, r.Len(), err)
		}
	}
}

// TestSelectCase checks exact selection across both suites without falling back to a full run or an empty comparison.
func TestSelectCase(t *testing.T) {
	t.Parallel()
	reg := []regressionCase{{ID: "ddl"}, {ID: "ddl-reg"}}
	iso := []isolationCase{{ID: "ddl-iso"}, {ID: "ddl-other"}}
	for _, test := range []struct {
		name, id       string
		allowIsolation bool
		reg            []regressionCase
		iso            []isolationCase
		wantErr        bool
	}{
		{"Success: reference regression", "ddl-reg", true, reg[1:], nil, false},
		{"Success: compare regression", "ddl-reg", false, reg[1:], nil, false},
		{"Success: reference isolation", "ddl-iso", true, nil, iso[:1], false},
		{"Error: compare isolation cannot produce an empty success report", "ddl-iso", false, reg, iso, true},
		{"Error: shared prefix selects neither", "ddl-", true, reg, iso, true},
	} {
		m := caseManifest{Regression: reg, Isolation: iso}
		err := m.selectCase(test.id, test.allowIsolation)
		if (err != nil) != test.wantErr || !reflect.DeepEqual(m.Regression, test.reg) || !reflect.DeepEqual(m.Isolation, test.iso) {
			t.Errorf("%s: selected %v / %v: %v", test.name, m.Regression, m.Isolation, err)
		}
	}
}

// BenchmarkMissingRegions measures sparse coverage accounting without reading any corpus file.
func BenchmarkMissingRegions(b *testing.B) {
	const lines = 1_000_000
	spans := []sourceSpan{{First: lines, Last: lines}, {First: 1, Last: 3}, {First: 2, Last: 4}}
	b.ReportAllocs()
	for b.Loop() {
		gaps := 0
		for first, last := range missingRegions(lines, spans) {
			if first != 5 || last != lines-1 {
				b.Fatalf("unexpected gap %d-%d", first, last)
			}
			gaps++
		}
		if gaps != 1 {
			b.Fatalf("got %d gaps", gaps)
		}
	}
}

// TestCorpusGaps distinguishes selected transcripts from source coverage, including exclusions and alternate outputs.
func TestCorpusGaps(t *testing.T) {
	t.Parallel()
	lock := corpusLock{Files: []sourceFile{
		{Path: "a.sql", Suite: "regression", Lines: 4}, {Path: "a.out", Suite: "expected", Lines: 5},
		{Path: "a_1.out", Suite: "expected", Lines: 3}, {Path: "b.spec", Suite: "isolation", Lines: 1},
		{Path: "b.out", Suite: "isolation-expected", Lines: 6}, {Path: "locale.out", Suite: "locale-expected", Lines: 1},
	}}
	m := caseManifest{Regression: []regressionCase{{Sources: []sourceSpan{{Path: "a.sql", First: 1, Last: 1}},
		Expected: []sourceSpan{{Path: "a.out", First: 1, Last: 3}, {Path: "a.out", First: 2, Last: 4}}}},
		Unsupported: []exclusion{{Source: sourceSpan{Path: "a.sql", First: 2, Last: 3}}},
		Isolation:   []isolationCase{{Source: sourceSpan{Path: "b.spec", First: 1, Last: 1}, Expected: sourceSpan{Path: "b.out", First: 1, Last: 6}}}}
	type gap struct {
		label, path string
		first, last int
	}
	var got []gap
	source, transcript := corpusGaps(lock, m, func(label, path string, first, last int) {
		got = append(got, gap{label, path, first, last})
	})
	want := []gap{{"unclassified", "a.sql", 4, 4}, {"unselected-transcript", "a.out", 5, 5}, {"unselected-transcript", "a_1.out", 1, 3}}
	if source != (gapCounts{2, 1, 1}) || transcript != (gapCounts{3, 2, 4}) || !slices.Equal(got, want) {
		t.Fatalf("source %+v, transcript %+v, gaps %v", source, transcript, got)
	}
}

// TestMissingRegions checks source line accounting at both file boundaries and across out-of-order overlaps.
func TestMissingRegions(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		lines int
		spans []sourceSpan
		want  [][2]int
	}{
		{"Success: whole file missing", 3, nil, [][2]int{{1, 3}}},
		{"Success: complete file", 3, []sourceSpan{{First: 1, Last: 3}}, nil},
		{"Success: duplicates, nested spans and adjacency do not reopen a gap", 10, []sourceSpan{
			{First: 7, Last: 7}, {First: 2, Last: 6}, {First: 2, Last: 6}, {First: 4, Last: 4},
		}, [][2]int{{1, 1}, {8, 10}}},
		{"Success: leading, interior and trailing gaps", 9, []sourceSpan{
			{First: 7, Last: 8}, {First: 4, Last: 5}, {First: 2, Last: 4},
		}, [][2]int{{1, 1}, {6, 6}, {9, 9}}},
	}
	for _, test := range tests {
		original := slices.Clone(test.spans)
		var got [][2]int
		for first, last := range missingRegions(test.lines, test.spans) {
			got = append(got, [2]int{first, last})
		}
		if !reflect.DeepEqual(got, test.want) || !slices.Equal(test.spans, original) {
			t.Errorf("%s: got %v, want %v; spans after iteration %v", test.name, got, test.want, test.spans)
		}
	}
}

// TestMissingRegionsModel compares every ordered list of up to three spans on a five-line file against a line bitmap.
// It checks maximal gap boundaries and order independently of interval sorting or merging.
func TestMissingRegionsModel(t *testing.T) {
	t.Parallel()
	const lines = 5
	var spans [3]sourceSpan
	var visit func(int, [lines]bool)
	visit = func(n int, covered [lines]bool) {
		var want [][2]int
		for i := 0; i < lines; {
			if covered[i] {
				i++
				continue
			}
			first := i + 1
			for i < lines && !covered[i] {
				i++
			}
			want = append(want, [2]int{first, i})
		}
		before := spans
		var got [][2]int
		for first, last := range missingRegions(lines, spans[:n]) {
			got = append(got, [2]int{first, last})
		}
		if !slices.Equal(got, want) || spans != before {
			t.Fatalf("spans %v: got gaps %v, want %v; spans after iteration %v", before[:n], got, want, spans[:n])
		}
		if n == len(spans) {
			return
		}
		for first := 1; first <= lines; first++ {
			next := covered
			for last := first; last <= lines; last++ {
				spans[n] = sourceSpan{First: first, Last: last}
				next[last-1] = true
				visit(n+1, next)
			}
		}
	}
	visit(0, [lines]bool{})
}

// TestAdapterEnv keeps target configuration but never passes the selected or default oracle setting or libpq hints.
func TestAdapterEnv(t *testing.T) {
	t.Parallel()
	env := []string{"PATH=/bin", "PRIVATE_ORACLE=fixture", "ICEFLOW_TEST_PG_DSN=fixture", "PGHOST=/test", "PGSERVICE=fixture", "ICEFLOW_CASE_SEED=/seed"}
	if got := adapterEnv(env, "PRIVATE_ORACLE"); !reflect.DeepEqual(got, []string{"PATH=/bin", "ICEFLOW_CASE_SEED=/seed"}) {
		t.Fatalf("unexpected target environment: %v", got)
	}
}

// TestOracleConfig checks the parsed destination without dialing. It runs serially to isolate libpq environment defaults.
func TestOracleConfig(t *testing.T) {
	t.Setenv("PGHOST", "/tmp/ambient-oracle")
	t.Setenv("PGPASSWORD", "")
	t.Setenv("PGPASSFILE", filepath.Join(t.TempDir(), "absent"))
	t.Setenv("PGSERVICE", "")
	t.Setenv("PGSSLMODE", "disable")
	tests := []struct {
		name, dsn string
		wantErr   bool
	}{
		{"Success: single local socket directory", "host=/tmp/iceflow-oracle", false},
		{"Error: missing DSN must not select the ambient socket", "", true},
		{"Error: whitespace DSN must not select the ambient socket", " \t\n", true},
		{"Error: loopback TCP is not a Unix socket", "host=127.0.0.1", true},
		{"Error: TCP fallback after a socket", "host=/tmp/iceflow-oracle,127.0.0.1", true},
		{"Error: local socket with a configured password", "host=/tmp/iceflow-oracle password=fixture", true},
	}
	for _, test := range tests {
		cfg, err := oracleConfig(test.dsn)
		if (err != nil) != test.wantErr || test.wantErr && cfg != nil || !test.wantErr && (cfg == nil || cfg.Host != "/tmp/iceflow-oracle") {
			t.Errorf("%s: usable configuration=%t, err=%v", test.name, cfg != nil, err)
		}
	}
}

// TestManifestOutputSpan requires a correctly paired transcript even when unrelated expected bytes hash correctly,
// and refuses regression observation obligations that repeat a relation or cannot name one in the reference profile.
// Both suites must justify adaptations and name distinct declared features. Exclusions may not disguise required features.
// Regression may select partial spans; isolation must cover whole files.
func TestManifestOutputSpan(t *testing.T) {
	t.Parallel()
	cache := t.TempDir()
	var lock corpusLock
	fixture := func(path, suite, text string) sourceSpan {
		t.Helper()
		data := []byte(text)
		if err := os.MkdirAll(filepath.Dir(filepath.Join(cache, path)), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(cache, path), data, 0600); err != nil {
			t.Fatal(err)
		}
		n, sum := lineCount(data), digest(data)
		lock.Files = append(lock.Files, sourceFile{Path: path, Suite: suite, Lines: n, SHA256: sum})
		return sourceSpan{Path: path, First: 1, Last: n, SHA256: sum}
	}
	sql := fixture("reg.sql", "regression", "CREATE TABLE t (id integer);\n")
	reg := fixture("reg.out", "expected", "other\nCREATE TABLE\n")
	reg.First, reg.SHA256 = 2, digest([]byte("CREATE TABLE\n"))
	spec := fixture("fixture.spec", "isolation", "session a\nsession b\n")
	full := fixture("fixture.out", "isolation-expected", "first\nmiddle\nlast\n")
	crossed := fixture("expected/fixture.out", "expected", "first\nmiddle\nlast\n")
	other := fixture("another.out", "isolation-expected", "first\nmiddle\nlast\n")
	variant := fixture("fixture_2.out", "isolation-expected", "first\nmiddle\nlast\n")
	m := caseManifest{Version: 1, RequiredFeatures: []string{"serializable"}, Regression: []regressionCase{{ID: "reg", Sources: []sourceSpan{sql}, Expected: []sourceSpan{reg}, Features: []string{"serializable"}, Adaptation: "fixture", Observe: []string{"t"}, ActionCount: 1}}, Isolation: []isolationCase{{ID: "iso", Source: spec, Features: []string{"serializable"}, Adaptation: "fixture"}}}
	tests := []struct {
		name        string
		output      sourceSpan
		first, last int
		text        string
		wantErr     bool
	}{
		{"Success: whole expected transcript", full, 1, 3, "first\nmiddle\nlast\n", false},
		{"Success: locked numbered variant", variant, 1, 3, "first\nmiddle\nlast\n", false},
		{"Error: correctly hashed transcript prefix", full, 1, 2, "first\nmiddle\n", true},
		{"Error: correctly hashed transcript suffix", full, 2, 3, "middle\nlast\n", true},
		{"Error: complete transcript from wrong suite", crossed, 1, 3, "first\nmiddle\nlast\n", true},
		{"Error: identical transcript from another spec", other, 1, 3, "first\nmiddle\nlast\n", true},
	}
	for _, test := range tests {
		out := test.output
		out.First, out.Last, out.SHA256 = test.first, test.last, digest([]byte(test.text))
		m.Isolation[0].Expected = out
		if err := validateManifest(t.Context(), cache, lock, m); (err != nil) != test.wantErr {
			t.Errorf("%s: %v", test.name, err)
		}
	}
	m.Isolation[0].Expected = full
	for _, test := range []struct {
		name, reg, iso string
		wantErr        bool
	}{
		{"Success: distinct case identifiers", "atomic", "skew", false},
		{"Error: regression ID differs only by trailing whitespace", "skew ", "skew", true},
		{"Error: isolation ID differs only by leading whitespace", "atomic", "\tatomic", true},
	} {
		candidate := m
		reg, iso := m.Regression[0], m.Isolation[0]
		reg.ID, iso.ID = test.reg, test.iso
		candidate.Regression, candidate.Isolation = []regressionCase{reg}, []isolationCase{iso}
		if err := validateManifest(t.Context(), cache, lock, candidate); (err != nil) != test.wantErr {
			t.Errorf("%s: %v", test.name, err)
		}
	}
	padded := m
	padded.RequiredFeatures = []string{"serializable", " fencing "}
	if err := validateManifest(t.Context(), cache, lock, padded); err == nil {
		t.Error("accepted padded required feature")
	}
	unported := fixture("unported.sql", "regression", "SELECT 1;\n")
	for _, test := range []struct {
		name, reg, iso, capability, reason string
		wantErr                            bool
	}{
		{"Success: justified independent exclusion", "ported", "ported", "geometry", "not implemented", false},
		{"Error: padded required capability", "ported", "ported", " serializable\t", "not implemented", true},
		{"Error: whitespace capability", "ported", "ported", "\t ", "not implemented", true},
		{"Error: blank exclusion rationale", "ported", "ported", "geometry", " \n", true},
		{"Error: blank regression rationale", "\t", "ported", "geometry", "not implemented", true},
		{"Error: blank isolation rationale", "ported", "\n", "geometry", "not implemented", true},
	} {
		candidate := m
		reg, iso := m.Regression[0], m.Isolation[0]
		reg.Adaptation, iso.Adaptation = test.reg, test.iso
		candidate.Regression, candidate.Isolation = []regressionCase{reg}, []isolationCase{iso}
		candidate.Unsupported = []exclusion{{Source: unported, Capabilities: []string{test.capability}, Reason: test.reason}}
		if err := validateManifest(t.Context(), cache, lock, candidate); (err != nil) != test.wantErr {
			t.Errorf("%s: %v", test.name, err)
		}
	}
	for _, test := range []struct {
		name     string
		features []string
		wantErr  bool
	}{
		{"Success: both declared features", []string{"serializable", "atomicity"}, false},
		{"Error: unrecognized feature alongside declared one", []string{"serializable", "atomcity"}, true},
		{"Error: repeated feature", []string{"atomicity", "atomicity"}, true},
	} {
		candidate := m
		candidate.RequiredFeatures = []string{"serializable", "atomicity"}
		reg, iso := m.Regression[0], m.Isolation[0]
		iso.Features = test.features
		candidate.Isolation = []isolationCase{iso}
		if err := validateManifest(t.Context(), cache, lock, candidate); (err != nil) != test.wantErr {
			t.Errorf("%s (isolation): %v", test.name, err)
		}
		candidate.Isolation = m.Isolation
		reg.Features = test.features
		candidate.Regression = []regressionCase{reg}
		if err := validateManifest(t.Context(), cache, lock, candidate); (err != nil) != test.wantErr {
			t.Errorf("%s (regression): %v", test.name, err)
		}
	}
	for _, test := range []struct {
		name, code, at string
		wantErr        bool
	}{
		{"Success: privilege failure identifies the operation", "insufficient_privilege", "operation:0", false},
		{"Success: serialization failure at its statement", "serialization_failure", "operation:0", false},
		{"Success: serialization failure discovered at commit", "serialization_failure", "commit", false},
		{"Error: unknown code at a valid statement", "unknown_failure", "operation:0", true},
		{"Error: privilege failure attributed to a nonexistent operation", "insufficient_privilege", "operation:1", true},
		{"Error: statement privilege failure attributed to commit", "insufficient_privilege", "commit", true},
	} {
		candidate := m
		reg := m.Regression[0]
		reg.Failures = []expectedFailure{{Action: 0, Code: test.code, At: test.at}}
		candidate.Regression = []regressionCase{reg}
		if err := validateManifest(t.Context(), cache, lock, candidate); (err != nil) != test.wantErr {
			t.Errorf("%s: %v", test.name, err)
		}
	}
	for _, test := range []struct {
		name    string
		tables  []string
		wantErr bool
	}{
		{"Success: exact case, literal punctuation and maximum byte length", []string{"t", "T", " t.x ", strings.Repeat("é", 31) + "a"}, false},
		{"Error: empty observation list", nil, true},
		{"Error: empty relation name", []string{""}, true},
		{"Error: repeated relation name", []string{"t", "T", "t"}, true},
		{"Error: identifier byte length, not rune count", []string{strings.Repeat("é", 32)}, true},
		{"Error: embedded NUL", []string{"a\x00b"}, true},
		{"Error: invalid UTF-8", []string{"\xff"}, true},
	} {
		candidate := m
		reg := m.Regression[0]
		reg.Observe = test.tables
		candidate.Regression = []regressionCase{reg}
		if err := validateManifest(t.Context(), cache, lock, candidate); (err != nil) != test.wantErr {
			t.Errorf("%s: %v", test.name, err)
		}
	}
	secondSpec := fixture("another.spec", "isolation", "session other\n")
	for _, test := range []struct {
		name           string
		source, output sourceSpan
		wantErr        bool
	}{
		{"Success: another spec with its own transcript", secondSpec, other, false},
		{"Error: duplicate spec under a different case ID", spec, variant, true},
	} {
		second := m.Isolation[0]
		second.ID, second.Source, second.Expected = "iso-2", test.source, test.output
		candidate := m
		candidate.Isolation = []isolationCase{m.Isolation[0], second}
		if err := validateManifest(t.Context(), cache, lock, candidate); (err != nil) != test.wantErr {
			t.Errorf("%s: %v", test.name, err)
		}
	}
	regVariant := fixture("reg_1.out", "expected", "CREATE TABLE\n")
	regOtherVariant := fixture("reg_2.out", "expected", "other\n")
	regPrefix := reg
	regPrefix.First, regPrefix.Last, regPrefix.SHA256 = 1, 1, digest([]byte("other\n"))
	regOther := fixture("unrelated.out", "expected", "CREATE TABLE\n")
	secondSQL := fixture("another.sql", "regression", "CREATE TABLE u (id integer);\n")
	ambiguousSQL := fixture("reg_1.sql", "regression", "CREATE TABLE u (id integer);\n")
	secondOut := fixture("expected/another.out", "expected", "CREATE TABLE\n")
	regression := []struct {
		name             string
		sources, outputs []sourceSpan
		wantErr          bool
	}{
		{"Success: regression uses a partial primary transcript", []sourceSpan{sql}, []sourceSpan{reg}, false},
		{"Success: regression uses a numbered variant", []sourceSpan{sql}, []sourceSpan{regVariant}, false},
		{"Success: disjoint excerpts from the same transcript", []sourceSpan{sql}, []sourceSpan{regPrefix, reg}, false},
		{"Error: primary and variant spliced in one case", []sourceSpan{sql}, []sourceSpan{regPrefix, regVariant}, true},
		{"Error: two numbered variants spliced in one case", []sourceSpan{sql}, []sourceSpan{regOtherVariant, regVariant}, true},
		{"Success: two SQL files have matching transcripts", []sourceSpan{sql, secondSQL}, []sourceSpan{reg, secondOut}, false},
		{"Error: correctly hashed but unrelated extra output", []sourceSpan{sql}, []sourceSpan{reg, regOther}, true},
		{"Error: second SQL file has no transcript", []sourceSpan{sql, secondSQL}, []sourceSpan{reg}, true},
		{"Error: output could be a primary or a different source's variant", []sourceSpan{sql, ambiguousSQL}, []sourceSpan{regVariant}, true},
	}
	for _, test := range regression {
		r := &m.Regression[0]
		r.Sources, r.Expected, r.ActionCount = test.sources, test.outputs, len(test.sources)
		if err := validateManifest(t.Context(), cache, lock, m); (err != nil) != test.wantErr {
			t.Errorf("%s: %v", test.name, err)
		}
	}
}

// TestFailureLocation binds manifest failure timing to a reachable statement or transaction end.
func TestFailureLocation(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name, end, code, at string
		want                bool
	}{
		{"Success: operation refusal before rollback", "ROLLBACK", "check_violation", "operation:0", true},
		{"Success: deferred refusal at commit", "COMMIT", "foreign_key_violation", "commit", true},
		{"Success: unsupported ON COMMIT action", "COMMIT", "feature_not_supported", "commit", true},
		{"Error: rollback never performs ON COMMIT actions", "ROLLBACK", "feature_not_supported", "commit", false},
		{"Error: NOT NULL cannot be deferred", "COMMIT", "not_null_violation", "commit", false},
		{"Error: CHECK cannot be deferred", "COMMIT", "check_violation", "commit", false},
		{"Error: RESTRICT cannot be deferred", "COMMIT", "restrict_violation", "commit", false},
		{"Error: no commit after rollback", "ROLLBACK", "unique_violation", "commit", false},
		{"Error: noncanonical ordinal", "COMMIT", "unique_violation", "operation:00", false},
		{"Error: ordinal past last operation", "ROLLBACK", "unique_violation", "operation:1", false},
	}
	for _, test := range tests {
		actions, _, err := parseActions("BEGIN; INSERT INTO t VALUES (1); " + test.end)
		if err != nil {
			t.Fatal(err)
		}
		if got := canFailAt(test.code, test.at, len(actions[0].nodes), actions[0].rollback); got != test.want {
			t.Errorf("%s: accepted=%t, want %t", test.name, got, test.want)
		}
	}
}

// TestParseActions checks typed operation selection and original transaction grouping.
func TestParseActions(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		sql     string
		lengths []int
		wantErr bool
	}{
		{name: "Success: individual autocommit requests", sql: "CREATE TABLE t (i int); INSERT INTO t VALUES (1); SELECT * FROM t;", lengths: []int{1, 1, 1}},
		{name: "Success: one ordered atomic request", sql: "BEGIN; INSERT INTO t VALUES (1); SET CONSTRAINTS ALL IMMEDIATE; COMMIT;", lengths: []int{2}},
		{name: "Success: rename and read in the original transaction", sql: "BEGIN; ALTER TABLE t RENAME TO u; SELECT * FROM u; COMMIT;", lengths: []int{2}},
		{name: "Success: local table column rename", sql: "ALTER TABLE t RENAME COLUMN x TO y;", lengths: []int{1}},
		{name: "Error: not a table column rename", sql: "ALTER VIEW v RENAME COLUMN x TO y;", wantErr: true},
		{name: "Error: schema-qualified composite type", sql: "CREATE TYPE other.p AS (x int)", wantErr: true},
		{name: "Error: schema-qualified rename", sql: "ALTER TABLE other.t RENAME TO u;", wantErr: true},
		{name: "Success: ordinary unique index build in original transaction", sql: "BEGIN; CREATE UNIQUE INDEX u ON t(i); COMMIT;", lengths: []int{1}},
		{name: "Error: concurrent index build cannot be a transaction action", sql: "CREATE INDEX CONCURRENTLY u ON t(i);", wantErr: true},
		{name: "Error: concurrent index drop cannot be a transaction action", sql: "DROP INDEX CONCURRENTLY IF EXISTS u;", wantErr: true},
		{name: "Success: rollback delimiter retained for expected failure", sql: "BEGIN; INSERT INTO t VALUES (1); ROLLBACK;", lengths: []int{1}},
		{name: "Success: truncate remains inside a rolled-back action", sql: "BEGIN; TRUNCATE t; ROLLBACK;", lengths: []int{1}},
		{name: "Success: multiple truncate targets remain one operation", sql: "TRUNCATE t, u", lengths: []int{1}},
		{name: "Error: qualified later truncate target", sql: "TRUNCATE t, other.u", wantErr: true},
		{name: "Success: cascading truncate remains one operation", sql: "TRUNCATE t CASCADE", lengths: []int{1}},
		{name: "Success: truncate restarts an identity", sql: "TRUNCATE t RESTART IDENTITY", lengths: []int{1}},
		{name: "Error: identity restart outside fixture schema", sql: "TRUNCATE other.t RESTART IDENTITY", wantErr: true},
		{name: "Success: default sequence", sql: "CREATE SEQUENCE s", lengths: []int{1}},
		{name: "Success: local enum with a label", sql: "CREATE TYPE shade AS ENUM ('red')", lengths: []int{1}},
		{name: "Error: schema-qualified enum", sql: "CREATE TYPE other.shade AS ENUM ('red')", wantErr: true},
		{name: "Error: enum without labels", sql: "CREATE TYPE shade AS ENUM ()", wantErr: true},
		{name: "Success: assign a local sequence to a column", sql: "CREATE SEQUENCE s START WITH 33; ALTER SEQUENCE s OWNED BY t.id", lengths: []int{1, 1}},
		{name: "Error: sequence ownership outside fixture schema", sql: "ALTER SEQUENCE s OWNED BY other.t.id", wantErr: true},
		{name: "Error: sequence ownership removal", sql: "ALTER SEQUENCE s OWNED BY NONE", wantErr: true},
		{name: "Success: materialization and empty projection share one transaction", sql: "BEGIN; CREATE TABLE t(x) AS SELECT 1 WITH NO DATA; SELECT * FROM t; COMMIT;", lengths: []int{2}},
		{name: "Error: CREATE TABLE AS outside fixture schema", sql: "CREATE TABLE other.t AS SELECT 1", wantErr: true},
		{name: "Success: materialize until commit", sql: "BEGIN; CREATE TEMP TABLE t(x) ON COMMIT DROP AS SELECT 1; SELECT x FROM t; COMMIT", lengths: []int{2}},
		{name: "Success: preserve invalid permanent DELETE ROWS for execution", sql: "CREATE TABLE t ON COMMIT DELETE ROWS AS SELECT 1", lengths: []int{1}},
		{name: "Error: permanent DROP materialization is not adapted", sql: "CREATE TABLE t ON COMMIT DROP AS SELECT 1", wantErr: true},
		{name: "Error: unlogged materialization", sql: "CREATE UNLOGGED TABLE t AS SELECT 1", wantErr: true},
		{name: "Error: prepared execution is not a CTAS select", sql: "CREATE TABLE t AS EXECUTE q", wantErr: true},
		{name: "Error: a materialized view is not a table materialization", sql: "CREATE MATERIALIZED VIEW t AS SELECT 1", wantErr: true},
		{name: "Error: sequence outside fixture schema", sql: "CREATE SEQUENCE other.s", wantErr: true},
		{name: "Error: sequence with a nondefault increment", sql: "CREATE SEQUENCE s INCREMENT 2", wantErr: true},
		{name: "Error: qualified truncate", sql: "TRUNCATE other.t", wantErr: true},
		{name: "Success: truncate ONLY and recursive targets in one operation", sql: "TRUNCATE ONLY t, u", lengths: []int{1}},
		{name: "Success: comments and quoted semicolons", sql: "-- ignored;\nINSERT INTO t VALUES ('a;b'); SELECT * FROM t;", lengths: []int{1, 1}},
		{name: "Error: missing transaction end", sql: "BEGIN; INSERT INTO t VALUES (1);", wantErr: true},
		{name: "Error: nested transaction", sql: "BEGIN; BEGIN; INSERT INTO t VALUES (1); COMMIT;", wantErr: true},
		{name: "Error: savepoint has no atomic RPC adaptation", sql: "SAVEPOINT s;", wantErr: true},
		{name: "Error: empty input", sql: "", wantErr: true},
		{name: "Error: NUL between operations", sql: "SELECT 1;\x00SELECT 2;", wantErr: true},
		{name: "Error: invalid UTF-8 in a comment between valid operations", sql: "SELECT 1; /* \xff */ SELECT 2;", wantErr: true},
		{name: "Error: unadapted statement", sql: "VACUUM;", wantErr: true},
		{name: "Error: chained commit", sql: "BEGIN; SELECT 1; COMMIT AND CHAIN;", wantErr: true},
	}
	for _, test := range tests {
		actions, version, err := parseActions(test.sql)
		if (err != nil) != test.wantErr {
			t.Errorf("%s: got error %v, wantErr %v", test.name, err, test.wantErr)
			continue
		}
		if err != nil {
			continue
		}
		var lengths []int
		for _, item := range actions {
			lengths = append(lengths, len(item.nodes))
			if len(item.sql) != len(item.nodes) {
				t.Errorf("%s: SQL/AST operation mismatch", test.name)
			}
		}
		if !reflect.DeepEqual(lengths, test.lengths) || version < 170000 {
			t.Errorf("%s: lengths=%v version=%d", test.name, lengths, version)
		}
		request, err := requestFor(regressionCase{ID: "test", Observe: []string{"t"}}, actions, version)
		if err != nil || len(request.Actions) != len(actions) {
			t.Errorf("%s: typed request error=%v", test.name, err)
		}
	}
}

// TestExpectedResults checks assertion shape and binding against the parsed actions.
func TestExpectedResults(t *testing.T) {
	t.Parallel()
	actions, _, err := parseActions("INSERT INTO t VALUES (1); SELECT * FROM t;")
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name    string
		test    regressionCase
		wantErr bool
	}{
		{name: "Success: explicit failure and query", test: regressionCase{ID: "test", ActionCount: 2,
			Failures: []expectedFailure{{Action: 0, Code: "unique_violation", At: "operation:0"}},
			Queries:  []expectedQuery{{Action: 1, Result: queryResult{Columns: []column{{Name: "i", Type: "int32"}}, Rows: [][]isset.String{}}}}}},
		{name: "Error: action count drift", test: regressionCase{ID: "test", ActionCount: 1}, wantErr: true},
		{name: "Error: invalid failure index", test: regressionCase{ID: "test", ActionCount: 2, Failures: []expectedFailure{{Action: 2}}}, wantErr: true},
		{name: "Error: unknown code at a dispatched operation", test: regressionCase{ID: "test", ActionCount: 2,
			Failures: []expectedFailure{{Action: 1, Code: "unknown", At: "operation:0"}}}, wantErr: true},
		{name: "Error: check violation deferred to commit", test: regressionCase{ID: "test", ActionCount: 2,
			Failures: []expectedFailure{{Action: 1, Code: "check_violation", At: "commit"}}}, wantErr: true},
		{name: "Error: invalid query index", test: regressionCase{ID: "test", ActionCount: 2, Queries: []expectedQuery{{Action: 2}}}, wantErr: true},
		{name: "Error: invalid query operation", test: regressionCase{ID: "test", ActionCount: 2,
			Queries: []expectedQuery{{Action: 1, Result: queryResult{Operation: 1}}}}, wantErr: true},
		{name: "Error: omitted columns for empty result", test: regressionCase{ID: "test", ActionCount: 2,
			Queries: []expectedQuery{{Action: 1, Result: queryResult{Rows: [][]isset.String{}}}}}, wantErr: true},
		{name: "Error: null row for zero-column result", test: regressionCase{ID: "test", ActionCount: 2,
			Queries: []expectedQuery{{Action: 1, Result: queryResult{Columns: []column{}, Rows: [][]isset.String{nil}}}}}, wantErr: true},
		{name: "Success: one explicit zero-column row", test: regressionCase{ID: "test", ActionCount: 2,
			Failures: []expectedFailure{{Action: 0, Code: "unique_violation", At: "operation:0"}},
			Queries:  []expectedQuery{{Action: 1, Result: queryResult{Columns: []column{}, Rows: [][]isset.String{{}}}}}}},
	}
	for _, test := range tests {
		result, err := expectedResults(test.test, actions)
		if (err != nil) != test.wantErr {
			t.Errorf("%s: error=%v wantErr=%v", test.name, err, test.wantErr)
		}
		if err == nil && (result[0].Outcome != "aborted" || result[1].Outcome != "committed") {
			t.Errorf("%s: unexpected outcomes %v", test.name, result)
		}
	}
}

// TestReturningSequence keeps a MERGE RETURNING observation and a subsequent SELECT distinct even if both are empty.
func TestReturningSequence(t *testing.T) {
	t.Parallel()
	actions, _, err := parseActions(`BEGIN; MERGE INTO t USING s ON t.id=s.id WHEN MATCHED THEN DELETE RETURNING t.id; SELECT id FROM t; COMMIT;`)
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name    string
		ops     []int
		wantErr bool
	}{
		{"Success: both empty results in order", []int{0, 1}, false},
		{"Error: missing RETURNING assertion", []int{1}, true},
		{"Error: repeated RETURNING assertion", []int{0, 0, 1}, true},
		{"Error: SELECT asserted before RETURNING", []int{1, 0}, true},
		{"Error: missing SELECT assertion", []int{0}, true},
	} {
		group := regressionCase{ID: "merge-and-select", ActionCount: 1}
		for _, op := range test.ops {
			group.Queries = append(group.Queries, expectedQuery{Result: queryResult{Operation: op, Columns: []column{{"id", "int32"}}, Rows: [][]isset.String{}}})
		}
		if _, err := expectedResults(group, actions); (err != nil) != test.wantErr {
			t.Errorf("%s: %v", test.name, err)
		}
	}
}

// TestCompareResults checks action coverage and the ordered or bag semantics of nullable rows. The producing
// operation's outer ORDER BY matters, not a subquery's sort or the result's position among returned row sets.
func TestCompareResults(t *testing.T) {
	t.Parallel()
	value := isset.String{}.Set
	columnI := []column{{Name: "i", Type: "string"}}
	makeResult := func(op int, rows [][]isset.String) caseResult {
		return caseResult{ID: "test", Observations: []observation{{Outcome: "committed",
			Results: []queryResult{{Operation: op, Columns: columnI, Rows: rows}}, State: []tableState{}}}}
	}
	const prefixed = "BEGIN; DELETE FROM t WHERE false; SELECT i FROM (SELECT i FROM t ORDER BY i) AS q"
	permuted := [][]isset.String{{value("a")}, {{}}, {value("")}, {value("a")}}
	tests := []struct {
		name    string
		sql     string
		op      int
		rows    [][]isset.String
		wantErr bool
	}{
		{name: "Success: multiset order is irrelevant", sql: "SELECT i FROM t;", rows: [][]isset.String{{value("a")}, {value("")}, {{}}, {value("a")}}},
		{name: "Error: both backends omit the second read in a committed transaction", sql: "BEGIN; SELECT i FROM t; SELECT i FROM t; COMMIT;", rows: [][]isset.String{{{}}, {value("")}, {value("a")}, {value("a")}}, wantErr: true},
		{name: "Error: both backends invent rows for an INSERT without RETURNING", sql: "INSERT INTO t VALUES (1);", rows: [][]isset.String{{{}}, {value("")}, {value("a")}, {value("a")}}, wantErr: true},
		{name: "Error: both backends omit the second autocommit action", sql: "SELECT i FROM t; SELECT i FROM t;", rows: [][]isset.String{{{}}, {value("")}, {value("a")}, {value("a")}}, wantErr: true},
		{name: "Error: duplicate row lost", sql: "SELECT i FROM t;", rows: [][]isset.String{{{}}, {value("")}, {value("a")}}, wantErr: true},
		{name: "Error: NULL conflated with empty string", sql: "SELECT i FROM t;", rows: [][]isset.String{{value("")}, {value("")}, {value("a")}, {value("a")}}, wantErr: true},
		{name: "Error: ordered rows permuted", sql: "SELECT i FROM t ORDER BY i;", rows: [][]isset.String{{value("a")}, {{}}, {value("")}, {value("a")}}, wantErr: true},
		{name: "Success: inner sort alone does not order the transaction result", sql: prefixed + "; COMMIT;",
			op: 1, rows: slices.Clone(permuted)},
		{name: "Error: outer sort on operation one orders result zero", sql: prefixed + " ORDER BY i NULLS FIRST; COMMIT;",
			op: 1, rows: slices.Clone(permuted), wantErr: true},
		{name: "Success: operation one's outer order is preserved", sql: prefixed + " ORDER BY i NULLS FIRST; COMMIT;",
			op: 1, rows: [][]isset.String{{{}}, {value("")}, {value("a")}, {value("a")}}},
	}
	for _, test := range tests {
		actions, _, err := parseActions(test.sql)
		if err != nil {
			t.Fatal(err)
		}
		baseline := makeResult(test.op, [][]isset.String{{{}}, {value("")}, {value("a")}, {value("a")}})
		err = compareResults(actions, baseline, makeResult(test.op, test.rows))
		if (err != nil) != test.wantErr {
			t.Errorf("%s: error=%v wantErr=%v", test.name, err, test.wantErr)
		}
	}
}

// TestCompareRollback compares the provisional RETURNING row and the independently observed table after rollback.
// A structurally complete reply still fails if it substitutes either observation for the other.
func TestCompareRollback(t *testing.T) {
	t.Parallel()
	actions, version, err := parseActions("BEGIN; UPDATE t SET i=2 WHERE i=1 RETURNING i; ROLLBACK;")
	if err != nil {
		t.Fatal(err)
	}
	req, err := requestFor(regressionCase{ID: "rollback", Observe: []string{"t"}}, actions, version)
	if err != nil {
		t.Fatal(err)
	}
	result := func(returned, stored string) caseResult {
		row := func(value string) queryResult {
			return queryResult{Columns: []column{{Name: "i", Type: "int32"}}, Rows: [][]isset.String{{isset.String{}.Set(value)}}}
		}
		return caseResult{ID: req.CaseID, Observations: []observation{{Outcome: "rolled_back", Results: []queryResult{row(returned)},
			State: []tableState{{Name: "t", Present: true, Data: row(stored)}}}}}
	}
	baseline := result("2", "1")
	for _, test := range []struct {
		name, returned, stored string
		wantErr                bool
	}{
		{"Success: provisional update survives only in RETURNING", "2", "1", false},
		{"Error: old stored value substituted for RETURNING", "1", "1", true},
		{"Error: provisional value reported as committed", "2", "2", true},
	} {
		actual := result(test.returned, test.stored)
		if err := req.checkInventory(actual); err != nil {
			t.Fatalf("%s: structurally valid reply failed inventory: %v", test.name, err)
		}
		if err := compareResults(actions, baseline, actual); (err != nil) != test.wantErr {
			t.Errorf("%s: error=%v wantErr=%t", test.name, err, test.wantErr)
		}
	}
}

// TestComparisonLocation checks that differences in returned or independently observed rows identify the position
// without printing the row's contents. Positions are zero-based like adapter operation ordinals.
func TestComparisonLocation(t *testing.T) {
	t.Parallel()
	text := isset.String{}.Set
	makeObs := func() observation {
		data := func() queryResult {
			return queryResult{Columns: []column{{Name: "x", Type: "text"}, {Name: "x", Type: "text"}},
				Rows: [][]isset.String{{text("first"), {}}, {text("second"), text("private fixture")}}}
		}
		return observation{Outcome: "committed", Results: []queryResult{data()}, State: []tableState{{Name: "t", Present: true, Data: data()}}}
	}
	for _, test := range []struct {
		name, location string
		change         func(*observation)
	}{
		{"Success: equal rows and committed state", "", func(*observation) {}},
		{"Error: positional result schema", "result 0: column 1", func(o *observation) { o.Results[0].Columns[1].Type = "integer" }},
		{"Error: committed row cell", "committed table 0: row 1 column 1", func(o *observation) { o.State[0].Data.Rows[1][1] = text("other private fixture") }},
		{"Error: independent observation ordinal", "committed table 0: operation ordinal", func(o *observation) { o.State[0].Data.Operation++ }},
	} {
		want, got := makeObs(), makeObs()
		test.change(&got)
		err := compareObservation(want, got)
		if (err == nil) != (test.location == "") || err != nil && (!strings.Contains(err.Error(), test.location) || strings.Contains(err.Error(), "private fixture")) {
			t.Errorf("%s: unexpected diagnostic %v", test.name, err)
		}
	}
}

// TestExpectedObservation checks that reference assertions stay bound to their case and locate a mismatch
// without dumping rows. Independent committed-state observations are not part of a manifest result assertion.
func TestExpectedObservation(t *testing.T) {
	t.Parallel()
	text := isset.String{}.Set
	result := func(value string) observation {
		return observation{Outcome: "committed", Results: []queryResult{{Columns: []column{{Name: "x", Type: "text"}},
			Rows: [][]isset.String{{text(value)}}}}}
	}
	want := []observation{result("private expected")}
	for _, test := range []struct {
		name, id, cell, location string
	}{
		{"Success: state is checked independently", "case", "private expected", ""},
		{"Error: observations from another case", "other", "private expected", "case identity"},
		{"Error: reference cell differs", "case", "private observed", "case action 0: result 0: row 0 column 0"},
	} {
		obs := result(test.cell)
		obs.State = []tableState{{Name: "t"}}
		err := checkExpected("case", want, caseResult{ID: test.id, Observations: []observation{obs}})
		if (err == nil) != (test.location == "") || err != nil && (!strings.Contains(err.Error(), test.location) || strings.Contains(err.Error(), "private")) {
			t.Errorf("%s: unexpected diagnostic: %v", test.name, err)
		}
	}
}

// TestAdapterInventory checks the response against the dispatch even when no PostgreSQL result is available.
func TestAdapterInventory(t *testing.T) {
	t.Parallel()
	request := adapterRequest{CaseID: "pair", Actions: []wireAction{{End: "commit"}, {End: "commit"}}, ObserveTables: []string{"a", "B"}}
	tables := []tableState{{Name: "a"}, {Name: "B"}}
	tests := []struct {
		name    string
		states  [][]tableState
		wantErr bool
	}{
		{"Success: both actions observe each table in order", [][]tableState{tables, tables}, false},
		{"Error: missing action", [][]tableState{tables}, true},
		{"Error: later action omits a table", [][]tableState{tables, tables[:1]}, true},
		{"Error: additional table", [][]tableState{append([]tableState{{Name: "extra"}}, tables...), tables}, true},
		{"Error: reversed order", [][]tableState{tables, {tables[1], tables[0]}}, true},
		{"Error: folded table name", [][]tableState{tables, {tables[0], {Name: "b"}}}, true},
	}
	for _, test := range tests {
		var reply caseResult
		for _, state := range test.states {
			reply.Observations = append(reply.Observations, observation{Outcome: "committed", State: state})
		}
		if err := request.checkInventory(reply); (err != nil) != test.wantErr {
			t.Errorf("%s: %v", test.name, err)
		}
	}
}

// TestAdapterResultBounds distinguishes a legitimate gap from an ordinal borrowed from a longer preceding action.
func TestAdapterResultBounds(t *testing.T) {
	t.Parallel()
	request := adapterRequest{Actions: []wireAction{
		{End: "commit", Operations: make([]json.RawMessage, 2)},
		{End: "commit", Operations: make([]json.RawMessage, 1)},
	}}
	for _, test := range []struct {
		name    string
		last    int
		wantErr bool
	}{
		{"Success: second action starts at zero", 0, false},
		{"Error: ordinal one exists only in the first action", 1, true},
	} {
		reply := caseResult{Observations: []observation{
			{Outcome: "committed", Results: []queryResult{{Operation: 1}}},
			{Outcome: "committed", Results: []queryResult{{Operation: test.last}}},
		}}
		if err := request.checkInventory(reply); (err != nil) != test.wantErr {
			t.Errorf("%s: %v", test.name, err)
		}
	}
}

// TestAdapterEnd binds each reported ending or failure position to the transaction actually requested.
func TestAdapterEnd(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name, end, outcome, at string
		wantErr                bool
	}{
		{"Success: explicit rollback", "rollback", "rolled_back", "", false},
		{"Success: statement failed before rollback", "rollback", "aborted", "operation:1", false},
		{"Success: deferred failure at commit", "commit", "aborted", "commit", false},
		{"Error: committed a requested rollback", "rollback", "committed", "", true},
		{"Error: rolled back a successful commit", "commit", "rolled_back", "", true},
		{"Error: failed at a commit never attempted", "rollback", "aborted", "commit", true},
		{"Error: nonexistent failing statement", "commit", "aborted", "operation:2", true},
	}
	for _, test := range tests {
		sent := adapterRequest{Actions: []wireAction{{End: test.end, Operations: make([]json.RawMessage, 2)}}}
		report := observation{Outcome: test.outcome, At: test.at}
		if report.Outcome == "aborted" {
			report.Error = "unique_violation"
		}
		reply := caseResult{Observations: []observation{report}}
		if err := sent.checkInventory(reply); (err != nil) != test.wantErr {
			t.Errorf("%s: %v", test.name, err)
		}
	}
}

// TestDecodeAdapter checks exact member spelling, observed column labels and table names, identity and cleanup before use.
func TestDecodeAdapter(t *testing.T) {
	t.Parallel()
	valid := `{"version":2,"backend":"iceflow","cleanup":"complete","result":{"id":"test","observations":[]}}`
	absent := `{"name":"t","present":false,"data":{"operation":0,"columns":[],"rows":[]}}`
	query := `{"operation":0,"columns":[{"name":"v","type":"integer"}],"rows":[[null]]}`
	observed := strings.Replace(valid, `"observations":[]`, `"observations":[{"outcome":"committed","results":[`+query+`],"state":[`+absent+`]}]`, 1)
	aborted := strings.Replace(observed, `"outcome":"committed","results":[`+query+`]`,
		`"outcome":"aborted","error":"unique_violation","at":"commit","results":[]`, 1)
	tests := []struct {
		name    string
		data    string
		wantErr bool
	}{
		{name: "Success: complete typed response", data: valid},
		{name: "Success: observed absence and operation zero", data: observed},
		{name: "Error: missing observed table name", data: strings.Replace(observed, `"name":"t",`, "", 1), wantErr: true},
		{name: "Error: null observed table name", data: strings.Replace(observed, `"name":"t"`, `"name":null`, 1), wantErr: true},
		{name: "Error: empty observed table name", data: strings.Replace(observed, `"name":"t"`, `"name":""`, 1), wantErr: true},
		{name: "Success: intervening operation has no query result", data: strings.Replace(observed, query, query+`,`+strings.Replace(query, `"operation":0`, `"operation":2`, 1), 1)},
		{name: "Error: duplicate result ordinal", data: strings.Replace(observed, query, query+`,`+query, 1), wantErr: true},
		{name: "Error: reversed operation results", data: strings.Replace(observed, query, strings.Replace(query, `"operation":0`, `"operation":1`, 1)+`,`+query, 1), wantErr: true},
		{name: "Error: negative operation ordinal", data: strings.Replace(observed, `"operation":0`, `"operation":-1`, 1), wantErr: true},
		{name: "Error: empty type is not an observed SQL type", data: strings.Replace(observed, `"type":"integer"`, `"type":""`, 1), wantErr: true},
		{name: "Success: aborted commit with independently observed state", data: aborted},
		{name: "Success: explicit rollback retains its read result", data: strings.Replace(observed, `"committed"`, `"rolled_back"`, 1)},
		{name: "Error: unknown action outcome", data: strings.Replace(observed, `"committed"`, `"pending"`, 1), wantErr: true},
		{name: "Error: null failure on a committed action", data: strings.Replace(observed, `"results":`, `"error":null,"results":`, 1), wantErr: true},
		{name: "Error: rolled back action with failure location", data: strings.Replace(observed, `"committed"`, `"rolled_back","at":"commit"`, 1), wantErr: true},
		{name: "Error: aborted action without a code", data: strings.Replace(aborted, `"error":"unique_violation",`, "", 1), wantErr: true},
		{name: "Error: backend diagnostic is not a failure code", data: strings.Replace(aborted,
			`"unique_violation","at":"commit"`, `"constraint refused","at":"operation:0"`, 1), wantErr: true},
		{name: "Error: aborted action with null failure location", data: strings.Replace(aborted, `"at":"commit"`, `"at":null`, 1), wantErr: true},
		{name: "Error: aborted action with partial query results", data: strings.Replace(aborted, `"results":[]`, `"results":[`+query+`]`, 1), wantErr: true},
		{name: "Success: present table with one zero-column row", data: strings.Replace(observed, absent, `{"name":"t","present":true,"data":{"operation":0,"columns":[],"rows":[[]]}}`, 1)},
		{name: "Error: absent table with one zero-column row", data: strings.Replace(observed, `"rows":[]`, `"rows":[[]]`, 1), wantErr: true},
		{name: "Error: absent table with a declared column", data: strings.Replace(observed, `"columns":[]`, `"columns":[{"name":"v","type":"integer"}]`, 1), wantErr: true},
		{name: "Success: one zero-column row", data: strings.Replace(observed, query, `{"operation":0,"columns":[],"rows":[[]]}`, 1)},
		{name: "Error: missing action inventory", data: strings.Replace(valid, `,"observations":[]`, "", 1), wantErr: true},
		{name: "Error: null result inventory", data: strings.Replace(observed, `"results":[`+query+`]`, `"results":null`, 1), wantErr: true},
		{name: "Success: explicitly empty table-state inventory", data: strings.Replace(observed, `"state":[`+absent+`]`, `"state":[]`, 1)},
		{name: "Error: missing table-state inventory", data: strings.Replace(observed, `,"state":[`+absent+`]`, "", 1), wantErr: true},
		{name: "Error: null table-state inventory", data: strings.Replace(observed, `"state":[`+absent+`]`, `"state":null`, 1), wantErr: true},
		{name: "Error: unobserved table row bag", data: strings.Replace(observed, `,"rows":[]`, "", 1), wantErr: true},
		{name: "Error: missing columns for empty table", data: strings.Replace(observed, `"columns":[],`, "", 1), wantErr: true},
		{name: "Error: ragged query row", data: strings.Replace(observed, `"rows":[[null]]`, `"rows":[[]]`, 1), wantErr: true},
		{name: "Error: null is not a zero-column row", data: strings.Replace(observed, query, `{"operation":0,"columns":[],"rows":[null]}`, 1), wantErr: true},
		{name: "Success: explicitly empty result label", data: strings.Replace(observed, `"name":"v"`, `"name":""`, 1)},
		{name: "Error: omitted result label is not an empty label", data: strings.Replace(observed, `"name":"v",`, "", 1), wantErr: true},
		{name: "Error: null result label is not an empty label", data: strings.Replace(observed, `"name":"v"`, `"name":null`, 1), wantErr: true},
		{name: "Error: table data column lacks its type", data: strings.Replace(observed, `"columns":[]`, `"columns":[{"name":"v"}]`, 1), wantErr: true},
		{name: "Error: column label contains invalid UTF-8", data: strings.Replace(observed, `"name":"v"`, "\"name\":\"\xff\"", 1), wantErr: true},
		{name: "Error: unpaired surrogate is not a column label", data: strings.Replace(observed, `"name":"v"`, `"name":"\ud800"`, 1), wantErr: true},
		{name: "Success: explicit replacement character in a label", data: strings.Replace(observed, `"name":"v"`, `"name":"\ufffd"`, 1)},
		{name: "Success: valid surrogate pair in a label", data: strings.Replace(observed, `"name":"v"`, `"name":"\ud83d\ude00"`, 1)},
		{name: "Error: omitted presence is not observed absence", data: strings.Replace(observed, `"present":false,`, "", 1), wantErr: true},
		{name: "Error: null presence is not observed absence", data: strings.Replace(observed, `"present":false`, `"present":null`, 1), wantErr: true},
		{name: "Error: missing result ordinal is not operation zero", data: strings.Replace(observed, `"operation":0,`, "", 1), wantErr: true},
		{name: "Error: null result ordinal is not operation zero", data: strings.Replace(observed, `"operation":0`, `"operation":null`, 1), wantErr: true},
		{name: "Error: missing state data ordinal is not operation zero", data: strings.Replace(observed, `"data":{"operation":0,`, `"data":{`, 1), wantErr: true},
		{name: "Error: committed state is not a later action operation", data: strings.Replace(observed, `"data":{"operation":0,`, `"data":{"operation":1,`, 1), wantErr: true},
		{name: "Error: backend alias followed by canonical name", data: strings.Replace(valid, `"backend":`, `"Backend":"postgresql","backend":`, 1), wantErr: true},
		{name: "Error: nested noncanonical result field", data: strings.Replace(valid, `"observations":`, `"Observations":`, 1), wantErr: true},
		{name: "Error: second JSON document", data: valid + `{}`, wantErr: true},
		{name: "Error: invalid JSON", data: `{`, wantErr: true},
		{name: "Error: reference backend masquerades as target", data: strings.Replace(valid, `"iceflow"`, `"postgresql"`, 1), wantErr: true},
		{name: "Error: cleanup incomplete", data: strings.Replace(valid, `"complete"`, `"pending"`, 1), wantErr: true},
		{name: "Error: obsolete version without transaction endings", data: strings.Replace(valid, `"version":2`, `"version":1`, 1), wantErr: true},
		{name: "Error: unexpected field", data: strings.Replace(valid, `"result":`, `"extra":true,"result":`, 1), wantErr: true},
		{name: "Error: duplicate backend", data: strings.Replace(valid, `"backend":`, `"backend":"postgresql","backend":`, 1), wantErr: true},
	}
	for _, test := range tests {
		result, err := decodeAdapter([]byte(test.data), "test")
		if err != nil && (result.ID != "" || result.Observations != nil) {
			t.Errorf("%s: refused response exposed partial observations", test.name)
		}
		if (err != nil) != test.wantErr {
			t.Errorf("%s: error=%v wantErr=%v", test.name, err, test.wantErr)
		}
	}
}

// TestSpanBytes checks path, bounds and pinned digest validation for a complete line.
func TestSpanBytes(t *testing.T) {
	t.Parallel()
	cache := t.TempDir()
	source := []byte("one\ntwo\nthree\n")
	if err := os.WriteFile(filepath.Join(cache, "test.sql"), source, 0600); err != nil {
		t.Fatal(err)
	}
	valid := sourceSpan{Path: "test.sql", First: 2, Last: 2, SHA256: digest([]byte("two\n"))}
	tests := []struct {
		name    string
		span    sourceSpan
		wantErr bool
	}{
		{name: "Success: exact pinned line bytes", span: valid},
		{name: "Error: wrong hash", span: sourceSpan{Path: "test.sql", First: 2, Last: 2, SHA256: digest([]byte("different\n"))}, wantErr: true},
		{name: "Error: path escape", span: sourceSpan{Path: "../test.sql", First: 2, Last: 2, SHA256: valid.SHA256}, wantErr: true},
		{name: "Error: zero start", span: sourceSpan{Path: "test.sql", First: 0, Last: 2, SHA256: valid.SHA256}, wantErr: true},
		{name: "Error: past EOF", span: sourceSpan{Path: "test.sql", First: 2, Last: 4, SHA256: valid.SHA256}, wantErr: true},
	}
	for _, test := range tests {
		data, err := spanBytes(t.Context(), cache, test.span)
		if (err != nil) != test.wantErr {
			t.Errorf("%s: error=%v wantErr=%v", test.name, err, test.wantErr)
		}
		if err == nil && string(data) != "two\n" {
			t.Errorf("%s: unexpected span %q", test.name, data)
		}
	}
}

// TestStampManifest checks that stamping uses locked paths and line bounds even when other bytes are readable.
func TestStampManifest(t *testing.T) {
	t.Parallel()
	cache := t.TempDir()
	for _, name := range []string{"locked", "untracked"} {
		if err := os.WriteFile(filepath.Join(cache, name), []byte("first\nsecond\nextra\n"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	lock := corpusLock{Files: []sourceFile{{Path: "locked", Lines: 2}}}
	tests := []struct {
		name, path string
		last       int
		wantErr    bool
	}{
		{"Success: omitted end uses verified line count", "locked", 0, false},
		{"Error: readable but uninventoried file", "untracked", 0, true},
		{"Error: readable line outside locked range", "locked", 3, true},
	}
	for _, test := range tests {
		spans := []sourceSpan{{Path: test.path, First: 2, Last: test.last}}
		m := caseManifest{Regression: []regressionCase{{Sources: spans}}}
		err := stampManifest(t.Context(), cache, lock, &m)
		if (err != nil) != test.wantErr || err == nil && (spans[0].Last != 2 || spans[0].SHA256 != digest([]byte("second\n"))) {
			t.Errorf("%s: span %+v, err %v", test.name, spans[0], err)
		}
	}
}

// TestCaseSQL checks the combined source ceiling across multiple spans, including every inserted newline.
// The longer expected transcript is verified but is not SQL input. A late digest failure exposes no assembled prefix.
func TestCaseSQL(t *testing.T) {
	t.Parallel()
	cache := t.TempDir()
	lines := []string{"SELECT 1;\n", "SELECT 2;"}
	const transcript = "reference transcript longer than the combined SQL"
	for name, data := range map[string]string{"source.sql": strings.Join(lines, ""), "expected.out": transcript} {
		if err := os.WriteFile(filepath.Join(cache, name), []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
	}
	c := regressionCase{ID: "bounded", Adaptation: "fixture",
		Expected: []sourceSpan{{Path: "expected.out", First: 1, Last: 1, SHA256: digest([]byte(transcript))}}}
	for i, line := range lines {
		c.Sources = append(c.Sources, sourceSpan{Path: "source.sql", First: i + 1, Last: i + 1, SHA256: digest([]byte(line))})
	}
	want := strings.Join(lines, "\n") + "\n"
	for _, test := range []struct {
		name    string
		limit   int
		wantErr bool
	}{{"Success: exact assembled size", len(want), false}, {"Error: last separator exceeds limit", len(want) - 1, true},
		{"Error: both excerpts fit individually but not together", len(lines[0]) + 1, true}} {
		got, err := boundedCaseSQL(t.Context(), cache, c, test.limit)
		if (err != nil) != test.wantErr || test.wantErr && got != "" || !test.wantErr && got != want {
			t.Errorf("%s: got %q, error %v", test.name, got, err)
		}
		c.Sources[1].SHA256 = c.Sources[0].SHA256
		if got, err := boundedCaseSQL(t.Context(), cache, c, len(want)); err == nil || got != "" {
			t.Errorf("second excerpt digest mismatch: returned %q, error %v", got, err)
		}
	}
}

// BenchmarkCaseSQL measures assembly and terminator checks for large excerpts without a large SQL syntax tree.
func BenchmarkCaseSQL(b *testing.B) {
	cache := b.TempDir()
	line := "SELECT 1; --" + strings.Repeat("x", 256*sizes.KiB) + "\n"
	if err := os.WriteFile(filepath.Join(cache, "source.sql"), []byte(line), 0600); err != nil {
		b.Fatal(err)
	}
	span := sourceSpan{Path: "source.sql", First: 1, Last: 1, SHA256: digest([]byte(line))}
	c := regressionCase{ID: "assembly", Adaptation: "fixture", Sources: []sourceSpan{span, span}, Expected: []sourceSpan{span}}
	b.ReportAllocs()
	for b.Loop() {
		if sql, err := caseSQL(b.Context(), cache, c); err != nil || len(sql) != 2*(len(line)+1) {
			b.Fatal("unexpected assembled length", len(sql), err)
		}
	}
}

// TestLinePrefix checks every requested boundary against a byte-at-a-time scan of small blocks.
func TestLinePrefix(t *testing.T) {
	t.Parallel()
	for mask := range 256 {
		block := []byte("xxxxxxxx")
		ends := []int{}
		for i := range block {
			if mask&(1<<i) != 0 {
				block[i] = '\n'
				ends = append(ends, i+1)
			}
		}
		for n := 1; n <= len(ends)+1; n++ {
			want := len(block)
			if n <= len(ends) {
				want = ends[n-1]
			}
			got, count := linePrefix(block, n)
			if !bytes.Equal(got, block[:want]) || count != min(n, len(ends)) {
				t.Fatalf("mask %d, boundary %d: got %q, count %d", mask, n, got, count)
			}
		}
	}
}

// BenchmarkLateLine measures selecting the penultimate line ending of a buffered transcript block.
func BenchmarkLateLine(b *testing.B) {
	block := bytes.Repeat([]byte("fixture row\n"), 320)
	b.ReportAllocs()
	for b.Loop() {
		prefix, count := linePrefix(block, 319)
		if len(prefix) != len(block)-len("fixture row\n") || count != 319 {
			b.Fatal("incorrect line boundary")
		}
	}
}

// TestSpanLines checks byte-exact boundaries across long lines, without requiring the unselected suffix to be read.
func TestSpanLines(t *testing.T) {
	t.Parallel()
	long := strings.Repeat("x", 64*sizes.KiB)
	tests := []struct {
		name, input string
		first, last int
		want        string
		wantErr     bool
	}{
		{"Success: empty locked file", "", 1, 1, "", false},
		{"Success: CRLF and blank line before a long suffix", "skip\nA\r\n\n" + long, 2, 3, "A\r\n\n", false},
		{"Success: unterminated full-buffer fragments", long[:len(long)-1] + "\n" + long, 2, 2, long, false},
		{"Success: skip long line then read unterminated tail", long + "\r\nend", 2, 2, "end", false},
		{"Error: no phantom line after LF", "keep\n", 1, 2, "", true},
		{"Error: no partial result past unterminated line", "keep", 1, 2, "", true},
	}
	for _, test := range tests {
		r := strings.NewReader(test.input)
		got, err := spanLines(t.Context(), r, sourceSpan{First: test.first, Last: test.last}, maxSourceBytes, maxSourceBytes)
		if (err != nil) != test.wantErr || test.wantErr && got != nil || string(got) != test.want {
			t.Errorf("%s: got %d bytes, err %v", test.name, len(got), err)
		}
		if test.last < lineCount([]byte(test.input)) && r.Len() == 0 {
			t.Errorf("%s: consumed the entire unselected suffix", test.name)
		}
	}
}

// TestSpanReadFault distinguishes clean EOF from a source fault accompanying all the requested lines.
func TestSpanReadFault(t *testing.T) {
	t.Parallel()
	fault := errors.New("source read failed")
	for _, test := range []struct {
		name    string
		last    error
		wantErr bool
	}{
		{"Success: final lines alongside EOF", io.EOF, false},
		{"Error: final lines alongside read failure", fault, true},
		{"Error: EOF accompanied by another failure", errors.Join(io.EOF, fault), true},
	} {
		var dst bytes.Buffer
		calls := 0
		src := corpusRead(func(p []byte) (int, error) {
			calls++
			return copy(p, "skip\nselected\nsuffix"), test.last
		})
		err := copySpanLines(t.Context(), src, sourceSpan{First: 2, Last: 2}, 32, 32, &dst)
		if calls != 1 || test.wantErr && (!errors.Is(err, fault) || dst.Len() != 0) ||
			!test.wantErr && (err != nil || dst.String() != "selected\n") {
			t.Errorf("%s: reads=%d, wrote %q, err=%v", test.name, calls, dst.Bytes(), err)
		}
	}
}

// TestSpanReadCancellation refuses a complete final line delivered as cancellation occurs, with or without EOF.
func TestSpanReadCancellation(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name string
		last error
	}{
		{"Error: canceled with selected line", nil},
		{"Error: canceled with selected line and EOF", io.EOF},
	} {
		ctx, cancel := context.WithCancel(t.Context())
		var dst bytes.Buffer
		src := corpusRead(func(p []byte) (int, error) {
			cancel()
			return copy(p, "selected\n"), test.last
		})
		err := copySpanLines(ctx, src, sourceSpan{First: 1, Last: 1}, 32, 32, &dst)
		cancel()
		if !errors.Is(err, context.Canceled) || dst.Len() != 0 {
			t.Errorf("%s: wrote %q, err=%v", test.name, dst.Bytes(), err)
		}
	}
}

// spanLines collects the scanner's output for exact-byte checks and discards a partial excerpt on failure.
func spanLines(ctx context.Context, src io.Reader, span sourceSpan, limit int64, excerptLimit int) ([]byte, error) {
	var buf bytes.Buffer
	if err := copySpanLines(ctx, src, span, limit, excerptLimit, &buf); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// BenchmarkSpanDigest compares verifying provenance alone with retaining the same verified excerpt for execution.
func BenchmarkSpanDigest(b *testing.B) {
	cache := b.TempDir()
	data := bytes.Repeat([]byte("pinned transcript line\n"), 50_000)
	if err := os.WriteFile(filepath.Join(cache, "expected.out"), data, 0600); err != nil {
		b.Fatal(err)
	}
	span := sourceSpan{Path: "expected.out", First: 1, Last: 50_000, SHA256: digest(data)}
	for _, retain := range []bool{false, true} {
		b.Run(fmt.Sprintf("retain=%t", retain), func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(len(data)))
			for b.Loop() {
				var err error
				if retain {
					_, err = spanBytes(b.Context(), cache, span)
				} else {
					err = verifySpan(b.Context(), cache, span)
				}
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// TestSpanLimit distinguishes the prefix and excerpt ceilings, including early refusal of a long selected line.
func TestSpanLimit(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name, input, want string
		wantErr           bool
	}{
		{"Success: exact unterminated tail", "ab\ncd", "cd", false},
		{"Success: exact terminated line before unrelated suffix", "ab\nc\nmore", "c\n", false},
		{"Error: selected tail extends past cutoff", "ab\ncde", "", true},
		{"Error: selected tail fits member ceiling but exceeds excerpt ceiling", "a\ncde", "", true},
		{"Error: skipped line exceeds ceiling", "abcdef\nz", "", true},
	}
	for _, test := range tests {
		r := strings.NewReader(test.input)
		got, err := spanLines(t.Context(), r, sourceSpan{First: 2, Last: 2}, 5, 2)
		if (err != nil) != test.wantErr || test.wantErr && got != nil || string(got) != test.want || len(test.input)-r.Len() > 6 {
			t.Errorf("%s: got %q, read %d bytes: %v", test.name, got, len(test.input)-r.Len(), err)
		}
	}
	long := strings.NewReader("skip\n" + strings.Repeat("a", 64*sizes.KiB))
	got, err := spanLines(t.Context(), long, sourceSpan{First: 2, Last: 2}, maxSourceBytes, 2)
	if err == nil || got != nil || long.Len() == 0 {
		t.Fatalf("oversized selection: returned %d bytes with %d unread: %v", len(got), long.Len(), err)
	}
}

// TestTerminatedSQL distinguishes a real statement boundary from a parseable prefix or a quoted semicolon.
func TestTerminatedSQL(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name, sql string
		wantErr   bool
	}{
		{"Success: trailing upstream annotations", "SELECT 1; /* note */ -- done\n", false},
		{"Error: missing WHERE on the next source line", "SELECT 1; SELECT f.* FROM t f\n", true},
		{"Error: comment ends in semicolon", "SELECT f.* FROM t f -- ;", true},
		{"Error: NUL after a terminated prefix", "SELECT 1;\x00SELECT 2", true},
		{"Error: invalid UTF-8 after a complete statement", "SELECT 1; -- \xff\n", true},
		{"Success: genuine replacement character in a comment", "SELECT 1; -- \ufffd\n", false},
		{"Error: final semicolon inside dollar quoted value", "SELECT $$;$$", true},
	}
	for _, test := range tests {
		if err := terminatedSQL(test.sql); (err != nil) != test.wantErr {
			t.Errorf("%s: err=%v, wantErr=%t", test.name, err, test.wantErr)
		}
	}
}

// TestDecodeManifest checks that missing assertion coordinates and labels do not default to meaningful values.
func TestDecodeManifest(t *testing.T) {
	t.Parallel()
	const doc = `{"regression":[{"id":"test","queries":[{"action":0,"result":{"operation":0,"columns":[{"name":"","type":"int32"}],"rows":[[null]]}}],"failures":[{"action":1,"code":"unique_violation","at":"commit"}]}]}`
	tests := []struct {
		name, from, to string
		wantErr        bool
	}{
		{"Success: explicit zero ordinals and empty label", "", "", false},
		{"Error: null document is not a case manifest", doc, " \nnull\t", true},
		{"Error: omitted query action", `"action":0,`, "", true},
		{"Error: null failure action", `"action":1`, `"action":null`, true},
		{"Error: null result operation", `"operation":0`, `"operation":null`, true},
		{"Error: missing result label", `"name":"",`, "", true},
		{"Error: null result type", `"type":"int32"`, `"type":null`, true},
	}
	for _, test := range tests {
		m, err := decodeManifest([]byte(strings.Replace(doc, test.from, test.to, 1)))
		if (err != nil) != test.wantErr || test.wantErr && m.Regression != nil {
			t.Errorf("%s: partial cases %d, err %v", test.name, len(m.Regression), err)
		}
	}
}

// TestReadJSON refuses a null document or alternate member spellings and returns no decoded fields after an error.
func TestReadJSON(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		data    string
		wantErr bool
	}{
		{name: "Success: one known document", data: `{"name":"i","type":"int32"}`},
		{name: "Error: null is not a typed document", data: `null`, wantErr: true},
		{name: "Error: unknown field", data: `{"name":"i","type":"int32","unknown":1}`, wantErr: true},
		{name: "Error: wrong type after a valid label", data: `{"name":"i","type":32}`, wantErr: true},
		{name: "Error: trailing document", data: `{"name":"i","type":"int32"} {}`, wantErr: true},
		{name: "Error: duplicate field", data: `{"name":"i","type":"int32","type":"string"}`, wantErr: true},
		{name: "Error: a differently cased alias cannot replace a declared type", data: `{"name":"i","type":"int32","Type":"string"}`, wantErr: true},
		{name: "Error: a lone uppercase key is not its declared spelling", data: `{"NAME":"i","type":"int32"}`, wantErr: true},
	}

	for _, test := range tests {
		name := filepath.Join(t.TempDir(), "value.json")
		if err := os.WriteFile(name, []byte(test.data), 0600); err != nil {
			t.Fatal(err)
		}
		got, err := readJSON[column](name)
		want := column{Name: "i", Type: "int32"}
		if test.wantErr {
			want = column{}
		}
		if (err != nil) != test.wantErr || got != want {
			t.Errorf("%s: column=%v error=%v wantErr=%v", test.name, got, err, test.wantErr)
		}
	}
}

// TestWriteJSON checks that replacing a report does not modify a retained copy or follow a destination link.
func TestWriteJSON(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name    string
		link    func(string, string) error
		wantErr bool
	}{
		{"Success: existing hard link retains the previous report", os.Link, false},
		{"Error: output symlink is not a report file", os.Symlink, true},
	} {
		dir := t.TempDir()
		old, report := filepath.Join(dir, "previous"), filepath.Join(dir, "report")
		if err := os.WriteFile(old, []byte("previous\n"), 0600); err != nil {
			t.Fatal(err)
		}
		if err := test.link(old, report); err != nil {
			t.Fatal(err)
		}
		err := writeJSON(t.Context(), report, []int{1})
		if (err != nil) != test.wantErr {
			t.Fatalf("%s: writeJSON: %v", test.name, err)
		}
		if data, err := os.ReadFile(old); err != nil || string(data) != "previous\n" {
			t.Fatalf("%s: retained report %q, err %v", test.name, data, err)
		}
		if test.wantErr {
			if target, err := os.Readlink(report); err != nil || target != old {
				t.Fatalf("%s: link now points to %q, err %v", test.name, target, err)
			}
		} else if data, err := os.ReadFile(report); err != nil || string(data) != "[\n  1\n]\n" {
			t.Fatalf("%s: replacement report %q, err %v", test.name, data, err)
		}
	}
}

// cancelJSON ends the run while successfully encoding its last report value.
type cancelJSON func()

// MarshalJSON returns valid JSON after signaling cancellation.
func (c cancelJSON) MarshalJSON() ([]byte, error) {
	c()
	return []byte("1"), nil
}

// TestCanceledReport keeps the previous evidence when the run ends while its replacement is being encoded.
func TestCanceledReport(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	path := filepath.Join(dir, "report")
	if err := os.WriteFile(path, []byte("previous\n"), 0600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	if err := writeJSON(ctx, path, cancelJSON(cancel)); !errors.Is(err, context.Canceled) {
		t.Fatal("cancellation during report encoding returned", err)
	}
	if got, err := os.ReadFile(path); err != nil || string(got) != "previous\n" {
		t.Fatalf("old report = %q, err %v", got, err)
	}
}

// lineCount independently counts lines in a complete fixture; the lock represents an empty file as one line.
func lineCount(data []byte) int {
	return 1 + bytes.Count(bytes.TrimSuffix(data, []byte("\n")), []byte("\n"))
}

// TestInstallMember checks that replacing a cached file leaves its old contents intact for other names.
// A refused replacement or cancellation during the write must preserve the destination and leave no staging file.
func TestInstallMember(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name      string
		directory bool
		readFault bool
		cancel    bool
	}{
		{"Success: replace only the requested name", false, false, false},
		{"Error: cannot replace a directory", true, false, false},
		{"Error: source failed after delivering a prefix", false, true, false},
		{"Error: canceled after writing the complete replacement", false, false, true},
	} {
		root, err := os.OpenRoot(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := root.Close(); err != nil {
				t.Error(err)
			}
		})
		const dest = "sql/input.sql"
		write := func(dst io.Writer) error { _, err := io.WriteString(dst, "first"); return err }
		if err := installMember(t.Context(), root, dest, write); err != nil {
			t.Fatal(err)
		}
		if err := root.Link(dest, "previous"); err != nil {
			t.Fatal(err)
		}
		if test.directory {
			if err := root.Remove(dest); err != nil {
				t.Fatal(err)
			}
			if err := root.Mkdir(dest, 0700); err != nil {
				t.Fatal(err)
			}
		}
		ctx, cancel := context.WithCancel(t.Context())
		err = installMember(ctx, root, dest, func(dst io.Writer) error {
			_, err := io.WriteString(dst, "second")
			if test.cancel {
				cancel()
			}
			if test.readFault {
				return errors.Join(err, io.ErrUnexpectedEOF)
			}
			return err
		})
		cancel()
		if (err != nil) != (test.directory || test.readFault || test.cancel) || test.readFault && !errors.Is(err, io.ErrUnexpectedEOF) ||
			test.cancel && !errors.Is(err, context.Canceled) {
			t.Fatalf("%s: %v", test.name, err)
		}
		if got, err := root.ReadFile("previous"); err != nil || string(got) != "first" {
			t.Fatalf("%s: old contents %q, err %v", test.name, got, err)
		}
		entries, err := fs.ReadDir(root.FS(), "sql")
		if err != nil || len(entries) != 1 || entries[0].Name() != "input.sql" || entries[0].IsDir() != test.directory {
			t.Fatalf("%s: unexpected directory contents %v, err %v", test.name, entries, err)
		}
		if !test.directory {
			want := "second"
			if test.readFault || test.cancel {
				want = "first"
			}
			if got, err := root.ReadFile(dest); err != nil || string(got) != want {
				t.Fatalf("%s: installed contents %q, err %v", test.name, got, err)
			}
		}
	}
}

// TestVerifyCorpus checks selection, path identity, inventory completeness and byte drift in local fixtures.
func TestVerifyCorpus(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name       string
		changeBody bool
		omitFile   bool
		path       string
		suite      string
		wantErr    bool
	}{
		{name: "Success: complete pinned inventory"},
		{name: "Error: modified upstream bytes", changeBody: true, wantErr: true},
		{name: "Error: fixture omitted from inventory", omitFile: true, wantErr: true},
		{name: "Success: isolation grammar is support, not a schedule", path: "src/test/isolation/specparse.y", suite: "support"},
		{name: "Success: recovery output plugin source is support", path: "contrib/test_decoding/test_decoding.c", suite: "support"},
		{name: "Success: offline recovery control reader is support", path: "src/common/controldata_utils.c", suite: "support"},
		{name: "Error: locally built control reader is not an archive input", path: "src/bin/pg_controldata/pg_controldata", suite: "support", wantErr: true},
		{name: "Success: recovery prewarm extension default version upgrade script", path: "contrib/pg_prewarm/pg_prewarm--1.1--1.2.sql", suite: "support"},
		{name: "Success: streaming regression statistics extension upgrade", path: "contrib/pg_stat_statements/pg_stat_statements--1.11--1.12.sql", suite: "support"},
		{name: "Error: statistics extension's own test configuration is not the recovery configuration", path: "contrib/pg_stat_statements/pg_stat_statements.conf", suite: "support", wantErr: true},
		{name: "Error: prewarm extension's own regression script is not recovery support", path: "contrib/pg_prewarm/sql/pg_prewarm.sql", suite: "support", wantErr: true},
		{name: "Success: recovery extension install SQL is support", path: "src/test/modules/injection_points/injection_points--1.0.sql", suite: "support"},
		{name: "Error: extension regression SQL is not install SQL", path: "src/test/modules/injection_points/sql/injection_points.sql", suite: "support", wantErr: true},
		{name: "Error: compiled output plugin is not an archive input", path: "contrib/test_decoding/test_decoding.so", suite: "support", wantErr: true},
		{name: "Success: regression output selection map is support", path: "src/test/regress/resultmap", suite: "support"},
		{name: "Error: changed regression driver source", path: "src/test/regress/pg_regress_main.c", suite: "support", changeBody: true, wantErr: true},
		{name: "Error: locally built regression driver is not an archive input", path: "src/test/regress/pg_regress", suite: "support", wantErr: true},
		{name: "Error: generated isolation grammar is not an archive input", path: "src/test/isolation/specparse.c", wantErr: true},
		{name: "Error: an equivalent noncanonical path is not a second archive identity", path: "src/test/regress/sql/./test.sql", suite: "regression", wantErr: true},
	}
	for _, test := range tests {
		cache := t.TempDir()
		name, suite := test.path, test.suite
		if name == "" {
			name, suite = "src/test/regress/sql/test.sql", "regression"
		}
		dest := filepath.Join(cache, filepath.FromSlash(name))
		dir := filepath.Dir(dest)
		if err := os.MkdirAll(dir, 0700); err != nil {
			t.Fatal(err)
		}
		body := []byte("SELECT 1;\n")
		file := sourceFile{Path: name, Suite: suite, Lines: 1, SHA256: digest(body)}
		if test.changeBody {
			body = []byte("SELECT 2;\n")
		}
		if err := os.WriteFile(dest, body, 0600); err != nil {
			t.Fatal(err)
		}
		if test.omitFile {
			if err := os.WriteFile(filepath.Join(dir, "untracked.sql"), body, 0600); err != nil {
				t.Fatal(err)
			}
		}
		lock := corpusLock{Version: 1, Revision: upstreamRevision, Archive: upstreamArchive, ArchiveSHA256: upstreamSHA256, Files: []sourceFile{file}}
		err := verifyCorpus(t.Context(), cache, lock)
		if (err != nil) != test.wantErr {
			t.Errorf("%s: error=%v wantErr=%v", test.name, err, test.wantErr)
		}
	}
}

// TestCorpusMemberPaths checks that even byte-identical linked inputs cannot substitute for an extracted
// regular member during either complete verification or individual span reads.
func TestCorpusMemberPaths(t *testing.T) {
	t.Parallel()
	const name = "src/test/regress/sql/probe.sql"
	body := []byte("SELECT 1;\n")
	file := sourceFile{Path: name, Suite: "regression", Lines: 1, SHA256: digest(body)}
	lock := corpusLock{Version: 1, Revision: upstreamRevision, Archive: upstreamArchive, ArchiveSHA256: upstreamSHA256, Files: []sourceFile{file}}
	span := sourceSpan{Path: name, First: 1, Last: 1, SHA256: file.SHA256}
	for _, test := range []struct {
		name            string
		parent, outside bool
	}{{"Error: linked regular leaf in the same cache", false, false}, {"Error: directory alias within the cache", true, false},
		{"Error: ancestor points outside the cache", true, true}} {
		cache := t.TempDir()
		link := filepath.Join(cache, filepath.FromSlash(name))
		target := filepath.Join(cache, "copy")
		regular := target
		if test.parent {
			link = filepath.Dir(link)
			if test.outside {
				target = t.TempDir()
			}
			regular = filepath.Join(target, "probe.sql")
		}
		if err := os.MkdirAll(filepath.Dir(link), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Dir(regular), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(regular, body, 0600); err != nil {
			t.Fatal(err)
		}
		if !test.outside {
			var err error
			target, err = filepath.Rel(filepath.Dir(link), target)
			if err != nil {
				t.Fatal(err)
			}
		}
		if err := os.Symlink(target, link); err != nil {
			t.Fatal(err)
		}
		if err := verifyCorpus(t.Context(), cache, lock); err == nil {
			t.Errorf("%s: accepted inventory", test.name)
		}
		if got, err := spanBytes(t.Context(), cache, span); got != nil || err == nil {
			t.Errorf("%s: returned span %q, error %v", test.name, got, err)
		}
	}
}

// archiveInput makes archive reader and close failures independently observable.
type archiveInput struct {
	io.Reader
	closeErr error
	closes   int
	onClose  func()
}

// Close counts every attempt, runs the optional hook and returns the fixture's cleanup result.
func (a *archiveInput) Close() error {
	a.closes++
	if a.onClose != nil {
		a.onClose()
	}
	return a.closeErr
}

// TestReadArchive checks exact-fit acceptance and preservation of read and cleanup failures before extraction.
func TestReadArchive(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name     string
		body     string
		short    bool
		closeErr error
		wantErr  bool
	}{
		{"Success: exact ceiling", "abc", false, nil, false},
		{"Error: over ceiling", "abcd", false, nil, true},
		{"Error: complete input but close failed", "abc", false, io.ErrClosedPipe, true},
		{"Error: truncated input and failed close", "abc", true, io.ErrClosedPipe, true},
	} {
		src := &archiveInput{Reader: strings.NewReader(test.body), closeErr: test.closeErr}
		if test.short {
			src.Reader = io.MultiReader(src.Reader, iotest.ErrReader(io.ErrUnexpectedEOF))
		}
		data, err := readArchive(t.Context(), src, 3)
		if (err != nil) != test.wantErr || src.closes != 1 || (test.wantErr && data != nil) ||
			(!test.wantErr && string(data) != test.body) || (test.closeErr != nil && !errors.Is(err, test.closeErr)) ||
			(test.short && !errors.Is(err, io.ErrUnexpectedEOF)) {
			t.Errorf("%s: data %q, err %v, closes %d", test.name, data, err, src.closes)
		}
	}
}

// TestArchiveReadFaults checks that stalled and invalid reads after a valid prefix yield no extractable bytes.
func TestArchiveReadFaults(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		read    corpusRead
		wantErr error
		calls   int
	}{
		{"Error: stalled archive", func([]byte) (int, error) { return 0, nil }, io.ErrNoProgress, 101},
		{"Error: negative count with source failure", func([]byte) (int, error) { return -1, io.ErrUnexpectedEOF }, io.ErrUnexpectedEOF, 2},
		{"Error: count beyond supplied buffer", func(p []byte) (int, error) { return len(p) + 1, nil }, nil, 2},
	}
	for _, test := range tests {
		calls := 0
		src := &archiveInput{Reader: corpusRead(func(p []byte) (int, error) {
			calls++
			if calls == 1 {
				return copy(p, "abc"), nil
			}
			if calls > test.calls {
				t.Fatal(test.name, "read again after fault")
			}
			return test.read(p)
		})}
		data, err := readArchive(t.Context(), src, 6)
		if data != nil || err == nil || test.wantErr != nil && !errors.Is(err, test.wantErr) || calls != test.calls || src.closes != 1 {
			t.Errorf("%s: data %q, reads %d, closes %d, err %v", test.name, data, calls, src.closes, err)
		}

	}
}

// TestArchiveReadProgress checks that each delivered byte resets the empty-read allowance, including a final byte
// delivered with EOF, even when every read occurs at the edge of the allowance.
func TestArchiveReadProgress(t *testing.T) {
	t.Parallel()
	calls := 0
	src := &archiveInput{Reader: corpusRead(func(p []byte) (int, error) {
		calls++
		switch calls {
		case 100:
			return copy(p, "a"), nil
		case 200:
			return copy(p, "b"), io.EOF
		}
		return 0, nil
	})}
	data, err := readArchive(t.Context(), src, 2)
	if err != nil || string(data) != "ab" || src.closes != 1 || calls != 200 {
		t.Fatalf("archive data %q, reads %d, closes %d: %v", data, calls, src.closes, err)
	}
}

// TestSourceFingerprint checks exact line endings across chunks and bounded consumption after a size refusal.
func TestSourceFingerprint(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name, body string
		lines      int
		wantErr    bool
	}{
		{"Success: empty locked file", "", 1, false},
		{"Success: trailing blank line", "a\r\n\n", 2, false},
		{"Success: exact ceiling with unterminated line", "a\r\n\nbc", 3, false},
		{"Error: oversized file leaves remaining bytes unread", "abcdefghij", 0, true},
	}
	for _, test := range tests {
		src := strings.NewReader(test.body)
		sum, lines, err := sourceFingerprint(t.Context(), src, make([]byte, 2), 6)
		wantSum := digest([]byte(test.body))
		if test.wantErr {
			wantSum = ""
		}
		if (err != nil) != test.wantErr || sum != wantSum || lines != test.lines || src.Len() != max(0, len(test.body)-7) {
			t.Errorf("%s: sum %q, lines %d, remaining %d, err %v", test.name, sum, lines, src.Len(), err)
		}
	}
}

// corpusRead supplies a deterministic cancellation point during an archive or member read.
type corpusRead func([]byte) (int, error)

// Read delegates to the test's scheduled read.
func (r corpusRead) Read(p []byte) (int, error) { return r(p) }

// TestArchiveCancellation checks single close and withheld archive bytes on cancellation through cleanup.
func TestArchiveCancellation(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name      string
		before    bool
		atClose   bool
		last      error
		closeErr  error
		wantReads int
	}{
		{name: "Error: canceled before first read", before: true},
		{name: "Error: canceled between reads", wantReads: 1},
		{name: "Error: canceled with final archive bytes", last: io.EOF, wantReads: 1},
		{name: "Error: canceled during successful close", atClose: true, last: io.EOF, wantReads: 1},
		{name: "Error: truncated archive and cancellation during failed close", atClose: true, last: io.ErrUnexpectedEOF,
			closeErr: io.ErrClosedPipe, wantReads: 1},
	} {
		ctx, cancel := context.WithCancel(t.Context())
		if test.before {
			cancel()
		}
		reads := 0
		src := &archiveInput{Reader: corpusRead(func(p []byte) (int, error) {
			reads++
			if !test.atClose {
				cancel()
			}
			return copy(p, "abc"), test.last
		})}
		if test.atClose {
			src.onClose = cancel
		}
		src.closeErr = test.closeErr
		data, err := readArchive(ctx, src, 6)
		cancel()
		if data != nil || !errors.Is(err, context.Canceled) || reads != test.wantReads || src.closes != 1 ||
			test.closeErr != nil && !errors.Is(err, test.closeErr) || test.last == io.ErrUnexpectedEOF && !errors.Is(err, test.last) {
			t.Errorf("%s: data %q, reads %d, closes %d, err %v", test.name, data, reads, src.closes, err)
		}
	}
}

// TestFingerprintCancellation checks that neither partial nor final bytes can complete a canceled fingerprint.
func TestFingerprintCancellation(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name string
		last error
	}{
		{"Error: cancel between chunks", nil},
		{"Error: cancel with final bytes and EOF", io.EOF},
	} {
		ctx, cancel := context.WithCancel(t.Context())
		calls := 0
		src := corpusRead(func(p []byte) (int, error) {
			calls++
			cancel()
			if calls > 1 {
				t.Fatalf("%s: read again after cancellation", test.name)
			}
			return copy(p, "a\n"), test.last
		})
		sum, lines, err := sourceFingerprint(ctx, src, make([]byte, 2), 6)
		cancel()
		if !errors.Is(err, context.Canceled) || lines != 0 || sum != "" || calls != 1 {
			t.Errorf("%s: sum %q, lines %d, calls %d, err %v", test.name, sum, lines, calls, err)
		}
	}
}

func TestBoundedOutput(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		bytes   int
		viaCopy bool
		wantErr bool
	}{
		{name: "Success: exact output limit", bytes: 4 * sizes.MiB},
		{name: "Error: output exceeds limit", bytes: 4*sizes.MiB + 1, wantErr: true},
		{name: "Success: copied output fits", bytes: 4 * sizes.MiB, viaCopy: true},
		{name: "Error: io.Copy cannot bypass limit via ReaderFrom", bytes: 4*sizes.MiB + 1, viaCopy: true, wantErr: true},
	}
	for _, test := range tests {
		var output boundedOutput
		data := make([]byte, test.bytes)
		var err error
		if test.viaCopy {
			_, err = io.Copy(&output, io.LimitReader(bytes.NewReader(data), int64(len(data))))
		} else {
			_, err = output.Write(data)
		}
		if errors.Is(err, errOutputLimit) != test.wantErr {
			t.Errorf("%s: error=%v wantErr=%v", test.name, err, test.wantErr)
		}
	}
}

// TestRequestBoundaries checks that identical DML submitted under different endings is distinguishable to
// an external adapter without giving it any expected outcome or failure ordinal. A bad final operation must
// identify its position and withhold the entire request.
func TestRequestBoundaries(t *testing.T) {
	t.Parallel()
	const insert = "INSERT INTO t VALUES (1);"
	actions, version, err := parseActions(insert + "BEGIN;" + insert + "COMMIT;BEGIN;" + insert + "ROLLBACK;")
	if err != nil {
		t.Fatal(err)
	}
	req, err := requestFor(regressionCase{ID: "endings"}, actions, version)
	if err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	var wire struct {
		Actions []struct {
			End string `json:"end"`
		} `json:"actions"`
	}
	if err := json.Unmarshal(data, &wire); err != nil || len(wire.Actions) != 3 {
		t.Fatal("invalid serialized actions", err)
	}
	for i, want := range []string{"commit", "commit", "rollback"} {
		if got := wire.Actions[i].End; got != want {
			t.Errorf("action %d has ending %q; want %q", i, got, want)
		}
	}
	late := actions[2].nodes[0]
	late.GetInsertStmt().Relation.Relname = "\xff"
	for _, test := range []struct {
		name    string
		missing bool
	}{
		{"Error: unencodable operation after two completed actions", false},
		{"Error: absent operation after two completed actions", true},
	} {
		actions[2].nodes[0] = late
		if test.missing {
			actions[2].nodes[0] = nil
		}
		got, err := requestFor(regressionCase{ID: "endings", Observe: []string{"t"}}, actions, version)
		if err == nil || !strings.Contains(err.Error(), "action 2 operation 0") || !reflect.DeepEqual(got, adapterRequest{}) {
			t.Errorf("%s: returned %d actions, err %v", test.name, len(got.Actions), err)
		}
	}
}

func TestRequestDoesNotContainExpectations(t *testing.T) {
	t.Parallel()
	actions, version, err := parseActions("INSERT INTO t VALUES ('literal; DROP TABLE t');")
	if err != nil {
		t.Fatal(err)
	}
	request, err := requestFor(regressionCase{ID: "test", Observe: []string{"t"}}, actions, version)
	if err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(request)
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		t.Fatal(err)
	}
	for _, forbidden := range []string{"sql", "want", "failures", "queries", "upstream_expected"} {
		if _, exists := fields[forbidden]; exists {
			t.Errorf("adapter request leaks %s", forbidden)
		}
	}
	if len(request.Actions) != 1 || len(request.Actions[0].Operations) != 1 {
		t.Fatal("literal SQL text changed the typed operation count")
	}
}
