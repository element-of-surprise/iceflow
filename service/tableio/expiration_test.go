package tableio

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"

	"github.com/apache/iceberg-go/table"
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
)

// expirationHistory returns a 4096-snapshot fixture whose backup branch protects the older half of main.
func expirationHistory(b *testing.B) ([]byte, model.ImTable, ExpirationPolicy) {
	b.Helper()
	const n = 4096
	files := map[string][]byte{}
	tb, _ := closureTable(b, files, "expiration", model.TableID{1})
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(files[tb.Metadata.Location], &fields); err != nil {
		b.Fatal(err)
	}
	var snapshots bytes.Buffer
	snapshots.WriteByte('[')
	for id := 1; id <= n; id++ {
		if id != 1 {
			fmt.Fprintf(&snapshots, `,{"parent-snapshot-id":%d,`, id-1)
		} else {
			snapshots.WriteByte('{')
		}
		fmt.Fprintf(&snapshots, `"snapshot-id":%d,"sequence-number":%d,"timestamp-ms":%d,"manifest-list":"m%d"}`, id, id, id, id)
	}
	snapshots.WriteByte(']')
	fields["snapshots"] = snapshots.Bytes()
	fields["last-sequence-number"], fields["last-updated-ms"], fields["current-snapshot-id"] = []byte("4096"), []byte("4096"), []byte("4096")
	fields["refs"] = []byte(`{"main":{"snapshot-id":4096,"type":"branch"},"backup":{"snapshot-id":2048,"type":"branch"}}`)
	raw, err := json.Marshal(fields)
	if err != nil {
		b.Fatal(err)
	}
	return raw, tb.Immutable(), ExpirationPolicy{AsOfMS: n + 1, MaxAgeMS: 1, KeepLast: 1, Inventory: n}
}

// BenchmarkMetadataFields compares borrowing root members with decoding owned copies from the same large table history.
func BenchmarkMetadataFields(b *testing.B) {
	raw, _, _ := expirationHistory(b)
	for _, borrow := range []bool{false, true} {
		b.Run(fmt.Sprintf("borrow=%t", borrow), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				var fields map[string]json.RawMessage
				var err error
				if borrow {
					fields, err = metadataFields(b.Context(), raw)
				} else {
					err = json.Unmarshal(raw, &fields)
				}
				if err != nil || len(fields["snapshots"]) == 0 {
					b.Fatal("missing snapshot inventory", err)
				}
			}
		})
	}
}

// BenchmarkExpirationChild builds a complete local metadata child, including native parsing and retained-log checks.
func BenchmarkExpirationChild(b *testing.B) {
	raw, tb, p := expirationHistory(b)
	b.ReportAllocs()
	for b.Loop() {
		if got, err := p.child(b.Context(), raw, tb); err != nil || len(got) == 0 {
			b.Fatal("no expiration child", err)
		}
	}
}

// BenchmarkSnapshotLinks checks a complete parent chain at the expiration inventory ceiling, before selecting candidates.
func BenchmarkSnapshotLinks(b *testing.B) {
	const n = 4096
	for _, upgraded := range []bool{false, true} {
		b.Run(fmt.Sprintf("upgraded=%t", upgraded), func(b *testing.B) {
			snaps := make([]table.Snapshot, n)
			ids := make(map[int64]int, n)
			for i := range snaps {
				id := int64(n - i)
				snaps[i].SnapshotID, ids[id] = id, i
				if !upgraded {
					snaps[i].SequenceNumber = id
				}
				if id > 1 {
					snaps[i].ParentSnapshotID = new(id - 1)
				}
			}
			ctx := b.Context()
			inventory := snapshotInventory{snapshots: snaps, positions: ids}
			b.ReportAllocs()
			for b.Loop() {
				if err := inventory.checkSnapshotLinks(ctx); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkSnapshotInventory checks snapshot identities, sequences, the log and ancestry in already parsed metadata.
func BenchmarkSnapshotInventory(b *testing.B) {
	raw, tb, p := expirationHistory(b)
	meta, err := expirationParent(b.Context(), raw, tb.GetID(), p.Inventory)
	if err != nil {
		b.Fatal(err)
	}
	ids := map[int]bool{0: true}
	for _, unordered := range []bool{false, true} {
		b.Run(fmt.Sprintf("unordered=%t", unordered), func(b *testing.B) {
			snaps := slices.Clone(meta.snapshots)
			if unordered {
				snaps[0], snaps[1] = snaps[1], snaps[0]
			}
			b.ReportAllocs()
			for b.Loop() {
				s := snapshotInventory{snapshots: snaps, positions: make(map[int64]int, len(snaps))}
				if err := s.checkSnapshotHistory(b.Context(), meta, ids); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// TestExpirationCandidatesRetainSet distinguishes malformed explicit IDs from an exhausted inventory budget.
func TestExpirationCandidatesRetainSet(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name    string
		ids     []int64
		wantErr bool
	}{
		{"Success: increasing", []int64{1, 2, 3, 5}, false},
		{"Success: decreasing", []int64{5, 3, 2, 1}, false},
		{"Success: two decreasing ranges", []int64{2, 1, 5, 3}, false},
		{"Error: overlapping decreasing ranges", []int64{5, 2, 7, 5, 3}, true},
		{"Error: zero in decreasing range", []int64{3, 2, 0}, true},
		{"Success: late descent", []int64{1, 3, 5, 2}, false},
		{"Success: two ordered ranges wrap at one", []int64{3, 5, 1, 2}, false},
		{"Success: second descent retains distinct interior IDs", []int64{5, 7, 2, 4, 3}, false},
		{"Error: final ID repeats the first across the wrap", []int64{3, 5, 1, 3}, true},
		{"Error: second descent repeats an interior ID", []int64{5, 7, 2, 4, 2}, true},
		{"Error: repeated after descent", []int64{1, 3, 5, 1}, true},
		{"Error: nonpositive after descent", []int64{1, 3, 2, 0}, true},
	} {
		p := ExpirationPolicy{AsOfMS: 2, MaxAgeMS: 1, KeepLast: 1, Inventory: len(test.ids), Retain: immutable.NewSlice(test.ids)}
		if err := p.validate(t.Context()); (err != nil) != test.wantErr ||
			test.wantErr && errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
			t.Errorf("%s: %v", test.name, err)
		}
	}
}

// TestExpirationCandidatesRetainOracle compares the ordered fast path and unordered fallback with direct membership
// for every sequence of up to five IDs drawn from four positive IDs and zero, including the largest native ID.
func TestExpirationCandidatesRetainOracle(t *testing.T) {
	t.Parallel()
	p := ExpirationPolicy{AsOfMS: 2, MaxAgeMS: 1, KeepLast: 1, Inventory: 5}
	var visit func([]int64)
	visit = func(ids []int64) {
		seen := map[int64]bool{}
		wantErr := false
		for _, id := range ids {
			wantErr = wantErr || id <= 0 || seen[id]
			seen[id] = true
		}
		p.Retain = immutable.NewSlice(ids)
		if err := p.validate(t.Context()); (err != nil) != wantErr ||
			wantErr && errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
			t.Fatalf("IDs %v: want invalid argument %t, got %v", ids, wantErr, err)
		}
		if len(ids) < p.Inventory {
			for _, id := range [...]int64{0, 1, 2, 3, math.MaxInt64} {
				visit(append(ids, id))
			}
		}
	}
	visit(nil)
}

// BenchmarkExpirationRetainSet validates ordered and rotated sets and refuses a repeated endpoint at the inventory ceiling.
func BenchmarkExpirationRetainSet(b *testing.B) {
	ids := make([]int64, model.MaxExpirationSnapshots)
	for i := range ids {
		ids[i] = int64(i + 1)
	}
	for _, test := range []struct {
		name    string
		offset  int
		wantErr bool
	}{
		{"sorted", 0, false},
		{"rotated", len(ids) / 2, false},
		{"descending", 0, false},
		{"descending-rotated", len(ids) / 2, false},
		{"repeated-endpoint", len(ids) / 2, true},
	} {
		b.Run(test.name, func(b *testing.B) {
			retain := slices.Concat(ids[test.offset:], ids[:test.offset])
			if strings.HasPrefix(test.name, "descending") {
				slices.Reverse(retain)
			}
			if test.wantErr {
				retain[len(retain)-1] = retain[0]
			}
			p := ExpirationPolicy{AsOfMS: 2, MaxAgeMS: 1, KeepLast: 1, Inventory: len(ids), Retain: immutable.NewSlice(retain)}
			b.ReportAllocs()
			for b.Loop() {
				if err := p.validate(b.Context()); (err != nil) != test.wantErr {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkExpirationAncestors walks a validated main history at the inventory ceiling. A second branch protects
// the older half of that history; the current main snapshot is too new to nominate.
func BenchmarkExpirationAncestors(b *testing.B) {
	raw, tb, p := expirationHistory(b)
	n := p.Inventory
	meta, err := expirationParent(b.Context(), raw, tb.GetID(), p.Inventory)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		got, err := p.selectAncestors(b.Context(), meta)
		if err != nil || len(got) != n/2-1 || got[0] != int64(n-1) || got[len(got)-1] != int64(n/2+1) {
			b.Fatalf("selected %d ancestors: %v", len(got), err)
		}
	}
}

// BenchmarkExpirationHeadTag measures a head tag alone and with explicit IDs already covered by count or age.
func BenchmarkExpirationHeadTag(b *testing.B) {
	raw, tb, p := expirationHistory(b)
	raw = bytes.Replace(raw, []byte(`"backup":{"snapshot-id":2048,"type":"branch"}`), []byte(`"release":{"snapshot-id":4096,"type":"tag"}`), 1)
	meta, err := expirationParent(b.Context(), raw, tb.GetID(), p.Inventory)
	if err != nil {
		b.Fatal(err)
	}
	for _, test := range []struct {
		name string
		age  int64
		ids  []int64
	}{
		{"tag", 1, nil},
		{"tag-and-explicit", 2, []int64{4096, 4095}},
	} {
		b.Run(test.name, func(b *testing.B) {
			p := p
			p.MaxAgeMS, p.Retain = test.age, immutable.NewSlice(test.ids)
			first := p.AsOfMS - p.MaxAgeMS - 1
			b.ReportAllocs()
			for b.Loop() {
				got, err := p.selectAncestors(b.Context(), meta)
				if err != nil || int64(len(got)) != first || got[0] != first || got[len(got)-1] != 1 {
					b.Fatalf("selected %d ancestors: %v", len(got), err)
				}
			}
		})
	}
}

// BenchmarkExpirationKeepAll measures selection when a floor, explicit IDs or a second branch retain all of main.
func BenchmarkExpirationKeepAll(b *testing.B) {
	for _, floor := range []string{"caller", "main", "explicit", "same-head"} {
		b.Run(floor, func(b *testing.B) {
			raw, tb, p := expirationHistory(b)
			if floor == "caller" {
				p.KeepLast = p.Inventory
			} else if floor == "main" {
				raw = bytes.Replace(raw, []byte(`"main":{`), []byte(`"main":{"min-snapshots-to-keep":4096,`), 1)
			} else if floor == "explicit" {
				ids := make([]int64, p.Inventory)
				for i := range ids {
					ids[i] = int64(i + 1)
				}
				p.Retain = immutable.NewSlice(ids)
			} else {
				raw = bytes.Replace(raw, []byte(`"backup":{"snapshot-id":2048`), []byte(`"backup":{"snapshot-id":4096`), 1)
			}
			meta, err := expirationParent(b.Context(), raw, tb.GetID(), p.Inventory)
			if err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			for b.Loop() {
				if got, err := p.selectAncestors(b.Context(), meta); err != nil || len(got) != 0 {
					b.Fatalf("selected %d retained ancestors: %v", len(got), err)
				}
			}
		})
	}
}

// BenchmarkAppendParentLog measures validating a long predecessor log and retaining only the immediate parent.
// The native metadata is parsed before the timed loop; this measures no file access or publication.
func BenchmarkAppendParentLog(b *testing.B) {
	files := map[string][]byte{}
	tb, _ := closureTable(b, files, "log", model.TableID{1})
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(files[tb.Metadata.Location], &fields); err != nil {
		b.Fatal(err)
	}
	entries := make([]table.MetadataLogEntry, 4096)
	for i := range entries {
		entries[i] = table.MetadataLogEntry{MetadataFile: fmt.Sprintf("prior-%d", i), TimestampMs: 1}
	}
	log, err := json.Marshal(entries)
	if err != nil {
		b.Fatal(err)
	}
	fields["metadata-log"], fields["properties"] = log, json.RawMessage(`{"write.metadata.previous-versions-max":"1"}`)
	raw, err := json.Marshal(fields)
	if err != nil {
		b.Fatal(err)
	}
	meta, err := expirationParent(b.Context(), raw, tb.ID, model.MaxExpirationSnapshots)
	if err != nil {
		b.Fatal(err)
	}
	want, err := json.Marshal([]table.MetadataLogEntry{{MetadataFile: tb.Metadata.Location, TimestampMs: meta.LastUpdatedMillis()}})
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		got, err := appendParentLog(b.Context(), meta, log, tb.Metadata.Location)
		if err != nil || !bytes.Equal(got, want) {
			b.Fatal("incorrect predecessor log", err)
		}
	}
}

// BenchmarkExpirationLog retains two extension-bearing visits after a long discarded prefix and appends a record.
// The parent is already parsed in production; this measures only the raw log edit.
func BenchmarkExpirationLog(b *testing.B) {
	const prefix = `{"timestamp-ms":1,"snapshot-id":2},`
	const suffix = `{"timestamp-ms":2,"snapshot-id":3,"n":9007199254740993},{"timestamp-ms":3,"snapshot-id":4}`
	last := json.RawMessage(`{"timestamp-ms":4,"snapshot-id":5}`)
	raw := json.RawMessage("[" + strings.Repeat(prefix, 4094) + suffix + "]")
	want := []byte("[" + suffix + "," + string(last) + "]")
	b.ReportAllocs()
	for b.Loop() {
		got, err := expirationLog(b.Context(), raw, 4094, 2, last)
		if err != nil || !bytes.Equal(got, want) {
			b.Fatal("incorrect retained log", err)
		}
	}
}

// TestExpirationCandidatesRawLog requires the raw history to match the native traversal exactly. Retained
// extensions and repeated visits survive compaction without decoding extension numbers into floating point.
func TestExpirationCandidatesRawLog(t *testing.T) {
	t.Parallel()
	const retained = `{"id":2,"note":[9007199254740993,{"label":"x,y"}]}`
	for _, test := range []struct {
		name, raw string
		wantErr   bool
	}{
		{"Success: whitespace and repeated visits", "[ {}, \n " + retained + "," + retained + " \t]", false},
		{"Error: short raw history", "[{}," + retained + "]", true},
		{"Error: longer raw history", "[{}," + retained + "," + retained + ",{}]", true},
		{"Error: data after the raw array", "[{}," + retained + "," + retained + "] null", true},
	} {
		got, err := expirationLog(t.Context(), json.RawMessage(test.raw), 1, 2, nil)
		if (err != nil) != test.wantErr || test.wantErr && got != nil || !test.wantErr && string(got) != "["+retained+","+retained+"]" {
			t.Errorf("%s: log %q, error %v", test.name, got, err)
		}
	}
}

// TestExpirationCandidatesRecordViews checks the raw spans shared by expiration and schema editing.
// Appending to a borrowed record cannot overwrite a neighboring record, and cancellation returns no partial selection.
func TestExpirationCandidatesRecordViews(t *testing.T) {
	t.Parallel()
	const record = `{"note":"x,]","n":9007199254740993}`
	const doc = "[\n " + record + ", {\"drop\":true},\t" + record + " ]"
	raw := []byte(doc)
	got, err := selectRecords(t.Context(), raw, nil, 3, func(i int) bool { return i != 1 })
	if err != nil || len(got) != 2 {
		t.Fatalf("selected %d records, want 2: %v", len(got), err)
	}
	for i, start := range []int{strings.Index(doc, record), strings.LastIndex(doc, record)} {
		if string(got[i]) != record || &got[i][0] != &raw[start] {
			t.Fatalf("record %d does not borrow the expected source span", i)
		}
		got[i] = append(got[i], '!')
	}
	if string(raw) != doc {
		t.Fatal("appending to a selected record changed the parent metadata")
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	got, err = selectRecords(ctx, raw, nil, 3, func(i int) bool {
		if i == 2 {
			cancel()
		}
		return i != 2
	})
	if got != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled final selection returned %d records, error %v", len(got), err)
	}
}

// TestExpirationCandidatesInput distinguishes size and cancellation refusals from an incomplete or contradictory
// snapshot log, even when there is no ancestor to expire. Present history logs must be arrays; an explicit epoch
// or repeated retained ID is valid.
func TestExpirationCandidatesInput(t *testing.T) {
	t.Parallel()
	files := map[string][]byte{}
	tb, _ := closureTable(t, files, "bounded", model.TableID{1})
	raw := files[tb.Metadata.Location]
	atLimit := append(raw, bytes.Repeat([]byte(" "), flatLimit-len(raw))...)
	if _, err := expirationParent(t.Context(), atLimit, tb.ID, 1); err != nil {
		t.Fatal("valid metadata at the byte ceiling", err)
	}
	if parent, err := expirationParent(t.Context(), append(atLimit, '!'), tb.ID, 1); parent != nil ||
		errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED {
		t.Fatal("oversized input reached the parser", err)
	}
	stopped, cancel := context.WithCancel(t.Context())
	cancel()
	if parent, err := expirationParent(stopped, []byte("!"), tb.ID, 1); parent != nil || !errors.Is(err, context.Canceled) {
		t.Fatal("canceled input reached the parser", err)
	}
	for _, over := range []string{`{"snapshots":[{},{"snapshot-id":"invalid"}]}`, `{"refs":{"a":{},"b":{"type":"invalid"}}}`} {
		if parent, err := expirationParent(t.Context(), []byte(over), tb.ID, 1); parent != nil ||
			errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED {
			t.Fatal("oversized inventory reached the native parser", err)
		}
	}
	for _, invalid := range []string{`{"snapshots":[],"snapshots":[{},{}]}`, `{"refs":{},"refs":{"a":{},"b":{}}}`,
		`{"snapshot-log":[],"snapshot-log":[]}`, `{"metadata-log":[],"Metadata-Log":[]}`,
		`{"snapshot-log":[{},null]}`, `{"metadata-log":[{},"not a file entry"]}`,
		`{"snapshots":[null,{}]}`, `{"refs":{"main":[],"other":{}}}`, `{"snapshots":[]} {}`, `{"refs":{}} !`,
		`{"snapshots":[{},null]}`, `{"refs":{"main":{},"other":[]}}`, `{"snapshots":[{},`, `{"refs":{"main":{},`} {
		if err := checkExpirationInventory(t.Context(), []byte(invalid), 1); errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA {
			t.Fatal("corrupt inventory document must be refused before native parsing", invalid, err)
		}
	}
	p := ExpirationPolicy{AsOfMS: 100, MaxAgeMS: 1, KeepLast: 1, Inventory: 2}
	for _, invalid := range []string{`"refs":null,"snapshots":[`, `"refs":[],"snapshots":[`,
		`"snapshots":null,"unused":[`, `"snapshots":{},"unused":[`, `"snapshot-log":null,"snapshots":[`,
		`"metadata-log":null,"snapshots":[`, `"properties":null,"snapshots":[`} {
		src := bytes.Replace(raw, []byte(`"snapshots":[`), []byte(invalid), 1)
		ids, selectErr := p.candidates(t.Context(), src, tb.ID)
		child, childErr := p.child(t.Context(), src, tb.Immutable())
		if ids != nil || child != nil || errors.Details(selectErr).GetKind() != pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA ||
			errors.Details(childErr).GetKind() != pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA {
			t.Fatalf("malformed inventory %s: candidates %v, child present %v, errors %v, %v", invalid, ids, child != nil, selectErr, childErr)
		}
	}
	for _, test := range []struct {
		name, log string
		wantErr   bool
	}{
		{"Success: current snapshot logged twice", `[{"snapshot-id":7,"timestamp-ms":10},{"snapshot-id":7,"timestamp-ms":10}]`, false},
		{"Success: explicit epoch in snapshot log", `[{"snapshot-id":7,"timestamp-ms":0}]`, false},
		{"Error: missing snapshot log timestamp", `[{"snapshot-id":7}]`, true},
		{"Error: null snapshot log timestamp", `[{"snapshot-id":7,"timestamp-ms":null}]`, true},
		{"Error: stale final entry", `[{"snapshot-id":6,"timestamp-ms":9}]`, true},
		{"Error: stale earlier entry even though head is current", `[{"snapshot-id":6,"timestamp-ms":9},{"snapshot-id":7,"timestamp-ms":10}]`, true},
	} {
		src := bytes.Replace(raw, []byte(`"snapshots":[`), []byte(`"snapshot-log":`+test.log+`,"snapshots":[`), 1)
		ids, selectErr := p.candidates(t.Context(), src, tb.ID)
		child, childErr := p.child(t.Context(), src, tb.Immutable())
		if ids != nil || child != nil || (selectErr != nil) != test.wantErr || (childErr != nil) != test.wantErr ||
			test.wantErr && (errors.Details(selectErr).GetKind() != pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA ||
				errors.Details(childErr).GetKind() != pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA) {
			t.Fatalf("%s: selected %v, preview %v, errors %v, %v", test.name, ids, child, selectErr, childErr)
		}
	}
}

// TestExpirationCandidatesChild requires a lossless retained snapshot and rejects shadowed policy and log
// declarations or absent, null or conflicting previous file times, even outside the retained suffix.
// A native decoder's interpretation of ambiguous input is not an oracle for its own output.
func TestExpirationCandidatesChild(t *testing.T) {
	t.Parallel()
	files := map[string][]byte{}
	tb, _ := closureTable(t, files, "child", model.TableID{1})
	var root map[string]json.RawMessage
	if err := json.Unmarshal(files[tb.Metadata.Location], &root); err != nil {
		t.Fatal(err)
	}
	root["snapshots"] = json.RawMessage(`[{"snapshot-id":9,"timestamp-ms":1,"sequence-number":0,"manifest-list":"m1"},{"snapshot-id":7,"parent-snapshot-id":9,"timestamp-ms":10,"sequence-number":1,"manifest-list":"m2","extra":{"n":9007199254740993}}]`)
	const log = `[{"snapshot-id":9,"timestamp-ms":1},{"snapshot-id":7,"timestamp-ms":10}]`
	tests := []struct {
		name, log, meta, props string
		wantErr                bool
	}{
		{"Success: preserve unknown retained snapshot fields", log, "[]", "{}", false},
		{"Success: explicit table age permits a child", log, "[]", `{"history.expire.max-snapshot-age-ms":"50"}`, false},
		{"Error: null property map cannot authorize expiration with caller floors alone", log, "[]", `null`, true},
		{"Error: duplicate table ages cannot shorten retention", log, "[]", `{"history.expire.max-snapshot-age-ms":"100","history.expire.max-snapshot-age-ms":"1"}`, true},
		{"Success: repeated previous name and time agree", log, `[{"metadata-file":"a","timestamp-ms":1},{"metadata-file":"a","timestamp-ms":1}]`, "{}", false},
		{"Success: explicit epoch in previous file log", log, `[{"metadata-file":"a","timestamp-ms":0}]`, "{}", false},
		{"Error: retention would discard an undated previous file", log, `[{"metadata-file":"a"}]`, `{"write.metadata.previous-versions-max":"1"}`, true},
		{"Error: null previous file timestamp", log, `[{"metadata-file":"a","timestamp-ms":null}]`, "{}", true},
		{"Error: source log ends at the snapshot being expired", `[{"snapshot-id":9,"timestamp-ms":1}]`, "[]", "{}", true},
		{"Error: duplicate extension in retained snapshot log", `[{"snapshot-id":7,"timestamp-ms":10,"extra":1,"extra":2}]`, "[]", "{}", true},
		{"Error: shadowed current snapshot log ID", `[{"snapshot-id":7,"SNAPSHOT-ID":9,"timestamp-ms":10}]`, "[]", "{}", true},
		{"Error: duplicate previous file entry name", log, `[{"metadata-file":"a","metadata-file":"b","timestamp-ms":1}]`, "{}", true},
		{"Success: distinct case-sensitive log extensions", log, `[{"metadata-file":"a","timestamp-ms":1,"extra":1,"EXTRA":2}]`, "{}", false},
		{"Error: conflicting extensions on a retained previous file", log, `[{"metadata-file":"a","timestamp-ms":1,"extra":1,"extra":2}]`, "{}", true},
		{"Error: one immutable previous file has conflicting update times", log, `[{"metadata-file":"a","timestamp-ms":1},{"metadata-file":"a","timestamp-ms":2}]`, `{"write.metadata.previous-versions-max":"1"}`, true},
		{"Error: expiration would trim an unnamed previous file", log, `[{"metadata-file":"","timestamp-ms":1}]`, `{"write.metadata.previous-versions-max":"1"}`, true},
		{"Error: expiration would trim the parent's reference to itself", log, `[{"metadata-file":"` + tb.Metadata.Location + `","timestamp-ms":1}]`, `{"write.metadata.previous-versions-max":"1"}`, true},
		{"Error: conflicting deletion declarations", log, "[]", `{"write.metadata.delete-after-commit.enabled":"true","write.metadata.delete-after-commit.enabled":"false"}`, true},
		{"Error: enabled metadata cleanup", log, "[]", `{"write.metadata.delete-after-commit.enabled":"true"}`, true},
	}
	for _, test := range tests {
		root["snapshot-log"], root["metadata-log"], root["properties"] = json.RawMessage(test.log), json.RawMessage(test.meta), json.RawMessage(test.props)
		raw, err := json.Marshal(root)
		if err != nil {
			t.Fatal(err)
		}
		got, err := (ExpirationPolicy{AsOfMS: 100, MaxAgeMS: 1, KeepLast: 1, Inventory: 2}).child(t.Context(), raw, tb.Immutable())
		if (err != nil) != test.wantErr || test.wantErr && got != nil || !test.wantErr && !bytes.Contains(got, []byte(`"extra":{"n":9007199254740993}`)) {
			t.Fatalf("%s: child present %v, error %v", test.name, got != nil, err)
		}
	}
}

// TestExpirationCandidatesClock requires replay to use the policy timestamp even when the parent metadata is
// ahead of local wall time. A clock reversal between snapshots does not override an individual age or ID hold.
// The log is trimmed at its last gap regardless of which hold kept the oldest snapshot. Once its child loses
// the intermediate snapshot, a later policy cannot reach the disconnected ancestor by scanning the inventory.
func TestExpirationCandidatesClock(t *testing.T) {
	t.Parallel()
	files := map[string][]byte{}
	tb, _ := closureTable(t, files, "clock", model.TableID{1})
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(files[tb.Metadata.Location], &fields); err != nil {
		t.Fatal(err)
	}
	fields["last-updated-ms"] = json.RawMessage("4102444800000")
	fields["last-sequence-number"] = json.RawMessage("3")
	fields["snapshot-log"] = json.RawMessage(`[{"snapshot-id":8,"timestamp-ms":4102444800000},{"snapshot-id":9,"timestamp-ms":4102444800000},{"snapshot-id":7,"timestamp-ms":4102444800000}]`)
	for _, test := range []struct {
		name       string
		oldestMS   int64
		retain     []int64
		wantOldest bool
	}{
		{"Success: explicit hold survives a log gap", 1, []int64{8}, true},
		{"Success: exact age boundary survives a log gap", 4102444800000, nil, true},
		{"Success: one millisecond past boundary expires without a hold", 4102444799999, nil, false},
	} {
		fields["snapshots"] = json.RawMessage(fmt.Sprintf(`[{"snapshot-id":8,"timestamp-ms":%d,"sequence-number":1,"manifest-list":"m0"},
			{"snapshot-id":9,"parent-snapshot-id":8,"timestamp-ms":2,"sequence-number":2,"manifest-list":"m1"},
			{"snapshot-id":7,"parent-snapshot-id":9,"timestamp-ms":4102444800000,"sequence-number":3,"manifest-list":"m2"}]`, test.oldestMS))
		raw, err := json.Marshal(fields)
		if err != nil {
			t.Fatal(err)
		}
		p := ExpirationPolicy{AsOfMS: 4102444800001, MaxAgeMS: 1, KeepLast: 1, Inventory: 3, Retain: immutable.NewSlice(test.retain)}
		child, err := p.child(t.Context(), raw, tb.Immutable())
		if err != nil {
			t.Fatal(test.name, err)
		}
		var got map[string]json.RawMessage
		if err := json.Unmarshal(child, &got); err != nil || string(got["last-updated-ms"]) != "4102444800001" {
			t.Fatalf("%s: wrong expiration timestamp: %v", test.name, err)
		}
		if bytes.Contains(got["snapshots"], []byte(`"snapshot-id":8`)) != test.wantOldest || bytes.Contains(got["snapshots"], []byte(`"snapshot-id":9`)) ||
			string(got["snapshot-log"]) != `[{"snapshot-id":7,"timestamp-ms":4102444800000}]` {
			t.Fatalf("%s: snapshots %s, log %s", test.name, got["snapshots"], got["snapshot-log"])
		}
		if test.wantOldest {
			later := ExpirationPolicy{AsOfMS: p.AsOfMS + 1, MaxAgeMS: 1, KeepLast: 1, Inventory: 3}
			if ids, err := later.candidates(t.Context(), raw, tb.ID); err != nil || !slices.Equal(ids, []int64{9, 8}) {
				t.Fatalf("%s: expected both connected ancestors to be eligible, got %v, %v", test.name, ids, err)
			}
			if ids, err := later.candidates(t.Context(), child, tb.ID); err != nil || len(ids) != 0 {
				t.Fatalf("%s: disconnected ancestor nominated after hold lapsed: %v, %v", test.name, ids, err)
			}
		}
	}
}

// TestExpirationCandidatesRollback distinguishes a rolled-back head from a main ancestor. Expiration retains
// the abandoned snapshot in source order, including its extension, and preserves the log after its last expired visit.
// Lowering the count floor on that child nominates the connected parent but not the abandoned sibling.
// On the original metadata a branch at the abandoned head protects the shared rollback target; a tag protects only
// the abandoned head, whose record and ref survive even when its visit falls outside the retained log suffix.
// Even past its declared ref lifetime, a tag on the rollback target keeps that snapshot and its surviving log visits;
// a branch there also keeps its parent. Reapplying the same policy to the preview must not create a ref-only child.
func TestExpirationCandidatesRollback(t *testing.T) {
	t.Parallel()
	files := map[string][]byte{}
	tb, _ := closureTable(t, files, "rollback", model.TableID{1})
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(files[tb.Metadata.Location], &fields); err != nil {
		t.Fatal(err)
	}
	fields["last-sequence-number"] = json.RawMessage("4")
	fields["snapshots"] = json.RawMessage(`[{"snapshot-id":7,"parent-snapshot-id":3,"timestamp-ms":5,"sequence-number":4,"manifest-list":"m4"},
		{"snapshot-id":9,"timestamp-ms":1,"sequence-number":1,"manifest-list":"m1"},
		{"snapshot-id":1,"parent-snapshot-id":3,"timestamp-ms":3,"sequence-number":3,"manifest-list":"abandoned","x-counter":9007199254740993},
		{"snapshot-id":3,"parent-snapshot-id":9,"timestamp-ms":2,"sequence-number":2,"manifest-list":"m2"}]`)
	const prefix = `{"snapshot-id":9,"timestamp-ms":1},{"snapshot-id":3,"timestamp-ms":2},{"snapshot-id":9,"timestamp-ms":2}`
	const suffix = `{"snapshot-id":3,"timestamp-ms":2,"note":"revisit"},{"snapshot-id":1,"timestamp-ms":3},{"snapshot-id":3,"timestamp-ms":4},{"snapshot-id":7,"timestamp-ms":5}`
	fields["snapshot-log"] = json.RawMessage(`[` + prefix + `,` + suffix + `]`)
	raw, err := json.Marshal(fields)
	if err != nil {
		t.Fatal(err)
	}
	p := ExpirationPolicy{AsOfMS: 100, MaxAgeMS: 1, KeepLast: 2, Inventory: 4}
	ids, err := p.candidates(t.Context(), raw, tb.ID)
	if err != nil || !slices.Equal(ids, []int64{9}) {
		t.Fatalf("main candidates %v, error %v", ids, err)
	}
	child, err := p.child(t.Context(), raw, tb.Immutable())
	if err != nil {
		t.Fatal(err)
	}
	type history struct {
		Snapshots []struct {
			ID      int64           `json:"snapshot-id"`
			Counter json.RawMessage `json:"x-counter"`
		} `json:"snapshots"`
		Log  json.RawMessage `json:"snapshot-log"`
		Refs json.RawMessage `json:"refs"`
	}
	var got history
	if err := json.Unmarshal(child, &got); err != nil {
		t.Fatal(err)
	}
	var retained []int64
	for _, s := range got.Snapshots {
		retained = append(retained, s.ID)
	}
	if !slices.Equal(retained, []int64{7, 1, 3}) || string(got.Log) != "["+suffix+"]" {
		t.Fatalf("retained snapshots %v, log %s", retained, got.Log)
	}
	if counter := got.Snapshots[1].Counter; string(counter) != "9007199254740993" {
		t.Fatalf("abandoned snapshot extension changed: got %s", counter)
	}
	p.KeepLast = 1
	if ids, err := p.candidates(t.Context(), child, tb.ID); err != nil || !slices.Equal(ids, []int64{3}) {
		t.Fatalf("second selection should reach the rollback target but not the abandoned sibling: %v, %v", ids, err)
	}
	for _, test := range []struct {
		name, ref  string
		want, kept []int64
		log        string
	}{
		{"Success: branch on abandoned head holds shared ancestry", `{"type":"branch","snapshot-id":1}`, nil, nil, ""},
		{"Success: tag on abandoned head holds only its target", `{"type":"tag","snapshot-id":1}`, []int64{3, 9}, []int64{7, 1}, `[{"snapshot-id":7,"timestamp-ms":5}]`},
		{"Success: old branch on rollback target still holds its parent", `{"type":"branch","snapshot-id":3,"max-ref-age-ms":1}`, nil, nil, ""},
		{"Success: old tag on rollback target retains its visits but not its parent", `{"type":"tag","snapshot-id":3,"max-ref-age-ms":1}`, []int64{9}, []int64{7, 1, 3}, "[" + suffix + "]"},
	} {
		fields["refs"] = json.RawMessage(`{"main":{"type":"branch","snapshot-id":7},"saved":` + test.ref + `}`)
		parent, err := json.Marshal(fields)
		if err != nil {
			t.Fatal(test.name, err)
		}
		if ids, err := p.candidates(t.Context(), parent, tb.ID); err != nil || !slices.Equal(ids, test.want) {
			t.Fatalf("%s: candidates %v, want %v: %v", test.name, ids, test.want, err)
		}
		preview, err := p.child(t.Context(), parent, tb.Immutable())
		if err != nil || (preview == nil) != (len(test.want) == 0) {
			t.Fatalf("%s: child present %t: %v", test.name, preview != nil, err)
		}
		if preview == nil {
			continue
		}
		var saved history
		if err := json.Unmarshal(preview, &saved); err != nil {
			t.Fatal(test.name, err)
		}
		if !bytes.Equal(saved.Refs, fields["refs"]) || string(saved.Log) != test.log {
			t.Fatalf("%s: refs %s, log %s", test.name, saved.Refs, saved.Log)
		}
		var kept []int64
		for _, s := range saved.Snapshots {
			kept = append(kept, s.ID)
		}
		if !slices.Equal(kept, test.kept) || string(saved.Snapshots[1].Counter) != "9007199254740993" {
			t.Fatalf("%s: retained snapshots %v", test.name, saved.Snapshots)
		}
		if ids, err := p.candidates(t.Context(), preview, tb.ID); err != nil || len(ids) != 0 {
			t.Fatalf("%s: repeated selection returned %v, %v", test.name, ids, err)
		}
		if next, err := p.child(t.Context(), preview, tb.Immutable()); err != nil || next != nil {
			t.Fatalf("%s: repeated preview returned a child of %d bytes, %v", test.name, len(next), err)
		}
	}
}

// TestExpirationCandidatesSuffix distinguishes repeated visits by timestamp and requires exactly the parent's suffix.
func TestExpirationCandidatesSuffix(t *testing.T) {
	t.Parallel()
	a := table.SnapshotLogEntry{SnapshotID: 2, TimestampMs: 3}
	b := table.SnapshotLogEntry{SnapshotID: 2, TimestampMs: 4}
	parent := []table.SnapshotLogEntry{{SnapshotID: 1, TimestampMs: 1}, a, b}
	tests := []struct {
		name    string
		child   []table.SnapshotLogEntry
		wantErr bool
	}{
		{"Success: both retained visits", []table.SnapshotLogEntry{a, b}, false},
		{"Error: truncated suffix", []table.SnapshotLogEntry{a}, true},
		{"Error: visits to same ID reversed", []table.SnapshotLogEntry{b, a}, true},
		{"Error: repeated trailing visit", []table.SnapshotLogEntry{a, b, b}, true},
	}
	for _, test := range tests {
		err := checkExpirationSuffix(t.Context(), slices.Values(parent), slices.Values(test.child), 1)
		if (err != nil) != test.wantErr {
			t.Errorf("%s: %v", test.name, err)
		}
	}
}

// TestExpirationCandidates checks main lineage even when timestamps reverse, exact age/count boundaries,
// conservative retention of other refs and all-or-nothing refusal on unsupported or ambiguous metadata. Even a
// disconnected, unreferenced pair of upgraded sequence-zero snapshots must have acyclic parent links. Two walks
// may reach the same sequence-zero ancestor without forming a cycle.
func TestExpirationCandidates(t *testing.T) {
	t.Parallel()
	files := map[string][]byte{}
	tb, _ := closureTable(t, files, "retention", model.TableID{1})
	var root map[string]json.RawMessage
	if err := json.Unmarshal(files[tb.Metadata.Location], &root); err != nil {
		t.Fatal(err)
	}
	root["current-snapshot-id"] = json.RawMessage("7")
	root["last-sequence-number"] = json.RawMessage("5")
	root["last-updated-ms"] = json.RawMessage("100")
	root["snapshots"] = json.RawMessage(`[
		{"snapshot-id":3,"sequence-number":2,"timestamp-ms":20,"parent-snapshot-id":9,"manifest-list":"m2"},
		{"snapshot-id":9,"sequence-number":1,"timestamp-ms":10,"manifest-list":"m1"},
		{"snapshot-id":5,"sequence-number":5,"timestamp-ms":40,"parent-snapshot-id":3,"manifest-list":"side"},
		{"snapshot-id":1,"sequence-number":3,"timestamp-ms":30,"parent-snapshot-id":3,"manifest-list":"m3"},
		{"snapshot-id":7,"sequence-number":4,"timestamp-ms":40,"parent-snapshot-id":1,"manifest-list":"m4"}]`)
	const main = `"main":{"snapshot-id":7,"type":"branch"}`
	tests := []struct {
		name, refs, props string
		age               int64
		keep, bound       int
		want              []int64
		wantErr           bool
	}{
		{"Success: only main ancestors newest first", main, "{}", 1, 1, 5, []int64{1, 3, 9}, false},
		{"Success: retain exactly the age boundary", main, "{}", 80, 1, 5, []int64{9}, false},
		{"Success: keep a minimum count even when all are old", main, "{}", 1, 3, 5, []int64{9}, false},
		{"Success: table count covers the full inventory", main, `{"history.expire.min-snapshots-to-keep":"5"}`, 1, 1, 5, nil, false},
		{"Success: age cutoff exactly at the epoch", main, "{}", 100, 1, 5, nil, false},
		{"Error: keep-all cannot hide an absent branch target", main + `,"lost":{"snapshot-id":8,"type":"branch"}`, "{}", 100, 5, 5, nil, true},
		{"Success: keep a tag target even if ref age is exceeded", main + `,"ancient":{"type":"tag","snapshot-id":3,"max-ref-age-ms":1}`, "{}", 1, 1, 5, []int64{1, 9}, false},
		{"Success: branch protects shared ancestry", main + `,"side":{"type":"branch","snapshot-id":5}`, "{}", 1, 1, 5, []int64{1}, false},
		{"Success: branch at age cutoff still protects older ancestors", main + `,"side":{"type":"branch","snapshot-id":5}`, "{}", 60, 1, 5, []int64{1}, false},
		{"Success: tag at age cutoff does not protect older ancestors", main + `,"side":{"type":"tag","snapshot-id":5}`, "{}", 60, 1, 5, []int64{1, 3, 9}, false},
		{"Success: a tag on shared ancestry cannot weaken the branch hold", main + `,"tag":{"type":"tag","snapshot-id":3},"side":{"type":"branch","snapshot-id":5}`, "{}", 1, 1, 5, []int64{1}, false},
		{"Success: a tag above shared ancestry does not end the main walk", main + `,"tag":{"type":"tag","snapshot-id":7},"side":{"type":"branch","snapshot-id":5}`, "{}", 1, 1, 5, []int64{1}, false},
		{"Success: another branch at main protects the entire chain", main + `,"other":{"type":"branch","snapshot-id":7}`, "{}", 1, 1, 5, nil, false},
		{"Success: a tag at main alone does not protect its ancestors", main + `,"other":{"type":"tag","snapshot-id":7}`, "{}", 1, 1, 5, []int64{1, 3, 9}, false},
		{"Error: a second branch at main does not hide an absent tag target", main + `,"other":{"type":"branch","snapshot-id":7},"lost":{"type":"tag","snapshot-id":8}`, "{}", 1, 1, 5, nil, true},
		{"Success: main ref can strengthen both limits", `"main":{"snapshot-id":7,"type":"branch","min-snapshots-to-keep":3,"max-snapshot-age-ms":95}`, "{}", 1, 1, 5, nil, false},
		{"Error: shared history exceeds inventory", main, "{}", 1, 1, 4, nil, true},
		{"Error: refs independently exceed inventory", main + `,"a":{"snapshot-id":3,"type":"tag"},"b":{"snapshot-id":3,"type":"tag"},"c":{"snapshot-id":3,"type":"tag"},"d":{"snapshot-id":3,"type":"tag"},"e":{"snapshot-id":3,"type":"tag"}`, "{}", 1, 1, 5, nil, true},
		{"Success: table count retains three main snapshots", main, `{"history.expire.min-snapshots-to-keep":"3"}`, 1, 1, 5, []int64{9}, false},
		{"Success: table age retains the exact cutoff", main, `{"history.expire.max-snapshot-age-ms":"80"}`, 1, 1, 5, []int64{9}, false},
		{"Success: maximum table age retains all main ancestors", main, `{"history.expire.max-snapshot-age-ms":"9223372036854775807"}`, 1, 1, 5, nil, false},
		{"Error: table age one millisecond beyond signed range", main, `{"history.expire.max-snapshot-age-ms":"9223372036854775808"}`, 1, 1, 5, nil, true},
		{"Success: weaker table settings do not override caller or main", `"main":{"snapshot-id":7,"type":"branch","min-snapshots-to-keep":3}`, `{"history.expire.min-snapshots-to-keep":"1","history.expire.max-snapshot-age-ms":"1"}`, 90, 1, 5, nil, false},
		{"Success: zero table age leaves caller age in force", main, `{"history.expire.max-snapshot-age-ms":"0"}`, 80, 1, 5, []int64{9}, false},
		{"Error: zero table count", main, `{"history.expire.min-snapshots-to-keep":"0"}`, 1, 1, 5, nil, true},
		{"Error: overflowing table count", main, `{"history.expire.min-snapshots-to-keep":"2147483648"}`, 1, 1, 5, nil, true},
		{"Error: table ref expiry is not a snapshot age floor", main, `{"history.expire.max-ref-age-ms":"1"}`, 1, 1, 5, nil, true},
		{"Error: GC explicitly disabled", main, `{"gc.enabled":"false"}`, 1, 1, 5, nil, true},
		{"Success: explicit GC true does not override tag protection", main + `,"hold":{"type":"tag","snapshot-id":3}`, `{"gc.enabled":"true"}`, 1, 1, 5, []int64{1, 9}, false},
		{"Error: ambiguous GC setting cannot enable expiration", main, `{"gc.enabled":"TRUE"}`, 1, 1, 5, nil, true},
		{"Error: missing tag target", main + `,"lost":{"snapshot-id":8,"type":"tag"}`, "{}", 1, 1, 5, nil, true},
		{"Error: unknown ref type cannot be treated as a tag", main + `,"side":{"snapshot-id":5,"type":"other"}`, "{}", 1, 1, 5, nil, true},
		{"Error: tag cannot declare a branch count floor", main + `,"side":{"snapshot-id":5,"type":"tag","min-snapshots-to-keep":3}`, "{}", 1, 1, 5, nil, true},
		{"Error: keep-all cannot hide a tag's branch age floor", main + `,"side":{"snapshot-id":5,"type":"tag","max-snapshot-age-ms":95}`, "{}", 100, 5, 5, nil, true},
		{"Error: negative main retention count", `"main":{"snapshot-id":7,"type":"branch","min-snapshots-to-keep":-1}`, "{}", 1, 1, 5, nil, true},
		{"Success: maximum Iceberg integer count retains the entire main history", `"main":{"snapshot-id":7,"type":"branch","min-snapshots-to-keep":2147483647}`, "{}", 1, 1, 5, nil, false},
		{"Error: branch count exceeds Iceberg integer range", main + `,"side":{"type":"branch","snapshot-id":5,"min-snapshots-to-keep":2147483648}`, "{}", 1, 1, 5, nil, true},
		{"Error: declared null main snapshot age is not an omitted age", `"main":{"snapshot-id":7,"type":"branch","max-snapshot-age-ms":null}`, "{}", 1, 1, 5, nil, true},
		{"Error: declared null tag lifetime is not an omitted lifetime", main + `,"hold":{"type":"tag","snapshot-id":3,"max-ref-age-ms":null}`, "{}", 1, 1, 5, nil, true},
	}
	for _, test := range tests {
		root["refs"] = json.RawMessage("{" + test.refs + "}")
		root["properties"] = json.RawMessage(test.props)
		raw, err := json.Marshal(root)
		if err != nil {
			t.Fatal(err)
		}
		p := ExpirationPolicy{AsOfMS: 100, MaxAgeMS: test.age, KeepLast: test.keep, Inventory: test.bound}
		got, err := p.candidates(t.Context(), raw, tb.ID)
		if (err != nil) != test.wantErr || !slices.Equal(got, test.want) || err != nil && got != nil {
			t.Fatalf("%s: got %v, %v", test.name, got, err)
		}
	}
	root["refs"] = json.RawMessage("{" + main + "}")
	root["properties"] = json.RawMessage("{}")
	raw, err := json.Marshal(root)
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name    string
		retain  []int64
		want    []int64
		wantErr bool
	}{
		{"Success: explicit interior snapshot but not its ancestors", []int64{3}, []int64{1, 9}, false},
		{"Success: current and side IDs never weaken age or count", []int64{5, 7}, []int64{1, 3, 9}, false},
		{"Success: explicit holds cover every snapshot", []int64{7, 9, 1, 3, 5}, nil, false},
		{"Error: full-sized explicit set contains an absent ID", []int64{7, 9, 1, 3, 8}, nil, true},
		{"Error: selected metadata lacks explicitly retained ID", []int64{3, 8}, nil, true},
		{"Error: duplicate retained ID", []int64{3, 3}, nil, true},
		{"Error: explicit set exceeds inventory", []int64{1, 3, 5, 7, 9, 10}, nil, true},
	} {
		p := ExpirationPolicy{AsOfMS: 100, MaxAgeMS: 1, KeepLast: 1, Inventory: 5, Retain: immutable.NewSlice(test.retain)}
		var got []int64
		err := p.validate(t.Context())
		if err == nil {
			got, err = p.candidates(t.Context(), raw, tb.ID)
		}
		if (err != nil) != test.wantErr || !slices.Equal(got, test.want) {
			t.Errorf("%s: got %v, %v", test.name, got, err)
		}
	}
	snapshots := string(root["snapshots"])
	root["refs"] = json.RawMessage("{" + main + `,"side":{"snapshot-id":5,"type":"branch"}}`)
	root["snapshots"] = json.RawMessage(strings.Replace(snapshots, `"parent-snapshot-id":3,"manifest-list":"side"`, `"parent-snapshot-id":null,"manifest-list":"side"`, 1))
	broken, err := json.Marshal(root)
	if err != nil {
		t.Fatal(err)
	}
	p := ExpirationPolicy{AsOfMS: 100, MaxAgeMS: 1, KeepLast: 1, Inventory: 5}
	if got, err := p.candidates(t.Context(), broken, tb.ID); err == nil || got != nil {
		t.Fatalf("null parent on a retained branch returned candidates %v, %v", got, err)
	}
	root["refs"] = json.RawMessage("{" + main + "}")
	root["last-sequence-number"] = json.RawMessage("9223372036854775807")
	const side = `{"snapshot-id":5,"sequence-number":5,"timestamp-ms":40,"parent-snapshot-id":3,"manifest-list":"side"}`
	const oldSide = `{"snapshot-id":5,"sequence-number":0,"timestamp-ms":40,"parent-snapshot-id":8,"manifest-list":"side"},`
	const oldParent = `{"snapshot-id":8,"sequence-number":0,"timestamp-ms":5,"manifest-list":"older"`
	const mainRoot = `{"snapshot-id":9,"sequence-number":1,"timestamp-ms":10,"manifest-list":"m1"}`
	const oldMain = `{"snapshot-id":9,"sequence-number":0,"timestamp-ms":10,"parent-snapshot-id":8,"manifest-list":"m1"}`
	const oldSibling = `{"snapshot-id":5,"sequence-number":0,"timestamp-ms":40,"parent-snapshot-id":8,"manifest-list":"side"}`
	for _, test := range []struct {
		name, from, to string
		want           []int64
		wantErr        bool
	}{
		{"Success: stop at a missing earlier parent", `"parent-snapshot-id":3,"manifest-list":"m3"`, `"parent-snapshot-id":22,"manifest-list":"m3"`, []int64{1}, false},
		{"Success: an interior snapshot at the cutoff does not end the walk", `"timestamp-ms":20`, `"timestamp-ms":99`, []int64{1, 9}, false},
		{"Success: separate historical roots may have sequence zero", `{"snapshot-id":9,"sequence-number":1,`,
			`{"snapshot-id":8,"sequence-number":0,"timestamp-ms":5,"manifest-list":"old"},{"snapshot-id":9,"sequence-number":0,`, []int64{1, 3, 9}, false},
		{"Success: linked historical snapshots may both have explicit sequence zero", `{"snapshot-id":9,"sequence-number":1,`,
			`{"snapshot-id":8,"sequence-number":0,"timestamp-ms":5,"manifest-list":"old"},{"snapshot-id":9,"parent-snapshot-id":8,"sequence-number":0,`, []int64{1, 3, 9, 8}, false},
		{"Success: unreferenced sequence-zero chain is not a candidate", side, oldSide + oldParent + `}`, []int64{1, 3, 9}, false},
		{"Error: unreferenced sequence-zero cycle invalidates the entire inventory", side, oldSide + oldParent + `,"parent-snapshot-id":5}`, nil, true},
		{"Success: main and side share an upgraded parent between them in the inventory", mainRoot + ",\n\t\t" + side,
			oldMain + "," + oldParent + "}," + oldSibling, []int64{1, 3, 9, 8}, false},
		{"Error: shared upgraded parent points back to the side child", mainRoot + ",\n\t\t" + side,
			oldMain + "," + oldParent + `,"parent-snapshot-id":5},` + oldSibling, nil, true},
		{"Error: missing timestamp cannot mean Unix epoch", `"timestamp-ms":20,`, "", nil, true},
		{"Error: null timestamp cannot mean Unix epoch", `"timestamp-ms":20`, `"timestamp-ms":null`, nil, true},
		{"Error: duplicate snapshot identity", `"snapshot-id":5`, `"snapshot-id":9`, nil, true},
		{"Error: side branch reuses main's positive sequence", `"snapshot-id":5,"sequence-number":5`, `"snapshot-id":5,"sequence-number":4`, nil, true},
		{"Success: off-main snapshot has the last representable sequence", `"snapshot-id":5,"sequence-number":5`, `"snapshot-id":5,"sequence-number":9223372036854775807`, []int64{1, 3, 9}, false},
		{"Error: cycle in main history", `"parent-snapshot-id":9`, `"parent-snapshot-id":7`, nil, true},
	} {
		edited := strings.Replace(snapshots, test.from, test.to, 1)
		if edited == snapshots {
			t.Fatal(test.name, "snapshot fixture replacement missed")
		}
		root["snapshots"] = json.RawMessage(edited)
		raw, err := json.Marshal(root)
		if err != nil {
			t.Fatal(err)
		}
		got, err := (ExpirationPolicy{AsOfMS: 100, MaxAgeMS: 1, KeepLast: 1, Inventory: 6}).candidates(t.Context(), raw, tb.ID)
		if (err != nil) != test.wantErr || !slices.Equal(got, test.want) || err != nil && got != nil {
			t.Fatalf("%s: got %v, %v", test.name, got, err)
		}
	}
}
