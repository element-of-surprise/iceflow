package index

import (
	"bytes"
	"encoding/binary"
	"os"
	"strings"
	"testing"

	"github.com/cockroachdb/pebble/bloom"
	"github.com/cockroachdb/pebble/sstable"
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/gostdlib/base/values/sizes"
)

// BenchmarkLocalRunReadback compares verifying an existing count run with writing and verifying the same 64 keys.
func BenchmarkLocalRunReadback(b *testing.B) {
	entries := make([]keyCount, 64)
	prefix := strings.Repeat("x", 4*sizes.KiB)
	for i := range entries {
		entries[i] = keyCount{prefix + string(rune('A'+i)), uint64(i)}
	}
	data := make([]byte, 512*sizes.KiB)
	n, err := writeCountRun(b.Context(), data, entries)
	if err != nil {
		b.Fatal(err)
	}
	b.Run("readback", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if err := checkLocalRun(b.Context(), data[:n], entries, nil); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("write-and-readback", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if got, err := writeCountRun(b.Context(), data, entries); err != nil || got != n {
				b.Fatalf("wrote %d bytes, want %d: %v", got, n, err)
			}
		}
	})
}

// positiveOnlyFilter models a count writer that mistakenly excludes an entire zero-only run from its filter.
// The run still uses the normal Bloom encoding, name, table properties, SET payloads and native checksums.
type positiveOnlyFilter struct{ bloom.FilterPolicy }

// NewWriter omits keys while leaving the underlying writer's encoding of the empty set unchanged.
func (p positiveOnlyFilter) NewWriter(kind sstable.FilterType) sstable.FilterWriter {
	return emptyKeyFilter{p.FilterPolicy.NewWriter(kind)}
}

// emptyKeyFilter delegates finalization to a real filter that never received a key.
type emptyKeyFilter struct{ sstable.FilterWriter }

// AddKey deliberately drops this fixture's only key, which stores an absolute zero.
func (emptyKeyFilter) AddKey([]byte) {}

// TestIndexSSTableReadback requires exact logical entries and a usable whole-key filter. A valid native file
// whose sequential scan contains the expected zero still fails if its real Bloom lookup says the key is absent.
func TestIndexSSTableReadback(t *testing.T) {
	t.Parallel()
	const key = "retired"
	tests := []struct {
		name    string
		policy  sstable.FilterPolicy
		count   uint64
		wantErr bool
	}{
		{"Success: discoverable zero SET", bloom.FilterPolicy(10), 0, false},
		{"Error: wrong absolute count", bloom.FilterPolicy(10), 2, true},
		{"Error: zero SET excluded from Bloom filter", positiveOnlyFilter{10}, 0, true},
	}
	for _, test := range tests {
		file, err := os.CreateTemp(t.TempDir(), "local-*.sst")
		if err != nil {
			t.Fatal(err)
		}
		w := sstable.NewWriter(file, sstable.WriterOptions{FilterPolicy: test.policy, FilterType: sstable.TableFilter})
		if err := errors.Join(w.Set([]byte(key), binary.BigEndian.AppendUint64(nil, test.count)), w.Close()); err != nil {
			t.Fatal(err)
		}
		b, err := os.ReadFile(file.Name())
		if err != nil {
			t.Fatal(err)
		}
		err = checkLocalRun(t.Context(), b, []keyCount{{key, 0}}, nil)
		if (err != nil) != test.wantErr || err != nil && errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INDEX_UNAVAILABLE {
			t.Errorf("%s: readback %v", test.name, err)
		}
	}
}

// TestIndexSSTableRepeatedSpan checks every file even when two share a reconstruction and a third shares its start.
// Agreement between the two full runs does not excuse an interior count that differs from the scan.
func TestIndexSSTableRepeatedSpan(t *testing.T) {
	t.Parallel()
	counts := []keyCount{{"a", 2}, {"b", 1}, {"c", 3}}
	scratch := make([]byte, 8*sizes.KiB)
	build := func(entries []keyCount) []byte {
		n, err := writeCountRun(t.Context(), scratch, entries)
		if err != nil {
			t.Fatal(err)
		}
		return bytes.Clone(scratch[:n])
	}
	full, prefix := build(counts), build(counts[:1])
	stale := build([]keyCount{{"a", 2}, {"b", 0}, {"c", 3}})
	spans := []*storage.IndexRun{
		{MinimumKey: []byte("a"), MaximumKey: []byte("c"), Entries: 3},
		{MinimumKey: []byte("a"), MaximumKey: []byte("a"), Entries: 1},
		{MinimumKey: []byte("a"), MaximumKey: []byte("c"), Entries: 3},
	}
	for _, test := range []struct {
		name    string
		files   [][]byte
		wantErr bool
	}{
		{"Success: identical ranges agree", [][]byte{full, prefix, full}, false},
		{"Error: older copy differs", [][]byte{full, prefix, prefix}, true},
		{"Error: newer copy differs", [][]byte{prefix, prefix, full}, true},
		{"Error: shorter span has the same start but different bytes", [][]byte{full, full, full}, true},
		{"Error: older full run masks a present interior key", [][]byte{stale, prefix, full}, true},
		{"Error: newer full run masks a present interior key", [][]byte{full, prefix, stale}, true},
		{"Error: both full runs agree on the wrong interior count", [][]byte{stale, prefix, stale}, true},
	} {
		err := checkCoveringRuns(t.Context(), spans, test.files, counts, scratch)
		if (err != nil) != test.wantErr || err != nil && errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INDEX_UNAVAILABLE {
			t.Errorf("%s: %v", test.name, err)
		}
	}
}

// TestIndexSSTableWrite checks refusal at a byte below the actual file size and rejects invalid entry sets.
// The valid run has growing and shrinking keys, including a prefix neighbor and an absolute zero.
func TestIndexSSTableWrite(t *testing.T) {
	t.Parallel()
	entries := []keyCount{{"a", 0}, {"a\x00", ^uint64(0)}, {"b", 3}}
	dst := make([]byte, 8*sizes.KiB)
	n, err := writeCountRun(t.Context(), dst, entries)
	if err != nil || n <= 19 {
		t.Fatalf("reference run length %d: %v", n, err)
	}
	tests := []struct {
		name    string
		input   []keyCount
		cap     int
		wantErr pb.ErrorKind
	}{
		{"Success: exact file capacity", entries, n, 0},
		{"Error: encoded file exceeds scratch", entries, n - 1, pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{"Error: payload alone exceeds scratch", entries, 27, pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{"Error: duplicate key", []keyCount{{"k", 2}, {"k", 0}}, n, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{"Error: reversed order", []keyCount{{"z", 1}, {"a", 0}}, n, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{"Error: empty baseline has no run", nil, n, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
	}
	for _, test := range tests {
		space := bytes.Repeat([]byte{0xaa}, test.cap+1)
		got, err := writeCountRun(t.Context(), space[:test.cap], test.input)
		if (err != nil) != (test.wantErr != 0) || err != nil && (errors.Details(err).GetKind() != test.wantErr || got != 0) ||
			err == nil && got != n || space[test.cap] != 0xaa {
			t.Errorf("%s: length %d, err %v, guard %x", test.name, got, err, space[test.cap])
		}
	}
}
