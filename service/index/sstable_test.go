package index

import (
	"io"
	"os"
	"testing"

	"github.com/cockroachdb/pebble/bloom"
	"github.com/cockroachdb/pebble/sstable"
	"github.com/cockroachdb/pebble/vfs"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/gostdlib/base/values/sizes"
)

// probeFilter counts actual reader consultations without changing the pinned Bloom filter's answer.
type probeFilter struct {
	bloom.FilterPolicy
	calls int
}

// faultBlockFile fails reads at one offset when armed, leaving the footer, properties and index readable.
type faultBlockFile struct {
	vfs.File
	offset int64
	failed bool
}

// ReadAt reports the scheduled data-block fault without altering any stored bytes.
func (f *faultBlockFile) ReadAt(buf []byte, off int64) (int, error) {
	if off == f.offset {
		f.failed = true
		return 0, io.ErrUnexpectedEOF
	}
	return f.File.ReadAt(buf, off)
}

// TestIndexSSTableReadFault requires an unreadable newer count to fail instead of returning absence or an older count.
func TestIndexSSTableReadFault(t *testing.T) {
	t.Parallel()
	const key = "retired"
	oldFilter, newFilter := &probeFilter{FilterPolicy: 10}, &probeFilter{FilterPolicy: 10}
	old := probeRun(t, oldFilter, probeCount{key, 2})
	buf := make([]byte, 8*sizes.KiB)
	n, err := writeCountRun(t.Context(), buf, []keyCount{{key, 0}})
	if err != nil {
		t.Fatal(err)
	}
	file := &faultBlockFile{File: vfs.NewMemFile(buf[:n:n]), offset: -1}
	newer := probeOpen(t, file, newFilter)
	layout, err := newer.Layout()
	if err != nil || len(layout.Data) != 1 {
		t.Fatal("expected one data block", err)
	}
	file.offset = int64(layout.Data[0].Offset)
	count, found, err := probeLookup(t.Context(), []*sstable.Reader{old, newer}, key)
	if !file.failed || !errors.Is(err, io.ErrUnexpectedEOF) || count != 0 || found || oldFilter.calls != 0 {
		t.Fatalf("unreadable newer SET: count %d found %t older lookups %d err %v", count, found, oldFilter.calls, err)
	}
}

// MayContain records the consultation and delegates to the same policy the writer used.
func (p *probeFilter) MayContain(kind sstable.FilterType, filter, key []byte) bool {
	p.calls++
	return p.FilterPolicy.MayContain(kind, filter, key)
}

// probeCount names one absolute count in already-sorted bytewise order. Zero is an ordinary SET payload.
type probeCount = keyCount

// probeRun opens the private writer's completed bytes with an independent native reader and observed Bloom policy.
func probeRun(t *testing.T, filter *probeFilter, entries ...probeCount) *sstable.Reader {
	t.Helper()
	dst := make([]byte, 8*sizes.KiB)
	n, err := writeCountRun(t.Context(), dst, entries)
	if err != nil {
		t.Fatal(err)
	}
	return probeOpen(t, vfs.NewMemFile(dst[:n:n]), filter)
}

// probeWrite constructs a local SSTable, including deliberately malformed count records for negative controls.
func probeWrite(t *testing.T, filter *probeFilter, write func(*sstable.Writer) error) *sstable.Reader {
	t.Helper()
	f, err := os.CreateTemp(t.TempDir(), "counts-*.sst")
	if err != nil {
		t.Fatal(err)
	}
	w := sstable.NewWriter(f, sstable.WriterOptions{FilterPolicy: filter, FilterType: sstable.TableFilter})
	if err := errors.Join(write(w), w.Close()); err != nil {
		t.Fatal(err)
	}
	file, err := os.Open(f.Name())
	if err != nil {
		t.Fatal(err)
	}
	return probeOpen(t, file, filter)
}

// probeOpen transfers the opened file to Pebble and closes the reader at test cleanup.
func probeOpen(t *testing.T, file vfs.File, filter *probeFilter) *sstable.Reader {
	t.Helper()
	r, err := sstable.NewReader(file, sstable.ReaderOptions{Filters: map[string]sstable.FilterPolicy{filter.Name(): filter}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := r.Close(); err != nil {
			t.Error(err)
		}
	})
	return r
}

// probeLookup reads newest first, accepting only an exact key. It reports separately whether an entry was
// found, so a stored zero cannot accidentally fall through to an older positive count. A read, malformed match
// or close failure invalidates the probe instead of consulting an older count.
func probeLookup(ctx context.Context, runs []*sstable.Reader, key string) (uint64, bool, error) {
	for i := len(runs) - 1; i >= 0; i-- {
		iter, err := runs[i].NewIter(nil, nil)
		if err != nil {
			return 0, false, err
		}
		count, found, err := seekCount(ctx, iter, []byte(key))
		if err := errors.Join(err, iter.Close()); err != nil {
			return 0, false, err
		}
		if found {
			return count, true, nil
		}
	}
	return 0, false, nil
}

// TestIndexSSTableCounts compares filtered reads of real Pebble tables with scans of three fixed relations
// and a separate compacted baseline. Keys here are already encoded; no production codec or manifest is involved.
func TestIndexSSTableCounts(t *testing.T) {
	t.Parallel()
	const a, b, c = "k", "k\x00", "k\x00\xff"
	filter := &probeFilter{FilterPolicy: bloom.FilterPolicy(10)}
	first := probeRun(t, filter, probeCount{a, 2}, probeCount{b, 1})
	second := probeRun(t, filter, probeCount{a, 0}, probeCount{c, 1})
	last := probeRun(t, filter, probeCount{b, 2})
	compacted := probeRun(t, filter, probeCount{b, 2}, probeCount{c, 1})
	tests := []struct {
		name string
		runs []*sstable.Reader
		rows []string
		zero bool
	}{
		{"Success: original complete baseline", []*sstable.Reader{first}, []string{a, b, a}, false},
		{"Success: newest tombstone masks old duplicates", []*sstable.Reader{first, second}, []string{b, c}, true},
		{"Success: later run omits earlier tombstone", []*sstable.Reader{first, second, last}, []string{c, b, b}, true},
		{"Success: complete compacted baseline omits the zero", []*sstable.Reader{compacted}, []string{b, c, b}, false},
	}
	for _, test := range tests {
		for _, key := range []string{a, b, c, "k\x00\x01", "z"} {
			var want uint64
			for _, row := range test.rows {
				if key == row {
					want++
				}
			}
			before := filter.calls
			got, found, err := probeLookup(t.Context(), test.runs, key)
			if err != nil {
				t.Fatalf("%s: key %q: %v", test.name, key, err)
			}
			if got != want || found != (want != 0 || test.zero && key == a) || filter.calls == before {
				t.Errorf("%s: key %q got %d (found %t, %d filter calls), scan %d", test.name, key, got, found, filter.calls-before, want)
			}
		}
	}
}

// TestIndexSSTableInvalidCount distinguishes an absolute zero SET from a native delete or a malformed count.
// No invalid newest match may fall through to the older positive count or supply a successful negative answer.
func TestIndexSSTableInvalidCount(t *testing.T) {
	t.Parallel()
	key := []byte("duplicate")
	filter := &probeFilter{FilterPolicy: bloom.FilterPolicy(10)}
	first := probeRun(t, filter, probeCount{string(key), 2})
	tests := []struct {
		name    string
		write   func(*sstable.Writer) error
		wantErr bool
	}{
		{"Success: explicit zero replaces two", func(w *sstable.Writer) error { return w.Set(key, make([]byte, 8)) }, false},
		{"Error: truncated count", func(w *sstable.Writer) error { return w.Set(key, make([]byte, 7)) }, true},
		{"Error: extra count byte", func(w *sstable.Writer) error { return w.Set(key, make([]byte, 9)) }, true},
		{"Error: native delete is not an absolute count", func(w *sstable.Writer) error { return w.Delete(key) }, true},
		{"Error: versioned SET cannot substitute for an absolute count", func(w *sstable.Writer) error {
			return w.Add(sstable.InternalKey{UserKey: key, Trailer: 1<<8 | uint64(sstable.InternalKeyKindSet)}, make([]byte, 8))
		}, true},
	}
	for _, test := range tests {
		newest := probeWrite(t, filter, test.write)
		before := filter.calls
		count, found, err := probeLookup(t.Context(), []*sstable.Reader{first, newest}, string(key))
		if (err != nil) != test.wantErr || found == test.wantErr || count != 0 || filter.calls-before != 1 {
			t.Errorf("%s: got %d (found %t, %d filter calls), err %v", test.name, count, found, filter.calls-before, err)
		}
	}
}
