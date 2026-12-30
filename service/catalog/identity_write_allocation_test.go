package catalog

import (
	"bytes"
	"crypto/sha256"
	"testing"

	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// chunkedControlBody serves the same payload with a chosen maximum number of bytes per read.
type chunkedControlBody struct {
	bodyReader
	chunk int
}

// ReadContext returns at most one chunk, with EOF on a separate read after the last byte.
func (r *chunkedControlBody) ReadContext(ctx context.Context, p []byte) (int, error) {
	return r.bodyReader.ReadContext(ctx, p[:min(len(p), r.chunk)])
}

// TestBoundedControlBytesAllocations is serial because AllocsPerRun measures process-wide allocations.
// Fragmentation of a valid control body must not make the dispatcher allocate a probe per read.
func TestBoundedControlBytesAllocations(t *testing.T) {
	ctx := t.Context()
	data := bytes.Repeat([]byte("abcd"), 256)
	r := &chunkedControlBody{bodyReader{data: data}, len(data)}
	put := blob.PutArgs{Body: r, Size: int64(len(data)), SHA256: sha256.Sum256(data)}
	allocations := func(chunk int) float64 {
		r.chunk = chunk
		return testing.AllocsPerRun(5, func() {
			r.off = 0
			got, err := boundedControlBytes(ctx, put, put.Size)
			if err != nil || !bytes.Equal(got, data) {
				t.Fatalf("chunk %d: captured %d bytes: %v", chunk, len(got), err)
			}
		})
	}
	whole, fragmented := allocations(len(data)), allocations(1)
	if fragmented > whole+4 {
		t.Errorf("fragmented control body used %.0f allocations; one chunk used %.0f", fragmented, whole)
	}
}

// TestBoundedControlBytesDigest distinguishes a missing Put digest from one that can be rejected only
// after consuming the body. An already canceled call with a present, well-sized body returns cancellation first.
func TestBoundedControlBytesDigest(t *testing.T) {
	t.Parallel()
	body := []byte("bounded request")
	tests := []struct {
		name             string
		digest           model.Digest
		consumed         int
		stopped, wantErr bool
		nilReader        bool
	}{
		{"Success: matching digest", sha256.Sum256(body), len(body), false, false, false},
		{"Error: missing digest before reading", model.Digest{}, 0, false, true, false},
		{"Error: wrong nonzero digest needs the complete body", sha256.Sum256([]byte("other")), len(body), false, true, false},
		{"Error: cancellation precedes missing digest", model.Digest{}, 0, true, true, false},
		{"Error: typed-nil reader with a valid digest", sha256.Sum256(body), 0, false, true, true},
	}
	for _, test := range tests {
		ctx, cancel := context.WithCancel(t.Context())
		if test.stopped {
			cancel()
		}
		r := &bodyReader{data: body}
		put := blob.PutArgs{Body: r, Size: int64(len(body)), SHA256: test.digest}
		if test.nilReader {
			put.Body = (*bodyReader)(nil)
		}
		got, err := boundedControlBytes(ctx, put, slotLimit)
		cancel()
		// The dispatcher must reject an invalid request, not treat it as an ambiguous storage failure.
		if (err != nil) != test.wantErr || r.off != test.consumed || err == nil && !bytes.Equal(got, body) ||
			err != nil && got != nil || test.stopped && err != context.Canceled ||
			test.wantErr && !test.stopped && kindOf(err) != errors.TypeInvalidArgument {
			t.Errorf("%s: returned %d bytes after consuming %d: %v", test.name, len(got), r.off, err)
		}
	}
}
