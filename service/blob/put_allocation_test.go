package blob_test

import (
	"runtime"
	"testing"

	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/gostdlib/base/values/sizes"
)

// TestPutCanceledAllocation is serial because it samples process-wide allocated bytes. An already-canceled
// upload must not allocate its first chunk or the staged upload's block-ID vector before returning.
func TestPutCanceledAllocation(t *testing.T) {
	first := pattern(chunk)
	tests := []struct {
		name string
		size int64
	}{
		{"Error: canceled before single Put Blob", int64(chunk)},
		{"Error: canceled before maximum-size staged upload", int64(chunk) * 50000},
	}

	for _, test := range tests {
		ctx, cancel := context.WithCancel(t.Context())
		s := newService()
		w := newWire(s, nil)
		var before, after runtime.MemStats
		client := newStore(t, w, 1)
		r := newReader(first, nil)
		args := blob.PutArgs{Location: "candidate", Body: r, Size: test.size, SHA256: digest(first), IfNoneMatch: true}
		cancel()
		runtime.ReadMemStats(&before)
		result, err := client.Put(ctx, args)
		runtime.ReadMemStats(&after)
		if after.TotalAlloc-before.TotalAlloc >= 512*sizes.KiB || classOf(err) != canceled || !errors.Is(err, context.Canceled) ||
			result.ETag != "" || result.Timing.Dispatched || len(w.requests()) != 0 || r.data.Len() != len(first) {
			t.Errorf("TestPutCanceledAllocation(%s): allocated %d bytes; %d requests, unread %d, final dispatched %t: %v",
				test.name, after.TotalAlloc-before.TotalAlloc, len(w.requests()), r.data.Len(), result.Timing.Dispatched, err)
		}
	}
}
