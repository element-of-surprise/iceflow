package cache

import (
	"maps"
	"testing"

	"github.com/element-of-surprise/iceflow/service/context"
	"go.opentelemetry.io/otel/attribute"
	sdk "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// metricContext attaches a private provider and returns its reader for synchronous measurements.
func metricContext(t *testing.T) (context.Context, *sdk.ManualReader) {
	t.Helper()
	reader := sdk.NewManualReader()
	provider := sdk.NewMeterProvider(sdk.WithReader(reader))
	ctx := context.SetMeterProvider(t.Context(), provider)
	t.Cleanup(func() {
		if err := provider.Shutdown(context.WithoutCancel(ctx)); err != nil {
			t.Error(err)
		}
	})
	return ctx, reader
}

// TestCacheLookupMetrics distinguishes authorized hits and misses from handle refusals on resident lookup and
// after a cold fill. A denied borrow counts as neither a lookup nor a handle refusal. No object identity is exported.
func TestCacheLookupMetrics(t *testing.T) {
	t.Parallel()
	ctx, reader := metricContext(t)
	obj := rtObjAt("private/key", []byte("cache metrics"))
	cold := rtObjAt("private/cold", []byte("another payload"))
	store := newRtStore(obj, cold)
	args := rtArgs(store, "")
	args.Handles = 1
	c, err := New(ctx, args)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := c.Close(ctx); err != nil {
			t.Error(err)
		}
	}()
	get := func() (Handle, error) {
		return c.serve(ctx, rtKey(obj.ref), rtLent(newRtLease(t, store, obj.ref)))
	}
	h, err := get()
	if err != nil {
		t.Fatal(err)
	}
	if other, err := get(); err == nil || other != nil {
		t.Error("expected full handle budget")
	}
	if other, err := c.serve(ctx, rtKey(cold.ref), rtLent(newRtLease(t, store, cold.ref))); err == nil || other != nil {
		t.Error("expected full handle budget at fill delivery")
	}
	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
	if h, err := c.serve(ctx, rtKey(obj.ref), func(context.Context) (lease, error) { return nil, rtRefused }); err == nil || h != nil {
		t.Fatal("expected refused borrow")
	}
	h, err = get()
	if err != nil {
		t.Fatal(err)
	}
	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
	checkCounts(t, reader, "iceflow.cache.lookups", "result", map[string]int64{"hit": 1, "miss": 2})
	checkCounts(t, reader, "iceflow.cache.handle_refusals", "path", map[string]int64{"resident": 1, "delivery": 1})
	checkCounts(t, reader, "iceflow.cache.installs", "source", map[string]int64{"read": 2})
	checkCounts(t, reader, "iceflow.cache.installed_bytes", "tier", map[string]int64{"memory": obj.ref.Size + cold.ref.Size})
}

// TestCacheEvictionMetrics distinguishes entry and byte pressure from explicit retirement and excludes absent-key
// calls and shutdown. Both capacity paths report the same reason.
func TestCacheEvictionMetrics(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		entries int
		bytes   int64
	}{
		{"Success: entry pressure", 1, 1024},
		{"Success: byte pressure", 4, 200},
	}
	for _, test := range tests {
		args := rtArgs(newRtStore(), "")
		args.Entries, args.MemoryBytes = test.entries, test.bytes
		t.Log(test.name)
		checkEvictionMetrics(t, args)
	}
}

// checkFillMetrics checks that joined callers share one producer duration and one reader-count observation.
// A departed caller need not fail the producer; abandonment in these schedules does.
func checkFillMetrics(t *testing.T, reader *sdk.ManualReader, fills, readers, failures int) {
	t.Helper()
	var data metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &data); err != nil {
		t.Fatal(err)
	}
	var durations, failed uint64
	var foundReaders bool
	for _, scope := range data.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name == "iceflow.cache.fill.duration" {
				h, ok := m.Data.(metricdata.Histogram[float64])
				if !ok || m.Unit != "s" {
					t.Fatal("expected producer duration histogram in seconds")
				}
				for _, p := range h.DataPoints {
					label, _ := p.Attributes.Value("result")
					if p.Attributes.Len() != 1 || p.Sum < 0 || label.AsString() != "success" && label.AsString() != "error" {
						t.Fatalf("unexpected fill duration point: %v", p)
					}
					durations += p.Count
					if label.AsString() == "error" {
						failed += p.Count
					}
				}
			}
			if m.Name != "iceflow.cache.fill.readers" {
				continue
			}
			h, ok := m.Data.(metricdata.Histogram[int64])
			if !ok || len(h.DataPoints) != 1 {
				t.Fatal("expected one fill histogram")
			}
			p := h.DataPoints[0]
			if p.Attributes.Len() != 0 || p.Count != uint64(fills) || p.Sum != int64(readers) {
				t.Errorf("fill histogram: got count %d, sum %d, attributes %v; want %d, %d, none",
					p.Count, p.Sum, p.Attributes, fills, readers)
			}
			foundReaders = true
		}
	}
	if !foundReaders || durations != uint64(fills) || failed != uint64(failures) {
		t.Errorf("found reader histogram %v, duration counts %d (%d failed); want %d (%d failed)", foundReaders, durations, failed, fills, failures)
	}
}

// checkEvictionMetrics collects the counter after one FIFO replacement, one explicit eviction and shutdown.
func checkEvictionMetrics(t *testing.T, args Args) {
	t.Helper()
	ctx, reader := metricContext(t)
	c, err := New(ctx, args)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := c.Close(ctx); err != nil {
			t.Error(err)
		}
	}()
	for i, location := range []string{"private/a", "private/b", "private/c"} {
		obj := rtObjAt(location, data(100, byte(i)))
		if err := c.Publish(ctx, PublishArgs{Object: obj.ref, Source: newRtSource(obj.content)}); err != nil {
			t.Fatal(err)
		}
		if err := c.Publish(ctx, PublishArgs{Object: obj.ref, Source: newRtSource(nil)}); err != nil {
			t.Fatal("duplicate publish", err)
		}
		if i == 1 {
			for range 2 {
				if err := c.Evict(ctx, rtKey(obj.ref)); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	if err := c.Close(ctx); err != nil {
		t.Fatal(err)
	}
	checkCounts(t, reader, "iceflow.cache.evictions", "reason", map[string]int64{"capacity": 1, "explicit": 1})
	checkCounts(t, reader, "iceflow.cache.installs", "source", map[string]int64{"publish": 3})
}

// checkCounts collects a monotonic counter, requiring exactly the expected totals and its single allowed attribute.
func checkCounts(t *testing.T, reader *sdk.ManualReader, name, key string, want map[string]int64) {
	t.Helper()
	var data metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &data); err != nil {
		t.Fatal(err)
	}
	counts := map[string]int64{}
	for _, scope := range data.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name != name {
				continue
			}
			sum, ok := m.Data.(metricdata.Sum[int64])
			if !ok || !sum.IsMonotonic {
				t.Fatal("expected a monotonic counter", name)
			}
			for _, point := range sum.DataPoints {
				label, ok := point.Attributes.Value(attribute.Key(key))
				if !ok || point.Attributes.Len() != 1 {
					t.Fatal(name, "unexpected attributes", point.Attributes)
				}
				counts[label.AsString()] += point.Value
			}
		}
	}
	if !maps.Equal(counts, want) {
		t.Fatalf("%s: got %v, want %v", name, counts, want)
	}
}
