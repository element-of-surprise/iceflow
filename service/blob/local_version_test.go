//go:build iceflow_local_demo

package blob

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"io"
	"math"
	"slices"
	"testing"
	"time"
	"uuid"

	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
)

// TestLocalCanceledLock holds the namespace lock across already-canceled, valid operations. They must return
// without observing the namespace or consuming an acquisition ID; the package timeout bounds a lock regression.
func TestLocalCanceledLock(t *testing.T) {
	t.Parallel()
	ns, err := NewLocal(t.Context(), "warehouse", "local")
	if err != nil {
		t.Fatal(err)
	}
	client := ns.Client()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	args := LeaseArgs{Location: "missing", ID: LeaseID(uuid.New()), Duration: time.Minute}
	ns.state.mu.Lock()
	if o, err := client.Get(ctx, args.Location); err != context.Canceled || o.Body != nil || o.Timing.Dispatched {
		t.Error("canceled GET observed the namespace", err)
	}
	if timing, err := client.AcquireLease(ctx, args); err != context.Canceled || timing.Dispatched {
		t.Error("canceled acquisition observed the namespace", err)
	}
	if timing, err := client.RenewLease(ctx, args.Location, args.ID); err != context.Canceled || timing.Dispatched {
		t.Error("canceled renewal observed the namespace", err)
	}
	if err := client.ReleaseLease(ctx, args.Location, args.ID); err != context.Canceled {
		t.Error("canceled release observed the namespace", err)
	}
	ns.state.mu.Unlock()
	// A fresh acquisition reaches the absent object instead of failing on a consumed ID.
	if timing, err := client.AcquireLease(t.Context(), args); !timing.Dispatched || errors.Type(errors.Details(err).GetKind()) != errors.TypeNotFound {
		t.Error("canceled acquisition consumed the ID", timing, err)
	}
}

// BenchmarkLocalGetLocation opens and closes one empty fixture object by relative name and canonical location.
func BenchmarkLocalGetLocation(b *testing.B) {
	ctx := b.Context()
	ns, err := NewLocal(ctx, "warehouse", "local")
	if err != nil {
		b.Fatal(err)
	}
	const relative = "data/part 1%25.parquet"
	const canonical = "az://warehouse/local/data/part%201%2525.parquet"
	if _, err := ns.Client().Put(ctx, PutArgs{Location: relative, IfNoneMatch: true,
		Body: localVersionBody{bytes.NewReader(nil)}, SHA256: sha256.Sum256(nil)}); err != nil {
		b.Fatal(err)
	}
	reader := ns.Reader()
	for _, test := range []struct{ name, location string }{{"relative", relative}, {"canonical", canonical}} {
		b.Run(test.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				o, err := reader.Get(ctx, test.location)
				if err != nil {
					b.Fatal(err)
				}
				if err := o.Body.Close(); err != nil || o.Ref.Location != canonical {
					b.Fatal("unexpected local object", o.Ref, err)
				}
			}
		})
	}
}

// BenchmarkLocalPrefixList measures repeated sparse and full listings of a populated local namespace, excluding puts.
func BenchmarkLocalPrefixList(b *testing.B) {
	ctx := b.Context()
	ns, err := NewLocal(ctx, "warehouse", "local")
	if err != nil {
		b.Fatal(err)
	}
	write, read := ns.Client(), ns.Reader()
	for i := range 4096 {
		_, err := write.Put(ctx, PutArgs{Location: fmt.Sprintf("object-%04d", i), IfNoneMatch: true,
			Body: localVersionBody{bytes.NewReader(nil)}, SHA256: sha256.Sum256(nil)})
		if err != nil {
			b.Fatal(err)
		}
	}
	for _, test := range []struct {
		prefix string
		count  int
	}{{"object-4095", 1}, {"", 4096}} {
		b.Run(fmt.Sprintf("matches=%d", test.count), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				n := 0
				if err := read.List(ctx, test.prefix, func(ObjectInfo) error { n++; return nil }); err != nil || n != test.count {
					b.Fatalf("visited %d names: %v", n, err)
				}
			}
		})
	}
}

// BenchmarkLocalInsertList interleaves batches of distinct creates and exact-prefix listings in a fresh local namespace.
func BenchmarkLocalInsertList(b *testing.B) {
	ctx := b.Context()
	var names [1024]string
	for i := range names {
		names[i] = fmt.Sprintf("object-%04d", i*509%len(names))
	}
	empty := sha256.Sum256(nil)
	for _, batch := range []int{1, 2, 8, 32} {
		b.Run(fmt.Sprintf("creates=%d", batch), func(b *testing.B) {
			for b.Loop() {
				ns, err := NewLocal(ctx, "warehouse", "local")
				if err != nil {
					b.Fatal(err)
				}
				client := ns.Client()
				for i, name := range names {
					res, err := client.Put(ctx, PutArgs{Location: name, IfNoneMatch: true, Body: localVersionBody{bytes.NewReader(nil)}, SHA256: empty})
					if err != nil {
						b.Fatal(err)
					}
					if (i+1)%batch != 0 {
						continue
					}
					var got []ETag
					if err := client.List(ctx, name, func(info ObjectInfo) error { got = append(got, info.ETag); return nil }); err != nil ||
						len(got) != 1 || got[0] != res.ETag {
						b.Fatalf("listing %q returned %v: %v", name, got, err)
					}
				}
			}
		})
	}
}

// TestLocalPrefixSnapshot checks that a nested list sees the visitor's new objects and replacement without changing
// the outer list's remaining versions. Both listings order raw names and select only the literal percent prefix.
func TestLocalPrefixSnapshot(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	ns, err := NewLocal(ctx, "warehouse", "local")
	if err != nil {
		t.Fatal(err)
	}
	write, read := ns.Client(), ns.Reader()
	put := func(name string, match ETag) ETag {
		result, err := write.Put(ctx, PutArgs{Location: name, IfNoneMatch: match == "", IfMatch: match,
			Body: localVersionBody{bytes.NewReader(nil)}, SHA256: sha256.Sum256(nil)})
		if err != nil {
			t.Fatal(err)
		}
		return result.ETag
	}
	z, a := put("key%-\u00e9", ""), put("key%-a", "")
	put("key%25-other", "")
	var first, nested, want []ETag
	if err := read.List(ctx, "key%-", func(o ObjectInfo) error {
		if len(first) == 0 {
			// Nine descending creates force the nested list to sort the inventory while the outer visit is suspended.
			keys := []string{"0", "1", "2", "3", "4", "5", "6", "m", "x"}
			tags := make([]ETag, len(keys))
			for i := len(keys) - 1; i >= 0; i-- {
				tags[i] = put("key%-"+keys[i], "")
			}
			want = append(want, tags[:7]...)
			want = append(want, a, tags[7], tags[8], put("key%-\u00e9", z))
			if err := read.List(ctx, "az://warehouse/local/key%25-", func(inner ObjectInfo) error {
				nested = append(nested, inner.ETag)
				return nil
			}); err != nil {
				return err
			}
		}
		first = append(first, o.ETag)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(first, []ETag{a, z}) || !slices.Equal(nested, want) {
		t.Fatalf("outer versions %v, want %v; nested versions %v, want %v", first, []ETag{a, z}, nested, want)
	}
}

// BenchmarkLocalCanceledList measures the cost of refusing a canceled full-prefix list at the namespace limit.
func BenchmarkLocalCanceledList(b *testing.B) {
	ns, err := NewLocal(b.Context(), "warehouse", "local")
	if err != nil {
		b.Fatal(err)
	}
	write := ns.Client()
	for i := range 4096 {
		_, err := write.Put(b.Context(), PutArgs{Location: fmt.Sprintf("object-%04d", i), IfNoneMatch: true,
			Body: localVersionBody{bytes.NewReader(nil)}, SHA256: sha256.Sum256(nil)})
		if err != nil {
			b.Fatal(err)
		}
	}
	reader := ns.Reader()
	ctx, cancel := context.WithCancel(b.Context())
	cancel()
	visit := func(ObjectInfo) error { b.Fatal("canceled list delivered an object"); return nil }
	b.ReportAllocs()
	for b.Loop() {
		if err := reader.List(ctx, "", visit); err != context.Canceled {
			b.Fatal(err)
		}
	}
}

// localVersionBody supplies a fresh fixture payload for one conditional write.
type localVersionBody struct{ *bytes.Reader }

// ReadContext returns no bytes after cancellation.
func (b localVersionBody) ReadContext(ctx context.Context, p []byte) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	return b.Read(p)
}

// TestLocalVersionExhaustion spends the last available version and checks that no later create or replacement
// can wrap it. Only the test initializes the counter near exhaustion; the writes use ordinary clients.
func TestLocalVersionExhaustion(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	ns, err := NewLocal(ctx, "warehouse", "local")
	if err != nil {
		t.Fatal(err)
	}
	put := func(name string, match ETag, data string) (WriteResult, error) {
		b := []byte(data)
		return ns.Client().Put(ctx, PutArgs{Location: name, IfNoneMatch: match == "", IfMatch: match,
			Body: localVersionBody{bytes.NewReader(b)}, Size: int64(len(b)), SHA256: sha256.Sum256(b)})
	}
	first, err := put("a", "", "old")
	if err != nil {
		t.Fatal(err)
	}
	leased, err := put("leased", "", "held")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ns.Client().AcquireLease(ctx, LeaseArgs{Location: "leased", ID: LeaseID(uuid.New()), Duration: 60 * time.Second}); err != nil {
		t.Fatal(err)
	}
	ns.state.version = math.MaxUint64 - 1
	final, err := put("a", first.ETag, "final")
	if err != nil || final.ETag != `"ffffffffffffffff"` || !final.ETag.Valid() {
		t.Fatalf("last conditional replacement: %q, %v", final.ETag, err)
	}
	tests := []struct {
		name, target string
		match        ETag
		kind         errors.Type
	}{
		{"Error: stale version still fails its precondition", "a", first.ETag, errors.TypePreconditionFailed},
		{"Error: existing name still refuses create", "a", "", errors.TypePreconditionFailed},
		{"Error: valid version with missing lease still fails its precondition", "leased", leased.ETag, errors.TypePreconditionFailed},
		{"Error: replacement cannot issue a wrapped version", "a", final.ETag, errors.TypeResourceExhausted},
		{"Error: another name cannot issue a wrapped version", "b", "", errors.TypeResourceExhausted},
	}
	for _, test := range tests {
		result, err := put(test.target, test.match, "never installed")
		if err == nil || result.ETag != "" || errors.Type(errors.Details(err).GetKind()) != test.kind ||
			test.kind == errors.TypeResourceExhausted && !errors.Is(err, errors.ErrPermanent) {
			t.Errorf("%s: %q, %v", test.name, result.ETag, err)
		}
	}
	o, err := ns.Reader().Get(ctx, "a")
	if err != nil {
		t.Fatal(err)
	}
	b, readErr := io.ReadAll(o.Body)
	if err := errors.Join(readErr, o.Body.Close()); err != nil || string(b) != "final" || o.ETag != final.ETag ||
		ns.state.bytes != int64(len(b)+len("held")) || ns.state.version != math.MaxUint64 || len(ns.state.objects) != 2 {
		t.Fatalf("refused writes changed final bytes, version, name count or charge: %q, %q, %v", b, o.ETag, err)
	}
}
