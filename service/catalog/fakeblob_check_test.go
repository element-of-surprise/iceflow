package catalog_test

// Self-checks of the fake Blob Store harness in fakeblob_test.go. They show that the harness behaves as the
// service/blob adapter and Azure do under the scheduled faults; they are not catalog runtime acceptance tests.

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"io"
	"os"
	"os/exec"
	"slices"
	"testing"
	"time"
	"uuid"

	"github.com/gostdlib/base/values/sizes"

	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
)

// fakeReader is a Put body over a byte slice.
type fakeReader struct {
	r *bytes.Reader
}

func (f fakeReader) ReadContext(ctx context.Context, p []byte) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	return f.r.Read(p)
}

func fakePutArgs(location string, data []byte) blob.PutArgs {
	return blob.PutArgs{Location: location, Body: fakeReader{bytes.NewReader(data)}, Size: int64(len(data)), SHA256: sha256.Sum256(data)}
}

func fakeTypeOf(err error) errors.Type {
	e, ok := errors.AsType[errors.Error](err)
	if !ok {
		return errors.TypeUnknown
	}
	typ, _ := e.Type.(errors.Type)
	return typ
}

func fakeCodeOf(err error) string {
	re, ok := errors.AsType[*blob.ResponseError](err)
	if !ok {
		return ""
	}
	return re.Code
}

func fakeNewLease() blob.LeaseID {
	return blob.LeaseID(uuid.New())
}

func TestFakeBlobConditionalWrites(t *testing.T) {
	t.Parallel()

	const rel = "catalog/current.pb"
	stale := blob.ETag(`"0x8DE000000000FFF"`)
	tests := []struct {
		name string
		// seeded stores "base" at rel first; call gets its ETag.
		seeded     bool
		call       func(ctx context.Context, svc *fakeBlob, c *fakeStore, base blob.ETag) error
		wantErr    bool
		wantType   errors.Type
		wantCode   string
		wantSent   int
		wantExists bool
		wantData   string
	}{
		{
			name: "Success: immutable create",
			call: func(ctx context.Context, svc *fakeBlob, c *fakeStore, base blob.ETag) error {
				args := fakePutArgs(rel, []byte("first"))
				args.IfNoneMatch = true
				_, err := c.Put(ctx, args)
				return err
			},
			wantSent: 1, wantExists: true, wantData: "first",
		},
		{
			name:   "Error: immutable create over an existing blob",
			seeded: true,
			call: func(ctx context.Context, svc *fakeBlob, c *fakeStore, base blob.ETag) error {
				args := fakePutArgs(rel, []byte("second"))
				args.IfNoneMatch = true
				_, err := c.Put(ctx, args)
				return err
			},
			wantErr: true, wantType: errors.TypePreconditionFailed, wantCode: "BlobAlreadyExists",
			wantSent: 1, wantExists: true, wantData: "base",
		},
		{
			name:   "Success: replace the observed ETag through a canonical location",
			seeded: true,
			call: func(ctx context.Context, svc *fakeBlob, c *fakeStore, base blob.ETag) error {
				args := fakePutArgs(svc.location(rel), []byte("next"))
				args.IfMatch = base
				_, err := c.Put(ctx, args)
				return err
			},
			wantSent: 1, wantExists: true, wantData: "next",
		},
		{
			name:   "Error: replace a stale ETag",
			seeded: true,
			call: func(ctx context.Context, svc *fakeBlob, c *fakeStore, base blob.ETag) error {
				args := fakePutArgs(rel, []byte("next"))
				args.IfMatch = stale
				_, err := c.Put(ctx, args)
				return err
			},
			wantErr: true, wantType: errors.TypePreconditionFailed, wantCode: "ConditionNotMet",
			wantSent: 1, wantExists: true, wantData: "base",
		},
		{
			name: "Error: replace a missing blob",
			call: func(ctx context.Context, svc *fakeBlob, c *fakeStore, base blob.ETag) error {
				args := fakePutArgs(rel, []byte("next"))
				args.IfMatch = stale
				_, err := c.Put(ctx, args)
				return err
			},
			wantErr: true, wantType: errors.TypePreconditionFailed, wantCode: "ConditionNotMet", wantSent: 1,
		},
		{
			name:   "Error: body does not match its digest is never sent",
			seeded: true,
			call: func(ctx context.Context, svc *fakeBlob, c *fakeStore, base blob.ETag) error {
				args := fakePutArgs(rel, []byte("next"))
				args.SHA256[0] ^= 1
				args.IfMatch = base
				_, err := c.Put(ctx, args)
				return err
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, wantExists: true, wantData: "base",
		},
		{
			name:   "Error: body shorter than Size is never sent",
			seeded: true,
			call: func(ctx context.Context, svc *fakeBlob, c *fakeStore, base blob.ETag) error {
				args := fakePutArgs(rel, []byte("next"))
				args.Size++
				args.IfMatch = base
				_, err := c.Put(ctx, args)
				return err
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, wantExists: true, wantData: "base",
		},
		{
			name:   "Error: both ETag conditions",
			seeded: true,
			call: func(ctx context.Context, svc *fakeBlob, c *fakeStore, base blob.ETag) error {
				args := fakePutArgs(rel, []byte("next"))
				args.IfMatch, args.IfNoneMatch = base, true
				_, err := c.Put(ctx, args)
				return err
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, wantExists: true, wantData: "base",
		},
		{
			name:   "Error: lease this client never acquired",
			seeded: true,
			call: func(ctx context.Context, svc *fakeBlob, c *fakeStore, base blob.ETag) error {
				args := fakePutArgs(rel, []byte("next"))
				args.IfMatch, args.LeaseID = base, fakeNewLease()
				_, err := c.Put(ctx, args)
				return err
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, wantExists: true, wantData: "base",
		},
		{
			name:   "Error: location outside the configured container",
			seeded: true,
			call: func(ctx context.Context, svc *fakeBlob, c *fakeStore, base blob.ETag) error {
				args := fakePutArgs("az://other/iceflow/"+rel, []byte("next"))
				args.IfMatch = base
				_, err := c.Put(ctx, args)
				return err
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, wantExists: true, wantData: "base",
		},
		{
			name:   "Success: conditional delete",
			seeded: true,
			call: func(ctx context.Context, svc *fakeBlob, c *fakeStore, base blob.ETag) error {
				return c.Delete(ctx, rel, base)
			},
			wantSent: 1,
		},
		{
			name:   "Error: delete a stale ETag",
			seeded: true,
			call: func(ctx context.Context, svc *fakeBlob, c *fakeStore, base blob.ETag) error {
				return c.Delete(ctx, rel, stale)
			},
			wantErr: true, wantType: errors.TypePreconditionFailed, wantCode: "ConditionNotMet",
			wantSent: 1, wantExists: true, wantData: "base",
		},
		{
			name: "Error: delete a missing blob",
			call: func(ctx context.Context, svc *fakeBlob, c *fakeStore, base blob.ETag) error {
				return c.Delete(ctx, rel, stale)
			},
			wantErr: true, wantType: errors.TypeNotFound, wantCode: "BlobNotFound", wantSent: 1,
		},
	}

	for _, test := range tests {
		svc := newFakeBlob(t, "warehouse", "iceflow")
		c := svc.client("writer", 4)
		var base blob.ETag
		if test.seeded {
			base = svc.seed(rel, []byte("base"))
		}

		err := test.call(t.Context(), svc, c, base)
		switch {
		case err == nil && test.wantErr:
			t.Errorf("TestFakeBlobConditionalWrites(%s): got err == nil, want err != nil", test.name)
		case err != nil && !test.wantErr:
			t.Errorf("TestFakeBlobConditionalWrites(%s): got err == %s, want err == nil", test.name, err)
		case err != nil:
			if got := fakeTypeOf(err); got != test.wantType {
				t.Errorf("TestFakeBlobConditionalWrites(%s): got error type %v, want %v: %s", test.name, got, test.wantType, err)
			}
			if got := fakeCodeOf(err); got != test.wantCode {
				t.Errorf("TestFakeBlobConditionalWrites(%s): got Azure code %q, want %q", test.name, got, test.wantCode)
			}
		}
		if got := len(svc.journal(fakeSent, nil)); got != test.wantSent {
			t.Errorf("TestFakeBlobConditionalWrites(%s): got %d requests sent, want %d", test.name, got, test.wantSent)
		}
		if got := len(svc.journal(fakeReturned, nil)); got != 1 {
			t.Errorf("TestFakeBlobConditionalWrites(%s): got %d returned calls journaled, want 1", test.name, got)
		}
		o, ok := svc.object(rel)
		switch {
		case ok != test.wantExists:
			t.Errorf("TestFakeBlobConditionalWrites(%s): got blob exists == %t, want %t", test.name, ok, test.wantExists)
		case ok && string(o.Data) != test.wantData:
			t.Errorf("TestFakeBlobConditionalWrites(%s): got data %q, want %q", test.name, o.Data, test.wantData)
		case ok && o.Digest != sha256.Sum256(o.Data):
			t.Errorf("TestFakeBlobConditionalWrites(%s): stored digest does not match stored data", test.name)
		}
	}
}

func TestFakeBlobGetVerifiesAtEOF(t *testing.T) {
	t.Parallel()

	const rel = "history/0000000000000001.pb"
	data := bytes.Repeat([]byte("0123456789"), 300)
	damaged := slices.Clone(data)
	damaged[len(damaged)-1] ^= 1
	tests := []struct {
		name       string
		mutate     func(svc *fakeBlob)
		readAll    bool
		wantGetErr bool
		wantType   errors.Type
		// wantReadErr is the error type of the read that delivers the last byte; that read returns no bytes.
		wantReadErr  errors.Type
		wantRead     int
		wantVerified bool
	}{
		{
			name: "Success: a complete read verifies only at its end", readAll: true,
			wantRead: len(data), wantVerified: true,
		},
		{
			name: "Success: Close without reading verifies nothing",
		},
		{
			name: "Error: corrupt bytes fail on the read of the last byte", readAll: true,
			mutate:      func(svc *fakeBlob) { svc.corrupt(rel, damaged) },
			wantReadErr: errors.TypeObjectUnavailable, wantRead: 2 * fakeReadChunk,
		},
		{
			name:       "Error: missing digest metadata",
			mutate:     func(svc *fakeBlob) { svc.dropDigest(rel) },
			wantGetErr: true, wantType: errors.TypeCorruptMetadata,
		},
		{
			name:       "Error: missing blob",
			mutate:     func(svc *fakeBlob) { svc.remove(rel) },
			wantGetErr: true, wantType: errors.TypeNotFound,
		},
	}

	for _, test := range tests {
		svc := newFakeBlob(t, "warehouse", "iceflow")
		svc.setSkew(1500 * time.Millisecond)
		c := svc.client("reader", 1)
		etag := svc.seed(rel, data)
		if test.mutate != nil {
			test.mutate(svc)
		}

		obj, err := c.Get(t.Context(), rel)
		switch {
		case err == nil && test.wantGetErr:
			t.Errorf("TestFakeBlobGetVerifiesAtEOF(%s): got err == nil, want err != nil", test.name)
			obj.Body.Close()
			continue
		case err != nil && !test.wantGetErr:
			t.Errorf("TestFakeBlobGetVerifiesAtEOF(%s): got err == %s, want err == nil", test.name, err)
			continue
		case err != nil:
			if got := fakeTypeOf(err); got != test.wantType {
				t.Errorf("TestFakeBlobGetVerifiesAtEOF(%s): got error type %v, want %v", test.name, got, test.wantType)
			}
			if test.wantType == errors.TypeCorruptMetadata && !errors.Is(err, errors.ErrPermanent) {
				t.Errorf("TestFakeBlobGetVerifiesAtEOF(%s): got a nonpermanent corruption error", test.name)
			}
			continue
		}
		timing, server := obj.Timing, fakeEpoch.Add(time.Second).Truncate(time.Second)
		if !timing.Sent.Equal(fakeEpoch) || !timing.Received.Equal(fakeEpoch) || !timing.Server.Equal(server) || !timing.Dispatched || obj.ETag != etag || obj.Ref.Location != "az://warehouse/iceflow/"+rel || obj.Ref.Size != int64(len(data)) {
			t.Errorf("TestFakeBlobGetVerifiesAtEOF(%s): got timing %+v, ETag %s, ref %+v", test.name, obj.Timing, obj.ETag, obj.Ref)
		}

		var got []byte
		var readErr error
		if test.readAll {
			buf := make([]byte, 4*sizes.KiB)
			for readErr == nil {
				var n int
				n, readErr = obj.Body.Read(buf)
				if n > fakeReadChunk {
					t.Errorf("TestFakeBlobGetVerifiesAtEOF(%s): one read returned %d bytes", test.name, n)
				}
				got = append(got, buf[:n]...)
				if n > 0 && readErr == nil && len(got) == len(data) && !svc.bodyStates()[0].Verified {
					t.Errorf("TestFakeBlobGetVerifiesAtEOF(%s): the last byte was delivered unverified", test.name)
				}
			}
		}
		if obj.Body.Close() != nil {
			t.Errorf("TestFakeBlobGetVerifiesAtEOF(%s): Close failed", test.name)
		}
		switch {
		case test.wantReadErr == errors.TypeUnknown && test.readAll && readErr != io.EOF:
			t.Errorf("TestFakeBlobGetVerifiesAtEOF(%s): got read error %v, want io.EOF", test.name, readErr)
		case test.wantReadErr != errors.TypeUnknown && (fakeTypeOf(readErr) != test.wantReadErr || !errors.Is(readErr, errors.ErrPermanent)):
			t.Errorf("TestFakeBlobGetVerifiesAtEOF(%s): got read error %v, want permanent %v", test.name, readErr, test.wantReadErr)
		}
		state := svc.bodyStates()[0]
		if len(got) != test.wantRead || state.Read != int64(test.wantRead) || state.Verified != test.wantVerified || !state.Closed {
			t.Errorf("TestFakeBlobGetVerifiesAtEOF(%s): got %d bytes and state %+v, want %d bytes, verified %t, closed",
				test.name, len(got), state, test.wantRead, test.wantVerified)
		}
	}
}

func TestFakeBlobList(t *testing.T) {
	t.Parallel()

	sentinel := errors.New("visitor stopped")
	tests := []struct {
		name      string
		prefix    string
		mutate    func(svc *fakeBlob)
		stopAfter int
		wantErr   bool
		wantType  errors.Type
		wantSame  bool
		wantNames []string
		wantPages int
	}{
		{
			name: "Success: name order across pages", prefix: "t/",
			wantNames: []string{"t/1/a", "t/1/b", "t/1/c", "t/2/a"}, wantPages: 2,
		},
		{
			name: "Success: partial final segment", prefix: "t/1",
			wantNames: []string{"t/1/a", "t/1/b", "t/1/c"}, wantPages: 2,
		},
		{
			name: "Error: visitor error is returned unchanged", prefix: "t/", stopAfter: 3,
			wantErr: true, wantSame: true, wantNames: []string{"t/1/a", "t/1/b", "t/1/c"}, wantPages: 2,
		},
		{
			name: "Error: listed blob without digest metadata", prefix: "t/",
			mutate:  func(svc *fakeBlob) { svc.dropDigest("t/1/c") },
			wantErr: true, wantType: errors.TypeCorruptMetadata, wantNames: []string{"t/1/a", "t/1/b"}, wantPages: 2,
		},
		{
			name: "Error: prefix outside the scope", prefix: "az://other/iceflow/t/",
			wantErr: true, wantType: errors.TypeInvalidArgument,
		},
	}

	for _, test := range tests {
		svc := newFakeBlob(t, "warehouse", "iceflow")
		for _, rel := range []string{"t/2/a", "u/x", "t/1/c", "t/1/a", "t/1/b"} {
			svc.seed(rel, []byte(rel))
		}
		if test.mutate != nil {
			test.mutate(svc)
		}
		c := svc.client("lister", 1)

		var names []string
		err := c.List(t.Context(), test.prefix, func(info blob.ObjectInfo) error {
			names = append(names, info.Ref.Location[len("az://warehouse/iceflow/"):])
			if !info.ModifiedAt.Equal(info.ModifiedAt.Truncate(time.Second)) || info.Ref.Digest != sha256.Sum256([]byte(names[len(names)-1])) {
				t.Errorf("TestFakeBlobList(%s): got listed item %+v", test.name, info)
			}
			if test.stopAfter > 0 && len(names) == test.stopAfter {
				return sentinel
			}
			return nil
		})
		switch {
		case err == nil && test.wantErr:
			t.Errorf("TestFakeBlobList(%s): got err == nil, want err != nil", test.name)
		case err != nil && !test.wantErr:
			t.Errorf("TestFakeBlobList(%s): got err == %s, want err == nil", test.name, err)
		case test.wantSame && err != sentinel:
			t.Errorf("TestFakeBlobList(%s): got err == %v, want the visitor's error unchanged", test.name, err)
		case err != nil && !test.wantSame && fakeTypeOf(err) != test.wantType:
			t.Errorf("TestFakeBlobList(%s): got error type %v, want %v", test.name, fakeTypeOf(err), test.wantType)
		}
		if !slices.Equal(names, test.wantNames) {
			t.Errorf("TestFakeBlobList(%s): visited %q, want %q", test.name, names, test.wantNames)
		}
		if got := len(svc.journal(fakeSent, nil)); got != test.wantPages {
			t.Errorf("TestFakeBlobList(%s): got %d page requests, want %d", test.name, got, test.wantPages)
		}
	}
}

func TestFakeBlobUnconfirmedWrites(t *testing.T) {
	t.Parallel()

	const rel = "catalog/current.pb"
	tests := []struct {
		name           string
		fault          fakeFault
		wantType       errors.Type
		wantPermanent  bool
		wantDispatched bool
		wantApplied    bool
	}{
		{
			name:     "Error: answer lost after the write applied",
			fault:    fakeFault{Reply: fakeLost},
			wantType: errors.TypeIndeterminateCommit, wantDispatched: true, wantApplied: true,
		},
		{
			name:     "Error: rejection delivered after the write applied",
			fault:    fakeFault{Reply: fakeRejected},
			wantType: errors.TypePreconditionFailed, wantDispatched: true, wantApplied: true,
		},
		{
			name:     "Error: answer without a Date after the write applied",
			fault:    fakeFault{Reply: fakeNoDate},
			wantType: errors.TypeIndeterminateCommit, wantDispatched: true, wantApplied: true,
		},
		{
			name:     "Error: request dropped after it was written",
			fault:    fakeFault{Reply: fakeDropped},
			wantType: errors.TypeIndeterminateCommit, wantDispatched: true,
		},
		{
			name:     "Error: no connection before dispatch",
			fault:    fakeFault{Unsent: fakeNoConnection},
			wantType: errors.TypeTemporaryUnavailable,
		},
		{
			name:     "Error: no token before dispatch",
			fault:    fakeFault{Unsent: fakeNoToken},
			wantType: errors.TypeUnauthenticated, wantPermanent: true,
		},
	}

	for _, test := range tests {
		svc := newFakeBlob(t, "warehouse", "iceflow")
		c := svc.client("writer", 1)
		base := svc.seed(rel, []byte("base"))
		test.fault.Match = svc.on(fakePut, rel)
		svc.arm(test.fault)

		args := fakePutArgs(rel, []byte("next"))
		args.IfMatch = base
		res, err := c.Put(t.Context(), args)
		if err == nil {
			t.Errorf("TestFakeBlobUnconfirmedWrites(%s): got err == nil, want err != nil", test.name)
			continue
		}
		if got := fakeTypeOf(err); got != test.wantType || errors.Is(err, errors.ErrPermanent) != test.wantPermanent {
			t.Errorf("TestFakeBlobUnconfirmedWrites(%s): got %v, want type %v, permanent %t", test.name, err, test.wantType, test.wantPermanent)
		}
		if res.ETag != "" || res.Timing.Dispatched != test.wantDispatched {
			t.Errorf("TestFakeBlobUnconfirmedWrites(%s): got result %+v, want no ETag and dispatched %t", test.name, res, test.wantDispatched)
		}
		applied := svc.journal(fakeApplied, nil)
		o, _ := svc.object(rel)
		if (len(applied) == 1) != test.wantApplied || (string(o.Data) == "next") != test.wantApplied {
			t.Errorf("TestFakeBlobUnconfirmedWrites(%s): got %d applications and data %q, want applied %t", test.name, len(applied), o.Data, test.wantApplied)
		}
		if got := len(svc.journal(fakeSent, nil)) == 1; got != test.wantDispatched {
			t.Errorf("TestFakeBlobUnconfirmedWrites(%s): got sent %t, want %t", test.name, got, test.wantDispatched)
		}
	}
}

// TestFakeBlobDelayedLeaseWrite holds a lease-conditioned replacement in flight, abandons it by cancellation, and
// applies it late: the backend judges it by the ETag and lease of its application time.
func TestFakeBlobDelayedLeaseWrite(t *testing.T) {
	t.Parallel()

	const rel = "control/lifetimes.pb"
	tests := []struct {
		name string
		// advance passes before the late application.
		advance time.Duration
		// successor acquires the lease with another client before the late application.
		successor   bool
		wantStatus  int
		wantCode    string
		wantApplied bool
	}{
		{
			name: "Success: applied while the server lease is still live", advance: 14 * time.Second,
			wantStatus: 201, wantApplied: true,
		},
		{
			name: "Error: applied after the server lease expired", advance: 15 * time.Second,
			wantStatus: 412, wantCode: "LeaseNotPresentWithBlobOperation",
		},
		{
			name: "Error: applied after a successor acquired the lease", advance: 15 * time.Second, successor: true,
			wantStatus: 412, wantCode: "LeaseIdMismatchWithBlobOperation",
		},
	}

	for _, test := range tests {
		svc := newFakeBlob(t, "warehouse", "iceflow")
		a, b := svc.client("old", 2), svc.client("successor", 2)
		base := svc.seed(rel, []byte("registry r1"))
		ctx := t.Context()
		idA := fakeNewLease()
		if _, err := a.AcquireLease(ctx, blob.LeaseArgs{Location: rel, ID: idA, Duration: 15 * time.Second}); err != nil {
			t.Fatalf("TestFakeBlobDelayedLeaseWrite(%s): AcquireLease: %v", test.name, err)
		}
		h := svc.arm(fakeFault{Match: svc.on(fakePut, rel), Hold: true})

		callCtx, cancel := context.WithCancel(ctx)
		g := context.Pool(ctx).Group()
		g.Go(ctx, func(context.Context) error {
			args := fakePutArgs(rel, []byte("registry r2 sealed"))
			args.IfMatch, args.LeaseID = base, idA
			a.Put(callCtx, args)
			return nil
		})
		req := h.InFlight()
		cancel()
		err := h.Returned()
		if err := g.Wait(ctx); err != nil {
			t.Fatalf("TestFakeBlobDelayedLeaseWrite(%s): %v", test.name, err)
		}
		if fakeTypeOf(err) != errors.TypeIndeterminateCommit || !errors.Is(err, context.Canceled) || !h.Abandoned() {
			t.Errorf("TestFakeBlobDelayedLeaseWrite(%s): got abandoned call err == %v, want IndeterminateCommit caused by cancellation", test.name, err)
		}
		if req.Lease != idA || req.IfMatch != base {
			t.Errorf("TestFakeBlobDelayedLeaseWrite(%s): got in-flight request %+v", test.name, req)
		}

		svc.clock.Advance(test.advance)
		if test.successor {
			if _, err := b.AcquireLease(ctx, blob.LeaseArgs{Location: rel, ID: fakeNewLease(), Duration: 60 * time.Second}); err != nil {
				t.Fatalf("TestFakeBlobDelayedLeaseWrite(%s): successor AcquireLease: %v", test.name, err)
			}
		}
		applied := h.Apply()
		h.Respond(fakeAnswered)
		if applied.Status != test.wantStatus || applied.Code != test.wantCode {
			t.Errorf("TestFakeBlobDelayedLeaseWrite(%s): late application got %d %s, want %d %s", test.name, applied.Status, applied.Code, test.wantStatus, test.wantCode)
		}
		o, _ := svc.object(rel)
		if applied := o.ETag != base; applied != test.wantApplied {
			t.Errorf("TestFakeBlobDelayedLeaseWrite(%s): got blob replaced == %t, want %t", test.name, applied, test.wantApplied)
		}
		if got := svc.journal(fakeDiscarded, nil); len(got) != 1 || got[0].Status != test.wantStatus {
			t.Errorf("TestFakeBlobDelayedLeaseWrite(%s): got discarded answers %v, want the late answer", test.name, got)
		}
	}
}

// TestFakeBlobAmbiguousAcquisition shows that a granted lease whose answer the client cannot trust blocks other
// clients at the server until it expires or the client releases it, while authorizing nothing locally.
func TestFakeBlobAmbiguousAcquisition(t *testing.T) {
	t.Parallel()

	const rel = "catalog/current.pb"
	tests := []struct {
		name  string
		fault fakeFault
		drive func(svc *fakeBlob, h *fakeArmed, cancel context.CancelFunc)
	}{
		{
			name:  "Error: answer lost after the lease was granted",
			fault: fakeFault{Reply: fakeLost},
		},
		{
			name:  "Error: answer arrives after the conservative expiry",
			fault: fakeFault{Hold: true},
			drive: func(svc *fakeBlob, h *fakeArmed, cancel context.CancelFunc) {
				h.InFlight()
				svc.clock.Advance(15 * time.Second)
				h.Apply()
				h.Respond(fakeAnswered)
			},
		},
		{
			name:  "Error: call canceled, then the lease is granted late",
			fault: fakeFault{Hold: true},
			drive: func(svc *fakeBlob, h *fakeArmed, cancel context.CancelFunc) {
				h.InFlight()
				cancel()
				h.Returned()
				h.Apply()
				h.Respond(fakeAnswered)
			},
		},
	}

	for _, test := range tests {
		svc := newFakeBlob(t, "warehouse", "iceflow")
		a, b := svc.client("ambiguous", 2), svc.client("other", 2)
		base := svc.seed(rel, []byte("snapshot"))
		ctx := t.Context()
		id := fakeNewLease()
		test.fault.Match = svc.on(fakeAcquire, rel)
		h := svc.arm(test.fault)

		callCtx, cancel := context.WithCancel(ctx)
		g := context.Pool(ctx).Group()
		g.Go(ctx, func(context.Context) error {
			a.AcquireLease(callCtx, blob.LeaseArgs{Location: rel, ID: id, Duration: 15 * time.Second})
			return nil
		})
		if test.drive != nil {
			test.drive(svc, h, cancel)
		}
		err := h.Returned()
		if err := g.Wait(ctx); err != nil {
			t.Fatalf("TestFakeBlobAmbiguousAcquisition(%s): %v", test.name, err)
		}
		cancel()

		if fakeTypeOf(err) != errors.TypeAmbiguousAcquisition {
			t.Errorf("TestFakeBlobAmbiguousAcquisition(%s): got err == %v, want AmbiguousAcquisition", test.name, err)
		}
		if state, _, _ := a.leaseState(id); state != fakeLeaseUncertain {
			t.Errorf("TestFakeBlobAmbiguousAcquisition(%s): got local state %d, want uncertain", test.name, state)
		}
		if o, _ := svc.object(rel); !o.Leased || o.Lease != id || o.ETag != base {
			t.Errorf("TestFakeBlobAmbiguousAcquisition(%s): got server blob %+v, want leased to the ambiguous ID", test.name, o)
		}

		args := fakePutArgs(rel, []byte("next"))
		args.IfMatch, args.LeaseID = base, id
		res, err := a.Put(ctx, args)
		if fakeTypeOf(err) != errors.TypePreconditionFailed || res.Timing.Dispatched {
			t.Errorf("TestFakeBlobAmbiguousAcquisition(%s): write under the ambiguous lease got %+v, %v, want refused unsent", test.name, res, err)
		}
		if _, err := b.AcquireLease(ctx, blob.LeaseArgs{Location: rel, ID: fakeNewLease(), Duration: 15 * time.Second}); fakeCodeOf(err) != "LeaseAlreadyPresent" {
			t.Errorf("TestFakeBlobAmbiguousAcquisition(%s): competing acquisition got %v, want LeaseAlreadyPresent", test.name, err)
		}
		if err := a.ReleaseLease(ctx, rel, id); err != nil {
			t.Errorf("TestFakeBlobAmbiguousAcquisition(%s): ReleaseLease: %v", test.name, err)
		}
		if _, err := b.AcquireLease(ctx, blob.LeaseArgs{Location: rel, ID: fakeNewLease(), Duration: 15 * time.Second}); err != nil {
			t.Errorf("TestFakeBlobAmbiguousAcquisition(%s): acquisition after release: %v", test.name, err)
		}
	}
}

// TestFakeBlobStalledSendRechecksLease stalls a lease-conditioned write before its send: the client's gate decides at
// the actual send time.
func TestFakeBlobStalledSendRechecksLease(t *testing.T) {
	t.Parallel()

	const rel = "control/publication"
	tests := []struct {
		name     string
		advance  time.Duration
		wantErr  bool
		wantSent int
	}{
		{name: "Success: sent just before the conservative expiry", advance: 14*time.Second + 999*time.Millisecond, wantSent: 1},
		{name: "Error: sent at the conservative expiry", advance: 15 * time.Second, wantErr: true},
	}

	for _, test := range tests {
		svc := newFakeBlob(t, "warehouse", "iceflow")
		c := svc.client("writer", 1)
		base := svc.seed(rel, []byte("lane"))
		ctx := t.Context()
		id := fakeNewLease()
		if _, err := c.AcquireLease(ctx, blob.LeaseArgs{Location: rel, ID: id, Duration: 15 * time.Second}); err != nil {
			t.Fatalf("TestFakeBlobStalledSendRechecksLease(%s): AcquireLease: %v", test.name, err)
		}
		h := svc.arm(fakeFault{Match: svc.on(fakePut, rel), Stall: true})
		var res blob.WriteResult
		g := context.Pool(ctx).Group()
		g.Go(ctx, func(ctx context.Context) error {
			args := fakePutArgs(rel, []byte("lane next"))
			args.IfMatch, args.LeaseID = base, id
			res, _ = c.Put(ctx, args)
			return nil
		})
		h.Stalled()
		svc.clock.Advance(test.advance)
		h.Send()
		err := h.Returned()
		if err := g.Wait(ctx); err != nil {
			t.Fatalf("TestFakeBlobStalledSendRechecksLease(%s): %v", test.name, err)
		}
		switch {
		case err == nil && test.wantErr:
			t.Errorf("TestFakeBlobStalledSendRechecksLease(%s): got err == nil, want err != nil", test.name)
		case err != nil && !test.wantErr:
			t.Errorf("TestFakeBlobStalledSendRechecksLease(%s): got err == %s, want err == nil", test.name, err)
		case err != nil && (fakeTypeOf(err) != errors.TypePreconditionFailed || res.Timing.Dispatched):
			t.Errorf("TestFakeBlobStalledSendRechecksLease(%s): got %+v, %v, want PreconditionFailed unsent", test.name, res, err)
		case err == nil && !res.Timing.Sent.Equal(fakeEpoch.Add(test.advance)):
			t.Errorf("TestFakeBlobStalledSendRechecksLease(%s): got Sent %v, want the release time", test.name, res.Timing.Sent)
		}
		if got := len(svc.journal(fakeSent, svc.on(fakePut, rel))); got != test.wantSent {
			t.Errorf("TestFakeBlobStalledSendRechecksLease(%s): got %d writes sent, want %d", test.name, got, test.wantSent)
		}
	}
}

// TestFakeBlobLeaseAuthority walks one lease through two client processes: local authority is per client, while the
// backend accepts an expired lease's ID again from any client.
func TestFakeBlobLeaseAuthority(t *testing.T) {
	t.Parallel()

	const rel = "control/publication"
	svc := newFakeBlob(t, "warehouse", "iceflow")
	a, b := svc.client("process-1", 4), svc.client("process-2", 4)
	base := svc.seed(rel, []byte("lane"))
	ctx := t.Context()
	idA, idB := fakeNewLease(), fakeNewLease()
	lease := func(id blob.LeaseID, d time.Duration) blob.LeaseArgs {
		return blob.LeaseArgs{Location: rel, ID: id, Duration: d}
	}
	write := func(c *fakeStore, ifMatch blob.ETag, id blob.LeaseID, data string) (blob.WriteResult, error) {
		args := fakePutArgs(rel, []byte(data))
		args.IfMatch, args.LeaseID = ifMatch, id
		return c.Put(ctx, args)
	}

	timing, err := a.AcquireLease(ctx, lease(idA, 15*time.Second))
	if err != nil {
		t.Fatalf("TestFakeBlobLeaseAuthority: AcquireLease: %v", err)
	}
	if state, deadline, _ := a.leaseState(idA); state != fakeLeaseHeld || !deadline.Equal(timing.Sent.Add(15*time.Second)) {
		t.Errorf("TestFakeBlobLeaseAuthority: got state %d deadline %v, want held until Sent+15s", state, deadline)
	}
	if o, _ := svc.object(rel); o.ETag != base {
		t.Errorf("TestFakeBlobLeaseAuthority: acquisition changed the ETag")
	}
	if _, err := a.AcquireLease(ctx, lease(idA, 15*time.Second)); fakeTypeOf(err) != errors.TypeInvalidArgument {
		t.Errorf("TestFakeBlobLeaseAuthority: second send of one ID by one client got %v, want InvalidArgument", err)
	}
	if _, err := b.AcquireLease(ctx, lease(idB, 60*time.Second)); fakeCodeOf(err) != "LeaseAlreadyPresent" {
		t.Errorf("TestFakeBlobLeaseAuthority: competing acquisition got %v, want LeaseAlreadyPresent", err)
	}
	if _, err := write(b, base, blob.LeaseID(uuid.Nil()), "unleased"); fakeCodeOf(err) != "LeaseIdMissing" {
		t.Errorf("TestFakeBlobLeaseAuthority: unleased write got %v, want LeaseIdMissing", err)
	}
	if err := b.Delete(ctx, rel, base); fakeCodeOf(err) != "LeaseIdMissing" {
		t.Errorf("TestFakeBlobLeaseAuthority: delete of a leased blob got %v, want LeaseIdMissing", err)
	}
	res, err := write(a, base, idA, "leased")
	if err != nil {
		t.Fatalf("TestFakeBlobLeaseAuthority: leased write: %v", err)
	}
	if o, _ := svc.object(rel); !o.Leased || o.Lease != idA || o.ETag != res.ETag {
		t.Errorf("TestFakeBlobLeaseAuthority: write did not keep the active lease: %+v", o)
	}

	svc.clock.Advance(15 * time.Second)
	if res, err := write(a, res.ETag, idA, "late"); fakeTypeOf(err) != errors.TypePreconditionFailed || res.Timing.Dispatched {
		t.Errorf("TestFakeBlobLeaseAuthority: write at local expiry got %+v, %v, want refused unsent", res, err)
	}
	if _, err := a.RenewLease(ctx, rel, idA); fakeTypeOf(err) != errors.TypePreconditionFailed {
		t.Errorf("TestFakeBlobLeaseAuthority: renewal at local expiry got %v, want PreconditionFailed", err)
	}

	// A restarted or different process proposing the expired ID is granted it by the backend; only the journal shows
	// the second physical acquisition of one ID.
	if _, err := b.AcquireLease(ctx, lease(idA, 15*time.Second)); err != nil {
		t.Fatalf("TestFakeBlobLeaseAuthority: reacquiring the expired ID from another process: %v", err)
	}
	same := func(r fakeRequest) bool { return r.Op == fakeAcquire && r.Lease == idA }
	if got := svc.journal(fakeSent, same); len(got) != 2 || got[0].Request.Client == got[1].Request.Client {
		t.Errorf("TestFakeBlobLeaseAuthority: got acquisitions %v, want one from each process", got)
	}

	// The old process may still release its expired ID, which now names the new process's lease.
	if err := a.ReleaseLease(ctx, rel, idA); err != nil {
		t.Errorf("TestFakeBlobLeaseAuthority: release of the expired ID: %v", err)
	}
	if o, _ := svc.object(rel); o.Leased {
		t.Errorf("TestFakeBlobLeaseAuthority: the reused ID's lease survived the old process's release")
	}
	if state, _, _ := b.leaseState(idA); state != fakeLeaseHeld {
		t.Errorf("TestFakeBlobLeaseAuthority: the new process's local state changed to %d", state)
	}
	if _, err := write(b, res.ETag, idA, "unprotected"); fakeCodeOf(err) != "LeaseNotPresentWithBlobOperation" {
		t.Errorf("TestFakeBlobLeaseAuthority: write under the released reused ID got %v, want LeaseNotPresentWithBlobOperation", err)
	}
}

// TestFakeBlobLateRenewal applies a renewal after both expiries: Azure renews the remembered lease, while the client
// keeps it expired for good.
func TestFakeBlobLateRenewal(t *testing.T) {
	t.Parallel()

	const rel = "catalog/current.pb"
	svc := newFakeBlob(t, "warehouse", "iceflow")
	a, b := svc.client("renewer", 1), svc.client("other", 1)
	svc.seed(rel, []byte("snapshot"))
	ctx := t.Context()
	id := fakeNewLease()
	if _, err := a.AcquireLease(ctx, blob.LeaseArgs{Location: rel, ID: id, Duration: 15 * time.Second}); err != nil {
		t.Fatalf("TestFakeBlobLateRenewal: AcquireLease: %v", err)
	}
	svc.clock.Advance(10 * time.Second)
	h := svc.arm(fakeFault{Match: svc.on(fakeRenew, rel), Hold: true})
	g := context.Pool(ctx).Group()
	g.Go(ctx, func(ctx context.Context) error {
		a.RenewLease(ctx, rel, id)
		return nil
	})
	h.InFlight()
	svc.clock.Advance(6 * time.Second)
	if applied := h.Apply(); applied.Status != 200 {
		t.Errorf("TestFakeBlobLateRenewal: late renewal got %d %s, want 200", applied.Status, applied.Code)
	}
	h.Respond(fakeAnswered)
	err := h.Returned()
	if err := g.Wait(ctx); err != nil {
		t.Fatalf("TestFakeBlobLateRenewal: %v", err)
	}
	if fakeTypeOf(err) != errors.TypeDeadlineExceeded {
		t.Errorf("TestFakeBlobLateRenewal: got err == %v, want DeadlineExceeded", err)
	}
	if state, _, _ := a.leaseState(id); state != fakeLeaseExpired {
		t.Errorf("TestFakeBlobLateRenewal: got local state %d, want expired", state)
	}
	if o, _ := svc.object(rel); !o.Leased || !o.LeaseUntil.Equal(fakeEpoch.Add(31*time.Second)) {
		t.Errorf("TestFakeBlobLateRenewal: got server lease %+v, want renewed until epoch+31s", o)
	}
	if _, err := b.AcquireLease(ctx, blob.LeaseArgs{Location: rel, ID: fakeNewLease(), Duration: 15 * time.Second}); fakeCodeOf(err) != "LeaseAlreadyPresent" {
		t.Errorf("TestFakeBlobLateRenewal: competing acquisition got %v, want LeaseAlreadyPresent", err)
	}
	if err := a.ReleaseLease(ctx, rel, id); err != nil {
		t.Errorf("TestFakeBlobLateRenewal: release of the expired lease: %v", err)
	}
}

// fakeShapes reads body to its end with a 4 KiB buffer and returns every read's (n, err) and the bytes read.
func fakeShapes(body io.Reader) ([]string, []byte) {
	var shapes []string
	var got []byte
	buf := make([]byte, 4*sizes.KiB)
	for {
		n, err := body.Read(buf)
		shapes = append(shapes, fmt.Sprintf("(%d,%v)", n, err))
		got = append(got, buf[:n]...)
		if err != nil {
			return shapes, got
		}
	}
}

// fakeDroppingFinal is a plausible reader bug: it stops at io.EOF without keeping the bytes of that read.
func fakeDroppingFinal(r io.Reader) ([]byte, error) {
	var out []byte
	buf := make([]byte, 4*sizes.KiB)
	for {
		n, err := r.Read(buf)
		switch {
		case err == io.EOF:
			return out, nil
		case err != nil:
			return out, err
		}
		out = append(out, buf[:n]...)
	}
}

// TestFakeBlobBodyEOFShape shows that, like the adapter over net/http, the read that delivers a body's last byte also
// returns io.EOF by default, so a reader that drops the bytes of its final read loses data instead of passing. The
// split shape, also legal for an io.Reader, ends with a separate (0, io.EOF).
func TestFakeBlobBodyEOFShape(t *testing.T) {
	t.Parallel()

	const rel = "history/0000000000000001.pb"
	tests := []struct {
		name       string
		size       int
		split      bool
		wantShapes []string
		// wantDropped is how many bytes a reader that drops its final read's bytes loses.
		wantDropped int
	}{
		{name: "Success: empty body ends at once", size: 0, wantShapes: []string{"(0,EOF)"}},
		{name: "Success: one byte arrives with EOF", size: 1, wantShapes: []string{"(1,EOF)"}, wantDropped: 1},
		{name: "Success: one full chunk arrives with EOF", size: fakeReadChunk, wantShapes: []string{"(1021,EOF)"}, wantDropped: fakeReadChunk},
		{
			name: "Success: the last of several chunks arrives with EOF", size: 3000,
			wantShapes: []string{"(1021,<nil>)", "(1021,<nil>)", "(958,EOF)"}, wantDropped: 958,
		},
		{name: "Success: split shape ends an empty body at once", size: 0, split: true, wantShapes: []string{"(0,EOF)"}},
		{name: "Success: split shape ends one byte with a separate EOF", size: 1, split: true, wantShapes: []string{"(1,<nil>)", "(0,EOF)"}},
		{
			name: "Success: split shape ends several chunks with a separate EOF", size: 3000, split: true,
			wantShapes: []string{"(1021,<nil>)", "(1021,<nil>)", "(958,<nil>)", "(0,EOF)"},
		},
	}

	for _, test := range tests {
		svc := newFakeBlob(t, "warehouse", "iceflow")
		if test.split {
			svc.setEOFShape(fakeEOFAfterData)
		}
		c := svc.client("reader", 1)
		data := bytes.Repeat([]byte("x"), test.size)
		svc.seed(rel, data)
		ctx := t.Context()

		obj, err := c.Get(ctx, rel)
		if err != nil {
			t.Fatalf("TestFakeBlobBodyEOFShape(%s): Get: %v", test.name, err)
		}
		shapes, got := fakeShapes(obj.Body)
		obj.Body.Close()
		if !slices.Equal(shapes, test.wantShapes) || !bytes.Equal(got, data) {
			t.Errorf("TestFakeBlobBodyEOFShape(%s): got reads %v with %d bytes, want %v with %d", test.name, shapes, len(got), test.wantShapes, len(data))
		}
		if state := svc.bodyStates()[0]; !state.Verified || !state.EOF || state.Read != int64(test.size) {
			t.Errorf("TestFakeBlobBodyEOFShape(%s): got body state %+v, want verified to EOF", test.name, state)
		}

		obj, err = c.Get(ctx, rel)
		if err != nil {
			t.Fatalf("TestFakeBlobBodyEOFShape(%s): Get: %v", test.name, err)
		}
		dropped, err := fakeDroppingFinal(obj.Body)
		obj.Body.Close()
		if err != nil || len(data)-len(dropped) != test.wantDropped {
			t.Errorf("TestFakeBlobBodyEOFShape(%s): EOF-dropping reader got %d of %d bytes, %v, want %d lost",
				test.name, len(dropped), len(data), err, test.wantDropped)
		}
	}
}

// fakeRepeats is how often a barrier check repeats a schedule without any real-time pause; every run must agree.
const fakeRepeats = 50

func fakeReturnedNow(svc *fakeBlob, match func(fakeRequest) bool) int {
	return len(svc.journal(fakeReturned, match))
}

// TestFakeBlobSendBarrier shows that Send returns only once the released request is in flight under Hold or its call
// returned, so a clock Advance right after Send never races the client.
func TestFakeBlobSendBarrier(t *testing.T) {
	t.Parallel()

	const rel = "control/publication"
	tests := []struct {
		name      string
		hold      bool
		before    time.Duration
		wantType  errors.Type
		wantCode  string
		wantSent  int
		wantAtNow bool
	}{
		{name: "Success: an unheld write is applied and returned when Send returns", wantSent: 1, wantAtNow: true},
		{name: "Error: a write refused by its lease gate has returned when Send returns", before: 15 * time.Second, wantType: errors.TypePreconditionFailed},
		{
			name: "Error: a held write is in flight when Send returns and applied after the lease expired", hold: true, wantSent: 1,
			wantType: errors.TypePreconditionFailed, wantCode: "LeaseNotPresentWithBlobOperation",
		},
	}

	for _, test := range tests {
		var problems []string
		for run := range fakeRepeats {
			svc := newFakeBlob(t, "warehouse", "iceflow")
			c := svc.client("writer", 1)
			base := svc.seed(rel, []byte("lane"))
			ctx := t.Context()
			id := fakeNewLease()
			if _, err := c.AcquireLease(ctx, blob.LeaseArgs{Location: rel, ID: id, Duration: 15 * time.Second}); err != nil {
				t.Fatalf("TestFakeBlobSendBarrier(%s): AcquireLease: %v", test.name, err)
			}
			put := svc.on(fakePut, rel)
			h := svc.arm(fakeFault{Match: put, Stall: true, Hold: test.hold})
			g := context.Pool(ctx).Group()
			g.Go(ctx, func(ctx context.Context) error {
				args := fakePutArgs(rel, []byte("lane next"))
				args.IfMatch, args.LeaseID = base, id
				c.Put(ctx, args)
				return nil
			})
			h.Stalled()
			svc.clock.Advance(test.before)
			h.Send()
			sent, returned := len(svc.journal(fakeSent, put)), fakeReturnedNow(svc, put)
			svc.clock.Advance(20 * time.Second)
			if test.hold {
				h.Apply()
				h.Respond(fakeAnswered)
			}
			err := h.Returned()
			if err := g.Wait(ctx); err != nil {
				t.Fatal(err)
			}
			applied := svc.journal(fakeApplied, put)
			got := fmt.Sprintf("sent=%d returned=%d type=%v code=%q applied=%d", sent, returned, fakeTypeOf(err), fakeCodeOf(err), len(applied))
			want := fmt.Sprintf("sent=%d returned=%d type=%v code=%q applied=%d", test.wantSent, fakeBool(!test.hold), test.wantType, test.wantCode, test.wantSent)
			if got != want || test.wantAtNow && !applied[0].At.Equal(fakeEpoch) {
				problems = append(problems, fmt.Sprintf("run %d: got %s, want %s", run, got, want))
			}
		}
		if len(problems) > 0 {
			t.Errorf("TestFakeBlobSendBarrier(%s): %d of %d runs differ; first: %s", test.name, len(problems), fakeRepeats, problems[0])
		}
	}
}

func fakeBool(b bool) int {
	if b {
		return 1
	}
	return 0
}

// TestFakeBlobCallBarriers shows that Send and Respond return only once the released call returned, was abandoned, or
// parked its next request, so a clock Advance right after them never races the client's acceptance checks.
func TestFakeBlobCallBarriers(t *testing.T) {
	t.Parallel()

	const rel = "control/publication"
	tests := []struct {
		name  string
		drive func(t *testing.T, svc *fakeBlob, c *fakeStore) string
	}{
		{
			name: "Success: an acquisition answered in time is held although the clock then passes its expiry",
			drive: func(t *testing.T, svc *fakeBlob, c *fakeStore) string {
				ctx := t.Context()
				acquire := svc.on(fakeAcquire, rel)
				h := svc.arm(fakeFault{Match: acquire, Hold: true})
				id := fakeNewLease()
				g := context.Pool(ctx).Group()
				g.Go(ctx, func(ctx context.Context) error {
					c.AcquireLease(ctx, blob.LeaseArgs{Location: rel, ID: id, Duration: 15 * time.Second})
					return nil
				})
				h.InFlight()
				h.Apply()
				h.Respond(fakeAnswered)
				returned := fakeReturnedNow(svc, acquire)
				svc.clock.Advance(15 * time.Second)
				err := h.Returned()
				if err := g.Wait(ctx); err != nil {
					t.Fatal(err)
				}
				state, deadline, _ := c.leaseState(id)
				return fmt.Sprintf("returned=%d err=%v state=%d deadline=+%v", returned, err, state, deadline.Sub(fakeEpoch))
			},
		},
		{
			name: "Success: the late answer of an abandoned acquisition is discarded without blocking",
			drive: func(t *testing.T, svc *fakeBlob, c *fakeStore) string {
				ctx := t.Context()
				acquire := svc.on(fakeAcquire, rel)
				h := svc.arm(fakeFault{Match: acquire, Hold: true})
				callCtx, cancel := context.WithCancel(ctx)
				defer cancel()
				g := context.Pool(ctx).Group()
				g.Go(ctx, func(context.Context) error {
					c.AcquireLease(callCtx, blob.LeaseArgs{Location: rel, ID: fakeNewLease(), Duration: 15 * time.Second})
					return nil
				})
				h.InFlight()
				cancel()
				err := h.Returned()
				h.Apply()
				h.Respond(fakeAnswered)
				discarded := len(svc.journal(fakeDiscarded, acquire))
				if err := g.Wait(ctx); err != nil {
					t.Fatal(err)
				}
				return fmt.Sprintf("type=%v abandoned=%t discarded=%d", fakeTypeOf(err), h.Abandoned(), discarded)
			},
		},
		{
			name: "Success: a List page's answer returns once the next page is in flight",
			drive: func(t *testing.T, svc *fakeBlob, c *fakeStore) string {
				ctx := t.Context()
				svc.setPageSize(1)
				svc.seed("control/a", []byte("a"))
				list := func(r fakeRequest) bool { return r.Op == fakeList }
				first := svc.arm(fakeFault{Match: func(r fakeRequest) bool { return list(r) && r.Marker == "" }, Hold: true})
				second := svc.arm(fakeFault{Match: func(r fakeRequest) bool { return list(r) && r.Marker != "" }, Hold: true})
				visited := 0
				g := context.Pool(ctx).Group()
				g.Go(ctx, func(ctx context.Context) error {
					c.List(ctx, "control/", func(blob.ObjectInfo) error { visited++; return nil })
					return nil
				})
				first.InFlight()
				first.Apply()
				first.Respond(fakeAnswered)
				pages := len(svc.journal(fakeSent, list))
				second.InFlight()
				second.Apply()
				second.Respond(fakeAnswered)
				returned := fakeReturnedNow(svc, list)
				err := second.Returned()
				if err := g.Wait(ctx); err != nil {
					t.Fatal(err)
				}
				return fmt.Sprintf("pages=%d returned=%d err=%v visited=%d", pages, returned, err, visited)
			},
		},
		{
			name: "Success: a stalled List page's Send returns once the next page is stalled",
			drive: func(t *testing.T, svc *fakeBlob, c *fakeStore) string {
				ctx := t.Context()
				svc.setPageSize(1)
				svc.seed("control/a", []byte("a"))
				list := func(r fakeRequest) bool { return r.Op == fakeList }
				first := svc.arm(fakeFault{Match: func(r fakeRequest) bool { return list(r) && r.Marker == "" }, Stall: true})
				second := svc.arm(fakeFault{Match: func(r fakeRequest) bool { return list(r) && r.Marker != "" }, Stall: true})
				visited := 0
				g := context.Pool(ctx).Group()
				g.Go(ctx, func(ctx context.Context) error {
					c.List(ctx, "control/", func(blob.ObjectInfo) error { visited++; return nil })
					return nil
				})
				first.Stalled()
				first.Send()
				pages := len(svc.journal(fakeSent, list))
				svc.clock.Advance(time.Second)
				second.Stalled()
				second.Send()
				returned := fakeReturnedNow(svc, list)
				err := second.Returned()
				if err := g.Wait(ctx); err != nil {
					t.Fatal(err)
				}
				var at []string
				for _, e := range svc.journal(fakeSent, list) {
					at = append(at, "+"+e.At.Sub(fakeEpoch).String())
				}
				return fmt.Sprintf("pages=%d returned=%d err=%v visited=%d sent=%v", pages, returned, err, visited, at)
			},
		},
	}
	wants := []string{
		fmt.Sprintf("returned=1 err=<nil> state=%d deadline=+15s", fakeLeaseHeld),
		"type=AmbiguousAcquisition abandoned=true discarded=1",
		"pages=2 returned=1 err=<nil> visited=2",
		"pages=1 returned=1 err=<nil> visited=2 sent=[+0s +1s]",
	}

	for i, test := range tests {
		var problems []string
		for run := range fakeRepeats {
			svc := newFakeBlob(t, "warehouse", "iceflow")
			c := svc.client("caller", 1)
			svc.seed(rel, []byte("lane"))
			if got := test.drive(t, svc, c); got != wants[i] {
				problems = append(problems, fmt.Sprintf("run %d: got %s", run, got))
			}
		}
		if len(problems) > 0 {
			t.Errorf("TestFakeBlobCallBarriers(%s): %d of %d runs differ from %q; first: %s", test.name, len(problems), fakeRepeats, wants[i], problems[0])
		}
	}
}

// TestFakeBlobNoDate pins what each operation does with an answer that lacks a valid Date, as the adapter does: a
// write is indeterminate, an acquisition ambiguous and a read or renewal a protocol failure, while Delete, List and
// Release do not use the Date.
func TestFakeBlobNoDate(t *testing.T) {
	t.Parallel()

	const rel = "control/publication"
	tests := []struct {
		name     string
		op       fakeOp
		call     func(ctx context.Context, c *fakeStore, id blob.LeaseID, etag blob.ETag) error
		wantType errors.Type
		// after reports anything wrong with the state after the call, or "".
		after func(ctx context.Context, svc *fakeBlob, c *fakeStore, id blob.LeaseID) string
	}{
		{
			name: "Error: Put is indeterminate although it was applied", op: fakePut, wantType: errors.TypeIndeterminateCommit,
			call: func(ctx context.Context, c *fakeStore, id blob.LeaseID, etag blob.ETag) error {
				args := fakePutArgs(rel, []byte("next"))
				args.IfMatch, args.LeaseID = etag, id
				_, err := c.Put(ctx, args)
				return err
			},
			after: func(_ context.Context, svc *fakeBlob, _ *fakeStore, _ blob.LeaseID) string {
				if o, _ := svc.object(rel); string(o.Data) != "next" {
					return fmt.Sprintf("stored %q, want the applied write", o.Data)
				}
				return ""
			},
		},
		{
			name: "Error: AcquireLease is ambiguous although the lease was granted", op: fakeAcquire, wantType: errors.TypeAmbiguousAcquisition,
			call: func(ctx context.Context, c *fakeStore, _ blob.LeaseID, _ blob.ETag) error {
				_, err := c.AcquireLease(ctx, blob.LeaseArgs{Location: rel, ID: fakeNewLease(), Duration: 15 * time.Second})
				return err
			},
			after: func(_ context.Context, svc *fakeBlob, _ *fakeStore, id blob.LeaseID) string {
				if o, _ := svc.object(rel); !o.Leased || o.Lease == id {
					return fmt.Sprintf("server lease %+v, want the new ID granted", o)
				}
				return ""
			},
		},
		{
			name: "Error: RenewLease is a protocol failure and leaves the lease idle", op: fakeRenew, wantType: errors.TypeInternal,
			call: func(ctx context.Context, c *fakeStore, id blob.LeaseID, _ blob.ETag) error {
				_, err := c.RenewLease(ctx, rel, id)
				return err
			},
			after: func(ctx context.Context, _ *fakeBlob, c *fakeStore, id blob.LeaseID) string {
				if _, err := c.RenewLease(ctx, rel, id); err != nil {
					return fmt.Sprintf("a second renewal got %v, want the lease idle and renewable", err)
				}
				return ""
			},
		},
		{
			name: "Error: Get is a protocol failure", op: fakeGet, wantType: errors.TypeInternal,
			call: func(ctx context.Context, c *fakeStore, _ blob.LeaseID, _ blob.ETag) error {
				obj, err := c.Get(ctx, rel)
				if err == nil {
					obj.Body.Close()
				}
				return err
			},
		},
		{
			name: "Success: Delete does not use the Date", op: fakeDelete,
			call: func(ctx context.Context, c *fakeStore, id blob.LeaseID, etag blob.ETag) error {
				if err := c.ReleaseLease(ctx, rel, id); err != nil {
					return err
				}
				return c.Delete(ctx, rel, etag)
			},
			after: func(_ context.Context, svc *fakeBlob, _ *fakeStore, _ blob.LeaseID) string {
				if _, ok := svc.object(rel); ok {
					return "blob still exists"
				}
				return ""
			},
		},
		{
			name: "Success: List does not use the Date", op: fakeList,
			call: func(ctx context.Context, c *fakeStore, _ blob.LeaseID, _ blob.ETag) error {
				seen := 0
				err := c.List(ctx, "control/", func(blob.ObjectInfo) error { seen++; return nil })
				if err == nil && seen != 1 {
					err = fmt.Errorf("visited %d blobs, want 1", seen)
				}
				return err
			},
		},
		{
			name: "Success: ReleaseLease does not use the Date", op: fakeRelease,
			call: func(ctx context.Context, c *fakeStore, id blob.LeaseID, _ blob.ETag) error {
				return c.ReleaseLease(ctx, rel, id)
			},
			after: func(_ context.Context, svc *fakeBlob, _ *fakeStore, _ blob.LeaseID) string {
				if o, _ := svc.object(rel); o.Leased {
					return "server lease still active"
				}
				return ""
			},
		},
	}

	for _, test := range tests {
		svc := newFakeBlob(t, "warehouse", "iceflow")
		c := svc.client("caller", 2)
		etag := svc.seed(rel, []byte("lane"))
		ctx := t.Context()
		id := fakeNewLease()
		if test.op != fakeAcquire {
			if _, err := c.AcquireLease(ctx, blob.LeaseArgs{Location: rel, ID: id, Duration: 15 * time.Second}); err != nil {
				t.Fatalf("TestFakeBlobNoDate(%s): AcquireLease: %v", test.name, err)
			}
		}
		svc.arm(fakeFault{Match: svc.on(test.op, map[bool]string{true: "control/", false: rel}[test.op == fakeList]), Reply: fakeNoDate})
		err := test.call(ctx, c, id, etag)
		switch {
		case test.wantType == errors.TypeUnknown && err != nil:
			t.Errorf("TestFakeBlobNoDate(%s): got err == %v, want err == nil", test.name, err)
		case test.wantType != errors.TypeUnknown && fakeTypeOf(err) != test.wantType:
			t.Errorf("TestFakeBlobNoDate(%s): got err == %v, want %v", test.name, err, test.wantType)
		}
		if test.after != nil {
			if problem := test.after(ctx, svc, c, id); problem != "" {
				t.Errorf("TestFakeBlobNoDate(%s): %s", test.name, problem)
			}
		}
	}
}

// TestFakeBlobBodyFaults schedules faults at a byte offset of a Get body, after its headers arrived: a stall that the
// test resumes intact, truncates or resets, or that ends with the read's context or the body's Close, and a body that
// ends early or resets without a stall. A truncated body is retryable ObjectUnavailable and a reset TemporaryUnavailable,
// unlike the permanent failures of a body that does not match its digest or a blob without digest metadata.
func TestFakeBlobBodyFaults(t *testing.T) {
	t.Parallel()

	const rel = "history/0000000000000002.pb"
	data := bytes.Repeat([]byte("0123456789"), 300)
	tests := []struct {
		name string
		body fakeBodyFault
		at   int64
		// park acts while the read is parked at byte at; it is set only for fakeBodyStall.
		park func(svc *fakeBlob, h *fakeArmed, body io.Closer, cancel context.CancelFunc)
		// resumed reports a park that calls Resume, after which the parked read has already returned.
		resumed  bool
		wantRead int64
		// wantType is the reading error's type; TypeUnknown expects the whole verified body.
		wantType errors.Type
	}{
		{
			name: "Success: a stalled body resumes intact after the clock passed every lease's expiry", body: fakeBodyStall, at: 1500,
			park: func(svc *fakeBlob, h *fakeArmed, _ io.Closer, _ context.CancelFunc) {
				svc.clock.Advance(61 * time.Second)
				h.Resume(fakeBodyIntact)
			},
			resumed: true, wantRead: 3000,
		},
		{
			name: "Error: a stalled body is then truncated", body: fakeBodyStall, at: 1500,
			park: func(_ *fakeBlob, h *fakeArmed, _ io.Closer, _ context.CancelFunc) {
				h.Resume(fakeBodyShort)
			},
			resumed: true, wantRead: 1500, wantType: errors.TypeObjectUnavailable,
		},
		{
			name: "Error: a stalled body's connection is then reset", body: fakeBodyStall, at: 1500,
			park: func(_ *fakeBlob, h *fakeArmed, _ io.Closer, _ context.CancelFunc) {
				h.Resume(fakeBodyReset)
			},
			resumed: true, wantRead: 1500, wantType: errors.TypeTemporaryUnavailable,
		},
		{
			name: "Error: a stall before the last byte is then truncated", body: fakeBodyStall, at: 2999,
			park: func(_ *fakeBlob, h *fakeArmed, _ io.Closer, _ context.CancelFunc) {
				h.Resume(fakeBodyShort)
			},
			resumed: true, wantRead: 2999, wantType: errors.TypeObjectUnavailable,
		},
		{
			name: "Error: a stalled read ends with its context", body: fakeBodyStall, at: 1500,
			park: func(_ *fakeBlob, _ *fakeArmed, _ io.Closer, cancel context.CancelFunc) {
				cancel()
			},
			wantRead: 1500, wantType: errors.TypeCanceled,
		},
		{
			name: "Error: closing the body ends a stalled read", body: fakeBodyStall, at: 1500,
			park: func(_ *fakeBlob, _ *fakeArmed, body io.Closer, _ context.CancelFunc) {
				body.Close()
			},
			wantRead: 1500, wantType: errors.TypeTemporaryUnavailable,
		},
		{name: "Error: the body ends right after its headers", body: fakeBodyShort, wantType: errors.TypeObjectUnavailable},
		{name: "Error: the connection resets at a byte offset", body: fakeBodyReset, at: 2042, wantRead: 2042, wantType: errors.TypeTemporaryUnavailable},
	}

	for _, test := range tests {
		svc := newFakeBlob(t, "warehouse", "iceflow")
		c := svc.client("reader", 1)
		svc.seed(rel, data)
		ctx := t.Context()
		h := svc.arm(fakeFault{Match: svc.on(fakeGet, rel), Body: test.body, BodyAt: test.at})

		// Group.Wait cannot be canceled, so the read's own context bounds a stall the fake fails to end.
		getCtx, cancel := context.WithTimeout(ctx, fakeGuard)
		obj, err := c.Get(getCtx, rel)
		if err != nil {
			t.Fatalf("TestFakeBlobBodyFaults(%s): Get: %v", test.name, err)
		}
		var got []byte
		var readErr error
		g := context.Pool(ctx).Group()
		g.Go(ctx, func(context.Context) error {
			got, readErr = io.ReadAll(obj.Body)
			return nil
		})
		if test.park != nil {
			if parked := h.BodyParked(); parked.Read != test.at || parked.Verified || parked.EOF {
				t.Errorf("TestFakeBlobBodyFaults(%s): got parked body %+v, want %d unverified bytes read", test.name, parked, test.at)
			}
			test.park(svc, h, obj.Body, cancel)
			left := svc.bodyStates()[0]
			switch {
			case !test.resumed:
			case test.wantType == errors.TypeUnknown && (left.Read <= test.at || left.Err != nil):
				t.Errorf("TestFakeBlobBodyFaults(%s): when Resume returned got body state %+v, want the parked read returned bytes", test.name, left)
			case test.wantType != errors.TypeUnknown && (left.Read != test.at || fakeTypeOf(left.Err) != test.wantType):
				t.Errorf("TestFakeBlobBodyFaults(%s): when Resume returned got body state %+v, want the parked read failed", test.name, left)
			}
		}
		if err := g.Wait(ctx); err != nil {
			t.Fatalf("TestFakeBlobBodyFaults(%s): %v", test.name, err)
		}
		if errors.Is(getCtx.Err(), context.DeadlineExceeded) {
			t.Fatalf("TestFakeBlobBodyFaults(%s): the read was still parked after %v: got %d bytes, %v", test.name, fakeGuard, len(got), readErr)
		}
		obj.Body.Close()
		cancel()

		switch {
		case test.wantType == errors.TypeUnknown && (readErr != nil || !bytes.Equal(got, data)):
			t.Errorf("TestFakeBlobBodyFaults(%s): got %d bytes, %v, want the whole body", test.name, len(got), readErr)
		case test.wantType != errors.TypeUnknown && (fakeTypeOf(readErr) != test.wantType || errors.Is(readErr, errors.ErrPermanent)):
			t.Errorf("TestFakeBlobBodyFaults(%s): got %v, want retryable %v", test.name, readErr, test.wantType)
		case !bytes.Equal(got, data[:test.wantRead]):
			t.Errorf("TestFakeBlobBodyFaults(%s): got %d bytes, want the first %d", test.name, len(got), test.wantRead)
		}
		state := svc.bodyStates()[0]
		if state.Read != test.wantRead || state.Verified != (test.wantType == errors.TypeUnknown) || !state.Closed {
			t.Errorf("TestFakeBlobBodyFaults(%s): got body state %+v, want %d bytes read and closed", test.name, state, test.wantRead)
		}
		if _, err := obj.Body.Read(make([]byte, 1)); test.wantType != errors.TypeUnknown && fakeTypeOf(err) != test.wantType {
			t.Errorf("TestFakeBlobBodyFaults(%s): a later read got %v, want the first error again", test.name, err)
		}
	}
}

// fakeInvalidBodyEnv names the TestFakeBlobInvalidBodyFault case a child test process runs.
const fakeInvalidBodyEnv = "FAKEBLOB_INVALID_BODY_CASE"

// TestFakeBlobInvalidBodyFault shows that a body fault armed at or past the end of the body it matches fails the test
// that armed it, and is not attached: the body still reads exactly its stored bytes, verified, and is neither padded,
// parked nor failed past its end. The failure it expects would fail this test, so each case runs in a child process,
// which must end as an ordinary test failure: exit status 1 before its guard, not a panic, a kill or a hang.
func TestFakeBlobInvalidBodyFault(t *testing.T) {
	data := bytes.Repeat([]byte("0123456789"), 300)
	tests := []struct {
		name  string
		data  []byte
		shape fakeEOFShape
		body  fakeBodyFault
		at    int64
	}{
		{name: "Error: a fault past the end of the body", data: data, body: fakeBodyReset, at: int64(len(data)) + 100},
		{name: "Error: a fault at the end of a body whose EOF follows its data", data: data, shape: fakeEOFAfterData, body: fakeBodyShort, at: int64(len(data))},
		{name: "Error: a fault at the first byte of an empty body", data: []byte{}, body: fakeBodyShort},
	}

	if name := os.Getenv(fakeInvalidBodyEnv); name != "" {
		for _, test := range tests {
			if test.name != name {
				continue
			}
			svc := newFakeBlob(t, "warehouse", "iceflow")
			svc.setEOFShape(test.shape)
			c := svc.client("reader", 1)
			svc.seed("history/0000000000000003.pb", test.data)
			svc.arm(fakeFault{Match: svc.on(fakeGet, "history/0000000000000003.pb"), Body: test.body, BodyAt: test.at})
			ctx, cancel := context.WithTimeout(t.Context(), fakeGuard)
			defer cancel()
			obj, err := c.Get(ctx, "history/0000000000000003.pb")
			if err != nil {
				t.Fatalf("child Get: %v", err)
			}
			got, err := io.ReadAll(obj.Body)
			obj.Body.Close()
			state := svc.bodyStates()[0]
			t.Logf("child read: whole=%t err=%v verified=%t", bytes.Equal(got, test.data) && len(got) == len(test.data), err, state.Verified)
			return
		}
		t.Fatalf("no case %q", name)
	}
	t.Parallel()

	for _, test := range tests {
		ctx, cancel := context.WithTimeout(t.Context(), 3*fakeGuard)
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestFakeBlobInvalidBodyFault$", "-test.count=1", "-test.v")
		cmd.Env = append(os.Environ(), fakeInvalidBodyEnv+"="+test.name)
		out, err := cmd.CombinedOutput()
		timedOut := ctx.Err()
		cancel()
		exit, failed := errors.AsType[*exec.ExitError](err)
		wantBlame := fmt.Sprintf("a body fault at byte %d is not before the end", test.at)
		switch {
		case timedOut != nil:
			t.Errorf("TestFakeBlobInvalidBodyFault(%s): the child did not finish within %v: %v\n%s", test.name, 3*fakeGuard, err, out)
		case !failed || exit.ExitCode() != 1:
			t.Errorf("TestFakeBlobInvalidBodyFault(%s): got child %v, want a test failure (exit status 1)\n%s", test.name, err, out)
		case !bytes.Contains(out, []byte(wantBlame)):
			t.Errorf("TestFakeBlobInvalidBodyFault(%s): child output lacks %q\n%s", test.name, wantBlame, out)
		case !bytes.Contains(out, []byte("child read: whole=true err=<nil> verified=true")):
			t.Errorf("TestFakeBlobInvalidBodyFault(%s): child did not read exactly the stored body\n%s", test.name, out)
		}
	}
}

// TestFakeBlobMissingIfMatch shows both answers Azure may give a replacement conditioned on the ETag of a blob that no
// longer exists: 412 ConditionNotMet by default, or 404 BlobNotFound when the test asks for it. Neither creates the blob.
func TestFakeBlobMissingIfMatch(t *testing.T) {
	t.Parallel()

	const rel = "control/registry/lane.pb"
	tests := []struct {
		name string
		// status is setMissingIfMatch's argument; zero keeps the default.
		status   int
		exists   bool
		wantType errors.Type
		wantCode string
	}{
		{name: "Error: by default the missing blob fails the precondition", wantType: errors.TypePreconditionFailed, wantCode: "ConditionNotMet"},
		{name: "Error: the 412 variant set explicitly", status: 412, wantType: errors.TypePreconditionFailed, wantCode: "ConditionNotMet"},
		{name: "Error: the 404 variant answers that the blob is missing", status: 404, wantType: errors.TypeNotFound, wantCode: "BlobNotFound"},
		{
			name: "Error: the 404 variant still fails a stale ETag of an existing blob with its precondition", status: 404, exists: true,
			wantType: errors.TypePreconditionFailed, wantCode: "ConditionNotMet",
		},
	}

	for _, test := range tests {
		svc := newFakeBlob(t, "warehouse", "iceflow")
		if test.status != 0 {
			svc.setMissingIfMatch(test.status)
		}
		c := svc.client("writer", 1)
		ctx := t.Context()
		stale := svc.seed(rel, []byte("v1"))
		if test.exists {
			svc.seed(rel, []byte("v2"))
		} else {
			svc.remove(rel)
		}

		args := fakePutArgs(rel, []byte("v3"))
		args.IfMatch = stale
		res, err := c.Put(ctx, args)
		if fakeTypeOf(err) != test.wantType || fakeCodeOf(err) != test.wantCode || !res.Timing.Dispatched {
			t.Errorf("TestFakeBlobMissingIfMatch(%s): got %+v, %v, want sent and %v %s", test.name, res, err, test.wantType, test.wantCode)
		}
		o, ok := svc.object(rel)
		if ok != test.exists || ok && string(o.Data) != "v2" {
			t.Errorf("TestFakeBlobMissingIfMatch(%s): got stored %q (exists %t), want the write refused", test.name, o.Data, ok)
		}
	}
}
