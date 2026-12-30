package catalog

import (
	"bytes"
	"crypto/sha256"
	"io"
	"runtime"
	"testing"
	"time"

	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/sizes"
)

// comparisonReader checks scratch identity while returning short reads. Its final read returns end, not bytes.
type comparisonReader struct {
	*bytes.Reader
	first  *byte
	reused bool
	peak   int
	end    error
	ended  bool
	cancel context.CancelFunc
}

// comparisonClose lets a fixture end the caller's context at the readback's last ownership boundary.
type comparisonClose struct {
	*comparisonReader
	close func() error
}

// Close returns the scripted response without reading any further bytes.
func (r comparisonClose) Close() error { return r.close() }

// TestReplaceReadback streams the actual ambiguous-CAS read path. Even a different-sized response must reach
// its end unless canceled, retaining independent I/O and close failures without changing the outcome into a definite rejection.
func TestReplaceReadback(t *testing.T) {
	t.Parallel()
	want := bytes.Repeat([]byte{0x61}, 96*sizes.KiB)
	readFault, closeFault := errors.New("failed end probe"), errors.New("failed close")
	tests := []struct {
		name                            string
		delta                           int
		cancel, midRead, fault, wantErr bool
	}{
		{"Success: matching version contents span three buffers", 0, false, false, false, false},
		{"Error: matching bytes but caller canceled during close", 0, true, false, false, true},
		{"Error: cancellation during the first short read", 0, false, true, false, true},
		{"Error: shorter version still verifies its entire body", -1, false, false, false, true},
		{"Error: longer version retains read and close errors", 1, false, false, true, true},
	}
	for _, test := range tests {
		ctx, cancel := context.WithCancel(t.Context())
		data := bytes.Repeat([]byte{0x61}, len(want)+test.delta)
		r := &comparisonReader{Reader: bytes.NewReader(data), end: io.EOF, reused: true}
		if test.midRead {
			r.cancel = cancel
		}
		if test.fault {
			r.end = readFault
		}
		lostCause := errors.New("no acknowledgement")
		lost := indeterminate(ctx, lostCause)
		c := &bcControl{writes: []error{lost}}
		gets, closes := 0, 0
		get := func(_ context.Context, loc string) (blob.Object, error) {
			gets++
			b := comparisonClose{r, func() error {
				closes++
				if test.cancel {
					cancel()
				}
				if test.fault {
					return closeFault
				}
				return nil
			}}
			return blob.Object{Body: b, Ref: model.ObjectRef{Location: loc, Size: int64(len(data)), Digest: sha256.Sum256(data)}, ETag: `"new"`}, nil
		}
		s := &Store{control: c, chainVerifier: newChainVerifier(MetadataArgs{Scope: Scope{Account: "bcaccount", Container: "bccontainer", Prefix: "bc"}, Get: get})}
		tag, err := s.replace(ctx, lifetimesName, want, `"old"`, blob.LeaseID{1}, standalone)
		cancel()
		if diff := bcCheckErr(err, test.wantErr, errors.TypeIndeterminateCommit, false); diff != "" ||
			test.wantErr && (tag != "" || !errors.Is(err, lostCause)) || !test.wantErr && tag != `"new"` ||
			(test.cancel || test.midRead) && !errors.Is(err, context.Canceled) || test.fault && (!errors.Is(err, readFault) || !errors.Is(err, closeFault)) ||
			c.sent != 1 || gets != 1 || closes != 1 || r.ended == test.midRead || !r.reused || r.peak > 32*sizes.KiB ||
			test.midRead && r.Len() != len(data)-113 {
			t.Errorf("%s: tag %q, err %v, sends/gets/closes %d/%d/%d, peak %d: %s", test.name, tag, err, c.sent, gets, closes, r.peak, diff)
		}
	}
}

// TestCreateReadback checks a large immutable object's readback independently of authorship. An ended read
// cannot confirm existing bytes or authorize another create, even if an uncooperative backend reports absence.
func TestCreateReadback(t *testing.T) {
	t.Parallel()
	want := bytes.Repeat([]byte{0x7b}, 80*sizes.KiB)
	tests := []struct {
		name                string
		lost, absent, ended bool
		wantErr             errors.Type
	}{
		{"Success: existing bytes read in bounded chunks", false, false, false, 0},
		{"Success: matching lost create not attributed to this caller", true, false, false, 0},
		{"Error: definite rejection and canceled close", false, false, true, errors.TypeCanceled},
		{"Error: ambiguous create and canceled close", true, false, true, errors.TypeIndeterminateCommit},
		{"Error: canceled absence after lost create cannot trigger resend", true, true, true, errors.TypeIndeterminateCommit},
	}
	for _, test := range tests {
		ctx, cancel := context.WithCancel(t.Context())
		sendCause := errors.New("create did not return success")
		var send error = errors.E(ctx, errors.CatConflict, errors.TypeAlreadyExists, sendCause)
		if test.lost {
			send = indeterminate(ctx, sendCause)
		}
		closeFault := errors.New("close failed")
		control := &bcControl{writes: []error{send}}
		r := &comparisonReader{Reader: bytes.NewReader(want), end: io.EOF, reused: true}
		gets, closes := 0, 0
		get := func(ctx context.Context, loc string) (blob.Object, error) {
			gets++
			if test.absent {
				cancel()
				return blob.Object{}, errors.E(ctx, errors.CatStorage, errors.TypeNotFound, &blob.ResponseError{StatusCode: 404, Code: "BlobNotFound"})
			}
			return blob.Object{Ref: model.ObjectRef{Location: loc, Size: int64(len(want)), Digest: sha256.Sum256(want)}, Body: comparisonClose{r, func() error {
				closes++
				if test.ended {
					cancel()
					return closeFault
				}
				return nil
			}}}, nil
		}
		s := &Store{control: control, chainVerifier: newChainVerifier(MetadataArgs{Scope: Scope{Account: "bcaccount", Container: "bccontainer", Prefix: "bc"}, Get: get})}
		ref, fresh, err := s.createNew(ctx, "immutable", want, standalone)
		cancel()
		expected := model.ObjectRef{Location: s.layout.location("immutable"), Size: int64(len(want)), Digest: sha256.Sum256(want)}
		if test.wantErr != 0 {
			expected = model.ObjectRef{}
		}
		if diff := bcCheckErr(err, test.wantErr != 0, test.wantErr, false); diff != "" || fresh || ref != expected ||
			test.ended && (!errors.Is(err, context.Canceled) || test.lost && !errors.Is(err, sendCause) || !test.absent && !errors.Is(err, closeFault)) ||
			control.sent != 1 || gets != 1 || test.absent && closes != 0 || !test.absent && (closes != 1 || !r.ended || !r.reused || r.peak > 32*sizes.KiB) {
			t.Errorf("%s: ref %+v, fresh %t, sends/gets/closes %d/%d/%d, peak %d: %s (%v)", test.name, ref, fresh, control.sent, gets, closes, r.peak, diff, err)
		}
	}
}

// TestCreatePendingCancellation keeps the original unacknowledged create unresolved when cancellation
// interrupts readback of its definitely refused resend. Neither absence observation proves the first send failed.
func TestCreatePendingCancellation(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	first, second := errors.New("unacknowledged create"), errors.New("resend refused")
	c := &bcControl{writes: []error{indeterminate(ctx, first), errors.E(ctx, errors.CatConflict, errors.TypePreconditionFailed, second)}}
	gets := 0
	get := func(ctx context.Context, loc string) (blob.Object, error) {
		gets++
		if gets == 2 {
			cancel()
		}
		return blob.Object{}, errors.E(ctx, errors.CatStorage, errors.TypeNotFound, &blob.ResponseError{StatusCode: 404, Code: "BlobNotFound"})
	}
	s := &Store{control: c, chainVerifier: newChainVerifier(MetadataArgs{Scope: Scope{Account: "bcaccount", Container: "bccontainer", Prefix: "bc"}, Get: get})}
	ref, fresh, err := s.createNew(ctx, "immutable", []byte("proposed"), standalone)
	if diff := bcCheckErr(err, true, errors.TypeIndeterminateCommit, false); diff != "" || fresh || ref != (model.ObjectRef{}) ||
		!errors.Is(err, first) || !errors.Is(err, second) || !errors.Is(err, context.Canceled) || c.sent != 2 || gets != 2 {
		t.Errorf("canceled after resend: sends %d, reads %d, fresh %t, ref %+v: %s (%v)", c.sent, gets, fresh, ref, diff, err)
	}
}

// TestCompareBodyOverrun forces a short first read followed by a response longer than the declared content.
// The payload read must stop at the remaining length so the EOF probe, not the comparison slice, sees the extra byte.
func TestCompareBodyOverrun(t *testing.T) {
	t.Parallel()
	want := bytes.Repeat([]byte{0x41}, 3000)
	want = want[:len(want):len(want)]
	raw := io.MultiReader(bytes.NewReader(want[:1]), bytes.NewReader(want))
	ref := model.ObjectRef{Location: bcLocation, Digest: sha256.Sum256(want), Size: int64(len(want))}
	ok, err := compareBody(t.Context(), blob.Object{Body: io.NopCloser(raw), Ref: ref}, bcLocation, ref.Size, want)
	if diff := bcCheckErr(err, true, errors.TypeCorruptMetadata, true); diff != "" || ok {
		t.Errorf("Error: extra byte after short first read: match %t: %s", ok, diff)
	}
}

// TestCanceledBodyAllocation is serial because it samples process-wide allocations. A successful Get may
// arrive after cancellation. A full record read should not then allocate its payload buffer or touch the body,
// but the owner must still close it and preserve an independent close failure.
func TestCanceledBodyAllocation(t *testing.T) {
	data := bytes.Repeat([]byte{'a'}, sizes.MiB)
	sum := sha256.Sum256(data)
	closeErr := errors.New("close failed")
	tests := []struct {
		name      string
		stop      bool
		expired   bool
		wrongName bool
		close     error
		wantErr   errors.Type
	}{
		{name: "Success: live record read"},
		{name: "Error: canceled during Get", stop: true, wantErr: errors.TypeCanceled},
		{name: "Error: canceled during Get and close fails", stop: true, close: closeErr, wantErr: errors.TypeCanceled},
		{name: "Error: response after deadline", expired: true, wantErr: errors.TypeDeadlineExceeded},
		{name: "Error: wrong location even after cancellation", stop: true, wrongName: true, wantErr: errors.TypeCorruptMetadata},
	}
	for _, test := range tests {
		ctx, cancel := context.WithCancel(t.Context())
		if test.expired {
			cancel()
			ctx, cancel = context.WithDeadline(t.Context(), time.Time{})
		}
		r := &comparisonReader{Reader: bytes.NewReader(data), end: io.EOF}
		closes := 0
		get := func(_ context.Context, loc string) (blob.Object, error) {
			if test.stop {
				cancel()
			}
			if test.wrongName {
				loc += ".other"
			}
			return blob.Object{Body: comparisonClose{r, func() error { closes++; return test.close }},
				Ref: model.ObjectRef{Location: loc, Size: int64(len(data)), Digest: sum}, ETag: `"strong"`}, nil
		}
		s := newChainVerifier(MetadataArgs{Scope: Scope{Account: "bcaccount", Container: "bccontainer", Prefix: "bc"}, Get: get})
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		got, err := s.get(ctx, lifetimesName, maxRecordBytes)
		runtime.ReadMemStats(&after)
		ended := ctx.Err()
		cancel()
		if test.wantErr == 0 {
			if err != nil || closes != 1 || got.etag != `"strong"` || !bytes.Equal(got.data, data) {
				t.Errorf("%s: wrong record, tag %q, closes %d: %v", test.name, got.etag, closes, err)
			}
			continue
		}
		// A stopped read is not absence; the section caller also distinguishes its deadline from corruption.
		if n := after.TotalAlloc - before.TotalAlloc; n >= 512*sizes.KiB || r.Len() != len(data) || r.ended || closes != 1 ||
			got.data != nil || got.etag != "" || got.ref != (model.ObjectRef{}) || got.timing != (blob.Time{}) ||
			kindOf(err) != test.wantErr || !test.wrongName && !errors.Is(err, ended) ||
			test.close != nil && !errors.Is(err, test.close) {
			t.Errorf("%s: allocated %d, unread %d, closes %d, tag %q: %v", test.name, n, r.Len(), closes, got.etag, err)
		}
	}
}

// TestCompareBodyAllocation is serial because it samples process-wide allocations. The response and expected
// bytes are allocated before sampling: this bounds the comparison, not protobuf decoding, storage or transport.
func TestCompareBodyAllocation(t *testing.T) {
	const reads = 4
	want := bytes.Repeat([]byte{'a'}, sizes.MiB)
	data := bytes.Clone(want)
	ref := model.ObjectRef{Location: bcLocation, Digest: sha256.Sum256(data), Size: int64(len(data))}
	ctx := t.Context()
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	for range reads {
		obj := blob.Object{Body: io.NopCloser(bytes.NewReader(data)), Ref: ref}
		if ok, err := compareBody(ctx, obj, bcLocation, ref.Size, want); !ok || err != nil {
			t.Fatalf("comparison: %t, %v", ok, err)
		}
	}
	runtime.ReadMemStats(&after)
	if per := (after.TotalAlloc - before.TotalAlloc) / reads; per > 40*sizes.KiB {
		t.Errorf("allocated %d bytes per 1 MiB comparison, want at most 40 KiB", per)
	}
}

// Read measures the payload buffers, excluding the separate EOF probe, and optionally cancels during the read.
func (r *comparisonReader) Read(p []byte) (int, error) {
	if r.cancel != nil {
		r.cancel()
	}
	if r.Len() == 0 {
		r.ended = true
		return 0, r.end
	}
	r.peak = max(r.peak, cap(p))
	if r.first == nil {
		r.first = &p[0]
	}
	r.reused = r.reused && r.first == &p[0]
	return r.Reader.Read(p[:min(len(p), 113)])
}

// TestCompareBody verifies multi-buffer comparisons, including a late failure after different bytes were seen.
// The expected bytes remain caller-owned; the response must still be hashed and reach its exact end.
func TestCompareBody(t *testing.T) {
	t.Parallel()
	want := bytes.Repeat([]byte{0x41, 0x78}, 60*sizes.KiB)
	sum := sha256.Sum256(want)
	tests := []struct {
		name           string
		change         int
		badHash, fault bool
		wantErr        errors.Type
	}{
		{"Success: exact content", -1, false, false, 0},
		{"Success: valid mismatch on the last chunk", len(want) - 1, false, false, 0},
		{"Error: early mismatch followed by a digest failure", 1, true, false, errors.TypeCorruptMetadata},
		{"Error: early mismatch followed by a read failure", 1, false, true, errors.TypeTemporaryUnavailable},
	}
	for _, test := range tests {
		data := bytes.Clone(want)
		if test.change >= 0 {
			data[test.change] ^= 0xff
		}
		raw := &comparisonReader{Reader: bytes.NewReader(data), end: io.EOF, reused: true}
		ref := model.ObjectRef{Location: bcLocation, Digest: sha256.Sum256(data), Size: int64(len(data))}
		if test.badHash {
			ref.Digest = sum
		}
		if test.fault {
			raw.end = errors.New("end unavailable")
		}
		ok, err := compareBody(t.Context(), blob.Object{Body: io.NopCloser(raw), Ref: ref}, bcLocation, ref.Size, want)
		if diff := bcCheckErr(err, test.wantErr != 0, test.wantErr, test.badHash); diff != "" || ok != (test.change < 0) ||
			!raw.ended || !raw.reused || raw.peak > 32*sizes.KiB || sha256.Sum256(want) != sum {
			t.Errorf("%s: match %t, EOF probe %t, reused %t, peak %d: %s", test.name, ok, raw.ended, raw.reused, raw.peak, diff)
		}
	}
}
