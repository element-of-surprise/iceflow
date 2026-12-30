package staging

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"io"
	"os"
	"slices"
	"testing"
	"time"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/disk"
	"github.com/gostdlib/base/values/chans"
	"github.com/gostdlib/base/values/sizes"
)

// contentOf returns the Content that a Seal of a file holding exactly b reports.
func contentOf(b []byte) Content {
	return Content{Size: int64(len(b)), SHA256: sha256.Sum256(b)}
}

// BenchmarkSmallSeal measures repeat seals of a 600-byte file, including the separate read that checks its end.
func BenchmarkSmallSeal(b *testing.B) {
	f, err := os.CreateTemp(b.TempDir(), "seal")
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() {
		if err := f.Close(); err != nil {
			b.Error(err)
		}
	})
	data := make([]byte, 600)
	if _, err := f.Write(data); err != nil {
		b.Fatal(err)
	}
	want := contentOf(data)
	file := File{s: &state{file: f, written: int64(len(data))}}
	b.ReportAllocs()
	for b.Loop() {
		if got, err := file.Seal(b.Context()); err != nil || got != want {
			b.Fatal(got, err)
		}
	}
}

// TestSeal checks that Seal reports the exact size and SHA-256 digest of a file's appended bytes, from reads in order
// of at most sealChunk bytes and then a one-byte read that must report no byte and exactly io.EOF, which a whole final
// read may also report. The zero File, a closed File and a context done before Seal are refused without a read or a
// seal. Bytes that end early or continue, a read that breaks io.ReaderAt, any other read failure, a wrapped or joined
// io.EOF included, and a context that ends after a read each fail with the zero Content and their documented
// classification and cause, and the file stays sealed. Every later Write through a sealed File is refused without
// reaching it, ReadAt still reads its bytes, and a later Seal through a copy reads them afresh, whatever the caller did
// to an earlier Content. Even a full-count final data read with EIO requires that later seal to restart at byte zero.
// Neither Seal nor its failure releases the file's charge or, for a scope's File, its slot;
// Close or the scope's Close then cleans up once and credits the charge back.
func TestSeal(t *testing.T) {
	t.Parallel()
	const (
		// span is the ceiling of every File, which holds the bytes of any case.
		span = 3 * sealChunk
		// room is the count of reservable bytes of each case's Ledger, which leaves room for a second File of a scope.
		room = span + sizes.KiB
	)
	wrapped := fmt.Errorf("partial read: %w", io.EOF)
	// first is the only read of a 600-byte file whose first read fails, and both are its two reads otherwise.
	first, both := [][2]int64{{0, 600}}, [][2]int64{{0, 600}, {600, 1}}
	tests := []struct {
		name          string
		size          int
		scoped        bool
		zero          bool
		closed        bool
		ended         bool
		expired       bool
		fault         *readFault
		cancel        bool
		wantReads     [][2]int64
		wantSealed    bool
		wantKind      pb.ErrorKind
		wantPermanent bool
		wantCauses    []error
		wantErr       bool
	}{
		{name: "Success: empty file", wantReads: [][2]int64{{0, 1}}, wantSealed: true},
		{name: "Success: one chunk", size: 600, wantReads: both, wantSealed: true},
		{name: "Success: one whole chunk", size: sealChunk, wantReads: [][2]int64{{0, sealChunk}, {sealChunk, 1}}, wantSealed: true},
		{
			name:       "Success: several chunks",
			size:       2*sealChunk + 100,
			wantReads:  [][2]int64{{0, sealChunk}, {sealChunk, sealChunk}, {2 * sealChunk, 100}, {2*sealChunk + 100, 1}},
			wantSealed: true,
		},
		{
			name:       "Success: whole final chunk with exact io.EOF",
			size:       sealChunk + 100,
			fault:      &readFault{at: 1, n: 100, err: io.EOF},
			wantReads:  [][2]int64{{0, sealChunk}, {sealChunk, 100}, {sealChunk + 100, 1}},
			wantSealed: true,
		},
		{name: "Success: scope's File", size: 600, scoped: true, wantReads: both, wantSealed: true},
		{
			name:          "Error: premature io.EOF",
			size:          600,
			fault:         &readFault{n: 100, err: io.EOF},
			wantReads:     first,
			wantSealed:    true,
			wantKind:      pb.ErrorKind_ERROR_KIND_OBJECT_UNAVAILABLE,
			wantPermanent: true,
			wantCauses:    []error{io.EOF},
			wantErr:       true,
		},
		{
			name:          "Error: premature io.ErrUnexpectedEOF",
			size:          600,
			fault:         &readFault{n: 100, err: io.ErrUnexpectedEOF},
			wantReads:     first,
			wantSealed:    true,
			wantKind:      pb.ErrorKind_ERROR_KIND_OBJECT_UNAVAILABLE,
			wantPermanent: true,
			wantCauses:    []error{io.ErrUnexpectedEOF},
			wantErr:       true,
		},
		{
			name:          "Error: short read without an error",
			size:          600,
			fault:         &readFault{n: 100},
			wantReads:     first,
			wantSealed:    true,
			wantKind:      pb.ErrorKind_ERROR_KIND_OBJECT_UNAVAILABLE,
			wantPermanent: true,
			wantErr:       true,
		},
		{
			name:          "Error: whole chunk with io.EOF before the end",
			size:          sealChunk + 100,
			fault:         &readFault{n: sealChunk, err: io.EOF},
			wantReads:     [][2]int64{{0, sealChunk}},
			wantSealed:    true,
			wantKind:      pb.ErrorKind_ERROR_KIND_OBJECT_UNAVAILABLE,
			wantPermanent: true,
			wantCauses:    []error{io.EOF},
			wantErr:       true,
		},
		{
			name:          "Error: extra byte",
			size:          600,
			fault:         &readFault{at: 1, n: 1},
			wantReads:     both,
			wantSealed:    true,
			wantKind:      pb.ErrorKind_ERROR_KIND_OBJECT_UNAVAILABLE,
			wantPermanent: true,
			wantErr:       true,
		},
		{
			name:          "Error: extra byte with io.EOF",
			size:          600,
			fault:         &readFault{at: 1, n: 1, err: io.EOF},
			wantReads:     both,
			wantSealed:    true,
			wantKind:      pb.ErrorKind_ERROR_KIND_OBJECT_UNAVAILABLE,
			wantPermanent: true,
			wantCauses:    []error{io.EOF},
			wantErr:       true,
		},
		{
			name:       "Error: negative count",
			size:       600,
			fault:      &readFault{n: -1, err: eio},
			wantReads:  first,
			wantSealed: true,
			wantKind:   pb.ErrorKind_ERROR_KIND_INTERNAL,
			wantCauses: []error{eio},
			wantErr:    true,
		},
		{
			name:       "Error: count past the request",
			size:       600,
			fault:      &readFault{n: 601},
			wantReads:  first,
			wantSealed: true,
			wantKind:   pb.ErrorKind_ERROR_KIND_INTERNAL,
			wantErr:    true,
		},
		{
			name:       "Error: final read with neither a byte nor an error",
			size:       600,
			fault:      &readFault{at: 1},
			wantReads:  both,
			wantSealed: true,
			wantKind:   pb.ErrorKind_ERROR_KIND_INTERNAL,
			wantErr:    true,
		},
		{
			name:       "Error: final read count past the request",
			size:       600,
			fault:      &readFault{at: 1, n: 2},
			wantReads:  both,
			wantSealed: true,
			wantKind:   pb.ErrorKind_ERROR_KIND_INTERNAL,
			wantErr:    true,
		},
		{
			name:       "Error: short read failure",
			size:       600,
			fault:      &readFault{n: 100, err: eio},
			wantReads:  first,
			wantSealed: true,
			wantKind:   pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE,
			wantCauses: []error{eio},
			wantErr:    true,
		},
		{
			name:       "Error: whole read failure",
			size:       600,
			fault:      &readFault{n: 600, err: eio},
			wantReads:  first,
			wantSealed: true,
			wantKind:   pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE,
			wantCauses: []error{eio},
			wantErr:    true,
		},
		{
			name:       "Error: all remaining bytes arrive with EIO after a clean chunk",
			size:       sealChunk + 100,
			fault:      &readFault{at: 1, n: 100, err: eio},
			wantReads:  [][2]int64{{0, sealChunk}, {sealChunk, 100}},
			wantSealed: true,
			wantKind:   pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE,
			wantCauses: []error{eio},
			wantErr:    true,
		},
		{
			name:       "Error: final read failure",
			size:       600,
			fault:      &readFault{at: 1, err: eio},
			wantReads:  both,
			wantSealed: true,
			wantKind:   pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE,
			wantCauses: []error{eio},
			wantErr:    true,
		},
		{
			name:       "Error: whole read with wrapped io.EOF",
			size:       600,
			fault:      &readFault{n: 600, err: wrapped},
			wantReads:  first,
			wantSealed: true,
			wantKind:   pb.ErrorKind_ERROR_KIND_INTERNAL,
			wantCauses: []error{wrapped},
			wantErr:    true,
		},
		{
			name:       "Error: whole read with joined io.EOF",
			size:       600,
			fault:      &readFault{n: 600, err: errors.Join(io.EOF, eio)},
			wantReads:  first,
			wantSealed: true,
			wantKind:   pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE,
			wantCauses: []error{eio, io.EOF},
			wantErr:    true,
		},
		{
			name:       "Error: final read with wrapped io.EOF",
			size:       600,
			fault:      &readFault{at: 1, err: wrapped},
			wantReads:  both,
			wantSealed: true,
			wantKind:   pb.ErrorKind_ERROR_KIND_INTERNAL,
			wantCauses: []error{wrapped},
			wantErr:    true,
		},
		{
			name:       "Error: final read with io.ErrUnexpectedEOF",
			size:       600,
			fault:      &readFault{at: 1, err: io.ErrUnexpectedEOF},
			wantReads:  both,
			wantSealed: true,
			wantKind:   pb.ErrorKind_ERROR_KIND_INTERNAL,
			wantCauses: []error{io.ErrUnexpectedEOF},
			wantErr:    true,
		},
		{
			name:       "Error: canceled before Seal",
			size:       600,
			ended:      true,
			wantKind:   pb.ErrorKind_ERROR_KIND_CANCELED,
			wantCauses: []error{context.Canceled},
			wantErr:    true,
		},
		{
			name:       "Error: expired before Seal",
			size:       600,
			ended:      true,
			expired:    true,
			wantKind:   pb.ErrorKind_ERROR_KIND_DEADLINE_EXCEEDED,
			wantCauses: []error{context.DeadlineExceeded},
			wantErr:    true,
		},
		{
			name:       "Error: canceled after a chunk",
			size:       sealChunk + 100,
			fault:      &readFault{n: sealChunk},
			cancel:     true,
			wantReads:  [][2]int64{{0, sealChunk}},
			wantSealed: true,
			wantKind:   pb.ErrorKind_ERROR_KIND_CANCELED,
			wantCauses: []error{context.Canceled},
			wantErr:    true,
		},
		{
			name:       "Error: canceled after the final read",
			size:       600,
			fault:      &readFault{at: 1, err: io.EOF},
			cancel:     true,
			wantReads:  both,
			wantSealed: true,
			wantKind:   pb.ErrorKind_ERROR_KIND_CANCELED,
			wantCauses: []error{context.Canceled},
			wantErr:    true,
		},
		{
			name:       "Error: read failure, then cancellation",
			size:       600,
			fault:      &readFault{n: 100, err: eio},
			cancel:     true,
			wantReads:  first,
			wantSealed: true,
			wantKind:   pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE,
			wantCauses: []error{eio},
			wantErr:    true,
		},
		{
			name:          "Error: zero File",
			size:          600,
			zero:          true,
			wantKind:      pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT,
			wantPermanent: true,
			wantErr:       true,
		},
		{
			name:          "Error: closed File",
			size:          600,
			closed:        true,
			wantKind:      pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT,
			wantPermanent: true,
			wantErr:       true,
		},
		{
			name:       "Error: scope's File read failure",
			size:       600,
			scoped:     true,
			fault:      &readFault{n: 100, err: eio},
			wantReads:  first,
			wantSealed: true,
			wantKind:   pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE,
			wantCauses: []error{eio},
			wantErr:    true,
		},
	}
	for _, test := range tests {
		_, dir := fixture(t)
		l, err := disk.New(t.Context(), disk.Args{QuotaBytes: room + sizes.KiB, HeadroomBytes: sizes.KiB})
		if err != nil {
			t.Fatalf("TestSeal(%s): disk.New: %v", test.name, err)
		}
		var s Scope
		var f File
		if test.scoped {
			s, _ = mustScope(t, dir, l, 1, nil)
			f, err = s.NewFile(t.Context(), span)
		} else {
			f, err = New(t.Context(), Args{Directory: dir, Ledger: l, Bytes: span})
		}
		own(t, f)
		if err != nil {
			t.Fatalf("TestSeal(%s): creating the File: %v", test.name, err)
		}
		file := data(test.size, 's')
		if n, err := f.Write(t.Context(), file); n != len(file) || err != nil {
			t.Fatalf("TestSeal(%s): writing %d bytes wrote %d: %v", test.name, len(file), n, err)
		}
		ff, fr := install(f)
		if test.closed {
			if err := f.Close(t.Context()); err != nil {
				t.Fatalf("TestSeal(%s): closing the File before Seal: %v", test.name, err)
			}
		}
		target := f
		if test.zero {
			target = File{}
		}
		ctx, cancel := context.WithCancel(t.Context())
		if test.ended {
			ctx = ended(ctx, test.expired)
		}
		if test.fault != nil {
			fault := *test.fault
			if test.cancel {
				fault.cancel = cancel
			}
			ff.misread = &fault
		}

		got, err := target.Seal(ctx)
		cancel()
		want := Content{}
		if !test.wantErr {
			want = contentOf(file)
		}
		if (err != nil) != test.wantErr {
			t.Errorf("TestSeal(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
		}
		if got != want {
			t.Errorf("TestSeal(%s): got %d bytes %x, want %d bytes %x", test.name, got.Size, got.SHA256, want.Size, want.SHA256)
		}
		// errors.ToStatus sends this kind and chooses the gRPC code by it, so a length mismatch crosses as DataLoss,
		// and permanence is a caller's choice to stop retrying.
		kind, permanent := errors.Details(err).GetKind(), errors.Is(err, errors.ErrPermanent)
		if kind != test.wantKind || permanent != test.wantPermanent {
			t.Errorf("TestSeal(%s): got kind %v permanent %t, want %v permanent %t",
				test.name, kind, permanent, test.wantKind, test.wantPermanent)
		}
		// Seal documents that it keeps a failed read's error or ctx's error as its cause; this protects those reports,
		// not a classification.
		for _, cause := range test.wantCauses {
			if !errors.Is(err, cause) {
				t.Errorf("TestSeal(%s): got err == %v, want it to report %v", test.name, err, cause)
			}
		}
		if !slices.Equal(ff.reads, test.wantReads) {
			t.Errorf("TestSeal(%s): got reads %v, want %v", test.name, ff.reads, test.wantReads)
		}
		f.s.mu.Lock()
		sealed := f.s.sealed
		f.s.mu.Unlock()
		if sealed != test.wantSealed {
			t.Errorf("TestSeal(%s): got sealed == %t, want %t", test.name, sealed, test.wantSealed)
		}

		// A sealed or closed File refuses every Write before the file, with a permanent InvalidArgument that stops
		// retries; any other File appends as before.
		before, refused := len(ff.calls), test.wantSealed || test.closed
		for _, p := range [][]byte{nil, {'z'}} {
			n, err := f.Write(t.Context(), p)
			kind, permanent := errors.Details(err).GetKind(), errors.Is(err, errors.ErrPermanent)
			switch {
			case refused && (n != 0 || kind != pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT || !permanent):
				t.Errorf("TestSeal(%s): a later Write of %d bytes wrote %d: %v, want permanent InvalidArgument", test.name, len(p), n, err)
			case !refused && (n != len(p) || err != nil):
				t.Errorf("TestSeal(%s): a later Write of %d bytes wrote %d: %v", test.name, len(p), n, err)
			}
		}
		if reached := slices.Contains(ff.calls[before:], "write"); reached == refused {
			t.Errorf("TestSeal(%s): got a later write reaching the file == %t, want %t", test.name, reached, !refused)
		}
		if !refused {
			file = append(file, 'z')
		}

		// Content is the caller's own: changing it changes nothing that a later Seal reports.
		got.SHA256[0] ^= 0xff
		ff.misread = nil
		before = len(ff.reads)
		reached := !test.zero && !test.closed
		want = Content{}
		if reached {
			want = contentOf(file)
		}
		other := target
		again, err := other.Seal(t.Context())
		if (err == nil) != reached || again != want {
			t.Errorf("TestSeal(%s): after the caller changed its Content to %x, a later Seal got %d bytes %x: %v, want %d bytes %x",
				test.name, got.SHA256, again.Size, again.SHA256, err, want.Size, want.SHA256)
		}
		if read := len(ff.reads) > before; read != reached {
			t.Errorf("TestSeal(%s): got a later Seal reading the file == %t, want %t", test.name, read, reached)
		} else if read && ff.reads[before][0] != 0 {
			t.Errorf("TestSeal(%s): later Seal started at offset %d, want 0", test.name, ff.reads[before][0])
		}
		p := make([]byte, len(file)+1)
		n, err := f.ReadAt(t.Context(), p, 0)
		// ReadAt still reads a sealed File, and an io.ReaderAt caller's end-of-input branch compares with io.EOF
		// exactly.
		if ok := n == len(file) && err == io.EOF && bytes.Equal(p[:n], file); ok == test.closed {
			t.Errorf("TestSeal(%s): ReadAt read %d bytes: %v, want all %d bytes and exactly io.EOF == %t",
				test.name, n, err, len(file), !test.closed)
		}

		free := int64(room - span)
		if test.closed {
			free = room
		}
		if err := unreserved(t.Context(), l, free); err != nil {
			t.Errorf("TestSeal(%s): before Close: %v", test.name, err)
		}
		if test.scoped {
			// The Ledger has room for a second File, so only the slot that the sealed File still holds refuses it.
			extra, err := s.NewFile(t.Context(), 1)
			own(t, extra)
			if errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED {
				t.Errorf("TestSeal(%s): a second File of the scope got err == %v, want the scope full", test.name, err)
			}
		}
		closer := f.Close
		if test.scoped {
			closer = s.Close
		}
		if err := closer(t.Context()); err != nil {
			t.Errorf("TestSeal(%s): Close: %v", test.name, err)
		}
		if n := len(ff.calls); n == 0 || slices.Index(ff.calls, "close") != n-1 {
			t.Errorf("TestSeal(%s): got descriptor calls %v, want exactly one close, last", test.name, ff.calls)
		}
		if want := []string{"remove", "close"}; !slices.Equal(fr.calls, want) {
			t.Errorf("TestSeal(%s): got directory calls %v, want %v", test.name, fr.calls, want)
		}
		if got, err := others(dir); err != nil || len(got) != 0 {
			t.Errorf("TestSeal(%s): got entries %v (%v), want none", test.name, got, err)
		}
		if err := unreserved(t.Context(), l, room); err != nil {
			t.Errorf("TestSeal(%s): after Close: %v", test.name, err)
		}
	}
}

// TestSealConcurrent checks Seal against operations through copies of the same File while the first operation is held
// inside the file's own I/O, a Seal's first read included. While it is held, the file is still present and its whole
// ceiling still charged, and another scope that shares the Ledger completes its whole lifecycle, so that scope never
// waits for this file. Afterward a Seal behind a held write reports the written bytes, a Seal behind a held Seal reads
// the same bytes afresh, a Close behind a held Seal cleans up, a write behind a held Seal is refused without reaching
// the descriptor and a Seal behind a held Close is refused without a read; the descriptor is closed and the name
// removed once, and the ceiling is credited back. It does not show that the later operations reached the file's lock
// before the first was released, only that their outcomes are those of running after it.
func TestSealConcurrent(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name        string
		ops         []string
		wantContent []byte
		wantErrs    []bool
		wantFile    []string
	}{
		{
			name:        "Success: seal behind a held write",
			ops:         []string{"write", "seal", "other"},
			wantContent: slices.Concat(data(100, 'p'), data(512, 'w')),
			wantErrs:    []bool{false, false, false},
			wantFile:    []string{"write", "read", "read", "close"},
		},
		{
			name:        "Success: seal behind a held seal",
			ops:         []string{"seal", "seal", "other"},
			wantContent: data(100, 'p'),
			wantErrs:    []bool{false, false, false},
			wantFile:    []string{"read", "read", "read", "read", "close"},
		},
		{
			name:        "Success: close behind a held seal",
			ops:         []string{"seal", "close", "other"},
			wantContent: data(100, 'p'),
			wantErrs:    []bool{false, false, false},
			wantFile:    []string{"read", "read", "close"},
		},
		{
			name:        "Error: write behind a held seal",
			ops:         []string{"seal", "write", "other"},
			wantContent: data(100, 'p'),
			wantErrs:    []bool{false, true, false},
			wantFile:    []string{"read", "read", "close"},
		},
		{
			name:     "Error: seal behind a held close",
			ops:      []string{"close", "seal", "other"},
			wantErrs: []bool{false, true, false},
			wantFile: []string{"close"},
		},
	}
	for _, test := range tests {
		_, dir := fixture(t)
		_, odir := fixture(t)
		l := ledger(t)
		f := mustNew(t, dir, l)
		if n, err := f.Write(t.Context(), data(100, 'p')); n != 100 || err != nil {
			t.Fatalf("TestSealConcurrent(%s): writing 100 bytes wrote %d: %v", test.name, n, err)
		}
		ff, fr := install(f)
		gate := test.ops[0]
		if gate == "seal" {
			gate = "read"
		}
		entered, proceed, finished := make(chan struct{}, 1), make(chan struct{}), make(chan struct{}, 1)
		ff.gate, ff.entered, ff.proceed = gate, entered, proceed
		errs := make([]error, len(test.ops))
		sealed := make([]Content, len(test.ops))
		scopes := make([]Scope, len(test.ops))

		// From the first launch until proceed is closed and Wait returns, nothing may stop the test: a held operation
		// would never finish.
		g := context.Pool(t.Context()).Default().Group()
		for i, op := range test.ops {
			other := f
			g.Go(t.Context(), func(ctx context.Context) error {
				switch op {
				case "seal":
					sealed[i], errs[i] = other.Seal(ctx)
				case "other":
					scopes[i], errs[i] = lifecycle(ctx, odir, l)
					finished <- struct{}{}
				default:
					errs[i] = run(ctx, other, op)
				}
				return nil
			})
			if i > 0 {
				continue
			}
			wait, cancel := context.WithTimeout(t.Context(), time.Minute)
			_, r := chans.Get(wait, entered)
			cancel()
			if !r.OK() {
				t.Errorf("TestSealConcurrent(%s): the %s never reached the descriptor: %v", test.name, op, r)
				continue
			}
			if err := unreserved(t.Context(), l, capacity-ceiling); err != nil {
				t.Errorf("TestSealConcurrent(%s): during the held %s: %v", test.name, op, err)
			}
			if _, _, err := staged(dir); err != nil {
				t.Errorf("TestSealConcurrent(%s): during the held %s: %v", test.name, op, err)
			}
		}
		wait, cancel := context.WithTimeout(t.Context(), time.Minute)
		if _, r := chans.Get(wait, finished); !r.OK() {
			t.Errorf("TestSealConcurrent(%s): another scope's lifecycle did not finish during the held %s: %v",
				test.name, test.ops[0], r)
		}
		cancel()
		close(proceed)
		if err := g.Wait(t.Context()); err != nil {
			t.Errorf("TestSealConcurrent(%s): %v", test.name, err)
		}
		for _, s := range scopes {
			ownScope(t, s, nil)
		}

		for i, op := range test.ops {
			if (errs[i] != nil) != test.wantErrs[i] {
				t.Errorf("TestSealConcurrent(%s): %s %d got err == %v, wantErr == %t", test.name, op, i, errs[i], test.wantErrs[i])
			}
			want := Content{}
			if op == "seal" && errs[i] == nil {
				want = contentOf(test.wantContent)
			}
			if sealed[i] != want {
				t.Errorf("TestSealConcurrent(%s): %s %d got %d bytes %x, want %d bytes %x",
					test.name, op, i, sealed[i].Size, sealed[i].SHA256, want.Size, want.SHA256)
			}
		}
		if !slices.Contains(test.ops, "close") {
			if err := f.Close(t.Context()); err != nil {
				t.Errorf("TestSealConcurrent(%s): Close: %v", test.name, err)
			}
		}
		if !slices.Equal(ff.calls, test.wantFile) {
			t.Errorf("TestSealConcurrent(%s): got descriptor calls %v, want %v", test.name, ff.calls, test.wantFile)
		}
		if want := []string{"remove", "close"}; !slices.Equal(fr.calls, want) {
			t.Errorf("TestSealConcurrent(%s): got directory calls %v, want %v", test.name, fr.calls, want)
		}
		for _, d := range []string{dir, odir} {
			if got, err := others(d); err != nil || len(got) != 0 {
				t.Errorf("TestSealConcurrent(%s): got entries %v (%v) in %s, want none", test.name, got, err, d)
			}
		}
		if err := unreserved(t.Context(), l, capacity); err != nil {
			t.Errorf("TestSealConcurrent(%s): %v", test.name, err)
		}
	}
}

// lentFile wraps the descriptor of a staging file, the fakeFile of [install], to check that every read reaches the
// file with a nonempty prefix of the buffer lent to [File.SealWith], starting at its first byte, rather than with
// memory of the seal's own. Every call reaches it with the state's lock held, and a test reads its counts only once
// the seal has returned or while a read is held at the fakeFile's gate.
type lentFile struct {
	// descriptor is the fakeFile that every call passes through to.
	descriptor
	// lent is the buffer lent to SealWith.
	lent []byte
	// reads counts the reads that reached the lentFile, and foreign those whose buffer was not such a prefix of lent.
	reads, foreign int
}

// lend wraps the descriptor of f, which install has wrapped, in a lentFile of lent and returns it.
func lend(f File, lent []byte) *lentFile {
	f.s.mu.Lock()
	defer f.s.mu.Unlock()
	lf := &lentFile{descriptor: f.s.file, lent: lent}
	f.s.file = lf
	return lf
}

// ReadAt counts the read, and counts it as foreign unless p is a nonempty prefix of lent, and then passes it through.
func (lf *lentFile) ReadAt(p []byte, off int64) (int, error) {
	lf.reads++
	if len(p) == 0 || len(p) > len(lf.lent) || &p[0] != &lf.lent[0] {
		lf.foreign++
	}
	return lf.descriptor.ReadAt(p, off)
}

// TestSealWith checks that SealWith seals a file and reports the Content of its appended bytes exactly as Seal does,
// but reads them only into the caller's buffer, in reads of at most its length from its first byte, the final one-byte
// read included, and allocates no buffer of its own: afterward the buffer starts with the bytes that its last read
// filled, and a later SealWith with another buffer reads them afresh. A buffer of one byte and one larger than the file
// are valid. The zero File, an empty or nil buffer and a done context are refused without a read or a seal, and the
// failures of Seal stay those of SealWith. A row that holds the first read at the file shows that, while that read
// fills the buffer, SealWith has not returned, whether the read then succeeds or fails, so a caller that keeps a
// charge for the buffer until SealWith returns keeps it until every read into the buffer has finished.
//
// The test runs in parallel with the package's other tests because each row makes its own directory, Ledger and File.
func TestSealWith(t *testing.T) {
	t.Parallel()
	file := data(20, 'w')
	tests := []struct {
		name string
		// size is the count of bytes of file appended to the File.
		size int
		// buffer is the length of the lent buffer, whose bytes start as 0xff; an empty one has room for more, which
		// SealWith must not use. nilBuffer lends nil instead.
		buffer    int
		nilBuffer bool
		// zero seals through the zero File, and ended with a context that is already canceled.
		zero  bool
		ended bool
		// fault, unless nil, schedules one read, and cancel makes it cancel the seal's context.
		fault  *readFault
		cancel bool
		// hold holds the first read at the file until the test has checked that SealWith has not returned.
		hold          bool
		wantReads     [][2]int64
		wantTail      []byte
		wantSealed    bool
		wantKind      pb.ErrorKind
		wantPermanent bool
		wantCauses    []error
		wantErr       bool
	}{
		{
			name:       "Success: reads of at most the buffer's seven bytes",
			size:       20,
			buffer:     7,
			wantReads:  [][2]int64{{0, 7}, {7, 7}, {14, 6}, {20, 1}},
			wantTail:   file[14:20],
			wantSealed: true,
		},
		{
			name:       "Success: a one-byte buffer",
			size:       3,
			buffer:     1,
			wantReads:  [][2]int64{{0, 1}, {1, 1}, {2, 1}, {3, 1}},
			wantTail:   file[2:3],
			wantSealed: true,
		},
		{
			name:       "Success: a buffer larger than the file",
			size:       20,
			buffer:     64,
			wantReads:  [][2]int64{{0, 20}, {20, 1}},
			wantTail:   file[:20],
			wantSealed: true,
		},
		{
			// The final one-byte read reads no byte at the end, so the buffer keeps its first byte.
			name:       "Success: an empty file",
			buffer:     7,
			wantReads:  [][2]int64{{0, 1}},
			wantTail:   []byte{0xff},
			wantSealed: true,
		},
		{
			name:       "Success: a read held into the buffer",
			size:       20,
			buffer:     7,
			hold:       true,
			wantReads:  [][2]int64{{0, 7}, {7, 7}, {14, 6}, {20, 1}},
			wantTail:   file[14:20],
			wantSealed: true,
		},
		{
			// A misuse fails with a permanent InvalidArgument, on which a caller stops rather than retrying.
			name:          "Error: an empty buffer",
			size:          20,
			wantKind:      pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT,
			wantPermanent: true,
			wantErr:       true,
		},
		{
			name:          "Error: a nil buffer",
			size:          20,
			nilBuffer:     true,
			wantKind:      pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT,
			wantPermanent: true,
			wantErr:       true,
		},
		{
			name:          "Error: the zero File",
			size:          20,
			buffer:        7,
			zero:          true,
			wantTail:      bytes.Repeat([]byte{0xff}, 7),
			wantKind:      pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT,
			wantPermanent: true,
			wantErr:       true,
		},
		{
			// A caller whose context has ended stops without retrying.
			name:       "Error: a done context",
			size:       20,
			buffer:     7,
			ended:      true,
			wantTail:   bytes.Repeat([]byte{0xff}, 7),
			wantKind:   pb.ErrorKind_ERROR_KIND_CANCELED,
			wantCauses: []error{context.Canceled},
			wantErr:    true,
		},
		{
			name:       "Error: a context that ends after a read",
			size:       20,
			buffer:     7,
			fault:      &readFault{n: 7},
			cancel:     true,
			wantReads:  [][2]int64{{0, 7}},
			wantTail:   file[:7],
			wantSealed: true,
			wantKind:   pb.ErrorKind_ERROR_KIND_CANCELED,
			wantCauses: []error{context.Canceled},
			wantErr:    true,
		},
		{
			// A caller retries a retryable TemporaryUnavailable read failure. The real read filled the buffer.
			name:       "Error: a read failure",
			size:       20,
			buffer:     7,
			fault:      &readFault{at: 1, n: 3, err: eio},
			wantReads:  [][2]int64{{0, 7}, {7, 7}},
			wantTail:   file[7:14],
			wantSealed: true,
			wantKind:   pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE,
			wantCauses: []error{eio},
			wantErr:    true,
		},
		{
			// The bytes differ from their appended count, which no retry changes.
			name:          "Error: an extra byte",
			size:          20,
			buffer:        7,
			fault:         &readFault{at: 3, n: 1},
			wantReads:     [][2]int64{{0, 7}, {7, 7}, {14, 6}, {20, 1}},
			wantTail:      file[14:20],
			wantSealed:    true,
			wantKind:      pb.ErrorKind_ERROR_KIND_OBJECT_UNAVAILABLE,
			wantPermanent: true,
			wantErr:       true,
		},
		{
			name:       "Error: a read held into the buffer that then fails",
			size:       20,
			buffer:     7,
			fault:      &readFault{n: 7, err: eio},
			hold:       true,
			wantReads:  [][2]int64{{0, 7}},
			wantTail:   file[:7],
			wantSealed: true,
			wantKind:   pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE,
			wantCauses: []error{eio},
			wantErr:    true,
		},
	}
	for _, test := range tests {
		_, dir := fixture(t)
		l := ledger(t)
		f := mustNew(t, dir, l)
		if n, err := f.Write(t.Context(), file[:test.size]); n != test.size || err != nil {
			t.Fatalf("TestSealWith(%s): writing %d bytes wrote %d: %v", test.name, test.size, n, err)
		}
		buf := make([]byte, test.buffer, test.buffer+8)
		for i := range buf {
			buf[i] = 0xff
		}
		if test.nilBuffer {
			buf = nil
		}
		ff, fr := install(f)
		lf := lend(f, buf)
		target := f
		if test.zero {
			target = File{}
		}
		ctx, cancel := context.WithCancel(t.Context())
		if test.ended {
			ctx = ended(ctx, false)
		}
		if test.fault != nil {
			fault := *test.fault
			if test.cancel {
				fault.cancel = cancel
			}
			ff.misread = &fault
		}

		var got Content
		var err error
		if !test.hold {
			got, err = target.SealWith(ctx, buf)
		} else {
			entered, proceed, returned := make(chan struct{}, 1), make(chan struct{}), make(chan struct{}, 1)
			ff.gate, ff.entered, ff.proceed = "read", entered, proceed
			// From the launch until proceed is closed and Wait returns, nothing may stop the test: the held read
			// would never finish.
			g := context.Pool(t.Context()).Default().Group()
			g.Go(t.Context(), func(context.Context) error {
				got, err = target.SealWith(ctx, buf)
				returned <- struct{}{}
				return nil
			})
			wait, stop := context.WithTimeout(t.Context(), time.Minute)
			_, r := chans.Get(wait, entered)
			stop()
			switch {
			case !r.OK():
				t.Errorf("TestSealWith(%s): the first read never reached the file: %v", test.name, r)
			case lf.reads != 1 || lf.foreign != 0:
				t.Errorf("TestSealWith(%s): during the held read got %d reads, %d into foreign memory, want 1 and 0",
					test.name, lf.reads, lf.foreign)
			}
			select {
			case <-returned:
				t.Errorf("TestSealWith(%s): SealWith returned while its read into the buffer was held", test.name)
			default:
			}
			close(proceed)
			if werr := g.Wait(t.Context()); werr != nil {
				t.Errorf("TestSealWith(%s): %v", test.name, werr)
			}
		}
		cancel()

		want := Content{}
		if !test.wantErr {
			want = contentOf(file[:test.size])
		}
		if (err != nil) != test.wantErr {
			t.Errorf("TestSealWith(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
		}
		if got != want {
			t.Errorf("TestSealWith(%s): got %d bytes %x, want %d bytes %x", test.name, got.Size, got.SHA256, want.Size, want.SHA256)
		}
		// The cache's newEntry returns this classification unchanged, so that a fill abandons on it and Publish's
		// caller stops on a permanent error and retries a retryable one; errors.ToStatus chooses the gRPC code by it.
		kind, permanent := errors.Details(err).GetKind(), errors.Is(err, errors.ErrPermanent)
		if kind != test.wantKind || permanent != test.wantPermanent {
			t.Errorf("TestSealWith(%s): got kind %v permanent %t, want %v permanent %t",
				test.name, kind, permanent, test.wantKind, test.wantPermanent)
		}
		// SealWith keeps a failed read's error or ctx's error as its cause, as Seal does; this protects those reports.
		for _, cause := range test.wantCauses {
			if !errors.Is(err, cause) {
				t.Errorf("TestSealWith(%s): got err == %v, want it to report %v", test.name, err, cause)
			}
		}
		if !slices.Equal(ff.reads, test.wantReads) {
			t.Errorf("TestSealWith(%s): got reads %v, want %v", test.name, ff.reads, test.wantReads)
		}
		if lf.reads != len(test.wantReads) || lf.foreign != 0 {
			t.Errorf("TestSealWith(%s): got %d reads, %d into memory other than the lent buffer, want %d and 0",
				test.name, lf.reads, lf.foreign, len(test.wantReads))
		}
		if !bytes.HasPrefix(buf, test.wantTail) {
			t.Errorf("TestSealWith(%s): the buffer holds %q, want it to start with %q", test.name, buf, test.wantTail)
		}
		f.s.mu.Lock()
		sealed := f.s.sealed
		f.s.mu.Unlock()
		if sealed != test.wantSealed {
			t.Errorf("TestSealWith(%s): got sealed == %t, want %t", test.name, sealed, test.wantSealed)
		}

		// Whatever the first SealWith did, a later one through the File with a buffer of its own reads the bytes
		// afresh into that buffer.
		ff.misread = nil
		again := make([]byte, 5)
		lf.lent, lf.reads, lf.foreign = again, 0, 0
		c, err := f.SealWith(t.Context(), again)
		if want := contentOf(file[:test.size]); err != nil || c != want || lf.reads == 0 || lf.foreign != 0 {
			t.Errorf("TestSealWith(%s): a later SealWith got %d bytes %x after %d reads, %d into other memory: %v, "+
				"want %d bytes %x", test.name, c.Size, c.SHA256, lf.reads, lf.foreign, err, want.Size, want.SHA256)
		}

		if err := f.Close(t.Context()); err != nil {
			t.Errorf("TestSealWith(%s): Close: %v", test.name, err)
		}
		if want := []string{"remove", "close"}; !slices.Equal(fr.calls, want) {
			t.Errorf("TestSealWith(%s): got directory calls %v, want %v", test.name, fr.calls, want)
		}
		if got, err := others(dir); err != nil || len(got) != 0 {
			t.Errorf("TestSealWith(%s): got entries %v (%v), want none", test.name, got, err)
		}
		if err := unreserved(t.Context(), l, capacity); err != nil {
			t.Errorf("TestSealWith(%s): after Close: %v", test.name, err)
		}
	}
}
