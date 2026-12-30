package cache

import (
	"crypto/sha256"
	"fmt"
	"io"
	"slices"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/disk"
	"github.com/element-of-surprise/iceflow/service/internal/staging"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/sizes"
)

const (
	// fetchCeiling is the logical-byte ceiling of every staging File that fetchFile creates: three scratch buffers, so
	// that a successful fetch can cross the buffer's size and an object one byte larger exceeds the ceiling.
	fetchCeiling = 3 * fetchChunk
	// fetchRoom is the count of reservable bytes of every Ledger that fetchFile creates: one scratch buffer more than
	// fetchCeiling, so that a probe shows exactly the File's whole ceiling charged.
	fetchRoom = 4 * fetchChunk
)

var (
	// getFault is the cause of the Get failures that a test injects.
	getFault = errors.New("injected Get failure")
	// readFault is the cause of the body read failures that a test injects.
	readFault = errors.New("injected body read failure")
	// closeFault is the cause of the body Close failures that a test injects.
	closeFault = errors.New("injected body Close failure")
	// overrun is the error of every read past the end of a fakeBody's script, which no test expects fetch to make.
	overrun = errors.New("read past the end of a scripted body")
)

// fetchFile returns a fresh Ledger with exactly fetchRoom reservable bytes and a fresh, empty, unsealed staging File in
// dir with a ceiling of fetchCeiling bytes, charged to it, failing the test if it cannot create either. It registers a
// cleanup that closes the File through the returned copy after the test's own checks and reports that Close's failure,
// so that a test that stops early leaves no File open; it is only a safety net, not a check of who owns the File, and
// a File that an entry or the test has already cleaned up returns nil there. Registered after scratch, the cleanup
// runs before the temporary directory is removed, and Close ignores the cancellation of t.Context() by then.
func fetchFile(t *testing.T, dir string) (disk.Ledger, staging.File) {
	t.Helper()
	l, err := disk.New(t.Context(), disk.Args{QuotaBytes: fetchRoom + sizes.KiB, HeadroomBytes: sizes.KiB})
	if err != nil {
		t.Fatalf("disk.New: %v", err)
	}
	f, err := staging.New(t.Context(), staging.Args{Directory: dir, Ledger: l, Bytes: fetchCeiling})
	if err != nil {
		t.Fatalf("staging.New(%s): %v", dir, err)
	}
	t.Cleanup(func() {
		if err := f.Close(t.Context()); err != nil {
			t.Errorf("closing a staging File that the test left open: %v", err)
		}
	})
	return l, f
}

// sealed reports whether f refuses a Write of no bytes, as a sealed or closed File does, with a permanent
// InvalidArgument error that writes nothing, and returns an error that describes any other outcome than that refusal
// or an empty success. A Write of no bytes appends nothing to an open, unsealed File, so the probe changes no File.
func sealed(ctx context.Context, f staging.File) (bool, error) {
	n, err := f.Write(ctx, nil)
	switch {
	case n == 0 && err == nil:
		return false, nil
	case n == 0 && errors.Details(err).GetKind() == pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT && errors.Is(err, errors.ErrPermanent):
		return true, nil
	}
	return false, fmt.Errorf("a Write of no bytes wrote %d: %v", n, err)
}

// fakeStore is a [blob.Store] whose Get returns one scripted Object and error and records its calls. Its other
// methods are those of its nil embedded Store, so a fetch that writes, deletes, lists or leases anything panics the
// test. A test sets its fields before fetch and reads them after it; nothing uses it concurrently.
type fakeStore struct {
	// Store is nil, so that every method but Get panics.
	blob.Store
	// object is the Object that Get returns.
	object blob.Object
	// err is the error that Get returns beside object.
	err error
	// cancel, unless nil, is called by Get before it returns, as a cancellation that arrives while the request runs.
	cancel context.CancelFunc
	// gets counts the calls of Get.
	gets int
	// ctx is the context of the last call of Get, kept only to compare it with the context that fetch was given.
	ctx context.Context
	// location is the location of the last call of Get.
	location string
}

// Get records its call, calls cancel unless it is nil, and returns object and err.
func (s *fakeStore) Get(ctx context.Context, loc string) (blob.Object, error) {
	s.gets++
	s.ctx, s.location = ctx, loc
	if s.cancel != nil {
		s.cancel()
	}
	return s.object, s.err
}

// step is one scripted read of a fakeBody. The zero step reports neither a byte nor an error.
type step struct {
	// data is the content that the read copies into its buffer.
	data []byte
	// err is the error that the read returns.
	err error
	// cancel makes the read cancel the body's context before it returns, as a cancellation that arrives during it.
	cancel bool
	// forged makes the read report count as its count of bytes, instead of the length of data.
	forged bool
	// count is the count of bytes that a forged read reports, which need not fit its buffer.
	count int
}

// fakeBody is a response body that answers its reads from a script and records its reads and Closes. A test sets its
// fields before fetch and reads them after it; nothing uses it concurrently.
type fakeBody struct {
	// steps are the reads to answer, in order. Every read past them reports no byte and overrun.
	steps []step
	// closeErr is the error that Close returns.
	closeErr error
	// cancel cancels the context that fetch runs under, for a step or a Close that cancels it.
	cancel context.CancelFunc
	// cancelClose makes Close call cancel before it returns.
	cancelClose bool
	// reads counts the calls of Read.
	reads int
	// buf is the first nonempty buffer that a read was given, which every read must reuse.
	buf []byte
	// misfits counts the reads into a buffer other than buf, one of other than exactly fetchChunk bytes or one too
	// short for their step's data, none of which fetch's one fixed scratch buffer may be.
	misfits int
	// closes counts the calls of Close.
	closes int
}

// Read answers the next step: it records whether p is a misfit, copies the step's data into p, calls cancel if the
// step says so, and returns the step's count, forged or not, and its error.
func (b *fakeBody) Read(p []byte) (int, error) {
	b.reads++
	if b.reads > len(b.steps) {
		return 0, overrun
	}
	s := b.steps[b.reads-1]
	if b.buf == nil && len(p) > 0 {
		b.buf = p
	}
	if len(p) != fetchChunk || len(s.data) > len(p) || len(b.buf) == 0 || &p[0] != &b.buf[0] {
		b.misfits++
	}
	n := copy(p, s.data)
	if s.forged {
		n = s.count
	}
	if s.cancel {
		b.cancel()
	}
	return n, s.err
}

// Close records its call, calls cancel if cancelClose is set and returns closeErr.
func (b *fakeBody) Close() error {
	b.closes++
	if b.cancelClose {
		b.cancel()
	}
	return b.closeErr
}

// split returns the steps of reads that deliver content in order, fetchChunk bytes at a time and then the rest, each
// without an error.
func split(content []byte) []step {
	var steps []step
	for c := range slices.Chunk(content, fetchChunk) {
		steps = append(steps, step{data: c})
	}
	return steps
}

// empties returns the steps of n reads that each report neither a byte nor an error.
func empties(n int) []step {
	return make([]step, n)
}

// TestFetch checks that fetch calls Get once, with the key's exact location and the caller's own context, and streams
// the body through one fixed scratch buffer into a real staging File; when the body ends with exactly io.EOF after the
// returned size and closes cleanly, fetch returns an entry with the key and the verified size that keeps the File's
// whole ceiling reserved, serves the bytes through a handle and, once evicted and that handle closed, removes only its
// file and credits the charge back. Invalid arguments and a done context are refused before Get, and a Get failure, a
// missing body, mismatched metadata, a short, long, stalled or forged body, a wrapped or joined io.EOF, the File's
// ceiling, a cancellation, a failed Close and staged bytes of another digest are refused with their classification, log
// level and causes. Every non-nil body is closed exactly once, and every error returns no entry and leaves the File,
// its staged bytes and its whole reservation with the caller, which then removes only its file.
func TestFetch(t *testing.T) {
	t.Parallel()
	small := data(300, 's')
	large := data(2*fetchChunk+300, 'l')
	huge := data(fetchCeiling+1, 'h')
	pair := data(2, 'p')
	eof := []step{{err: io.EOF}}
	// missing is a Get failure that the Store has already classified, as Blob classifies an absent blob.
	missing := errors.E(t.Context(), errors.CatStorage, errors.TypeNotFound, getFault)
	// corrupt is a read failure that the Store has already classified, as Blob's verification classifies bytes that do
	// not have their recorded SHA-256.
	corrupt := errors.E(t.Context(), errors.CatStorage, errors.TypeObjectUnavailable, errors.Join(readFault, errors.ErrPermanent))

	tests := []struct {
		name string
		// content is the object of the key and of the reference that Get returns.
		content []byte
		// steps are the reads that the body answers.
		steps []step
		// change, unless nil, changes one argument of fetch.
		change func(a *fetchArgs)
		// object, unless nil, changes the Object that Get returns.
		object func(o *blob.Object)
		// getErr is the error that Get returns beside its Object.
		getErr error
		// canceled cancels the context before fetch.
		canceled bool
		// cancelGet cancels the context while Get runs.
		cancelGet bool
		// cancelClose cancels the context while the body's Close runs.
		cancelClose bool
		// closeErr is the error that the body's Close returns.
		closeErr error
		wantErr  bool
		// wantKind and wantPermanent are the error's kind and permanence.
		wantKind      pb.ErrorKind
		wantPermanent bool
		// wantWarn reports that the error's first classified Error carries warning-level log metadata rather than the
		// default error level.
		wantWarn bool
		// wantCauses are the errors that the error must keep in its chain.
		wantCauses []error
		// wantGets, wantReads and wantCloses are the counts of the Store's Gets and of the body's reads and Closes.
		wantGets, wantReads, wantCloses int
		// wantStaged is the content that a failed fetch leaves in the caller's File.
		wantStaged []byte
		// wantSealed reports that a failed fetch leaves the caller's File sealed, as newEntry's seal does once started.
		wantSealed bool
	}{
		{
			name:       "Success: an empty object, whose first read reports io.EOF",
			content:    data(0, 'e'),
			steps:      eof,
			wantGets:   1,
			wantReads:  1,
			wantCloses: 1,
		},
		{
			name:       "Success: the last bytes with io.EOF",
			content:    small,
			steps:      []step{{data: small, err: io.EOF}},
			wantGets:   1,
			wantReads:  1,
			wantCloses: 1,
		},
		{
			name:       "Success: io.EOF on a read after the last bytes",
			content:    small,
			steps:      slices.Concat(split(small), eof),
			wantGets:   1,
			wantReads:  2,
			wantCloses: 1,
		},
		{
			name:       "Success: an object larger than the scratch buffer",
			content:    large,
			steps:      slices.Concat(split(large), eof),
			wantGets:   1,
			wantReads:  4,
			wantCloses: 1,
		},
		{
			// Each byte resets the count of consecutive empty reads, so 198 empty reads in all do not stall the body.
			name:       "Success: 99 consecutive empty reads twice, each run ended by progress",
			content:    pair,
			steps:      slices.Concat([]step{{data: pair[:1]}}, empties(99), []step{{data: pair[1:]}}, empties(99), eof),
			wantGets:   1,
			wantReads:  201,
			wantCloses: 1,
		},
		{
			name:          "Error: a nil Store",
			content:       small,
			change:        func(a *fetchArgs) { a.Store = nil },
			wantErr:       true,
			wantKind:      pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT,
			wantPermanent: true,
		},
		{
			name:          "Error: a typed nil Store",
			content:       small,
			change:        func(a *fetchArgs) { a.Store = (*fakeStore)(nil) },
			wantErr:       true,
			wantKind:      pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT,
			wantPermanent: true,
		},
		{
			name:          "Error: a key without a location",
			content:       small,
			change:        func(a *fetchArgs) { a.Key = model.ObjectKey{} },
			wantErr:       true,
			wantKind:      pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT,
			wantPermanent: true,
		},
		{
			name:          "Error: the zero File",
			content:       small,
			change:        func(a *fetchArgs) { a.File = staging.File{} },
			wantErr:       true,
			wantKind:      pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT,
			wantPermanent: true,
		},
		{
			name:          "Error: a handle bound of zero",
			content:       small,
			change:        func(a *fetchArgs) { a.Handles = 0 },
			wantErr:       true,
			wantKind:      pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT,
			wantPermanent: true,
		},
		{
			name:       "Error: a context canceled before Get",
			content:    small,
			canceled:   true,
			wantErr:    true,
			wantKind:   pb.ErrorKind_ERROR_KIND_CANCELED,
			wantCauses: []error{context.Canceled},
		},
		{
			name:       "Error: a classified Get failure without a body",
			content:    small,
			object:     func(o *blob.Object) { o.Body = nil },
			getErr:     missing,
			wantErr:    true,
			wantKind:   pb.ErrorKind_ERROR_KIND_NOT_FOUND,
			wantCauses: []error{getFault},
			wantGets:   1,
		},
		{
			// A nonstandard Store that returns a body beside its error still has that body closed, unread.
			name:       "Error: a raw Get failure beside a body",
			content:    small,
			getErr:     getFault,
			wantErr:    true,
			wantKind:   pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE,
			wantWarn:   true,
			wantCauses: []error{getFault},
			wantGets:   1,
			wantCloses: 1,
		},
		{
			name:     "Error: a Get that returns neither a body nor an error",
			content:  small,
			object:   func(o *blob.Object) { o.Body = nil },
			wantErr:  true,
			wantKind: pb.ErrorKind_ERROR_KIND_INTERNAL,
			wantGets: 1,
		},
		{
			name: "Error: successful Get with typed nil body", content: small,
			object:  func(o *blob.Object) { o.Body = (*fakeBody)(nil) },
			wantErr: true, wantKind: pb.ErrorKind_ERROR_KIND_INTERNAL, wantGets: 1,
		},
		{
			name: "Error: classified Get failure beside typed nil body", content: small,
			object: func(o *blob.Object) { o.Body = (*fakeBody)(nil) }, getErr: missing,
			wantErr: true, wantKind: pb.ErrorKind_ERROR_KIND_NOT_FOUND, wantCauses: []error{getFault}, wantGets: 1,
		},
		{
			name:       "Error: a cancellation while Get runs",
			content:    small,
			cancelGet:  true,
			wantErr:    true,
			wantKind:   pb.ErrorKind_ERROR_KIND_CANCELED,
			wantCauses: []error{context.Canceled},
			wantGets:   1,
			wantCloses: 1,
		},
		{
			// The location is compared exactly, so the clean form of the key's location is another location.
			name:          "Error: a returned location in the clean form of the key's",
			content:       small,
			object:        func(o *blob.Object) { o.Ref.Location = "az://account/container/data/part-0.parquet" },
			wantErr:       true,
			wantKind:      pb.ErrorKind_ERROR_KIND_OBJECT_UNAVAILABLE,
			wantPermanent: true,
			wantGets:      1,
			wantCloses:    1,
		},
		{
			name:          "Error: a returned digest other than the key's",
			content:       small,
			object:        func(o *blob.Object) { o.Ref.Digest[0] ^= 1 },
			wantErr:       true,
			wantKind:      pb.ErrorKind_ERROR_KIND_OBJECT_UNAVAILABLE,
			wantPermanent: true,
			wantGets:      1,
			wantCloses:    1,
		},
		{
			name:          "Error: a returned size that is negative",
			content:       small,
			object:        func(o *blob.Object) { o.Ref.Size = -1 },
			wantErr:       true,
			wantKind:      pb.ErrorKind_ERROR_KIND_OBJECT_UNAVAILABLE,
			wantPermanent: true,
			wantGets:      1,
			wantCloses:    1,
		},
		{
			name:       "Error: a body that ends before its size",
			content:    small,
			steps:      []step{{data: small[:200], err: io.EOF}},
			wantErr:    true,
			wantKind:   pb.ErrorKind_ERROR_KIND_OBJECT_UNAVAILABLE,
			wantWarn:   true,
			wantGets:   1,
			wantReads:  1,
			wantCloses: 1,
			wantStaged: small[:200],
		},
		{
			name:          "Error: one byte past the size with io.EOF",
			content:       small,
			steps:         []step{{data: slices.Concat(small, []byte("x")), err: io.EOF}},
			wantErr:       true,
			wantKind:      pb.ErrorKind_ERROR_KIND_OBJECT_UNAVAILABLE,
			wantPermanent: true,
			wantGets:      1,
			wantReads:     1,
			wantCloses:    1,
		},
		{
			name:          "Error: one byte past the size on a read after the last bytes",
			content:       small,
			steps:         slices.Concat(split(small), []step{{data: []byte("x")}}),
			wantErr:       true,
			wantKind:      pb.ErrorKind_ERROR_KIND_OBJECT_UNAVAILABLE,
			wantPermanent: true,
			wantGets:      1,
			wantReads:     2,
			wantCloses:    1,
			wantStaged:    small,
		},
		{
			// The all-zero digest is fetched as a digest, not refused as a missing one, and newEntry's seal then finds
			// that the staged bytes have another SHA-256, which leaves the sealed File with the caller.
			name:          "Error: the all-zero digest, which the staged bytes do not have",
			content:       small,
			steps:         []step{{data: small, err: io.EOF}},
			change:        func(a *fetchArgs) { a.Key = model.NewObjectKey(location, model.Digest{}) },
			object:        func(o *blob.Object) { o.Ref.Digest = model.Digest{} },
			wantErr:       true,
			wantKind:      pb.ErrorKind_ERROR_KIND_OBJECT_UNAVAILABLE,
			wantPermanent: true,
			wantGets:      1,
			wantReads:     1,
			wantCloses:    1,
			wantStaged:    small,
			wantSealed:    true,
		},
		{
			name:       "Error: the last bytes with a wrapped io.EOF",
			content:    small,
			steps:      []step{{data: small, err: fmt.Errorf("transport: %w", io.EOF)}},
			wantErr:    true,
			wantKind:   pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE,
			wantWarn:   true,
			wantCauses: []error{io.EOF},
			wantGets:   1,
			wantReads:  1,
			wantCloses: 1,
		},
		{
			// The read's failure wins over the extra byte that comes with it.
			name:       "Error: one byte past the size with a joined io.EOF",
			content:    small,
			steps:      slices.Concat(split(small), []step{{data: []byte("x"), err: errors.Join(io.EOF, readFault)}}),
			wantErr:    true,
			wantKind:   pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE,
			wantWarn:   true,
			wantCauses: []error{io.EOF, readFault},
			wantGets:   1,
			wantReads:  2,
			wantCloses: 1,
			wantStaged: small,
		},
		{
			name:       "Error: 100 consecutive empty reads",
			content:    small,
			steps:      slices.Concat([]step{{data: small[:1]}}, empties(100)),
			wantErr:    true,
			wantKind:   pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE,
			wantWarn:   true,
			wantCauses: []error{io.ErrNoProgress},
			wantGets:   1,
			wantReads:  101,
			wantCloses: 1,
			wantStaged: small[:1],
		},
		{
			name:       "Error: a read count past the scratch buffer",
			content:    small,
			steps:      []step{{forged: true, count: fetchChunk + 1}},
			wantErr:    true,
			wantKind:   pb.ErrorKind_ERROR_KIND_INTERNAL,
			wantGets:   1,
			wantReads:  1,
			wantCloses: 1,
		},
		{
			name:       "Error: a negative read count",
			content:    small,
			steps:      []step{{data: small, forged: true, count: -1}},
			wantErr:    true,
			wantKind:   pb.ErrorKind_ERROR_KIND_INTERNAL,
			wantGets:   1,
			wantReads:  1,
			wantCloses: 1,
		},
		{
			// The File's ceiling refuses the read that would exceed it whole, so the bytes before it stay staged.
			name:          "Error: an object one byte larger than the File's ceiling",
			content:       huge,
			steps:         slices.Concat(split(huge), eof),
			wantErr:       true,
			wantKind:      pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED,
			wantPermanent: true,
			wantGets:      1,
			wantReads:     4,
			wantCloses:    1,
			wantStaged:    huge[:fetchCeiling],
		},
		{
			// A canceled read neither appends its bytes nor ends the body with its io.EOF.
			name:       "Error: a cancellation during the read of the last bytes with io.EOF",
			content:    small,
			steps:      []step{{data: small, err: io.EOF, cancel: true}},
			wantErr:    true,
			wantKind:   pb.ErrorKind_ERROR_KIND_CANCELED,
			wantCauses: []error{context.Canceled},
			wantGets:   1,
			wantReads:  1,
			wantCloses: 1,
		},
		{
			// The read's own failure wins over the cancellation that happened meanwhile.
			name:       "Error: a cancellation during a read that fails",
			content:    small,
			steps:      []step{{err: readFault, cancel: true}},
			wantErr:    true,
			wantKind:   pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE,
			wantWarn:   true,
			wantCauses: []error{readFault},
			wantGets:   1,
			wantReads:  1,
			wantCloses: 1,
		},
		{
			// newEntry's seal refuses the done context before it seals, so the File stays unsealed with the caller.
			name:        "Error: a cancellation during the body's Close",
			content:     small,
			steps:       []step{{data: small, err: io.EOF}},
			cancelClose: true,
			wantErr:     true,
			wantKind:    pb.ErrorKind_ERROR_KIND_CANCELED,
			wantCauses:  []error{context.Canceled},
			wantGets:    1,
			wantReads:   1,
			wantCloses:  1,
			wantStaged:  small,
		},
		{
			// A failed Close keeps newEntry from sealing or taking the File, which stays unsealed with the caller.
			name:       "Error: a failed Close of a whole body",
			content:    small,
			steps:      []step{{data: small, err: io.EOF}},
			closeErr:   closeFault,
			wantErr:    true,
			wantKind:   pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE,
			wantWarn:   true,
			wantCauses: []error{closeFault},
			wantGets:   1,
			wantReads:  1,
			wantCloses: 1,
			wantStaged: small,
		},
		{
			// Only the clean prefix belongs in staging. The read's failure chooses the kind and permanence;
			// the separate Close failure must remain visible even though neither failure sealed the File.
			name:          "Error: final bytes with a classified read failure and a failed Close",
			content:       small,
			steps:         []step{{data: small[:200]}, {data: small[200:], err: corrupt}},
			closeErr:      closeFault,
			wantErr:       true,
			wantKind:      pb.ErrorKind_ERROR_KIND_OBJECT_UNAVAILABLE,
			wantPermanent: true,
			wantCauses:    []error{readFault, closeFault},
			wantGets:      1,
			wantReads:     2,
			wantCloses:    1,
			wantStaged:    small[:200],
		},
	}
	for _, test := range tests {
		dir := scratch(t)
		l, f := fetchFile(t, dir)
		ctx, cancel := context.WithCancel(t.Context())
		body := &fakeBody{steps: test.steps, closeErr: test.closeErr, cancel: cancel, cancelClose: test.cancelClose}
		store := &fakeStore{object: blob.Object{Body: body, Ref: refTo(test.content)}, err: test.getErr}
		if test.object != nil {
			test.object(&store.object)
		}
		if test.cancelGet {
			store.cancel = cancel
		}
		a := fetchArgs{Store: store, Key: model.NewObjectKey(location, sha256.Sum256(test.content)), File: f, Handles: 1}
		if test.change != nil {
			test.change(&a)
		}
		if test.canceled {
			cancel()
		}

		e, err := fetch(ctx, a)
		cancel()
		if (err != nil) != test.wantErr || (e == nil) != test.wantErr {
			t.Errorf("TestFetch(%s): got an entry == %t, err == %v, wantErr == %t", test.name, e != nil, err, test.wantErr)
		}
		// errors.ToStatus chooses the gRPC code by this kind, so that bytes that are not the key's cross as DataLoss
		// and a missing object as NotFound rather than as unavailability, and a retry loop stops on a permanent
		// error, which a short body, an unavailable Store and a done context are not.
		kind, permanent := errors.Details(err).GetKind(), errors.Is(err, errors.ErrPermanent)
		if kind != test.wantKind || permanent != test.wantPermanent {
			t.Errorf("TestFetch(%s): got kind %v permanent %t, want %v permanent %t",
				test.name, kind, permanent, test.wantKind, test.wantPermanent)
		}
		// Error.Log logs an error at its LogLevel, so a retryable failure that fetch classifies must log as a warning,
		// not as the default error level that a permanent, internal or canceled one keeps, while an error that the
		// Store or staging already classified keeps its own level. The first classified Error in the tree is the one
		// that fetch created or kept for the first failure.
		if test.wantErr {
			want := errors.LevelError
			if test.wantWarn {
				want = errors.LevelWarn
			}
			if first, ok := errors.AsType[errors.Error](err); !ok || first.LogLevel != want {
				t.Errorf("TestFetch(%s): got a classified error == %t at log level %v, want one at %v",
					test.name, ok, first.LogLevel, want)
			}
		}
		// A caller that branches with errors.Is, as on context.Canceled or io.ErrNoProgress, needs the failure's own
		// cause, and a failed Close must stay visible beside an earlier failure, since it shows that the body's
		// resources may not have been released.
		for _, cause := range test.wantCauses {
			if !errors.Is(err, cause) {
				t.Errorf("TestFetch(%s): got err %v, want it to keep %v", test.name, err, cause)
			}
		}
		if store.gets != test.wantGets || body.reads != test.wantReads || body.closes != test.wantCloses {
			t.Errorf("TestFetch(%s): got %d Gets, %d reads and %d Closes, want %d, %d and %d",
				test.name, store.gets, body.reads, body.closes, test.wantGets, test.wantReads, test.wantCloses)
		}
		// Get must receive the caller's own context, neither derived nor detached, and the key's location exactly.
		if store.gets > 0 && (store.ctx != ctx || store.location != location) {
			t.Errorf("TestFetch(%s): Get got location %q and the caller's context == %t, want %q and true",
				test.name, store.location, store.ctx == ctx, location)
		}
		if body.misfits != 0 {
			t.Errorf("TestFetch(%s): %d reads were not into one reused buffer of %d bytes that fits their data",
				test.name, body.misfits, fetchChunk)
		}

		// The caller's copy only observes the seal here: a sealed File refuses a Write of no bytes before the file, so
		// the probe changes nothing that an entry owns, and an unsealed File appends nothing.
		isSealed, probeErr := sealed(t.Context(), f)
		if probeErr != nil {
			t.Errorf("TestFetch(%s): probing the caller's copy of the File: %v", test.name, probeErr)
		}
		// Whatever fetch returned, the File's whole ceiling stays reserved until its owner's cleanup succeeds.
		if err := unreserved(t.Context(), l, fetchRoom-fetchCeiling); err != nil {
			t.Errorf("TestFetch(%s): before cleanup: %v", test.name, err)
		}
		if e != nil {
			if want := model.NewObjectKey(location, sha256.Sum256(test.content)); e.key != want || e.size != int64(len(test.content)) {
				t.Errorf("TestFetch(%s): got key %v and size %d, want %v and %d", test.name, e.key, e.size, want, len(test.content))
			}
			if !isSealed {
				t.Errorf("TestFetch(%s): the entry's File is not sealed", test.name)
			}
			if got, err := stages(dir); err != nil || !slices.Equal(got, []string{string(test.content)}) {
				t.Errorf("TestFetch(%s): before eviction got staging files of %d bytes (%v), want one of %d bytes",
					test.name, lengths(got), err, len(test.content))
			}
			// A handle reads the entry's bytes, and its Close after the eviction cleans the File up.
			h, err := e.acquire(t.Context())
			if err != nil {
				err = errors.Join(err, e.evict(t.Context()))
			} else {
				err = errors.Join(readable(h, test.content), e.evict(t.Context()), h.Close())
			}
			if err != nil {
				t.Errorf("TestFetch(%s): reading, evicting and closing the entry: %v", test.name, err)
			}
		} else {
			if isSealed != test.wantSealed {
				t.Errorf("TestFetch(%s): got the caller's File sealed == %t, want %t", test.name, isSealed, test.wantSealed)
			}
			if got, err := stages(dir); err != nil || !slices.Equal(got, []string{string(test.wantStaged)}) {
				t.Errorf("TestFetch(%s): got staging files of %d bytes (%v), want one of %d bytes",
					test.name, lengths(got), err, len(test.wantStaged))
			}
			if err := f.Close(t.Context()); err != nil {
				t.Errorf("TestFetch(%s): the caller's Close: %v", test.name, err)
			}
		}
		if got, err := stages(dir); err != nil || len(got) != 0 {
			t.Errorf("TestFetch(%s): after cleanup got staging files of %d bytes (%v), want none", test.name, lengths(got), err)
		}
		if err := unreserved(t.Context(), l, fetchRoom); err != nil {
			t.Errorf("TestFetch(%s): after cleanup: %v", test.name, err)
		}
	}
}

// lengths returns the length of each of contents, in order, so that a failure reports staged files of up to
// fetchCeiling bytes by their sizes rather than by their bytes.
func lengths(contents []string) []int {
	n := make([]int, 0, len(contents))
	for _, c := range contents {
		n = append(n, len(c))
	}
	return n
}
