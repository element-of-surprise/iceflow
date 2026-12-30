package catalog

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"io"
	"runtime"
	"testing"
	"time"

	"github.com/gostdlib/base/values/sizes"

	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// TestSectionLive checks how a section reports its end: its own spent budget, on the injected clock or by its
// context's deadline cause, is retryable unavailability, and the caller's own end keeps its cancellation or deadline.
func TestSectionLive(t *testing.T) {
	t.Parallel()

	start := time.Date(2026, 10, 25, 12, 0, 0, 0, time.UTC)
	tests := []struct {
		name string
		// elapsed is the injected clock's advance past the section's start; the stop is 10s after it.
		elapsed time.Duration
		// ctx returns the section context from the caller's.
		ctx      func(context.Context) (context.Context, context.CancelFunc)
		end      bool
		wantErr  bool
		wantType errors.Type
	}{
		{name: "live", elapsed: 10*time.Second - time.Nanosecond, ctx: bcLive},
		{
			name: "injected clock reaches the stop while the context is live", elapsed: 10 * time.Second, ctx: bcLive,
			wantErr: true, wantType: errors.TypeTemporaryUnavailable,
		},
		{
			name: "section deadline cause", ctx: func(ctx context.Context) (context.Context, context.CancelFunc) {
				return context.WithDeadlineCause(ctx, time.Now().Add(-time.Second), errSectionSpent)
			},
			end: true, wantErr: true, wantType: errors.TypeTemporaryUnavailable,
		},
		{
			name: "caller canceled", ctx: func(ctx context.Context) (context.Context, context.CancelFunc) {
				ctx, cancel := context.WithCancel(ctx)
				cancel()
				return context.WithDeadlineCause(ctx, time.Now().Add(time.Hour), errSectionSpent)
			},
			end: true, wantErr: true, wantType: errors.TypeCanceled,
		},
		{
			name: "caller deadline", ctx: func(ctx context.Context) (context.Context, context.CancelFunc) {
				ctx, outer := context.WithDeadline(ctx, time.Now().Add(-time.Second))
				ctx, inner := context.WithDeadlineCause(ctx, time.Now().Add(time.Hour), errSectionSpent)
				return ctx, func() { inner(); outer() }
			},
			end: true, wantErr: true, wantType: errors.TypeDeadlineExceeded,
		},
	}

	for _, test := range tests {
		ctx, cancel := test.ctx(t.Context())
		now := start.Add(test.elapsed)
		sec := &section{s: &Store{clock: clock{now: func() time.Time { return now }}}, ctx: ctx, cancel: cancel, stop: start.Add(10 * time.Second)}
		err := sec.live()
		checks := []struct {
			name string
			err  error
		}{{"live", err}}
		if test.end {
			checks = append(checks, struct {
				name string
				err  error
			}{"sectionEnd", sectionEnd(ctx)})
		}
		for _, c := range checks {
			switch {
			case c.err == nil && test.wantErr:
				t.Errorf("TestSectionLive(%s): %s got err == nil, want err != nil", test.name, c.name)
			case c.err != nil && !test.wantErr:
				t.Errorf("TestSectionLive(%s): %s got err == %v, want err == nil", test.name, c.name, c.err)
			case c.err != nil && kindOf(c.err) != test.wantType:
				t.Errorf("TestSectionLive(%s): %s got error type %v, want %v: %v", test.name, c.name, kindOf(c.err), test.wantType, c.err)
			case c.err != nil && errors.Details(c.err).GetPermanent():
				t.Errorf("TestSectionLive(%s): %s got a permanent error, want a retryable one: %v", test.name, c.name, c.err)
			}
		}
		cancel()
	}
}

func bcLive(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithDeadlineCause(ctx, time.Now().Add(time.Hour), errSectionSpent)
}

// bcCheckErr reports how err differs from the expected outcome: an error only when wantErr, of wantType, and
// permanent exactly when permanent.
func bcCheckErr(err error, wantErr bool, wantType errors.Type, permanent bool) string {
	switch {
	case err == nil && wantErr:
		return "got err == nil, want err != nil"
	case err != nil && !wantErr:
		return fmt.Sprintf("got err == %v, want err == nil", err)
	case err == nil:
		return ""
	case kindOf(err) != wantType:
		return fmt.Sprintf("got error type %v, want %v: %v", kindOf(err), wantType, err)
	case errors.Details(err).GetPermanent() != permanent:
		return fmt.Sprintf("got permanent == %v, want %v: %v", errors.Details(err).GetPermanent(), permanent, err)
	}
	return ""
}

// TestCleanupEnd checks how PublishOwnership classifies a release under its detached cleanup context, as it joins the
// release's error after any primary failure. errors.Details picks the joined error's kind, which errors.ToStatus
// sends: TemporaryUnavailable as Unavailable, which a caller retries, but Canceled or DeadlineExceeded as the caller's
// own end. A cleanup budget that ends the release while the caller lives is therefore retryable unavailability, the
// caller's own end stays its own, and every other error, the primary failure and an ambiguous write keep their
// classification.
func TestCleanupEnd(t *testing.T) {
	t.Parallel()

	live := func(ctx context.Context) (context.Context, context.CancelFunc) { return context.WithCancel(ctx) }
	past := func(ctx context.Context) (context.Context, context.CancelFunc) {
		return context.WithDeadline(ctx, time.Now().Add(-time.Second))
	}
	spent := func(ctx context.Context) (context.Context, context.CancelFunc) {
		return context.WithDeadlineCause(context.WithoutCancel(ctx), time.Now().Add(-time.Second), errCleanupSpent)
	}
	uncaused := func(ctx context.Context) (context.Context, context.CancelFunc) {
		return past(context.WithoutCancel(ctx))
	}
	// ended is the cleanup's request failing as its context's end, as the Blob transport classifies it.
	ended := func(ctx context.Context) error {
		return errors.E(ctx, errors.CatRequest, errors.TypeDeadlineExceeded, ctx.Err())
	}
	ambiguous := func(ctx context.Context) error {
		return errors.E(ctx, errors.CatConflict, errors.TypeIndeterminateCommit, errors.New("the registry write may have applied"))
	}
	primary := func(ctx context.Context) error {
		return errors.E(ctx, errors.CatConflict, errors.TypePreconditionFailed, errors.Join(errors.New("the basis is not current"), errors.ErrPermanent))
	}
	tests := []struct {
		name string
		// caller returns the caller's context, and cleanup the detached cleanup context from it.
		caller, cleanup func(context.Context) (context.Context, context.CancelFunc)
		// err is the release's error under the cleanup context, and primary any failure joined ahead of it.
		err, primary func(context.Context) error
		wantErr      bool
		wantType     errors.Type
		permanent    bool
	}{
		{name: "Success: a release without an error", caller: live, cleanup: spent},
		{
			name: "Error: the cleanup budget's end while the caller lives is retryable unavailability", caller: live, cleanup: spent,
			err: ended, wantErr: true, wantType: errors.TypeTemporaryUnavailable,
		},
		{
			name: "Error: the cleanup budget's end after the caller was canceled is the caller's cancellation",
			caller: func(ctx context.Context) (context.Context, context.CancelFunc) {
				ctx, cancel := context.WithCancel(ctx)
				cancel()
				return ctx, cancel
			},
			cleanup: spent, err: ended, wantErr: true, wantType: errors.TypeCanceled,
		},
		{
			name: "Error: the cleanup budget's end after the caller's deadline is the caller's deadline", caller: past, cleanup: spent,
			err: ended, wantErr: true, wantType: errors.TypeDeadlineExceeded,
		},
		{
			name: "Error: a deadline without the cleanup budget's cause is unchanged", caller: live, cleanup: uncaused,
			err: ended, wantErr: true, wantType: errors.TypeDeadlineExceeded,
		},
		{
			name: "Error: a permanent deadline the release judged is unchanged", caller: live, cleanup: spent,
			err: func(ctx context.Context) error {
				return errors.E(ctx, errors.CatRequest, errors.TypeDeadlineExceeded, errors.Join(errors.New("the reservation expired"), errors.ErrPermanent))
			},
			wantErr: true, wantType: errors.TypeDeadlineExceeded, permanent: true,
		},
		{
			name: "Error: an ambiguous write stays IndeterminateCommit", caller: live, cleanup: spent,
			err: ambiguous, wantErr: true, wantType: errors.TypeIndeterminateCommit,
		},
		{
			name: "Error: a primary failure stays ahead of the cleanup budget's end", caller: live, cleanup: spent,
			err: ended, primary: primary, wantErr: true, wantType: errors.TypePreconditionFailed, permanent: true,
		},
		{
			name: "Error: an ambiguous write takes precedence over a primary failure", caller: live, cleanup: spent,
			err: ambiguous, primary: primary, wantErr: true, wantType: errors.TypeIndeterminateCommit,
		},
	}

	for _, test := range tests {
		ctx, cancel := test.caller(t.Context())
		cleanup, done := test.cleanup(ctx)
		var err, rerr error
		if test.primary != nil {
			err = test.primary(ctx)
		}
		if test.err != nil {
			rerr = test.err(cleanup)
		}
		if rerr = cleanupEnd(ctx, cleanup, rerr); rerr != nil {
			err = errors.Join(err, fmt.Errorf("releasing the reservation: %w", rerr))
		}
		if msg := bcCheckErr(err, test.wantErr, test.wantType, test.permanent); msg != "" {
			t.Errorf("TestCleanupEnd(%s): %s", test.name, msg)
		}
		done()
		cancel()
	}
}

// bcControl is a control client that answers catalog writes and reads from scripts, in order. A call past its
// script fails as an internal error; any other operation panics through the nil embedded client.
type bcControl struct {
	ControlClient
	writes       []error
	replyTag     blob.ETag
	errorTag     blob.ETag
	undispatched bool
	last         ControlWrite
	reads        []bcRead
	// sent and read count the writes and reads answered.
	sent, read int
}

// bcRead is one scripted read: the stored object's version and bytes, or err.
type bcRead struct {
	data []byte
	err  error
	tag  blob.ETag
}

// Write returns the next scripted result. Only success carries the reply tag unless errorTag scripts a contradiction.
func (c *bcControl) Write(ctx context.Context, w ControlWrite) (blob.WriteResult, error) {
	c.last = w
	if c.sent++; c.sent > len(c.writes) {
		return blob.WriteResult{}, errors.E(ctx, errors.CatInternal, errors.TypeInternal, errors.New("unscripted write"))
	}
	err := c.writes[c.sent-1]
	tag := c.replyTag
	if err != nil {
		tag = c.errorTag
	}
	return blob.WriteResult{ETag: tag, Timing: blob.Time{Dispatched: !c.undispatched}}, err
}

// Get answers with a body and reference for the next scripted read unless the script supplies an error.
func (c *bcControl) Get(ctx context.Context, location string) (blob.Object, error) {
	if c.read++; c.read > len(c.reads) {
		return blob.Object{}, errors.E(ctx, errors.CatInternal, errors.TypeInternal, errors.New("unscripted read"))
	}
	r := c.reads[c.read-1]
	if r.err != nil {
		return blob.Object{}, r.err
	}
	ref := model.ObjectRef{Location: location, Digest: sha256.Sum256(r.data), Size: int64(len(r.data))}
	return blob.Object{Body: io.NopCloser(bytes.NewReader(r.data)), ETag: r.tag, Ref: ref}, nil
}

// TestReplaceVersion checks the predecessor before dispatch and the successor evidence after a single send.
func TestReplaceVersion(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	const old, next blob.ETag = `"old"`, `"new"`
	data := []byte("next")
	refusal := errors.New("conditional write refused")
	rejected := errors.E(ctx, errors.CatStorage, errors.TypePreconditionFailed, refusal)
	tests := []struct {
		name                    string
		base, reply, read, want blob.ETag
		sends, reads            int
		ambiguous               bool
		other, undispatched     bool
		readErr, writeErr       error
		kind                    errors.Type
		errorTag                blob.ETag
	}{
		{name: "Success: acknowledged new version", base: old, reply: next, want: next, sends: 1},
		{name: "Error: missing basis must not turn replacement into creation", kind: errors.TypeCorruptMetadata},
		{name: "Error: weak basis is not a CAS condition", base: `W/"old"`, kind: errors.TypeCorruptMetadata},
		{name: "Success: unversioned acknowledgement resolved by fresh version", base: old, read: next, want: next, sends: 1, reads: 1},
		{name: "Error: repeated predecessor in acknowledgement and readback", base: old, reply: old, read: old, sends: 1, reads: 1, kind: errors.TypeIndeterminateCommit},
		{name: "Error: matching bytes at weak version do not resolve lost acknowledgement", base: old, ambiguous: true, read: `W/"new"`, sends: 1, reads: 1, kind: errors.TypeIndeterminateCommit},
		{name: "Success: lost reply resolved by matching readback", base: old, ambiguous: true, read: next, want: next, sends: 1, reads: 1},
		{name: "Success: weak acknowledgement requires independent readback", base: old, reply: `W/"new"`, read: next, want: next, sends: 1, reads: 1},
		{name: "Error: undispatched acknowledgement and different successor bytes", base: old, reply: next, undispatched: true, read: next, other: true, sends: 1, reads: 1, kind: errors.TypeIndeterminateCommit},
		{name: "Error: lost acknowledgement and different successor bytes", base: old, ambiguous: true, read: next, other: true, sends: 1, reads: 1, kind: errors.TypeIndeterminateCommit},
		{name: "Error: permanent readback fault is not a permanent commit outcome", base: old, ambiguous: true, readErr: corrupt(ctx, "damaged readback"), sends: 1, reads: 1, kind: errors.TypeIndeterminateCommit},
		{name: "Error: canceled readback does not resolve commit", base: old, ambiguous: true, readErr: context.Canceled, sends: 1, reads: 1, kind: errors.TypeIndeterminateCommit},
		{name: "Error: separate permanent send cleanup does not settle ambiguous publication", base: old, writeErr: errors.Join(indeterminate(ctx, errors.New("lost reply")), corrupt(ctx, "cleanup failed")), readErr: context.Canceled, sends: 1, reads: 1, kind: errors.TypeIndeterminateCommit},
		{name: "Error: definite rejection does not need readback", base: old, writeErr: errors.E(ctx, errors.CatStorage, errors.TypePreconditionFailed, errors.New("changed")), sends: 1, kind: errors.TypePreconditionFailed},
		{name: "Success: matching independent readback supplies the version, not the refused reply", base: old, errorTag: `"claimed"`, writeErr: rejected, read: next, want: next, sends: 1, reads: 1},
		{name: "Error: version beside a refusal does not establish that the write failed", base: old, errorTag: next, writeErr: rejected, read: old, other: true, sends: 1, reads: 1, kind: errors.TypeIndeterminateCommit},
	}
	for _, test := range tests {
		failure := test.writeErr
		if test.ambiguous {
			failure = indeterminate(ctx, errors.New("lost acknowledgement"))
		}
		observed := data
		if test.other {
			observed = []byte("other")
		}
		c := &bcControl{replyTag: test.reply, errorTag: test.errorTag, undispatched: test.undispatched, writes: []error{failure}, reads: []bcRead{{tag: test.read, data: observed, err: test.readErr}}}
		s := &Store{control: c, chainVerifier: newChainVerifier(MetadataArgs{Scope: Scope{Account: "bcaccount", Container: "bccontainer", Prefix: "bc"}, Get: c.Get})}
		lease := blob.LeaseID{1}
		tag, err := s.replace(ctx, currentName, data, test.base, lease, standalone)
		if c.sent != 0 && (c.last.Put.IfMatch != test.base || c.last.Put.IfNoneMatch || c.last.Put.LeaseID != lease) {
			t.Errorf("%s: wrong replacement conditions", test.name)
		}
		if test.readErr != nil && (!errors.Is(err, test.readErr) || ocPermanent(err)) {
			t.Errorf("%s: unresolved outcome lost read failure or became permanent: %v", test.name, err)
		}
		if test.errorTag != "" && test.kind != 0 && !errors.Is(err, refusal) {
			t.Errorf("%s: lost contradictory refusal: %v", test.name, err)
		}
		if tag != test.want || (err != nil) != (test.kind != 0) || err != nil && kindOf(err) != test.kind || c.sent != test.sends || c.read != test.reads {
			t.Errorf("%s: tag %q, err %v, sends %d, reads %d", test.name, tag, err, c.sent, c.read)
		}
	}
}

// TestCreateNew checks how createNew concludes from its conditional creates and the reads that resolve them. Stored
// bytes that are read back decide the outcome; a failed read after a create that certainly did not apply is the
// read's own failure; and every exit that leaves an earlier ambiguous send unresolved stays ambiguous. No exit resends
// more than once.
func TestCreateNew(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	data, other := []byte("immutable record"), []byte("another immutable record")
	rejected := errors.E(ctx, errors.CatStorage, errors.TypePreconditionFailed, errors.New("the blob already exists"))
	exists := errors.E(ctx, errors.CatStorage, errors.TypeAlreadyExists, errors.New("the blob already exists"))
	ambiguous := errors.E(ctx, errors.CatConflict, errors.TypeIndeterminateCommit, errors.New("the connection reset after the send"))
	missing := errors.E(ctx, errors.CatStorage, errors.TypeNotFound, &blob.ResponseError{StatusCode: 404, Code: "BlobNotFound"})
	down := errors.E(ctx, errors.CatResource, errors.TypeTemporaryUnavailable, errors.New("no connection was obtained"))
	canceled := errors.E(ctx, errors.CatRequest, errors.TypeCanceled, context.Canceled)
	damaged := errors.E(ctx, errors.CatStorage, errors.TypeCorruptMetadata, errors.Join(errors.New("the body does not have its SHA-256"), errors.ErrPermanent))

	tests := []struct {
		name       string
		writes     []error
		reads      []bcRead
		wantNew    bool
		wantErr    bool
		wantType   errors.Type
		permanent  bool
		wantExists bool
		badAck     bool
		errorTag   blob.ETag
	}{
		{name: "Success: an acknowledged create is new", writes: []error{nil}, wantNew: true},
		{name: "Success: matching readback after malformed acknowledgement does not prove a new create", badAck: true, writes: []error{nil}, reads: []bcRead{{data: data}}},
		{name: "Success: matching readback after a version and refusal does not establish authorship", errorTag: `"claimed"`, writes: []error{rejected}, reads: []bcRead{{data: data}}},
		{name: "Error: unavailable readback after malformed create acknowledgement stays uncertain", badAck: true, writes: []error{nil}, reads: []bcRead{{err: down}}, wantErr: true, wantType: errors.TypeIndeterminateCommit},
		{name: "Success: a rejected create of identical bytes is accepted", writes: []error{rejected}, reads: []bcRead{{data: data}}},
		{name: "Success: an ambiguous create read back with identical bytes is accepted", writes: []error{ambiguous}, reads: []bcRead{{data: data}}},
		{
			name:   "Success: an ambiguous create of an absent object is resent once and acknowledged",
			writes: []error{ambiguous, nil}, reads: []bcRead{{err: missing}}, wantNew: true,
		},
		{
			name:   "Error: a rejected create of other bytes is corruption",
			writes: []error{rejected}, reads: []bcRead{{data: other}},
			wantErr: true, wantType: errors.TypeCorruptMetadata, permanent: true, wantExists: true,
		},
		{
			name:   "Error: a rejected create whose stored bytes are damaged is corruption",
			writes: []error{rejected}, reads: []bcRead{{err: damaged}},
			wantErr: true, wantType: errors.TypeCorruptMetadata, permanent: true, wantExists: true,
		},
		{
			name:   "Error: an ambiguous then rejected create of other bytes is corruption",
			writes: []error{ambiguous, rejected}, reads: []bcRead{{err: missing}, {data: other}},
			wantErr: true, wantType: errors.TypeCorruptMetadata, permanent: true, wantExists: true,
		},
		{
			name:   "Error: a rejected create of an absent object is unresolved",
			writes: []error{rejected}, reads: []bcRead{{err: missing}},
			wantErr: true, wantType: errors.TypeIndeterminateCommit,
		},
		{
			name:   "Error: a rejected create whose read is unavailable is the read's unavailability",
			writes: []error{rejected}, reads: []bcRead{{err: down}},
			wantErr: true, wantType: errors.TypeTemporaryUnavailable,
		},
		{
			name:   "Error: an existing-object create whose read is unavailable is the read's unavailability",
			writes: []error{exists}, reads: []bcRead{{err: down}},
			wantErr: true, wantType: errors.TypeTemporaryUnavailable,
		},
		{
			name:   "Error: a rejected create whose read is canceled is the read's cancellation",
			writes: []error{rejected}, reads: []bcRead{{err: canceled}},
			wantErr: true, wantType: errors.TypeCanceled,
		},
		{
			name:   "Error: an ambiguous create whose read is unavailable is unresolved",
			writes: []error{ambiguous}, reads: []bcRead{{err: down}},
			wantErr: true, wantType: errors.TypeIndeterminateCommit,
		},
		{
			name:   "Error: an ambiguous create whose stored bytes are damaged is unresolved",
			writes: []error{ambiguous}, reads: []bcRead{{err: damaged}},
			wantErr: true, wantType: errors.TypeIndeterminateCommit,
		},
		{
			name:   "Error: an ambiguous then rejected create whose stored bytes are damaged is unresolved",
			writes: []error{ambiguous, rejected}, reads: []bcRead{{err: missing}, {err: damaged}},
			wantErr: true, wantType: errors.TypeIndeterminateCommit,
		},
		{
			name:   "Error: an ambiguous then rejected create whose read is unavailable is unresolved",
			writes: []error{ambiguous, rejected}, reads: []bcRead{{err: missing}, {err: down}},
			wantErr: true, wantType: errors.TypeIndeterminateCommit,
		},
		{
			name:   "Error: an ambiguous create whose resend is unavailable is unresolved",
			writes: []error{ambiguous, down}, reads: []bcRead{{err: missing}},
			wantErr: true, wantType: errors.TypeIndeterminateCommit,
		},
		{
			name:   "Error: an ambiguous create whose resend is canceled is unresolved",
			writes: []error{ambiguous, canceled}, reads: []bcRead{{err: missing}},
			wantErr: true, wantType: errors.TypeIndeterminateCommit,
		},
		{
			name:   "Error: an ambiguous resend of an absent object is unresolved",
			writes: []error{ambiguous, ambiguous}, reads: []bcRead{{err: missing}, {err: missing}},
			wantErr: true, wantType: errors.TypeIndeterminateCommit,
		},
		{
			name:    "Error: a create that is never sent is its failure",
			writes:  []error{down},
			wantErr: true, wantType: errors.TypeTemporaryUnavailable,
		},
	}

	for _, test := range tests {
		c := &bcControl{writes: test.writes, reads: test.reads, errorTag: test.errorTag}
		if !test.badAck {
			c.replyTag = `"created"`
		}
		s := &Store{control: c, chainVerifier: newChainVerifier(MetadataArgs{
			Scope: Scope{Account: "bcaccount", Container: "bccontainer", Prefix: "bc"}, Get: c.Get,
		})}
		ref, created, err := s.createNew(ctx, "control/record.pb", data, standalone)
		if msg := bcCheckErr(err, test.wantErr, test.wantType, test.permanent); msg != "" {
			t.Errorf("TestCreateNew(%s): %s", test.name, msg)
		}
		if got := errors.Is(err, errExists); got != test.wantExists {
			t.Errorf("TestCreateNew(%s): got errors.Is(err, errExists) == %v, want %v", test.name, got, test.wantExists)
		}
		want := model.ObjectRef{Location: s.layout.location("control/record.pb"), Digest: sha256.Sum256(data), Size: int64(len(data))}
		if test.wantErr {
			want = model.ObjectRef{}
		}
		if ref != want || created != test.wantNew {
			t.Errorf("TestCreateNew(%s): got (%v, %v), want (%v, %v)", test.name, ref, created, want, test.wantNew)
		}
		if c.sent != len(test.writes) || c.read != len(test.reads) {
			t.Errorf("TestCreateNew(%s): sent %d writes and %d reads, want %d and %d", test.name, c.sent, c.read, len(test.writes), len(test.reads))
		}
	}
}

// bcLocation is the location of the object TestReadBody reads.
const bcLocation = "az://bcaccount/bccontainer/bc/control/record.pb"

// bcBody is a Get body that answers each read from its next scripted step: up to len(p) of the step's bytes, and the
// step's error with its last bytes. Reading past the script fails.
type bcBody struct {
	steps []bcStep
}

// bcStep supplies bytes and an error, optionally misreporting the final read's byte count by delta.
type bcStep struct {
	data  []byte
	err   error
	delta int
}

// Read consumes one step, splitting its bytes across buffers when necessary.
func (b *bcBody) Read(p []byte) (int, error) {
	if len(b.steps) == 0 {
		return 0, errors.New("unscripted body read")
	}
	s := &b.steps[0]
	n := copy(p, s.data)
	if s.data = s.data[n:]; len(s.data) > 0 {
		return n, nil
	}
	err := s.err
	b.steps = b.steps[1:]
	return n + s.delta, err
}

// Close leaves the read script unchanged.
func (b *bcBody) Close() error { return nil }

// TestReadBody checks that readBody returns exactly the referenced bytes however the body splits them and reports its
// end, and that a body's own error wins over a size or digest mismatch, even when it comes with the last or an extra
// byte.
func TestReadBody(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	data := []byte("exactly the referenced bytes")
	ref := model.ObjectRef{Location: bcLocation, Digest: sha256.Sum256(data), Size: int64(len(data))}
	canceled := errors.E(ctx, errors.CatRequest, errors.TypeCanceled, context.Canceled)
	late := errors.E(ctx, errors.CatRequest, errors.TypeDeadlineExceeded, context.DeadlineExceeded)
	longer := func() []byte { return append(bytes.Clone(data), 'x') }
	emptyReads := func(n int) []bcStep { return make([]bcStep, n) }
	intermittent := append(emptyReads(maxEmptyReads-1), bcStep{data: data[:1]})
	intermittent = append(intermittent, emptyReads(maxEmptyReads-1)...)

	tests := []struct {
		name string
		// ref is the object's reference; the zero value is data's.
		ref model.ObjectRef
		// limit is the read's limit; zero is 64.
		limit     int64
		steps     []bcStep
		wantErr   bool
		wantType  errors.Type
		permanent bool
	}{
		{name: "Success: the last bytes come with EOF", steps: []bcStep{{data: data, err: io.EOF}}},
		{name: "Error: body overreports its last data read", steps: []bcStep{{data: data, delta: 1, err: io.EOF}}, wantErr: true, wantType: errors.TypeInternal},
		{name: "Error: negative count at final EOF", steps: []bcStep{{data: data}, {delta: -1, err: io.EOF}}, wantErr: true, wantType: errors.TypeInternal},
		{name: "Error: negative count without progress", steps: []bcStep{{delta: -1}}, wantErr: true, wantType: errors.TypeInternal},
		{name: "Error: final probe overreports with EOF", steps: []bcStep{{data: data}, {delta: 2, err: io.EOF}}, wantErr: true, wantType: errors.TypeInternal},
		{name: "Error: deadline takes precedence over overcount", steps: []bcStep{{data: data, delta: 1, err: late}}, wantErr: true, wantType: errors.TypeDeadlineExceeded},
		{name: "Error: bare cancellation takes precedence over negative count", steps: []bcStep{{delta: -1, err: context.Canceled}}, wantErr: true, wantType: errors.TypeCanceled},
		{name: "Error: bare deadline on final probe", steps: []bcStep{{data: data}, {err: context.DeadlineExceeded}}, wantErr: true, wantType: errors.TypeDeadlineExceeded},
		{name: "Success: progress resets the empty read allowance", steps: append(intermittent, bcStep{data: data[1:], err: io.EOF})},
		{name: "Success: final probe tolerates empty reads", steps: append(append([]bcStep{{data: data}}, emptyReads(maxEmptyReads-1)...), bcStep{err: io.EOF})},
		{name: "Error: stalled body", steps: append(emptyReads(maxEmptyReads), bcStep{data: data, err: io.EOF}), wantErr: true, wantType: errors.TypeTemporaryUnavailable},
		{name: "Error: stalled final probe", steps: append(append([]bcStep{{data: data}}, emptyReads(maxEmptyReads)...), bcStep{err: io.EOF}), wantErr: true, wantType: errors.TypeTemporaryUnavailable},
		{name: "Error: negative reference size", ref: model.ObjectRef{Location: bcLocation, Size: -1}, wantErr: true, wantType: errors.TypeCorruptMetadata, permanent: true},
		{name: "Success: EOF follows the last bytes", steps: []bcStep{{data: data}, {err: io.EOF}}},
		{name: "Success: the bytes come over several reads", steps: []bcStep{{data: data[:3]}, {data: data[3:9]}, {data: data[9:]}, {err: io.EOF}}},
		{name: "Success: a body exactly at the read's limit", limit: int64(len(data)), steps: []bcStep{{data: data}, {err: io.EOF}}},
		{
			name: "Success: an empty object", ref: model.ObjectRef{Location: bcLocation, Digest: sha256.Sum256(nil)},
			steps: []bcStep{{err: io.EOF}},
		},
		{
			name: "Error: a body error that comes with the last bytes is the body's", steps: []bcStep{{data: data, err: canceled}},
			wantErr: true, wantType: errors.TypeCanceled,
		},
		{
			name: "Error: a body error on the read after the last bytes is the body's", steps: []bcStep{{data: data}, {err: late}},
			wantErr: true, wantType: errors.TypeDeadlineExceeded,
		},
		{
			name: "Error: a body error that comes with an extra byte is the body's", steps: []bcStep{{data: data}, {data: []byte("x"), err: late}},
			wantErr: true, wantType: errors.TypeDeadlineExceeded,
		},
		{
			name: "Error: a body canceled midway keeps its cancellation", steps: []bcStep{{data: data[:4]}, {err: canceled}},
			wantErr: true, wantType: errors.TypeCanceled,
		},
		{
			name: "Error: an unclassified body error is unavailability", steps: []bcStep{{data: data[:4]}, {err: io.ErrUnexpectedEOF}},
			wantErr: true, wantType: errors.TypeTemporaryUnavailable,
		},
		{
			name: "Error: a body shorter than its size", steps: []bcStep{{data: data[:len(data)-1], err: io.EOF}},
			wantErr: true, wantType: errors.TypeCorruptMetadata, permanent: true,
		},
		{
			name: "Error: a body longer than its size", steps: []bcStep{{data: longer(), err: io.EOF}},
			wantErr: true, wantType: errors.TypeCorruptMetadata, permanent: true,
		},
		{
			name: "Error: a body with an extra byte after its size", steps: []bcStep{{data: data}, {data: []byte("x")}, {err: io.EOF}},
			wantErr: true, wantType: errors.TypeCorruptMetadata, permanent: true,
		},
		{
			name: "Error: a body with an extra byte past the read's limit", limit: int64(len(data)), steps: []bcStep{{data: longer(), err: io.EOF}},
			wantErr: true, wantType: errors.TypeCorruptMetadata, permanent: true,
		},
		{
			name: "Error: a body without its SHA-256", steps: []bcStep{{data: bytes.ToUpper(data), err: io.EOF}},
			wantErr: true, wantType: errors.TypeCorruptMetadata, permanent: true,
		},
		{
			name: "Error: a reference at another location", ref: model.ObjectRef{Location: bcLocation + ".other", Digest: ref.Digest, Size: ref.Size},
			steps: []bcStep{{data: data, err: io.EOF}}, wantErr: true, wantType: errors.TypeCorruptMetadata, permanent: true,
		},
		{
			name: "Error: a size over the read's limit", limit: int64(len(data)) - 1, steps: []bcStep{{data: data, err: io.EOF}},
			wantErr: true, wantType: errors.TypeCorruptMetadata, permanent: true,
		},
	}

	for _, test := range tests {
		r := ref
		if test.ref.Location != "" {
			r = test.ref
		}
		limit := test.limit
		if limit == 0 {
			limit = 64
		}
		got, err := readBody(ctx, blob.Object{Body: &bcBody{steps: test.steps}, Ref: r}, bcLocation, limit)
		if msg := bcCheckErr(err, test.wantErr, test.wantType, test.permanent); msg != "" {
			t.Errorf("TestReadBody(%s): %s", test.name, msg)
			continue
		}
		if err == nil && !bytes.Equal(got, data[:r.Size]) {
			t.Errorf("TestReadBody(%s): got %q, want %q", test.name, got, data[:r.Size])
		}
		if err != nil && got != nil {
			t.Errorf("TestReadBody(%s): failed read returned %d bytes", test.name, len(got))
		}
	}
}

// TestReadBodyAllocation checks that readBody allocates about one copy of a body, even when the body reports io.EOF
// only on the read after its last bytes. It is not parallel: it measures the bytes the whole process allocates.
func TestReadBodyAllocation(t *testing.T) {
	const size, reads = sizes.MiB, 4
	data := bytes.Repeat([]byte{0x5a}, size)
	ref := model.ObjectRef{Location: bcLocation, Digest: sha256.Sum256(data), Size: size}
	bodies := make([]bcBody, reads)
	for i := range bodies {
		bodies[i].steps = []bcStep{{data: data}, {err: io.EOF}}
	}
	ctx := t.Context()

	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	for i := range bodies {
		if _, err := readBody(ctx, blob.Object{Body: &bodies[i], Ref: ref}, bcLocation, size); err != nil {
			t.Fatalf("TestReadBodyAllocation: readBody: got err == %v, want err == nil", err)
		}
	}
	runtime.ReadMemStats(&after)
	if per := (after.TotalAlloc - before.TotalAlloc) / reads; per > size+size/4 {
		t.Errorf("TestReadBodyAllocation: readBody allocated %d bytes per read of a %d byte body, want at most %d", per, size, size+size/4)
	}
}
