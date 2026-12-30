package catalog

import (
	"crypto/sha256"
	"fmt"
	"io"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// TestOutcomeIdentitySource refuses a checked identity supplied for another transaction or catalog path
// without consulting the attempt intent. Such a caller mismatch cannot establish any terminal outcome.
func TestOutcomeIdentitySource(t *testing.T) {
	t.Parallel()
	tx := model.TransactionID(strings.Repeat("a", 64))
	other := strings.Repeat("b", 64)
	s := chainVerifier{layout: newLayout(hpScope)}
	s.getBlob = func(context.Context, string) (blob.Object, error) {
		t.Fatal("unexpected intent GET for mismatched identity")
		return blob.Object{}, nil
	}
	loc := s.layout.location(identityName(tx))
	a := &storage.AttemptStatus{AttemptId: 1, Execution: &storage.AttemptExecution{Intent: &storage.Ref{
		Location: s.layout.location(intentName(tx, 1)), Sha256: other,
	}}}
	tests := []struct{ name, transaction, location string }{
		{"Error: correct location but identity for another transaction", other, loc},
		{"Error: correct transaction but identity from another location", string(tx), loc + ".other"},
	}
	for _, test := range tests {
		id := storedIdentity{record: &storage.IdentityRecord{TransactionId: test.transaction}, ref: model.ObjectRef{Location: test.location}}
		intent, err := s.ocIdentityIntent(t.Context(), status{tx: tx}, a, id)
		if intent != nil || kindOf(err) != errors.TypeCorruptMetadata || !errors.Is(err, errors.ErrPermanent) {
			t.Errorf("%s: got intent %v, err %v; want permanent corruption", test.name, intent, err)
		}
	}
}

// metadataFaultBody counts Close calls, optionally cancels the caller and reports the supplied cleanup error.
type metadataFaultBody struct {
	io.Reader
	closed int
	fault  error
	cancel context.CancelFunc
}

// Close records the attempt and runs the optional cancellation even when cleanup fails.
func (b *metadataFaultBody) Close() error {
	b.closed++
	if b.cancel != nil {
		b.cancel()
	}
	return b.fault
}

// TestMetadataReadFault checks the shared metadata reader's absence and body ownership contract. Callers branch
// on NotFound to resolve missing transactions and catalog roots, so neither version evidence nor a cleanup fault
// alongside a rejection can take that branch. Cancellation discards verified bytes or a direct absence observation.
func TestMetadataReadFault(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	closeFault := errors.New("failed response cleanup")
	missing := errors.E(ctx, errors.CatStorage, errors.TypeNotFound, &blob.ResponseError{StatusCode: 404, Code: "BlobNotFound"})
	container := errors.E(ctx, errors.CatStorage, errors.TypeNotFound, &blob.ResponseError{StatusCode: 404, Code: "ContainerNotFound"})
	secondary := errors.E(ctx, errors.CatResource, errors.TypeTemporaryUnavailable, errors.Join(closeFault, errors.ErrPermanent))
	compound := errors.Join(missing, secondary)
	permanent := errors.E(ctx, errors.CatStorage, errors.TypeNotFound, errors.Join(closeFault, errors.ErrPermanent))
	denied := errors.ErrUnauthorized(ctx, closeFault)
	tests := []struct {
		name      string
		getErr    error
		readErr   error
		body      bool
		badHash   bool
		version   bool
		fault     error
		endClose  bool
		endGet    bool
		want      errors.Type
		permanent bool
	}{
		{name: "Success: verified bytes with a clean close", body: true},
		{name: "Error: canceled during a clean close", body: true, endClose: true, want: errors.TypeCanceled},
		{name: "Error: the object is absent", getErr: missing, want: errors.TypeNotFound},
		{name: "Error: missing reply after cancellation is not an absence observation", getErr: missing, endGet: true, want: errors.TypeCanceled},
		{name: "Error: missing object with a returned version", getErr: missing, version: true, want: errors.TypeCorruptMetadata},
		{name: "Error: the container is absent", getErr: container, want: errors.TypeTemporaryUnavailable},
		{name: "Error: unqualified not found is not an object lookup", getErr: errors.E(ctx, errors.CatStorage, errors.TypeNotFound,
			errors.New("unqualified rejection")), want: errors.TypeTemporaryUnavailable},
		{name: "Error: 404 with failed HTTP cleanup", getErr: errors.Join(missing, closeFault), want: errors.TypeTemporaryUnavailable},
		{name: "Error: permanent cleanup does not stop retries after an inconclusive GET", getErr: compound, want: errors.TypeTemporaryUnavailable},
		{name: "Error: permanent unqualified GET refusal stays permanent", getErr: permanent, want: errors.TypeTemporaryUnavailable, permanent: true},
		{name: "Error: a body read's secondary cleanup does not stop retries", body: true, readErr: compound, want: errors.TypeTemporaryUnavailable},
		{name: "Error: canceled body read with secondary permanent cleanup", body: true, readErr: errors.Join(compound, context.Canceled), want: errors.TypeCanceled},
		{name: "Error: body deadline with secondary permanent cleanup", body: true, readErr: errors.Join(compound, context.DeadlineExceeded), want: errors.TypeDeadlineExceeded},
		{name: "Error: raw body failure with permanent cleanup", body: true, readErr: errors.Join(io.ErrUnexpectedEOF, fmt.Errorf("cleanup: %w", errors.ErrPermanent)), want: errors.TypeTemporaryUnavailable},
		{name: "Error: classified cleanup cannot turn a truncated body into an internal failure", body: true, readErr: errors.Join(io.ErrUnexpectedEOF, secondary), want: errors.TypeTemporaryUnavailable},
		{name: "Error: explicit internal reader failure remains internal", body: true, readErr: errors.E(ctx, errors.CatInternal, errors.TypeInternal, io.ErrUnexpectedEOF), want: errors.TypeInternal},
		{name: "Error: permanently refused body lookup", body: true, readErr: permanent, want: errors.TypeTemporaryUnavailable, permanent: true},
		{name: "Error: pointer to an authorization refusal is not an unavailable body", body: true, readErr: &denied, want: errors.TypeUnauthorized, permanent: true},
		{name: "Error: 404 with body and failed cleanup", getErr: missing, body: true, fault: closeFault, want: errors.TypeCorruptMetadata},
		{name: "Error: missing container with body and failed cleanup", getErr: container, body: true, fault: closeFault, want: errors.TypeCorruptMetadata},
		{name: "Error: no body on successful GET", want: errors.TypeCorruptMetadata},
		{name: "Error: successful GET with not found during body read", body: true, readErr: missing, want: errors.TypeTemporaryUnavailable},
		{name: "Error: container not found during body read and failed close", body: true, readErr: container, fault: closeFault, want: errors.TypeTemporaryUnavailable},
		{name: "Error: corrupt bytes and failed close", body: true, badHash: true, fault: closeFault, want: errors.TypeCorruptMetadata},
		{name: "Error: verified bytes with failed close", body: true, fault: closeFault, want: errors.TypeTemporaryUnavailable},
	}
	for _, test := range tests {
		readCtx, cancel := context.WithCancel(ctx)
		body := &metadataFaultBody{fault: test.fault}
		if test.endClose {
			body.cancel = cancel
		}
		if test.getErr == nil {
			body.Reader = strings.NewReader("x")
		}
		if test.readErr != nil {
			body.Reader = iotest.ErrReader(test.readErr)
		}
		s := chainVerifier{layout: newLayout(Scope{Account: "iceflowacct", Container: "iceflow"})}
		s.getBlob = func(_ context.Context, loc string) (blob.Object, error) {
			if test.endGet {
				cancel()
			}
			o := blob.Object{Ref: model.ObjectRef{Location: loc}}
			if test.getErr == nil || test.version {
				o.Ref.Size, o.Ref.Digest = 1, sha256.Sum256([]byte("x"))
			}
			if test.body {
				o.Body = body
			}
			if test.badHash {
				o.Ref.Digest = model.Digest{}
			}
			return o, test.getErr
		}
		got, err := s.get(readCtx, currentName, 1)
		cancel()
		if test.want == 0 {
			if err != nil || string(got.data) != "x" {
				t.Fatalf("%s: bytes %q, error %v", test.name, got.data, err)
			}
		} else if err == nil || kindOf(err) != test.want || got.data != nil || got.ref.Location != "" {
			t.Fatalf("%s: reference %+v, bytes %q, error %v", test.name, got.ref, got.data, err)
		}
		if (test.body && body.closed != 1) || (test.endClose && !errors.Is(err, context.Canceled)) ||
			(test.endGet && (!errors.Is(err, context.Canceled) || !errors.Is(err, test.getErr))) ||
			((test.fault != nil || errors.Is(test.getErr, closeFault)) && !errors.Is(err, closeFault)) {
			t.Errorf("%s: closes %d, error %v", test.name, body.closed, err)
		}
		if test.want != errors.TypeCorruptMetadata && errors.Details(err).GetPermanent() != test.permanent {
			t.Errorf("%s: wrong retry classification for %v", test.name, err)
		}
		for _, cause := range []error{closeFault, io.ErrUnexpectedEOF, context.Canceled, context.DeadlineExceeded} {
			if errors.Is(test.readErr, cause) && !errors.Is(err, cause) {
				t.Errorf("%s: body read lost %v: %v", test.name, cause, err)
			}
		}
	}
}
