package blob

import (
	"fmt"
	"net/http"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"

	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
)

// localObjectAbsent identifies a missing key in the local client's already-open namespace, not a missing store.
var localObjectAbsent = errors.New("local object not found")

// MissingObject reports whether err is a direct storage NotFound for an individual object: an Azure 404
// with the BlobNotFound code, or a local client's negative key lookup. It rejects container errors, generic
// NotFound errors and compound failures. This is an observation, not proof that a pending create cannot land.
func MissingObject(err error) bool {
	rejection, ok := err.(errors.Error)
	if !ok || rejection.Category != errors.CatStorage || rejection.Type != errors.TypeNotFound {
		return false
	}
	cause := rejection.Msg
	if response, ok := cause.(*ResponseError); ok {
		return response != nil && response.StatusCode == http.StatusNotFound && response.Code == "BlobNotFound"
	}
	return cause == localObjectAbsent
}

// ConditionNotMet reports a direct Azure 412 ConditionNotMet rejection, not a lease conflict, generic precondition
// failure or compound error. It identifies the rejected condition only when the caller knows which condition it sent;
// it does not establish that the object exists or identify its current version.
func ConditionNotMet(err error) bool {
	rejection, ok := err.(errors.Error)
	if !ok || rejection.Category != errors.CatStorage || rejection.Type != errors.TypePreconditionFailed {
		return false
	}
	r, ok := rejection.Msg.(*ResponseError)
	return ok && r != nil && r.StatusCode == http.StatusPreconditionFailed && r.Code == "ConditionNotMet"
}

// ResponseError is an Azure Blob service response that refused or failed a request. Errors from this package wrap
// it whenever the service answered, so errors.As recovers the HTTP status, Azure error code and request ID.
type ResponseError struct {
	// StatusCode is the HTTP status code of the response.
	StatusCode int
	// Code is the single x-ms-error-code value, or the SDK's error code when the header is absent. A repeated
	// or empty field supplies no code, even when the SDK selected one from a header or body.
	Code string
	// RequestID is the x-ms-request-id header that identifies the request to Azure; empty when absent or ambiguous.
	RequestID string
}

// Error describes the response without request details such as blob names or credentials.
func (e *ResponseError) Error() string {
	return fmt.Sprintf("azure blob service responded with HTTP %d, error code %q, request ID %q", e.StatusCode, e.Code,
		e.RequestID)
}

// kind is how an uncertain outcome of a request is classified.
type kind uint8

const (
	// kindRead requests change no blob: Get Blob, List Blobs and Put Block, whose block is never committed by itself.
	kindRead kind = iota
	// kindWrite requests may change a blob: Put Blob, Put Block List and Delete Blob.
	kindWrite
	// kindAcquire requests may grant a lease.
	kindAcquire
	// kindLease requests renew or release a lease.
	kindLease
)

// failure classifies a failed request and closes its response body. unapplied reports that the request certainly had
// no effect: it never left this process, or Azure refused it with a definite 4xx answer. A response the transport
// returned together with an error is no such answer: a request that may change a blob or lease is classified as if no
// response arrived. An uncertain write is IndeterminateCommit and an uncertain acquisition AmbiguousAcquisition, even
// when cancellation caused the uncertainty or a transport already classified its error; that error stays in the chain.
// When the SDK returns the context's error in place of the try's own error, both are causes. A failure to close the
// body is kept beside the classified failure.
func failure(ctx context.Context, k kind, ex *exchange, err error) (classified error, unapplied bool) {
	cleanup := ex.closeBody()
	classified, unapplied = outcome(ctx, k, ex, err)
	return withCleanup(classified, cleanup), unapplied
}

// outcome classifies a failed request for failure. It replaces the cause with the response only when err is
// the SDK's own rejection of the response this exchange received. It ignores a response the transport discarded,
// except for a read, which changes nothing and keeps the classification of that response's status.
func outcome(ctx context.Context, k kind, ex *exchange, err error) (classified error, unapplied bool) {
	if u, ok := errors.AsType[unsent](err); ok {
		return u.err, true
	}
	cause := err
	// The SDK's retry policy returns the bare context error, dropping the try's own error, once the context ends.
	if (err == context.Canceled || err == context.DeadlineExceeded) && ex.err != nil && ex.err != err {
		cause = errors.Join(ex.err, err)
	}
	status := ex.status()
	if ex.discarded && k != kindRead {
		status = 0
	}
	code, supplied := ex.header("x-ms-error-code")
	requestID := ex.requestID()
	if re, ok := err.(*azcore.ResponseError); ok && re != nil && ex.err == nil && ex.resp != nil && re.RawResponse == ex.resp && re.StatusCode == status {
		cause = nil
		if !supplied {
			code = re.ErrorCode
		}
	}
	if status != 0 {
		response := &ResponseError{StatusCode: status, Code: code, RequestID: requestID}
		if cause == nil {
			cause = response
		} else {
			cause = errors.Join(response, cause)
		}
	}
	if status >= 400 && status < 500 && status != http.StatusRequestTimeout {
		return rejection(ctx, status, code, cause), true
	}
	if !ex.timing.Dispatched {
		if ce, ok := contextError(ctx, cause); ok {
			return ce, true
		}
		if !ex.started.Load() {
			return classify(ctx, errors.CatInternal, errors.TypeInternal, cause), true
		}
		return classify(ctx, errors.CatResource, errors.TypeTemporaryUnavailable, cause), true
	}
	switch k {
	case kindWrite:
		return classify(ctx, errors.CatConflict, errors.TypeIndeterminateCommit, cause), false
	case kindAcquire:
		return classify(ctx, errors.CatConflict, errors.TypeAmbiguousAcquisition, cause), false
	}
	if ce, ok := contextError(ctx, cause); ok {
		return ce, false
	}
	if status >= 200 && status < 300 {
		return classify(ctx, errors.CatInternal, errors.TypeInternal, cause), false
	}
	return classify(ctx, errors.CatResource, errors.TypeTemporaryUnavailable, cause), false
}

// rejection classifies a definite 4xx answer, which never settles a transaction outcome by itself.
func rejection(ctx context.Context, status int, code string, cause error) error {
	switch {
	case status == http.StatusNotFound:
		return errors.E(ctx, errors.CatStorage, errors.TypeNotFound, cause)
	case status == http.StatusConflict || status == http.StatusPreconditionFailed:
		return errors.E(ctx, errors.CatStorage, errors.TypePreconditionFailed, cause)
	case status == http.StatusUnauthorized || status == http.StatusForbidden && code == "AuthenticationFailed":
		return errors.E(ctx, errors.CatAuthentication, errors.TypeUnauthenticated, errors.Join(cause, errors.ErrPermanent))
	case status == http.StatusForbidden:
		return errors.ErrUnauthorized(ctx, cause)
	case status == http.StatusTooManyRequests:
		return errors.E(ctx, errors.CatResource, errors.TypeTemporaryUnavailable, cause)
	}
	return errors.ErrInvalidArgument(ctx, cause)
}

// withCleanup returns the classified failure err with cleanup, a failure to release the request's resources, joined
// beside it. cleanup is wrapped in its own branch, so a permanent marker in it does not make err permanent; errors.Is
// and errors.As still find it.
func withCleanup(err, cleanup error) error {
	if cleanup == nil {
		return err
	}
	return errors.Join(err, fmt.Errorf("closing the Azure Blob response: %w", cleanup))
}

// contextError classifies err as a cancellation or deadline when either caused it or ended ctx, keeping the context
// sentinel in the chain.
func contextError(ctx context.Context, err error) (error, bool) {
	if !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
		if ctx.Err() == nil {
			return nil, false
		}
		err = errors.Join(err, ctx.Err())
	}
	if errors.Is(err, context.Canceled) {
		return classify(ctx, errors.CatRequest, errors.TypeCanceled, err), true
	}
	return classify(ctx, errors.CatRequest, errors.TypeDeadlineExceeded, err), true
}

// alive returns ctx's cancellation or deadline as a classified error, or nil while ctx is live.
func alive(ctx context.Context) error {
	if ctx.Err() == nil {
		return nil
	}
	ce, _ := contextError(ctx, nil)
	return ce
}

// classify returns cause classified with category c and type t. errors.E returns an error that is already an
// errors.Error unchanged, which would let a transport, token source or reader decide this package's outcome; such a
// cause is wrapped instead, so the classification is always c and t while errors.Is and errors.As still find the
// cause and its markers.
func classify(ctx context.Context, c errors.Category, t errors.Type, cause error) error {
	if _, ok := cause.(errors.Error); ok {
		cause = errors.Join(cause)
	}
	return errors.E(ctx, c, t, cause)
}

// protocol is an Azure response that violates the Blob REST contract.
func protocol(ctx context.Context, what string) error {
	return errors.E(ctx, errors.CatInternal, errors.TypeInternal, errors.New("Azure Blob response "+what))
}

// corrupt is a stored blob or its metadata that this adapter cannot have written.
func corrupt(ctx context.Context, err error) error {
	return errors.E(ctx, errors.CatStorage, errors.TypeCorruptMetadata, errors.Join(err, errors.ErrPermanent))
}
