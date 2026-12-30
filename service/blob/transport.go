package blob

import (
	"crypto/tls"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"strings"
	"sync/atomic"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	azpolicy "github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/Azure/azure-sdk-for-go/sdk/azidentity"
	"github.com/gostdlib/base/concurrency/sync"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/required"
)

// storageScope is the OAuth scope of Azure Storage data-plane requests.
const storageScope = "https://storage.azure.com/.default"

type exchangeKey struct{}

// exchange records the single physical HTTP exchange of one SDK request. A request without an exchange in its
// context, or a second send of the same exchange, is refused before it reaches the network.
type exchange struct {
	started atomic.Bool
	// connected is set when the default transport obtains a connection; until then nothing can have been written.
	connected atomic.Bool
	// gate, when set before the request is made, must permit the request at the time it is sent; a refusal is
	// returned unsent.
	gate func(time.Time) error

	// The admitted Do call writes timing, resp, discarded and body, and the token policy writes err; callers read them
	// only after the SDK call returns. timing is zero if the request never reached the transport.
	timing Time
	resp   *http.Response
	// discarded reports that the transport returned resp together with an error, which the http.RoundTripper contract
	// forbids. Do discards such a response, as the SDK would, so it is no evidence of how Azure answered; resp is kept
	// only so that its body is closed and a read can still be classified by its status.
	discarded bool
	// body wraps resp's original body. SDK policies may read, close and replace resp.Body; the exchange closes body.
	body *responseBody
	// err is the error the request's try returned to the token policy, before the SDK's retry policy may replace it
	// with the context's error.
	err error
}

// attach returns a context that carries a new exchange for one SDK request.
func attach(ctx context.Context) (context.Context, *exchange) {
	ex := &exchange{}
	return context.WithValue(ctx, exchangeKey{}, ex), ex
}

// status returns the HTTP status of the received response, or 0 when no response arrived.
func (e *exchange) status() int {
	if e.resp == nil {
		return 0
	}
	return e.resp.StatusCode
}

// header returns the single value of a response field and whether the field was supplied. A repeated field
// (even with identical values or differently cased map keys) is present but has no usable value.
func (e *exchange) header(name string) (string, bool) {
	if e.resp == nil {
		return "", false
	}
	var value string
	found := false
	for key, values := range e.resp.Header {
		if !strings.EqualFold(name, key) {
			continue
		}
		if found || len(values) != 1 {
			return "", true
		}
		value, found = values[0], true
	}
	return value, found
}

// closeBody closes the response's original body, if any, and returns the result of its first Close, whoever made
// it. The SDK may already have read, closed and replaced resp.Body, discarding that result, even for a response it
// accepted; when it reports an error it may instead leave the body unread and open. Failure paths use closeBody to
// retain cleanup errors; List also checks it before visiting a decoded page or accepting the end of the listing.
func (e *exchange) closeBody() error {
	if e.body == nil {
		return nil
	}
	return e.body.Close()
}

// responseBody is a response body that is closed at most once. Its first Close closes the underlying body and every
// Close returns that result, so the SDK, this package and a caller may each close it. Read is not synchronized with
// Close.
type responseBody struct {
	io.ReadCloser
	once sync.Once
	err  error
}

func (b *responseBody) Close() error {
	b.once.Do(func() { b.err = b.ReadCloser.Close() })
	return b.err
}

// transport is the SDK's only transport. It sends each exchange at most once, only to the account host over HTTPS
// and only if the exchange's gate permits it, and records the exchange's timing and response. Because it runs after
// the token policy, its send time and gate cover any wait for a token.
type transport struct {
	next http.RoundTripper
	host string
	// traced reports that next is the default transport, whose connection trace proves that a request without a
	// connection was never written.
	traced bool
	// now is the client's clock.
	now      func() time.Time
	duration metric.Float64Histogram
}

// Do sends req through next at most once, as transport describes, and records the exchange's timing and response. A
// response next returns together with an error is closed and discarded, as the SDK would discard it, and only marked
// in the exchange; the error is returned alone. A missing response or body cannot supply status evidence.
// Such a response is never passed to the SDK; a typed-nil body has nothing to close. Only calls that reached
// RoundTrip contribute to the duration histogram and the caller's recording span, even without a connection.
func (t transport) Do(req *http.Request) (*http.Response, error) {
	ctx := req.Context()
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	ex, _ := ctx.Value(exchangeKey{}).(*exchange)
	switch {
	case ex == nil:
		return nil, errors.New("blob request has no exchange")
	case !ex.started.CompareAndSwap(false, true):
		return nil, errors.New("blob request was already sent once")
	case req.URL.Scheme != "https" || req.URL.Host != t.host || req.URL.User != nil:
		return nil, errors.New("blob request is not addressed to the account endpoint")
	}

	sentAt := t.now()
	if ex.gate != nil {
		if err := ex.gate(sentAt); err != nil {
			return nil, unsent{err}
		}
	}
	if t.traced {
		trace := &httptrace.ClientTrace{GotConn: func(httptrace.GotConnInfo) { ex.connected.Store(true) }}
		req = req.WithContext(httptrace.WithClientTrace(ctx, trace))
	}
	ex.timing.Sent = sentAt
	var err error
	ex.resp, err = t.next.RoundTrip(req)
	now := t.now()

	ex.timing.Received = now
	ex.timing.Dispatched = ex.resp != nil || !t.traced || ex.connected.Load()
	span := context.Span(ctx)
	if t.duration != nil || span.IsRecording() {
		method := req.Method
		switch method {
		case http.MethodGet, http.MethodHead, http.MethodPut, http.MethodDelete:
		default:
			method = "other"
		}
		class := "error"
		if err == nil && ex.resp != nil && !required.Missing(ex.resp.Body) && ex.status() >= 100 && ex.status() < 600 {
			class = [...]string{"", "1xx", "2xx", "3xx", "4xx", "5xx"}[ex.status()/100]
		}
		m, r := attribute.String("method", method), attribute.String("response", class)
		if t.duration != nil {
			t.duration.Record(ctx, now.Sub(sentAt).Seconds(), metric.WithAttributes(m, r))
		}
		span.Event("iceflow.blob.http.returned", m, r)
	}
	if ex.resp == nil && err == nil {
		return nil, errors.New("Blob transport returned neither a response nor an error")
	}
	if ex.resp != nil {
		if required.Missing(ex.resp.Body) {
			ex.resp = nil
			return nil, errors.Join(errors.New("Blob transport returned a response without a body"), err)
		}
		ex.body = &responseBody{ReadCloser: ex.resp.Body}
		ex.resp.Body = ex.body
	}
	if err != nil {
		ex.discarded = ex.resp != nil
		// failure reports the close result, which the body keeps.
		ex.closeBody()
		return nil, err
	}
	date, _ := ex.header("Date")
	ex.timing.Server, _ = http.ParseTime(date)
	return ex.resp, nil
}

// newDefaultTransport speaks only HTTP/1.1 over TLS 1.2 or later, uses no proxy and never decompresses, so a
// request is resent only when Go proves nothing was written or the method is a read. Its connection limits and
// timeouts are net/http's DefaultTransport values.
func newDefaultTransport() *http.Transport {
	protocols := &http.Protocols{}
	protocols.SetHTTP1(true)
	dialer := &net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}
	return &http.Transport{
		Protocols:           protocols,
		DialContext:         dialer.DialContext,
		TLSClientConfig:     &tls.Config{MinVersion: tls.VersionTLS12},
		TLSHandshakeTimeout: 10 * time.Second,
		MaxIdleConns:        100,
		IdleConnTimeout:     90 * time.Second,
		DisableCompression:  true,
	}
}

// unsent is a classified failure of a request that certainly never left this process, such as a token failure. It
// reaches failure unchanged unless the context ended, when the SDK's retry policy returns the context's error instead
// and failure finds the unsent error, as a cause, in the exchange.
type unsent struct {
	err error
}

func (e unsent) Error() string {
	return e.err.Error()
}

func (e unsent) Unwrap() error {
	return e.err
}

// tokenPolicy authorizes each request with a fresh bearer token. Unlike the SDK's bearer token policy it never
// answers an authentication challenge by resending the request.
type tokenPolicy struct {
	source TokenSource
	now    func() time.Time
}

// Do sends req with a fresh token and records the try's error in the request's exchange, so failure keeps it even
// when the SDK's retry policy returns the context's error instead.
func (p tokenPolicy) Do(req *azpolicy.Request) (*http.Response, error) {
	resp, err := p.send(req)
	if ex, ok := req.Raw().Context().Value(exchangeKey{}).(*exchange); ok {
		ex.err = err
	}
	return resp, err
}

// send sends req with a fresh token. A token failure is a cancellation or deadline when the context caused or ended
// it, and a temporary unavailability when the source reports a nonpermanent resource TemporaryUnavailable error; any other
// token failure is permanent. Either way the request is never sent and the source's error stays in the chain.
func (p tokenPolicy) send(req *azpolicy.Request) (*http.Response, error) {
	ctx := req.Raw().Context()
	token, err := p.source.Token(ctx, storageScope)
	if err != nil {
		if ce, ok := contextError(ctx, err); ok {
			return nil, unsent{ce}
		}
		cause := errors.Join(errors.New("cannot obtain an Azure Storage token"), err)
		if temporary(err) {
			return nil, unsent{classify(ctx, errors.CatResource, errors.TypeTemporaryUnavailable, cause)}
		}
		return nil, unsent{errors.E(ctx, errors.CatAuthentication, errors.TypeUnauthenticated, errors.Join(cause, errors.ErrPermanent))}
	}
	if !validToken(token.Value) || !p.now().Before(token.ExpiresAt) {
		err := errors.Join(errors.New("Azure Storage token is malformed or expired"), errors.ErrPermanent)
		return nil, unsent{errors.E(ctx, errors.CatAuthentication, errors.TypeUnauthenticated, err)}
	}
	req.Raw().Header.Set("Authorization", "Bearer "+token.Value)
	return req.Next()
}

// validToken accepts a non-empty bearer token of visible ASCII, which is all a header value may safely carry.
func validToken(s string) bool {
	if s == "" {
		return false
	}
	for _, c := range []byte(s) {
		if c <= ' ' || c >= 0x7f {
			return false
		}
	}
	return true
}

// temporary reports whether the source's selected classification is retryable resource unavailability and its
// failure carries no permanent marker. A secondary unavailable error cannot override a primary rejection.
func temporary(err error) bool {
	d, ok := errors.ClassifiedDetails(err)
	return ok && errors.Category(d.GetCategory()) == errors.CatResource && errors.Type(d.GetKind()) == errors.TypeTemporaryUnavailable &&
		!d.GetPermanent() && !errors.Is(err, errors.ErrPermanent)
}

// credential adapts an azidentity credential to TokenSource.
type credential struct {
	cred azcore.TokenCredential
}

// Token returns a token from the credential. An authentication failure that carries no answer, or the identity
// endpoint's timeout, throttling or server-error answer (the statuses the Azure SDK itself treats as transient), is
// a nonpermanent TemporaryUnavailable error that keeps the SDK error in its chain: such a failure does not show the
// credential was refused, and a failure without an answer cannot be told apart from an unreachable endpoint. The
// SDK marks every authentication failure NonRetriable, which only forbids resending that token request. Every
// other failure is returned unchanged.
func (c credential) Token(ctx context.Context, scope string) (Token, error) {
	token, err := c.cred.GetToken(ctx, azpolicy.TokenRequestOptions{Scopes: []string{scope}})
	if err != nil {
		if afe, ok := errors.AsType[*azidentity.AuthenticationFailedError](err); ok && transientIdentity(afe.RawResponse) {
			return Token{}, errors.E(ctx, errors.CatResource, errors.TypeTemporaryUnavailable, err)
		}
		return Token{}, err
	}
	return Token{Value: token.Token, ExpiresAt: token.ExpiresOn}, nil
}

// transientIdentity reports whether an identity endpoint's answer resp, which is nil when there was none, leaves the
// credential's validity undecided.
func transientIdentity(resp *http.Response) bool {
	if resp == nil {
		return true
	}
	switch resp.StatusCode {
	case http.StatusRequestTimeout, http.StatusTooManyRequests, http.StatusInternalServerError, http.StatusBadGateway,
		http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return true
	}
	return false
}

// newCredential constructs, without calling, the credential the mode selects. Managed identity never falls back to
// another credential.
func newCredential(mode CredentialMode, clientID string) (TokenSource, error) {
	if mode == CredentialDefaultChain {
		cred, err := azidentity.NewDefaultAzureCredential(nil)
		if err != nil {
			return nil, err
		}
		return credential{cred: cred}, nil
	}
	options := &azidentity.ManagedIdentityCredentialOptions{}
	if clientID != "" {
		options.ID = azidentity.ClientID(clientID)
	}
	cred, err := azidentity.NewManagedIdentityCredential(options)
	if err != nil {
		return nil, err
	}
	return credential{cred: cred}, nil
}
