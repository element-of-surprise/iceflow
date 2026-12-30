// Package blob provides Azure Blob storage with conditional writes and finite leases.
package blob

import (
	"fmt"
	"io"
	"net/http"
	"net/url"
	"time"
	"uuid"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	azpolicy "github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/container"
	"go.opentelemetry.io/otel/metric"

	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/blobname"
	"github.com/element-of-surprise/iceflow/service/internal/required"
	"github.com/element-of-surprise/iceflow/service/model"
)

// ETag is a strong Azure Blob entity tag exactly as the service sends it, including the surrounding double quotes.
type ETag string

// LeaseID is a caller-generated UUID naming one lease acquisition. Azure receives it in canonical lowercase form as the
// proposed lease ID, so it also names the granted lease for renewal, release and lease-conditioned writes. Its zero
// value, the nil UUID, names no lease.
type LeaseID uuid.UUID

// Time preserves the evidence needed for conservative lease expiry and outcome resolution.
type Time struct {
	// Sent is the local time immediately before the request was handed to the HTTP transport. It keeps Go's
	// monotonic clock reading, so it is comparable only with local times from this process.
	Sent time.Time
	// Received is the local time the response headers or the transport failure arrived.
	Received time.Time
	// Server is the Date header of the HTTPS response, or zero when no response with a valid Date arrived.
	Server time.Time
	// Dispatched reports that the request may have reached Azure. False proves that it never left this process.
	Dispatched bool
}

// Object is an open blob read. The caller owns Body and must close it.
type Object struct {
	// Body streams the blob's exact bytes and verifies them as they are read: the read that delivers the last byte,
	// or the next read, reports a SHA-256 mismatch with Ref.Digest, a stream shorter or longer than Ref.Size, or a
	// cancellation as an error instead of io.EOF. Only an exact io.EOF is a clean end: a failure may keep an io.EOF
	// that the transport returned as a secondary cause, so callers compare err == io.EOF and never use errors.Is to
	// find the end. Close does not read the remainder.
	Body io.ReadCloser
	// ETag identifies the blob version Body reads.
	ETag ETag
	// Ref holds the canonical az:// location, the SHA-256 recorded in the blob's metadata and the length the
	// service reported. The digest is a claim until Body has been read to an exact io.EOF.
	Ref model.ObjectRef
	// Timing describes the read request.
	Timing Time
}

// ObjectInfo is one blob that List observed. Listing is an observation, not proof that the blob is unreferenced.
type ObjectInfo struct {
	// Ref holds the canonical az:// location, the SHA-256 recorded in the blob's metadata and the blob's length.
	Ref model.ObjectRef
	// ETag identifies the listed version, for example for a conditional Delete.
	ETag ETag
	// ModifiedAt is the service's last-modified time for the listed version.
	ModifiedAt time.Time
}

// Reader provides a way to read until context ends.
type Reader interface {
	// ReadContext reads up to len(p) bytes into p with the contract of io.Reader.Read and reports the end of the body
	// with io.EOF. Once ctx is done, ReadContext must return promptly with an error, preferably one
	// that wraps ctx.Err().
	ReadContext(ctx context.Context, p []byte) (n int, err error)
}

// PutArgs is one conditional block blob write. There is no unconditional overwrite: an immutable create sets
// IfNoneMatch and a replacement sets IfMatch to the ETag it replaces.
type PutArgs struct {
	// Location is a blob name relative to the configured prefix or a canonical az:// location within it.
	Location string
	// Body supplies exactly Size bytes. Put reads it sequentially in fixed chunks, then reads once more to confirm
	// its end, and never closes it; the caller keeps ownership of Body and whatever it reads from. Put may stop
	// reading early when it fails. Even an empty object needs a non-nil reader; a typed nil is not a body.
	Body Reader
	// Size is the exact byte length of Body. It must not exceed 50,000 chunks of 4 MiB, the adapter's fixed
	// block-list ceiling.
	Size int64
	// SHA256 is the SHA-256 of Body's exact bytes. Put verifies it, and Size, before the final commit is sent, and
	// stores it as lowercase hex in the blob's iceflow_sha256 metadata. A zero digest is treated as missing.
	SHA256 model.Digest
	// IfMatch, when set, makes the write replace only the version with this ETag.
	IfMatch ETag
	// IfNoneMatch makes the write create the blob only if no blob exists at Location.
	IfNoneMatch bool
	// LeaseID, unless it is the nil UUID, conditions the write on that lease, which this client must have acquired at
	// Location and still hold within its conservative local expiry when the final request is sent. The nil UUID, its
	// zero value, means the write is not conditioned on a lease and sends no lease ID.
	LeaseID LeaseID
}

// validate checks the required reader, declared size, digest and write conditions without reading the body.
func (a PutArgs) validate() error {
	switch {
	case a.Location == "":
		return errors.New("Location is required")
	case required.Missing(a.Body):
		return errors.New("Body is required")
	case a.Size < 0:
		return errors.New("Size must not be negative")
	case a.Size > maxObjectBytes:
		return errors.New("Size exceeds the adapter's block-list ceiling")
	case a.SHA256 == model.Digest{}:
		return errors.New("SHA256 is required")
	case a.IfMatch != "" && a.IfNoneMatch:
		return errors.New("IfMatch and IfNoneMatch are mutually exclusive")
	case a.IfMatch == "" && !a.IfNoneMatch:
		return errors.New("one of IfMatch or IfNoneMatch is required")
	case a.IfMatch != "" && !a.IfMatch.Valid():
		return errors.New("IfMatch is not a strong entity tag")
	}
	return nil
}

// LeaseArgs is one finite lease acquisition.
type LeaseArgs struct {
	// Location is a blob name relative to the configured prefix or a canonical az:// location within it.
	Location string
	// ID is a caller-generated UUID, other than the nil UUID, that this client has never been given before.
	ID LeaseID
	// Duration is a whole number of seconds from 15 to 60 inclusive; infinite leases are not supported.
	Duration time.Duration
}

func (a LeaseArgs) validate() error {
	switch {
	case a.Location == "":
		return errors.New("Location is required")
	case a.ID == LeaseID(uuid.Nil()):
		return errors.New("ID must not be the nil UUID")
	case a.Duration < minLease || a.Duration > maxLease || a.Duration%time.Second != 0:
		return errors.New("Duration must be a whole number of seconds from 15 to 60")
	}
	return nil
}

// WriteResult is the outcome evidence of a write's final request.
type WriteResult struct {
	// ETag identifies the version the write created; it is empty unless the write succeeded.
	ETag ETag
	// RequestID is the final successful Azure request's diagnostic x-ms-request-id, when unambiguous. Other
	// stores may leave it empty. It is not a version, a principal, or evidence that another request settled.
	RequestID string
	// Timing describes the final Put Blob or Put Block List request. Its Dispatched is false when the final request
	// was never sent, so the blob is unchanged even if blocks were staged.
	Timing Time
}

// Store is the conditional object store that the catalog, cache, table I/O and maintenance use.
type Store interface {
	// Get opens the blob at a location for a verified streaming read.
	Get(context.Context, string) (Object, error)
	// Put writes a blob under exactly one ETag condition.
	Put(context.Context, PutArgs) (WriteResult, error)
	// Delete removes the blob at a location only if its current version has the given ETag.
	Delete(context.Context, string, ETag) error
	// List visits blobs synchronously in name order, never after returning. It stops at the first visitor error and returns
	// that error unchanged, neither wrapped, joined with another error, replaced nor suppressed, without visiting again.
	List(context.Context, string, func(ObjectInfo) error) error
	// AcquireLease acquires a finite lease with a caller-generated ID that is sent at most once.
	AcquireLease(context.Context, LeaseArgs) (Time, error)
	// RenewLease renews a lease this store acquired and still holds.
	RenewLease(context.Context, string, LeaseID) (Time, error)
	// ReleaseLease releases a lease this store acquired.
	ReleaseLease(context.Context, string, LeaseID) error
}

// Token is a bearer access token for Azure Storage.
type Token struct {
	// Value is the bearer token. It is never logged or included in errors.
	Value string
	// ExpiresAt is when the token stops being valid; an expired token is never sent.
	ExpiresAt time.Time
}

// TokenSource keeps SDK credential types inside this package and permits deterministic transport tests.
type TokenSource interface {
	// Token returns a bearer token for the OAuth scope, which is always https://storage.azure.com/.default. It is
	// called before each request is sent and may cache tokens itself. When it fails the request is not sent: a failure
	// caused by the context is a cancellation or deadline, a nonpermanent CatResource TypeTemporaryUnavailable error
	// stays temporary, and any other failure is a permanent CatAuthentication TypeUnauthenticated error.
	Token(context.Context, string) (Token, error)
}

// CredentialMode selects the Azure credential strategy. There is no implicit strategy: the zero value and unknown
// values are invalid.
type CredentialMode uint8

const (
	// CredentialDefaultChain explicitly delegates credential selection to the standard Azure SDK default chain and its
	// own normal inputs.
	CredentialDefaultChain CredentialMode = 1
	// CredentialManagedIdentity uses managed identity only, never falling back to a credential chain.
	CredentialManagedIdentity CredentialMode = 2
)

// NewArgs configures New. Every field is required.
type NewArgs struct {
	// AccountURL is the storage account's blob endpoint, an https URL with a host and no user information, path,
	// query or fragment.
	AccountURL string
	// Container is the container every location lies in: an Azure container name or $root or $web.
	Container string
	// Prefix is the blob-name prefix every location lies under, without a leading or trailing slash; empty means
	// the whole container. It is valid UTF-8 without a backslash or control character, internal empty segments are
	// preserved, and no segment may end with a dot. It has at most 1022 characters and 253 segments, so that a slash
	// and a one-character name still fit Azure's 1024-character, 254-segment blob-name limit.
	Prefix string
	// CredentialMode is the explicit credential strategy; New never infers one.
	CredentialMode CredentialMode
	// ManagedIdentityClientID must be empty with CredentialDefaultChain. With CredentialManagedIdentity, empty selects
	// the system-assigned identity and a canonical lowercase non-nil UUID selects the user-assigned identity with that
	// client ID.
	ManagedIdentityClientID string
	// UploadTimeout caps one logical Put end to end, including its SDK subrequests and any retries the write protocol
	// permits. It applies to immutable uploads and conditional pointer writes; an earlier caller deadline wins. It does
	// not change lease-operation timeouts, authorize new retries, or make expiry proof that an ambiguous write aborted.
	UploadTimeout time.Duration
	// LeaseAcquisitions is the number of distinct lease IDs this client may ever be given. Every ID is retired
	// permanently when an acquisition is attempted, so once the limit is reached every further acquisition fails
	// with a ResourceExhausted error, without a request, until the process restarts with a new client. It is not a
	// limit on active leases. Uniqueness across processes or clients remains the caller's responsibility.
	LeaseAcquisitions int
}

func (a NewArgs) validate() error {
	if err := blobname.AccountURL(a.AccountURL); err != nil {
		return fmt.Errorf("AccountURL %w", err)
	}
	if err := blobname.Container(a.Container); err != nil {
		return fmt.Errorf("Container %w", err)
	}
	if err := blobname.Prefix(a.Prefix); err != nil {
		return fmt.Errorf("Prefix %w", err)
	}
	switch a.CredentialMode {
	case CredentialDefaultChain:
		if a.ManagedIdentityClientID != "" {
			return errors.New("ManagedIdentityClientID requires CredentialManagedIdentity")
		}
	case CredentialManagedIdentity:
		if a.ManagedIdentityClientID != "" && !canonicalClientID(a.ManagedIdentityClientID) {
			return errors.New("ManagedIdentityClientID is not a canonical lowercase non-nil UUID")
		}
	default:
		return errors.New("CredentialMode is not a known credential mode")
	}
	switch {
	case a.UploadTimeout <= 0:
		return errors.New("UploadTimeout must be positive")
	case a.LeaseAcquisitions <= 0:
		return errors.New("LeaseAcquisitions must be positive")
	}
	return nil
}

// canonicalClientID reports whether s is a non-nil UUID in canonical lowercase hyphenated form.
func canonicalClientID(s string) bool {
	id, err := uuid.Parse(s)
	return err == nil && id != uuid.Nil() && id.String() == s
}

// Azure is the Azure Blob Storage Store. It is safe for concurrent use.
type Azure struct {
	client        *container.Client
	scope         scope
	uploadTimeout time.Duration
	leases        *registry
}

// options are New's optional replacements. The zero value replaces nothing: New uses its default HTTP/1.1-only
// transport and builds the credential that CredentialMode selects.
type options struct {
	// transport, when set, replaces the default transport.
	transport http.RoundTripper
	// credentials, when set, replaces the credential that CredentialMode selects.
	credentials TokenSource
}

// Option changes one of New's optional settings and returns the updated options. Options are optional and applied in
// order; a later option replaces the setting of an earlier one of the same kind.
type Option func(options) (options, error)

// WithTransport replaces the default HTTP/1.1-only transport; the last WithTransport wins. rt must not be nil or
// typed nil. It must not follow redirects or resend a request that may have reached the server. A
// response rt returns together with an error is discarded and never settles a write or lease outcome. It exists for
// deterministic tests through the real SDK pipeline.
func WithTransport(rt http.RoundTripper) Option {
	return func(o options) (options, error) {
		if required.Missing(rt) {
			return o, errors.New("WithTransport: nil transport")
		}
		o.transport = rt
		return o, nil
	}
}

// WithCredentials replaces the Azure credential that CredentialMode selects, so that New builds none; the last
// WithCredentials wins. source must not be nil or typed nil. New still validates CredentialMode and
// ManagedIdentityClientID, and source is called for each request as TokenSource describes.
func WithCredentials(source TokenSource) Option {
	return func(o options) (options, error) {
		if required.Missing(source) {
			return o, errors.New("WithCredentials: nil token source")
		}
		o.credentials = source
		return o, nil
	}
}

// New validates args, applies options and builds the Azure Blob client. It constructs, but never calls, the credential,
// so it neither obtains tokens nor contacts Azure. Invalid args or a nil or invalid option is a permanent CatRequest
// TypeInvalidArgument error, and a credential the Azure SDK cannot construct a permanent CatAuthentication
// TypeUnauthenticated error. The client records HTTP round-trip durations with ctx's meter provider; failure to
// register the instrument returns an Internal error.
func New(ctx context.Context, args NewArgs, options ...Option) (*Azure, error) {
	return newAzure(ctx, args, time.Now, options...)
}

// resolveOptions applies opts in order to the zero options, passing each option the previous option's result. The
// first nil or failing option stops resolution. Each option validates its own value, and New validates args after.
func resolveOptions(opts []Option) (options, error) {
	var resolved options
	for _, opt := range opts {
		if opt == nil {
			return options{}, errors.New("nil Option")
		}
		next, err := opt(resolved)
		if err != nil {
			return options{}, err
		}
		resolved = next
	}
	return resolved, nil
}

// newAzure is New with the clock that times requests, checks tokens and expires leases.
func newAzure(ctx context.Context, args NewArgs, now func() time.Time, options ...Option) (*Azure, error) {
	o, err := resolveOptions(options)
	if err != nil {
		return nil, errors.ErrInvalidArgument(ctx, err)
	}
	if err := args.validate(); err != nil {
		return nil, errors.ErrInvalidArgument(ctx, err)
	}
	account, err := url.Parse(args.AccountURL)
	if err != nil {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("AccountURL is not a valid URL"))
	}
	source := o.credentials
	if source == nil {
		if source, err = newCredential(args.CredentialMode, args.ManagedIdentityClientID); err != nil {
			return nil, errors.E(ctx, errors.CatAuthentication, errors.TypeUnauthenticated, errors.Join(err, errors.ErrPermanent))
		}
	}
	next, traced := o.transport, false
	if next == nil {
		next, traced = newDefaultTransport(), true
	}
	duration, err := context.Meter(ctx).Float64Histogram("iceflow.blob.http.duration", metric.WithUnit("s"),
		metric.WithDescription("Time until the Azure HTTP round trip returns, excluding response body consumption"),
		metric.WithExplicitBucketBoundaries(.001, .005, .01, .05, .1, .5, 1, 5, 10, 30))
	if err != nil {
		return nil, errors.E(ctx, errors.CatInternal, errors.TypeInternal, fmt.Errorf("creating blob HTTP duration histogram: %w", err))
	}
	client, err := container.NewClientWithNoCredential("https://"+account.Host+"/"+url.PathEscape(args.Container), &container.ClientOptions{
		ClientOptions: azcore.ClientOptions{
			Retry:            azpolicy.RetryOptions{MaxRetries: -1, ShouldRetry: func(*http.Response, error) bool { return false }},
			Transport:        transport{next: next, host: account.Host, traced: traced, now: now, duration: duration},
			PerRetryPolicies: []azpolicy.Policy{tokenPolicy{source: source, now: now}},
		},
		ExpectContinueBehavior: container.ExpectContinueOptions{Mode: container.ExpectContinueModeOff},
	})
	if err != nil {
		return nil, errors.E(ctx, errors.CatInternal, errors.TypeInternal, err)
	}
	return &Azure{
		client: client, scope: newScope(args.Container, args.Prefix), uploadTimeout: args.UploadTimeout,
		leases: newRegistry(args.LeaseAcquisitions, now),
	}, nil
}
