package blob

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/xml"
	"fmt"
	"hash"
	"io"
	"math"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"uuid"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/runtime"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/streaming"
	azblob "github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/blob"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/blockblob"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/container"
	"github.com/gostdlib/base/values/sizes"

	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

const (
	// digestKey is the blob metadata key that holds the lowercase hex SHA-256 of the blob's exact bytes. Azure
	// metadata names are C# identifiers, so it has no hyphen.
	digestKey = "iceflow_sha256"
	// chunkBytes is Put's fixed transfer unit: a blob up to this size is one Put Blob request, and a larger blob is
	// staged sequentially in blocks of at most this size. A transport may retain a chunk after its response arrives.
	chunkBytes = 4 * sizes.MiB
	// maxBlocks is Azure's limit on the blocks of one block blob.
	maxBlocks = 50_000
	// maxObjectBytes is the largest blob Put accepts.
	maxObjectBytes = chunkBytes * maxBlocks
)

// Get opens the blob at location. Body is tied to ctx, verifies the blob's length and recorded SHA-256 as it is
// read, and must be closed by the caller. Every later read of Body returns its first failure. A body read whose count
// is outside 0..len(p) breaks the io.Reader contract inside this process and is no evidence about the blob: it is an
// Internal error, checked before the read's length, digest, cancellation and end are judged, that transfers no bytes
// and keeps the read's error and any cancellation during the read as causes. A valid count past the length or a
// digest mismatch is a permanent ObjectUnavailable error, and a body that ends early a retryable one. After 100
// consecutive empty reads without EOF into nonempty buffers, Body returns TemporaryUnavailable with [io.ErrNoProgress]. A
// successful response must identify its version with one strong ETag header, its length with one unsigned decimal
// Content-Length, and its digest with one metadata value. Range or structured-body headers are not accepted.
// Repeated digest values are corrupt metadata even when they agree.
func (a *Azure) Get(ctx context.Context, location string) (Object, error) {
	name, canonical, err := a.scope.resolve(location)
	if err != nil {
		return Object{}, errors.ErrInvalidArgument(ctx, err)
	}
	rctx, ex := attach(ctx)
	resp, err := a.client.NewBlobClient(name).DownloadStream(rctx, nil)
	if err != nil {
		err, _ = failure(ctx, kindRead, ex, err)
		return Object{}, err
	}
	timing := ex.timing
	status := ex.status()
	// fail closes the response and returns err, keeping a failure to close it beside err.
	fail := func(err error) (Object, error) {
		return Object{}, withCleanup(err, ex.closeBody())
	}
	lengthText, _ := ex.header("Content-Length")
	length, lengthErr := strconv.ParseUint(lengthText, 10, 63)
	_, partial := ex.header("Content-Range")
	_, structured := ex.header("X-Ms-Structured-Body")
	switch {
	case status != http.StatusOK || resp.Body == nil:
		return fail(protocol(ctx, fmt.Sprintf("to Get Blob has status %d or no body", status)))
	case !ex.singleETag(resp.ETag):
		return fail(protocol(ctx, "to Get Blob lacks a single strong ETag"))
	case lengthErr != nil || resp.ContentLength == nil || *resp.ContentLength != int64(length) || partial:
		return fail(protocol(ctx, "to Get Blob has no valid length or is partial"))
	case structured || timing.Server.IsZero():
		return fail(protocol(ctx, "to Get Blob has an unrequested body encoding or no valid Date"))
	}
	digest, err := digestHeader(ex.resp.Header)
	if err != nil {
		return fail(corrupt(ctx, fmt.Errorf("blob %q: %w", canonical, err)))
	}
	ref := model.ObjectRef{Location: canonical, Digest: digest, Size: *resp.ContentLength}
	body := &verifier{ctx: ctx, body: resp.Body, hash: sha256.New(), want: digest, remaining: ref.Size}
	return Object{Body: body, ETag: ETag(*resp.ETag), Ref: ref, Timing: timing}, nil
}

// digestHeader requires exactly one case-insensitive digest header containing a lowercase hexadecimal SHA-256.
// The SDK's metadata map cannot distinguish a single value from repeated lines for the same key.
func digestHeader(header http.Header) (model.Digest, error) {
	var value *string
	for key, values := range header {
		if !strings.EqualFold(key, "x-ms-meta-"+digestKey) {
			continue
		}
		if value != nil || len(values) != 1 {
			return model.Digest{}, errors.New("blob lacks a single " + digestKey + " metadata value")
		}
		value = &values[0]
	}
	return parseDigest(value)
}

// recordedDigest returns the SHA-256 in listed blob metadata, whose keys Azure treats case-insensitively.
func recordedDigest(metadata map[string]*string) (model.Digest, error) {
	var value *string
	found := false
	for key, v := range metadata {
		if !strings.EqualFold(key, digestKey) {
			continue
		}
		if found {
			return model.Digest{}, errors.New("blob has more than one " + digestKey + " metadata value")
		}
		value, found = v, true
	}
	return parseDigest(value)
}

// parseDigest decodes a required lowercase hexadecimal SHA-256 value.
func parseDigest(value *string) (model.Digest, error) {
	var digest model.Digest
	switch {
	case value == nil:
		return model.Digest{}, errors.New("blob has no " + digestKey + " metadata")
	case len(*value) != 2*len(digest) || strings.ToLower(*value) != *value:
		return model.Digest{}, errors.New("blob's " + digestKey + " metadata is not lowercase hex SHA-256")
	}
	if _, err := hex.Decode(digest[:], []byte(*value)); err != nil {
		return model.Digest{}, errors.New("blob's " + digestKey + " metadata is not lowercase hex SHA-256")
	}
	return digest, nil
}

// verifier streams a blob body while hashing and counting it. Its first error is returned by every later Read. It
// checks its context before and after every body read, so a canceled read never succeeds from buffered bytes or
// ends with io.EOF. Only an exact io.EOF marks the end of the body; a wrapped or joined io.EOF is a failure. A failure
// keeps the body's read error in its chain for errors.Is and errors.As, including any io.EOF wrapped or joined in it.
// A bare io.EOF is the end that the failure judged, not a cause, except beside an impossible read count, whose read
// is not judged at all and keeps it.
type verifier struct {
	ctx       context.Context
	body      io.ReadCloser
	hash      hash.Hash
	want      model.Digest
	remaining int64
	verified  bool
	empty     emptyReads
	err       error
}

// Read hashes only bytes the transport reports within p. An impossible count, outside 0..len(p), returns a sticky
// internal error, not evidence about the blob's length or contents, and transfers no bytes. It is checked before the
// read's length, digest, cancellation and end are judged, and keeps the read's whole error, a bare io.EOF included,
// and any end of the context during the read as causes. A stalled transport returns retryable TemporaryUnavailable
// with [io.ErrNoProgress], not EOF or a claim that the stored bytes are corrupt.
func (v *verifier) Read(p []byte) (int, error) {
	if v.err != nil {
		return 0, v.err
	}
	if v.err = alive(v.ctx); v.err != nil {
		return 0, v.err
	}
	n, err := v.body.Read(p)
	if n < 0 || n > len(p) {
		cause := errors.Join(fmt.Errorf("Get body read returned %d for a buffer of %d bytes", n, len(p)), err, v.ctx.Err())
		v.err = classify(v.ctx, errors.CatInternal, errors.TypeInternal, cause)
		return 0, v.err
	}
	ended, cause := err == io.EOF, err
	if ended {
		cause = nil
	}
	if int64(n) > v.remaining {
		v.err = v.unavailable(errors.Join(errors.New("blob body is longer than its length"), cause), true)
		return 0, v.err
	}
	v.hash.Write(p[:n])
	v.remaining -= int64(n)
	if v.remaining == 0 && !v.verified {
		if model.Digest(v.hash.Sum(nil)) != v.want {
			v.err = v.unavailable(errors.Join(errors.New("blob body does not match its recorded SHA-256"), cause), true)
			return 0, v.err
		}
		v.verified = true
	}
	if ce, ok := contextError(v.ctx, cause); ok {
		v.err = ce
		return 0, v.err
	}
	switch {
	case err == nil && v.empty.stalled(n, len(p)):
		v.err = classify(v.ctx, errors.CatResource, errors.TypeTemporaryUnavailable, io.ErrNoProgress)
	case err == nil:
		return n, nil
	case ended && v.remaining == 0:
		v.err = io.EOF
	case v.remaining > 0 && (errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF)):
		v.err = v.unavailable(errors.Join(errors.New("blob body ended before its length"), cause), false)
	default:
		v.err = classify(v.ctx, errors.CatResource, errors.TypeTemporaryUnavailable, cause)
	}
	return n, v.err
}

func (v *verifier) unavailable(err error, permanent bool) error {
	if permanent {
		err = errors.Join(err, errors.ErrPermanent)
	}
	return classify(v.ctx, errors.CatStorage, errors.TypeObjectUnavailable, err)
}

// Close closes the response without reading the rest of the blob.
func (v *verifier) Close() error {
	if err := v.body.Close(); err != nil {
		return classify(v.ctx, errors.CatResource, errors.TypeTemporaryUnavailable, err)
	}
	return nil
}

// Put writes args.Body to a block blob under exactly one ETag condition and, unless args.LeaseID is the nil UUID,
// that lease. It verifies Size and SHA256 while reading Body and sends the final Put Blob or Put Block List request
// only if both match. Staged blocks of a failed Put remain uncommitted and never change the blob. A failed final
// request that may have reached Azure is IndeterminateCommit, as is an acknowledgement without a single strong
// ETag distinct from the replacement condition. Put never resends the final request. A lease is checked before Body is
// read and again as the final request is sent, after its token is obtained, so a lease that expired meanwhile sends
// nothing final. After argument, location and initial lease checks, an already-ended upload context returns
// Canceled or DeadlineExceeded before allocating a payload chunk or block-ID vector. A body that returns
// 100 consecutive empty reads without EOF fails with [io.ErrNoProgress] before the final request.
func (a *Azure) Put(ctx context.Context, args PutArgs) (WriteResult, error) {
	if err := args.validate(); err != nil {
		return WriteResult{}, errors.ErrInvalidArgument(ctx, err)
	}
	name, err := a.scope.resolveName(args.Location)
	if err != nil {
		return WriteResult{}, errors.ErrInvalidArgument(ctx, err)
	}
	if args.LeaseID != LeaseID(uuid.Nil()) {
		if err := a.leases.check(ctx, args.LeaseID, name); err != nil {
			return WriteResult{}, err
		}
	}
	ctx, cancel := context.WithTimeout(ctx, a.uploadTimeout)
	defer cancel()
	if err := alive(ctx); err != nil {
		return WriteResult{}, err
	}

	client := a.client.NewBlockBlobClient(name)
	src := putSource(ctx, args)
	metadata := map[string]*string{digestKey: new(hex.EncodeToString(args.SHA256[:]))}
	conditions := &azblob.AccessConditions{ModifiedAccessConditions: &azblob.ModifiedAccessConditions{}}
	if args.IfNoneMatch {
		conditions.ModifiedAccessConditions.IfNoneMatch = new(azcore.ETagAny)
	} else {
		conditions.ModifiedAccessConditions.IfMatch = new(azcore.ETag(args.IfMatch))
	}
	var lease *azblob.LeaseAccessConditions
	if args.LeaseID != LeaseID(uuid.Nil()) {
		lease = &azblob.LeaseAccessConditions{LeaseID: new(uuid.UUID(args.LeaseID).String())}
		conditions.LeaseAccessConditions = lease
	}

	if args.Size <= chunkBytes {
		chunk, err := src.read(args.Size)
		if err != nil {
			return WriteResult{}, err
		}
		rctx, ex, err := a.final(ctx, args.LeaseID, name)
		if err != nil {
			return WriteResult{}, err
		}
		options := &blockblob.UploadOptions{Metadata: metadata, AccessConditions: conditions}
		resp, err := client.Upload(rctx, streaming.NopCloser(bytes.NewReader(chunk)), options)
		return committed(ctx, ex, args.IfMatch, resp.ETag, err)
	}

	// Block IDs share a random prefix so concurrent Puts to one name never commit each other's blocks.
	prefix := make([]byte, 16, 20)
	rand.Read(prefix)
	ids := make([]string, 0, int((args.Size+chunkBytes-1)/chunkBytes))
	for index := uint32(0); src.remaining > 0; index++ {
		// Each block gets a new buffer: an HTTP transport may still read a request body after the response arrives.
		chunk, err := src.read(min(src.remaining, chunkBytes))
		if err != nil {
			return WriteResult{}, err
		}
		id := base64.StdEncoding.EncodeToString(binary.BigEndian.AppendUint32(prefix, index))
		rctx, ex := attach(ctx)
		options := &blockblob.StageBlockOptions{LeaseAccessConditions: lease}
		if _, err := client.StageBlock(rctx, id, streaming.NopCloser(bytes.NewReader(chunk)), options); err != nil {
			err, _ = failure(ctx, kindRead, ex, err)
			return WriteResult{}, err
		}
		ids = append(ids, id)
	}
	rctx, ex, err := a.final(ctx, args.LeaseID, name)
	if err != nil {
		return WriteResult{}, err
	}
	options := &blockblob.CommitBlockListOptions{Metadata: metadata, AccessConditions: conditions}
	resp, err := client.CommitBlockList(rctx, ids, options)
	return committed(ctx, ex, args.IfMatch, resp.ETag, err)
}

// final prepares a write's final request, which may come long after Put began. It rechecks the write's lease and
// attaches the request's exchange; under a lease, the transport checks the lease again when it sends the request, so
// a lease that expired while a token was obtained is never used.
func (a *Azure) final(ctx context.Context, id LeaseID, name string) (context.Context, *exchange, error) {
	if err := alive(ctx); err != nil {
		return nil, nil, err
	}
	rctx, ex := attach(ctx)
	if id == LeaseID(uuid.Nil()) {
		return rctx, ex, nil
	}
	if err := a.leases.check(ctx, id, name); err != nil {
		return nil, nil, err
	}
	ex.gate = a.leases.gate(ctx, id, name)
	return rctx, ex, nil
}

// requestID returns the one unambiguous Azure request ID for audit correlation, or an empty string. HTTP
// field names are case insensitive even for caller-supplied transports that do not canonicalize their keys.
func (e *exchange) requestID() string {
	id, _ := e.header("x-ms-request-id")
	if strings.Contains(id, ",") {
		return ""
	}
	return id
}

// singleETag checks that the SDK's decoded version is the single strong ETag supplied by the transport.
// A singleton header is not a list: choosing the first of multiple values would discard evidence.
func (e *exchange) singleETag(tag *azcore.ETag) bool {
	if tag == nil || e.resp == nil || !ETag(*tag).Valid() {
		return false
	}
	value, _ := e.header("ETag")
	return value == string(*tag)
}

// committed accepts a final write acknowledgement only with status 201, a server date and one strong version
// distinct from the replacement condition. A create has no prior version. An optional request ID is diagnostic
// only: its absence never makes an acknowledged write uncertain.
func committed(ctx context.Context, ex *exchange, prior ETag, etag *azcore.ETag, err error) (WriteResult, error) {
	timing := ex.timing
	if err != nil {
		err, _ = failure(ctx, kindWrite, ex, err)
		return WriteResult{Timing: timing}, err
	}
	if ex.status() != http.StatusCreated || !ex.singleETag(etag) || ETag(*etag) == prior || timing.Server.IsZero() {
		err := errors.New("Azure Blob write lacks status 201, a new strong ETag or a valid Date")
		err = errors.E(ctx, errors.CatConflict, errors.TypeIndeterminateCommit, err)
		return WriteResult{Timing: timing}, withCleanup(err, ex.closeBody())
	}
	return WriteResult{ETag: ETag(*etag), Timing: timing, RequestID: ex.requestID()}, nil
}

// source reads a caller's Put body in chunks, verifying its exact length and SHA-256 before the last chunk is
// returned. Every read gets the upload's context, which is checked before and after it. It never closes the body.
type source struct {
	ctx       context.Context
	r         Reader
	remaining int64
	empty     emptyReads
	hash      hash.Hash
	want      model.Digest
}

// putSource starts the length, progress and digest checks for one validated Put without reading its body.
func putSource(ctx context.Context, args PutArgs) *source {
	return &source{ctx: ctx, r: args.Body, remaining: args.Size, hash: sha256.New(), want: args.SHA256}
}

// read returns the next n bytes. With the last bytes it also requires the reader to be at EOF and the digest to
// match, so a body that is short, long or different never reaches the final request. A body that ends before Size,
// even with a full chunk, is refused before that chunk is returned.
func (s *source) read(n int64) ([]byte, error) {
	chunk := make([]byte, n)
	eof := false
	for off := 0; off < len(chunk); {
		m, ended, err := s.next(chunk[off:])
		if err != nil {
			return nil, err
		}
		off += m
		if ended && (off < len(chunk) || s.remaining > n) {
			return nil, errors.ErrInvalidArgument(s.ctx, errors.New("Body is shorter than Size"))
		}
		eof = ended
	}
	s.hash.Write(chunk)
	s.remaining -= n
	if s.remaining > 0 {
		return chunk, nil
	}
	var probe [1]byte
	for !eof {
		m, ended, err := s.next(probe[:])
		switch {
		case err != nil:
			return nil, err
		case m > 0:
			return nil, errors.ErrInvalidArgument(s.ctx, errors.New("Body is longer than Size"))
		}
		eof = ended
	}
	if model.Digest(s.hash.Sum(nil)) != s.want {
		return nil, errors.ErrInvalidArgument(s.ctx, errors.New("Body does not match SHA256"))
	}
	return chunk, nil
}

// next makes one read into p and reports whether it ended the body. Its error is already classified: the upload's
// context ended before or during the read, the body broke the io.Reader contract or the read failed. A read count
// outside p is an Internal error that keeps the read's error and any end of the context as causes.
// A byte resets the consecutive empty-read count, including before the final EOF probe.
func (s *source) next(p []byte) (n int, eof bool, err error) {
	if err := s.ended(nil); err != nil {
		return 0, false, err
	}
	m, err := s.r.ReadContext(s.ctx, p)
	switch {
	case m < 0 || m > len(p):
		err = errors.Join(fmt.Errorf("Put Body read returned count %d", m), err, s.ctx.Err())
		return 0, false, classify(s.ctx, errors.CatInternal, errors.TypeInternal, err)
	case s.ctx.Err() != nil:
		return 0, false, s.ended(err)
	case err == io.EOF:
		return m, true, nil
	case err != nil:
		return 0, false, s.fail(err)
	case s.empty.stalled(m, len(p)):
		return 0, false, s.fail(io.ErrNoProgress)
	}
	return m, false, nil
}

// emptyReads counts consecutive reads without an error that delivered no bytes into a nonempty buffer.
type emptyReads int

// stalled ignores zero-length requests and resets the count on progress.
func (e *emptyReads) stalled(n, offered int) bool {
	if n > 0 {
		*e = 0
	} else if offered > 0 {
		*e++
	}
	return *e >= 100
}

// ended returns the cancellation or deadline once the upload's context is done, keeping a read error other than
// io.EOF as its cause.
func (s *source) ended(err error) error {
	if s.ctx.Err() == nil {
		return nil
	}
	if err == io.EOF {
		err = nil
	}
	ce, _ := contextError(s.ctx, err)
	return ce
}

// fail classifies a read error from the caller's reader: a cancellation or deadline when the context caused or ended
// it, otherwise an Internal error. Any classification err already carries is kept only as a cause.
func (s *source) fail(err error) error {
	if ce, ok := contextError(s.ctx, err); ok {
		return ce
	}
	return errors.E(s.ctx, errors.CatInternal, errors.TypeInternal, fmt.Errorf("reading Put Body: %w", err))
}

// Delete deletes the blob at location only if its current version has ETag ifMatch. A failed request that may have
// reached Azure is IndeterminateCommit.
func (a *Azure) Delete(ctx context.Context, location string, ifMatch ETag) error {
	if !ifMatch.Valid() {
		return errors.ErrInvalidArgument(ctx, errors.New("ifMatch is not a strong entity tag"))
	}
	name, err := a.scope.resolveName(location)
	if err != nil {
		return errors.ErrInvalidArgument(ctx, err)
	}
	etag := azcore.ETag(ifMatch)
	conditions := &azblob.AccessConditions{ModifiedAccessConditions: &azblob.ModifiedAccessConditions{IfMatch: &etag}}
	rctx, ex := attach(ctx)
	if _, err := a.client.NewBlobClient(name).Delete(rctx, &azblob.DeleteOptions{AccessConditions: conditions}); err != nil {
		err, _ = failure(ctx, kindWrite, ex, err)
		return err
	}
	if status := ex.status(); status != http.StatusAccepted {
		err := fmt.Errorf("Azure Blob accepted Delete Blob with status %d instead of 202", status)
		return withCleanup(errors.E(ctx, errors.CatConflict, errors.TypeIndeterminateCommit, err), ex.closeBody())
	}
	return nil
}

// List visits every blob under prefix in name order, one page of Azure's flat listing at a time. prefix is relative
// to the configured prefix or a canonical az:// location prefix; empty lists the whole configured scope, which is the
// whole container when the configured prefix is empty, and a listing of the whole container sends no prefix. List
// explicitly requests Azure's XML response format. Azure echoes a page's Prefix and Marker elements only when the
// request specified them, so an omitted element matches only a prefix or continuation marker that was not sent. A
// page without its Blobs element, or that does not echo the container, full prefix and continuation marker requested,
// is an Internal error, never the end of the listing: a later page that omits the marker it continues and a first
// page that echoes a marker never sent are both refused. A listed blob this adapter cannot address or whose recorded
// SHA-256 is missing or malformed is a CorruptMetadata error, never skipped. Hierarchical-namespace directory entries
// are skipped only when their reported length is zero: a directory with a positive length is an Internal error,
// not evidence that the listing may omit those bytes. A legacy directory marker on an explicitly typed empty file
// is CorruptMetadata, as is a folder marker whose value is neither "true" nor "false".
// Before visiting a page, List checks its original body closed
// successfully and rejects repeated digest or folder keys, nested metadata values and bare plus signs in encoded
// names in the SDK-cached XML. A plus in an unencoded name remains literal. List never reports a deleted blob,
// snapshot, or historical version as a live base blob: an item declaring one fails the listing.
// A failed close returns retryable TemporaryUnavailable and preserves the close error.
// Visited file names must strictly increase in raw UTF-8 byte order across all pages. A duplicate or decreasing
// name is an Internal error before that file reaches visit. List returns the first error from visit unchanged.
// If visit cancels ctx and returns nil, List stops before inspecting another item or advancing the continuation.
// It also checks cancellation between tokens when validating the SDK-cached XML, and before inspecting each item.
// One page may repeat its requested nonempty marker without delivering a file. A second such page in succession
// fails with TemporaryUnavailable. During fileless progress between different markers, a return to a retained
// checkpoint also fails with TemporaryUnavailable. Only one checkpoint is retained; markers have no inferred order.
func (a *Azure) List(ctx context.Context, prefix string, visit func(ObjectInfo) error) error {
	if visit == nil {
		return errors.ErrInvalidArgument(ctx, errors.New("visit is required"))
	}
	listPrefix, err := a.scope.resolvePrefix(prefix)
	if err != nil {
		return errors.ErrInvalidArgument(ctx, err)
	}
	options := &container.ListBlobsFlatOptions{
		Include: container.ListBlobsInclude{Metadata: true}, ResponseFormat: container.StorageResponseFormatXML,
	}
	if listPrefix != "" {
		options.Prefix = &listPrefix
	}
	pager := a.client.NewListBlobsFlatPager(options)
	var marker, previous string
	var progress listProgress
	for pager.More() {
		if err := alive(ctx); err != nil {
			return err
		}
		rctx, ex := attach(ctx)
		page, err := pager.NextPage(rctx)
		if err != nil {
			err, _ = failure(ctx, kindRead, ex, err)
			return err
		}
		if err := alive(ctx); err != nil {
			return withCleanup(err, ex.closeBody())
		}
		if page.Segment == nil {
			return withCleanup(protocol(ctx, "to List Blobs has no Blobs element"), ex.closeBody())
		}
		if !listEcho(page.ContainerName, a.scope.container) || !listEcho(page.Prefix, listPrefix) || !listEcho(page.Marker, marker) {
			return withCleanup(protocol(ctx, "to List Blobs does not match the requested container, prefix or marker"), ex.closeBody())
		}
		if err := ex.closeBody(); err != nil {
			return withCleanup(classify(ctx, errors.CatResource, errors.TypeTemporaryUnavailable, errors.New("List Blobs page body failed to close")), err)
		}
		if err := checkListPage(ctx, ex.resp); err != nil {
			if ce, ok := contextError(ctx, err); ok {
				return ce
			}
			return corrupt(ctx, err)
		}
		requested, lastFile := marker, previous
		if page.NextMarker != nil {
			marker = *page.NextMarker
		}
		for _, item := range page.Segment.BlobItems {
			if err := alive(ctx); err != nil {
				return err
			}
			info, ok, err := a.observe(ctx, listPrefix, item)
			if err != nil {
				return err
			}
			if !ok {
				continue
			}
			if err := alive(ctx); err != nil {
				return err
			}
			if *item.Name <= previous {
				return protocol(ctx, "to List Blobs has repeated or decreasing file names")
			}
			previous = *item.Name
			if err := visit(info); err != nil {
				return err
			}
			if err := alive(ctx); err != nil {
				return err
			}
		}
		if page.NextMarker != nil && marker != "" && progress.stuck(requested, marker, previous != lastFile) {
			return classify(ctx, errors.CatResource, errors.TypeTemporaryUnavailable, errors.New("List Blobs continuation repeated without file progress"))
		}
	}
	return alive(ctx)
}

// listProgress detects cycling continuations across pages that yield no files. The checkpoint spans grow
// geometrically so a periodic sequence eventually revisits a checkpoint without storing its marker history.
type listProgress struct {
	checkpoint string
	span, left uint64
	repeated   bool
}

// stuck observes a nonempty continuation. A file resets all history. A single unchanged marker neither
// exhausts nor advances the checkpoint; the next identical request without a file fails.
func (p *listProgress) stuck(requested, next string, delivered bool) bool {
	if delivered {
		*p = listProgress{}
		return false
	}
	if next == requested {
		stalled := p.repeated
		p.repeated = true
		return stalled
	}
	p.repeated = false
	if next == p.checkpoint {
		return true
	}
	if p.left > 0 {
		p.left--
	}
	if p.left == 0 {
		p.checkpoint = next
		if p.span == 0 {
			p.span = 2
		} else if p.span <= math.MaxUint64/2 {
			p.span *= 2
		}
		p.left = p.span
	}
	return false
}

// listEcho reports whether a page's echoed value, nil when its element was omitted, equals the requested expected
// value, empty when nothing was sent. Azure echoes Prefix and Marker only when the request specified them, so an
// omitted element matches only an empty expected value and never one that was sent; an empty element also matches
// an empty expected value. ContainerName is always echoed and a container name is never empty, so an omitted one
// never matches.
func listEcho(value *string, expected string) bool {
	if value == nil {
		return expected == ""
	}
	return *value == expected
}

// checkListPage requires a single XML page with unambiguous listing identity, inventory, continuation and metadata.
// The page, inventory, item, properties and metadata containers allow only whitespace between elements.
// A present content length must contain an integer with only XML whitespace around it.
// Each state flag must spell an XML boolean.
// The flat inventory may contain only Blob entries. A Blob or BlobPrefix directly on the
// page or inside another item cannot stand for an inventory entry. Each name must be plain character data:
// ignoring markup within it could identify a different object. An encoded name cannot contain a bare plus:
// the SDK's query unescaping would identify a space instead. Percent-encoded plus and space are unambiguous.
// The Encoded attribute must use an XML boolean (true, false, 1 or 0), not a Go-specific spelling.
// Each item's name, its encoding flag, version and deletion fields, properties and metadata blocks, and the scalar
// properties used by observe must not repeat. Those scalar fields may not contain child elements. A present
// VersionId must contain non-whitespace text, even if IsCurrentVersion is true; version identifiers are otherwise opaque.
// It checks cancellation between tokens in the SDK-cached payload because the decoded response can silently
// omit a second element or document. Cancellation does not interrupt the SDK's own decoding or a single token read.
func checkListPage(ctx context.Context, resp *http.Response) error {
	data, err := runtime.Payload(resp)
	if err != nil {
		return err
	}
	dec := xml.NewDecoder(bytes.NewReader(data))
	parent := []string{"EnumerationResults", "Blobs", "Blob", "Metadata"}
	var path []string
	var root, digest, folder, encoded bool
	var needsValue, length bool
	var flag, trailing bool
	var flagText [5]byte // "false" is the longest XML boolean.
	var flagLen int
	seen := map[string]bool{}
	item := map[string]bool{}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		token, err := dec.Token()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		switch t := token.(type) {
		case xml.StartElement:
			if len(path) == 0 {
				if root || t.Name.Local != parent[0] {
					return errors.New("unexpected List Blobs root element")
				}
				root = true
				for _, attr := range t.Attr {
					if attr.Name.Local == "ContainerName" {
						if seen["ContainerName"] {
							return errors.New("repeated List Blobs container name")
						}
						seen["ContainerName"] = true
					}
				}
			}
			if len(path) == 1 {
				switch key := t.Name.Local; key {
				case "Blob", "BlobPrefix":
					return errors.New("List Blobs entry outside the flat inventory")
				case "Prefix", "Marker", "Blobs", "NextMarker":
					if seen[key] {
						return fmt.Errorf("repeated List Blobs %s element", key)
					}
					seen[key] = true
				}
			} else if len(path) == 2 && (path[1] == "Prefix" || path[1] == "Marker" || path[1] == "NextMarker") {
				return errors.New("nested List Blobs page identifier")
			}
			if slices.Equal(path, parent[:2]) {
				if t.Name.Local != "Blob" {
					return fmt.Errorf("unexpected flat List Blobs entry %q", t.Name.Local)
				}
				clear(item)
				digest, folder = false, false
			}
			if slices.Equal(path, parent[:3]) {
				key := t.Name.Local
				switch {
				case key == "Blob" || key == "BlobPrefix" || key == "Blobs":
					return errors.New("nested inventory in List Blobs item")
				case listItemScalar(key) || key == "Properties" || key == "Metadata":
					if item[key] {
						return fmt.Errorf("repeated List Blobs item %s element", key)
					}
					item[key] = true
				}
				switch key {
				case "Deleted", "HasVersionsOnly", "IsCurrentVersion":
					flag, trailing, flagLen = true, false, 0
				case "VersionId":
					needsValue = true
				}
				if t.Name.Local == "Name" {
					encoded = false
					for _, attr := range t.Attr {
						if attr.Name.Local == "Encoded" {
							if item["Encoded"] {
								return errors.New("repeated List Blobs name encoding")
							}
							item["Encoded"] = true
							var ok bool
							if encoded, ok = listBool(strings.Trim(attr.Value, " \t\r\n")); !ok {
								return errors.New("invalid List Blobs name encoding")
							}
						}
					}
				}
			} else if len(path) == 4 && listItemScalar(path[3]) && slices.Equal(path[:3], parent[:3]) {
				return fmt.Errorf("nested List Blobs item %s", path[3])
			} else if len(path) >= 4 && path[3] == "Properties" && slices.Equal(path[:3], parent[:3]) {
				if len(path) == 5 && listScalar(path[4]) {
					return fmt.Errorf("nested List Blobs item property %s", path[4])
				}
				if key := t.Name.Local; len(path) == 4 && listScalar(key) {
					if item[key] {
						return fmt.Errorf("repeated List Blobs item property %s", key)
					}
					item[key] = true
					length = key == "Content-Length"
					needsValue = length
				}
			}
			if slices.Equal(path, parent) {
				switch strings.ToLower(t.Name.Local) {
				case digestKey:
					if digest {
						return errors.New("repeated List Blobs digest metadata")
					}
					digest = true
				case "hdi_isfolder":
					if folder {
						return errors.New("repeated List Blobs folder metadata")
					}
					folder = true
				}
			} else if len(path) > len(parent) && slices.Equal(path[:len(parent)], parent) {
				return errors.New("nested List Blobs metadata value")
			}
			path = append(path, t.Name.Local)
		case xml.EndElement:
			if flag {
				if _, ok := listBool(string(flagText[:flagLen])); !ok {
					return fmt.Errorf("invalid List Blobs %s boolean", t.Name.Local)
				}
				flag = false
			}
			if needsValue {
				return fmt.Errorf("empty List Blobs %s value", t.Name.Local)
			}
			length = false
			path = path[:len(path)-1]
		case xml.CharData:
			if length {
				// The SDK checks integer syntax and range but trims Unicode whitespace, not just XML whitespace.
				for _, b := range t {
					if b >= 0x80 {
						return errors.New("non-ASCII character in List Blobs content length")
					}
				}
			}
			if flag {
				for _, c := range t {
					switch c {
					case ' ', '\t', '\r', '\n':
						trailing = flagLen != 0
					default:
						if trailing || flagLen == len(flagText) {
							return errors.New("invalid List Blobs boolean text")
						}
						flagText[flagLen] = c
						flagLen++
					}
				}
			}
			if needsValue && len(bytes.Trim(t, " \t\r\n")) != 0 {
				needsValue = false
			}
			if encoded && len(path) == 4 && path[3] == "Name" && slices.Equal(path[:3], parent[:3]) && bytes.IndexByte(t, '+') >= 0 {
				return errors.New("ambiguous plus in encoded List Blobs name")
			}
			container := len(path) <= len(parent) && slices.Equal(path, parent[:len(path)]) ||
				len(path) == 4 && path[3] == "Properties" && slices.Equal(path[:3], parent[:3])
			if container && len(bytes.Trim(t, " \t\r\n")) != 0 {
				return errors.New("unexpected character data in List Blobs structure")
			}
		}
	}
}

// listBool parses XML Schema's four boolean spellings without accepting Go's aliases.
func listBool(text string) (value, ok bool) {
	switch text {
	case "true", "1":
		return true, true
	case "false", "0":
		return false, true
	}
	return false, false
}

// listItemScalar identifies the direct Blob fields whose scalar values distinguish a live base name from history.
func listItemScalar(name string) bool {
	switch name {
	case "Name", "Deleted", "Snapshot", "HasVersionsOnly", "VersionId", "IsCurrentVersion":
		return true
	}
	return false
}

// listScalar reports whether observe consumes this Azure Properties element as a single scalar value.
func listScalar(name string) bool {
	switch name {
	case "Content-Length", "Last-Modified", "Etag", "ResourceType":
		return true
	}
	return false
}

// observe converts one listed item, skipping zero-length directory entries and folder markers. A directory or folder
// marker with reported content, an unknown explicit resource type or conflicting file and folder declarations fail the listing.
// An hdi_isfolder key may be absent, but if present its value must be exactly "true" or "false".
// A snapshot, deleted or versions-only entry, or a version not identified as current cannot describe a live base name.
func (a *Azure) observe(ctx context.Context, listPrefix string, item *container.BlobItem) (ObjectInfo, bool, error) {
	if item == nil || item.Name == nil || !strings.HasPrefix(*item.Name, listPrefix) {
		return ObjectInfo{}, false, protocol(ctx, "to List Blobs has an item without a name under the requested prefix")
	}
	if item.Deleted != nil && *item.Deleted || item.Snapshot != nil && *item.Snapshot != "" ||
		item.HasVersionsOnly != nil && *item.HasVersionsOnly || item.IsCurrentVersion != nil && !*item.IsCurrentVersion ||
		item.VersionID != nil && item.IsCurrentVersion == nil {
		return ObjectInfo{}, false, protocol(ctx, "to List Blobs has an item that does not identify a live base blob")
	}
	p := item.Properties
	directory := p != nil && p.ResourceType != nil && *p.ResourceType == "directory"
	switch {
	case p == nil || p.ETag == nil || !ETag(*p.ETag).Valid() || p.LastModified == nil:
		return ObjectInfo{}, false, protocol(ctx, "to List Blobs has an item without a valid ETag or modification time")
	case p.ContentLength == nil || *p.ContentLength < 0:
		return ObjectInfo{}, false, protocol(ctx, "to List Blobs has an item without a valid length")
	case directory && *p.ContentLength != 0:
		return ObjectInfo{}, false, protocol(ctx, "to List Blobs has a directory entry with a positive length")
	case p.ResourceType != nil && !directory && *p.ResourceType != "file":
		return ObjectInfo{}, false, protocol(ctx, "to List Blobs has an unrecognized resource type")
	}
	for key, value := range item.Metadata {
		if !strings.EqualFold(key, "hdi_isfolder") {
			continue
		}
		if value == nil || (*value != "true" && *value != "false") {
			return ObjectInfo{}, false, corrupt(ctx, errors.New("listed folder marker must be true or false"))
		}
		if directory && *value == "false" {
			return ObjectInfo{}, false, corrupt(ctx, errors.New("listed directory has a conflicting nonfolder marker"))
		}
		if *value == "true" {
			if *p.ContentLength != 0 {
				return ObjectInfo{}, false, corrupt(ctx, errors.New("listed folder marker has a positive length"))
			}
			if p.ResourceType != nil && !directory {
				return ObjectInfo{}, false, corrupt(ctx, errors.New("listed file has a conflicting directory marker"))
			}
			return ObjectInfo{}, false, nil
		}
	}
	if directory {
		return ObjectInfo{}, false, nil
	}
	name := *item.Name
	if err := a.scope.check(name); err != nil {
		return ObjectInfo{}, false, corrupt(ctx, errors.Join(errors.New("listed blob name cannot be addressed by this adapter"), err))
	}
	location := a.scope.locate(name)
	digest, err := recordedDigest(item.Metadata)
	if err != nil {
		return ObjectInfo{}, false, corrupt(ctx, fmt.Errorf("blob %q: %w", location, err))
	}
	ref := model.ObjectRef{Location: location, Digest: digest, Size: *p.ContentLength}
	return ObjectInfo{Ref: ref, ETag: ETag(*p.ETag), ModifiedAt: *p.LastModified}, true, nil
}
