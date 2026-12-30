package errors

import (
	"unicode/utf8"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ToStatus converts err into the gRPC status error a server handler returns; a nil err stays nil. The status carries
// exactly one ErrorDetail holding the Category, Type, permanence, constraint ID and redirect that Details reports for
// err, and its code is chosen by Type alone. The status message names only that classification, so causes, paths,
// tokens and SQL never cross the wire. ToStatus neither logs nor traces: E recorded the error when it was created.
func ToStatus(_ context.Context, err error) error {
	if err == nil {
		return nil
	}
	detail := Details(err)
	st := status.New(codeFor(Type(detail.GetKind())), message(detail))
	withDetail, dErr := st.WithDetails(detail)
	if dErr != nil {
		// Only invalid UTF-8 payload strings fail to marshal. The constructors reject them, and proto unmarshaling already
		// validated payloads restored by FromStatus. The code and message still classify the failure without a cause.
		return st.Err()
	}
	return withDetail.Err()
}

// FromStatus restores the Iceflow classification of an error returned by a gRPC call; a nil err stays nil. Any other
// err becomes an Error whose Category and Type come from its single valid ErrorDetail, or from the gRPC code or context
// error when it has none (see Details for precedence in wrapped or joined errors). A malformed, duplicated, unset,
// unknown or code-inconsistent Iceflow detail, including one with an incomplete redirect payload, becomes a permanent
// CatInternal/TypeInternal protocol failure. The result never wraps err, so transport text cannot reach callers.
// Is(result, ErrPermanent), Is(result, context.Canceled) and Is(result, context.DeadlineExceeded) hold when implied, and
// Details(result) returns the received constraint ID and redirect. When wrapped and classified again, the received
// permanence still belongs only to its original classification.
func FromStatus(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	detail := Details(err)
	// The call number skips this frame so the restored error records the client call site that received err.
	return E(ctx, Category(detail.GetCategory()), Type(detail.GetKind()), &wireError{detail: detail, restored: true}, WithCallNum(3))
}

// FromDetail restores the Error a recorded ErrorDetail d describes, so a failure stored durably is returned with the
// Category, Type, permanence, constraint ID and redirect it was recorded with. It keeps a copy of d and wraps cause,
// and, as for FromStatus, a Canceled or DeadlineExceeded Type implies the matching context error.
//
// Details(result) equals d when cause is a plain diagnostic error that wraps nothing classified, as an fmt.Errorf
// without %w does. Details applies its usual rules to the whole tree, so a cause that wraps classified errors can
// change the result in three ways:
//   - an ErrPermanent, or a permanent received status of d's classification, inside cause makes d's classification
//     permanent;
//   - an IndeterminateCommit or AmbiguousAcquisition inside cause wins over d's classification;
//   - when d has neither a constraint ID nor a redirect, the first error of d's classification inside cause that has
//     either supplies both.
//
// The classification is checked as FromStatus checks a received one: a known Category, and a known Type that the wire
// kind converts to exactly. The payload is checked as the constructors check theirs: a UTF-8 constraint ID and a
// redirect ErrWriteRedirect would accept. Unknown protobuf fields at either boundary are refused. A detail that
// fails either check is a permanent CatInternal/TypeInternal failure instead.
func FromDetail(ctx context.Context, d *pb.ErrorDetail, cause error) Error {
	owned := d.CloneVT()
	c, t := Category(owned.GetCategory()), Type(owned.GetKind())
	if detailCode(owned) == codes.OK {
		return E(ctx, CatInternal, TypeInternal, invalidPayload("recorded error detail without a valid classification and payload", cause), WithCallNum(3))
	}
	return E(ctx, c, t, &wireError{detail: owned, cause: cause}, WithCallNum(3))
}

// Details returns a new copy of the ErrorDetail that ToStatus sends for err, or nil for a nil err. Callers use it to
// route a WriteRedirect to the owner endpoint or to branch on a violated constraint ID; mutating it changes nothing else.
//
// The classification comes from the first error in pre-order (an outer error before the errors it wraps, joined errors
// in order) that is an Error with a transport Category and Type, an error restored by FromStatus, a gRPC status, a
// context error, or any other error that wraps nothing, which is CatInternal/TypeInternal. An IndeterminateCommit or
// AmbiguousAcquisition anywhere in the tree wins instead, so a cleanup, context or conflict error never hides an outcome
// that may have taken effect. The detail is permanent when the chosen error wraps ErrPermanent, when an error wrapping
// it also wraps ErrPermanent directly, as fmt.Errorf("%w: %w", err, ErrPermanent) does, or when it wraps a permanent
// received status with the same classification. ErrPermanent wrapped only by an unrelated error, such as a joined
// cleanup error, does not count, nor does a permanent status of another classification. The constraint ID and redirect
// come from a received or constructed detail with the same classification inside the chosen error.
func Details(err error) *pb.ErrorDetail {
	d, _ := ClassifiedDetails(err)
	return d
}

// ErrInvalidArgument is the canonical permanent request validation failure.
func ErrInvalidArgument(ctx context.Context, cause error) Error {
	return E(ctx, CatRequest, TypeInvalidArgument, Join(cause, ErrPermanent))
}

// ErrUnauthorized is the canonical permanent authorization denial. It crosses the wire as PermissionDenied.
func ErrUnauthorized(ctx context.Context, cause error) Error {
	return E(ctx, CatAuthentication, TypeUnauthorized, Join(cause, ErrPermanent))
}

// ErrUnauthenticated is the canonical permanent authentication failure. It crosses the wire as Unauthenticated. cause
// must not include a credential.
func ErrUnauthenticated(ctx context.Context, cause error) Error {
	return E(ctx, CatAuthentication, TypeUnauthenticated, Join(cause, ErrPermanent))
}

// ErrConstraintViolation is the canonical permanent failure of the table constraint named by constraintID, which
// ToStatus sends and Details returns so callers can branch on it. An empty or invalid UTF-8 constraintID cannot cross
// the wire, so it is a permanent CatInternal/TypeInternal failure instead. Either error wraps cause.
func ErrConstraintViolation(ctx context.Context, constraintID string, cause error) Error {
	if constraintID == "" || !utf8.ValidString(constraintID) {
		return E(ctx, CatInternal, TypeInternal, invalidPayload("constraint violation without a valid constraint ID", cause), WithCallNum(3))
	}
	d := &pb.ErrorDetail{Category: pb.ErrorCategory(CatTable), Kind: pb.ErrorKind(TypeConstraintViolation), Permanent: true, ConstraintId: constraintID}
	return E(ctx, CatTable, TypeConstraintViolation, &wireError{detail: d, cause: cause}, WithCallNum(3))
}

// ErrWriteRedirect is the canonical answer to a write sent to a node that does not own the table. It keeps a copy of
// redirect, which ToStatus sends and Details returns so the caller re-sends the write to the owner endpoint. It is
// permanent because a generic retry would only reach this node again. A redirect without a table namespace and name or
// an owner node ID, process incarnation, nonzero replica ID, endpoint and generation, or with a string that is not
// valid UTF-8, or with unknown protobuf fields, is a permanent CatInternal/TypeInternal failure instead.
// The owner epoch, even zero, is kept exactly.
// Either error wraps cause.
func ErrWriteRedirect(ctx context.Context, redirect *pb.WriteRedirect, cause error) Error {
	// Validate the copy that is kept, so later edits of redirect can neither change nor invalidate it.
	owned := redirect.CloneVT()
	if !validRedirect(owned) {
		return E(ctx, CatInternal, TypeInternal, invalidPayload("write redirect without a valid table and owner", cause), WithCallNum(3))
	}
	d := &pb.ErrorDetail{Category: pb.ErrorCategory(CatTable), Kind: pb.ErrorKind(TypeWriteRedirect), Permanent: true, Redirect: owned}
	return E(ctx, CatTable, TypeWriteRedirect, &wireError{detail: d, cause: cause}, WithCallNum(3))
}

// validRedirect reports whether r names a table and the owning process a caller can route to, using strings that
// marshal and no unknown fields on the redirect, table or owner. A node ID or endpoint does not identify a process,
// so the process incarnation and a nonzero replica ID are required with every other string. The epoch is a counter
// with no specified first value, so any value, including zero, is kept for the cluster and catalog checks to compare.
func validRedirect(r *pb.WriteRedirect) bool {
	t, o := r.GetTable(), r.GetOwner()
	if o.GetReplicaId() == 0 || t == nil || len(r.ProtoReflect().GetUnknown()) != 0 ||
		len(t.ProtoReflect().GetUnknown()) != 0 || len(o.ProtoReflect().GetUnknown()) != 0 {
		return false
	}
	for _, s := range []string{t.GetNamespace(), t.GetName(), o.GetNodeId(), o.GetProcessIncarnation(), o.GetEndpoint(), o.GetGeneration()} {
		if s == "" || !utf8.ValidString(s) {
			return false
		}
	}
	return true
}

// invalidPayload is the cause of the failure a constructor returns for metadata that cannot cross the wire. It wraps
// cause, so the cause's identity and any IndeterminateCommit or AmbiguousAcquisition inside it survive.
func invalidPayload(reason string, cause error) *wireError {
	return &wireError{detail: protocolFailure(), cause: Join(New(reason), cause)}
}

// wireError is the private cause of an Error that carries an owned detail: one restored by FromStatus, or one built
// by a constructor that attaches metadata. It never holds a received error or status, so a restored error exposes
// only the classification message, the sentinels callers branch on and the detail.
type wireError struct {
	detail   *pb.ErrorDetail
	restored bool
	// cause is the producer's error for a locally built error, and nil for a restored one.
	cause error
}

// Error implements error. A local error reports its cause for server diagnostics; ToStatus never sends this text.
func (w *wireError) Error() string {
	if w.cause != nil {
		return w.cause.Error()
	}
	return message(w.detail)
}

// Unwrap exposes the cause, ErrPermanent for retry loops, and the context error a cancellation or deadline
// classification implies.
func (w *wireError) Unwrap() []error {
	var errs []error
	if w.cause != nil {
		errs = append(errs, w.cause)
	}
	if w.detail.GetPermanent() {
		errs = append(errs, ErrPermanent)
	}
	switch Type(w.detail.GetKind()) {
	case TypeCanceled:
		errs = append(errs, context.Canceled)
	case TypeDeadlineExceeded:
		errs = append(errs, context.DeadlineExceeded)
	}
	return errs
}

// message is the only text a converted failure carries: its classification, never a cause.
func message(d *pb.ErrorDetail) string {
	return "iceflow: " + Category(d.GetCategory()).String() + "/" + Type(d.GetKind()).String()
}

// node is one error of a tree flattened in pre-order.
type node struct {
	err error
	// parent is the index of the error that wraps this one, or -1 for the root.
	parent int
	// end is the index just past the subtree rooted at this node.
	end int
	// detail is the classification this error reports itself. It is nil for plain wrappers and ErrPermanent and must
	// not be mutated, because it may belong to a wireError.
	detail *pb.ErrorDetail
	// explicit distinguishes a reported classification from the internal fallback assigned to a plain leaf.
	explicit bool
}

// ClassifiedDetails returns the same caller-owned detail as [Details] and reports whether the selected error
// supplied its classification (including a gRPC status or context error). The boolean is false for a plain leaf's
// internal fallback even when a different branch has a classification. A nil error returns nil, false.
func ClassifiedDetails(err error) (*pb.ErrorDetail, bool) {
	if err == nil {
		return nil, false
	}
	nodes := walk(err, -1, nil)
	sel := choose(nodes)
	chosen := nodes[sel].detail
	if chosen == nil {
		// Every leaf is ErrPermanent, so the tree as a whole is an unclassified internal failure.
		chosen = &pb.ErrorDetail{Category: pb.ErrorCategory(CatInternal), Kind: pb.ErrorKind(TypeInternal)}
	}
	out := &pb.ErrorDetail{Category: chosen.GetCategory(), Kind: chosen.GetKind(), Permanent: permanent(nodes, sel)}
	for _, n := range nodes[sel:nodes[sel].end] {
		d := n.detail
		if d.GetCategory() != out.GetCategory() || d.GetKind() != out.GetKind() {
			continue
		}
		if d.GetConstraintId() != "" || d.GetRedirect() != nil {
			out.ConstraintId = d.GetConstraintId()
			out.Redirect = d.GetRedirect().CloneVT()
			break
		}
	}
	return out, nodes[sel].explicit
}

// walk appends err and every error it wraps to nodes in pre-order. parent is the index of the error wrapping err.
func walk(err error, parent int, nodes []node) []node {
	i := len(nodes)
	// Reserve the pre-order slot; the node is written once its subtree end is known.
	nodes = append(nodes, node{})
	leaf := true
	for _, child := range children(err) {
		if child != nil {
			leaf = false
			nodes = walk(child, i, nodes)
		}
	}
	d, explicit := evidence(err, leaf)
	nodes[i] = node{err: err, parent: parent, end: len(nodes), detail: d, explicit: explicit}
	return nodes
}

// children returns causes for classification. A restored status is a leaf: its Unwrap sentinels serve errors.Is,
// not a second source of classification or permanence. A nil *Error wraps nothing.
func children(err error) []error {
	switch x := err.(type) {
	case *wireError:
		if x.restored {
			return nil
		}
		return x.Unwrap()
	case *Error:
		if x == nil {
			return nil
		}
		return []error{x.Msg}
	case interface{ Unwrap() []error }:
		return x.Unwrap()
	case interface{ Unwrap() error }:
		return []error{x.Unwrap()}
	}
	return nil
}

// evidence returns this node's detail and whether it is explicit. Plain wrappers and ErrPermanent have no detail;
// unclassified leaves get the internal fallback. Context errors are recognized by identity, not text or an Is method.
func evidence(err error, leaf bool) (*pb.ErrorDetail, bool) {
	if c, t, ok := classOf(err); ok {
		return &pb.ErrorDetail{Category: pb.ErrorCategory(c), Kind: pb.ErrorKind(t)}, true
	}
	if w, ok := err.(*wireError); ok {
		return w.detail, true
	}
	if s, ok := err.(interface{ GRPCStatus() *status.Status }); ok {
		if st := s.GRPCStatus(); st != nil {
			return decode(st), true
		}
	}
	switch {
	case !leaf || err == ErrPermanent:
		return nil, false
	case err == context.Canceled:
		return &pb.ErrorDetail{Category: pb.ErrorCategory(CatRequest), Kind: pb.ErrorKind(TypeCanceled)}, true
	case err == context.DeadlineExceeded:
		return &pb.ErrorDetail{Category: pb.ErrorCategory(CatRequest), Kind: pb.ErrorKind(TypeDeadlineExceeded)}, true
	}
	return &pb.ErrorDetail{Category: pb.ErrorCategory(CatInternal), Kind: pb.ErrorKind(TypeInternal)}, false
}

// classOf returns the Category and Type of an Error or non-nil *Error when both are part of the transport taxonomy.
func classOf(err error) (Category, Type, bool) {
	var e Error
	switch x := err.(type) {
	case Error:
		e = x
	case *Error:
		if x == nil {
			return CatUnknown, TypeUnknown, false
		}
		e = *x
	default:
		return CatUnknown, TypeUnknown, false
	}
	c, cOK := e.Category.(Category)
	t, tOK := e.Type.(Type)
	if !cOK || !tOK || !knownCategory(c) || codeFor(t) == codes.OK {
		return CatUnknown, TypeUnknown, false
	}
	return c, t, true
}

// choose returns the index of the node whose classification wins, or the root when no node reports one. The first
// IndeterminateCommit or AmbiguousAcquisition wins anywhere in the tree; otherwise the first classification in pre-order
// wins, so an outer typed error beats the context error it wraps and a primary joined error beats later cleanup errors.
func choose(nodes []node) int {
	first := -1
	for i, n := range nodes {
		switch {
		case n.detail == nil:
		case n.detail.GetKind() == pb.ErrorKind(TypeIndeterminateCommit), n.detail.GetKind() == pb.ErrorKind(TypeAmbiguousAcquisition):
			return i
		case first < 0:
			first = i
		}
	}
	if first < 0 {
		return 0
	}
	return first
}

// permanent reports whether the classification at sel is permanent: sel wraps ErrPermanent, an error wrapping sel
// wraps ErrPermanent directly, or sel is or wraps a permanent detail of its own classification, such as a received
// status. ErrPermanent wrapped only by an unrelated error, such as a joined cleanup error, belongs to that error and
// must not stop retries of this one, and neither does a permanent detail of another classification.
func permanent(nodes []node, sel int) bool {
	want := nodes[sel].detail
	for _, n := range nodes[sel:nodes[sel].end] {
		if n.detail.GetPermanent() && n.detail.GetCategory() == want.GetCategory() && n.detail.GetKind() == want.GetKind() {
			return true
		}
	}
	for m, n := range nodes {
		if n.err != ErrPermanent {
			continue
		}
		if contains(nodes, sel, m) || (n.parent >= 0 && contains(nodes, n.parent, sel)) {
			return true
		}
	}
	return false
}

// contains reports whether nodes[i] lies in the subtree rooted at nodes[root], including root itself.
func contains(nodes []node, root, i int) bool {
	return root <= i && i < nodes[root].end
}

// decode classifies a received status. Only a single well-formed Iceflow detail whose kind matches the status code is
// trusted; any other Iceflow detail is a protocol failure, and a status without one is classified by its code alone.
// Details of other message types are ignored.
func decode(st *status.Status) *pb.ErrorDetail {
	if st.Code() == codes.OK {
		return protocolFailure()
	}
	var found *pb.ErrorDetail
	for _, a := range st.Proto().GetDetails() {
		if !a.MessageIs((*pb.ErrorDetail)(nil)) {
			continue
		}
		if found != nil {
			return protocolFailure()
		}
		found = &pb.ErrorDetail{}
		if err := a.UnmarshalTo(found); err != nil {
			return protocolFailure()
		}
	}
	if found == nil {
		return native(st.Code())
	}
	if detailCode(found) != st.Code() {
		return protocolFailure()
	}
	return found
}

// detailCode returns the wire code for a valid recorded or received detail, or codes.OK for an invalid one.
// Type is narrower than the wire enum, so the kind must survive conversion without aliasing another Type.
func detailCode(d *pb.ErrorDetail) codes.Code {
	t := Type(d.GetKind())
	if !knownCategory(Category(d.GetCategory())) || pb.ErrorKind(t) != d.GetKind() || len(d.ProtoReflect().GetUnknown()) != 0 ||
		!utf8.ValidString(d.GetConstraintId()) || d.GetRedirect() != nil && !validRedirect(d.GetRedirect()) {
		return codes.OK
	}
	return codeFor(t)
}

// protocolFailure classifies an Iceflow detail that cannot be trusted, whether received or built locally. It is
// permanent because the same reply will repeat, and blindly replaying an operation whose outcome cannot be read is
// never safe.
func protocolFailure() *pb.ErrorDetail {
	return &pb.ErrorDetail{Category: pb.ErrorCategory(CatInternal), Kind: pb.ErrorKind(TypeInternal), Permanent: true}
}

// native classifies a status without an Iceflow detail, as produced by gRPC itself, a proxy or a non-Iceflow server.
// Only codes that identify the failure on their own are trusted. The rest are internal, so a bare Aborted, NotFound or
// FailedPrecondition can never fabricate a conflict, a missing table or a redirect.
func native(code codes.Code) *pb.ErrorDetail {
	switch code {
	case codes.Canceled:
		return &pb.ErrorDetail{Category: pb.ErrorCategory(CatRequest), Kind: pb.ErrorKind(TypeCanceled)}
	case codes.DeadlineExceeded:
		return &pb.ErrorDetail{Category: pb.ErrorCategory(CatRequest), Kind: pb.ErrorKind(TypeDeadlineExceeded)}
	case codes.InvalidArgument:
		return &pb.ErrorDetail{Category: pb.ErrorCategory(CatRequest), Kind: pb.ErrorKind(TypeInvalidArgument), Permanent: true}
	case codes.Unimplemented:
		return &pb.ErrorDetail{Category: pb.ErrorCategory(CatRequest), Kind: pb.ErrorKind(TypeUnsupportedOperation), Permanent: true}
	case codes.Unauthenticated:
		return &pb.ErrorDetail{Category: pb.ErrorCategory(CatAuthentication), Kind: pb.ErrorKind(TypeUnauthenticated), Permanent: true}
	case codes.PermissionDenied:
		return &pb.ErrorDetail{Category: pb.ErrorCategory(CatAuthentication), Kind: pb.ErrorKind(TypeUnauthorized), Permanent: true}
	case codes.ResourceExhausted:
		return &pb.ErrorDetail{Category: pb.ErrorCategory(CatResource), Kind: pb.ErrorKind(TypeResourceExhausted)}
	case codes.Unavailable:
		return &pb.ErrorDetail{Category: pb.ErrorCategory(CatResource), Kind: pb.ErrorKind(TypeTemporaryUnavailable)}
	}
	return &pb.ErrorDetail{Category: pb.ErrorCategory(CatInternal), Kind: pb.ErrorKind(TypeInternal)}
}

// knownCategory reports whether c is part of the transport taxonomy.
func knownCategory(c Category) bool {
	return c >= CatRequest && c <= CatInternal
}

// codeFor returns the gRPC code a Type crosses the transport with, or codes.OK when the Type is not part of the
// transport taxonomy. Generic gRPC clients and retry policies act on these codes, so each one is chosen for what such a
// client may safely do without reading the ErrorDetail.
func codeFor(t Type) codes.Code {
	switch t {
	case TypeInvalidArgument, TypeInvalidConstraint:
		return codes.InvalidArgument
	case TypeNotFound:
		return codes.NotFound
	case TypeAlreadyExists:
		return codes.AlreadyExists
	case TypeUnauthorized:
		return codes.PermissionDenied
	case TypeUnauthenticated:
		return codes.Unauthenticated
	case TypePreconditionFailed, TypeIdempotencyMismatch, TypeConstraintViolation, TypeConstraintDependency, TypeCascadeConflict:
		return codes.FailedPrecondition
	case TypeWriteRedirect, TypeStaleOwner, TypeUnsupportedWriteSet:
		// Ownership answers need explicit caller routing or splitting, which generic retry policies never attempt.
		return codes.FailedPrecondition
	case TypeResultExpired, TypeSnapshotExpired, TypeCursorExpired, TypeCursorLost:
		// These resources existed, so NotFound would tell generic clients that the name was never valid.
		return codes.FailedPrecondition
	case TypeConcurrentCommit:
		return codes.Aborted
	case TypeIndeterminateCommit, TypeAmbiguousAcquisition:
		// The outcome is unknown. Aborted would tell generic clients that nothing happened and a replay is safe.
		return codes.Unknown
	case TypeCorruptMetadata, TypeObjectUnavailable:
		return codes.DataLoss
	case TypeUnsupportedOperation, TypeUnsupportedSchema:
		return codes.Unimplemented
	case TypeResourceExhausted:
		return codes.ResourceExhausted
	case TypeTemporaryUnavailable, TypeNoRaftQuorum, TypeIndexUnavailable:
		return codes.Unavailable
	case TypeDeadlineExceeded:
		return codes.DeadlineExceeded
	case TypeCanceled:
		return codes.Canceled
	case TypeInternal:
		return codes.Internal
	}
	return codes.OK
}
