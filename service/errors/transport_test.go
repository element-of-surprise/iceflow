package errors_test

import (
	"fmt"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/google/go-cmp/cmp"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/testing/protocmp"
	"google.golang.org/protobuf/types/known/anypb"
)

func TestToStatus(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	typed := func(c errors.Category, ty errors.Type) error {
		return errors.E(ctx, c, ty, errors.New("cause"))
	}
	secret := errors.New("INSERT INTO keys VALUES ('sk-live-123') failed: open /var/lib/iceflow/keys.db")
	// Failures a server received from another node and returns to its own caller.
	redirected := errors.FromStatus(ctx, statusError(codes.FailedPrecondition, "", packed(t, redirectDetail())))
	constrained := errors.FromStatus(ctx, statusError(codes.FailedPrecondition, "", packed(t, constraintDetail())))
	// The canonical producers mark their failures permanent, so callers route or branch instead of retrying.
	permanentRedirect := redirectDetail()
	permanentRedirect.Permanent = true
	// The owner epoch is a counter with no specified first value, so zero must survive every conversion exactly.
	zeroEpoch := redirectDetail()
	zeroEpoch.Permanent = true
	zeroEpoch.Redirect.Owner.Epoch = 0
	tests := []struct {
		name     string
		err      error
		wantErr  bool
		wantCode codes.Code
		want     *pb.ErrorDetail
		// wantMsg, when set, is the whole status message: the disclosure contract for a cause holding secrets.
		wantMsg string
	}{
		{name: "Success: a nil error stays nil"},
		{name: "Error: InvalidArgument crosses as InvalidArgument", err: typed(errors.CatRequest, errors.TypeInvalidArgument), wantErr: true, wantCode: codes.InvalidArgument, want: detail(pb.ErrorCategory_ERROR_CATEGORY_REQUEST, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, false)},
		{name: "Error: NotFound crosses as NotFound", err: typed(errors.CatCatalog, errors.TypeNotFound), wantErr: true, wantCode: codes.NotFound, want: detail(pb.ErrorCategory_ERROR_CATEGORY_CATALOG, pb.ErrorKind_ERROR_KIND_NOT_FOUND, false)},
		{name: "Error: AlreadyExists crosses as AlreadyExists", err: typed(errors.CatCatalog, errors.TypeAlreadyExists), wantErr: true, wantCode: codes.AlreadyExists, want: detail(pb.ErrorCategory_ERROR_CATEGORY_CATALOG, pb.ErrorKind_ERROR_KIND_ALREADY_EXISTS, false)},
		{name: "Error: Unauthorized crosses as PermissionDenied", err: typed(errors.CatAuthentication, errors.TypeUnauthorized), wantErr: true, wantCode: codes.PermissionDenied, want: detail(pb.ErrorCategory_ERROR_CATEGORY_AUTHENTICATION, pb.ErrorKind_ERROR_KIND_UNAUTHORIZED, false)},
		{name: "Error: PreconditionFailed crosses as FailedPrecondition", err: typed(errors.CatRequest, errors.TypePreconditionFailed), wantErr: true, wantCode: codes.FailedPrecondition, want: detail(pb.ErrorCategory_ERROR_CATEGORY_REQUEST, pb.ErrorKind_ERROR_KIND_PRECONDITION_FAILED, false)},
		{name: "Error: an Internal category keeps a PreconditionFailed type", err: typed(errors.CatInternal, errors.TypePreconditionFailed), wantErr: true, wantCode: codes.FailedPrecondition, want: detail(pb.ErrorCategory_ERROR_CATEGORY_INTERNAL, pb.ErrorKind_ERROR_KIND_PRECONDITION_FAILED, false)},
		{name: "Error: ConcurrentCommit crosses as Aborted", err: typed(errors.CatConflict, errors.TypeConcurrentCommit), wantErr: true, wantCode: codes.Aborted, want: detail(pb.ErrorCategory_ERROR_CATEGORY_CONFLICT, pb.ErrorKind_ERROR_KIND_CONCURRENT_COMMIT, false)},
		{name: "Error: CorruptMetadata crosses as DataLoss", err: typed(errors.CatStorage, errors.TypeCorruptMetadata), wantErr: true, wantCode: codes.DataLoss, want: detail(pb.ErrorCategory_ERROR_CATEGORY_STORAGE, pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA, false)},
		{name: "Error: UnsupportedOperation crosses as Unimplemented", err: typed(errors.CatRequest, errors.TypeUnsupportedOperation), wantErr: true, wantCode: codes.Unimplemented, want: detail(pb.ErrorCategory_ERROR_CATEGORY_REQUEST, pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION, false)},
		{name: "Error: ResourceExhausted crosses as ResourceExhausted", err: typed(errors.CatResource, errors.TypeResourceExhausted), wantErr: true, wantCode: codes.ResourceExhausted, want: detail(pb.ErrorCategory_ERROR_CATEGORY_RESOURCE, pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED, false)},
		{name: "Error: DeadlineExceeded crosses as DeadlineExceeded", err: typed(errors.CatRequest, errors.TypeDeadlineExceeded), wantErr: true, wantCode: codes.DeadlineExceeded, want: detail(pb.ErrorCategory_ERROR_CATEGORY_REQUEST, pb.ErrorKind_ERROR_KIND_DEADLINE_EXCEEDED, false)},
		{name: "Error: IndeterminateCommit crosses as Unknown, never Aborted", err: typed(errors.CatConflict, errors.TypeIndeterminateCommit), wantErr: true, wantCode: codes.Unknown, want: detail(pb.ErrorCategory_ERROR_CATEGORY_CONFLICT, pb.ErrorKind_ERROR_KIND_INDETERMINATE_COMMIT, false)},
		{name: "Error: TemporaryUnavailable crosses as Unavailable", err: typed(errors.CatResource, errors.TypeTemporaryUnavailable), wantErr: true, wantCode: codes.Unavailable, want: detail(pb.ErrorCategory_ERROR_CATEGORY_RESOURCE, pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE, false)},
		{name: "Error: WriteRedirect crosses as FailedPrecondition", err: typed(errors.CatTable, errors.TypeWriteRedirect), wantErr: true, wantCode: codes.FailedPrecondition, want: detail(pb.ErrorCategory_ERROR_CATEGORY_TABLE, pb.ErrorKind_ERROR_KIND_WRITE_REDIRECT, false)},
		{name: "Error: NoRaftQuorum crosses as Unavailable", err: typed(errors.CatResource, errors.TypeNoRaftQuorum), wantErr: true, wantCode: codes.Unavailable, want: detail(pb.ErrorCategory_ERROR_CATEGORY_RESOURCE, pb.ErrorKind_ERROR_KIND_NO_RAFT_QUORUM, false)},
		{name: "Error: StaleOwner crosses as FailedPrecondition", err: typed(errors.CatConflict, errors.TypeStaleOwner), wantErr: true, wantCode: codes.FailedPrecondition, want: detail(pb.ErrorCategory_ERROR_CATEGORY_CONFLICT, pb.ErrorKind_ERROR_KIND_STALE_OWNER, false)},
		{name: "Error: UnsupportedWriteSet crosses as FailedPrecondition", err: typed(errors.CatRequest, errors.TypeUnsupportedWriteSet), wantErr: true, wantCode: codes.FailedPrecondition, want: detail(pb.ErrorCategory_ERROR_CATEGORY_REQUEST, pb.ErrorKind_ERROR_KIND_UNSUPPORTED_WRITE_SET, false)},
		{name: "Error: IdempotencyMismatch crosses as FailedPrecondition", err: typed(errors.CatRequest, errors.TypeIdempotencyMismatch), wantErr: true, wantCode: codes.FailedPrecondition, want: detail(pb.ErrorCategory_ERROR_CATEGORY_REQUEST, pb.ErrorKind_ERROR_KIND_IDEMPOTENCY_MISMATCH, false)},
		{name: "Error: ResultExpired crosses as FailedPrecondition", err: typed(errors.CatQuery, errors.TypeResultExpired), wantErr: true, wantCode: codes.FailedPrecondition, want: detail(pb.ErrorCategory_ERROR_CATEGORY_QUERY, pb.ErrorKind_ERROR_KIND_RESULT_EXPIRED, false)},
		{name: "Error: SnapshotExpired crosses as FailedPrecondition", err: typed(errors.CatQuery, errors.TypeSnapshotExpired), wantErr: true, wantCode: codes.FailedPrecondition, want: detail(pb.ErrorCategory_ERROR_CATEGORY_QUERY, pb.ErrorKind_ERROR_KIND_SNAPSHOT_EXPIRED, false)},
		{name: "Error: ObjectUnavailable crosses as DataLoss", err: typed(errors.CatStorage, errors.TypeObjectUnavailable), wantErr: true, wantCode: codes.DataLoss, want: detail(pb.ErrorCategory_ERROR_CATEGORY_STORAGE, pb.ErrorKind_ERROR_KIND_OBJECT_UNAVAILABLE, false)},
		{name: "Error: CursorExpired crosses as FailedPrecondition", err: typed(errors.CatQuery, errors.TypeCursorExpired), wantErr: true, wantCode: codes.FailedPrecondition, want: detail(pb.ErrorCategory_ERROR_CATEGORY_QUERY, pb.ErrorKind_ERROR_KIND_CURSOR_EXPIRED, false)},
		{name: "Error: CursorLost crosses as FailedPrecondition", err: typed(errors.CatQuery, errors.TypeCursorLost), wantErr: true, wantCode: codes.FailedPrecondition, want: detail(pb.ErrorCategory_ERROR_CATEGORY_QUERY, pb.ErrorKind_ERROR_KIND_CURSOR_LOST, false)},
		{name: "Error: InvalidConstraint crosses as InvalidArgument", err: typed(errors.CatTable, errors.TypeInvalidConstraint), wantErr: true, wantCode: codes.InvalidArgument, want: detail(pb.ErrorCategory_ERROR_CATEGORY_TABLE, pb.ErrorKind_ERROR_KIND_INVALID_CONSTRAINT, false)},
		{name: "Error: ConstraintViolation crosses as FailedPrecondition", err: typed(errors.CatTable, errors.TypeConstraintViolation), wantErr: true, wantCode: codes.FailedPrecondition, want: detail(pb.ErrorCategory_ERROR_CATEGORY_TABLE, pb.ErrorKind_ERROR_KIND_CONSTRAINT_VIOLATION, false)},
		{name: "Error: ConstraintDependency crosses as FailedPrecondition", err: typed(errors.CatTable, errors.TypeConstraintDependency), wantErr: true, wantCode: codes.FailedPrecondition, want: detail(pb.ErrorCategory_ERROR_CATEGORY_TABLE, pb.ErrorKind_ERROR_KIND_CONSTRAINT_DEPENDENCY, false)},
		{name: "Error: CascadeConflict crosses as FailedPrecondition", err: typed(errors.CatTable, errors.TypeCascadeConflict), wantErr: true, wantCode: codes.FailedPrecondition, want: detail(pb.ErrorCategory_ERROR_CATEGORY_TABLE, pb.ErrorKind_ERROR_KIND_CASCADE_CONFLICT, false)},
		{name: "Error: IndexUnavailable crosses as Unavailable", err: typed(errors.CatQuery, errors.TypeIndexUnavailable), wantErr: true, wantCode: codes.Unavailable, want: detail(pb.ErrorCategory_ERROR_CATEGORY_QUERY, pb.ErrorKind_ERROR_KIND_INDEX_UNAVAILABLE, false)},
		{name: "Error: UnsupportedSchema crosses as Unimplemented", err: typed(errors.CatCatalog, errors.TypeUnsupportedSchema), wantErr: true, wantCode: codes.Unimplemented, want: detail(pb.ErrorCategory_ERROR_CATEGORY_CATALOG, pb.ErrorKind_ERROR_KIND_UNSUPPORTED_SCHEMA, false)},
		{name: "Error: AmbiguousAcquisition crosses as Unknown, never Aborted", err: typed(errors.CatConflict, errors.TypeAmbiguousAcquisition), wantErr: true, wantCode: codes.Unknown, want: detail(pb.ErrorCategory_ERROR_CATEGORY_CONFLICT, pb.ErrorKind_ERROR_KIND_AMBIGUOUS_ACQUISITION, false)},
		{name: "Error: Canceled crosses as Canceled", err: typed(errors.CatRequest, errors.TypeCanceled), wantErr: true, wantCode: codes.Canceled, want: detail(pb.ErrorCategory_ERROR_CATEGORY_REQUEST, pb.ErrorKind_ERROR_KIND_CANCELED, false)},
		{name: "Error: Internal crosses as Internal", err: typed(errors.CatInternal, errors.TypeInternal), wantErr: true, wantCode: codes.Internal, want: unclassified()},
		{name: "Error: Unauthenticated crosses as Unauthenticated", err: typed(errors.CatAuthentication, errors.TypeUnauthenticated), wantErr: true, wantCode: codes.Unauthenticated, want: detail(pb.ErrorCategory_ERROR_CATEGORY_AUTHENTICATION, pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED, false)},
		{name: "Error: ErrInvalidArgument is permanent", err: errors.ErrInvalidArgument(ctx, errors.New("page size")), wantErr: true, wantCode: codes.InvalidArgument, want: detail(pb.ErrorCategory_ERROR_CATEGORY_REQUEST, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, true)},
		{name: "Error: ErrUnauthorized is a permanent PermissionDenied", err: errors.ErrUnauthorized(ctx, errors.New("role")), wantErr: true, wantCode: codes.PermissionDenied, want: detail(pb.ErrorCategory_ERROR_CATEGORY_AUTHENTICATION, pb.ErrorKind_ERROR_KIND_UNAUTHORIZED, true)},
		{name: "Error: ErrUnauthenticated is a permanent Unauthenticated", err: errors.ErrUnauthenticated(ctx, errors.New("token")), wantErr: true, wantCode: codes.Unauthenticated, want: detail(pb.ErrorCategory_ERROR_CATEGORY_AUTHENTICATION, pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED, true)},
		{
			name:     "Error: ErrConstraintViolation is permanent, names its constraint and never sends its cause",
			err:      errors.ErrConstraintViolation(ctx, "orders_amount_positive", secret),
			wantErr:  true,
			wantCode: codes.FailedPrecondition,
			want:     constraintDetail(),
			wantMsg:  "iceflow: Table/ConstraintViolation",
		},
		{name: "Error: ErrWriteRedirect is a permanent FailedPrecondition with its table and owner", err: errors.ErrWriteRedirect(ctx, redirectDetail().GetRedirect(), errors.New("not the owner")), wantErr: true, wantCode: codes.FailedPrecondition, want: permanentRedirect},
		{name: "Error: ErrWriteRedirect keeps a zero owner epoch exactly", err: errors.ErrWriteRedirect(ctx, zeroEpoch.GetRedirect(), errors.New("not the owner")), wantErr: true, wantCode: codes.FailedPrecondition, want: zeroEpoch},
		{name: "Error: ErrConstraintViolation without a constraint ID is a permanent Internal failure", err: errors.ErrConstraintViolation(ctx, "", secret), wantErr: true, wantCode: codes.Internal, want: protocolFailure(), wantMsg: "iceflow: Internal/Internal"},
		{name: "Error: ErrConstraintViolation with an invalid UTF-8 constraint ID is a permanent Internal failure", err: errors.ErrConstraintViolation(ctx, "orders\xff", errors.New("cause")), wantErr: true, wantCode: codes.Internal, want: protocolFailure()},
		{name: "Error: ErrWriteRedirect without a redirect is a permanent Internal failure", err: errors.ErrWriteRedirect(ctx, nil, errors.New("cause")), wantErr: true, wantCode: codes.Internal, want: protocolFailure()},
		{name: "Error: ErrWriteRedirect without a table is a permanent Internal failure", err: errors.ErrWriteRedirect(ctx, brokenRedirect(func(r *pb.WriteRedirect) { r.Table = nil }), errors.New("cause")), wantErr: true, wantCode: codes.Internal, want: protocolFailure()},
		{name: "Error: ErrWriteRedirect without a table namespace is a permanent Internal failure", err: errors.ErrWriteRedirect(ctx, brokenRedirect(func(r *pb.WriteRedirect) { r.Table.Namespace = "" }), errors.New("cause")), wantErr: true, wantCode: codes.Internal, want: protocolFailure()},
		{name: "Error: ErrWriteRedirect without a table name is a permanent Internal failure", err: errors.ErrWriteRedirect(ctx, brokenRedirect(func(r *pb.WriteRedirect) { r.Table.Name = "" }), errors.New("cause")), wantErr: true, wantCode: codes.Internal, want: protocolFailure()},
		{name: "Error: ErrWriteRedirect without an owner is a permanent Internal failure", err: errors.ErrWriteRedirect(ctx, brokenRedirect(func(r *pb.WriteRedirect) { r.Owner = nil }), errors.New("cause")), wantErr: true, wantCode: codes.Internal, want: protocolFailure()},
		{name: "Error: ErrWriteRedirect without an owner node ID is a permanent Internal failure", err: errors.ErrWriteRedirect(ctx, brokenRedirect(func(r *pb.WriteRedirect) { r.Owner.NodeId = "" }), errors.New("cause")), wantErr: true, wantCode: codes.Internal, want: protocolFailure()},
		{name: "Error: ErrWriteRedirect without an owner endpoint is a permanent Internal failure", err: errors.ErrWriteRedirect(ctx, brokenRedirect(func(r *pb.WriteRedirect) { r.Owner.Endpoint = "" }), errors.New("cause")), wantErr: true, wantCode: codes.Internal, want: protocolFailure()},
		{name: "Error: ErrWriteRedirect without an owner generation is a permanent Internal failure", err: errors.ErrWriteRedirect(ctx, brokenRedirect(func(r *pb.WriteRedirect) { r.Owner.Generation = "" }), errors.New("cause")), wantErr: true, wantCode: codes.Internal, want: protocolFailure()},
		{name: "Error: ErrWriteRedirect without an owner process incarnation is a permanent Internal failure", err: errors.ErrWriteRedirect(ctx, brokenRedirect(func(r *pb.WriteRedirect) { r.Owner.ProcessIncarnation = "" }), errors.New("cause")), wantErr: true, wantCode: codes.Internal, want: protocolFailure()},
		{name: "Error: ErrWriteRedirect without an owner replica ID is a permanent Internal failure", err: errors.ErrWriteRedirect(ctx, brokenRedirect(func(r *pb.WriteRedirect) { r.Owner.ReplicaId = 0 }), errors.New("cause")), wantErr: true, wantCode: codes.Internal, want: protocolFailure()},
		{name: "Error: ErrWriteRedirect with an invalid UTF-8 owner process incarnation is a permanent Internal failure", err: errors.ErrWriteRedirect(ctx, brokenRedirect(func(r *pb.WriteRedirect) { r.Owner.ProcessIncarnation = "boot\xff" }), errors.New("cause")), wantErr: true, wantCode: codes.Internal, want: protocolFailure()},
		{
			name:     "Error: an unclassified error is Internal and its text never reaches the message",
			err:      secret,
			wantErr:  true,
			wantCode: codes.Internal,
			want:     unclassified(),
			wantMsg:  "iceflow: Internal/Internal",
		},
		{name: "Error: a received redirect is returned with its table and owner", err: redirected, wantErr: true, wantCode: codes.FailedPrecondition, want: redirectDetail()},
		{name: "Error: a received constraint ID is returned", err: constrained, wantErr: true, wantCode: codes.FailedPrecondition, want: constraintDetail()},
	}

	for _, test := range tests {
		got := errors.ToStatus(ctx, test.err)
		switch {
		case got == nil && test.wantErr:
			t.Errorf("TestToStatus(%s): got err == nil, want err != nil", test.name)
			continue
		case got != nil && !test.wantErr:
			t.Errorf("TestToStatus(%s): got err == %s, want err == nil", test.name, got)
			continue
		case got == nil:
			continue
		}

		st, ok := status.FromError(got)
		if !ok {
			t.Errorf("TestToStatus(%s): got %T, want a gRPC status error", test.name, got)
			continue
		}
		// Generic clients act on the code alone: grpc-go's retry policy (csAttempt.shouldRetry) and Azure retry's gRPC
		// Transformer.ErrTransformer both branch on it, and FromStatus rejects a detail whose kind disagrees with it.
		if st.Code() != test.wantCode {
			t.Errorf("TestToStatus(%s): got code %s, want %s", test.name, st.Code(), test.wantCode)
		}
		details := st.Details()
		if len(details) != 1 {
			t.Errorf("TestToStatus(%s): got %d details, want exactly 1 because FromStatus rejects more", test.name, len(details))
			continue
		}
		if diff := cmp.Diff(test.want, details[0], protocmp.Transform()); diff != "" {
			t.Errorf("TestToStatus(%s): detail mismatch (-want +got):\n%s", test.name, diff)
		}
		// Disclosure contract: the whole message is the classification, so no cause text crosses the wire.
		if test.wantMsg != "" && st.Message() != test.wantMsg {
			t.Errorf("TestToStatus(%s): got message %q, want %q", test.name, st.Message(), test.wantMsg)
		}
		// The client facades restore every failed call with FromStatus, so the detail must survive the round trip.
		if diff := cmp.Diff(test.want, errors.Details(errors.FromStatus(ctx, got)), protocmp.Transform()); diff != "" {
			t.Errorf("TestToStatus(%s): round trip mismatch (-want +got):\n%s", test.name, diff)
		}
	}
}

func TestFromStatus(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	// undecodable is the valid constraint detail with its bytes replaced by a truncated varint.
	undecodable := packed(t, constraintDetail())
	undecodable.Value = []byte{0xff}
	unrelated := packed(t, &pb.TableIdentifier{Namespace: "sales", Name: "orders"})
	noReplica := redirectDetail()
	noReplica.Redirect.Owner.ReplicaId = 0
	noTable := redirectDetail()
	noTable.Redirect.Table = nil
	unknownOwner := redirectDetail()
	unknownOwner.Redirect.Owner.ProtoReflect().SetUnknown([]byte{0x78, 1})
	secret := "SELECT key FROM keys WHERE token = 'sk-live-123' -- /var/lib/iceflow/keys.db"

	tests := []struct {
		name    string
		err     error
		wantErr bool
		want    *pb.ErrorDetail
		// wantMsg, when set, is the whole restored message: the disclosure contract for received text holding secrets.
		wantMsg string
	}{
		{name: "Success: a nil error stays nil"},
		{
			name:    "Error: a valid detail restores its classification, permanence and constraint ID but not the status message",
			err:     statusError(codes.FailedPrecondition, secret, packed(t, constraintDetail())),
			wantErr: true,
			want:    constraintDetail(),
			wantMsg: "iceflow: Table/ConstraintViolation",
		},
		{name: "Error: a valid redirect restores its table and owner", err: statusError(codes.FailedPrecondition, "", packed(t, redirectDetail())), wantErr: true, want: redirectDetail()},
		{name: "Error: cannot route to a redirect without a replica", err: statusError(codes.FailedPrecondition, "", packed(t, noReplica)), wantErr: true, want: protocolFailure()},
		{name: "Error: cannot route a redirect without a table", err: statusError(codes.FailedPrecondition, "", packed(t, noTable)), wantErr: true, want: protocolFailure()},
		{name: "Error: unknown qualification on a received redirect owner", err: statusError(codes.FailedPrecondition, "", packed(t, unknownOwner)), wantErr: true, want: protocolFailure()},
		{name: "Error: a valid detail keeps an Internal category with a PreconditionFailed kind", err: statusError(codes.FailedPrecondition, "", packed(t, detail(pb.ErrorCategory_ERROR_CATEGORY_INTERNAL, pb.ErrorKind_ERROR_KIND_PRECONDITION_FAILED, false))), wantErr: true, want: detail(pb.ErrorCategory_ERROR_CATEGORY_INTERNAL, pb.ErrorKind_ERROR_KIND_PRECONDITION_FAILED, false)},
		{name: "Error: a valid Canceled detail matches context.Canceled", err: statusError(codes.Canceled, "", packed(t, detail(pb.ErrorCategory_ERROR_CATEGORY_REQUEST, pb.ErrorKind_ERROR_KIND_CANCELED, false))), wantErr: true, want: detail(pb.ErrorCategory_ERROR_CATEGORY_REQUEST, pb.ErrorKind_ERROR_KIND_CANCELED, false)},
		{name: "Error: a wrapped status is decoded", err: fmt.Errorf("call: %w", statusError(codes.FailedPrecondition, "", packed(t, constraintDetail()))), wantErr: true, want: constraintDetail()},
		{name: "Error: an already restored error keeps its classification and payload", err: errors.FromStatus(ctx, statusError(codes.FailedPrecondition, "", packed(t, redirectDetail()))), wantErr: true, want: redirectDetail()},
		{name: "Error: a permanent received status inside a matching Error stays permanent", err: errors.E(ctx, errors.CatConflict, errors.TypeIndeterminateCommit, statusError(codes.Unknown, "", packed(t, detail(pb.ErrorCategory_ERROR_CATEGORY_CONFLICT, pb.ErrorKind_ERROR_KIND_INDETERMINATE_COMMIT, true)))), wantErr: true, want: detail(pb.ErrorCategory_ERROR_CATEGORY_CONFLICT, pb.ErrorKind_ERROR_KIND_INDETERMINATE_COMMIT, true)},
		{name: "Error: an unrelated detail beside a valid one is ignored", err: statusError(codes.FailedPrecondition, "", unrelated, packed(t, constraintDetail())), wantErr: true, want: constraintDetail()},
		{name: "Error: undecodable detail bytes are a protocol failure", err: statusError(codes.FailedPrecondition, "", undecodable), wantErr: true, want: protocolFailure()},
		{name: "Error: a duplicate detail is a protocol failure", err: statusError(codes.FailedPrecondition, "", packed(t, constraintDetail()), packed(t, constraintDetail())), wantErr: true, want: protocolFailure()},
		{name: "Error: a conflicting second detail is a protocol failure", err: statusError(codes.FailedPrecondition, "", packed(t, constraintDetail()), packed(t, broken(func(d *pb.ErrorDetail) { d.ConstraintId = "orders_customer_exists" }))), wantErr: true, want: protocolFailure()},
		{name: "Error: an unset category is a protocol failure", err: statusError(codes.FailedPrecondition, "", packed(t, broken(func(d *pb.ErrorDetail) { d.Category = pb.ErrorCategory_ERROR_CATEGORY_UNSPECIFIED }))), wantErr: true, want: protocolFailure()},
		{name: "Error: an unknown category is a protocol failure", err: statusError(codes.FailedPrecondition, "", packed(t, broken(func(d *pb.ErrorDetail) { d.Category = pb.ErrorCategory_ERROR_CATEGORY_INTERNAL + 1 }))), wantErr: true, want: protocolFailure()},
		{name: "Error: a negative category is a protocol failure", err: statusError(codes.FailedPrecondition, "", packed(t, broken(func(d *pb.ErrorDetail) { d.Category = -1 }))), wantErr: true, want: protocolFailure()},
		{name: "Error: an unset kind is a protocol failure", err: statusError(codes.FailedPrecondition, "", packed(t, broken(func(d *pb.ErrorDetail) { d.Kind = pb.ErrorKind_ERROR_KIND_UNSPECIFIED }))), wantErr: true, want: protocolFailure()},
		{name: "Error: an unknown kind is a protocol failure", err: statusError(codes.FailedPrecondition, "", packed(t, broken(func(d *pb.ErrorDetail) { d.Kind = pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED + 1 }))), wantErr: true, want: protocolFailure()},
		{name: "Error: a kind that narrows onto a known Type is a protocol failure", err: statusError(codes.FailedPrecondition, "", packed(t, broken(func(d *pb.ErrorDetail) { d.Kind += 1 << 16 }))), wantErr: true, want: protocolFailure()},
		{name: "Error: a negative kind is a protocol failure", err: statusError(codes.FailedPrecondition, "", packed(t, broken(func(d *pb.ErrorDetail) { d.Kind = -1 }))), wantErr: true, want: protocolFailure()},
		{name: "Error: a status code that disagrees with the kind is a protocol failure", err: statusError(codes.Aborted, "", packed(t, constraintDetail())), wantErr: true, want: protocolFailure()},
		{name: "Error: an OK status is a protocol failure", err: fakeStatusError{st: okStatus(packed(t, constraintDetail()))}, wantErr: true, want: protocolFailure()},
		{name: "Error: a bare Canceled status is Canceled", err: statusError(codes.Canceled, ""), wantErr: true, want: detail(pb.ErrorCategory_ERROR_CATEGORY_REQUEST, pb.ErrorKind_ERROR_KIND_CANCELED, false)},
		{name: "Error: a bare DeadlineExceeded status is DeadlineExceeded", err: statusError(codes.DeadlineExceeded, ""), wantErr: true, want: detail(pb.ErrorCategory_ERROR_CATEGORY_REQUEST, pb.ErrorKind_ERROR_KIND_DEADLINE_EXCEEDED, false)},
		{name: "Error: a bare InvalidArgument status is a permanent InvalidArgument", err: statusError(codes.InvalidArgument, ""), wantErr: true, want: detail(pb.ErrorCategory_ERROR_CATEGORY_REQUEST, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, true)},
		{name: "Error: a bare Unimplemented status is a permanent UnsupportedOperation", err: statusError(codes.Unimplemented, ""), wantErr: true, want: detail(pb.ErrorCategory_ERROR_CATEGORY_REQUEST, pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION, true)},
		{name: "Error: a bare Unauthenticated status is a permanent Unauthenticated", err: statusError(codes.Unauthenticated, ""), wantErr: true, want: detail(pb.ErrorCategory_ERROR_CATEGORY_AUTHENTICATION, pb.ErrorKind_ERROR_KIND_UNAUTHENTICATED, true)},
		{name: "Error: a bare PermissionDenied status is a permanent Unauthorized", err: statusError(codes.PermissionDenied, ""), wantErr: true, want: detail(pb.ErrorCategory_ERROR_CATEGORY_AUTHENTICATION, pb.ErrorKind_ERROR_KIND_UNAUTHORIZED, true)},
		{name: "Error: a bare ResourceExhausted status is ResourceExhausted", err: statusError(codes.ResourceExhausted, ""), wantErr: true, want: detail(pb.ErrorCategory_ERROR_CATEGORY_RESOURCE, pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED, false)},
		{name: "Error: a bare Unavailable status is TemporaryUnavailable", err: statusError(codes.Unavailable, ""), wantErr: true, want: detail(pb.ErrorCategory_ERROR_CATEGORY_RESOURCE, pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE, false)},
		{name: "Error: an unrelated detail alone leaves the code to classify", err: statusError(codes.Unavailable, "", unrelated), wantErr: true, want: detail(pb.ErrorCategory_ERROR_CATEGORY_RESOURCE, pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE, false)},
		{name: "Error: a bare Unknown status is Internal", err: statusError(codes.Unknown, ""), wantErr: true, want: unclassified()},
		{name: "Error: a bare Aborted status is Internal, never a conflict", err: statusError(codes.Aborted, ""), wantErr: true, want: unclassified()},
		{name: "Error: a bare NotFound status is Internal", err: statusError(codes.NotFound, ""), wantErr: true, want: unclassified()},
		{name: "Error: a bare AlreadyExists status is Internal", err: statusError(codes.AlreadyExists, ""), wantErr: true, want: unclassified()},
		{name: "Error: a bare FailedPrecondition status is Internal, never a redirect", err: statusError(codes.FailedPrecondition, ""), wantErr: true, want: unclassified()},
		{name: "Error: a bare OutOfRange status is Internal", err: statusError(codes.OutOfRange, ""), wantErr: true, want: unclassified()},
		{name: "Error: a bare DataLoss status is Internal", err: statusError(codes.DataLoss, ""), wantErr: true, want: unclassified()},
		{name: "Error: a bare Internal status is Internal without its message", err: statusError(codes.Internal, secret), wantErr: true, want: unclassified(), wantMsg: "iceflow: Internal/Internal"},
		{name: "Error: a context cancellation is Canceled", err: context.Canceled, wantErr: true, want: detail(pb.ErrorCategory_ERROR_CATEGORY_REQUEST, pb.ErrorKind_ERROR_KIND_CANCELED, false)},
		{name: "Error: a wrapped context deadline is DeadlineExceeded", err: fmt.Errorf("dial: %w", context.DeadlineExceeded), wantErr: true, want: detail(pb.ErrorCategory_ERROR_CATEGORY_REQUEST, pb.ErrorKind_ERROR_KIND_DEADLINE_EXCEEDED, false)},
		{name: "Error: an unknown native error is Internal without its text", err: errors.New(secret), wantErr: true, want: unclassified(), wantMsg: "iceflow: Internal/Internal"},
	}

	for _, test := range tests {
		got := errors.FromStatus(ctx, test.err)
		switch {
		case got == nil && test.wantErr:
			t.Errorf("TestFromStatus(%s): got err == nil, want err != nil", test.name)
			continue
		case got != nil && !test.wantErr:
			t.Errorf("TestFromStatus(%s): got err == %s, want err == nil", test.name, got)
			continue
		case got == nil:
			continue
		}

		// Callers branch on the restored Category and Type: a WriteRedirect is re-sent to its owner, and an
		// IndeterminateCommit is resolved by lookup, never replayed (DESIGN.md, transaction outcome states).
		e, ok := errors.AsType[errors.Error](got)
		if !ok || e.Category != errors.Category(test.want.GetCategory()) || e.Type != errors.Type(test.want.GetKind()) {
			t.Errorf("TestFromStatus(%s): got %T classified %v/%v, want an Error classified %s/%s", test.name, got, e.Category, e.Type, test.want.GetCategory(), test.want.GetKind())
		}
		// Azure retry's (*Backoff).Retry stops retrying on errors.Is(err, ErrPermanent).
		if errors.Is(got, errors.ErrPermanent) != test.want.GetPermanent() {
			t.Errorf("TestFromStatus(%s): got Is(ErrPermanent) == %t, want %t", test.name, !test.want.GetPermanent(), test.want.GetPermanent())
		}
		// Callers of the client facades tell their own cancellation and deadline apart from server failures with
		// errors.Is, as with any context-aware Go API; FromStatus documents this contract.
		if errors.Is(got, context.Canceled) != (test.want.GetKind() == pb.ErrorKind_ERROR_KIND_CANCELED) {
			t.Errorf("TestFromStatus(%s): got Is(context.Canceled) == %t, want the opposite", test.name, errors.Is(got, context.Canceled))
		}
		if errors.Is(got, context.DeadlineExceeded) != (test.want.GetKind() == pb.ErrorKind_ERROR_KIND_DEADLINE_EXCEEDED) {
			t.Errorf("TestFromStatus(%s): got Is(context.DeadlineExceeded) == %t, want the opposite", test.name, errors.Is(got, context.DeadlineExceeded))
		}
		if diff := cmp.Diff(test.want, errors.Details(got), protocmp.Transform()); diff != "" {
			t.Errorf("TestFromStatus(%s): detail mismatch (-want +got):\n%s", test.name, diff)
		}
		// Disclosure contract: the whole message is the classification, so no received text reaches the caller.
		if test.wantMsg != "" && got.Error() != test.wantMsg {
			t.Errorf("TestFromStatus(%s): got message %q, want %q", test.name, got.Error(), test.wantMsg)
		}
	}
}

func TestFromDetail(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	cause := errors.New("attempt 1 of transaction t failed")
	indeterminate := errors.E(ctx, errors.CatConflict, errors.TypeIndeterminateCommit, errors.New("pointer swap timed out"))

	tests := []struct {
		name string
		d    *pb.ErrorDetail
		// cause is the error FromDetail wraps, the plain diagnostic cause when nil.
		cause error
		want  *pb.ErrorDetail
	}{
		{name: "Error: a constraint violation keeps its constraint ID", d: constraintDetail(), want: constraintDetail()},
		{name: "Error: a retryable redirect keeps its table, owner and permanence", d: redirectDetail(), want: redirectDetail()},
		{
			name: "Error: a retryable constraint violation stays retryable",
			d:    broken(func(d *pb.ErrorDetail) { d.Permanent = false }),
			want: broken(func(d *pb.ErrorDetail) { d.Permanent = false }),
		},
		{
			name: "Error: a constraint ID on another classification is kept",
			d: broken(func(d *pb.ErrorDetail) {
				d.Category, d.Kind = pb.ErrorCategory_ERROR_CATEGORY_REQUEST, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT
			}),
			want: broken(func(d *pb.ErrorDetail) {
				d.Category, d.Kind = pb.ErrorCategory_ERROR_CATEGORY_REQUEST, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT
			}),
		},
		{
			name: "Error: a constraint ID and a redirect are both kept",
			d:    broken(func(d *pb.ErrorDetail) { d.Redirect = redirectDetail().GetRedirect() }),
			want: broken(func(d *pb.ErrorDetail) { d.Redirect = redirectDetail().GetRedirect() }),
		},
		{
			name: "Error: a Canceled detail matches context.Canceled",
			d:    detail(pb.ErrorCategory_ERROR_CATEGORY_REQUEST, pb.ErrorKind_ERROR_KIND_CANCELED, false),
			want: detail(pb.ErrorCategory_ERROR_CATEGORY_REQUEST, pb.ErrorKind_ERROR_KIND_CANCELED, false),
		},
		{
			name: "Error: a DeadlineExceeded detail matches context.DeadlineExceeded",
			d:    detail(pb.ErrorCategory_ERROR_CATEGORY_REQUEST, pb.ErrorKind_ERROR_KIND_DEADLINE_EXCEEDED, false),
			want: detail(pb.ErrorCategory_ERROR_CATEGORY_REQUEST, pb.ErrorKind_ERROR_KIND_DEADLINE_EXCEEDED, false),
		},
		{
			name: "Error: a retryable TemporaryUnavailable stays retryable",
			d:    detail(pb.ErrorCategory_ERROR_CATEGORY_RESOURCE, pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE, false),
			want: detail(pb.ErrorCategory_ERROR_CATEGORY_RESOURCE, pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE, false),
		},
		{
			name: "Error: a permanent authorization denial stays permanent",
			d:    detail(pb.ErrorCategory_ERROR_CATEGORY_AUTHENTICATION, pb.ErrorKind_ERROR_KIND_UNAUTHORIZED, true),
			want: detail(pb.ErrorCategory_ERROR_CATEGORY_AUTHENTICATION, pb.ErrorKind_ERROR_KIND_UNAUTHORIZED, true),
		},
		{
			name:  "Error: an IndeterminateCommit cause still wins over the recorded classification",
			d:     broken(func(d *pb.ErrorDetail) { d.Permanent = false }),
			cause: indeterminate,
			want:  detail(pb.ErrorCategory_ERROR_CATEGORY_CONFLICT, pb.ErrorKind_ERROR_KIND_INDETERMINATE_COMMIT, false),
		},
		{name: "Error: a nil detail is a protocol failure", want: protocolFailure()},
		{name: "Error: an unset category is a protocol failure", d: broken(func(d *pb.ErrorDetail) { d.Category = pb.ErrorCategory_ERROR_CATEGORY_UNSPECIFIED }), want: protocolFailure()},
		{name: "Error: an unknown category is a protocol failure", d: broken(func(d *pb.ErrorDetail) { d.Category = pb.ErrorCategory_ERROR_CATEGORY_INTERNAL + 1 }), want: protocolFailure()},
		{name: "Error: an unset kind is a protocol failure", d: broken(func(d *pb.ErrorDetail) { d.Kind = pb.ErrorKind_ERROR_KIND_UNSPECIFIED }), want: protocolFailure()},
		{name: "Error: a kind that narrows onto a known Type is a protocol failure", d: broken(func(d *pb.ErrorDetail) { d.Kind += 1 << 16 }), want: protocolFailure()},
		{name: "Error: a constraint ID that is not UTF-8 is a protocol failure", d: broken(func(d *pb.ErrorDetail) { d.ConstraintId = "\xff" }), want: protocolFailure()},
		{name: "Error: unknown qualification on a recorded detail", d: broken(func(d *pb.ErrorDetail) {
			d.ProtoReflect().SetUnknown([]byte{0x78, 1})
		}), want: protocolFailure()},
		{
			name: "Error: a redirect without an owner is a protocol failure",
			d:    &pb.ErrorDetail{Category: pb.ErrorCategory_ERROR_CATEGORY_TABLE, Kind: pb.ErrorKind_ERROR_KIND_WRITE_REDIRECT, Redirect: brokenRedirect(func(r *pb.WriteRedirect) { r.Owner = nil })},
			want: protocolFailure(),
		},
	}
	for _, test := range tests {
		c := test.cause
		if c == nil {
			c = cause
		}
		got := errors.FromDetail(ctx, test.d, c)
		if diff := cmp.Diff(test.want, errors.Details(got), protocmp.Transform()); diff != "" {
			t.Errorf("TestFromDetail(%s): detail mismatch (-want +got):\n%s", test.name, diff)
		}
		if !errors.Is(got, c) {
			t.Errorf("TestFromDetail(%s): the restored error does not wrap its cause", test.name)
		}
		if errors.Is(got, errors.ErrPermanent) != test.want.GetPermanent() {
			t.Errorf("TestFromDetail(%s): got Is(ErrPermanent) == %t, want %t", test.name, errors.Is(got, errors.ErrPermanent), test.want.GetPermanent())
		}
		if errors.Is(got, context.Canceled) != (test.want.GetKind() == pb.ErrorKind_ERROR_KIND_CANCELED) {
			t.Errorf("TestFromDetail(%s): got Is(context.Canceled) == %t, want the opposite", test.name, errors.Is(got, context.Canceled))
		}
		if errors.Is(got, context.DeadlineExceeded) != (test.want.GetKind() == pb.ErrorKind_ERROR_KIND_DEADLINE_EXCEEDED) {
			t.Errorf("TestFromDetail(%s): got Is(context.DeadlineExceeded) == %t, want the opposite", test.name, errors.Is(got, context.DeadlineExceeded))
		}
	}
}

func TestDetails(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	notFound := errors.E(ctx, errors.CatCatalog, errors.TypeNotFound, errors.New("table missing"))
	conflict := errors.E(ctx, errors.CatConflict, errors.TypeConcurrentCommit, errors.New("lost the publication race"))
	indeterminate := errors.E(ctx, errors.CatConflict, errors.TypeIndeterminateCommit, errors.New("pointer swap timed out"))
	ambiguous := errors.E(ctx, errors.CatResource, errors.TypeAmbiguousAcquisition, errors.New("lease reply lost"))
	cleanup := errors.E(ctx, errors.CatStorage, errors.TypeTemporaryUnavailable, errors.New("delete staging file"))
	redirected := errors.FromStatus(ctx, statusError(codes.FailedPrecondition, "", packed(t, redirectDetail())))
	violation := errors.New("amount is negative")
	restoredViolation := errors.FromStatus(ctx, statusError(codes.FailedPrecondition, "", packed(t, constraintDetail())))
	routeCause := errors.New("table owned by node-2")
	routed := redirectDetail().GetRedirect()
	produced := errors.ErrWriteRedirect(ctx, routed, routeCause)
	// Editing the producer's redirect after construction must not change the error.
	routed.Table.Name = "edited"
	routed.Owner.Endpoint = "edited"
	permanentRedirect := redirectDetail()
	permanentRedirect.Permanent = true

	tests := []struct {
		name string
		err  error
		want *pb.ErrorDetail
		// cause, when set, must stay reachable from err with Is.
		cause    error
		fallback bool
	}{
		{name: "Success: a nil error has no detail", fallback: true},
		{name: "Success: an Error value reports its classification", err: notFound, want: detail(pb.ErrorCategory_ERROR_CATEGORY_CATALOG, pb.ErrorKind_ERROR_KIND_NOT_FOUND, false)},
		{name: "Success: an Error pointer reports its classification", err: &notFound, want: detail(pb.ErrorCategory_ERROR_CATEGORY_CATALOG, pb.ErrorKind_ERROR_KIND_NOT_FOUND, false)},
		{name: "Success: a nil Error pointer is Internal", err: (*errors.Error)(nil), want: unclassified(), fallback: true},
		{name: "Success: a wrapped Error keeps its classification", err: fmt.Errorf("load orders: %w", notFound), want: detail(pb.ErrorCategory_ERROR_CATEGORY_CATALOG, pb.ErrorKind_ERROR_KIND_NOT_FOUND, false)},
		{name: "Success: ErrPermanent wrapped beside an Error makes it permanent", err: fmt.Errorf("%w: %w", notFound, errors.ErrPermanent), want: detail(pb.ErrorCategory_ERROR_CATEGORY_CATALOG, pb.ErrorKind_ERROR_KIND_NOT_FOUND, true)},
		{name: "Success: the first joined Error wins over a later cleanup Error", err: errors.Join(notFound, cleanup), want: detail(pb.ErrorCategory_ERROR_CATEGORY_CATALOG, pb.ErrorKind_ERROR_KIND_NOT_FOUND, false)},
		{name: "Success: an unclassified first error wins over a classified cleanup Error", err: errors.Join(errors.New("write failed"), cleanup), want: unclassified(), fallback: true},
		{name: "Success: a permanent cleanup Error does not make the primary permanent", err: errors.Join(conflict, errors.ErrInvalidArgument(ctx, errors.New("cleanup key"))), want: detail(pb.ErrorCategory_ERROR_CATEGORY_CONFLICT, pb.ErrorKind_ERROR_KIND_CONCURRENT_COMMIT, false)},
		{name: "Success: ErrPermanent wrapped beside a cleanup error belongs to the cleanup", err: errors.Join(conflict, fmt.Errorf("%w: %w", errors.New("close lease"), errors.ErrPermanent)), want: detail(pb.ErrorCategory_ERROR_CATEGORY_CONFLICT, pb.ErrorKind_ERROR_KIND_CONCURRENT_COMMIT, false)},
		{name: "Success: an IndeterminateCommit wins over an earlier conflict", err: errors.Join(conflict, indeterminate), want: detail(pb.ErrorCategory_ERROR_CATEGORY_CONFLICT, pb.ErrorKind_ERROR_KIND_INDETERMINATE_COMMIT, false)},
		{name: "Success: an IndeterminateCommit wins over the cancellation that interrupted it", err: errors.Join(context.Canceled, indeterminate), want: detail(pb.ErrorCategory_ERROR_CATEGORY_CONFLICT, pb.ErrorKind_ERROR_KIND_INDETERMINATE_COMMIT, false)},
		{name: "Success: an AmbiguousAcquisition inside another Error wins", err: errors.E(ctx, errors.CatResource, errors.TypeTemporaryUnavailable, fmt.Errorf("acquire lease: %w", ambiguous)), want: detail(pb.ErrorCategory_ERROR_CATEGORY_RESOURCE, pb.ErrorKind_ERROR_KIND_AMBIGUOUS_ACQUISITION, false)},
		{name: "Success: an indeterminate override keeps ErrPermanent wrapped above both errors", err: fmt.Errorf("%w: %w", errors.Join(conflict, indeterminate), errors.ErrPermanent), want: detail(pb.ErrorCategory_ERROR_CATEGORY_CONFLICT, pb.ErrorKind_ERROR_KIND_INDETERMINATE_COMMIT, true)},
		{name: "Success: an outer Error wins over the cancellation it wraps", err: errors.E(ctx, errors.CatConflict, errors.TypeConcurrentCommit, fmt.Errorf("publish: %w", context.Canceled)), want: detail(pb.ErrorCategory_ERROR_CATEGORY_CONFLICT, pb.ErrorKind_ERROR_KIND_CONCURRENT_COMMIT, false)},
		{name: "Success: a wrapped cancellation is Canceled", err: fmt.Errorf("scan: %w", context.Canceled), want: detail(pb.ErrorCategory_ERROR_CATEGORY_REQUEST, pb.ErrorKind_ERROR_KIND_CANCELED, false)},
		{name: "Success: a wrapped deadline is DeadlineExceeded", err: fmt.Errorf("scan: %w", context.DeadlineExceeded), want: detail(pb.ErrorCategory_ERROR_CATEGORY_REQUEST, pb.ErrorKind_ERROR_KIND_DEADLINE_EXCEEDED, false)},
		{name: "Success: an unclassified error is Internal", err: errors.New("disk full"), want: unclassified(), fallback: true},
		{name: "Success: an Error outside the taxonomy is Internal", err: errors.E(ctx, errors.CatUnknown, errors.TypeUnknown, errors.New("unclassified")), want: unclassified(), fallback: true},
		{name: "Success: ErrPermanent alone is a permanent Internal", err: errors.ErrPermanent, want: protocolFailure(), fallback: true},
		{name: "Success: a received status reports its detail", err: statusError(codes.FailedPrecondition, "", packed(t, constraintDetail())), want: constraintDetail()},
		{name: "Success: a wrapped restored redirect keeps its table and owner", err: fmt.Errorf("insert: %w", redirected), want: redirectDetail()},
		{name: "Success: a payload is not copied to another classification", err: errors.E(ctx, errors.CatConflict, errors.TypeStaleOwner, fmt.Errorf("route: %w", redirected)), want: detail(pb.ErrorCategory_ERROR_CATEGORY_CONFLICT, pb.ErrorKind_ERROR_KIND_STALE_OWNER, false)},
		{name: "Success: restoring a status before wrapping does not transfer its permanence", err: errors.E(ctx, errors.CatConflict, errors.TypeConcurrentCommit, fmt.Errorf("cleanup: %w", restoredViolation)), want: detail(pb.ErrorCategory_ERROR_CATEGORY_CONFLICT, pb.ErrorKind_ERROR_KIND_CONCURRENT_COMMIT, false)},
		{name: "Success: ErrWriteRedirect keeps its own copy of the redirect and its cause", err: produced, want: permanentRedirect, cause: routeCause},
		{name: "Success: ErrConstraintViolation keeps its constraint ID and cause", err: errors.ErrConstraintViolation(ctx, "orders_amount_positive", violation), want: constraintDetail(), cause: violation},
		{name: "Success: an incomplete redirect is a permanent Internal failure that keeps its cause", err: errors.ErrWriteRedirect(ctx, &pb.WriteRedirect{}, routeCause), want: protocolFailure(), cause: routeCause},
		{name: "Success: an invalid constraint ID keeps an IndeterminateCommit cause", err: errors.ErrConstraintViolation(ctx, "", indeterminate), want: detail(pb.ErrorCategory_ERROR_CATEGORY_CONFLICT, pb.ErrorKind_ERROR_KIND_INDETERMINATE_COMMIT, true), cause: indeterminate},
		{name: "Success: a permanent status with another classification inside an Error does not make it permanent", err: errors.E(ctx, errors.CatConflict, errors.TypeConcurrentCommit, fmt.Errorf("cleanup: %w", statusError(codes.FailedPrecondition, "", packed(t, constraintDetail())))), want: detail(pb.ErrorCategory_ERROR_CATEGORY_CONFLICT, pb.ErrorKind_ERROR_KIND_CONCURRENT_COMMIT, false)},
		{name: "Success: a permanent joined status with the same classification does not make the first Error permanent", err: errors.Join(conflict, statusError(codes.Aborted, "", packed(t, detail(pb.ErrorCategory_ERROR_CATEGORY_CONFLICT, pb.ErrorKind_ERROR_KIND_CONCURRENT_COMMIT, true)))), want: detail(pb.ErrorCategory_ERROR_CATEGORY_CONFLICT, pb.ErrorKind_ERROR_KIND_CONCURRENT_COMMIT, false)},
	}

	for _, test := range tests {
		// Producers keep branching on the cause they wrapped, as Is promises for any wrapping error.
		if test.cause != nil && !errors.Is(test.err, test.cause) {
			t.Errorf("TestDetails(%s): got Is(err, cause) == false, want true", test.name)
		}
		got, explicit := errors.ClassifiedDetails(test.err)
		if explicit == test.fallback {
			t.Errorf("TestDetails(%s): explicit = %v, want %v", test.name, explicit, !test.fallback)
		}
		if diff := cmp.Diff(test.want, got, protocmp.Transform()); diff != "" {
			t.Errorf("TestDetails(%s): detail mismatch (-want +got):\n%s", test.name, diff)
			continue
		}
		if got == nil {
			continue
		}
		// Callers may edit the returned detail, for example while routing a redirect, and the error must not change.
		got.Kind = pb.ErrorKind_ERROR_KIND_INTERNAL
		got.ConstraintId = "edited"
		if owner := got.GetRedirect().GetOwner(); owner != nil {
			owner.Endpoint = "edited"
		}
		if diff := cmp.Diff(test.want, errors.Details(test.err), protocmp.Transform()); diff != "" {
			t.Errorf("TestDetails(%s): editing a returned detail changed the error (-want +got):\n%s", test.name, diff)
		}
	}
}

// detail returns a detail with the given classification and no payload.
func detail(c pb.ErrorCategory, k pb.ErrorKind, permanent bool) *pb.ErrorDetail {
	return &pb.ErrorDetail{Category: c, Kind: k, Permanent: permanent}
}

// unclassified is the detail of a failure that nothing in the error classifies.
func unclassified() *pb.ErrorDetail {
	return detail(pb.ErrorCategory_ERROR_CATEGORY_INTERNAL, pb.ErrorKind_ERROR_KIND_INTERNAL, false)
}

// protocolFailure is the detail of a failure whose classification cannot be trusted.
func protocolFailure() *pb.ErrorDetail {
	return detail(pb.ErrorCategory_ERROR_CATEGORY_INTERNAL, pb.ErrorKind_ERROR_KIND_INTERNAL, true)
}

// constraintDetail is a valid detail for a permanent violation of a named constraint.
func constraintDetail() *pb.ErrorDetail {
	return &pb.ErrorDetail{Category: pb.ErrorCategory_ERROR_CATEGORY_TABLE, Kind: pb.ErrorKind_ERROR_KIND_CONSTRAINT_VIOLATION, Permanent: true, ConstraintId: "orders_amount_positive"}
}

// broken returns constraintDetail with the one change edit makes.
func broken(edit func(d *pb.ErrorDetail)) *pb.ErrorDetail {
	d := constraintDetail()
	edit(d)
	return d
}

// brokenRedirect returns the redirect of redirectDetail with the one change edit makes.
func brokenRedirect(edit func(r *pb.WriteRedirect)) *pb.WriteRedirect {
	r := redirectDetail().GetRedirect()
	edit(r)
	return r
}

// redirectDetail is a valid WriteRedirect detail with every table and owner field a client routes on.
func redirectDetail() *pb.ErrorDetail {
	return &pb.ErrorDetail{
		Category: pb.ErrorCategory_ERROR_CATEGORY_TABLE,
		Kind:     pb.ErrorKind_ERROR_KIND_WRITE_REDIRECT,
		Redirect: &pb.WriteRedirect{
			Table: &pb.TableIdentifier{Namespace: "sales", Name: "orders"},
			Owner: &pb.Owner{NodeId: "node-2", ProcessIncarnation: "boot-7", ReplicaId: 3, Endpoint: "node-2.iceflow.internal:7443", Generation: "gen-11", Epoch: 5},
		},
	}
}

// packed returns m as a status detail.
func packed(t *testing.T, m proto.Message) *anypb.Any {
	t.Helper()
	a, err := anypb.New(m)
	if err != nil {
		t.Fatalf("anypb.New(%T): %s", m, err)
	}
	return a
}

// statusError returns the error a gRPC call fails with when the server replies with code, msg and details.
func statusError(code codes.Code, msg string, details ...*anypb.Any) error {
	p := status.New(code, msg).Proto()
	p.Details = details
	return status.FromProto(p).Err()
}

// okStatus returns a status that reports success while carrying details, which no conforming server sends.
func okStatus(details ...*anypb.Any) *status.Status {
	p := status.New(codes.OK, "").Proto()
	p.Details = details
	return status.FromProto(p)
}

// fakeStatusError fails with any status. A real status error cannot carry OK, because status.Status.Err returns nil.
type fakeStatusError struct {
	st *status.Status
}

// Error implements error.
func (f fakeStatusError) Error() string {
	return f.st.Message()
}

// GRPCStatus returns the status the fake fails with.
func (f fakeStatusError) GRPCStatus() *status.Status {
	return f.st
}
