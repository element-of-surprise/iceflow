package catalog

import (
	"bytes"
	"math"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"google.golang.org/protobuf/proto"
)

// writerAdmission holds caller-validated evidence of one first control writer: the immutable intent, its exact
// live registration and the original admitting status bytes. The paired sizing path also borrows the exact
// registry predecessor bytes. It neither owns a ticket nor records target observation.
type writerAdmission struct {
	intent        *storage.IntentRecord
	row           *storage.Registration
	prior         []byte
	registryPrior []byte
}

// check compares proposed or captured bytes to the NEW status this build of Pin would write. It must not be used to
// authenticate or reconstruct stored bytes from an earlier writer. The registration's intent reference must
// already have been checked against the confirmed immutable bytes, and its insertion validated.
// The check does not read the actual status or registry, reserve funds, enroll a request or send anything.
func (w writerAdmission) check(ctx context.Context, body []byte) error {
	want, err := w.statusBody(ctx)
	if err != nil {
		return err
	}
	if !bytes.Equal(want, body) {
		return unsupported(ctx, "writer status is not the exact registered transition to NEW")
	}
	return nil
}

// statusBody builds the prospective NEW bytes for local sizing before either mutable replacement is sent.
// It returns a fresh slice and neither changes the supplied evidence nor provides a target condition or budget.
func (w writerAdmission) statusBody(ctx context.Context) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	v, g := w.intent, w.row
	if v.GetExecutionMode() != storage.ExecutionMode_EXECUTION_MODE_PUBLICATION || v.GetAttemptId() != 1 || v.GetCreatedAt() == nil ||
		v.GetReservationTicketId() == "" || g.GetKind() != storage.RegistrationKind_REGISTRATION_KIND_WRITER || g.GetState() != storage.RegistrationState_REGISTRATION_STATE_LIVE ||
		g.GetAttempt().GetIntent() == nil || g.Attempt.TransactionId != v.TransactionId || g.Attempt.AttemptId != 1 ||
		g.Id != v.RegistrationId || g.Incarnation != v.RegistrationIncarnation {
		return nil, unsupported(ctx, "status comparison requires one ticket-bound writer registration and intent")
	}
	var st storage.StatusRecord
	if err := decodeRecord(ctx, w.prior, &st); err != nil {
		return nil, codecError(ctx, errors.CatStorage, errors.TypeCorruptMetadata, err)
	}
	if st.TransactionId != v.TransactionId || st.RequestDigest != v.RequestDigest || st.ExecutionMode != v.ExecutionMode ||
		st.GetActiveAttempt() != 1 || len(st.Attempts) != 1 || st.Attempts[0].Phase != storage.AttemptPhase_ATTEMPT_PHASE_ADMITTING {
		return nil, unsupported(ctx, "writer status is not the matching first admitting attempt")
	}
	if st.Revision >= math.MaxUint64-1 {
		return nil, unsupported(ctx, "writer status has no revision left for termination after admission")
	}
	a := st.Attempts[0]
	a.Phase = storage.AttemptPhase_ATTEMPT_PHASE_NEW
	a.Execution = &storage.AttemptExecution{RegistrationId: g.Id, Intent: proto.CloneOf(g.Attempt.Intent), BaseEtag: v.BaseEtag}
	a.UpdatedAt = v.CreatedAt
	st.Revision++
	return encode(ctx, &st)
}
