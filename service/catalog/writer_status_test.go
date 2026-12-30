package catalog

import (
	"math"
	"strings"
	"testing"
	"time"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"google.golang.org/protobuf/proto"
)

// TestWriterAdmissionStatus checks one candidate against supplied writer evidence in memory. Matching bytes prove
// neither persisted insertion nor status admission. A changed execution fact or unrelated status change is refused.
func TestWriterAdmissionStatus(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name, change string
		wantErr      bool
	}{
		{"Success: exact status bound to writer row and intent", "", false},
		{"Success: one status revision remains after NEW", "exact", false},
		{"Error: no revision remains after NEW", "exhausted", true},
		{"Error: request digest changed", "request", true},
		{"Error: intent digest changed", "intent", true},
		{"Error: candidate status advances twice", "revision", true},
		{"Error: writer base version changed", "base", true},
		{"Error: status selects another registration", "id", true},
		{"Error: status timestamp differs from issuer's time", "time", true},
		{"Error: a read registration is not a writer", "reader", true},
		{"Error: candidate follows a row with an ID different from the intent", "row-id", true},
		{"Error: matching row belongs to another incarnation", "incarnation", true},
		{"Error: registration belongs to another transaction", "row-tx", true},
		{"Error: registration belongs to a later attempt", "row-attempt", true},
		{"Error: writer intent has no reservation", "ticket", true},
		{"Error: prior binds a different request", "prior-request", true},
		{"Error: prior belongs to another transaction", "prior-tx", true},
		{"Error: an otherwise matching registration is closing", "closing", true},
		{"Error: another NEW cannot follow an already admitted status", "already-new", true},
	}
	for _, test := range tests {
		ctx := t.Context()
		cfg := hpConfig{kind: model.KindDrainMember, mode: storage.ExecutionMode_EXECUTION_MODE_PUBLICATION}
		f := newHPFixture(t, ctx, cfg)
		m, base := f.manifest(t, ctx, hpWriter, true)
		v := f.intent(t, ctx, m, base, hpID(), f.reservation.HolderIncarnation, true)
		g := hpReader(m, base, v)
		g.Kind = storage.RegistrationKind_REGISTRATION_KIND_WRITER
		var st storage.StatusRecord
		if err := decodeRecord(ctx, f.admitting, &st); err != nil {
			t.Fatal(err)
		}
		if test.change == "exact" {
			st.Revision = math.MaxUint64 - 2
		} else if test.change == "exhausted" {
			st.Revision = math.MaxUint64 - 1
		}
		if test.change == "prior-request" {
			st.RequestDigest = strings.Repeat("3", 64)
		} else if test.change == "prior-tx" {
			st.TransactionId = strings.Repeat("a", 64)
		}
		w := writerAdmission{intent: v, row: g, prior: hpEncode(t, ctx, &st)}
		st.Revision++
		a := st.Attempts[0]
		a.Phase, a.UpdatedAt = storage.AttemptPhase_ATTEMPT_PHASE_NEW, proto.CloneOf(v.CreatedAt)
		a.Execution = &storage.AttemptExecution{RegistrationId: g.Id, BaseEtag: v.BaseEtag, Intent: proto.CloneOf(g.Attempt.Intent)}
		switch test.change {
		case "request":
			st.RequestDigest = strings.Repeat("3", 64)
		case "intent":
			a.Execution.Intent.Sha256 = strings.Repeat("4", 64)
		case "base":
			a.Execution.BaseEtag = `"other"`
		case "id":
			a.Execution.RegistrationId = hpID()
		case "time":
			a.UpdatedAt = storedTime(a.UpdatedAt.AsTime().Add(time.Second))
		case "revision":
			st.Revision++
		case "reader":
			g.Kind = storage.RegistrationKind_REGISTRATION_KIND_READER
		case "row-id":
			g.Id = hpID()
			a.Execution.RegistrationId = g.Id
		case "incarnation":
			g.Incarnation = hpID()
		case "row-tx":
			g.Attempt.TransactionId = strings.Repeat("e", 64)
		case "row-attempt":
			g.Attempt.AttemptId++
		case "closing":
			g.State = storage.RegistrationState_REGISTRATION_STATE_CLOSING
		case "ticket":
			v.ReservationTicketId = nil
		case "already-new":
			w.prior = hpEncode(t, ctx, &st)
			st.Revision++
		}
		err := w.check(ctx, hpEncode(t, ctx, &st))
		// Incompatible evidence is not a pending observation: a caller must not retry this candidate.
		if (err != nil) != test.wantErr || test.wantErr && (kindOf(err) != errors.TypeUnsupportedOperation || !errors.Is(err, errors.ErrPermanent)) {
			t.Errorf("%s: wrong status comparison: %v", test.name, err)
		}
	}
}
