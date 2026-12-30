package catalog_test

import (
	"encoding/hex"
	"testing"
	"uuid"

	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// ocReceived returns a write redirect a peer reported over gRPC, restored by FromStatus or, with raw set, the gRPC error
// itself, which Details also classifies. Both owners have complete routing fields; only the storable owner's process
// incarnation is a UUID as required by the catalog record format.
func ocReceived(t *testing.T, raw, storable bool) error {
	t.Helper()
	owner := &pb.Owner{NodeId: "node-b", Endpoint: "node-b:7443", ProcessIncarnation: "boot-1", ReplicaId: 2, Generation: uuid.New().String()}
	if storable {
		owner.ProcessIncarnation = uuid.New().String()
	}
	valid := errors.ErrWriteRedirect(t.Context(), &pb.WriteRedirect{
		Table: &pb.TableIdentifier{Namespace: "sales", Name: "orders"},
		Owner: &pb.Owner{NodeId: "node-b", ProcessIncarnation: "boot-1", ReplicaId: 2, Endpoint: "node-b:7443", Generation: "g1"},
	}, nil)
	st, err := status.New(status.Code(errors.ToStatus(t.Context(), valid)), "redirect").WithDetails(&pb.ErrorDetail{
		Category: pb.ErrorCategory(errors.CatTable), Kind: pb.ErrorKind(errors.TypeWriteRedirect), Permanent: true,
		Redirect: &pb.WriteRedirect{Table: &pb.TableIdentifier{Namespace: "sales", Name: "orders"}, Owner: owner},
	})
	if err != nil {
		t.Fatalf("ocReceived: %v", err)
	}
	if raw {
		return st.Err()
	}
	return errors.FromStatus(t.Context(), st.Err())
}

// ocHandle is the handle Pin returned for x's registration, rebuilt from the registry entry Pin saved.
func ocHandle(x *ocWriter) model.Registration {
	ref := func(r *storage.Ref) model.ObjectRef {
		out := model.ObjectRef{Location: r.GetLocation()}
		if b, err := hex.DecodeString(r.GetSha256()); err != nil || copy(out.Digest[:], b) != len(out.Digest) {
			x.t.Fatalf("ocHandle(%s): digest %q: %v", r.GetLocation(), r.GetSha256(), err)
		}
		return out
	}
	for _, g := range ocRegistry(x).GetRegistrations() {
		if a := g.GetAttempt(); a.GetTransactionId() == string(x.tx) && a.GetAttemptId() == uint64(x.n) {
			return model.Registration{
				ID: modelID(x.t, model.ParseRegistrationID, g.GetId()), Incarnation: g.GetIncarnation(), Deadline: g.GetAbsoluteDeadline().AsTime(),
				Transaction: x.tx, Attempt: x.n, Snapshot: modelID(x.t, model.ParseSnapshotID, g.GetRootSnapshot().GetSnapshotId()),
				RootManifest: ref(g.GetRootManifest()), Intent: ref(a.GetIntent()),
			}
		}
	}
	x.t.Fatalf("ocHandle: attempt %d of %s has no registration", x.n, x.tx)
	return model.Registration{}
}

// TestOutcomeReceivedReason checks that a failure reason the catalog itself records for a cause received from a peer
// is verified as that business failure: Lookup returns it whole, ResolveTransaction reports it, and closing the
// registration of an attempt that already ended with it succeeds. Such a reason is never mistaken for corrupt
// evidence, which would keep the registration and its roots protected forever. A received redirect no catalog record
// accepts is never recorded, so the registration it would have ended stays open and protecting.
func TestOutcomeReceivedReason(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		// run performs the scenario with w's process and returns the error that must be nil.
		run func(t *testing.T, w *ocWriter, cause error) (string, error)
		raw bool
		// unstorable makes the received redirect one no catalog record accepts.
		unstorable bool
	}{
		{
			name: "Success: Release fails a read with a restored peer failure that Lookup returns",
			run:  ocReleaseThenLookup,
		},
		{
			name: "Success: Release fails a read with a raw peer status that Lookup returns",
			run:  ocReleaseThenLookup,
			raw:  true,
		},
		{
			name: "Success: Release closes a read that already failed with a peer failure",
			run: func(t *testing.T, w *ocWriter, cause error) (string, error) {
				r := w.read()
				r.failed(storage.AttemptOutcome_ATTEMPT_OUTCOME_READ_FAILED, errors.Details(cause))
				if err := w.p.s.Release(t.Context(), catalog.ReleaseArgs{Registration: ocHandle(r)}); err != nil {
					return "Release", err
				}
				if ocOpen(r) {
					return "Release left the registration open", errors.New("open")
				}
				return "", nil
			},
		},
		{
			name: "Success: a failed admission with a peer failure resolves and closes",
			run: func(t *testing.T, w *ocWriter, cause error) (string, error) {
				w.failed(storage.AttemptOutcome_ATTEMPT_OUTCOME_ADMISSION_FAILED, errors.Details(cause))
				got, err := w.p.s.ResolveTransaction(t.Context(), w.tx)
				if err != nil {
					return "ResolveTransaction", err
				}
				if got.Type() != model.TransactionResultTypeUncommitted || got.Uncommitted().Reason != pb.ErrorKind(errors.TypeWriteRedirect) {
					return "ResolveTransaction reported another outcome", errors.New("outcome")
				}
				if err := w.p.s.Release(t.Context(), catalog.ReleaseArgs{Registration: ocHandle(w)}); err != nil {
					return "Release", err
				}
				if ocOpen(w) {
					return "Release left the registration open", errors.New("open")
				}
				return "", nil
			},
		},
		{
			name: "Success: Release fails before writing a read failure no record can hold, and keeps the registration",
			run: func(t *testing.T, w *ocWriter, cause error) (string, error) {
				r := w.read()
				err := w.p.s.Release(t.Context(), catalog.ReleaseArgs{Registration: ocHandle(r), Cause: cause})
				switch a := ocAttempt(ocStatus(r), r.n); {
				case err == nil:
					return "Release recorded an unstorable reason", errors.New("recorded")
				case a.GetPhase() == storage.AttemptPhase_ATTEMPT_PHASE_TERMINAL || a.GetReason() != nil:
					return "Release wrote a terminal attempt", errors.New("terminal")
				case !ocOpen(r):
					return "Release closed the registration", errors.New("closed")
				}
				return "", nil
			},
			unstorable: true,
		},
	}

	for _, test := range tests {
		w := ocAdmit(t)
		cause := ocReceived(t, test.raw, !test.unstorable)
		if errors.Details(cause).GetRedirect() == nil {
			t.Fatalf("TestOutcomeReceivedReason(%s): the received cause lost its redirect; the scenario needs it", test.name)
		}
		if step, err := test.run(t, w, cause); err != nil {
			t.Errorf("TestOutcomeReceivedReason(%s): %s: got err == %v (detail %v), want err == nil", test.name, step, err, errors.Details(err))
		}
	}
}

// ocReleaseThenLookup fails a durable read through Release with cause, checks the catalog recorded exactly the cause's
// detail and closed the registration, then looks the read up and expects that recorded failure back.
func ocReleaseThenLookup(t *testing.T, w *ocWriter, cause error) (string, error) {
	r := w.read()
	if err := w.p.s.Release(t.Context(), catalog.ReleaseArgs{Registration: ocHandle(r), Cause: cause}); err != nil {
		return "Release", err
	}
	a := ocAttempt(ocStatus(r), r.n)
	if a.GetOutcome() != storage.AttemptOutcome_ATTEMPT_OUTCOME_READ_FAILED || !proto.Equal(a.GetReason(), errors.Details(cause)) {
		return "Release recorded another outcome or reason", errors.New("recorded")
	}
	if ocOpen(r) {
		return "Release left the registration open", errors.New("open")
	}
	for _, outcomeOnly := range []bool{true, false} {
		_, err := w.p.s.Lookup(t.Context(), catalog.LookupArgs{
			Credential: w.e.access.credential(r.principal), Key: r.cmd.Key(), OutcomeOnly: outcomeOnly,
		})
		if !proto.Equal(errors.Details(err), a.GetReason()) {
			return "Lookup did not return the recorded failure", err
		}
	}
	return "", nil
}
