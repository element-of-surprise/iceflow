package catalog

import (
	"bytes"
	"math"
	"slices"

	"github.com/element-of-surprise/iceflow/proto/dispatch"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"google.golang.org/protobuf/proto"
)

// addedCursor verifies that the proposed registry advances one revision and adds one live reader
// for holder without changing any other entry, sweep, or reservation. The caller owns the decoded registry
// and the returned registration within it. Validation of stored history imposes no new admission condition.
// This narrow path does not accept simultaneous expiry cleanup, and does not establish a lease or deadline.
func addedCursor(ctx context.Context, old, body []byte, holder string) (*storage.LifetimesRecord, *storage.Registration, error) {
	return addedLive(ctx, old, body, holder, storage.RegistrationKind_REGISTRATION_KIND_READER)
}

// addedLive decodes an exact one-revision insertion of a live row of kind for holder. No other change, including
// opportunistic expiry cleanup, is accepted. Its results are fresh decoded values, not handles or admission evidence.
func addedLive(ctx context.Context, old, body []byte, holder string, kind storage.RegistrationKind) (*storage.LifetimesRecord, *storage.Registration, error) {
	var prior, next storage.LifetimesRecord
	if err := decodeRecord(ctx, old, &prior); err != nil {
		return nil, nil, codecError(ctx, errors.CatStorage, errors.TypeCorruptMetadata, err)
	}
	if err := decodeRecord(ctx, body, &next); err != nil {
		return nil, nil, codecError(ctx, errors.CatRequest, errors.TypeInvalidArgument, err)
	}
	if prior.Revision == math.MaxUint64 || len(next.Registrations) != len(prior.Registrations)+1 {
		return nil, nil, unsupported(ctx, "registry change is not a single registration insertion")
	}
	i := 0
	for i < len(prior.Registrations) && proto.Equal(prior.Registrations[i], next.Registrations[i]) {
		i++
	}
	g := next.Registrations[i]
	if g.Incarnation != holder || g.Kind != kind ||
		g.State != storage.RegistrationState_REGISTRATION_STATE_LIVE || (g.Attempt == nil && len(g.OutputPrefixes) != 0) {
		return nil, nil, unsupported(ctx, "registry insertion has the wrong holder, kind or state")
	}
	prior.Registrations = slices.Insert(prior.Registrations, i, g)
	prior.Revision++
	want, err := encode(ctx, &prior)
	if err != nil {
		return nil, nil, err
	}
	if !bytes.Equal(want, body) {
		return nil, nil, errors.ErrInvalidArgument(ctx, errors.New("registration insertion changes other registry state"))
	}
	return &next, g, nil
}

// checkRegistrationNames refuses a new insertion whose ID is in the prior registry or another transaction's
// permanent intent, observed or pending. A row for the same attempt is also a conflict. The caller has validated
// the root, decoded the exact insertion and bound g to its own manifest. This is not a historical revalidation.
func checkRegistrationNames(ctx context.Context, root *dispatch.ScopeCells, next *storage.LifetimesRecord, g *storage.Registration) error {
	a := g.GetAttempt()
	for _, row := range next.Registrations {
		if row != g && (row.Id == g.Id || a != nil && row.Attempt.GetTransactionId() == a.TransactionId && row.Attempt.GetAttemptId() == a.AttemptId) {
			return unsupported(ctx, "registration repeats an existing ID or attempt")
		}
	}
	for _, m := range root.CursorRoots {
		if m.Intent == nil || m.Transaction == a.GetTransactionId() {
			continue
		}
		var v storage.IntentRecord
		if err := decodeRecord(ctx, m.Intent.Body, &v); err != nil {
			return err
		}
		if v.RegistrationId == g.Id {
			return unsupported(ctx, "registration ID already selected by another attempt intent")
		}
	}
	return ctx.Err()
}

// checkCursorManifest binds a proposed registration to its exact observed manifest and one complete snapshot
// reference therein. A durable reader must name a read-only intent, never a ticket's publication intent. The
// manifest was verified by the pool reader; its existence alone protects no snapshot.
func (p scopeCells) checkCursorManifest(ctx context.Context, root *dispatch.ScopeCells, g *storage.Registration) error {
	digest, err := digestOf(ctx, g.GetRootManifest().GetSha256())
	if err != nil {
		return err
	}
	if g.RootManifest.Location != newLayout(p.scope).location(rootsName(digestText(digest))) {
		return errors.ErrInvalidArgument(ctx, errors.New("cursor manifest location mismatch"))
	}
	i, ok := rootsIndex(root, digest[:])
	if !ok || !root.CursorRoots[i].Observed || root.CursorRoots[i].Transaction != g.GetAttempt().GetTransactionId() {
		return unavailable(ctx, "cursor manifest not confirmed")
	}
	var roots storage.RootsRecord
	if err := decodeRecord(ctx, root.CursorRoots[i].Body, &roots); err != nil {
		return codecError(ctx, errors.CatStorage, errors.TypeCorruptMetadata, err)
	}
	if a := g.Attempt; a != nil {
		m := root.CursorRoots[i]
		if a.AttemptId != 1 || !m.Intent.GetObserved() {
			return unavailable(ctx, "read registration needs its confirmed first intent")
		}
		var v storage.IntentRecord
		if err := decodeRecord(ctx, m.Intent.Body, &v); err != nil {
			return err
		}
		if v.ExecutionMode != storage.ExecutionMode_EXECUTION_MODE_READ_ONLY {
			return unsupported(ctx, "reader registration requires a read-only intent")
		}
		if !p.matchesRegistration(g, m, &v) {
			return unsupported(ctx, "registered reader differs from its enrolled intent")
		}

	}
	for _, s := range roots.Snapshots {
		if proto.Equal(s, g.RootSnapshot) {
			return nil
		}
	}
	return errors.ErrInvalidArgument(ctx, errors.New("cursor snapshot is not in its manifest"))
}

// matchesRegistration compares a decoded row with a validated first intent enrollment, including its canonical
// location and digest. Its caller separately checks the registration kind and the intent's mode and issuer.
func (p scopeCells) matchesRegistration(g *storage.Registration, m *dispatch.CursorRoots, v *storage.IntentRecord) bool {
	a := g.GetAttempt()
	tx := model.TransactionID(m.Transaction)
	return a.GetAttemptId() == 1 && a.GetTransactionId() == m.Transaction &&
		a.GetIntent().GetLocation() == newLayout(p.scope).location(intentName(tx, 1)) && a.Intent.GetSha256() == digestText(model.Digest(m.Intent.Sha256)) &&
		g.Id == v.RegistrationId && g.Incarnation == v.RegistrationIncarnation && proto.Equal(g.AbsoluteDeadline, v.AbsoluteDeadline) &&
		proto.Equal(g.RootSnapshot, v.Base) && proto.Equal(g.RootManifest, v.RootManifest) && slices.Equal(g.OutputPrefixes, v.OutputPrefixes)
}
