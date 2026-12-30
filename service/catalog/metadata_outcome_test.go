package catalog_test

import (
	"crypto/ed25519"
	"strings"
	"testing"
	"time"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/catalog/signature"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
)

// TestMetadataHeadCommit checks positive-only, opted-in GET evidence without a terminal acknowledgement.
// Neither a prepared proposal, an absent install, a later head, nor a changed status bracket supplies it.
func TestMetadataHeadCommit(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name, setup string
		opt         bool
		wantErr     bool
		kind        errors.Type
		second      bool
	}{
		{name: "Success: exact committing head without acknowledgement", opt: true, second: true},
		{name: "Error: default reader requires terminal status", wantErr: true, kind: errors.TypeUnsupportedOperation},
		{name: "Error: prepared is not committing", setup: "prepared", opt: true, wantErr: true, kind: errors.TypeUnsupportedOperation},
		{name: "Error: candidate never installed", setup: "base", opt: true, wantErr: true, kind: errors.TypeUnsupportedOperation},
		{name: "Error: historical unacknowledged install", setup: "later", opt: true, wantErr: true, kind: errors.TypeUnsupportedOperation},
		{name: "Error: different status version after pointer", setup: "version", opt: true, second: true, wantErr: true, kind: errors.TypeTemporaryUnavailable},
		{name: "Error: missing status after pointer", setup: "missing", opt: true, second: true, wantErr: true, kind: errors.TypeCorruptMetadata},
		{name: "Error: weak status version", setup: "etag", opt: true, second: true, wantErr: true, kind: errors.TypeCorruptMetadata},
		{name: "Error: wrong capability reference", setup: "capability", opt: true, second: true, wantErr: true, kind: errors.TypeCorruptMetadata},
		{name: "Error: same request another attempt", setup: "attempt", opt: true, wantErr: true, kind: errors.TypeUnsupportedOperation},
		{name: "Error: same attempt another request", setup: "request", opt: true, wantErr: true, kind: errors.TypeCorruptMetadata},
		{name: "Error: same execution another pointer", setup: "pointer", opt: true, second: true, wantErr: true, kind: errors.TypeCorruptMetadata},
	}
	for _, test := range tests {
		w := ocAdmit(t)
		w.plant(func(_ *storage.StatusRecord, a *storage.AttemptStatus) {
			a.Phase, a.MayPublish, a.Capability = storage.AttemptPhase_ATTEMPT_PHASE_COMMITTING, true, w.capability()
			if test.setup == "prepared" {
				a.Phase = storage.AttemptPhase_ATTEMPT_PHASE_PREPARED
			}
			if test.setup == "capability" {
				a.Capability.Proposal.Sha256 = strings.Repeat("3", 64)
			}
		})
		if test.setup != "base" {
			w.publish()
		}
		if test.setup == "later" {
			w.other(w.snapshotRef())
		}
		switch test.setup {
		case "attempt", "request", "pointer":
			headSibling(w, test.setup)
		}
		client := w.e.fb.client("head-proof", 1)
		statusRel := rtTxRel(w.tx, "status.pb")
		reads := 0
		get := func(ctx context.Context, loc string) (blob.Object, error) {
			if loc == w.e.fb.location(statusRel) {
				reads++
				if reads == 2 && test.setup == "version" {
					prior, _ := w.e.fb.object(statusRel)
					w.e.fb.seed(statusRel, prior.Data)
				}
			}
			if loc == w.e.fb.location(statusRel) && reads == 2 && test.setup == "missing" {
				return client.Get(ctx, w.e.fb.location("absent.pb"))
			}
			obj, err := client.Get(ctx, loc)
			if loc == w.e.fb.location(statusRel) && reads == 2 && test.setup == "etag" {
				obj.ETag = `W/"weak"`
			}
			return obj, err
		}
		r, err := catalog.NewMetadata(t.Context(), catalog.MetadataArgs{Scope: w.e.scope, Signatures: w.e.sigs,
			Clock: rcClock, Get: get, Authenticator: w.e.access, ObserveHeadCommit: test.opt})
		if err != nil {
			t.Fatal(err)
		}
		got, err := r.ReadOutcome(t.Context(), w.e.access.credential(w.principal), w.cmd.Key())
		if reads < 1 || reads > 2 || (reads == 2) != test.second {
			t.Fatalf("%s: observed %d status reads, want second read: %t", test.name, reads, test.second)
		}
		if test.wantErr {
			if err == nil || fakeTypeOf(err) != test.kind || got.Transaction != "" {
				t.Fatalf("%s: wrong refusal or partial receipt: %v, %v", test.name, got, err)
			}
		} else {
			if err != nil || got.Transaction != w.tx || got.Attempt != w.n || got.State.Type() != model.ExecutionResultTypePublicationComplete {
				t.Fatalf("%s: wrong execution or absent verdict: %v, %v", test.name, got, err)
			}
			v := got.State.PublicationComplete().Outcome
			if v.Type() != model.TransactionResultTypeCommitted || v.Committed().Snapshot.String() != w.snapshotID() ||
				v.Committed().Sequence != w.snapshotRef().Sequence || v.Committed().Result.Location != w.result.Location || got.Results.Len() != 0 {
				t.Fatalf("%s: unexpected head evidence: %v", test.name, v)
			}
		}
		if n := len(w.e.fb.journal(fakeSent, func(r fakeRequest) bool {
			return r.Client == "head-proof" && (r.Op != fakeGet || strings.HasSuffix(r.Name, "/result.pb") || strings.HasSuffix(r.Name, crRegistry))
		})); n != 0 {
			t.Fatalf("%s: observed %d non-metadata requests", test.name, n)
		}
	}
}

// headSibling installs a coherent sibling of the proposed child, retaining selected execution identifiers but
// never its exact pointer or proposal. The signed generation and base stay unchanged.
func headSibling(w *ocWriter, setup string) {
	w.t.Helper()
	id := w.other(w.intent.Base)
	rel := "catalog/snapshots/" + id + ".pb"
	snap, ptr := &storage.SnapshotRecord{}, &storage.CurrentRecord{}
	ocDecode(w.t, w.e, rel, snap)
	ocDecode(w.t, w.e, currentRel, ptr)
	sb, pb := snap.GetPublished().Body, ptr.GetPublished().Body
	sb.TransactionId, sb.AttemptId, sb.RequestDigest = string(w.tx), uint64(w.n), w.intent.RequestDigest
	if setup == "attempt" {
		sb.AttemptId++
	}
	if setup == "request" {
		sb.RequestDigest = strings.Repeat("3", 64)
	}
	pb.TransactionId, pb.AttemptId, pb.RequestDigest = sb.TransactionId, sb.AttemptId, sb.RequestDigest
	child := w.e.genesis.encode(w.t, rel, snap, false)
	ptr.GetPublished().SnapshotSha256 = child.Sha256
	current := w.e.genesis.encode(w.t, currentRel, ptr, true)
	w.e.fb.seed(rel, child.Raw)
	w.e.fb.seed(currentRel, current.Raw)
}

// TestMetadataPublication verifies an acknowledged commit against its exact signed ancestry without touching a
// lease, the registry or result rows. A prepared or inconsistent attempt never becomes a GET-only decision.
func TestMetadataPublication(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name, evidence string
		want           errors.Type
	}{
		{"Success: acknowledged current commit", "commit", 0},
		{"Success: acknowledged historical commit", "historical", 0},
		{"Error: prepared attempt is not resolved", "active", errors.TypeUnsupportedOperation},
		{"Error: valid acknowledgement is off the signed branch", "branch", errors.TypeCorruptMetadata},
		{"Error: wrong pointer in acknowledgement", "pointer", errors.TypeCorruptMetadata},
	}
	for _, test := range tests {
		w := ocAdmit(t)
		if test.evidence == "active" {
			w.prepared()
		} else {
			w.committed(w.publish(), w.e.fb.clock.Now().Add(time.Hour), func(a *storage.CommitAck) {
				if test.evidence == "pointer" {
					a.PointerSha256 = strings.Repeat("1", 64)
				}
			})
			switch test.evidence {
			case "branch":
				w.other(w.intent.Base)
			case "historical":
				w.other(w.snapshotRef())
			}
		}
		r, err := catalog.NewMetadata(t.Context(), catalog.MetadataArgs{Scope: w.e.scope, Signatures: w.e.sigs, Clock: rcClock,
			Get: w.e.fb.client("publication-receipt", 1).Get, Authenticator: w.e.access})
		if err != nil {
			t.Fatal(err)
		}
		got, err := r.ReadOutcome(t.Context(), w.e.access.credential(w.principal), w.cmd.Key())
		if test.want != 0 {
			if err == nil || fakeTypeOf(err) != test.want || got.Transaction != "" {
				t.Fatalf("%s: received %v, %v", test.name, got, err)
			}
		} else {
			v := got.State.PublicationComplete().Outcome
			if err != nil || got.Transaction != w.tx || got.Attempt != w.n || got.Results.Len() != 0 ||
				got.State.Type() != model.ExecutionResultTypePublicationComplete || v.Type() != model.TransactionResultTypeCommitted ||
				v.Committed().Snapshot.String() != w.snapshotID() || v.Committed().Sequence != w.snapshotRef().Sequence {
				t.Fatalf("%s: received %v, %v", test.name, got, err)
			}
		}
		if n := len(w.e.fb.journal(fakeSent, func(r fakeRequest) bool {
			return r.Client == "publication-receipt" && (r.Op != fakeGet || strings.HasSuffix(r.Name, "/result.pb") || strings.HasSuffix(r.Name, crRegistry))
		})); n != 0 {
			t.Fatalf("%s: %d unauthorized operations", test.name, n)
		}
	}
}

// TestMetadataFence verifies previously recorded fences without attempting one. A fence off the current signed
// branch is not evidence even if it is internally consistent, and a later head need not equal the fence pointer.
func TestMetadataFence(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name, setup string
		wantErr     bool
	}{
		{"Success: recorded fence at the unchanged base", "uncommitted", false},
		{"Success: recorded conflict at a former head", "conflict", false},
		{"Error: recorded conflict belongs to a sibling branch", "sibling", true},
		{"Error: retained interval names a different base digest", "base", true},
	}
	for _, test := range tests {
		w := ocAdmit(t)
		if test.setup == "uncommitted" {
			ocFenceUncommitted(w)
		} else {
			w.prepared()
			w.other(w.intent.GetBase())
			w.lapse()
			out, err := w.p.s.ResolveTransaction(t.Context(), w.tx)
			if err != nil || out.Type() != model.TransactionResultTypeConflicted {
				t.Fatalf("%s: resolving fixture conflict: %v, %v", test.name, out, err)
			}
			f := ocAttempt(ocStatus(w), w.n).GetFenceEvidence()
			switch test.setup {
			case "conflict":
				w.other(f.Ancestry[0])
			case "sibling":
				w.other(w.intent.Base)
			case "base":
				ocRewrite(w, func(a *storage.AttemptStatus) { a.FenceEvidence.Ancestry[1].Sha256 = strings.Repeat("3", 64) })
			}
		}
		r, err := catalog.NewMetadata(t.Context(), catalog.MetadataArgs{Scope: w.e.scope, Signatures: w.e.sigs, Clock: rcClock,
			Get: w.e.fb.client("fence-receipt", 1).Get, Authenticator: w.e.access})
		if err != nil {
			t.Fatal(err)
		}
		got, err := r.ReadOutcome(t.Context(), w.e.access.credential(w.principal), w.cmd.Key())
		verdict := got.State.PublicationComplete().Outcome
		if test.wantErr {
			if fakeTypeOf(err) != errors.TypeCorruptMetadata || got.Transaction != "" {
				t.Fatalf("%s: got %v, %v", test.name, got, err)
			}
		} else if err != nil || got.Transaction != w.tx || got.Attempt != w.n || got.State.Type() != model.ExecutionResultTypePublicationComplete ||
			test.setup == "conflict" && verdict.Type() != model.TransactionResultTypeConflicted ||
			test.setup == "uncommitted" && verdict.Type() != model.TransactionResultTypeUncommitted {
			t.Fatalf("%s: got %v, %v", test.name, got, err)
		}
		if n := len(w.e.fb.journal(fakeSent, func(r fakeRequest) bool {
			return r.Client == "fence-receipt" && (r.Op != fakeGet || strings.HasSuffix(r.Name, crRegistry))
		})); n != 0 {
			t.Fatalf("%s: outcome reader touched the lane or registry", test.name)
		}
	}
}

// TestMetadataOutcome checks cold GET-only reads of exact immutable evidence. A consistent status-to-intent hash
// does not excuse a different identity or a base inconsistent with signed ancestry. Auth failures precede any GET.
func TestMetadataOutcome(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name, fault string
		want        errors.Type
	}{
		{"Success: complete without accessing an absent payload", "payload", 0},
		{"Success: initialized identity awaiting status", "status", 0},
		{"Error: no receipt authenticator", "noauth", errors.TypeUnsupportedOperation},
		{"Error: credential revoked", "revoked", errors.TypeUnauthenticated},
		{"Error: signed head not trusted", "trust", errors.TypeCorruptMetadata},
		{"Error: intent names another identity digest", "identity", errors.TypeCorruptMetadata},
		{"Error: intent and terminal agree on a noncanonical base digest", "base", errors.TypeCorruptMetadata},
	}
	for _, test := range tests {
		ctx := t.Context()
		e, pub, _ := signedMetadata(t)
		writer, _, _ := cursorProvider(t, e, 8)
		call := ptDurable(t, e, rcProcess{s: writer})
		pin, err := writer.Pin(ctx, call)
		if err != nil {
			t.Fatal(err)
		}
		done, err := writer.CompleteRead(ctx, catalog.CompleteReadArgs{Pin: pin, Command: call.Command, Identity: *call.Identity, Result: pcResult(t, 2)})
		if err != nil {
			t.Fatal(err)
		}
		base := "transactions/" + string(done.Transaction) + "/"
		switch test.fault {
		case "payload":
			e.fb.remove(base + "attempts/1/result.pb")
		case "status":
			e.fb.remove(base + "status.pb")
		case "revoked":
			e.access.forget(call.Credential)
		case "trust":
			pub = newTestSigner(t).pub
		case "identity", "base":
			var intent storage.IntentRecord
			var st storage.StatusRecord
			name := base + "attempts/1/intent.pb"
			ocDecode(t, e.rcEnv, name, &intent)
			ocDecode(t, e.rcEnv, base+"status.pb", &st)
			a := st.Attempts[0]
			if test.fault == "identity" {
				intent.Identity.Sha256 = strings.Repeat("1", 64)
			} else {
				intent.Base.Sha256 = strings.Repeat("2", 64)
				a.ReadCompletion.RootSnapshot.Sha256 = intent.Base.Sha256
			}
			changed := e.genesis.encode(t, name, &intent, false)
			e.fb.seed(name, changed.Raw)
			a.Execution.Intent.Sha256 = changed.Sha256
			e.fb.seed(base+"status.pb", e.genesis.encode(t, base+"status.pb", &st, true).Raw)
		}
		sigs, err := signature.New(ctx, immutable.NewSlice([]ed25519.PublicKey{pub}))
		if err != nil {
			t.Fatal(err)
		}
		args := catalog.MetadataArgs{Scope: e.scope, Signatures: sigs, Clock: rcClock, Get: e.fb.client("reader", 1).Get}
		if test.fault != "noauth" {
			args.Authenticator = e.access
		}
		r, err := catalog.NewMetadata(ctx, args)
		if err != nil {
			t.Fatal(err)
		}
		got, err := r.ReadOutcome(ctx, call.Credential, call.Command.Key())
		if test.want != 0 {
			if err == nil || fakeTypeOf(err) != test.want || got.Transaction != "" || got.State.Type() != model.ExecutionResultTypeNotSet {
				t.Fatalf("%s: got %v, %v", test.name, got, err)
			}
		} else if err != nil || got.Transaction != done.Transaction || got.Results.Len() != 0 ||
			(test.fault == "payload" && (got.State.Type() != model.ExecutionResultTypeReadComplete || got.State.ReadComplete() != done.State.ReadComplete())) ||
			(test.fault == "status" && (got.State.Type() != model.ExecutionResultTypePending || got.Attempt != 0)) {
			t.Fatalf("%s: got %v, %v", test.name, got, err)
		}
		seen := e.fb.journal(fakeSent, func(r fakeRequest) bool {
			return r.Client == "reader" && (test.fault == "noauth" || test.fault == "revoked" || r.Op != fakeGet || strings.HasSuffix(r.Name, "/result.pb"))
		})
		if len(seen) != 0 {
			t.Fatalf("%s: unexpected I/O: %v", test.name, seen)
		}
	}
}
