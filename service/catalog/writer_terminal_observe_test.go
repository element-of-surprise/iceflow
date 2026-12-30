package catalog_test

import (
	"bytes"
	"math"
	"testing"
	"uuid"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// terminalVersions collects the distinct status conditions of the three post-creation writes in this fixture.
func terminalVersions(t *testing.T, e *rcEnv, name string) [3]blob.ETag {
	t.Helper()
	sends := cwWrites(e.fb.events(), e.fb.on(fakePut, name))
	if len(sends) != 4 {
		t.Fatalf("expected status creation and three replacements, got %d writes", len(sends))
	}
	return [3]blob.ETag{sends[1].Request.IfMatch, sends[2].Request.IfMatch, sends[3].Request.IfMatch}
}

// TestWriterTerminalRead checks the one target response and its ownership under malformed and lost evidence.
// The scripted transport does not model an independently authorized mutation.
func TestWriterTerminalRead(t *testing.T) {
	t.Parallel()
	x := pcWriter(t)
	name := rtTxRel(x.id.Transaction, "status.pb")
	prior, ok := x.e.fb.object(name)
	if !ok {
		t.Fatal("NEW missing")
	}
	cause := errors.E(t.Context(), errors.CatRequest, errors.TypeCanceled, errors.New("stop"))
	if err := x.p.s.Release(t.Context(), catalog.ReleaseArgs{Registration: x.pinned.Registration, Cause: cause}); err != nil {
		t.Fatal(err)
	}
	last, ok := x.e.fb.object(name)
	if !ok {
		t.Fatal("terminal missing")
	}
	versions := terminalVersions(t, x.e, name)
	f := &forgingStore{}
	x.e.control.policy.Transport = func(s *fakeStore) blob.Store {
		f.fakeStore = s
		return f
	}
	s := x.e.open().s
	tests := []struct {
		name, fault  string
		kind         errors.Type
		perm         rcPermanence
		drain, close bool
	}{
		{"Success: identical bytes at another new version", "", 0, rcRetryable, true, true},
		{"Error: weak version", "weak", errors.TypeCorruptMetadata, rcPermanent, true, true},
		{"Error: no version", "empty", errors.TypeCorruptMetadata, rcPermanent, true, true},
		{"Error: damaged body", "digest", errors.TypeCorruptMetadata, rcPermanent, true, true},
		{"Error: missing admitted status", "absent", errors.TypeCorruptMetadata, rcPermanent, false, false},
		{"Error: ambiguous 404", "unknown", errors.TypeTemporaryUnavailable, rcRetryable, false, false},
		{"Error: terminal read cannot close", "close", errors.TypeTemporaryUnavailable, rcRetryable, true, true},
		{"Error: valid but different size", "larger", errors.TypeTemporaryUnavailable, rcRetryable, false, true},
		{"Error: different size leaves even a weak version unexamined", "weakLarger", errors.TypeTemporaryUnavailable, rcRetryable, false, true},
		{"Error: wrong location at a different size", "location", errors.TypeCorruptMetadata, rcPermanent, false, true},
		{"Error: negative size", "negative", errors.TypeCorruptMetadata, rcPermanent, false, true},
		{"Error: size outside catalog limit", "huge", errors.TypeCorruptMetadata, rcPermanent, false, true},
		{"Error: cancellation before reading exact bytes", "cancel", errors.TypeCanceled, rcRetryable, false, true},
		{"Error: cancellation with a different size", "cancelSize", errors.TypeCanceled, rcRetryable, false, true},
	}
	for _, test := range tests {
		ctx, cancel := context.WithCancel(t.Context())
		reader := bytes.NewReader(last.Data)
		body := &refusedBody{Reader: reader}
		const fresh blob.ETag = `"later"`
		calls := 0
		f.answer = func() (blob.Object, error) {
			calls++
			ref := model.ObjectRef{Location: x.e.fb.location(name), Digest: last.Digest, Size: int64(len(last.Data))}
			obj := blob.Object{Body: body, Ref: ref, ETag: fresh}
			switch test.fault {
			case "weak":
				obj.ETag = `W/"1"`
			case "empty":
				obj.ETag = ""
			case "digest":
				obj.Ref.Digest[0] ^= 1
			case "absent", "unknown":
				code := "BlobNotFound"
				if test.fault == "unknown" {
					code = "ContainerNotFound"
				}
				return blob.Object{}, errors.E(ctx, errors.CatStorage, errors.TypeNotFound, &blob.ResponseError{StatusCode: 404, Code: code})
			case "close":
				body.err = errors.New("close failed")
			case "cancelSize":
				cancel()
				fallthrough
			case "larger":
				obj.Ref.Size++
			case "weakLarger":
				obj.ETag, obj.Ref.Size = `W/"1"`, obj.Ref.Size+1
			case "location":
				obj.Ref.Location, obj.Ref.Size = x.e.fb.location(crRegistry), obj.Ref.Size+1
			case "negative":
				obj.Ref.Size = -1
			case "huge":
				obj.Ref.Size = 1 << 30
			case "cancel":
				cancel()
			}
			return obj, nil
		}
		tag, err := s.ProbeWriterObservation(ctx, x.id.Transaction, versions, prior.Data, last.Data)
		cancel()
		if diff := rcCheckErr(err, test.kind != 0, test.kind, test.perm); diff != "" || err == nil && tag != fresh || err != nil && tag != "" ||
			blob.MissingObject(err) || calls != 1 || (test.close && body.closes != 1) || (!test.close && body.closes != 0) ||
			(test.drain && reader.Len() != 0) || (!test.drain && reader.Len() != len(last.Data)) {
			t.Errorf("%s: tag %q, reads %d, remaining %d, closes %d: %s", test.name, tag, calls, reader.Len(), body.closes, diff)
		}
	}
}

// TestWriterTerminalObservation distinguishes exact persisted bytes and status versions from semantic equivalence.
// The mismatched conditions and expected bytes are supplied by the test; no conflicting writes are simulated.
func TestWriterTerminalObservation(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	x := pcWriter(t)
	name := rtTxRel(x.id.Transaction, "status.pb")
	prior, ok := x.e.fb.object(name)
	if !ok {
		t.Fatal("missing NEW")
	}
	cause := errors.E(ctx, errors.CatRequest, errors.TypeCanceled, errors.New("writer stopped"))
	if err := x.p.s.Release(ctx, catalog.ReleaseArgs{Registration: x.pinned.Registration, Cause: cause}); err != nil {
		t.Fatal(err)
	}
	end, ok := x.e.fb.object(name)
	if !ok || end.ETag == prior.ETag {
		t.Fatal("missing terminal replacement")
	}
	_, _, first := protowire.ConsumeField(end.Data)
	if first <= 0 || first >= len(end.Data) {
		t.Fatal("terminal fixture lacks distinct fields")
	}
	reordered := append(bytes.Clone(end.Data[first:]), end.Data[:first]...)
	var a, b storage.StatusRecord
	if proto.Unmarshal(end.Data, &a) != nil || proto.Unmarshal(reordered, &b) != nil || !proto.Equal(&a, &b) || bytes.Equal(end.Data, reordered) {
		t.Fatal("reordered fixture must encode the same terminal in different bytes")
	}
	versions := terminalVersions(t, x.e, name)
	old := func(i int, tag blob.ETag) [3]blob.ETag {
		v := versions
		v[i] = tag
		return v
	}
	changed := func(edit func(*storage.StatusRecord)) []byte {
		r := proto.CloneOf(&a)
		edit(r)
		data, err := proto.Marshal(r)
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	second := changed(func(r *storage.StatusRecord) { r.Attempts[0].AttemptId = 2 })
	revision := changed(func(r *storage.StatusRecord) { r.Revision++ })
	registration := changed(func(r *storage.StatusRecord) { r.Attempts[0].Execution.RegistrationId = uuid.New().String() })
	intent := changed(func(r *storage.StatusRecord) { r.Attempts[0].Execution.Intent.Sha256 = sha([]byte("other intent")) })
	timestamp := changed(func(r *storage.StatusRecord) { r.Attempts[0].UpdatedAt.Seconds++ })
	fence := changed(func(r *storage.StatusRecord) { r.Attempts[0].FenceEvidence.LeaseId = uuid.New().String() })
	capable := changed(func(r *storage.StatusRecord) { r.Attempts[0].Capability = ocAdmit(t).capability() })
	multiple := changed(func(r *storage.StatusRecord) {
		var active storage.StatusRecord
		if err := proto.Unmarshal(prior.Data, &active); err != nil {
			t.Fatal(err)
		}
		active.Attempts[0].AttemptId = 2
		r.Attempts = append(r.Attempts, active.Attempts[0])
		r.ActiveAttempt = &active.Attempts[0].AttemptId
	})
	tests := []struct {
		name string
		tags [3]blob.ETag
		body []byte
		tx   model.TransactionID
		gets int
		kind errors.Type
	}{
		{"Success: exact replacement at a different version", versions, end.Data, x.id.Transaction, 1, 0},
		{"Error: initial version cannot confirm", old(0, end.ETag), end.Data, x.id.Transaction, 1, errors.TypeTemporaryUnavailable},
		{"Error: ADMITTING version cannot confirm", old(1, end.ETag), end.Data, x.id.Transaction, 1, errors.TypeTemporaryUnavailable},
		{"Error: NEW version cannot confirm", old(2, end.ETag), end.Data, x.id.Transaction, 1, errors.TypeTemporaryUnavailable},
		{"Error: same terminal in different bytes", versions, reordered, x.id.Transaction, 1, errors.TypeTemporaryUnavailable},
		{"Error: structurally valid substitute fence differs at the target", versions, fence, x.id.Transaction, 1, errors.TypeTemporaryUnavailable},
		{"Error: original condition is weak", old(2, `W/"1"`), end.Data, x.id.Transaction, 0, errors.TypeInvalidArgument},
		{"Error: repeated predecessor", old(2, versions[0]), end.Data, x.id.Transaction, 0, errors.TypeInvalidArgument},
		{"Error: expected bytes are malformed", versions, []byte{0xff}, x.id.Transaction, 0, errors.TypeInvalidArgument},
		{"Error: NEW is not a terminal", versions, prior.Data, x.id.Transaction, 0, errors.TypeUnsupportedOperation},
		{"Error: not the first attempt", versions, second, x.id.Transaction, 0, errors.TypeUnsupportedOperation},
		{"Error: terminal has a capability", versions, capable, x.id.Transaction, 0, errors.TypeUnsupportedOperation},
		{"Error: next attempt has begun", versions, multiple, x.id.Transaction, 0, errors.TypeUnsupportedOperation},
		{"Error: intervening status revision", versions, revision, x.id.Transaction, 0, errors.TypeInvalidArgument},
		{"Error: substituted registration", versions, registration, x.id.Transaction, 0, errors.TypeInvalidArgument},
		{"Error: substituted immutable intent", versions, intent, x.id.Transaction, 0, errors.TypeInvalidArgument},
		{"Error: update is not the fence observation time", versions, timestamp, x.id.Transaction, 0, errors.TypeInvalidArgument},
		{"Error: expected bytes name another transaction", versions, end.Data, model.TransactionID(sha([]byte("other"))), 0, errors.TypeInvalidArgument},
	}
	s := x.e.open().s
	for _, test := range tests {
		mark := len(x.e.fb.events())
		got, err := s.ProbeWriterObservation(ctx, test.tx, test.tags, prior.Data, test.body)
		perm := rcPermanent
		if test.kind == errors.TypeTemporaryUnavailable {
			perm = rcRetryable
		}
		if diff := rcCheckErr(err, test.kind != 0, test.kind, perm); diff != "" || err != nil && got != "" || err == nil && got != end.ETag {
			t.Errorf("%s: observed %q: %s", test.name, got, diff)
		}
		j := ocSince(x.e, mark)
		if j.count(fakeGet, func(fakeRequest) bool { return true }) != test.gets ||
			j.count(fakeGet, x.e.fb.on(fakeGet, name)) != test.gets || cwReadsOnly(x.e.fb.events()[mark:]) != nil {
			t.Errorf("%s: unexpected target work", test.name)
		}
	}
	var start storage.StatusRecord
	if err := proto.Unmarshal(prior.Data, &start); err != nil {
		t.Fatal(err)
	}
	shifted := proto.CloneOf(&start)
	shifted.Revision++
	exhausted := proto.CloneOf(&start)
	exhausted.Revision = math.MaxUint64
	inputs := []struct {
		name       string
		start, end []byte
		kind       errors.Type
		gets       int
	}{
		{"Error: damaged persisted NEW", []byte{0xff}, end.Data, errors.TypeCorruptMetadata, 0},
		{"Error: revision-exhausted NEW", chMarshal(t, exhausted), end.Data, errors.TypeCorruptMetadata, 0},
		{"Error: jointly substituted revisions pass the local comparison but differ at the target", chMarshal(t, shifted), revision, errors.TypeTemporaryUnavailable, 1},
	}
	for _, test := range inputs {
		mark := len(x.e.fb.events())
		got, err := s.ProbeWriterObservation(ctx, x.id.Transaction, versions, test.start, test.end)
		perm := rcPermanent
		if test.gets != 0 {
			perm = rcRetryable
		}
		if diff := rcCheckErr(err, true, test.kind, perm); diff != "" || got != "" ||
			ocSince(x.e, mark).count(fakeGet, x.e.fb.on(fakeGet, name)) != test.gets || cwReadsOnly(x.e.fb.events()[mark:]) != nil {
			t.Errorf("%s: observed %q: %s", test.name, got, diff)
		}
	}
	held := x.e.fb.arm(fakeFault{Match: x.e.fb.on(fakeGet, name), Body: fakeBodyStall})
	var observed blob.ETag
	call := chGo(ctx, func() error {
		var err error
		observed, err = s.ProbeWriterObservation(ctx, x.id.Transaction, versions, prior.Data, end.Data)
		return err
	})
	held.BodyParked()
	stopped, cancel := context.WithCancel(ctx)
	cancel()
	if diff := rcCheckErr(s.Close(stopped), true, errors.TypeCanceled, rcRetryable); diff != "" {
		t.Errorf("Close must join the admitted observation: %s", diff)
	}
	mark := len(x.e.fb.events())
	tag, err := s.ProbeWriterObservation(ctx, x.id.Transaction, versions, prior.Data, end.Data)
	if diff := rcCheckErr(err, true, errors.TypeTemporaryUnavailable, rcRetryable); diff != "" || tag != "" || len(x.e.fb.events()) != mark {
		t.Errorf("observation after Close touched target or returned evidence: %q, %s", tag, diff)
	}
	held.Resume(fakeBodyIntact)
	if err := call.wait(t); err != nil || observed != end.ETag {
		t.Fatalf("admitted observation was interrupted: %q, %v", observed, err)
	}
	if err := s.Close(ctx); err != nil {
		t.Fatal(err)
	}
}
