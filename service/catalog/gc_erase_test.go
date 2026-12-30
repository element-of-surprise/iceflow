package catalog_test

import (
	"crypto/sha256"
	"fmt"
	"net/http"
	"slices"
	"testing"
	"uuid"

	"github.com/gostdlib/base/concurrency/sync"
	"github.com/gostdlib/base/values/immutable"
	sdk "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// ggDeleteSeam answers the first Delete of one armed location with a row's script; every other request reaches the
// strict fake unchanged. It is shared by every client the dispatcher attaches, so a restarted process's Delete of the
// same location reaches the fake.
type ggDeleteSeam struct {
	fb *fakeBlob

	mu       sync.Mutex
	location string
	answer   func(ctx context.Context, forward func() error) error
	answered bool
	// calls are the locations of every Delete received once armed, in order.
	calls []string
	// replies are the strict fake's answers to the scripted Deletes the answer forwarded.
	replies []error
	// reply is what the answer returned to the Store.
	reply error
	// after is the length of the fake's journal when the answer returned.
	after int
}

// arm scripts the first later Delete of location with answer, which may forward it to the strict fake.
func (d *ggDeleteSeam) arm(location string, answer func(ctx context.Context, forward func() error) error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.location, d.answer = location, answer
}

// wrap is the dispatcher's transport: it places the seam in front of s.
func (d *ggDeleteSeam) wrap(s *fakeStore) blob.Store { return ggDeleteStore{Store: s, seam: d} }

// state returns copies of the calls received and the scripted Delete's replies, answer and journal mark.
func (d *ggDeleteSeam) state() (calls []string, replies []error, reply error, after int) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return slices.Clone(d.calls), slices.Clone(d.replies), d.reply, d.after
}

// ggDeleteStore is one attached client's store behind a ggDeleteSeam.
type ggDeleteStore struct {
	blob.Store
	seam *ggDeleteSeam
}

// Delete records location and answers the armed location's first Delete with the seam's script, which is run outside
// the seam's lock; every other Delete reaches the strict fake.
func (s ggDeleteStore) Delete(ctx context.Context, location string, ifMatch blob.ETag) error {
	d := s.seam
	d.mu.Lock()
	if d.location == "" {
		d.mu.Unlock()
		return s.Store.Delete(ctx, location, ifMatch)
	}
	d.calls = append(d.calls, location)
	scripted := location == d.location && !d.answered
	d.answered = d.answered || scripted
	answer := d.answer
	d.mu.Unlock()
	if !scripted {
		return s.Store.Delete(ctx, location, ifMatch)
	}
	reply := answer(ctx, func() error {
		err := s.Store.Delete(ctx, location, ifMatch)
		d.mu.Lock()
		defer d.mu.Unlock()
		d.replies = append(d.replies, err)
		return err
	})
	after := len(d.fb.events())
	d.mu.Lock()
	defer d.mu.Unlock()
	d.reply, d.after = reply, after
	return reply
}

// ggQualified reports whether err is, or directly joins, an exact missing-object rejection.
func ggQualified(err error) bool {
	if blob.MissingObject(err) {
		return true
	}
	j, ok := err.(interface{ Unwrap() []error })
	return ok && slices.ContainsFunc(j.Unwrap(), blob.MissingObject)
}

// TestGCDeletedBytes counts only acknowledged conditional deletes, including an empty object. Recovery observes absence
// as a separate reply without counting those bytes. Listing and replay count neither new seals nor new candidates.
// The caller's span sees the seal once and both successful completion observations, but not the lost reply.
// Recovery inventories report one pending seal with its full candidate count before recovery and zero afterward.
// Cancellation while releasing the gate on an otherwise empty inventory must not report another successful observation.
func TestGCDeletedBytes(t *testing.T) {
	t.Parallel()
	reader := sdk.NewManualReader()
	provider := sdk.NewMeterProvider(sdk.WithReader(reader))
	ctx := context.SetMeterProvider(t.Context(), provider)
	recorder := tracetest.NewSpanRecorder()
	traces := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	ctx, span := traces.Tracer("fixture").Start(ctx, "sweep")
	t.Cleanup(func() {
		if err := provider.Shutdown(context.WithoutCancel(ctx)); err != nil {
			t.Error(err)
		}
	})
	e := newGGEnv(t, ggOptions{})
	seam := &ggDeleteSeam{fb: e.fb}
	e.control.policy.Transport = seam.wrap
	p, err := e.attachContext(ctx, uuid.New().String())
	if err != nil {
		t.Fatal(err)
	}
	rel := ggDataRel("zero", sha([]byte("empty candidate")), "1")
	e.fb.seed(rel, nil)
	empty := model.ObjectRef{Location: genesisLocation(e.genesis.Scope, rel), Digest: sha256.Sum256(nil)}
	e.expire(p)
	objects := ggSorted(ggJoin(e.v1Only, []model.ObjectRef{e.orphan, empty}))
	fence, err := p.s.FenceDeletion(ctx, immutable.NewSlice(ggJoin(objects, e.head)))
	if err != nil {
		t.Fatal(err)
	}
	lost := errors.New("delete reply lost")
	seam.arm(objects[0].Location, func(ctx context.Context, forward func() error) error {
		if err := forward(); err != nil {
			return err
		}
		return lost
	})
	if err := p.s.CompleteDeletion(ctx, fence); !errors.Is(err, lost) || e.exists(objects[0]) {
		t.Fatal("expected applied delete with a lost reply", err)
	}
	pending, err := p.s.SealedDeletions(ctx)
	if err != nil || pending.Len() != 1 || pending.Get(0).ID != fence.ID {
		t.Fatal("missing original pending seal", err)
	}
	for range 2 {
		if err := p.s.CompleteDeletion(ctx, fence); err != nil {
			t.Fatal(err)
		}
	}
	if pending, err := p.s.SealedDeletions(ctx); err != nil || pending.Len() != 0 {
		t.Fatal("completed plan was not cleared from recovery inventory", err)
	}
	canceled, cancel := context.WithCancel(ctx)
	held := e.fb.arm(fakeFault{Match: e.fb.on(fakeRelease, "control/lifetimes.pb"), Hold: true})
	var observed error
	group := context.Pool(ctx).Default().Group()
	group.Go(ctx, func(context.Context) error {
		_, observed = p.s.SealedDeletions(canceled)
		return nil
	})
	held.InFlight()
	cancel()
	held.Apply()
	held.Respond(fakeAnswered)
	if err := group.Wait(ctx); err != nil || !errors.Is(observed, context.Canceled) {
		t.Fatal("recovery read canceled during gate cleanup returned", observed, err)
	}
	var want int64
	for _, o := range objects[1:] {
		want += o.Size
	}
	var data metricdata.ResourceMetrics
	if err := reader.Collect(ctx, &data); err != nil {
		t.Fatal(err)
	}
	wants := map[string]struct {
		unit string
		sum  int64
	}{
		"iceflow.gc.deleted_bytes":     {"By", want},
		"iceflow.gc.deleted_objects":   {"{object}", int64(len(objects) - 1)},
		"iceflow.gc.absent_replies":    {"{reply}", 1},
		"iceflow.gc.sealed_sweeps":     {"{sweep}", 1},
		"iceflow.gc.sealed_candidates": {"{object}", int64(len(objects))},
	}
	var inventories uint64
	for _, scope := range data.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name == "iceflow.gc.pending_seals" {
				h, ok := m.Data.(metricdata.Histogram[int64])
				if !ok || m.Unit != "{sweep}" || len(h.DataPoints) != 1 || h.DataPoints[0].Attributes.Len() != 0 || h.DataPoints[0].Sum != 1 {
					t.Fatal("unexpected pending seal histogram", m)
				}
				inventories += h.DataPoints[0].Count
			}
			expected, ok := wants[m.Name]
			if !ok {
				continue
			}
			sum, ok := m.Data.(metricdata.Sum[int64])
			if !ok || !sum.IsMonotonic || m.Unit != expected.unit || len(sum.DataPoints) != 1 ||
				sum.DataPoints[0].Attributes.Len() != 0 || sum.DataPoints[0].Value != expected.sum {
				t.Fatalf("%s: got %+v, want one unlabeled count of %d", m.Name, m, expected.sum)
			}
			delete(wants, m.Name)
		}
	}
	if len(wants) != 0 {
		t.Fatal("missing GC metrics", wants)
	}
	if inventories != 2 {
		t.Fatalf("got %d recovery inventory observations, want two", inventories)
	}
	span.End()
	var events []string
	for _, event := range recorder.Ended()[0].Events() {
		if event.Name == "iceflow.gc.recovery_inventory" {
			counts := map[string]int64{}
			for _, a := range event.Attributes {
				counts[string(a.Key)] = a.Value.AsInt64()
			}
			plans, p := counts["plans"]
			candidates, c := counts["candidates"]
			if len(event.Attributes) != 2 || !p || !c {
				t.Fatal("unexpected recovery inventory fields", event.Attributes)
			}
			events = append(events, fmt.Sprintf("inventory %d %d", plans, candidates))
			continue
		}
		if event.Name != "iceflow.gc.sealed" && event.Name != "iceflow.gc.observed_complete" {
			continue
		}
		if len(event.Attributes) != 1 || event.Attributes[0].Key != "candidates" || event.Attributes[0].Value.AsInt64() != int64(len(objects)) {
			t.Fatal("unexpected GC event attributes", event.Attributes)
		}
		events = append(events, event.Name)
	}
	wantEvents := []string{"iceflow.gc.sealed", fmt.Sprintf("inventory 1 %d", len(objects)), "iceflow.gc.observed_complete",
		"iceflow.gc.observed_complete", "inventory 0 0"}
	if !slices.Equal(events, wantEvents) {
		t.Fatal("unexpected GC observations", events)
	}
}

// ggSentOn returns the operation and name of every request sent at or after journal index from on one of names.
func ggSentOn(e *ggEnv, from int, names []string) []string {
	var out []string
	for _, ev := range e.fb.events()[from:] {
		if ev.Kind == fakeSent && slices.Contains(names, ev.Request.Name) {
			out = append(out, fmt.Sprintf("%s %s", ev.Request.Op, ev.Request.Name))
		}
	}
	return out
}

// TestGCCompleteDeletionAbsence checks that CompleteDeletion counts a candidate as already gone only on the exact
// missing-object rejection of its own conditional Delete. Any other NotFound, including a missing container, an
// unqualified NotFound and an exact rejection joined with an independent failure, establishes no absence: the call
// fails with TemporaryUnavailable after deleting only the earlier candidates, sends no probe, resend, later Delete or
// completion record, keeps the original failure reachable through errors.Is and errors.As, and leaves the plan sealed
// for a restarted process to resume. A compound condition rejection likewise proves neither absence nor a mismatch.
// The permanence asserted is what the deletion driver branches on to retry a
// sealed plan through SealedDeletions; it follows the rejection's own classification, not a joined cleanup's.
func TestGCCompleteDeletionAbsence(t *testing.T) {
	t.Parallel()

	ggFault := errors.New("gg: independent transport failure")
	ggUnqualified := errors.New("gg: NotFound without an Azure response")
	response := func(code string) *blob.ResponseError {
		return &blob.ResponseError{StatusCode: http.StatusNotFound, Code: code, RequestID: "gg-request"}
	}
	closing := func(cleanup error) error { return fmt.Errorf("closing the Azure Blob response: %w", cleanup) }

	tests := []struct {
		name string
		// absent removes the scripted candidate from storage before CompleteDeletion.
		absent bool
		// answer replies to the scripted candidate's first Delete; forward sends that Delete to the strict fake.
		answer func(ctx context.Context, forward func() error) error
		// qualified requires the answer to be, or directly join, an exact missing-object rejection.
		qualified bool
		wantErr   bool
		perm      rcPermanence
		// leaves must stay reachable from the failure through errors.Is.
		leaves []error
		// code is the Azure error code of the first *blob.ResponseError the failure must keep for errors.As.
		code string
	}{
		{
			name:   "Success: the strict fake's exact missing-object rejection of an absent candidate completes the plan",
			absent: true,
			answer: func(ctx context.Context, forward func() error) error {
				return forward()
			},
			qualified: true,
		},
		{
			name: "Error: a missing container's 404 establishes no absence of a stored candidate",
			answer: func(ctx context.Context, forward func() error) error {
				return errors.E(ctx, errors.CatStorage, errors.TypeNotFound, response("ContainerNotFound"))
			},
			wantErr: true, perm: rcRetryable, code: "ContainerNotFound",
		},
		{
			name: "Error: an unqualified storage NotFound establishes no absence of a stored candidate",
			answer: func(ctx context.Context, forward func() error) error {
				return errors.E(ctx, errors.CatStorage, errors.TypeNotFound, ggUnqualified)
			},
			wantErr: true, perm: rcRetryable, leaves: []error{ggUnqualified},
		},
		{
			name: "Error: a NotFound whose cause joins the missing-object response with a fault establishes no absence",
			answer: func(ctx context.Context, forward func() error) error {
				return errors.E(ctx, errors.CatStorage, errors.TypeNotFound, errors.Join(response("BlobNotFound"), ggFault))
			},
			wantErr: true, perm: rcRetryable, leaves: []error{ggFault}, code: "BlobNotFound",
		},
		{
			name: "Error: the exact missing-object rejection joined with an independent failure of a stored candidate",
			answer: func(ctx context.Context, forward func() error) error {
				return errors.Join(errors.E(ctx, errors.CatStorage, errors.TypeNotFound, response("BlobNotFound")), closing(ggFault))
			},
			qualified: true, wantErr: true, perm: rcRetryable, leaves: []error{ggFault}, code: "BlobNotFound",
		},
		{
			name:   "Error: an absent candidate's exact rejection joined with a permanent cleanup failure stays retryable",
			absent: true,
			answer: func(ctx context.Context, forward func() error) error {
				cleanup := errors.E(ctx, errors.CatResource, errors.TypeTemporaryUnavailable, errors.Join(ggFault, errors.ErrPermanent))
				return errors.Join(forward(), closing(cleanup))
			},
			qualified: true, wantErr: true, perm: rcRetryable, leaves: []error{ggFault}, code: "BlobNotFound",
		},
		{
			name: "Error: a version refusal with a separate permanent cleanup proves no version mismatch",
			answer: func(ctx context.Context, forward func() error) error {
				reject := &blob.ResponseError{StatusCode: http.StatusPreconditionFailed, Code: "ConditionNotMet"}
				cleanup := errors.E(ctx, errors.CatResource, errors.TypeTemporaryUnavailable, errors.Join(ggFault, errors.ErrPermanent))
				return errors.Join(errors.E(ctx, errors.CatStorage, errors.TypePreconditionFailed, reject), closing(cleanup))
			},
			wantErr: true, perm: rcRetryable, leaves: []error{ggFault}, code: "ConditionNotMet",
		},
		{
			name: "Error: a permanent catalog NotFound establishes no absence and stays permanent",
			answer: func(ctx context.Context, forward func() error) error {
				return errors.E(ctx, errors.CatCatalog, errors.TypeNotFound, errors.Join(ggUnqualified, errors.ErrPermanent))
			},
			wantErr: true, perm: rcPermanent, leaves: []error{ggUnqualified},
		},
	}

	for _, test := range tests {
		e := newGGEnv(t, ggOptions{})
		seam := &ggDeleteSeam{fb: e.fb}
		e.control.policy.Transport = seam.wrap
		p := e.open()
		e.expire(p)
		want := ggSorted(ggJoin(e.v1Only, []model.ObjectRef{e.orphan}))
		if len(want) < 3 {
			t.Fatalf("TestGCCompleteDeletionAbsence(%s): the fixture has %d candidates, want at least 3", test.name, len(want))
		}
		sealed, err := p.s.FenceDeletion(t.Context(), immutable.NewSlice(want))
		if err != nil {
			t.Errorf("TestGCCompleteDeletionAbsence(%s): FenceDeletion: %v", test.name, err)
			continue
		}
		etags := ggEtags(t, e, want)
		var names, locations []string
		for _, o := range want {
			names = append(names, e.fb.base+e.rel(o.Location))
			locations = append(locations, o.Location)
		}
		if test.absent {
			e.fb.remove(e.rel(want[1].Location))
		}
		seam.arm(want[1].Location, test.answer)
		mark := len(e.fb.events())

		err = p.s.CompleteDeletion(t.Context(), sealed)
		if msg := rcCheckErr(err, test.wantErr, errors.TypeTemporaryUnavailable, test.perm); msg != "" {
			t.Errorf("TestGCCompleteDeletionAbsence(%s): %s", test.name, msg)
		}
		for _, leaf := range test.leaves {
			if !errors.Is(err, leaf) {
				t.Errorf("TestGCCompleteDeletionAbsence(%s): lost %q: %v", test.name, leaf, err)
			}
		}
		var resp *blob.ResponseError
		if test.code != "" && (!errors.As(err, &resp) || resp.Code != test.code) {
			t.Errorf("TestGCCompleteDeletionAbsence(%s): lost the %s response: %v", test.name, test.code, err)
		}
		calls, replies, reply, after := seam.state()
		if test.qualified != ggQualified(reply) {
			t.Errorf("TestGCCompleteDeletionAbsence(%s): the answer %v is qualified=%t, want %t", test.name, reply, !test.qualified, test.qualified)
		}
		if test.absent && (len(replies) != 1 || !blob.MissingObject(replies[0])) {
			t.Errorf("TestGCCompleteDeletionAbsence(%s): the strict fake answered %v, want one exact missing-object rejection", test.name, replies)
		}
		if lines := rcBodies(e.rcEnv); len(lines) != 0 {
			t.Errorf("TestGCCompleteDeletionAbsence(%s): %v", test.name, lines)
		}
		if msg := ggCheckDeletes(e, etags); msg != "" {
			t.Errorf("TestGCCompleteDeletionAbsence(%s): %s", test.name, msg)
		}
		ref := ggSweep(t, e, sealed.ID)

		if !test.wantErr {
			wantSent := make([]string, 0, len(want))
			for _, name := range names {
				wantSent = append(wantSent, fmt.Sprintf("%s %s", fakeDelete, name))
			}
			if got := ggSentOn(e, mark, names); !slices.Equal(got, wantSent) || !slices.Equal(calls, locations) {
				t.Errorf("TestGCCompleteDeletionAbsence(%s): sent %v after Deletes %v, want %v after %v", test.name, got, calls, wantSent, locations)
			}
			for _, o := range want {
				if e.exists(o) {
					t.Errorf("TestGCCompleteDeletionAbsence(%s): %s survived its completed plan", test.name, o.Location)
				}
			}
			if ref.GetState() != storage.SweepState_SWEEP_STATE_COMPLETE {
				t.Errorf("TestGCCompleteDeletionAbsence(%s): the completed plan is %v, want complete", test.name, ref.GetState())
			}
			continue
		}

		// A failure deleted only the first candidate, sent no probe or resend of the scripted one and stopped.
		if !slices.Equal(calls, locations[:2]) {
			t.Errorf("TestGCCompleteDeletionAbsence(%s): Deletes %v, want exactly %v", test.name, calls, locations[:2])
		}
		wantSent := []string{fmt.Sprintf("%s %s", fakeDelete, names[0])}
		if test.absent {
			wantSent = append(wantSent, fmt.Sprintf("%s %s", fakeDelete, names[1]))
		}
		if got := ggSentOn(e, mark, names); !slices.Equal(got, wantSent) {
			t.Errorf("TestGCCompleteDeletionAbsence(%s): sent %v on the candidates, want only %v", test.name, got, wantSent)
		}
		for _, ev := range e.fb.events()[after:] {
			if ev.Kind == fakeSent && (ev.Request.Op == fakeDelete || ev.Request.Op == fakePut) {
				t.Errorf("TestGCCompleteDeletionAbsence(%s): sent %s %s after the scripted Delete failed", test.name, ev.Request.Op, ev.Request.Name)
			}
		}
		for i, o := range want {
			if gone, exists := i == 0 || i == 1 && test.absent, e.exists(o); exists == gone {
				t.Errorf("TestGCCompleteDeletionAbsence(%s): candidate %d exists=%v after the failure, want %v", test.name, i, exists, !gone)
			}
		}
		if ref.GetState() != storage.SweepState_SWEEP_STATE_SEALED {
			t.Errorf("TestGCCompleteDeletionAbsence(%s): a failed completion left the plan %v, want sealed", test.name, ref.GetState())
			continue
		}

		q := e.open()
		list, err := q.s.SealedDeletions(t.Context())
		if err != nil || list.Len() != 1 {
			t.Errorf("TestGCCompleteDeletionAbsence(%s): a restarted process lists %d plans, %v; want the one sealed", test.name, list.Len(), err)
			continue
		}
		got := list.Get(0)
		if got.ID != sealed.ID || got.Digest != sealed.Digest || !slices.Equal(got.Objects.Copy(), sealed.Objects.Copy()) {
			t.Errorf("TestGCCompleteDeletionAbsence(%s): a restarted process lists %+v, want %+v", test.name, got, sealed)
			continue
		}
		if err := q.s.CompleteDeletion(t.Context(), got); err != nil {
			t.Errorf("TestGCCompleteDeletionAbsence(%s): resumed CompleteDeletion: %v", test.name, err)
			continue
		}
		if msg := ggCheckDeletes(e, etags); msg != "" {
			t.Errorf("TestGCCompleteDeletionAbsence(%s): resumed: %s", test.name, msg)
		}
		for _, o := range want {
			if e.exists(o) {
				t.Errorf("TestGCCompleteDeletionAbsence(%s): %s survived its resumed plan", test.name, o.Location)
			}
		}
		if ref := ggSweep(t, e, sealed.ID); ref.GetState() != storage.SweepState_SWEEP_STATE_COMPLETE {
			t.Errorf("TestGCCompleteDeletionAbsence(%s): the resumed plan is %v, want complete", test.name, ref.GetState())
		}
	}
}
