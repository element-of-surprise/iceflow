package catalog_test

// Native regressions for where the history frontiers' capture walk runs, ported from the approved two-frontier
// prototype's section correction (S/history-frontier-opus/section, history_capture_section_test.go 4b4c4878). Reserve's
// paired section authenticates the current pointer without capturing history, so it never walks older snapshots while
// it holds the lifetime gate and pointer lease. The prototype-only TestHistoryCaptureSpent and
// TestHistoryCaptureCanceled are not ported. None of them is conformance or runtime acceptance.

import (
	"slices"
	"testing"
	"time"

	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
)

// hcEnv is a process whose verified chain cache holds a head three snapshots past its pending history frontier, whose
// window has ended, and a fresh publication another process identified.
type hcEnv struct {
	e        *rtEnv
	p        rtProcess
	chain    hfChain
	pub      rtPublication
	deadline time.Time
}

// newHCEnv has the process observe snapshot 1 at 60s and authenticate snapshot 4 at 200s, while snapshot 1's window
// still ran, then moves to 370s, past the window's end at 361s. Authenticating snapshot 4 read snapshots 3 and 2 before
// any section; a later read of the cached head reads no older snapshot to authenticate it.
func newHCEnv(t *testing.T) hcEnv {
	t.Helper()
	e := newRTEnv(t, rtOptions{})
	g := e.graph()
	e.seed(g.Objects)
	e.fb.clock.Advance(10 * time.Minute)
	idp := e.process(64, nil)
	p := e.process(64, func(args *catalog.NewArgs) { args.Retention.History = hfHistory })
	chain := newHFChain(e, g)
	e.fb.clock.Advance(time.Minute)
	chain.append(e)
	chain.observe(t, p)
	e.fb.clock.Advance(140 * time.Second)
	for range 3 {
		chain.append(e)
	}
	chain.observe(t, p)
	e.fb.clock.Advance(170 * time.Second)
	pub := e.publication(idp.s)
	return hcEnv{e: e, p: p, chain: chain, pub: pub, deadline: e.fb.clock.Now().Add(4 * time.Minute)}
}

// gated returns the snapshots older than the chain's head that the process read after the first from journal entries
// while it held the lifetime gate, from an applied acquisition of the gate to the release it sent, and all of them it
// read.
func (h hcEnv) gated(from int) (gated, all []string) {
	gate := h.e.fb.name(rtGate)
	var older []string
	for _, s := range h.chain[:len(h.chain)-1] {
		older = append(older, h.e.fb.name(s.obj.Rel))
	}
	held := false
	for _, ev := range h.e.fb.events()[from:] {
		r := ev.Request
		switch {
		case r.Client != h.p.client:
		case ev.Kind == fakeApplied && r.Op == fakeAcquire && r.Name == gate && ev.Status/100 == 2:
			held = true
		case ev.Kind == fakeSent && r.Op == fakeRelease && r.Name == gate:
			held = false
		case ev.Kind == fakeSent && r.Op == fakeGet && slices.Contains(older, r.Name):
			all = append(all, r.Name)
			if held {
				gated = append(gated, r.Name)
			}
		}
	}
	return gated, all
}

// TestHistoryCaptureSection reserves through a process whose pending history frontier's window has ended. Reserve's
// paired section reads the cached current head, which needs no older snapshot to authenticate: a section that holds the
// lifetime gate must not walk the head's ancestry to capture history.
func TestHistoryCaptureSection(t *testing.T) {
	t.Parallel()

	h := newHCEnv(t)
	before := len(h.e.fb.events())
	ticket, err := h.p.s.Reserve(t.Context(), h.e.reserveArgs(h.pub, h.deadline))
	if err != nil {
		t.Fatalf("TestHistoryCaptureSection: Reserve: got err == %v, want err == nil", err)
	}
	if msg := rtReserved(h.e, h.p, h.pub, h.deadline, ticket, 1); msg != "" {
		t.Errorf("TestHistoryCaptureSection: %s", msg)
	}
	gated, all := h.gated(before)
	t.Logf("TestHistoryCaptureSection: Reserve read older snapshots %v, %d of them under the gate", all, len(gated))
	if len(gated) != 0 {
		t.Errorf("TestHistoryCaptureSection: RED: Reserve read older snapshots %v while holding the lifetime gate, want none", gated)
	}
}

// TestHistoryCaptureOutOfOrder is a control for both runtimes: one Current of the same chain's older head finishes
// after another authenticated and, in the prototype, captured from a newer head. Snapshot 1's window ended before
// either read, so the newer read promotes it and captures snapshot 3; the older read then observes snapshot 2 and must
// return it, and later reads must go on along the chain.
func TestHistoryCaptureOutOfOrder(t *testing.T) {
	t.Parallel()

	e := newRTEnv(t, rtOptions{})
	g := e.graph()
	e.seed(g.Objects)
	e.fb.clock.Advance(10 * time.Minute)
	p := e.process(64, func(args *catalog.NewArgs) { args.Retention.History = hfHistory })
	chain := newHFChain(e, g)
	e.fb.clock.Advance(time.Minute)
	chain.append(e)
	chain.observe(t, p)
	e.fb.clock.Advance(310 * time.Second)
	chain.append(e)

	ctx := t.Context()
	held := e.fb.arm(fakeFault{Match: e.fb.on(fakeGet, chain[2].obj.Rel), Hold: true})
	var older catalog.View
	var err error
	group := context.Pool(ctx).Group()
	group.Go(ctx, func(ctx context.Context) error {
		older, err = p.s.Current(ctx)
		return nil
	})
	held.InFlight()
	chain.append(e)
	chain.observe(t, p)
	held.Apply()
	held.Respond(fakeAnswered)
	if werr := group.Wait(ctx); werr != nil {
		t.Fatalf("TestHistoryCaptureOutOfOrder: %v", werr)
	}
	if err != nil || older.Snapshot.GetID() != chain[2].id {
		t.Errorf("TestHistoryCaptureOutOfOrder: held Current: got %s, %v, want snapshot 2", older.Snapshot.GetID(), err)
	}
	chain.observe(t, p)
	e.fb.clock.Advance(6 * time.Minute)
	chain.append(e)
	chain.observe(t, p)
}
