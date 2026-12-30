package catalog_test

// Native public test of the two-frontier prototype's descent check (S/history-frontier-opus). It is new behavior,
// not RED evidence for the history cache bug: the pinned runtime keeps no frontiers and fails it by accepting the
// fork. Not conformance or runtime acceptance.

import (
	"testing"
	"time"

	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
)

// TestHistoryFrontierFork races two reads of a forked pointer, as the chain cache allows: a held read authenticates
// fork snapshot 2 against snapshot 1, cached before its pointer read, after another read already cached trunk snapshot
// 2 while snapshot 1's pending window still ran. The held read observes once it ended, so it promotes snapshot 1 and
// makes the fork, a verified descendant, the pending frontier. A later trunk head that does not pass through the fork
// must fail as corrupt metadata rather than become a frontier.
func TestHistoryFrontierFork(t *testing.T) {
	t.Parallel()

	e := newRTEnv(t, rtOptions{})
	g := e.graph()
	e.seed(g.Objects)
	e.fb.clock.Advance(10 * time.Minute)
	p := e.process(64, func(args *catalog.NewArgs) { args.Retention.History = hfHistory })
	trunk := newHFChain(e, g)
	e.fb.clock.Advance(time.Minute)
	trunk.append(e)
	trunk.observe(t, p)

	// Snapshot 1 was observed at 60s, so its window ends at 361s.
	e.fb.clock.Advance(280 * time.Second)
	fork := append(hfChain(nil), trunk...)
	fork.append(e)
	held := e.fb.arm(fakeFault{Match: e.fb.on(fakeGet, fork[2].obj.Rel), Hold: true})
	ctx := t.Context()
	var forked catalog.View
	var ferr error
	group := context.Pool(ctx).Group()
	group.Go(ctx, func(ctx context.Context) error {
		forked, ferr = p.s.Current(ctx)
		return nil
	})
	held.InFlight()
	trunk.append(e)
	trunk.observe(t, p)
	e.fb.clock.Advance(30 * time.Second)
	held.Apply()
	held.Respond(fakeAnswered)
	if err := group.Wait(ctx); err != nil {
		t.Fatalf("TestHistoryFrontierFork: %v", err)
	}
	if ferr != nil || forked.Snapshot.GetID() != fork[2].id {
		t.Fatalf("TestHistoryFrontierFork: held read got %s, %v, want the fork", forked.Snapshot.GetID(), ferr)
	}

	e.fb.clock.Advance(6 * time.Minute)
	trunk.append(e)
	_, err := p.s.Current(ctx)
	if msg := rtCheckErr(err, true, errors.TypeCorruptMetadata, rtPermanent); msg != "" {
		t.Errorf("TestHistoryFrontierFork: a head past the fork frontier: %s", msg)
	}
}
