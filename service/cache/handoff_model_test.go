package cache_test

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/element-of-surprise/iceflow/service/errors"
)

// The model in this file is a small, finite interleaving model of the public cache's read-lease handoff: how the
// leases of the reads that wait for one fill cover that fill's Blob I/O, when a departing reader's lease is closed at
// once or retained until the I/O joins, when a reader may start a new fill generation and when a read root may
// durably release its registration. It is not the cache, its Flight, its pools or the catalog, and it never calls
// cache.New or Get; runtime_test.go and the catalog's cache_runtime_test.go exercise those. Its domain is one object,
// two readers, each with its own read root and one lease, and at most two fill generations, and it explores one fixed
// fixture, hoFixtureShared, in which each reader may cancel, lapse and close its root. Exploration exhausts every
// enabled interleaving of that fixture. It assumes, without testing:
//   - every step is atomic. The end of a fill's body Close, the removal of the fill, the Close of its retained leases
//     and the settlement of its seats are one step, and a delivery checks its lease's liveness in that step;
//   - a lapsed lease protects no new delivery, while its registration stays durable until its root releases it: the
//     borrow's fixed local expiry precedes the registration's durable expiry by a margin within which a canceled fill's
//     I/O joins. Durable expiry and sweeping are not modeled;
//   - a root's Close first makes its lease lapse and may release the registration only once the lease is closed;
//   - each reader makes one Get. A reader that waits for an abandoned fill looks again, and joins anew, once that fill
//     has joined; hits of a resident entry are outside the model.
//
// It makes no liveness, crash or arbitrary-workload claim. Exploration fails when a bound is exceeded; it never
// truncates.

const (
	// hoReaders is the number of readers, each with its own read root and lease.
	hoReaders = 2
	// hoFills is the number of fill generations that one exploration may start.
	hoFills = 2
	// hoMaxStates is the default bound on the distinct worlds one exploration may visit.
	hoMaxStates = 200_000
	// hoMaxDepth is the default bound on the number of moves in one schedule.
	hoMaxDepth = 48
	// hoMaxEdges is the default bound on the transitions one exploration may take.
	hoMaxEdges = 2_000_000
)

var (
	// errHoBound reports that a fixture or exploration bound was exceeded. It is inconclusive and never a pass.
	errHoBound = errors.New("cache handoff model bound exceeded")
	// errHoViolation reports a transition that the safety oracle rejects: a concrete, replayable counterexample.
	errHoViolation = errors.New("cache handoff model safety violation")
)

// hoStage is where one reader's Get is.
type hoStage uint8

const (
	// hoIdle is a reader that has not joined a fill, or looks again after an abandoned fill joined.
	hoIdle hoStage = iota
	// hoSeated is a reader that waits in a fill's seat.
	hoSeated
	// hoParked is a reader that waits for an abandoned fill to join before it looks again.
	hoParked
	// hoGone is a reader that left its seat before the fill settled it.
	hoGone
	// hoOpen is a reader that holds a delivered handle.
	hoOpen
	// hoFailed is a reader whose Get failed.
	hoFailed
	// hoDone is a reader that closed its handle.
	hoDone
)

// hoStageNames are the names of the stages, in order.
var hoStageNames = [...]string{"idle", "seated", "parked", "gone", "open", "failed", "done"}

// String returns s's name.
func (s hoStage) String() string { return hoStageNames[s] }

// hoOwner is who owns one reader's lease.
type hoOwner uint8

const (
	// hoCaller is the reader's own Get, outside any fill.
	hoCaller hoOwner = iota
	// hoSeat is the reader's seat in a fill.
	hoSeat
	// hoRetained is the fill, which keeps the lease until its I/O joins.
	hoRetained
	// hoHandle is the handle delivered to the reader.
	hoHandle
	// hoClosed is nobody: the lease is closed.
	hoClosed
)

// hoOwnerNames are the names of the owners, in order.
var hoOwnerNames = [...]string{"caller", "seat", "retained", "handle", "closed"}

// String returns o's name.
func (o hoOwner) String() string { return hoOwnerNames[o] }

// hoIO is the stage of one fill generation's Blob I/O.
type hoIO uint8

const (
	// hoUnused is a generation that has not started.
	hoUnused hoIO = iota
	// hoReading is a generation whose body is being read.
	hoReading
	// hoClosing is a generation whose body's Close is in progress.
	hoClosing
	// hoJoined is a generation whose I/O has joined.
	hoJoined
)

// hoIONames are the names of the I/O stages, in order.
var hoIONames = [...]string{"unused", "reading", "closing", "joined"}

// String returns s's name.
func (s hoIO) String() string { return hoIONames[s] }

// active reports whether s is I/O in progress, which some registration must protect.
func (s hoIO) active() bool { return s == hoReading || s == hoClosing }

// hoReader is one reader: its Get's stage and its lease and read root.
type hoReader struct {
	// stage is where the reader's Get is.
	stage hoStage
	// owner is who owns the reader's lease.
	owner hoOwner
	// live reports that the lease still protects a new delivery.
	live bool
	// closing reports that the reader's root has started to close.
	closing bool
	// released reports that the root has released its registration.
	released bool
	// fill is the generation the reader joined or parked on, or -1. A reader keeps it after it leaves or settles.
	fill int8
	// covering reports that the reader's seated lease covers its fill's I/O.
	covering bool
}

// hoFill is one fill generation.
type hoFill struct {
	// io is the stage of the generation's I/O.
	io hoIO
	// abandoned reports that the generation lost its last live covering lease and was canceled.
	abandoned bool
	// failed reports that the generation's read failed, which a canceled read does.
	failed bool
}

// hoWorld is one complete, comparable state of the model.
type hoWorld struct {
	// readers are the readers, in order.
	readers [hoReaders]hoReader
	// fills are the generations, in the order they start.
	fills [hoFills]hoFill
	// current is the generation that the cache's fills map holds, or -1.
	current int8
	// overflow reports that a step needed a generation beyond hoFills; exploration then fails with errHoBound.
	overflow bool
}

// describe renders w on one line.
func (w *hoWorld) describe() string {
	var b strings.Builder
	for r, rd := range w.readers {
		fmt.Fprintf(&b, "r%d[%s lease=%s live=%t closing=%t released=%t fill=%d covering=%t] ", r, rd.stage, rd.owner,
			rd.live, rd.closing, rd.released, rd.fill, rd.covering)
	}
	for f, fl := range w.fills {
		fmt.Fprintf(&b, "f%d[%s abandoned=%t failed=%t] ", f, fl.io, fl.abandoned, fl.failed)
	}
	fmt.Fprintf(&b, "current=%d", w.current)
	return b.String()
}

// hoKind is the kind of one move.
type hoKind uint8

const (
	// hoJoin makes an idle reader with a live lease join the current fill, start one or park on an abandoned one.
	hoJoin hoKind = iota
	// hoRefuse fails an idle reader whose lease lapsed, closing the lease.
	hoRefuse
	// hoLapse makes a reader's lease stop protecting new deliveries.
	hoLapse
	// hoCloseRoot starts the Close of a reader's root, which makes its lease lapse.
	hoCloseRoot
	// hoRelease completes a closing root's release of its registration.
	hoRelease
	// hoLeave makes a waiting reader stop waiting, by its cancellation or its lease's lapse.
	hoLeave
	// hoHandleClose closes a reader's delivered handle and its lease.
	hoHandleClose
	// hoReadEnd ends a generation's body read.
	hoReadEnd
	// hoBodyClose ends a generation's body Close, joining its I/O and settling its seats.
	hoBodyClose
)

// hoKindNames are the names of the kinds, in order.
var hoKindNames = [...]string{"join", "refuse", "lapse", "close-root", "release", "leave", "close-handle", "read-end", "body-close"}

// hoMove is one move: its kind and the reader or, for hoReadEnd and hoBodyClose, the generation it applies to.
type hoMove struct {
	// kind is the move's kind.
	kind hoKind
	// who is the index of the reader or generation.
	who int
}

// String returns mv's kind and target.
func (mv hoMove) String() string {
	if mv.kind >= hoReadEnd {
		return fmt.Sprintf("%s(f%d)", hoKindNames[mv.kind], mv.who)
	}
	return fmt.Sprintf("%s(r%d)", hoKindNames[mv.kind], mv.who)
}

// hoDefect names one guard that a policy omits, or none.
type hoDefect uint8

const (
	// hoIntact omits no guard.
	hoIntact hoDefect = iota
	// hoDropLast closes a departing reader's lease at once even when no other lease covers the fill.
	hoDropLast
	// hoStaleCover counts a lapsed lease as covering when a reader leaves.
	hoStaleCover
	// hoEarlyClose closes retained leases when the body read ends, before the body's Close.
	hoEarlyClose
	// hoNoWait lets a root release its registration without waiting for its lease's Close.
	hoNoWait
	// hoJoinAbandoned starts a new generation beside an abandoned one whose I/O still runs.
	hoJoinAbandoned
	// hoKeepRetained never closes retained leases.
	hoKeepRetained
	// hoDeliverLapsed delivers without checking the seat's lease.
	hoDeliverLapsed
)

// hoViolation is the oracle's verdict on one transition.
type hoViolation uint8

const (
	// hoNone is an accepted transition.
	hoNone hoViolation = iota
	// hoHandoff is a departing covering lease closed while no other live lease covered the fill's active I/O.
	hoHandoff
	// hoUnprotected is active I/O that no held lease of an unreleased registration covers.
	hoUnprotected
	// hoDuplicate is two generations' I/O active at once.
	hoDuplicate
	// hoOrphan is a lease retained by a generation whose I/O has joined, which its root can never release.
	hoOrphan
	// hoExpired is a delivery under a lapsed lease.
	hoExpired
)

// hoViolationNames are the names of the verdicts, in order.
var hoViolationNames = [...]string{"none", "handoff", "unprotected", "duplicate", "orphan", "expired"}

// String returns v's name.
func (v hoViolation) String() string { return hoViolationNames[v] }

// hoEffect is what one transition did that its resulting world alone does not show.
type hoEffect struct {
	// dropped is the reader whose seated lease a leave closed, or -1.
	dropped int
	// delivered marks the readers that the transition delivered a handle to.
	delivered [hoReaders]bool
}

// hoFixture fixes which readers may cancel, lapse and close their roots.
type hoFixture struct {
	// leave, lapse and closeRoot enable the matching moves of each reader.
	leave, lapse, closeRoot [hoReaders]bool
}

// hoFixtureShared lets both readers cancel, lapse and close their roots.
func hoFixtureShared() (hoFixture, []hoGoal) {
	all := [hoReaders]bool{true, true}
	fx := hoFixture{leave: all, lapse: all, closeRoot: all}
	goals := []hoGoal{
		{name: "a departed reader's root released while the fill it left still runs", holds: func(w *hoWorld) bool {
			return slices.ContainsFunc(w.readers[:], func(rd hoReader) bool {
				return rd.stage == hoGone && rd.released && w.fills[rd.fill].io.active()
			})
		}},
		{name: "the last covering lease retained while abandoned I/O runs", holds: func(w *hoWorld) bool {
			return slices.ContainsFunc(w.readers[:], func(rd hoReader) bool {
				return rd.owner == hoRetained && w.fills[rd.fill].io.active()
			})
		}},
		{name: "a reader parked on an abandoned fill", holds: func(w *hoWorld) bool {
			return slices.ContainsFunc(w.readers[:], func(rd hoReader) bool { return rd.stage == hoParked })
		}},
		{name: "a second generation delivered after the abandoned one joined", holds: func(w *hoWorld) bool {
			return w.fills[1].io == hoJoined && slices.ContainsFunc(w.readers[:], func(rd hoReader) bool {
				return rd.fill == 1 && (rd.stage == hoOpen || rd.stage == hoDone)
			})
		}},
		{name: "a lapsed waiter refused the bytes that its fill delivered", holds: func(w *hoWorld) bool {
			return slices.ContainsFunc(w.readers[:], func(rd hoReader) bool {
				return rd.stage == hoFailed && rd.fill >= 0 && w.fills[rd.fill].io == hoJoined && !w.fills[rd.fill].failed
			})
		}},
		{name: "every root released with no I/O in progress", holds: func(w *hoWorld) bool {
			return !slices.ContainsFunc(w.readers[:], func(rd hoReader) bool { return !rd.released }) &&
				!slices.ContainsFunc(w.fills[:], func(f hoFill) bool { return f.io.active() })
		}},
	}
	return fx, goals
}

// hoPolicy is the cache's handoff policy, with at most one guard omitted.
type hoPolicy struct {
	// fx is the fixture.
	fx hoFixture
	// defect is the omitted guard, or hoIntact.
	defect hoDefect
	// moves are every move, in the order exploration tries them.
	moves []hoMove
}

// newHoPolicy returns the policy of fx that omits d's guard.
func newHoPolicy(fx hoFixture, d hoDefect) *hoPolicy {
	p := &hoPolicy{fx: fx, defect: d}
	for k := hoJoin; k <= hoHandleClose; k++ {
		for r := range hoReaders {
			p.moves = append(p.moves, hoMove{kind: k, who: r})
		}
	}
	for k := hoReadEnd; k <= hoBodyClose; k++ {
		for f := range hoFills {
			p.moves = append(p.moves, hoMove{kind: k, who: f})
		}
	}
	return p
}

// start returns the initial world: every reader idle with a live lease and no generation started.
func (p *hoPolicy) start() hoWorld {
	w := hoWorld{current: -1}
	for r := range w.readers {
		w.readers[r] = hoReader{live: true, fill: -1}
	}
	return w
}

// step applies mv to w and returns the resulting world, its effect and whether mv was enabled in w.
func (p *hoPolicy) step(w hoWorld, mv hoMove) (hoWorld, hoEffect, bool) {
	e := hoEffect{dropped: -1}
	var ok bool
	switch mv.kind {
	case hoReadEnd, hoBodyClose:
		ok = p.io(&w, &e, mv)
	default:
		ok = p.reader(&w, &e, mv)
	}
	return w, e, ok
}

// reader applies a reader's move mv to w, recording its effect in e, and reports whether it was enabled.
func (p *hoPolicy) reader(w *hoWorld, e *hoEffect, mv hoMove) bool {
	r := mv.who
	rd := &w.readers[r]
	switch mv.kind {
	case hoJoin:
		if rd.stage != hoIdle || !rd.live {
			return false
		}
		p.join(w, r)
	case hoRefuse:
		if rd.stage != hoIdle || rd.live {
			return false
		}
		rd.stage, rd.owner = hoFailed, hoClosed
	case hoLapse:
		if !p.fx.lapse[r] || !rd.live || rd.owner == hoClosed {
			return false
		}
		rd.live = false
	case hoCloseRoot:
		if !p.fx.closeRoot[r] || rd.closing {
			return false
		}
		rd.closing, rd.live = true, false
	case hoRelease:
		if !rd.closing || rd.released || (rd.owner != hoClosed && p.defect != hoNoWait) {
			return false
		}
		rd.released = true
	case hoLeave:
		if (rd.stage != hoSeated && rd.stage != hoParked) || (!p.fx.leave[r] && rd.live) {
			return false
		}
		p.leave(w, e, r)
	case hoHandleClose:
		if rd.stage != hoOpen {
			return false
		}
		rd.stage, rd.owner = hoDone, hoClosed
	}
	return true
}

// join seats reader r in the current generation, parks it on an abandoned one or starts a new one, as [Cache.join]
// does. A start beyond hoFills sets w.overflow.
func (p *hoPolicy) join(w *hoWorld, r int) {
	rd := &w.readers[r]
	if cur := w.current; cur >= 0 {
		switch {
		case !w.fills[cur].abandoned:
			rd.stage, rd.fill, rd.owner, rd.covering = hoSeated, cur, hoSeat, true
			return
		case p.defect != hoJoinAbandoned:
			rd.stage, rd.fill = hoParked, cur
			return
		}
	}
	f := slices.IndexFunc(w.fills[:], func(fl hoFill) bool { return fl.io == hoUnused })
	if f < 0 {
		w.overflow = true
		return
	}
	w.fills[f].io, w.current = hoReading, int8(f)
	rd.stage, rd.fill, rd.owner, rd.covering = hoSeated, int8(f), hoSeat, true
}

// leave ends reader r's wait, as [Cache.leave] does: a parked reader fails and closes its lease, and a seated one
// either closes its lease at once, when another seat's live lease still covers the fill, or leaves it retained by the
// fill, which it abandons.
func (p *hoPolicy) leave(w *hoWorld, e *hoEffect, r int) {
	rd := &w.readers[r]
	if rd.stage == hoParked {
		rd.stage, rd.owner = hoFailed, hoClosed
		return
	}
	rd.stage = hoGone
	switch {
	case rd.covering && p.defect != hoDropLast && !p.covered(w, r):
		rd.owner = hoRetained
		w.fills[rd.fill].abandoned = true
	default:
		rd.owner, e.dropped = hoClosed, r
	}
	rd.covering = false
}

// covered reports whether a seat other than reader r's in r's generation holds a covering lease that is live, or,
// under hoStaleCover, any covering lease.
func (p *hoPolicy) covered(w *hoWorld, r int) bool {
	for o, rd := range w.readers {
		if o != r && rd.stage == hoSeated && rd.fill == w.readers[r].fill && rd.covering && (rd.live || p.defect == hoStaleCover) {
			return true
		}
	}
	return false
}

// io applies a generation's move mv to w, recording its effect in e, and reports whether it was enabled.
func (p *hoPolicy) io(w *hoWorld, e *hoEffect, mv hoMove) bool {
	f := mv.who
	fl := &w.fills[f]
	switch mv.kind {
	case hoReadEnd:
		if fl.io != hoReading {
			return false
		}
		fl.io, fl.failed = hoClosing, fl.abandoned
		if p.defect == hoEarlyClose {
			p.closeRetained(w, f)
		}
	case hoBodyClose:
		if fl.io != hoClosing {
			return false
		}
		p.finish(w, e, f)
	}
	return true
}

// finish joins generation f's I/O, as [Cache.finish] and [Cache.settle] do: it removes f from the cache's fills,
// closes the leases it retained, wakes the readers parked on it and settles its seats, delivering to each seated
// reader whose lease is live when the read succeeded and failing the others.
func (p *hoPolicy) finish(w *hoWorld, e *hoEffect, f int) {
	fl := &w.fills[f]
	fl.io = hoJoined
	if w.current == int8(f) {
		w.current = -1
	}
	if p.defect != hoKeepRetained {
		p.closeRetained(w, f)
	}
	for r := range w.readers {
		rd := &w.readers[r]
		if rd.fill != int8(f) {
			continue
		}
		switch rd.stage {
		case hoParked:
			rd.stage, rd.fill = hoIdle, -1
		case hoSeated:
			rd.covering = false
			if !fl.failed && (rd.live || p.defect == hoDeliverLapsed) {
				rd.stage, rd.owner, e.delivered[r] = hoOpen, hoHandle, true
				continue
			}
			rd.stage, rd.owner = hoFailed, hoClosed
		}
	}
}

// closeRetained closes every lease that generation f retained.
func (p *hoPolicy) closeRetained(w *hoWorld, f int) {
	for r := range w.readers {
		if rd := &w.readers[r]; rd.owner == hoRetained && rd.fill == int8(f) {
			rd.owner = hoClosed
		}
	}
}

// hoCheck is the safety oracle. It judges the transition that produced w with effect e independently of the policy's
// guards, in this order: a departing covering lease closed while the fill's I/O was active and no other seat's live
// lease covered it; active I/O that no held lease of an unreleased registration covers; two generations' I/O active at
// once; a lease still retained by a generation whose I/O has joined; and a delivery under a lapsed lease.
func hoCheck(w *hoWorld, e hoEffect) hoViolation {
	if e.dropped >= 0 {
		f := w.readers[e.dropped].fill
		if w.fills[f].io.active() && !hoLiveCover(w, f, e.dropped) {
			return hoHandoff
		}
	}
	active := 0
	for f, fl := range w.fills {
		if !fl.io.active() {
			continue
		}
		active++
		if !hoProtected(w, int8(f)) {
			return hoUnprotected
		}
	}
	if active > 1 {
		return hoDuplicate
	}
	for r, rd := range w.readers {
		if rd.owner == hoRetained && w.fills[rd.fill].io == hoJoined {
			return hoOrphan
		}
		if e.delivered[r] && !rd.live {
			return hoExpired
		}
	}
	return hoNone
}

// hoLiveCover reports whether a reader other than except is seated in generation f with a live covering lease.
func hoLiveCover(w *hoWorld, f int8, except int) bool {
	for r, rd := range w.readers {
		if r != except && rd.fill == f && rd.stage == hoSeated && rd.covering && rd.live {
			return true
		}
	}
	return false
}

// hoProtected reports whether a reader whose root has not released its registration holds a lease that covers
// generation f's I/O: seated and covering, or retained by f.
func hoProtected(w *hoWorld, f int8) bool {
	for _, rd := range w.readers {
		held := (rd.owner == hoSeat && rd.covering) || rd.owner == hoRetained
		if rd.fill == f && held && !rd.released {
			return true
		}
	}
	return false
}

// hoGoal is a reachability obligation: some explored world must satisfy holds, so a policy that refuses or blocks
// every step cannot pass.
type hoGoal struct {
	// name describes the obligation.
	name string
	// holds reports whether a world satisfies it.
	holds func(*hoWorld) bool
}

// hoBounds limits one exploration's distinct worlds, schedule depth and transitions. A zero field selects its default.
type hoBounds struct{ states, depth, edges int }

// orDefault returns b with each zero field replaced by its default bound.
func (b hoBounds) orDefault() hoBounds {
	if b.states == 0 {
		b.states = hoMaxStates
	}
	if b.depth == 0 {
		b.depth = hoMaxDepth
	}
	if b.edges == 0 {
		b.edges = hoMaxEdges
	}
	return b
}

// hoExplorer is an exhaustive depth-first explorer of a policy's enabled moves, memoized on the complete world. It
// checks every transition with the oracle before it consults the visited set, so a bad transition into an already
// visited world is still rejected.
type hoExplorer struct {
	// p is the explored policy.
	p *hoPolicy
	// limit is the exploration's bounds.
	limit hoBounds
	// goals are the reachability obligations, and hits and witness count the worlds that satisfy each and keep the
	// first schedule that reached one.
	goals   []hoGoal
	hits    []int
	witness [][]hoMove
	// seen is the set of visited worlds.
	seen map[hoWorld]struct{}
	// path is the schedule that reaches the world being walked.
	path []hoMove
	// bad and found are the first rejected schedule and its verdict.
	bad   []hoMove
	found hoViolation
	// edges, terminals and deep count transitions, worlds without an enabled move and the longest schedule.
	edges, terminals, deep int
}

// hoExplore walks every interleaving of p's enabled moves from its initial world. It returns an error wrapping
// errHoViolation at the first transition that the oracle rejects, one wrapping errHoBound when a bound is exceeded,
// and nil only after it visits every reachable world.
func hoExplore(p *hoPolicy, goals []hoGoal, limit hoBounds) (*hoExplorer, error) {
	e := &hoExplorer{p: p, limit: limit.orDefault(), goals: goals, hits: make([]int, len(goals)),
		witness: make([][]hoMove, len(goals)), seen: map[hoWorld]struct{}{}}
	return e, e.walk(p.start())
}

// walk visits w, which the oracle accepted and e.path reaches, records the goals that w satisfies, and then checks and
// walks every move enabled in w.
func (e *hoExplorer) walk(w hoWorld) error {
	if _, ok := e.seen[w]; ok {
		return nil
	}
	if len(e.seen) == e.limit.states {
		return fmt.Errorf("%w: more than %d worlds", errHoBound, e.limit.states)
	}
	e.seen[w] = struct{}{}
	e.deep = max(e.deep, len(e.path))
	for k, g := range e.goals {
		if g.holds(&w) {
			if e.hits[k] == 0 {
				e.witness[k] = slices.Clone(e.path)
			}
			e.hits[k]++
		}
	}
	enabled := false
	for _, mv := range e.p.moves {
		next, eff, ok := e.p.step(w, mv)
		if !ok {
			continue
		}
		enabled = true
		switch {
		case len(e.path) == e.limit.depth:
			return fmt.Errorf("%w: a schedule longer than %d moves", errHoBound, e.limit.depth)
		case e.edges == e.limit.edges:
			return fmt.Errorf("%w: more than %d transitions", errHoBound, e.limit.edges)
		case next.overflow:
			return fmt.Errorf("%w: more than %d fill generations", errHoBound, hoFills)
		}
		e.edges++
		e.path = append(e.path, mv)
		if v := hoCheck(&next, eff); v != hoNone {
			e.bad, e.found = slices.Clone(e.path), v
			return fmt.Errorf("%w: %s", errHoViolation, v)
		}
		err := e.walk(next)
		e.path = e.path[:len(e.path)-1]
		if err != nil {
			return err
		}
	}
	if !enabled {
		e.terminals++
	}
	return nil
}

// replay reapplies path from the initial world. Every move must be enabled, and only the last transition may be
// rejected. It returns the final world and the oracle's verdict on the last transition.
func (p *hoPolicy) replay(path []hoMove) (hoWorld, hoViolation, error) {
	w, v := p.start(), hoNone
	for k, mv := range path {
		if v != hoNone {
			return w, v, fmt.Errorf("move %d (%s) follows a rejected transition", k+1, mv)
		}
		next, eff, ok := p.step(w, mv)
		if !ok {
			return w, v, fmt.Errorf("move %d (%s) is not enabled", k+1, mv)
		}
		w, v = next, hoCheck(&next, eff)
	}
	return w, v, nil
}

// trace renders path from the initial world, with one move and its resulting world per line and the oracle's verdict
// on any rejected transition.
func (p *hoPolicy) trace(path []hoMove) string {
	var b strings.Builder
	w := p.start()
	fmt.Fprintf(&b, "\n    start %s", w.describe())
	for k, mv := range path {
		next, eff, ok := p.step(w, mv)
		if !ok {
			fmt.Fprintf(&b, "\n    %2d %s is not enabled", k+1, mv)
			break
		}
		w = next
		fmt.Fprintf(&b, "\n    %2d %-16s %s", k+1, mv, w.describe())
		if v := hoCheck(&w, eff); v != hoNone {
			fmt.Fprintf(&b, " => %s", v)
		}
	}
	return b.String()
}

// TestModelCacheHandoff explores every interleaving of the shared fixture under the intact handoff policy. It requires
// that the oracle rejects no transition and that each reachability obligation, including a handoff that lets a
// departed reader's root release while the fill still runs and a retained last lease, holds in some explored world. A
// deliberately small bound must fail exploration with errHoBound instead of truncating it.
//
// The test runs in parallel with the package's other tests because it shares no state with them.
func TestModelCacheHandoff(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		// limit bounds the exploration.
		limit   hoBounds
		wantErr bool
	}{
		{name: "Success: handoff, retention, parking, regeneration and release are all safe"},
		{name: "Error: exceeding the world bound fails exploration", limit: hoBounds{states: 10}, wantErr: true},
		{name: "Error: exceeding the depth bound fails exploration", limit: hoBounds{depth: 3}, wantErr: true},
		{name: "Error: exceeding the transition bound fails exploration", limit: hoBounds{edges: 10}, wantErr: true},
	}
	for _, test := range tests {
		fx, goals := hoFixtureShared()
		p := newHoPolicy(fx, hoIntact)
		e, err := hoExplore(p, goals, test.limit)
		switch {
		case test.wantErr:
			// errHoBound, not errHoViolation or nil, protects the bound branches of walk: an exceeded bound must fail
			// as inconclusive, never pass or look like a counterexample.
			if !errors.Is(err, errHoBound) {
				t.Errorf("TestModelCacheHandoff(%s): got err == %v, want %v", test.name, err, errHoBound)
			}
			continue
		case err != nil:
			t.Errorf("TestModelCacheHandoff(%s): got err == %v, want nil; trace:%s", test.name, err, p.trace(e.bad))
			continue
		}
		limit := test.limit.orDefault()
		t.Logf("%s: %d worlds, %d transitions, %d terminals, depth %d (bounds: %d worlds, depth %d, %d transitions)",
			test.name, len(e.seen), e.edges, e.terminals, e.deep, limit.states, limit.depth, limit.edges)
		for k, g := range goals {
			if e.hits[k] == 0 {
				t.Errorf("TestModelCacheHandoff(%s): %q is unreachable", test.name, g.name)
				continue
			}
			t.Logf("  reached %q in %d worlds; first witness %v", g.name, e.hits[k], e.witness[k])
		}
	}
}

// TestModelCacheHandoffCounterexample omits one guard at a time and requires exploration to find a transition that the
// independent oracle rejects with the expected violation, replayable from the initial world, in which fact holds. The
// intact control requires the same search to find no counterexample.
//
// The test runs in parallel with the package's other tests because it shares no state with them.
func TestModelCacheHandoffCounterexample(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		// defect is the omitted guard.
		defect hoDefect
		// want is the expected verdict.
		want hoViolation
		// fact must hold in the replayed rejected world.
		fact    func(*hoWorld) bool
		wantErr bool
	}{
		{name: "Success: the intact policy has no counterexample"},
		{
			name:   "Error: closing the last covering lease at once leaves the fill's I/O to a root that may release",
			defect: hoDropLast, want: hoHandoff, wantErr: true,
			fact: func(w *hoWorld) bool {
				return slices.ContainsFunc(w.readers[:], func(rd hoReader) bool {
					return rd.stage == hoGone && rd.owner == hoClosed && w.fills[rd.fill].io.active()
				})
			},
		},
		{
			name:   "Error: counting a lapsed lease as cover hands the fill to a lease that no longer protects it",
			defect: hoStaleCover, want: hoHandoff, wantErr: true,
			fact: func(w *hoWorld) bool {
				return slices.ContainsFunc(w.readers[:], func(rd hoReader) bool { return rd.stage == hoSeated && !rd.live })
			},
		},
		{
			name:   "Error: closing retained leases when the read ends leaves the body's Close unprotected",
			defect: hoEarlyClose, want: hoUnprotected, wantErr: true,
			fact: func(w *hoWorld) bool {
				return slices.ContainsFunc(w.fills[:], func(f hoFill) bool { return f.io == hoClosing })
			},
		},
		{
			name:   "Error: a root that releases without waiting for its lease leaves the fill unprotected",
			defect: hoNoWait, want: hoUnprotected, wantErr: true,
			fact: func(w *hoWorld) bool {
				return slices.ContainsFunc(w.readers[:], func(rd hoReader) bool { return rd.released && rd.owner != hoClosed })
			},
		},
		{
			name:   "Error: starting a generation beside an abandoned one duplicates the I/O",
			defect: hoJoinAbandoned, want: hoDuplicate, wantErr: true,
			fact: func(w *hoWorld) bool { return w.fills[0].abandoned && w.fills[1].io == hoReading },
		},
		{
			name:   "Error: never closing retained leases keeps a root from ever releasing",
			defect: hoKeepRetained, want: hoOrphan, wantErr: true,
			fact: func(w *hoWorld) bool {
				return slices.ContainsFunc(w.readers[:], func(rd hoReader) bool { return rd.owner == hoRetained })
			},
		},
		{
			name:   "Error: delivering without checking the lease hands bytes to a lapsed reader",
			defect: hoDeliverLapsed, want: hoExpired, wantErr: true,
			fact: func(w *hoWorld) bool {
				return slices.ContainsFunc(w.readers[:], func(rd hoReader) bool { return rd.stage == hoOpen && !rd.live })
			},
		},
	}
	for _, test := range tests {
		fx, _ := hoFixtureShared()
		p := newHoPolicy(fx, test.defect)
		e, err := hoExplore(p, nil, hoBounds{})
		switch {
		case !test.wantErr && err != nil:
			t.Errorf("TestModelCacheHandoffCounterexample(%s): got err == %v, want nil; trace:%s", test.name, err, p.trace(e.bad))
			continue
		case !test.wantErr:
			t.Logf("%s: no counterexample in %d worlds, %d transitions", test.name, len(e.seen), e.edges)
			continue
		// errHoViolation, not errHoBound, protects the counterexample branch of walk: an exceeded bound is inconclusive
		// and must not count as finding the omitted guard's violation.
		case !errors.Is(err, errHoViolation):
			t.Errorf("TestModelCacheHandoffCounterexample(%s): got err == %v, want %v", test.name, err, errHoViolation)
			continue
		}
		trace := p.trace(e.bad)
		if e.found != test.want {
			t.Errorf("TestModelCacheHandoffCounterexample(%s): got violation %s, want %s; trace:%s", test.name, e.found,
				test.want, trace)
			continue
		}
		w, v, err := p.replay(e.bad)
		if err != nil || v != test.want || !test.fact(&w) {
			t.Errorf("TestModelCacheHandoffCounterexample(%s): replay got (%s, %v) or lacks the expected fact, want %s; trace:%s",
				test.name, v, err, test.want, trace)
			continue
		}
		t.Logf("%s: %s after %d worlds, %d transitions; trace:%s", test.name, e.found, len(e.seen), e.edges, trace)
	}
}
