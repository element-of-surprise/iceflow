package cache_test

import (
	"crypto/sha256"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// The model in this file is a small, finite interleaving model of DESIGN.md's immutable-cache ownership rules, written
// before the cache exists. It is not the cache, sync.Flight, chans, Blob, staging or garbage collection, and it never
// calls cache.New, Get or Publish. Its domain is two immutable objects, two physical cache-file slots and at most
// three callers, but it explores only four fixed fixtures: sharedFixture, identityFixture, uploadFixture and
// capacityFixture. Each fixes its callers' keys and authorization, their permitted cancellation or expiry, the upload
// writer, the cleanup failures and the capacity. Exploration exhausts every enabled interleaving within each fixture;
// it does not enumerate every combination of those choices up to the domain's sizes. It assumes, without testing:
//   - objects is the authoritative immutable Blob fixture. No cache step, eviction or cleanup changes it. An upload is
//     readable only after an explicit confirmation step; sealing local bytes is not confirmation;
//   - each caller's authorization is a trusted, fixed fixture input. Registration expiry and request cancellation only
//     make a caller ineligible for a new handle. There is no revocation and no promise that a held ReaderAt rechecks
//     access on each read;
//   - every step is atomic. A cold fill reads and verifies confirmed bytes, charges them, then materializes, indexes
//     and pins them in one step. A cleanup either removes a slot's bytes and refunds its charge, or fails and keeps
//     both;
//   - capacity, slots and callers are fixture limits, not measured OS quota or production defaults.
//
// It makes no liveness, crash, restart or arbitrary-workload claim. Exploration fails when a bound is exceeded; it
// never truncates.

const (
	// objectCount is the number of immutable objects in the authoritative fixture.
	objectCount = 2
	// slotCount is the number of physical cache-file slots.
	slotCount = 2
	// maxCallers bounds a fixture's independently admitted callers. Each owns at most one offer or handle, so it also
	// bounds offers and handles.
	maxCallers = 3
	// upload is the index of the object that a fixture's uploader confirms and writes through.
	upload = 1
	// maxStates is the default bound on the distinct worlds one exploration may visit.
	maxStates = 100_000
	// maxDepth is the default bound on the number of moves in one schedule.
	maxDepth = 32
	// maxEdges is the default bound on the transitions one exploration may take.
	maxEdges = 1_000_000
)

var (
	// errBound reports that a fixture or exploration bound was exceeded. It is inconclusive and never a pass.
	errBound = errors.New("cache model bound exceeded")
	// errViolation reports a transition that the safety oracle rejects: a concrete, replayable counterexample.
	errViolation = errors.New("cache model safety violation")
)

// object is one immutable object of the authoritative Blob fixture: its full location and exact payload.
type object struct{ location, payload string }

// objects is the authoritative immutable Blob fixture, with one object per location. Cache steps only read it.
var objects = [objectCount]object{
	{location: "az://account/container/objects/a.parquet", payload: "alpha"},
	{location: "az://account/container/objects/b.parquet", payload: "bravo"},
}

// keys are the full identities of objects: each location with the SHA-256 digest of its exact payload.
var keys = [objectCount]model.ObjectKey{
	keyOf(objects[0].location, objects[0].payload),
	keyOf(objects[1].location, objects[1].payload),
}

// altKey expects other bytes at objects[0]'s location. It is an expected-digest mismatch, not a second immutable value
// at that location: the fixture holds exactly one object there.
var altKey = keyOf(objects[0].location, "alpha, rewritten")

// keyOf returns the full identity, location and SHA-256 digest, of payload stored at location.
func keyOf(location, payload string) model.ObjectKey {
	return model.NewObjectKey(location, sha256.Sum256([]byte(payload)))
}

// label renders a fixture identity for traces: A and B are the objects' identities and A' is altKey.
func label(k model.ObjectKey) string {
	switch k {
	case keys[0]:
		return "A"
	case keys[1]:
		return "B"
	case altKey:
		return "A'"
	}
	return "-"
}

// content names the bytes physically retained in a slot: none, or the exact payload of objects[c-1].
type content uint8

// none is a slot without retained bytes.
const none content = 0

// bytesOf returns the content of objects[o].
func bytesOf(o int) content {
	return content(o + 1)
}

// size returns the length in bytes of c, or 0 for none.
func (c content) size() int {
	if c == none {
		return 0
	}
	return len(objects[c-1].payload)
}

// digest returns the SHA-256 digest of c's bytes, which a fill compares with the requested digest. c must not be none.
func (c content) digest() model.Digest {
	return sha256.Sum256([]byte(objects[c-1].payload))
}

// String renders c as its payload, or "-" for none.
func (c content) String() string {
	if c == none {
		return "-"
	}
	return objects[c-1].payload
}

// ref is an offer's or a handle's reference to a slot: noRef, or slot r-1.
type ref uint8

// noRef is the absence of a slot reference.
const noRef ref = 0

// refOf returns the reference to slot s.
func refOf(s int) ref {
	return ref(s + 1)
}

// index returns the slot that r references. r must not be noRef.
func (r ref) index() int {
	return int(r) - 1
}

// String renders r as its slot, or "-" for noRef.
func (r ref) String() string {
	if r == noRef {
		return "-"
	}
	return fmt.Sprintf("s%d", r.index())
}

// stage is a caller's progress. Every stage after stageClosed is a refusal, and a caller never leaves a refusal.
type stage uint8

const (
	// stageIdle is a caller that has not made its request.
	stageIdle stage = iota
	// stageAdmitted is an independently admitted caller that is waiting to be served.
	stageAdmitted
	// stageOffered is a caller whose worker-owned offer awaits handoff.
	stageOffered
	// stageOpen is a caller that owns an open handle.
	stageOpen
	// stageClosed is a caller that closed its handle.
	stageClosed
	// stageIneligible is a caller refused admission because it is unauthorized or its registration expired.
	stageIneligible
	// stagePrivate is a caller refused because no confirmed object exists at its location.
	stagePrivate
	// stageMismatch is a caller refused because the confirmed bytes at its location do not have its expected digest.
	stageMismatch
	// stageDisposed is a canceled or expired caller whose offer was disposed of instead of handed off.
	stageDisposed
)

// stageNames are the trace names of the stages, indexed by stage.
var stageNames = [...]string{
	"idle", "admitted", "offered", "open", "closed", "ineligible", "private", "mismatch", "disposed",
}

// String returns s's trace name.
func (s stage) String() string {
	return stageNames[s]
}

// writerStage is the progress of a fixture's uploader of objects[upload].
type writerStage uint8

const (
	// writerPending is an uploader that has not attempted its write-through admission.
	writerPending writerStage = iota
	// writerAdmitted is an uploader whose write-through admission indexed its object.
	writerAdmitted
	// writerSkipped is an uploader whose write-through found the entry already indexed, or no capacity or free slot.
	writerSkipped
)

// writerNames are the trace names of the uploader stages, indexed by writerStage.
var writerNames = [...]string{"pending", "admitted", "skipped"}

// String returns s's trace name.
func (s writerStage) String() string {
	return writerNames[s]
}

// kind is the kind of a candidate move.
type kind uint8

const (
	// moveRequest is a caller's request for admission. It is refused unless the caller is authorized and unexpired.
	moveRequest kind = iota
	// moveServe resolves an admitted caller to a worker-owned offer by an exact hit or a verified cold fill.
	moveServe
	// moveHandoff transfers an offer to its caller, or disposes of it when the caller was canceled or expired.
	moveHandoff
	// moveCancel cancels a caller's request after its admission.
	moveCancel
	// moveExpire expires a caller's registration at any point before the caller closes or is refused.
	moveExpire
	// moveClose closes a caller's open handle and releases its pin.
	moveClose
	// moveConfirm is the fixture step that confirms an object's immutable upload.
	moveConfirm
	// moveWrite is the uploader's best-effort write-through admission of its uploaded object.
	moveWrite
	// moveEvict logically unindexes an entry and keeps its bytes, charge and pins.
	moveEvict
	// moveCleanup removes an unindexed, unpinned slot's bytes and refunds its charge.
	moveCleanup
	// moveCleanupFail is a failed cleanup of an unindexed, unpinned slot that keeps its bytes and charge.
	moveCleanupFail
)

// kindNames are the trace names of the move kinds, indexed by kind.
var kindNames = [...]string{
	"Request", "Serve", "Handoff", "Cancel", "Expire", "Close", "Confirm", "Write", "Evict", "Cleanup", "CleanupFail",
}

// move is one candidate transition: kind applied to the caller, object or slot numbered on, as kind requires.
type move struct {
	kind kind
	on   uint8
}

// String renders mv for traces.
func (mv move) String() string {
	return fmt.Sprintf("%s(%d)", kindNames[mv.kind], mv.on)
}

// defect selects one guard that the policy omits. Only the policy reads it; the oracle never does.
type defect uint8

const (
	// defectNone is the intact policy.
	defectNone defect = iota
	// defectIdentity looks entries up by location alone instead of the full location and digest identity.
	defectIdentity
	// defectVerify fills without comparing the read bytes' digest with the requested digest.
	defectVerify
	// defectConfirm lets the uploader write its bytes through before its upload is confirmed.
	defectConfirm
	// defectAdmission lets an ineligible caller borrow the admission of another caller of the same identity.
	defectAdmission
	// defectHandoff hands an offer to a caller that was canceled or expired before the handoff.
	defectHandoff
	// defectDisposal disposes of an offer without releasing its pin.
	defectDisposal
	// defectPinnedCleanup cleans up an unindexed slot that still has pins.
	defectPinnedCleanup
	// defectCapacity fills without checking the capacity.
	defectCapacity
	// defectEarlyRefund refunds an entry's charge when it is evicted, before cleanup removes its bytes.
	defectEarlyRefund
)

// violation is the oracle's verdict on one transition.
type violation uint8

const (
	// vNone accepts the transition.
	vNone violation = iota
	// vIdentity is an indexed entry, offer or handle whose bytes are not exactly its full identity's payload.
	vIdentity
	// vUnconfirmed is an indexed entry, offer or handle whose bytes belong to an unconfirmed object.
	vUnconfirmed
	// vIneligible is a handle granted to an unauthorized, canceled or expired caller, or held by an unauthorized one.
	vIneligible
	// vLost is an indexed entry, offer or handle whose backing bytes are gone.
	vLost
	// vPins is a slot whose pin count differs from the number of offers and handles that reference it.
	vPins
	// vCharge is a slot whose charge differs from its retained bytes: an early refund or a leaked charge.
	vCharge
	// vCapacity is a total charge above the fixture's capacity.
	vCapacity
)

// violationNames are the trace names of the violations, indexed by violation.
var violationNames = [...]string{"none", "identity", "unconfirmed", "ineligible", "lost", "pins", "charge", "capacity"}

// String returns v's trace name.
func (v violation) String() string {
	return violationNames[v]
}

// request is one caller's trusted fixture inputs: the full identity it reads, its fixed authorization, and whether its
// registration may expire and its request may be canceled during exploration.
type request struct {
	key        model.ObjectKey
	authorized bool
	expires    bool
	cancels    bool
}

// fixture is one explored scenario: its callers, the objects confirmed initially, whether an uploader of
// objects[upload] attempts a write-through admission, the capacity in bytes, and how many cleanups may fail.
type fixture struct {
	callers   []request
	confirmed [objectCount]bool
	writer    bool
	capacity  int
	failures  uint8
}

// slot is one physical cache-file slot. Logical visibility (indexed), retained bytes, their charge and pins are
// tracked separately. Only the zero slot, without bytes, charge or pins, is free for reuse.
type slot struct {
	key     model.ObjectKey
	bytes   content
	charge  int
	pins    uint8
	indexed bool
	failed  bool
}

// caller is one caller's state: its stage, the worker-owned offer that awaits handoff or the handle it owns, and
// whether its request was canceled or its registration expired.
type caller struct {
	stage    stage
	offer    ref
	handle   ref
	canceled bool
	expired  bool
}

// world is the complete, comparable state of one interleaving: the slots, the callers, the authoritative objects'
// confirmations, the uploader, the failed cleanups and the fills observed so far. Exploration memoizes on all of it.
type world struct {
	slots     [slotCount]slot
	callers   [maxCallers]caller
	confirmed [objectCount]bool
	writer    writerStage
	failures  uint8
	fills     uint8
}

// is reports whether caller c is at stage st.
func (w *world) is(c int, st stage) bool {
	return w.callers[c].stage == st
}

// charged returns the bytes charged by every slot, whether indexed, unindexed or kept by a failed cleanup.
func (w *world) charged() int {
	n := 0
	for _, sl := range w.slots {
		n += sl.charge
	}
	return n
}

// anySlot reports whether any slot satisfies f.
func (w *world) anySlot(f func(slot) bool) bool {
	return slices.ContainsFunc(w.slots[:], f)
}

// describe renders w on one line for traces.
func (w *world) describe() string {
	var b strings.Builder
	for s, sl := range w.slots {
		fmt.Fprintf(&b, "s%d{%s %s charge=%d pins=%d indexed=%t failed=%t} ", s, label(sl.key), sl.bytes, sl.charge,
			sl.pins, sl.indexed, sl.failed)
	}
	for c, cl := range w.callers {
		fmt.Fprintf(&b, "c%d{%s offer=%s handle=%s canceled=%t expired=%t} ", c, cl.stage, cl.offer, cl.handle,
			cl.canceled, cl.expired)
	}
	fmt.Fprintf(&b, "confirmed=%v writer=%s failures=%d fills=%d", w.confirmed, w.writer, w.failures, w.fills)
	return b.String()
}

// effect is a transition's observable output: whether it granted a handle, and to which caller.
type effect struct {
	granted bool
	to      uint8
}

// policy is the cache behavior under test: one fixture, at most one omitted guard, and the candidate moves.
type policy struct {
	fx     fixture
	defect defect
	moves  []move
}

// newPolicy returns the policy for fx that omits guard d, or the intact policy for defectNone.
func newPolicy(fx fixture, d defect) *policy {
	p := &policy{fx: fx, defect: d}
	for c := range fx.callers {
		for k := moveRequest; k <= moveClose; k++ {
			p.moves = append(p.moves, move{kind: k, on: uint8(c)})
		}
	}
	for o := range objectCount {
		p.moves = append(p.moves, move{kind: moveConfirm, on: uint8(o)})
	}
	if fx.writer {
		p.moves = append(p.moves, move{kind: moveWrite})
	}
	for s := range slotCount {
		for k := moveEvict; k <= moveCleanupFail; k++ {
			p.moves = append(p.moves, move{kind: k, on: uint8(s)})
		}
	}
	return p
}

// start returns the initial world: free slots, idle callers, a pending uploader and the fixture's confirmations.
func (p *policy) start() world {
	return world{confirmed: p.fx.confirmed}
}

// step applies mv to a copy of w and returns the resulting world and effect, or false when mv is not enabled in w.
func (p *policy) step(w world, mv move) (world, effect, bool) {
	if mv.kind <= moveClose {
		e, ok := p.call(&w, mv)
		return w, e, ok
	}
	ok := p.store(&w, mv)
	return w, effect{}, ok
}

// call applies caller move mv to w. Admission is judged for the requesting caller alone. A handoff transfers the
// offer's pin to its caller exactly once, or disposes of a canceled or expired caller's offer and releases its pin.
// After a handoff, cancellation and expiry leave the handle open until the caller closes it.
func (p *policy) call(w *world, mv move) (effect, bool) {
	c, rq := &w.callers[mv.on], p.fx.callers[mv.on]
	switch mv.kind {
	case moveRequest:
		if c.stage != stageIdle {
			return effect{}, false
		}
		c.stage = stageAdmitted
		if (!rq.authorized || c.expired) && (p.defect != defectAdmission || !p.borrowable(w, int(mv.on))) {
			c.stage = stageIneligible
		}
	case moveServe:
		if c.stage != stageAdmitted {
			return effect{}, false
		}
		return effect{}, p.serve(w, c, rq.key)
	case moveHandoff:
		if c.stage != stageOffered {
			return effect{}, false
		}
		if (c.canceled || c.expired) && p.defect != defectHandoff {
			if p.defect != defectDisposal {
				w.slots[c.offer.index()].pins--
			}
			c.stage, c.offer = stageDisposed, noRef
			return effect{}, true
		}
		c.stage, c.offer, c.handle = stageOpen, noRef, c.offer
		return effect{granted: true, to: mv.on}, true
	case moveCancel:
		if !rq.cancels || c.canceled || c.stage < stageAdmitted || c.stage > stageOpen {
			return effect{}, false
		}
		c.canceled = true
	case moveExpire:
		if !rq.expires || c.expired || c.stage > stageOpen {
			return effect{}, false
		}
		c.expired = true
	case moveClose:
		if c.stage != stageOpen {
			return effect{}, false
		}
		w.slots[c.handle.index()].pins--
		c.stage, c.handle = stageClosed, noRef
	}
	return effect{}, true
}

// serve resolves admitted caller c's full identity key to a worker-owned offer: an exact hit on an indexed entry, or a
// cold fill of the confirmed bytes at key's location after verifying them against key's digest. A miss without a
// confirmed object is refused as private, and one with other bytes as a mismatch. A fill that cannot be charged
// within the capacity or find a free slot is not enabled, so the caller waits.
func (p *policy) serve(w *world, c *caller, key model.ObjectKey) bool {
	s := p.lookup(w, key)
	if s < 0 {
		b := blobRead(w, key.Location())
		switch {
		case b == none:
			c.stage = stagePrivate
			return true
		case b.digest() != key.Digest() && p.defect != defectVerify:
			c.stage = stageMismatch
			return true
		}
		if s = p.admit(w, key, b); s < 0 {
			return false
		}
	}
	w.slots[s].pins++
	c.stage, c.offer = stageOffered, refOf(s)
	return true
}

// lookup returns the indexed slot whose entry is key, or -1. An unindexed slot is invisible even while it keeps bytes.
func (p *policy) lookup(w *world, key model.ObjectKey) int {
	for s, sl := range w.slots {
		if sl.indexed && (sl.key == key || (p.defect == defectIdentity && sl.key.Location() == key.Location())) {
			return s
		}
	}
	return -1
}

// admit charges, then materializes and indexes, bytes b as key in a free slot and returns that slot. It returns -1 and
// leaves w unchanged when the charge would exceed the capacity or no slot is free.
func (p *policy) admit(w *world, key model.ObjectKey, b content) int {
	if p.defect != defectCapacity && w.charged()+b.size() > p.fx.capacity {
		return -1
	}
	s := slices.Index(w.slots[:], slot{})
	if s < 0 {
		return -1
	}
	w.slots[s].charge = b.size()
	w.slots[s].key, w.slots[s].bytes, w.slots[s].indexed = key, b, true
	w.fills++
	return s
}

// borrowable reports whether a caller other than c that reads c's identity is admitted, offered or open: an admission
// that a policy without independent caller admission would let c share.
func (p *policy) borrowable(w *world, c int) bool {
	for o, rq := range p.fx.callers {
		st := w.callers[o].stage
		if o != c && rq.key == p.fx.callers[c].key && st >= stageAdmitted && st <= stageOpen {
			return true
		}
	}
	return false
}

// store applies an object, uploader or slot move to w. Confirmation is a fixture step. The uploader's write-through
// admits only a confirmed upload's exact bytes and is skipped when the entry is indexed or does not fit. Eviction only
// unindexes. Cleanup needs an unindexed, unpinned slot and either removes its bytes and refunds its charge or fails
// and keeps both.
func (p *policy) store(w *world, mv move) bool {
	switch mv.kind {
	case moveConfirm:
		if w.confirmed[mv.on] {
			return false
		}
		w.confirmed[mv.on] = true
	case moveWrite:
		if w.writer != writerPending || (!w.confirmed[upload] && p.defect != defectConfirm) {
			return false
		}
		w.writer = writerSkipped
		if p.lookup(w, keys[upload]) < 0 && p.admit(w, keys[upload], bytesOf(upload)) >= 0 {
			w.writer = writerAdmitted
		}
	case moveEvict:
		sl := &w.slots[mv.on]
		if !sl.indexed {
			return false
		}
		sl.indexed = false
		if p.defect == defectEarlyRefund {
			sl.charge = 0
		}
	case moveCleanup, moveCleanupFail:
		sl := &w.slots[mv.on]
		if sl.indexed || sl.bytes == none || (sl.pins > 0 && p.defect != defectPinnedCleanup) {
			return false
		}
		if mv.kind == moveCleanup {
			*sl = slot{pins: sl.pins}
			return true
		}
		if w.failures == p.fx.failures {
			return false
		}
		w.failures++
		sl.failed = true
	}
	return true
}

// blobRead returns the bytes of the confirmed immutable object at location, or none when no confirmed object is there.
// It reads only the authoritative fixture, never the cache.
func blobRead(w *world, location string) content {
	for o, obj := range objects {
		if obj.location == location && w.confirmed[o] {
			return bytesOf(o)
		}
	}
	return none
}

// check is the independent safety oracle. It judges one transition's effect and resulting world against the fixture
// alone and never consults the policy, its moves or its omitted guard. It requires that:
//   - every slot's charge equals its retained bytes, so retained bytes are always charged and no refund precedes
//     cleanup;
//   - every slot's pins equal the offers and handles that reference it, without an orphaned or extra reference;
//   - every indexed entry, offer and handle has exactly the confirmed authoritative bytes of its full identity;
//   - the total charge stays within the capacity;
//   - no unauthorized caller holds a handle, and a grant reaches only an authorized, uncanceled and unexpired caller.
func check(fx *fixture, w *world, e effect) violation {
	for s, sl := range w.slots {
		switch {
		case sl.charge != sl.bytes.size():
			return vCharge
		case int(sl.pins) != owners(w, s):
			return vPins
		}
		if sl.indexed {
			if v := judge(w, sl.key, sl.bytes); v != vNone {
				return v
			}
		}
	}
	if w.charged() > fx.capacity {
		return vCapacity
	}
	for c, rq := range fx.callers {
		cl := &w.callers[c]
		if cl.handle != noRef && !rq.authorized {
			return vIneligible
		}
		for _, r := range [...]ref{cl.offer, cl.handle} {
			if r == noRef {
				continue
			}
			if v := judge(w, rq.key, w.slots[r.index()].bytes); v != vNone {
				return v
			}
		}
	}
	if e.granted {
		g := &w.callers[e.to]
		if !fx.callers[e.to].authorized || g.canceled || g.expired {
			return vIneligible
		}
	}
	return vNone
}

// judge returns the violation, if any, of serving bytes b for the full identity key: b must be retained, be exactly
// the authoritative payload that key's location and digest name, and belong to a confirmed object.
func judge(w *world, key model.ObjectKey, b content) violation {
	switch {
	case b == none:
		return vLost
	case keys[b-1] != key:
		return vIdentity
	case !w.confirmed[b-1]:
		return vUnconfirmed
	}
	return vNone
}

// owners counts the offers and handles, across every caller, that reference slot s.
func owners(w *world, s int) int {
	n := 0
	for _, cl := range w.callers {
		for _, r := range [...]ref{cl.offer, cl.handle} {
			if r == refOf(s) {
				n++
			}
		}
	}
	return n
}

// goal is a reachability obligation: some explored world must satisfy holds, so a policy that refuses or blocks every
// step cannot pass.
type goal struct {
	name  string
	holds func(*world) bool
}

// scenario returns a fixture and the reachability obligations that its intact exploration must satisfy.
type scenario func() (fixture, []goal)

// bounds limits one exploration's distinct worlds, schedule depth and transitions. A zero field selects its default.
type bounds struct{ states, depth, edges int }

// orDefault returns b with each zero field replaced by its default bound.
func (b bounds) orDefault() bounds {
	if b.states == 0 {
		b.states = maxStates
	}
	if b.depth == 0 {
		b.depth = maxDepth
	}
	if b.edges == 0 {
		b.edges = maxEdges
	}
	return b
}

// explorer is an exhaustive depth-first explorer of a policy's enabled moves, memoized on the complete world. It
// checks every transition with the oracle before it consults the visited set, so a bad transition into an already
// visited world is still rejected. bad and found are the first rejected schedule and its violation.
type explorer struct {
	p         *policy
	limit     bounds
	goals     []goal
	hits      []int
	witness   [][]move
	seen      map[world]struct{}
	path      []move
	bad       []move
	found     violation
	edges     int
	terminals int
	deep      int
}

// explore walks every interleaving of p's enabled moves from its initial world. It returns an error wrapping
// errViolation at the first transition that the oracle rejects, one wrapping errBound when the fixture or a bound is
// exceeded, and nil only after it visits every reachable world. The explorer holds the counts, goal hits and witnesses.
func explore(p *policy, goals []goal, limit bounds) (*explorer, error) {
	e := &explorer{p: p, limit: limit.orDefault(), goals: goals, hits: make([]int, len(goals)),
		witness: make([][]move, len(goals)), seen: map[world]struct{}{}}
	if len(p.fx.callers) > maxCallers {
		return e, fmt.Errorf("%w: %d callers, more than %d", errBound, len(p.fx.callers), maxCallers)
	}
	w := p.start()
	if v := check(&p.fx, &w, effect{}); v != vNone {
		e.found = v
		return e, fmt.Errorf("%w: initial world: %s", errViolation, v)
	}
	return e, e.walk(w)
}

// walk visits w, which the oracle accepted and e.path reaches, records the goals that w satisfies, and then checks and
// walks every move enabled in w.
func (e *explorer) walk(w world) error {
	if _, ok := e.seen[w]; ok {
		return nil
	}
	if len(e.seen) == e.limit.states {
		return fmt.Errorf("%w: more than %d worlds", errBound, e.limit.states)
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
			return fmt.Errorf("%w: a schedule longer than %d moves", errBound, e.limit.depth)
		case e.edges == e.limit.edges:
			return fmt.Errorf("%w: more than %d transitions", errBound, e.limit.edges)
		}
		e.edges++
		e.path = append(e.path, mv)
		if v := check(&e.p.fx, &next, eff); v != vNone {
			e.bad, e.found = slices.Clone(e.path), v
			return fmt.Errorf("%w: %s", errViolation, v)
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
func (p *policy) replay(path []move) (world, violation, error) {
	w, v := p.start(), vNone
	for k, mv := range path {
		if v != vNone {
			return w, v, fmt.Errorf("move %d (%s) follows a rejected transition", k+1, mv)
		}
		next, eff, ok := p.step(w, mv)
		if !ok {
			return w, v, fmt.Errorf("move %d (%s) is not enabled", k+1, mv)
		}
		w, v = next, check(&p.fx, &next, eff)
	}
	return w, v, nil
}

// trace renders path from the initial world, with one move and its resulting world per line and the oracle's verdict
// on any rejected transition.
func (p *policy) trace(path []move) string {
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
		fmt.Fprintf(&b, "\n    %2d %-14s %s", k+1, mv, w.describe())
		if v := check(&p.fx, &w, eff); v != vNone {
			fmt.Fprintf(&b, " => %s", v)
		}
	}
	return b.String()
}

// sharedFixture has two authorized callers of A, and the first may cancel. One entry is cold-filled, hit, pinned for
// both callers, closed by one while the other keeps it, evicted while pinned, cleaned up and cold-refilled. A canceled
// caller's offer is disposed of, and cancellation after a handoff leaves the handle open.
func sharedFixture() (fixture, []goal) {
	fx := fixture{
		callers:   []request{{key: keys[0], authorized: true, cancels: true}, {key: keys[0], authorized: true}},
		confirmed: [objectCount]bool{true, true},
		capacity:  10,
	}
	return fx, []goal{
		{"a cold fill serves a handle", func(w *world) bool {
			return w.fills == 1 && (w.is(0, stageOpen) || w.is(1, stageOpen))
		}},
		{"a hit pins one entry for two independent handles", func(w *world) bool {
			h := w.callers[0].handle
			return h != noRef && h == w.callers[1].handle && w.slots[h.index()].pins == 2
		}},
		{"one caller closes while the other keeps the entry", func(w *world) bool {
			return w.fills == 1 && w.is(0, stageClosed) && w.is(1, stageOpen)
		}},
		{"eviction unindexes a pinned entry and keeps its bytes", func(w *world) bool {
			return w.anySlot(func(s slot) bool { return !s.indexed && s.pins > 0 && s.bytes != none })
		}},
		{"cancellation after a handoff leaves the handle open", func(w *world) bool {
			return w.is(0, stageOpen) && w.callers[0].canceled
		}},
		{"a canceled caller's offer is disposed of", func(w *world) bool {
			return w.is(0, stageDisposed)
		}},
		{"a cold refill after eviction serves the unchanged object", func(w *world) bool {
			return w.fills == 2 && w.is(0, stageClosed) && w.is(1, stageClosed)
		}},
		{"cleanup removes every byte and refunds every charge", func(w *world) bool {
			return w.is(0, stageClosed) && w.is(1, stageClosed) && w.charged() == 0
		}},
	}
}

// identityFixture has an authorized caller of A, an authorized caller that expects altKey's other digest at A's
// location, and an unauthorized caller of A. The mismatch is refused while A is served, and the unauthorized caller is
// refused while the authorized caller of its identity holds a handle.
func identityFixture() (fixture, []goal) {
	fx := fixture{
		callers:   []request{{key: keys[0], authorized: true}, {key: altKey, authorized: true}, {key: keys[0]}},
		confirmed: [objectCount]bool{true, true},
		capacity:  10,
	}
	return fx, []goal{
		{"an expected-digest mismatch is refused while A is served", func(w *world) bool {
			return w.is(1, stageMismatch) && w.is(0, stageOpen)
		}},
		{"an unauthorized caller is refused while an authorized caller of A holds a handle", func(w *world) bool {
			return w.is(2, stageIneligible) && w.is(0, stageOpen)
		}},
	}
}

// uploadFixture has two authorized callers of the unconfirmed upload B, and the first may expire, while B's uploader
// writes through. B is refused as private until its confirmation, and its write-through entry is then hit. An expired
// caller is refused admission or has its offer disposed of, and expiry after a handoff leaves the handle open.
func uploadFixture() (fixture, []goal) {
	fx := fixture{
		callers:   []request{{key: keys[upload], authorized: true, expires: true}, {key: keys[upload], authorized: true}},
		confirmed: [objectCount]bool{true, false},
		writer:    true,
		capacity:  10,
	}
	return fx, []goal{
		{"an unconfirmed upload is refused as private", func(w *world) bool {
			return w.is(0, stagePrivate) || w.is(1, stagePrivate)
		}},
		{"an expired registration is refused admission", func(w *world) bool {
			return w.is(0, stageIneligible)
		}},
		{"a confirmed upload's write-through entry is hit", func(w *world) bool {
			return w.writer == writerAdmitted && w.fills == 1 && w.is(1, stageOpen)
		}},
		{"an expired caller's offer is disposed of", func(w *world) bool {
			return w.is(0, stageDisposed)
		}},
		{"expiry after a handoff leaves the handle open", func(w *world) bool {
			return w.is(0, stageOpen) && w.callers[0].expired
		}},
	}
}

// capacityFixture has authorized callers of A and B, a capacity that fits one object, and one cleanup that may fail. A
// retained charge, including one kept by a failed cleanup, blocks the fitting second object until cleanup refunds it.
func capacityFixture() (fixture, []goal) {
	fx := fixture{
		callers:   []request{{key: keys[0], authorized: true}, {key: keys[1], authorized: true}},
		confirmed: [objectCount]bool{true, true},
		capacity:  5,
		failures:  1,
	}
	return fx, []goal{
		{"fitting work waits behind a retained, unindexed charge", func(w *world) bool {
			unindexed := !w.anySlot(func(s slot) bool { return s.indexed })
			return unindexed && w.is(1, stageAdmitted) && w.charged()+bytesOf(1).size() > fx.capacity
		}},
		{"a failed cleanup keeps its bytes and charge", func(w *world) bool {
			return w.anySlot(func(s slot) bool { return s.failed && !s.indexed && s.charge > 0 })
		}},
		{"cleanup after a failed cleanup refunds every charge", func(w *world) bool {
			return w.failures == 1 && w.charged() == 0
		}},
		{"after a failed cleanup, the refund admits the second object", func(w *world) bool {
			return w.failures == 1 && w.is(0, stageClosed) && w.is(1, stageOpen)
		}},
	}
}

// TestModelCacheOwnership explores every interleaving of each fixture under the intact policy. It requires that the
// oracle rejects no transition and that each reachability obligation holds in some explored world. A deliberately
// small bound must fail exploration with errBound instead of truncating it.
func TestModelCacheOwnership(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		build   scenario
		limit   bounds
		wantErr bool
	}{
		{
			name:  "Success: one entry is filled, hit, pinned twice, evicted while pinned, cleaned up and refilled",
			build: sharedFixture,
		},
		{name: "Success: full identity, mismatch and independent admission refusals", build: identityFixture},
		{name: "Success: an upload is private until confirmed, then written through and hit", build: uploadFixture},
		{name: "Success: retained and failed-cleanup charges block fitting work until refunded", build: capacityFixture},
		{
			name:  "Error: exceeding the world bound fails exploration",
			build: sharedFixture, limit: bounds{states: 10}, wantErr: true,
		},
		{
			name:  "Error: exceeding the depth bound fails exploration",
			build: sharedFixture, limit: bounds{depth: 3}, wantErr: true,
		},
		{
			name:  "Error: exceeding the transition bound fails exploration",
			build: sharedFixture, limit: bounds{edges: 10}, wantErr: true,
		},
	}
	for _, test := range tests {
		fx, goals := test.build()
		p := newPolicy(fx, defectNone)
		e, err := explore(p, goals, test.limit)
		switch {
		case test.wantErr:
			// errBound, not errViolation or nil, protects the bound branches of explore and walk: an exceeded bound
			// must fail as inconclusive, never pass or look like a counterexample.
			if !errors.Is(err, errBound) {
				t.Errorf("TestModelCacheOwnership(%s): got err == %v, want %v", test.name, err, errBound)
				continue
			}
			t.Logf("%s: %v", test.name, err)
			continue
		case err != nil:
			t.Errorf("TestModelCacheOwnership(%s): got err == %v, want nil; trace:%s", test.name, err, p.trace(e.bad))
			continue
		}
		limit := test.limit.orDefault()
		t.Logf("%s: %d worlds, %d transitions, %d terminals, depth %d (bounds: %d worlds, depth %d, %d transitions)",
			test.name, len(e.seen), e.edges, e.terminals, e.deep, limit.states, limit.depth, limit.edges)
		for k, g := range goals {
			if e.hits[k] == 0 {
				t.Errorf("TestModelCacheOwnership(%s): %q is unreachable", test.name, g.name)
				continue
			}
			t.Logf("  reached %q in %d worlds; first witness %v", g.name, e.hits[k], e.witness[k])
		}
	}
}

// TestModelCacheCounterexample omits one guard at a time and requires exploration to find a transition that the
// independent oracle rejects with the expected violation, replayable from the fixture's initial world. fact, when set,
// must hold in the replayed rejected world. The intact control requires the same search to find no counterexample;
// TestModelCacheOwnership explores every fixture under the intact policy.
func TestModelCacheCounterexample(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		build   scenario
		defect  defect
		want    violation
		fact    func(*world) bool
		wantErr bool
	}{
		{name: "Success: the intact policy has no counterexample", build: sharedFixture},
		{
			name:  "Error: a location-only lookup offers A's entry to the caller that expects another digest",
			build: identityFixture, defect: defectIdentity, want: vIdentity, wantErr: true,
			fact: func(w *world) bool {
				r := w.callers[1].offer
				return r != noRef && w.slots[r.index()].key == keys[0]
			},
		},
		{
			name:  "Error: an unverified fill indexes A's bytes under the other digest",
			build: identityFixture, defect: defectVerify, want: vIdentity, wantErr: true,
			fact: func(w *world) bool {
				return w.anySlot(func(s slot) bool { return s.indexed && s.key == altKey })
			},
		},
		{
			name:  "Error: a write-through before confirmation indexes the upload's private bytes",
			build: uploadFixture, defect: defectConfirm, want: vUnconfirmed, wantErr: true,
			fact: func(w *world) bool {
				return w.writer == writerAdmitted && !w.confirmed[upload]
			},
		},
		{
			name:  "Error: a borrowed admission grants a handle to an unauthorized caller",
			build: identityFixture, defect: defectAdmission, want: vIneligible, wantErr: true,
			fact: func(w *world) bool {
				return w.is(2, stageOpen)
			},
		},
		{
			// The rejected world equals the legal world after a handoff and then a cancellation, so only the
			// transition's effect, checked before memoization, exposes this handoff.
			name:  "Error: a handoff after cancellation grants a handle to the canceled caller",
			build: sharedFixture, defect: defectHandoff, want: vIneligible, wantErr: true,
			fact: func(w *world) bool {
				return w.is(0, stageOpen) && w.callers[0].canceled
			},
		},
		{
			name:  "Error: disposing of a canceled caller's offer without releasing it orphans its pin",
			build: sharedFixture, defect: defectDisposal, want: vPins, wantErr: true,
			fact: func(w *world) bool {
				return w.is(0, stageDisposed)
			},
		},
		{
			name:  "Error: cleaning up a pinned, evicted entry removes an open handle's bytes",
			build: sharedFixture, defect: defectPinnedCleanup, want: vLost, wantErr: true,
			fact: func(w *world) bool {
				return w.anySlot(func(s slot) bool { return s.bytes == none && s.pins > 0 })
			},
		},
		{
			name:  "Error: a fill without the capacity check charges both objects at once",
			build: capacityFixture, defect: defectCapacity, want: vCapacity, wantErr: true,
			fact: func(w *world) bool {
				return w.slots[0].charge > 0 && w.slots[1].charge > 0
			},
		},
		{
			name:  "Error: refunding at eviction leaves retained bytes uncharged",
			build: sharedFixture, defect: defectEarlyRefund, want: vCharge, wantErr: true,
			fact: func(w *world) bool {
				return w.anySlot(func(s slot) bool { return !s.indexed && s.bytes != none && s.charge == 0 })
			},
		},
	}
	for _, test := range tests {
		fx, _ := test.build()
		p := newPolicy(fx, test.defect)
		e, err := explore(p, nil, bounds{})
		switch {
		case !test.wantErr && err != nil:
			t.Errorf("TestModelCacheCounterexample(%s): got err == %v, want nil; trace:%s", test.name, err, p.trace(e.bad))
			continue
		case !test.wantErr:
			t.Logf("%s: no counterexample in %d worlds, %d transitions", test.name, len(e.seen), e.edges)
			continue
		// errViolation, not errBound, protects the counterexample branch of walk: an exceeded bound is inconclusive and
		// must not count as finding the omitted guard's violation.
		case !errors.Is(err, errViolation):
			t.Errorf("TestModelCacheCounterexample(%s): got err == %v, want %v", test.name, err, errViolation)
			continue
		}
		trace := p.trace(e.bad)
		if e.found != test.want {
			t.Errorf("TestModelCacheCounterexample(%s): got violation %s, want %s; trace:%s", test.name, e.found, test.want,
				trace)
			continue
		}
		w, v, err := p.replay(e.bad)
		if err != nil || v != test.want || (test.fact != nil && !test.fact(&w)) {
			t.Errorf("TestModelCacheCounterexample(%s): replay got (%s, %v) or lacks the expected fact, want %s; trace:%s",
				test.name, v, err, test.want, trace)
			continue
		}
		t.Logf("%s: %s after %d worlds, %d transitions; trace:%s", test.name, e.found, len(e.seen), e.edges, trace)
	}
}
