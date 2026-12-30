package cluster

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/element-of-surprise/iceflow/service/errors"
)

// The model in this file is a bounded, executable preimplementation model of DESIGN.md's cluster ownership,
// assignment and generation recovery protocol. It is not Dragonboat, Azure Blob or JWS. It assumes, and does not test:
//   - the catalog is one durable current pointer over immutable snapshots, published by an atomic lease+ETag
//     compare-and-swap (CAS); a snapshot's index is its sequence and the catalog length is its ETag. A CAS whose
//     request was lost never commits later: the publication-lease fence that guarantees this is not modeled;
//   - grant.trusted is the result of an authentic authorization verifier;
//   - group.state is a quorum oracle for an intact, reachable, log-consistent Raft group; partitioned is not destroyed;
//     group membership changes and replicated proposals are atomic quorum decisions, not modeled log replication;
//   - a writer's final ownership and quorum check under the publication fence and its later CAS are separate steps,
//     never one atomic Raft and Blob action. The oracle judges the facts that final check's linearizable read
//     returned. Quorum or membership may change after a passed final check and before the CAS: the protocol does
//     not require quorum to stay live until the CAS, and the CAS's ETag precondition is what fences the catalog;
//   - a process identity (node, incarnation and replica) names at most one live process, so a bootstrap forming a
//     group from member identities that an undestroyed group of the same generation and grant already holds attaches
//     to that group. A process restarted after its group's destruction has new, empty local state and forms a new
//     group instance, whether it takes fresh identities or wrongly claims its old ones;
//   - a group instance's index is ghost bookkeeping. Actors use it to reach their own process's group and the oracle
//     uses it to tell instances apart; it is neither persisted nor part of a content-addressed proposal;
//   - time is an abstract tick, and whether the clock is certain is explicit.
//
// The domain is two tables, three voters per group and a few generations and incarnations. These are fixtures, not
// deployment defaults. Exploration fails when any bound below is exceeded; it never truncates.
const (
	tables     = 2
	voters     = 3
	deployment = 1
	maxSnaps   = 8
	maxProps   = 4
	maxGroups  = 4
	maxActors  = 6
	maxEnv     = 3
	maxGrants  = 6
	maxMoves   = 4*maxActors + 1
	maxDepth   = 64
	maxStates  = 400_000
	envActor   = maxActors
)

var (
	// errBound reports that exploration exceeded a model bound; it is never a pass.
	errBound = errors.New("model bound exceeded")
	// errViolation reports that exploration reached a state that the safety oracle rejects.
	errViolation = errors.New("model safety violation")
)

// gen is a generation UUID.
type gen uint8

const (
	genNone gen = iota
	genG
	genH
	genJ
	genK
)

func (g gen) String() string { return " GHJK"[g : g+1] }

// proc is a process identity: node name, process incarnation and replica ID. A node name alone is not an identity.
type proc struct{ node, inc, replica uint8 }

func (p proc) String() string { return fmt.Sprintf("n%d.i%d.r%d", p.node, p.inc, p.replica) }

// owner is a table owner and its epoch.
type owner struct {
	proc  proc
	epoch uint8
}

// payload is a table's opaque data and ACL versions.
type payload struct{ data, acl uint8 }

type snapKind uint8

const (
	snapInitial snapKind = iota
	snapData
	snapOwnership
	snapRecovery
)

var snapNames = [...]string{"initial", "data", "ownership", "recovery"}

func (k snapKind) String() string { return snapNames[k] }

// snap is an immutable catalog snapshot.
type snap struct {
	kind snapKind
	gen  gen
	// anchor is the sequence of the snapshot that changed the catalog to gen: the generation's catalog activation
	// anchor. Later data and ownership snapshots inherit it; it is neither the current sequence nor Raft activation.
	anchor uint8
	grant  uint8
	prop   uint8
	by     uint8 // publishing actor plus one
	at     uint8 // clock tick of publication
	owners [tables]owner
	pay    [tables]payload
}

func (s snap) String() string {
	return fmt.Sprintf("%s %s anchor=%d owners=[%s@e%d %s@e%d] pay=%v", s.kind, s.gen, s.anchor, s.owners[0].proc,
		s.owners[0].epoch, s.owners[1].proc, s.owners[1].epoch, s.pay)
}

// grant is an immutable recovery authorization: predecessor generation and its catalog activation anchor, one
// successor generation, bound member incarnations and a validity interval [from, until).
type grant struct {
	trusted     bool
	deploy      uint8
	pred        gen
	anchor      uint8
	succ        gen
	members     [voters]proc
	from, until uint8
}

// proposal is an immutable, content-addressed proposal: a recovery's successor assignments and epochs (grant
// nonzero), or an assignment's pending owners (grant zero; epochs are computed at publication and a zero proc leaves
// its table unchanged). Its content is only what a persisted record carries: the grant, which binds the predecessor
// and member identities, the generation and the assignments. Which group instance replicated it is not content.
type proposal struct {
	grant  uint8
	gen    gen
	owners [tables]owner
}

type groupState uint8

const (
	stateUp groupState = iota
	statePartitioned
	stateDestroyed
)

// group is a Raft group's replicated memory. A catalog fence does not erase it.
type group struct {
	gen       gen
	grant     uint8
	members   [voters]proc
	learner   [voters]bool
	state     groupState
	prop      uint8 // latest recovery proposal the group replicated; earlier ones stay immutable in world.props
	pend      uint8 // pending assignment proposal
	activated bool
	anchor    uint8 // catalog activation anchor the group activated
	actSeq    uint8 // snapshot sequence the latest activation referenced
	actAt     uint8 // catalog length when it activated
	active    [tables]owner
	joined    uint8
}

// voter reports whether p is exactly a voting member.
func (g *group) voter(p proc) bool {
	for k, m := range g.members {
		if m == p && !g.learner[k] {
			return true
		}
	}
	return false
}

func (g *group) slot(p proc) int { return slices.Index(g.members[:], p) }

// proof is what a linearizable read actually returned: the true group state at the read, recorded whether or not
// the reader's guard accepts it.
type proof struct {
	up, activated bool
	gen           gen
	anchor        uint8
	member        proc // voting member registered under the reader's node name
	active        owner
	pending       proc
}

type actorKind uint8

const (
	actWriter actorKind = iota
	actAssigner
	actFinisher
	actBoot
	actJoin
)

var stepNames = [...][]string{
	actWriter: {"admit", "final check under publication fence", "publish data"},
	actAssigner: {
		"remove old incarnation", "add fresh learner", "promote learner", "propose pending", "read catalog",
		"publish ownership", "activate",
	},
	actFinisher: {"freshly read and finish activation"},
	actBoot: {
		"form group", "read and validate", "publish recovery", "freshly validate and activate", "resolve outcome",
	},
	actJoin: {"observe successor"},
}

type outcome uint8

const (
	outRunning outcome = iota
	outCommitted
	outActivated
	outJoined
	outIdle
	outRejected
	outClosed
	outLost
	outUnresolved
	outCrashed
)

var outcomeNames = [...]string{"running", "committed", "activated", "joined", "idle", "rejected", "closed", "lost",
	"unresolved", "crashed"}

func (o outcome) String() string { return outcomeNames[o] }

// why is the reason for an actor's latest refusal, conflict or failure.
type why uint8

const (
	whyNone why = iota
	whyQuorum
	whyRaft
	whyCatalog
	whyConflict
	whyGet
	whyGrant
	whyIdentity
	whyClock
	whyPredecessor
)

var whyNames = [...]string{"none", "no reachable quorum", "no linearizable active proof", "current catalog mismatch",
	"ETag conflict", "fresh read failed", "authorization mismatch", "member identity mismatch", "clock invalid",
	"predecessor mismatch"}

func (y why) String() string { return whyNames[y] }

type ack uint8

const (
	ackNone ack = iota
	ackDelivered
	ackLostRequest
	ackLostResponse
)

type choice uint8

const (
	chStep choice = iota
	chCrash
	chGetFail
	chLoseRequest
	chLoseResponse
)

var choiceNames = [...]string{"", "crash", "fresh read fails", "request lost", "response lost"}

type envKind uint8

const (
	envPartition envKind = iota
	envHeal
	envDestroy
	envTick
	envUncertain
	envReincarnate
)

var envNames = [...]string{"partition", "heal", "destroy", "tick", "clock uncertain", "reincarnate member of"}

// envOp is one scripted environment step; scheduling interleaves it anywhere it is enabled.
type envOp struct {
	kind   envKind
	gen    gen
	member uint8
}

// defect is a deliberate test-only guard defect. The oracle never consults it.
type defect uint8

const (
	defectNone defect = iota
	// defectNoQuorum ignores a failed or inactive linearizable read at write admission and at the final check.
	defectNoQuorum
	// defectNoRecheck omits a writer's final ownership and quorum check under the publication fence, keeping only its
	// ETag comparison.
	defectNoRecheck
	// defectPendingActive lets a pending assignment authorize writes.
	defectPendingActive
	// defectNodeIdentity compares process identities by node name only.
	defectNodeIdentity
	// defectRetarget lets a bootstrap adopt an observed predecessor instead of its grant's.
	defectRetarget
	// defectStalePayload rebuilds a recovery transaction with its first build's payloads.
	defectStalePayload
	// defectUUID accepts a matching successor UUID in place of the exact committed proposal.
	defectUUID
)

type violation uint8

const (
	okay violation = iota
	vIdentity
	vWriteProof
	vAssign
	vGrant
	vActivate
	vJoin
	vPayload
	vEpoch
	vAnchor
	vDuplicate
)

var violationNames = [...]string{"none",
	"write by a process that was not exactly the current owner and a voting member at its final check",
	"write without an activated linearizable final-check proof matching the current catalog",
	"ownership publication without the group's pending authority", "recovery outside its exact valid grant",
	"activation without the exact observed committed proposal", "join of an unbound process or non-surviving group",
	"payload not preserved", "epoch not advanced", "anchor rule broken", "generation published or activated twice"}

func (v violation) String() string { return violationNames[v] }

// spec is an actor's immutable program input.
type spec struct {
	name       string
	kind       actorKind
	proc       proc         // the actor's process identity
	gen        gen          // generation whose group a writer, assigner or finisher uses
	table      uint8        // a writer's table
	acl        bool         // a writer changes its table's ACL rather than its data
	value      uint8        // a writer's new payload value
	tries      uint8        // bounded fresh attempts after a refusal or confirmed noncommit
	start      uint8        // first program counter
	crash      bool         // the actor may crash at any step
	ambiguous  bool         // a bootstrap's catalog CAS may lose its request or its response
	getFail    bool         // a bootstrap's or finisher's fresh catalog reads may fail
	restart    bool         // the actor runs only once gen is published and its first group is destroyed
	grant      uint8        // a bootstrap's or delayed member's authorization
	succ       gen          // the successor a bootstrap proposes
	members    [voters]proc // the members a bootstrap forms its group from
	target     [tables]proc // an assigner's new owners; a zero proc leaves its table unchanged
	old, fresh proc         // a replacement's removed and admitted processes
}

// actor is an actor's mutable state.
type actor struct {
	pc, tries uint8
	out       outcome
	why       why
	ack       ack
	group     uint8 // a bootstrap's group index plus one
	etag      uint8 // catalog length at the actor's latest catalog read
	proof     proof // a writer's admission read
	fence     proof // a writer's final-check read under the publication fence
	downAtCAS bool  // ghost for goals only: a writer's group had no reachable quorum when its CAS committed
	prop      uint8
	known     uint8 // one plus the sequence the actor observed carrying its proposal, by acknowledgement or fresh read
	tx        snap  // the prepared catalog transaction
}

// retry spends one bounded fresh attempt at pc, or ends the actor with o.
func (a *actor) retry(pc uint8, y why, o outcome) {
	a.why = y
	if a.tries == 0 {
		a.out = o
		return
	}
	a.tries--
	a.pc = pc
}

func (a *actor) stop(o outcome, y why) { a.out, a.why = o, y }

// world is one model state. It is a comparable value: every branch copies it, and exploration memoizes it.
type world struct {
	snaps     [maxSnaps]snap
	nsnap     uint8
	props     [maxProps]proposal
	nprop     uint8
	groups    [maxGroups]group
	ngroup    uint8
	actors    [maxActors]actor
	envPC     uint8
	now       uint8
	uncertain bool
	bad       violation
}

func (w *world) current() *snap { return &w.snaps[w.nsnap-1] }

func (w *world) fail(v violation) {
	if w.bad == okay {
		w.bad = v
	}
}

// find returns the first group instance formed for g. Assigners, finishers and environment steps locate their group
// this way; only bootstraps, restarts and joiners can meet a second instance of one generation.
func (w *world) find(g gen) (uint8, bool) {
	for i := range w.ngroup {
		if w.groups[i].gen == g {
			return i, true
		}
	}
	return 0, false
}

// home returns the latest group instance of g in which p is exactly a voting member, else the first instance of g: the
// group a process with identity p reaches.
func (w *world) home(g gen, p proc) (uint8, bool) {
	for i := w.ngroup; i > 0; i-- {
		if w.groups[i-1].gen == g && w.groups[i-1].voter(p) {
			return i - 1, true
		}
	}
	return w.find(g)
}

// holding returns the first reachable group instance of g that replicated proposal id.
func (w *world) holding(g gen, id uint8) (uint8, bool) {
	for i := range w.ngroup {
		if gr := &w.groups[i]; gr.gen == g && gr.prop == id && gr.state == stateUp {
			return i, true
		}
	}
	return 0, false
}

// lost reports whether g is published and its first group instance is destroyed.
func (w *world) lost(g gen) bool {
	i, ok := w.find(g)
	return ok && w.groups[i].state == stateDestroyed && w.published(g)
}

// carrying returns the latest snapshot of kind k that publishes proposal id.
func (w *world) carrying(k snapKind, id uint8) (uint8, bool) {
	for s := w.nsnap; s > 0; s-- {
		if w.snaps[s-1].kind == k && w.snaps[s-1].prop == id {
			return s - 1, true
		}
	}
	return 0, false
}

func (w *world) publish(s snap) error {
	if w.nsnap == maxSnaps {
		return fmt.Errorf("%w: more than %d catalog snapshots", errBound, maxSnaps)
	}
	s.at = w.now
	w.snaps[w.nsnap] = s
	w.nsnap++
	return nil
}

// propose stores an immutable proposal; equal contents share one content address.
func (w *world) propose(p proposal) (uint8, error) {
	if i := slices.Index(w.props[:w.nprop], p); i >= 0 {
		return uint8(i) + 1, nil
	}
	if w.nprop == maxProps {
		return 0, fmt.Errorf("%w: more than %d proposals", errBound, maxProps)
	}
	w.props[w.nprop] = p
	w.nprop++
	return w.nprop, nil
}

// form attaches to the undestroyed group instance of the same generation and grant that already holds exactly g's
// member identities, since those are the same processes; otherwise it forms a new, empty instance.
func (w *world) form(g group) (uint8, error) {
	for i := range w.ngroup {
		o := &w.groups[i]
		if o.state != stateDestroyed && o.gen == g.gen && o.grant == g.grant && o.members == g.members {
			return i, nil
		}
	}
	if w.ngroup == maxGroups {
		return 0, fmt.Errorf("%w: more than %d groups", errBound, maxGroups)
	}
	w.groups[w.ngroup] = g
	w.ngroup++
	return w.ngroup - 1, nil
}

// read is a linearizable read by process p for table t of the group instance of g that p reaches.
func (w *world) read(g gen, p proc, t uint8) proof {
	i, ok := w.home(g, p)
	if !ok || w.groups[i].state != stateUp {
		return proof{}
	}
	gr := &w.groups[i]
	pr := proof{up: true, activated: gr.activated, gen: gr.gen, anchor: gr.anchor, active: gr.active[t]}
	for k, m := range gr.members {
		if m.node == p.node && !gr.learner[k] {
			pr.member = m
		}
	}
	if gr.pend != 0 {
		pr.pending = w.props[gr.pend-1].owners[t].proc
	}
	return pr
}

// valid reports whether the clock is certain and inside gr's validity interval.
func (w *world) valid(gr grant) bool { return !w.uncertain && gr.from <= w.now && w.now < gr.until }

func (w *world) wrote(i uint8) bool { return w.wroteSince(i, 0) }

// wroteSince reports whether actor i published a data snapshot at or after tick.
func (w *world) wroteSince(i, tick uint8) bool {
	for _, s := range w.snaps[:w.nsnap] {
		if s.kind == snapData && s.by == i+1 && s.at >= tick {
			return true
		}
	}
	return false
}

func (w *world) published(g gen) bool {
	return slices.ContainsFunc(w.snaps[:w.nsnap], func(s snap) bool { return s.kind == snapRecovery && s.gen == g })
}

func (w *world) active(g gen) bool {
	return slices.ContainsFunc(w.groups[:w.ngroup], func(gr group) bool { return gr.gen == g && gr.activated })
}

// model is a scenario's immutable fixture: grants, actor programs, environment script and any guard defect.
type model struct {
	grants [maxGrants]grant
	specs  [maxActors]spec
	n      uint8
	env    [maxEnv]envOp
	nenv   uint8
	defect defect
}

// add appends an actor; a fixture with more than maxActors actors panics with an index error.
func (m *model) add(w *world, s spec) uint8 {
	i := m.n
	m.specs[i], w.actors[i] = s, actor{pc: s.start, tries: s.tries}
	m.n++
	return i
}

// schedule sets the environment script; more than maxEnv steps panics with an index error.
func (m *model) schedule(ops ...envOp) {
	for k, op := range ops {
		m.env[k] = op
	}
	m.nenv = uint8(len(ops))
}

func (m *model) same(a, b proc) bool {
	if m.defect == defectNodeIdentity {
		return a.node == b.node
	}
	return a == b
}

type move struct{ actor, choice uint8 }

func (m *model) moves(w *world) (mv [maxMoves]move, n int) {
	add := func(i uint8, c choice) {
		mv[n] = move{i, uint8(c)}
		n++
	}
	for i := range m.n {
		s, a := &m.specs[i], &w.actors[i]
		// A delayed member acts only once the catalog has left its grant's predecessor; a restarted process only once
		// its generation's first group is lost.
		waiting := s.kind == actJoin && w.current().gen == m.grants[s.grant].pred
		if a.out != outRunning || waiting || s.restart && !w.lost(s.gen) {
			continue
		}
		add(i, chStep)
		if s.crash && (s.kind != actBoot || a.pc > 0) {
			add(i, chCrash)
		}
		if s.getFail && (s.kind == actFinisher || s.kind == actBoot && (a.pc == 1 || a.pc == 3 || a.pc == 4)) {
			add(i, chGetFail)
		}
		if s.kind == actBoot && s.ambiguous && a.pc == 2 {
			add(i, chLoseRequest)
			add(i, chLoseResponse)
		}
	}
	if w.envPC < m.nenv {
		op := m.env[w.envPC]
		if _, ok := w.find(op.gen); ok || op.kind == envTick || op.kind == envUncertain {
			add(envActor, chStep)
		}
	}
	return mv, n
}

func (m *model) apply(w *world, mv move) error {
	if mv.actor == envActor {
		m.environment(w)
		return nil
	}
	if choice(mv.choice) == chCrash {
		w.actors[mv.actor].stop(outCrashed, whyNone)
		return nil
	}
	switch m.specs[mv.actor].kind {
	case actWriter:
		return m.write(w, mv.actor)
	case actAssigner:
		return m.assign(w, mv.actor)
	case actFinisher:
		m.finish(w, mv.actor, choice(mv.choice))
		return nil
	case actBoot:
		return m.boot(w, mv.actor, choice(mv.choice))
	default:
		m.join(w, mv.actor)
		return nil
	}
}

func (m *model) environment(w *world) {
	op := m.env[w.envPC]
	w.envPC++
	gi, _ := w.find(op.gen)
	g := &w.groups[gi]
	switch op.kind {
	case envPartition:
		if g.state == stateUp {
			g.state = statePartitioned
		}
	case envHeal:
		if g.state == statePartitioned {
			g.state = stateUp
		}
	case envDestroy:
		g.state = stateDestroyed
	case envTick:
		w.now++
	case envUncertain:
		w.uncertain = true
	case envReincarnate:
		g.members[op.member].inc++
	}
}

// write runs a data writer. Admission is a linearizable read matched against a fresh catalog read. The final check
// repeats that ownership and quorum check with a new linearizable read under the publication fence, and publication
// is a CAS on the admitted ETag. A refusal or conflict may start one bounded fresh attempt.
func (m *model) write(w *world, i uint8) error {
	s, a := &m.specs[i], &w.actors[i]
	t := s.table
	switch a.pc {
	case 0:
		a.proof, a.etag = w.read(s.gen, s.proc, t), w.nsnap
		if y := m.owns(w, i, a.proof); y != whyNone {
			a.retry(0, y, outRejected)
			return nil
		}
		a.tx = *w.current()
		a.tx.kind, a.tx.by = snapData, i+1
		if s.acl {
			a.tx.pay[t].acl = s.value
		} else {
			a.tx.pay[t].data = s.value
		}
		a.pc = 1
	case 1:
		a.fence = w.read(s.gen, s.proc, t)
		y := whyNone
		switch {
		case w.nsnap != a.etag:
			y = whyConflict
		case m.defect != defectNoRecheck:
			y = m.owns(w, i, a.fence)
		}
		if y != whyNone {
			a.retry(0, y, outRejected)
			return nil
		}
		a.pc = 2
	case 2:
		if w.nsnap != a.etag {
			a.retry(0, whyConflict, outRejected)
			return nil
		}
		m.checkWrite(w, i)
		if err := w.publish(a.tx); err != nil {
			return err
		}
		a.downAtCAS = !w.read(s.gen, s.proc, t).up
		a.out = outCommitted
	}
	return nil
}

// owns is a writer's ownership guard over linearizable read p: p must show an activated group in which the writer is
// exactly a voting member and the active owner, and the current catalog must name the same generation, catalog
// activation anchor, owner and epoch.
func (m *model) owns(w *world, i uint8, p proof) why {
	s, cur := &m.specs[i], w.current()
	t := s.table
	member := m.same(p.member, s.proc)
	active := p.up && p.activated && m.same(p.active.proc, s.proc)
	anchor, epoch := p.anchor, p.active.epoch
	switch {
	case m.defect == defectNoQuorum:
		member, active, anchor, epoch = true, true, cur.anchor, cur.owners[t].epoch
	case m.defect == defectPendingActive && p.up && member && m.same(p.pending, s.proc):
		active, anchor, epoch = true, cur.anchor, cur.owners[t].epoch
	}
	blob := cur.gen == s.gen && cur.anchor == anchor && m.same(cur.owners[t].proc, s.proc) && cur.owners[t].epoch == epoch
	switch {
	case !active && !p.up:
		return whyQuorum
	case !member:
		return whyIdentity
	case !active:
		return whyRaft
	case !blob:
		return whyCatalog
	}
	return whyNone
}

// assign runs an assignment leader, optionally preceded by surviving-quorum replacement (remove the old incarnation,
// admit a fresh learner, promote it). It proposes pending owners through Raft, reads the catalog, publishes an
// ownership-only snapshot by CAS and activates that committed snapshot.
func (m *model) assign(w *world, i uint8) error {
	s, a := &m.specs[i], &w.actors[i]
	gi, ok := w.find(s.gen)
	g := &w.groups[gi]
	if a.pc != 4 && a.pc != 5 && (!ok || g.state != stateUp || !g.voter(s.proc)) {
		a.stop(outClosed, whyQuorum)
		return nil
	}
	cur := w.current()
	switch a.pc {
	case 0:
		k := g.slot(s.old)
		if k < 0 {
			a.stop(outClosed, whyIdentity)
			return nil
		}
		g.members[k] = proc{}
	case 1:
		k := g.slot(proc{})
		g.members[k], g.learner[k] = s.fresh, true
	case 2:
		g.learner[g.slot(s.fresh)] = false
	case 3:
		pending := proposal{gen: g.gen}
		for t, p := range s.target {
			pending.owners[t].proc = p
		}
		id, err := w.propose(pending)
		if err != nil {
			return err
		}
		g.pend, a.prop = id, id
	case 4:
		if cur.gen != g.gen || cur.anchor != g.anchor || !g.activated {
			a.stop(outClosed, whyCatalog)
			return nil
		}
		a.etag, a.tx = w.nsnap, *cur
		a.tx.kind, a.tx.prop, a.tx.by = snapOwnership, a.prop, i+1
		for t, p := range s.target {
			if p != (proc{}) && cur.owners[t].proc != p {
				a.tx.owners[t] = owner{p, cur.owners[t].epoch + 1}
			}
		}
	case 5:
		if w.nsnap != a.etag {
			// Fresh execution: reread the catalog and rebuild, preserving intervening data and ACL changes.
			a.retry(4, whyConflict, outClosed)
			return nil
		}
		m.checkAssign(w, i, gi)
		if err := w.publish(a.tx); err != nil {
			return err
		}
		a.known = w.nsnap
	case 6:
		if g.pend != a.prop {
			a.stop(outIdle, whyNone)
			return nil
		}
		m.activateAssignment(w, i, gi, a.known-1)
		return nil
	}
	a.pc++
	return nil
}

// finish runs a successor leader that completes a missing activation. It locates, in durable history, the committed
// snapshot carrying its group's proposal and activates it after fresh verification. A failed fresh read may start
// one bounded fresh attempt. Leadership is not ownership.
func (m *model) finish(w *world, i uint8, c choice) {
	s, a := &m.specs[i], &w.actors[i]
	gi, ok := w.find(s.gen)
	if !ok {
		a.stop(outIdle, whyNone)
		return
	}
	g := &w.groups[gi]
	if g.state != stateUp || !g.voter(s.proc) {
		a.stop(outClosed, whyQuorum)
		return
	}
	if c == chGetFail {
		a.retry(0, whyGet, outClosed)
		return
	}
	a.etag = w.nsnap
	switch {
	case g.pend != 0:
		if k, ok := w.carrying(snapOwnership, g.pend); ok {
			a.known = k + 1
			m.activateAssignment(w, i, gi, k)
			return
		}
	case g.prop != 0 && !g.activated:
		if k, ok := w.carrying(snapRecovery, g.prop); ok {
			a.known = k + 1
			m.activateRecovery(w, i, gi, k)
			return
		}
	}
	a.stop(outIdle, whyNone)
}

// activateAssignment activates the pending assignment that snapshot k published after verifying that the current
// catalog still carries those owners. The current sequence may have advanced past k through data commits.
func (m *model) activateAssignment(w *world, i, gi, k uint8) {
	a, g, cur, sn := &w.actors[i], &w.groups[gi], w.current(), &w.snaps[k]
	if cur.gen != g.gen || cur.anchor != g.anchor || cur.owners != sn.owners {
		a.stop(outClosed, whyCatalog)
		return
	}
	m.checkActivate(w, i, gi, k, snapOwnership)
	g.active, g.pend, g.actSeq, g.actAt = sn.owners, 0, k, w.nsnap
	a.stop(outActivated, whyNone)
}

// boot runs an authorized bootstrap: form or attach to the exact member group, freshly read and validate, replicate
// the proposal, publish a recovery snapshot by CAS, resolve an ambiguous outcome from durable history, and activate
// after a fresh validation.
func (m *model) boot(w *world, i uint8, c choice) error {
	s, a := &m.specs[i], &w.actors[i]
	gr := m.grants[s.grant]
	if a.pc == 0 {
		gi, err := w.form(group{gen: s.succ, grant: s.grant, members: s.members, state: stateUp})
		if err != nil {
			return err
		}
		a.group, a.pc = gi+1, 1
		return nil
	}
	g := &w.groups[a.group-1]
	if g.state == stateDestroyed {
		a.stop(outClosed, whyQuorum)
		return nil
	}
	switch a.pc {
	case 1:
		if c == chGetFail {
			a.stop(outClosed, whyGet)
			return nil
		}
		return m.prepare(w, i)
	case 2:
		return m.cas(w, i, c)
	case 3:
		switch {
		case c == chGetFail:
			// The fresh read before activation failed: the acknowledged CAS stays durable, but this attempt is closed.
			a.stop(outClosed, whyGet)
		case g.activated:
			a.stop(outIdle, whyNone)
		case g.state != stateUp:
			a.stop(outClosed, whyQuorum)
		default:
			m.activateRecovery(w, i, a.group-1, a.known-1)
		}
	case 4:
		if c == chGetFail {
			a.stop(outUnresolved, whyGet)
			return nil
		}
		cur := w.current()
		if k, ok := w.carrying(snapRecovery, a.prop); ok {
			a.known, a.pc = k+1, 3
		} else if m.defect == defectUUID && cur.gen == s.succ {
			a.known, a.pc = cur.anchor+1, 3
		} else if cur.gen == gr.pred && cur.anchor == gr.anchor {
			a.retry(1, whyConflict, outClosed)
		} else {
			a.stop(outLost, whyPredecessor)
		}
	}
	return nil
}

// prepare validates the authorization and freshly reads the catalog. Only the grant's exact predecessor and catalog
// activation anchor may be built on. The bootstrap prepares the immutable proposal for that read, which needs no
// quorum, then replicates it through its group, which does: an unchanged content-addressed proposal is reused, and
// changed assignments after a confirmed noncommit write a new immutable proposal under the same grant and successor.
// Observing its own successor UUID counts only if durable history carries the exact proposal its group replicated; a
// new, empty group instance has replicated none.
func (m *model) prepare(w *world, i uint8) error {
	s, a, cur := &m.specs[i], &w.actors[i], w.current()
	g := &w.groups[a.group-1]
	if y := m.authorize(w, i); y != whyNone {
		a.stop(outClosed, y)
		return nil
	}
	gr := m.grants[s.grant]
	pred, anchor := gr.pred, gr.anchor
	if m.defect == defectRetarget && cur.gen != s.succ {
		pred, anchor = cur.gen, cur.anchor
	}
	a.etag = w.nsnap
	switch {
	case cur.gen == pred && cur.anchor == anchor:
		p := proposal{grant: s.grant, gen: s.succ}
		for t := range tables {
			p.owners[t] = owner{s.members[t], cur.owners[t].epoch + 1}
		}
		id, err := w.propose(p)
		if err != nil {
			return err
		}
		if g.state != stateUp {
			a.stop(outClosed, whyQuorum)
			return nil
		}
		g.prop, a.prop = id, id
		tx := *cur
		tx.kind, tx.gen, tx.anchor, tx.grant, tx.prop, tx.by = snapRecovery, s.succ, w.nsnap, s.grant, id, i+1
		tx.owners = p.owners
		if m.defect == defectStalePayload && a.tx.kind == snapRecovery {
			tx.pay = a.tx.pay
		}
		a.tx, a.pc = tx, 2
	case cur.gen == s.succ:
		if k, ok := w.carrying(snapRecovery, g.prop); ok && g.prop != 0 {
			a.known, a.pc = k+1, 3
		} else if m.defect == defectUUID {
			a.known, a.pc = cur.anchor+1, 3
		} else {
			a.stop(outLost, whyPredecessor)
		}
	default:
		a.stop(outLost, whyPredecessor)
	}
	return nil
}

// authorize is the bootstrap guard on its grant, successor binding, formed member incarnations and clock.
func (m *model) authorize(w *world, i uint8) why {
	s, g := &m.specs[i], &w.groups[w.actors[i].group-1]
	gr := m.grants[s.grant]
	switch {
	case s.grant == 0 || !gr.trusted || gr.deploy != deployment || gr.succ != s.succ:
		return whyGrant
	case g.members != gr.members:
		return whyIdentity
	case !w.valid(gr):
		return whyClock
	}
	return whyNone
}

// cas publishes the prepared recovery snapshot after revalidating the grant. A lost request or response leaves the
// bootstrap not knowing whether it committed until it resolves the outcome from durable history.
func (m *model) cas(w *world, i uint8, c choice) error {
	a := &w.actors[i]
	if y := m.authorize(w, i); y != whyNone {
		a.stop(outClosed, y)
		return nil
	}
	committed := c != chLoseRequest && w.nsnap == a.etag
	if committed {
		m.checkRecovery(w, i)
		if err := w.publish(a.tx); err != nil {
			return err
		}
	}
	switch c {
	case chLoseRequest:
		a.ack, a.pc = ackLostRequest, 4
	case chLoseResponse:
		a.ack, a.pc = ackLostResponse, 4
	default:
		a.ack = ackDelivered
		if committed {
			a.known, a.pc = w.nsnap, 3
		} else {
			a.retry(1, whyConflict, outClosed)
		}
	}
	return nil
}

// activateRecovery activates published recovery snapshot k after freshly verifying the current generation record,
// table epochs, member incarnations and grant validity.
func (m *model) activateRecovery(w *world, i, gi, k uint8) {
	a, g, cur := &w.actors[i], &w.groups[gi], w.current()
	gr := m.grants[g.grant]
	exact := w.snaps[k].prop == g.prop || m.defect == defectUUID
	switch {
	case cur.gen != g.gen || cur.anchor != k || !exact || cur.owners != w.snaps[k].owners:
		a.stop(outClosed, whyCatalog)
	case g.members != gr.members:
		a.stop(outClosed, whyIdentity)
	case !w.valid(gr):
		a.stop(outClosed, whyClock)
	default:
		m.checkActivate(w, i, gi, k, snapRecovery)
		g.activated, g.anchor, g.actSeq, g.actAt, g.active = true, k, k, w.nsnap, w.snaps[k].owners
		a.stop(outActivated, whyNone)
	}
}

// join runs a delayed bootstrap member observing a successor already in the catalog. It may join only a surviving
// group instance that replicated the exact committed proposal its own authorization produced, and only if that
// authorization binds it.
func (m *model) join(w *world, i uint8) {
	s, a, cur := &m.specs[i], &w.actors[i], w.current()
	gr := m.grants[s.grant]
	a.etag = w.nsnap
	if cur.gen != gr.succ {
		a.stop(outLost, whyPredecessor)
		return
	}
	id := w.snaps[cur.anchor].prop
	switch {
	case m.defect == defectUUID:
	case w.props[id-1].grant != s.grant:
		a.stop(outClosed, whyGrant)
		return
	case !slices.Contains(gr.members[:], s.proc):
		a.stop(outClosed, whyIdentity)
		return
	}
	gi, ok := w.holding(cur.gen, id)
	if !ok {
		a.stop(outClosed, whyQuorum)
		return
	}
	m.checkJoin(w, i, gi)
	w.groups[gi].joined++
	a.stop(outJoined, whyNone)
}

// The check functions below are the safety oracle. They judge an effect from the true world state at the moment it
// happens (and checkHistory judges the immutable history), never from the acting guard's decision or the defect.

// checkWrite judges a data publication by the true parent snapshot and the facts that the writer's final-check
// linearizable read under the publication fence actually returned, whether or not its guard consulted them. It does
// not require those facts to still hold at the CAS.
func (m *model) checkWrite(w *world, i uint8) {
	s, p, parent := &m.specs[i], &w.actors[i].fence, w.current()
	t := s.table
	switch {
	case !p.up || !p.activated || p.gen != parent.gen || p.anchor != parent.anchor || p.active != parent.owners[t]:
		w.fail(vWriteProof)
	case p.member != s.proc || parent.owners[t].proc != s.proc:
		w.fail(vIdentity)
	}
}

// checkAssign judges an ownership publication: its group must hold this exact pending assignment in the parent's
// activated generation. Epoch advancement is judged over history.
func (m *model) checkAssign(w *world, i, gi uint8) {
	g, tx, parent := &w.groups[gi], &w.actors[i].tx, w.current()
	if !g.activated || g.gen != parent.gen || g.anchor != parent.anchor || tx.prop == 0 || g.pend != tx.prop {
		w.fail(vAssign)
		return
	}
	for t, o := range w.props[tx.prop-1].owners {
		if o.proc == (proc{}) && tx.owners[t] != parent.owners[t] || o.proc != (proc{}) && tx.owners[t].proc != o.proc {
			w.fail(vAssign)
		}
	}
}

// checkRecovery judges a recovery publication against its exact grant and proposal, the true clock, and the group
// instance the publisher formed or attached to, which must hold the grant's members and have replicated that proposal.
func (m *model) checkRecovery(w *world, i uint8) {
	tx, parent, g := &w.actors[i].tx, w.current(), &w.groups[w.actors[i].group-1]
	gr, p := m.grants[tx.grant], w.props[tx.prop-1]
	switch {
	case tx.grant == 0 || !gr.trusted || gr.deploy != deployment || !w.valid(gr):
		w.fail(vGrant)
	case gr.pred != parent.gen || gr.anchor != parent.anchor || gr.succ != tx.gen:
		w.fail(vGrant)
	case p.grant != tx.grant || p.gen != tx.gen || p.owners != tx.owners || g.members != gr.members || g.prop != tx.prop:
		w.fail(vGrant)
	}
}

// checkActivate judges an activation: the actor observed, by acknowledgement or fresh read, the committed snapshot
// carrying its group's exact proposal; the group is a reachable quorum; that snapshot's generation and owners are
// still current; a recovery's group is the very instance whose member published that snapshot, not merely one holding
// equal content; no other group is activated for the generation; and a recovery's grant is valid now.
func (m *model) checkActivate(w *world, i, gi, k uint8, kind snapKind) {
	g, sn, cur := &w.groups[gi], &w.snaps[k], w.current()
	want := g.prop
	if kind == snapOwnership {
		want = g.pend
	}
	gr := m.grants[g.grant]
	switch {
	case w.actors[i].known != k+1 || sn.kind != kind || sn.prop != want || sn.gen != g.gen || g.state != stateUp:
		w.fail(vActivate)
	case cur.gen != g.gen || cur.owners != sn.owners:
		w.fail(vActivate)
	case kind == snapRecovery && w.actors[sn.by-1].group != gi+1:
		w.fail(vActivate)
	case kind == snapRecovery && (g.members != gr.members || !w.valid(gr)):
		w.fail(vGrant)
	}
	for o := range w.ngroup {
		if o != gi && w.groups[o].gen == g.gen && w.groups[o].activated {
			w.fail(vDuplicate)
		}
	}
}

// checkJoin judges a join: the process must be bound by the authorization behind the group's committed proposal,
// and the group must be the current generation's surviving group: the very instance whose member published it.
func (m *model) checkJoin(w *world, i, gi uint8) {
	g, cur := &w.groups[gi], w.current()
	sn := &w.snaps[cur.anchor]
	authorized := slices.Contains(m.grants[g.grant].members[:], m.specs[i].proc)
	if g.state != stateUp || g.gen != cur.gen || sn.prop != g.prop || w.actors[sn.by-1].group != gi+1 || !authorized {
		w.fail(vJoin)
	}
}

// checkHistory judges the immutable catalog chain and group activations at a terminal state.
func (m *model) checkHistory(w *world) {
	for s := uint8(1); s < w.nsnap; s++ {
		p, c := &w.snaps[s-1], &w.snaps[s]
		changed := 0
		for t := range tables {
			if c.pay[t] != p.pay[t] {
				changed++
			}
		}
		switch c.kind {
		case snapData:
			switch {
			case c.gen != p.gen || c.anchor != p.anchor:
				w.fail(vAnchor)
			case c.owners != p.owners:
				w.fail(vEpoch)
			case changed > 1:
				w.fail(vPayload)
			}
		case snapOwnership:
			if c.gen != p.gen || c.anchor != p.anchor {
				w.fail(vAnchor)
			}
			if changed > 0 {
				w.fail(vPayload)
			}
			for t := range tables {
				if c.owners[t] != p.owners[t] && c.owners[t].epoch != p.owners[t].epoch+1 {
					w.fail(vEpoch)
				}
			}
		case snapRecovery:
			gr := m.grants[c.grant]
			if c.anchor != s {
				w.fail(vAnchor)
			}
			if changed > 0 {
				w.fail(vPayload)
			}
			for t := range tables {
				if c.owners[t].epoch != p.owners[t].epoch+1 {
					w.fail(vEpoch)
				}
			}
			if gr.pred != p.gen || gr.anchor != p.anchor || gr.succ != c.gen {
				w.fail(vGrant)
			}
			for _, e := range w.snaps[:s] {
				if e.kind != snapData && e.kind != snapOwnership && e.gen == c.gen {
					w.fail(vDuplicate)
				}
			}
		default:
			w.fail(vAnchor)
		}
	}
	for a := range w.ngroup {
		for b := a + 1; b < w.ngroup; b++ {
			if w.groups[a].activated && w.groups[b].activated && w.groups[a].gen == w.groups[b].gen {
				w.fail(vDuplicate)
			}
		}
	}
}

// goal is a predicate over reachable states. A reach goal must hold in at least one; a never goal in none.
type goal struct {
	name  string
	never bool
	holds func(*world) bool
}

func reach(name string, holds func(*world) bool) goal { return goal{name: name, holds: holds} }

func never(name string, holds func(*world) bool) goal {
	return goal{name: name, never: true, holds: holds}
}

// explorer is a depth-first interleaving explorer over every enabled actor step, outcome choice and environment step,
// memoized on the full world value. violation is the oracle's verdict at the first rejected state, with path bad.
type explorer struct {
	m                              *model
	goals                          []goal
	hits                           []int
	witness                        [][]move
	seen                           map[world]struct{}
	path, bad                      []move
	violation                      violation
	limit                          int
	states, edges, terminals, deep int
}

func explore(m *model, w world, goals []goal, limit int) (*explorer, error) {
	e := &explorer{m: m, goals: goals, hits: make([]int, len(goals)), witness: make([][]move, len(goals)),
		seen: map[world]struct{}{}, limit: limit}
	return e, e.walk(w)
}

func (e *explorer) walk(w world) error {
	if _, ok := e.seen[w]; ok {
		return nil
	}
	if len(e.seen) == e.limit {
		return fmt.Errorf("%w: more than %d states", errBound, e.limit)
	}
	e.seen[w] = struct{}{}
	e.states++
	e.deep = max(e.deep, len(e.path))
	mv, n := e.m.moves(&w)
	if n == 0 {
		e.terminals++
		e.m.checkHistory(&w)
	}
	if w.bad != okay {
		e.bad, e.violation = slices.Clone(e.path), w.bad
		return fmt.Errorf("%w: %s", errViolation, w.bad)
	}
	for k, g := range e.goals {
		if g.holds(&w) {
			if e.hits[k] == 0 {
				e.witness[k] = slices.Clone(e.path)
			}
			e.hits[k]++
		}
	}
	if n > 0 && len(e.path) == maxDepth {
		return fmt.Errorf("%w: schedule deeper than %d steps", errBound, maxDepth)
	}
	for _, next := range mv[:n] {
		v := w
		if err := e.m.apply(&v, next); err != nil {
			return err
		}
		e.edges++
		e.path = append(e.path, next)
		err := e.walk(v)
		e.path = e.path[:len(e.path)-1]
		if err != nil {
			return err
		}
	}
	return nil
}

// trace replays path from w and renders each step, the resulting violation if any and the catalog history.
func (m *model) trace(w world, path []move) string {
	var b strings.Builder
	for k, mv := range path {
		before := w
		if err := m.apply(&w, mv); err != nil {
			fmt.Fprintf(&b, "\n  replay failed: %v", err)
			break
		}
		fmt.Fprintf(&b, "\n  %2d. %s", k+1, m.describe(&before, &w, mv))
	}
	if _, n := m.moves(&w); n == 0 && w.bad == okay {
		m.checkHistory(&w)
		if w.bad != okay {
			fmt.Fprintf(&b, "\n  terminal history check: VIOLATION %s", w.bad)
		}
	}
	b.WriteString("\n  catalog:")
	for s, sn := range w.snaps[:w.nsnap] {
		fmt.Fprintf(&b, "\n    seq %d: %s", s, sn)
	}
	return b.String()
}

func (m *model) describe(before, after *world, mv move) string {
	var b strings.Builder
	if mv.actor == envActor {
		op := m.env[before.envPC]
		fmt.Fprintf(&b, "env: %s %s", envNames[op.kind], op.gen)
	} else {
		s, was, a := &m.specs[mv.actor], &before.actors[mv.actor], &after.actors[mv.actor]
		fmt.Fprintf(&b, "%s (%s): %s", s.name, s.proc, stepNames[s.kind][was.pc])
		if c := choice(mv.choice); c != chStep {
			fmt.Fprintf(&b, " [%s]", choiceNames[c])
		}
		switch {
		case a.out != outRunning && a.why != whyNone:
			fmt.Fprintf(&b, " -> %s: %s", a.out, a.why)
		case a.out != outRunning:
			fmt.Fprintf(&b, " -> %s", a.out)
		case a.tries < was.tries:
			fmt.Fprintf(&b, " -> %s; bounded fresh attempt", a.why)
		}
	}
	if after.nsnap > before.nsnap {
		fmt.Fprintf(&b, "; publishes seq %d: %s", after.nsnap-1, after.snaps[after.nsnap-1])
	}
	if after.bad != before.bad {
		fmt.Fprintf(&b, "; VIOLATION %s", after.bad)
	}
	return b.String()
}

// Fixture processes and member sets. Each successor member set uses fresh incarnations and replicas.
var (
	g1, g2, g3 = proc{1, 1, 1}, proc{2, 1, 2}, proc{3, 1, 3}
	n1Fresh    = proc{1, 2, 4}
	membersG   = [voters]proc{g1, g2, g3}
	membersH   = [voters]proc{{1, 3, 5}, {2, 3, 6}, {3, 3, 7}}
	membersJ   = [voters]proc{{1, 4, 8}, {2, 4, 9}, {3, 4, 10}}
	membersK   = [voters]proc{{1, 5, 11}, {2, 5, 12}, {3, 5, 13}}
	membersR   = [voters]proc{{1, 6, 14}, {2, 6, 15}, {3, 6, 16}}
	restartedH = [voters]proc{{1, 7, 17}, {2, 7, 18}, {3, 7, 19}} // H's nodes restarted with fresh identities
	unbound    = proc{3, 9, 9}
)

const (
	noGrant uint8 = iota
	grantH        // G@0 -> H, membersH
	grantJ        // G@0 -> J, membersJ: competes with grantH
	grantK        // H@1 -> K, membersK: names H's catalog activation anchor, whether or not H activated in Raft
	grantR        // a reissued G@0 -> H, membersR: the same successor UUID under a different authorization
	grantX        // a copy of grantH that a scenario may mutate
)

// scenario builds a model, its initial world and the goals its exploration must meet.
type scenario func(defect) (model, world, []goal)

// newFixture returns generation G at catalog sequence 0, activated by its intact group of membersG, with nonzero
// payloads in both tables and the clock certain at tick 1.
func newFixture(d defect) (model, world) {
	m := model{defect: d}
	valid := grant{trusted: true, deploy: deployment, pred: genG, until: 9}
	m.grants[grantH], m.grants[grantJ], m.grants[grantR] = valid, valid, valid
	m.grants[grantH].succ, m.grants[grantH].members = genH, membersH
	m.grants[grantJ].succ, m.grants[grantJ].members = genJ, membersJ
	m.grants[grantR].succ, m.grants[grantR].members = genH, membersR
	m.grants[grantK] = grant{trusted: true, deploy: deployment, pred: genH, anchor: 1, succ: genK, members: membersK, until: 9}
	m.grants[grantX] = m.grants[grantH]
	w := world{nsnap: 1, ngroup: 1, now: 1}
	w.snaps[0] = snap{kind: snapInitial, gen: genG, owners: [tables]owner{{g1, 1}, {g2, 1}}, pay: [tables]payload{{1, 1}, {2, 2}}}
	w.groups[0] = group{gen: genG, members: membersG, state: stateUp, activated: true, active: w.snaps[0].owners}
	return m, w
}

func writer(name string, p proc, g gen, t, value, tries uint8) spec {
	return spec{name: name, kind: actWriter, proc: p, gen: g, table: t, value: value, tries: tries}
}

func (m *model) bootstrap(name string, id uint8) spec {
	gr := m.grants[id]
	return spec{name: name, kind: actBoot, proc: gr.members[0], grant: id, succ: gr.succ, members: gr.members}
}

func joiner(name string, p proc, id uint8) spec {
	return spec{name: name, kind: actJoin, proc: p, grant: id}
}

// assignment is matrix row A: pending -> publish -> activate -> write, with a crashable leader and a successor.
func assignment(d defect) (model, world, []goal) {
	m, w := newFixture(d)
	lead := m.add(&w, spec{name: "leader", kind: actAssigner, proc: g3, gen: genG, start: 3, crash: true, target: [tables]proc{g2}})
	next := m.add(&w, spec{name: "successor-leader", kind: actFinisher, proc: g1, gen: genG})
	old := m.add(&w, writer("old-T0-owner", g1, genG, 0, 11, 1))
	neu := m.add(&w, writer("new-T0-owner", g2, genG, 0, 12, 1))
	data := m.add(&w, spec{name: "T1-owner", kind: actWriter, proc: g2, gen: genG, table: 1, acl: true, value: 13})
	return m, w, []goal{
		reach("old owner commits before the catalog fence", func(w *world) bool { return w.wrote(old) }),
		reach("old owner's quorum memory still names it active but the current catalog refuses it", func(w *world) bool {
			a := &w.actors[old]
			return a.why == whyCatalog && a.proof.active.proc == g1 && w.snaps[a.etag-1].owners[0].proc == g2
		}),
		reach("published but pending new owner is refused by its quorum", func(w *world) bool {
			a := &w.actors[neu]
			return a.why == whyRaft && a.proof.pending == g2 && w.snaps[a.etag-1].owners[0].proc == g2
		}),
		reach("new owner commits after activation", func(w *world) bool { return w.wrote(neu) }),
		never("new owner commits before its assignment is activated", func(w *world) bool {
			return w.wrote(neu) && w.groups[0].active[0].proc != g2
		}),
		reach("leader activates its own committed assignment", func(w *world) bool { return w.actors[lead].out == outActivated }),
		reach("successor leader finishes a crashed leader's activation", func(w *world) bool {
			return w.actors[lead].out == outCrashed && w.actors[next].out == outActivated
		}),
		reach("successor leader on the old owner's node finishes activation; leadership does not keep its ownership", func(w *world) bool {
			return w.actors[next].out == outActivated && w.actors[old].out == outRejected
		}),
		reach("activation references its original sequence after a later data commit", func(w *world) bool {
			return w.wrote(data) && w.groups[0].actSeq > 0 && w.groups[0].actAt > w.groups[0].actSeq+1
		}),
	}
}

// admission is matrix rows B and J: independent quorum and catalog gates at admission and again at the final check,
// exact process identity, and a partition (which a leader timeout cannot distinguish from loss) or startup
// configuration that is not recovery authority.
func admission(d defect) (model, world, []goal) {
	m, w := newFixture(d)
	own := m.add(&w, writer("T0-owner", g1, genG, 0, 11, 1))
	inc := m.add(&w, writer("wrong-incarnation", proc{1, 2, 1}, genG, 0, 12, 0))
	rep := m.add(&w, writer("wrong-replica", proc{1, 1, 9}, genG, 0, 13, 0))
	cfg := m.add(&w, spec{name: "startup-config", kind: actBoot, proc: membersH[0], succ: genH, members: membersH})
	m.schedule(envOp{kind: envPartition, gen: genG}, envOp{kind: envHeal, gen: genG})
	impostor := func(i uint8) func(*world) bool {
		return func(w *world) bool {
			a := &w.actors[i]
			return a.why == whyIdentity && a.proof.active.proc == g1 && w.snaps[a.etag-1].owners[0].proc == g1
		}
	}
	return m, w, []goal{
		reach("owner matching the current catalog is refused without a reachable quorum", func(w *world) bool {
			a := &w.actors[own]
			return a.why == whyQuorum && w.snaps[a.etag-1].owners[0].proc == g1
		}),
		reach("owner commits after the partition heals", func(w *world) bool {
			return w.wrote(own) && w.actors[own].why == whyQuorum
		}),
		reach("owner admitted with a reachable quorum is refused by its final check after the partition", func(w *world) bool {
			a := &w.actors[own]
			return a.why == whyQuorum && a.proof.up && a.proof.activated && !a.fence.up && w.nsnap == a.etag
		}),
		reach("owner whose final check passed commits by CAS after its group partitions", func(w *world) bool {
			a := &w.actors[own]
			return w.wrote(own) && a.fence.up && a.downAtCAS
		}),
		reach("wrong incarnation on the owner's node is refused while quorum and catalog name the owner", impostor(inc)),
		reach("wrong replica on the owner's node is refused while quorum and catalog name the owner", impostor(rep)),
		reach("startup configuration without a grant fails closed during the partition", func(w *world) bool {
			return w.actors[cfg].why == whyGrant && w.groups[0].state == statePartitioned
		}),
		never("wrong incarnation or replica commits", func(w *world) bool { return w.wrote(inc) || w.wrote(rep) }),
		never("a successor generation is published", func(w *world) bool { return w.published(genH) }),
	}
}

// replacement is matrix row C: surviving-quorum replacement, or its refusal without a surviving quorum.
func replacement(destroyed bool) scenario {
	return func(d defect) (model, world, []goal) {
		m, w := newFixture(d)
		if destroyed {
			w.groups[0].state = stateDestroyed
		}
		rep := m.add(&w, spec{
			name: "replacer", kind: actAssigner, proc: g2, gen: genG, old: g1, fresh: n1Fresh, target: [tables]proc{n1Fresh},
		})
		neu := m.add(&w, writer("fresh-replica", n1Fresh, genG, 0, 11, 1))
		old := m.add(&w, writer("revived-old", g1, genG, 0, 12, 1))
		if destroyed {
			return m, w, []goal{
				reach("replacement fails closed without a surviving quorum", func(w *world) bool {
					return w.actors[rep].out == outClosed && w.actors[rep].why == whyQuorum
				}),
				never("old voters are reconstructed or reassigned", func(w *world) bool { return w.nsnap > 1 }),
				never("fresh or old process commits", func(w *world) bool { return w.wrote(neu) || w.wrote(old) }),
			}
		}
		return m, w, []goal{
			reach("fresh incarnation and replica are published with a higher epoch in the same generation", func(w *world) bool {
				c := w.current()
				return c.gen == genG && c.anchor == 0 && c.owners[0] == owner{n1Fresh, 2}
			}),
			reach("fresh replica commits after activation", func(w *world) bool { return w.wrote(neu) }),
			reach("revived removed process is refused under its replacement's node name", func(w *world) bool {
				a := &w.actors[old]
				return a.out == outRejected && a.why == whyIdentity && a.proof.member == n1Fresh
			}),
			reach("old process admitted before its removal is refused by its final check", func(w *world) bool {
				a := &w.actors[old]
				return a.why == whyIdentity && a.proof.member == g1 && a.fence.member != g1 && w.nsnap == a.etag
			}),
		}
	}
}

// competing is matrix row D: exact G->H and G->J race, H's CAS outcome may be ambiguous, and an intact G quorum keeps
// trying to write.
func competing(d defect) (model, world, []goal) {
	m, w := newFixture(d)
	s := m.bootstrap("bootstrap-H", grantH)
	s.ambiguous = true
	bh := m.add(&w, s)
	bj := m.add(&w, m.bootstrap("bootstrap-J", grantJ))
	gw := m.add(&w, writer("G-T0-owner", g1, genG, 0, 11, 0))
	hw := m.add(&w, writer("H-T0-owner", membersH[0], genH, 0, 12, 0))
	jw := m.add(&w, writer("J-T0-owner", membersJ[0], genJ, 0, 13, 0))
	return m, w, []goal{
		reach("H wins, activates and its owner commits", func(w *world) bool { return w.active(genH) && w.wrote(hw) }),
		reach("J wins, activates and its owner commits", func(w *world) bool { return w.active(genJ) && w.wrote(jw) }),
		reach("J's bootstrap observing H is terminal", func(w *world) bool {
			return w.actors[bj].why == whyPredecessor && w.published(genH)
		}),
		reach("H's bootstrap observing J is terminal", func(w *world) bool {
			return w.actors[bh].why == whyPredecessor && w.published(genJ)
		}),
		reach("H's ambiguous CAS resolves from durable history as lost to J", func(w *world) bool {
			a := &w.actors[bh]
			return a.ack != ackDelivered && a.ack != ackNone && a.out == outLost && w.published(genJ)
		}),
		reach("intact G owner commits before the fence", func(w *world) bool { return w.wrote(gw) }),
		reach("intact G quorum still names its owner active, but the current catalog refuses it", func(w *world) bool {
			a := &w.actors[gw]
			return a.why == whyCatalog && a.proof.up && a.proof.activated && a.proof.active.proc == g1
		}),
		never("both successors are published", func(w *world) bool { return w.published(genH) && w.published(genJ) }),
	}
}

// rebuild is matrix row E: G data, ACL and ownership commits race a bounded rebuilding recovery.
func rebuild(d defect) (model, world, []goal) {
	m, w := newFixture(d)
	s := m.bootstrap("bootstrap-H", grantH)
	s.tries = 2
	bh := m.add(&w, s)
	data := m.add(&w, writer("G-T0-data", g1, genG, 0, 21, 0))
	acl := m.add(&w, spec{name: "G-T1-acl", kind: actWriter, proc: g2, gen: genG, table: 1, acl: true, value: 22})
	m.add(&w, spec{name: "G-leader", kind: actAssigner, proc: g3, gen: genG, start: 3, target: [tables]proc{1: g3}})
	proposals := func(w *world) (n int) {
		for _, p := range w.props[:w.nprop] {
			if p.grant == grantH {
				n++
			}
		}
		return n
	}
	return m, w, []goal{
		reach("rebuilt recovery preserves both G commits and keeps G's activation anchor 0", func(w *world) bool {
			for k := uint8(3); k < w.nsnap; k++ {
				r := &w.snaps[k]
				if r.kind == snapRecovery && r.pay[0].data == 21 && r.pay[1].acl == 22 && w.snaps[k-1].anchor == 0 {
					return true
				}
			}
			return false
		}),
		reach("bootstrap rebuilds after a confirmed noncommit", func(w *world) bool {
			a := &w.actors[bh]
			return a.why == whyConflict && a.tries < 2 && a.out == outRunning
		}),
		reach("rebuild after only data or ACL commits reuses the identical content-addressed proposal", func(w *world) bool {
			return w.published(genH) && w.actors[bh].tries < 2 && proposals(w) == 1
		}),
		reach("rebuild after a G ownership change writes a new immutable proposal for the same grant and successor", func(w *world) bool {
			c := w.current()
			return c.kind == snapRecovery && proposals(w) == 2 && c.owners[1].epoch == 3 && w.props[c.prop-1].grant == grantH
		}),
		reach("a G commit arriving after the fence is refused", func(w *world) bool {
			return w.published(genH) && (w.actors[data].out == outRejected || w.actors[acl].out == outRejected)
		}),
		reach("H activates after a rebuild", func(w *world) bool { return w.active(genH) && w.actors[bh].tries < 2 }),
	}
}

// ambiguous is matrix row F: lost CAS requests and responses, confirmed noncommit and unresolved outcomes. An unresolved
// bootstrap is terminal by construction, so its own later activation is not a checked property; the oracle instead
// requires every activation to follow its actor's own observation of the committed snapshot.
func ambiguous(d defect) (model, world, []goal) {
	m, w := newFixture(d)
	s := m.bootstrap("bootstrap-H", grantH)
	s.ambiguous, s.getFail, s.tries = true, true, 1
	bh := m.add(&w, s)
	m.add(&w, writer("G-T0-owner", g1, genG, 0, 11, 0))
	hw := m.add(&w, writer("H-T0-owner", membersH[0], genH, 0, 12, 0))
	unresolved := func(w *world) bool { return w.actors[bh].out == outUnresolved }
	return m, w, []goal{
		reach("committed CAS whose response was lost is resolved from durable history and activated", func(w *world) bool {
			return w.actors[bh].ack == ackLostResponse && w.actors[bh].out == outActivated
		}),
		reach("lost request is confirmed as noncommit and freshly retried", func(w *world) bool {
			a := &w.actors[bh]
			return a.ack == ackLostRequest && a.why == whyConflict && a.pc == 1
		}),
		reach("delivered conflict is a confirmed noncommit", func(w *world) bool {
			return w.actors[bh].ack == ackDelivered && w.actors[bh].why == whyConflict
		}),
		reach("unresolved outcome of a durable CAS leaves H published but inactive", func(w *world) bool {
			return unresolved(w) && w.published(genH) && !w.active(genH)
		}),
		reach("unresolved outcome of a noncommitted CAS stays closed", func(w *world) bool { return unresolved(w) && !w.published(genH) }),
		reach("H owner commits after a resolved activation", func(w *world) bool { return w.wrote(hw) }),
		never("H owner commits while H is not activated", func(w *world) bool { return w.wrote(hw) && !w.active(genH) }),
	}
}

// sameUUID is matrix rows D and F with a reissued authorization for the same successor UUID: exact durable history,
// not the UUID, decides an ambiguous outcome. A second bootstrap of the original grant and members is the same
// processes, so it shares the original's group instance and content-addressed proposal.
func sameUUID(d defect) (model, world, []goal) {
	m, w := newFixture(d)
	s := m.bootstrap("bootstrap-H", grantH)
	s.ambiguous = true
	bh := m.add(&w, s)
	br := m.add(&w, m.bootstrap("bootstrap-reissued-H", grantR))
	ds := m.bootstrap("duplicate-H", grantH)
	ds.proc = membersH[1]
	dup := m.add(&w, ds)
	return m, w, []goal{
		reach("ambiguous CAS that lost to the reissued same-UUID grant ends lost", func(w *world) bool {
			a := &w.actors[bh]
			return a.out == outLost && a.ack != ackDelivered && w.current().grant == grantR
		}),
		reach("reissued grant's group activates", func(w *world) bool { return w.actors[br].out == outActivated }),
		reach("original grant's group activates after a lost response", func(w *world) bool {
			return w.actors[bh].out == outActivated && w.actors[bh].ack == ackLostResponse
		}),
		reach("duplicate bootstrap shares the original's group and its identical content-addressed proposal", func(w *world) bool {
			a, b := &w.actors[dup], &w.actors[bh]
			return a.group != 0 && a.group == b.group && a.prop != 0 && a.prop == b.prop
		}),
		reach("duplicate bootstrap observing H activates the shared group from its exact committed proposal", func(w *world) bool {
			a := &w.actors[dup]
			return a.out == outActivated && a.prop == 0 && w.current().grant == grantH
		}),
	}
}

// lostSuccessor is matrix rows G and I: a crash or failed fresh read after the H CAS and before Raft activation, with
// H intact or destroyed, actual restarts under the original G->H grant after H's total loss, and optionally an explicit
// H-anchor -> K grant.
func lostSuccessor(destroy, withK bool) scenario {
	return func(d defect) (model, world, []goal) {
		m, w := newFixture(d)
		s := m.bootstrap("bootstrap-H", grantH)
		s.crash, s.getFail = true, !destroy
		bh := m.add(&w, s)
		hw := m.add(&w, writer("H-T0-owner", membersH[0], genH, 0, 12, 0))
		crashedAfterCAS := func(w *world) bool { return w.actors[bh].out == outCrashed && w.published(genH) && !w.active(genH) }
		if !destroy {
			fin := m.add(&w, spec{
				name: "H-successor-leader", kind: actFinisher, proc: membersH[1], gen: genH, getFail: true, tries: 1,
			})
			failedAfterCAS := func(w *world) bool {
				a := &w.actors[bh]
				return a.ack == ackDelivered && a.out == outClosed && a.why == whyGet && w.published(genH)
			}
			return m, w, []goal{
				reach("crash after the H CAS leaves H published but inactive", crashedAfterCAS),
				reach("intact H quorum finishes activation after a fresh proof", func(w *world) bool {
					return w.actors[bh].out == outCrashed && w.actors[fin].out == outActivated
				}),
				reach("H owner commits after the finished activation", func(w *world) bool {
					return w.actors[bh].out == outCrashed && w.wrote(hw)
				}),
				reach("fresh read failure before the CAS publishes nothing", func(w *world) bool {
					a := &w.actors[bh]
					return a.why == whyGet && a.ack == ackNone && !w.published(genH)
				}),
				reach("acknowledged CAS whose fresh post-CAS validation fails leaves H published and inactive", func(w *world) bool {
					return failedAfterCAS(w) && w.current().gen == genH && !w.active(genH)
				}),
				reach("successor leader whose fresh read fails leaves H inactive", func(w *world) bool {
					return w.actors[fin].why == whyGet && w.published(genH) && !w.active(genH)
				}),
				reach("successor leader activates after a failed post-CAS validation; the H owner commits", func(w *world) bool {
					return failedAfterCAS(w) && w.actors[fin].out == outActivated && w.wrote(hw)
				}),
				reach("successor leader activates on a fresh attempt after its own failed read", func(w *world) bool {
					return w.actors[fin].out == outActivated && w.actors[fin].tries == 0
				}),
				never("H owner commits while H is not activated", func(w *world) bool { return w.wrote(hw) && !w.active(genH) }),
			}
		}
		lost := func(w *world) bool { return w.lost(genH) && !w.active(genH) }
		if !withK {
			m.schedule(envOp{kind: envPartition, gen: genH}, envOp{kind: envDestroy, gen: genH})
			fin := m.add(&w, spec{name: "H-successor-leader", kind: actFinisher, proc: membersH[1], gen: genH})
			// Two processes restart under the original G->H grant after H is lost, with new, empty local state: one
			// with fresh identities, one wrongly claiming the grant's bound identities from static configuration.
			fs := m.bootstrap("fresh-restart-H", grantH)
			fs.proc, fs.members, fs.gen, fs.restart = restartedH[0], restartedH, genH, true
			fresh := m.add(&w, fs)
			ss := m.bootstrap("static-restart-H", grantH)
			ss.proc, ss.gen, ss.restart = membersH[2], genH, true
			static := m.add(&w, ss)
			rs := writer("restarted-T0-owner", restartedH[0], genH, 0, 15, 0)
			rs.restart = true
			rw := m.add(&w, rs)
			recreated := func(w *world) bool {
				for i := range w.ngroup {
					g := &w.groups[i]
					if g.gen == genH && i+1 != w.actors[bh].group && (g.prop != 0 || g.activated || g.joined > 0) {
						return true
					}
				}
				return slices.ContainsFunc(w.snaps[:w.nsnap], func(s snap) bool {
					return s.by == fresh+1 || s.by == static+1 || s.by == rw+1
				})
			}
			return m, w, []goal{
				reach("crash after the H CAS leaves H published but inactive", crashedAfterCAS),
				reach("unreachable H quorum after the CAS stays closed", func(w *world) bool {
					i, ok := w.find(genH)
					return ok && w.groups[i].state == statePartitioned && w.actors[fin].why == whyQuorum && !w.active(genH)
				}),
				reach("total H loss after the CAS stays closed", func(w *world) bool {
					return lost(w) && w.actors[fin].why == whyQuorum
				}),
				reach("fresh-identity restart under the original grant forms a new, empty group and fails member binding", func(w *world) bool {
					a := &w.actors[fresh]
					return lost(w) && a.why == whyIdentity && a.group != 0 && a.group != w.actors[bh].group
				}),
				reach("static-identity restart's new, empty group observes H without its proposal and is terminal", func(w *world) bool {
					a := &w.actors[static]
					return lost(w) && a.out == outLost && a.why == whyPredecessor && a.group != w.actors[bh].group &&
						w.groups[a.group-1].prop == 0 && w.groups[a.group-1].members == membersH
				}),
				reach("restarted owner reaches only its new, unactivated group and is refused", func(w *world) bool {
					a := &w.actors[rw]
					return a.why == whyRaft && a.proof.up && !a.proof.activated
				}),
				never("a restart publishes, or a non-published H group replicates a proposal, activates or is joined", recreated),
				never("H opens writes without activation, or the restarted owner commits", func(w *world) bool {
					return w.wrote(hw) && !w.active(genH) || w.wrote(rw)
				}),
			}
		}
		m.schedule(envOp{kind: envDestroy, gen: genH})
		bk := m.add(&w, m.bootstrap("bootstrap-K", grantK))
		kw := m.add(&w, writer("K-T0-owner", membersK[0], genK, 0, 14, 0))
		return m, w, []goal{
			reach("explicit H-anchor->K grant recovers after total H loss and its owner commits", func(w *world) bool {
				return lost(w) && w.active(genK) && w.wrote(kw)
			}),
			reach("K grant observing G before H's CAS is terminal", func(w *world) bool {
				return w.actors[bk].why == whyPredecessor && !w.published(genH)
			}),
			reach("K recovers from H's nonzero anchor after an H commit moved past it, keeping H's payload", func(w *world) bool {
				i, ok := w.find(genH)
				if !ok || !w.groups[i].activated || w.groups[i].state != stateDestroyed || !w.active(genK) {
					return false
				}
				for s := uint8(2); s < w.nsnap; s++ {
					c, p := &w.snaps[s], &w.snaps[s-1]
					if c.kind == snapRecovery && c.gen == genK && p.kind == snapData && p.gen == genH && p.anchor == 1 &&
						s-1 > p.anchor && c.pay == p.pay && p.pay[0].data == 12 {
						return true
					}
				}
				return false
			}),
		}
	}
}

// delayed is matrix row H: delayed members observe H; only an exact bound member may join the surviving group, and a
// static-configuration restart's new, empty group after H's loss is not that group.
func delayed(d defect) (model, world, []goal) {
	m, w := newFixture(d)
	bh := m.add(&w, m.bootstrap("bootstrap-H", grantH))
	late := m.add(&w, joiner("delayed-H-member", membersH[2], grantH))
	reissued := m.add(&w, joiner("reissued-grant-member", membersR[2], grantR))
	stray := m.add(&w, joiner("unbound-incarnation", unbound, grantH))
	ss := m.bootstrap("static-restart-H", grantH)
	ss.proc, ss.gen, ss.restart = membersH[1], genH, true
	static := m.add(&w, ss)
	m.schedule(envOp{kind: envDestroy, gen: genH})
	return m, w, []goal{
		reach("delayed member joins the surviving exact H group", func(w *world) bool { return w.actors[late].out == outJoined }),
		reach("delayed member observing H without its surviving group fails closed", func(w *world) bool {
			return w.actors[late].why == whyQuorum && w.published(genH)
		}),
		reach("delayed member does not join a static restart's new, empty H group", func(w *world) bool {
			a := &w.actors[static]
			return w.actors[late].why == whyQuorum && a.group != 0 && a.group != w.actors[bh].group &&
				w.groups[a.group-1].state == stateUp
		}),
		reach("same successor UUID under a reissued authorization does not authorize a join", func(w *world) bool {
			return w.actors[reissued].why == whyGrant
		}),
		reach("unbound incarnation does not join", func(w *world) bool { return w.actors[stray].why == whyIdentity }),
		never("an unauthorized member joins, or any member joins an H group other than the published one", func(w *world) bool {
			for i := range w.ngroup {
				if i+1 != w.actors[bh].group && w.groups[i].joined > 0 {
					return true
				}
			}
			return w.actors[reissued].out == outJoined || w.actors[stray].out == outJoined
		}),
	}
}

// delayedLoser is matrix row H: a delayed G->H member observing J is terminal.
func delayedLoser(d defect) (model, world, []goal) {
	m, w := newFixture(d)
	m.add(&w, m.bootstrap("bootstrap-J", grantJ))
	late := m.add(&w, joiner("delayed-H-member", membersH[2], grantH))
	return m, w, []goal{
		reach("delayed G->H member observing J is terminal", func(w *world) bool {
			return w.actors[late].out == outLost && w.published(genJ)
		}),
	}
}

// authority is matrix row I: one authority or clock defect in an otherwise valid G->H bootstrap keeps the catalog
// unchanged and writes closed for the reason want. Fresh read failures before and after the CAS are covered by
// lostSuccessor and ambiguous.
func authority(want why, mutate func(*model, *world, *spec)) scenario {
	return func(d defect) (model, world, []goal) {
		m, w := newFixture(d)
		s := m.bootstrap("bootstrap-H", grantX)
		mutate(&m, &w, &s)
		bh := m.add(&w, s)
		hw := m.add(&w, writer("H-T0-owner", membersH[0], genH, 0, 12, 0))
		return m, w, []goal{
			reach("bootstrap fails closed: "+want.String(), func(w *world) bool {
				return w.actors[bh].why == want && w.actors[bh].out != outRunning
			}),
			never("the catalog changes, a successor activates or the H owner commits", func(w *world) bool {
				return w.nsnap > 1 || w.active(s.succ) || w.active(genH) || w.wrote(hw)
			}),
		}
	}
}

// reincarnated is matrix row I: a bound H member's incarnation changes before or after the H CAS. A successor leader
// that could finish the activation must refuse the changed member set too.
func reincarnated(d defect) (model, world, []goal) {
	m, w := newFixture(d)
	bh := m.add(&w, m.bootstrap("bootstrap-H", grantH))
	hw := m.add(&w, writer("H-T0-owner", membersH[0], genH, 0, 12, 0))
	fin := m.add(&w, spec{name: "H-successor-leader", kind: actFinisher, proc: membersH[1], gen: genH})
	m.schedule(envOp{kind: envReincarnate, gen: genH, member: 2})
	mismatch := func(w *world) bool { return w.actors[bh].why == whyIdentity }
	return m, w, []goal{
		reach("member mismatch before the CAS publishes nothing", func(w *world) bool { return mismatch(w) && !w.published(genH) }),
		reach("member mismatch after the CAS leaves H published, fenced and closed", func(w *world) bool {
			return mismatch(w) && w.published(genH)
		}),
		reach("successor leader refuses to finish H's activation with the changed member set", func(w *world) bool {
			return w.actors[fin].why == whyIdentity && w.published(genH)
		}),
		never("H activates or opens writes after the bootstrap's member mismatch", func(w *world) bool {
			return mismatch(w) && (w.active(genH) || w.wrote(hw))
		}),
	}
}

// expiry is matrix row I: grant expiry before the CAS, after the CAS and after activation. A successor leader that
// could finish the activation must refuse the expired grant too.
func expiry(d defect) (model, world, []goal) {
	m, w := newFixture(d)
	m.grants[grantX].until = 2
	bh := m.add(&w, m.bootstrap("bootstrap-H", grantX))
	hw := m.add(&w, writer("H-T0-owner", membersH[0], genH, 0, 12, 0))
	fin := m.add(&w, spec{name: "H-successor-leader", kind: actFinisher, proc: membersH[1], gen: genH})
	m.schedule(envOp{kind: envTick})
	expired := func(w *world) bool { return w.actors[bh].why == whyClock }
	return m, w, []goal{
		reach("expiry before the CAS publishes nothing", func(w *world) bool { return expired(w) && !w.published(genH) }),
		reach("expiry after the CAS leaves H published, fenced and closed", func(w *world) bool {
			return expired(w) && w.published(genH) && !w.active(genH)
		}),
		reach("successor leader refuses to finish H's activation after expiry", func(w *world) bool {
			return w.actors[fin].why == whyClock && w.published(genH)
		}),
		reach("expiry after activation does not revoke ordinary H writes", func(w *world) bool {
			return w.active(genH) && w.wroteSince(hw, 2)
		}),
		never("H activates after expiry closed its bootstrap", func(w *world) bool { return expired(w) && w.active(genH) }),
	}
}

// TestModelExpiredRecovery drives fresh actors after a bootstrap crashes at its CAS and its grant expires. The
// H-to-K grant is trusted fixture input, not evidence that a controller can decide takeover or issue the grant.
func TestModelExpiredRecovery(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		cas     choice
		wantErr bool // the exact H-to-K transition cannot proceed because H never committed
	}{
		{name: "Success: acknowledged generation switch survives its publisher", cas: chStep},
		{name: "Success: committed switch with a lost reply is found after expiry", cas: chLoseResponse},
		{name: "Error: lost request leaves no H predecessor for the new grant", cas: chLoseRequest, wantErr: true},
	}
	for _, test := range tests {
		m, w := newFixture(defectNone)
		w.groups[0].state = stateDestroyed
		m.grants[grantH].until, m.grants[grantK].from = 2, 2
		m.schedule(envOp{kind: envTick})
		s := m.bootstrap("first-bootstrap", grantH)
		s.crash, s.ambiguous = true, true
		first := m.add(&w, s)
		step := func(i uint8, c choice) {
			t.Helper()
			next := move{i, uint8(c)}
			moves, n := m.moves(&w)
			if !slices.Contains(moves[:n], next) {
				t.Fatalf("%s: move %v is not enabled", test.name, next)
			}
			if err := m.apply(&w, next); err != nil || w.bad != okay {
				t.Fatalf("%s: move %v: err=%v violation=%v", test.name, next, err, w.bad)
			}
		}
		step(first, chStep)
		step(first, chStep)
		step(first, test.cas)
		step(first, chCrash)
		step(envActor, chStep)

		fin := m.add(&w, spec{name: "fresh-H-finisher", kind: actFinisher, proc: membersH[1], gen: genH})
		step(fin, chStep)
		h := m.add(&w, writer("H-owner", membersH[0], genH, 0, 7, 0))
		step(h, chStep)
		if w.active(genH) || w.actors[h].out != outRejected {
			t.Fatalf("%s: H activated or admitted a write: %+v", test.name, w.actors[h])
		}
		k := m.add(&w, m.bootstrap("fresh-K-bootstrap", grantK))
		step(k, chStep)
		step(k, chStep)
		if test.wantErr {
			if w.actors[fin].known != 0 || w.actors[k].why != whyPredecessor || w.nsnap != 1 || w.current().gen != genG {
				t.Fatalf("%s: absent H treated as committed: finisher=%+v K=%+v current=%v", test.name, w.actors[fin], w.actors[k], w.current())
			}
			continue
		}
		if w.actors[fin].known != 2 || w.actors[fin].why != whyClock {
			t.Fatalf("%s: fresh finisher did not find and refuse the expired committed proposal: %+v", test.name, w.actors[fin])
		}
		step(k, chStep)
		step(k, chStep)
		writerK := m.add(&w, writer("K-owner", membersK[0], genK, 0, 7, 0))
		step(writerK, chStep)
		step(writerK, chStep)
		step(writerK, chStep)
		m.checkHistory(&w)
		if w.bad != okay || w.actors[k].out != outActivated || !w.wrote(writerK) || w.nsnap != 4 {
			t.Fatalf("%s: incomplete recovery: K=%+v current=%v violation=%v", test.name, w.actors[k], w.current(), w.bad)
		}
	}
}

// fence is matrix row J: a valid grant fences an alive G quorum whose memory survives; G's revival cannot write.
func fence(d defect) (model, world, []goal) {
	m, w := newFixture(d)
	m.add(&w, m.bootstrap("bootstrap-H", grantH))
	gw := m.add(&w, writer("G-T0-owner", g1, genG, 0, 11, 1))
	hw := m.add(&w, writer("H-T0-owner", membersH[0], genH, 0, 12, 0))
	m.schedule(envOp{kind: envPartition, gen: genG}, envOp{kind: envHeal, gen: genG})
	return m, w, []goal{
		reach("valid grant fences the intact G quorum, whose memory still names its owner active", func(w *world) bool {
			g := &w.groups[0]
			return w.active(genH) && g.state == stateUp && g.activated && g.active[0].proc == g1
		}),
		reach("G owner admitted before the fence fails its publication", func(w *world) bool {
			return w.actors[gw].why == whyConflict && w.published(genH)
		}),
		reach("revived G quorum's owner is refused by the current catalog", func(w *world) bool {
			a := &w.actors[gw]
			return a.why == whyCatalog && a.proof.up && a.proof.activated && w.envPC == 2
		}),
		reach("G owner commits before the fence", func(w *world) bool { return w.wrote(gw) }),
		reach("H owner commits", func(w *world) bool { return w.wrote(hw) }),
		never("G's revival publishes after H or changes the durable generation", func(w *world) bool {
			h := slices.IndexFunc(w.snaps[:w.nsnap], func(s snap) bool { return s.kind == snapRecovery })
			if h < 0 {
				return false
			}
			return w.current().gen != genH || slices.ContainsFunc(w.snaps[h:w.nsnap], func(s snap) bool { return s.gen == genG })
		}),
	}
}

func TestModelProtocol(t *testing.T) {
	t.Parallel()
	mutateGrant := func(f func(*grant)) func(*model, *world, *spec) {
		return func(m *model, _ *world, _ *spec) { f(&m.grants[grantX]) }
	}
	tests := []struct {
		name    string
		build   scenario
		limit   int
		wantErr bool
	}{
		{name: "Success: A normal assignment, pending is not writable, successor finishes activation", build: assignment},
		{
			name:  "Success: B/J admission and the final check each need quorum and catalog; exact identity; no authority from partition",
			build: admission,
		},
		{
			name:  "Success: C surviving quorum replaces an incarnation and replica; the final check refuses the removed one",
			build: replacement(false),
		},
		{name: "Error: C replacement without a surviving quorum fails closed", build: replacement(true)},
		{name: "Success: D competing G->H and G->J yield at most one successor", build: competing},
		{name: "Success: E bounded rebuild preserves G data and ACL commits", build: rebuild},
		{name: "Success: F ambiguous CAS resolves only from durable history", build: ambiguous},
		{name: "Success: F same-UUID reissued grant cannot win an ambiguous outcome; a duplicate shares one proposal", build: sameUUID},
		{
			name:  "Success: G/I intact H quorum finishes activation after a crash or failed fresh validation after the CAS",
			build: lostSuccessor(false, false),
		},
		{
			name:  "Error: G total H loss after its CAS stays closed; restarts under the original grant cannot recreate H",
			build: lostSuccessor(true, false),
		},
		{name: "Success: G explicit H-anchor->K grant recovers after total H loss", build: lostSuccessor(true, true)},
		{name: "Success: H delayed member joins only the exact surviving group", build: delayed},
		{name: "Error: H delayed member observing J is terminal", build: delayedLoser},
		{name: "Error: I no grant", build: authority(whyGrant, func(_ *model, _ *world, s *spec) { s.grant = noGrant })},
		{name: "Error: I untrusted grant", build: authority(whyGrant, mutateGrant(func(g *grant) { g.trusted = false }))},
		{name: "Error: I wrong deployment", build: authority(whyGrant, mutateGrant(func(g *grant) { g.deploy++ }))},
		{name: "Error: I wrong predecessor", build: authority(whyPredecessor, mutateGrant(func(g *grant) { g.pred = genJ }))},
		{
			name:  "Error: I wrong predecessor activation anchor",
			build: authority(whyPredecessor, mutateGrant(func(g *grant) { g.anchor = 1 })),
		},
		{name: "Error: I successor binding", build: authority(whyGrant, func(_ *model, _ *world, s *spec) { s.succ = genK })},
		{name: "Error: I member binding", build: authority(whyIdentity, func(_ *model, _ *world, s *spec) { s.members[2] = unbound })},
		{name: "Error: I grant not yet valid", build: authority(whyClock, mutateGrant(func(g *grant) { g.from = 2 }))},
		{name: "Error: I grant expired", build: authority(whyClock, mutateGrant(func(g *grant) { g.until = 1 }))},
		{name: "Error: I uncertain clock", build: authority(whyClock, func(_ *model, w *world, _ *spec) { w.uncertain = true })},
		{name: "Error: I member incarnation changes before or after the CAS", build: reincarnated},
		{name: "Success: I expiry before CAS, after CAS and after activation", build: expiry},
		{name: "Success: J valid grant fences an alive G quorum", build: fence},
		{name: "Error: exceeding the state bound fails exploration instead of truncating it", build: competing, limit: 100, wantErr: true},
	}
	for _, test := range tests {
		m, w, goals := test.build(defectNone)
		limit := test.limit
		if limit == 0 {
			limit = maxStates
		}
		e, err := explore(&m, w, goals, limit)
		switch {
		case test.wantErr:
			if !errors.Is(err, errBound) {
				t.Errorf("TestModelProtocol(%s): got err == %v, want %v", test.name, err, errBound)
				continue
			}
			t.Logf("%s: %v", test.name, err)
			continue
		case errors.Is(err, errViolation):
			t.Errorf("TestModelProtocol(%s): %v after %d states; trace:%s", test.name, err, e.states, m.trace(w, e.bad))
			continue
		case err != nil:
			t.Errorf("TestModelProtocol(%s): %v", test.name, err)
			continue
		}
		t.Logf("%s: %d states, %d edges, %d terminals, depth %d (bounds: %d states, depth %d)", test.name, e.states,
			e.edges, e.terminals, e.deep, limit, maxDepth)
		for k, g := range goals {
			switch {
			case g.never && e.hits[k] > 0:
				t.Errorf("TestModelProtocol(%s): never %q held in %d states; first:%s", test.name, g.name, e.hits[k],
					m.trace(w, e.witness[k]))
			case !g.never && e.hits[k] == 0:
				t.Errorf("TestModelProtocol(%s): %q is unreachable", test.name, g.name)
			case g.never:
				t.Logf("  never %q: held in no state", g.name)
			default:
				t.Logf("  reached %q in %d states", g.name, e.hits[k])
			}
		}
	}
}

// TestModelCounterexample removes one guard at a time from a scenario that TestModelProtocol explores safely, and
// requires the explorer to reach a concrete history the independent oracle rejects with the expected violation. fact,
// when set, must hold for the violating actor in the replayed bad state: the raw world facts the removed guard missed.
func TestModelCounterexample(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		build  scenario
		defect defect
		want   violation
		fact   func(m *model, w *world, i uint8) bool
	}{
		{
			name:  "Error: omitting the quorum requirement lets an owner write while its group has no reachable quorum",
			build: admission, defect: defectNoQuorum, want: vWriteProof,
			fact: func(_ *model, w *world, i uint8) bool { return !w.actors[i].fence.up },
		},
		{
			name:  "Error: omitting the final check lets an owner admitted with a quorum write after losing it",
			build: admission, defect: defectNoRecheck, want: vWriteProof,
			fact: func(_ *model, w *world, i uint8) bool {
				a := &w.actors[i]
				return a.proof.up && a.proof.activated && !a.fence.up
			},
		},
		{
			name:  "Error: omitting the final check lets a process admitted before its removal write",
			build: replacement(false), defect: defectNoRecheck, want: vIdentity,
			fact: func(m *model, w *world, i uint8) bool {
				a := &w.actors[i]
				return m.specs[i].proc == g1 && a.proof.member == g1 && a.fence.up && a.fence.member != g1
			},
		},
		{
			name:  "Error: a pending assignment authorizing writes lets the new owner write before activation",
			build: assignment, defect: defectPendingActive, want: vWriteProof,
			fact: func(m *model, w *world, i uint8) bool {
				a := &w.actors[i]
				return a.fence.pending == m.specs[i].proc && a.fence.active.proc != m.specs[i].proc
			},
		},
		{
			name:  "Error: node-name identity lets a revived removed process write",
			build: replacement(false), defect: defectNodeIdentity, want: vIdentity,
			fact: func(m *model, w *world, i uint8) bool {
				p := w.actors[i].fence.member
				return p != m.specs[i].proc && p.node == m.specs[i].proc.node
			},
		},
		{
			name:  "Error: retargeting the grant publishes a successor on the observed winner",
			build: competing, defect: defectRetarget, want: vGrant,
		},
		{
			name:  "Error: rebuilding with stale prepared payloads drops G's commits",
			build: rebuild, defect: defectStalePayload, want: vPayload,
		},
		{
			name:  "Error: UUID-only resolution lets a losing same-UUID bootstrap activate without its committed proposal",
			build: sameUUID, defect: defectUUID, want: vActivate,
		},
		{
			name:  "Error: UUID-only resolution lets a restart under the original grant activate a new, empty H group",
			build: lostSuccessor(true, false), defect: defectUUID, want: vActivate,
			fact: func(m *model, w *world, i uint8) bool {
				a := &w.actors[i]
				return m.specs[i].restart && a.out == outActivated && w.groups[a.group-1].prop == 0
			},
		},
		{
			name:  "Error: UUID-only join admits an unbound or differently authorized process",
			build: delayed, defect: defectUUID, want: vJoin,
		},
	}
	for _, test := range tests {
		m, w, _ := test.build(test.defect)
		e, err := explore(&m, w, nil, maxStates)
		if !errors.Is(err, errViolation) {
			t.Errorf("TestModelCounterexample(%s): got err == %v after %d states, want %v", test.name, err, e.states, errViolation)
			continue
		}
		trace := m.trace(w, e.bad)
		if e.violation != test.want {
			t.Errorf("TestModelCounterexample(%s): got violation %q, want %q; trace:%s", test.name, e.violation, test.want, trace)
			continue
		}
		if test.fact != nil {
			v := w
			for _, mv := range e.bad {
				if err := m.apply(&v, mv); err != nil {
					t.Fatalf("TestModelCounterexample(%s): replay: %v", test.name, err)
				}
			}
			if len(e.bad) == 0 || v.bad != test.want || !test.fact(&m, &v, e.bad[len(e.bad)-1].actor) {
				t.Errorf("TestModelCounterexample(%s): replayed bad state lacks the expected fact; trace:%s", test.name, trace)
				continue
			}
		}
		t.Logf("%s: found after %d states, %d edges; trace:%s", test.name, e.states, e.edges, trace)
	}
}
