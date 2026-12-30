package catalog_test

// TEST-ONLY independent rows for ResolveTransaction and Lookup over the rcEnv of runtime_c_env_test.go and the TEST-ONLY
// dispatcher of controlfake_test.go. Every record here is written by the catalog's own Identify, Reserve, Pin, Release
// and ReleaseReservation; nothing is planted. Prepare, Commit and CompleteRead are not exercised, so these rows are not
// C acceptance.

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
	"testing"
	"time"
	"uuid"

	"google.golang.org/protobuf/proto"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

const (
	rcoStatus    = "status.pb"
	rcoLifetimes = "control/lifetimes.pb"
)

// rcoTx is one transaction a row drives through the actual catalog methods.
type rcoTx struct {
	principal model.Principal
	cmd       model.FrozenCommand
	id        catalog.Identity
	ticket    model.PublicationTicket
	reg       model.Registration
	// n is the attempt the transaction's last stage began; zero before Reserve or Pin.
	n model.AttemptID
}

// rcoIdentify identifies a fresh command for a new principal through p: a read-only Execute when read is set, else a
// DrainMember. The principal may run it and read its sources.
func rcoIdentify(t *testing.T, e *rcEnv, p rcProcess, read bool) *rcoTx {
	t.Helper()
	x := &rcoTx{principal: newTestPrincipal()}
	now := e.fb.clock.Now()
	if read {
		x.cmd = rtQuery(t, x.principal, now.Add(9*time.Minute))
	} else {
		x.cmd = rcDrain(t, x.principal, "node-a", now.Add(9*time.Minute))
	}
	e.access.policy.allow(x.principal, "read", x.cmd.Kind())
	id, err := p.s.Identify(t.Context(), catalog.IdentityArgs{
		Command: x.cmd, Credential: e.access.credential(x.principal), Deadline: now.Add(5 * time.Minute),
	})
	if err != nil {
		t.Fatalf("rcoIdentify: %v", err)
	}
	x.id = id
	return x
}

// reserve reserves x's publication lane through p until four minutes from now.
func (x *rcoTx) reserve(t *testing.T, e *rcEnv, p rcProcess) {
	t.Helper()
	ticket, err := p.s.Reserve(t.Context(), catalog.ReserveArgs{
		Identity: x.id, Command: x.cmd, Credential: e.access.credential(x.principal), Deadline: e.fb.clock.Now().Add(4 * time.Minute),
	})
	if err != nil {
		t.Fatalf("rcoTx.reserve: %v", err)
	}
	x.ticket, x.n = ticket, ticket.Attempt
}

// pin admits x through p: a publication as the writer of its reservation, a read as a durable read.
func (x *rcoTx) pin(t *testing.T, e *rcEnv, p rcProcess) {
	t.Helper()
	args := catalog.PinArgs{
		Kind: catalog.PinDurableRead, Deadline: x.id.Deadline, Credential: e.access.credential(x.principal),
		Identity: &x.id, Command: x.cmd, Plan: &catalog.ExecutionPlan{},
	}
	if x.id.Mode == model.ModePublication {
		args.Kind, args.Deadline, args.Reservation = catalog.PinWriter, e.fb.clock.Now().Add(3*time.Minute), &x.ticket
	}
	pinned, err := p.s.Pin(t.Context(), args)
	if err != nil {
		t.Fatalf("rcoTx.pin: %v", err)
	}
	x.reg, x.n = pinned.Registration, pinned.Registration.Attempt
}

// reservation returns the reservation the lifetime registry holds, failing the test unless it names x's attempt.
func (x *rcoTx) reservation(t *testing.T, e *rcEnv) *storage.Reservation {
	t.Helper()
	life := &storage.LifetimesRecord{}
	rcoDecode(t, e, rcoLifetimes, life)
	res := life.GetReservation()
	if res.GetTransactionId() != string(x.id.Transaction) || res.GetAttemptId() != uint64(x.n) {
		t.Fatalf("rcoTx.reservation: the registry's reservation %v does not name attempt %d of %s", res, x.n, x.id.Transaction)
	}
	return res
}

// rcoDecode decodes the record stored at rel.
func rcoDecode(t *testing.T, e *rcEnv, rel string, m proto.Message) {
	t.Helper()
	obj, ok := e.fb.object(rel)
	if !ok {
		t.Fatalf("rcoDecode: %s is missing", rel)
	}
	if err := proto.Unmarshal(obj.Data, m); err != nil {
		t.Fatalf("rcoDecode(%s): %v", rel, err)
	}
}

// rcoAttemptOf returns attempt n of the status stored for tx, or nil.
func rcoAttemptOf(t *testing.T, e *rcEnv, tx model.TransactionID, n model.AttemptID) *storage.AttemptStatus {
	t.Helper()
	st := &storage.StatusRecord{}
	rcoDecode(t, e, rtTxRel(tx, rcoStatus), st)
	for _, a := range st.GetAttempts() {
		if a.GetAttemptId() == uint64(n) {
			return a
		}
	}
	return nil
}

// rcoData returns the stored bytes of rel, or nil when it is absent.
func rcoData(e *rcEnv, rel string) []byte {
	obj, ok := e.fb.object(rel)
	if !ok {
		return nil
	}
	return obj.Data
}

// rcoSent returns the requests catalog processes sent after the journal entry mark.
func rcoSent(e *rcEnv, mark int) []fakeRequest {
	var out []fakeRequest
	for _, ev := range e.fb.events()[mark:] {
		if ev.Kind == fakeSent && strings.HasPrefix(ev.Request.Client, "catalog-") {
			out = append(out, ev.Request)
		}
	}
	return out
}

// rcoLeases returns every lease ID any client proposed to acquire before the journal entry mark.
func rcoLeases(e *rcEnv, mark int) map[blob.LeaseID]bool {
	out := map[blob.LeaseID]bool{}
	for _, ev := range e.fb.events()[:mark] {
		if ev.Kind == fakeSent && ev.Request.Op == fakeAcquire {
			out[ev.Request.Lease] = true
		}
	}
	return out
}

// rcoIO is what one call may send. acquires allows acquisitions, which must propose fresh IDs; puts are the only names
// it may write; none forbids every request; hidden are prefixes it may not read below.
type rcoIO struct {
	acquires bool
	puts     []string
	none     bool
	hidden   []string
}

// rcoAudit reports what sent breaks of io. An acquisition must propose an ID no client proposed before stale was
// taken, nor earlier in the call. No call deletes or reads a stored result payload.
func rcoAudit(e *rcEnv, sent []fakeRequest, stale map[blob.LeaseID]bool, io rcoIO) []string {
	var out []string
	if io.none && len(sent) != 0 {
		out = append(out, fmt.Sprintf("sent %d requests, want none: first %s %s", len(sent), sent[0].Op, sent[0].Name))
	}
	seen := map[blob.LeaseID]bool{}
	for _, r := range sent {
		switch {
		case r.Op == fakeAcquire && !io.acquires:
			out = append(out, fmt.Sprintf("acquired %s, want no acquisition", r.Name))
		case r.Op == fakeAcquire && (stale[r.Lease] || seen[r.Lease]):
			out = append(out, fmt.Sprintf("acquired %s under the reused lease ID %v", r.Name, uuid.UUID(r.Lease)))
		case r.Op == fakePut && !rcoAny(r.Name, io.puts, func(name, rel string) bool { return name == e.fb.base+rel }):
			out = append(out, fmt.Sprintf("wrote %s, want writes only of %v", r.Name, io.puts))
		case r.Op == fakeDelete:
			out = append(out, fmt.Sprintf("deleted %s", r.Name))
		case r.Op == fakeGet && strings.HasSuffix(r.Name, "/result.pb"):
			out = append(out, fmt.Sprintf("read the result payload %s", r.Name))
		case (r.Op == fakeGet || r.Op == fakeList) && rcoAny(r.Name, io.hidden, func(name, rel string) bool { return strings.HasPrefix(name, e.fb.base+rel) }):
			out = append(out, fmt.Sprintf("read %s", r.Name))
		}
		if r.Op == fakeAcquire {
			seen[r.Lease] = true
		}
	}
	return out
}

func rcoAny(name string, list []string, match func(name, rel string) bool) bool {
	for _, rel := range list {
		if match(name, rel) {
			return true
		}
	}
	return false
}

// rcoIndeterminate is an unknown outcome with evidence.
func rcoIndeterminate(evidence model.ObjectRef) model.TransactionResult {
	var out model.TransactionResult
	out.SetIndeterminate(model.Indeterminate{Evidence: evidence})
	return out
}

// rcoUncommitted is a definite negative outcome for the reason kind.
func rcoUncommitted(kind errors.Type) model.TransactionResult {
	var out model.TransactionResult
	out.SetUncommitted(model.Uncommitted{Reason: pb.ErrorKind(kind)})
	return out
}

func rcoPending() model.ExecutionResult {
	var out model.ExecutionResult
	out.SetPending(model.Pending{})
	return out
}

func rcoPublished(outcome model.TransactionResult) model.ExecutionResult {
	var out model.ExecutionResult
	out.SetPublicationComplete(model.PublicationComplete{Outcome: outcome})
	return out
}

// rcoReceiptDiff describes how got differs from want. A receipt never carries rows or read tables.
func rcoReceiptDiff(got, want model.Receipt) string {
	switch {
	case got.Results.Len() != 0 || got.ReadTables.Len() != 0:
		return fmt.Sprintf("got %d result batches and %d read tables, want none", got.Results.Len(), got.ReadTables.Len())
	case got.Transaction != want.Transaction || got.Attempt != want.Attempt || got.Principal != want.Principal ||
		got.State != want.State || got.Expired != want.Expired:
		return fmt.Sprintf("got receipt %+v, want %+v", got, want)
	}
	return ""
}

// rcoLookupAudit reports what the access calls of one lookup break: exactly one authentication, which proves caller
// unless forgotten, where it must prove nobody; exactly one administer check of caller over target
// against the current snapshot when target is set, else none; and never a read or execute check.
func rcoLookupAudit(calls []rcAccessCall, caller, target model.Principal, current model.SnapshotID, forgotten bool) []string {
	var out []string
	var auths, admins int
	for _, c := range calls {
		switch c.Op {
		case "authenticate":
			auths++
			switch {
			case forgotten && (c.Err == nil || c.Principal != model.Principal{}):
				out = append(out, fmt.Sprintf("a forgotten credential proved %v", c.Principal))
			case !forgotten && c.Principal != caller:
				out = append(out, fmt.Sprintf("authenticated %v, want %v", c.Principal, caller))
			}
		case "administer":
			admins++
			if c.Principal != caller || c.Target != target || c.Current.GetID() != current {
				out = append(out, fmt.Sprintf("administer check of %v over %v against %s, want %v over %v against %s",
					c.Principal, c.Target, c.Current.GetID(), caller, target, current))
			}
		default:
			out = append(out, fmt.Sprintf("made a %s check", c.Op))
		}
	}
	if auths != 1 {
		out = append(out, fmt.Sprintf("authenticated %d times, want once", auths))
	}
	want := 0
	if target != (model.Principal{}) {
		want = 1
	}
	if admins != want {
		out = append(out, fmt.Sprintf("made %d administer checks, want %d", admins, want))
	}
	return out
}

// rcoCause is the retryable failure a row's stopped execution reports, so that its kind and permanence are what the
// stored reason must keep.
func rcoCause(t *testing.T) error {
	return errors.E(t.Context(), errors.CatResource, errors.TypeResourceExhausted, errors.New("rc: the executor ran out of memory"))
}

// TestRCOutcomeActual resolves and looks up transactions that only the catalog's actual admission, reservation and
// release methods wrote. A resolution that leaves an attempt unknown writes nothing; one that fences it acquires only
// lease IDs never proposed before and writes only the status and registry; the outcome it concludes, and its stored
// proof, must satisfy a restarted process's read-only resolution and both lookup modes alike.
func TestRCOutcomeActual(t *testing.T) {
	t.Parallel()

	type stage = func(*testing.T, *rcEnv, rcProcess, *rcoTx)
	reserve := func(t *testing.T, e *rcEnv, p rcProcess, x *rcoTx) { x.reserve(t, e, p) }
	writer := func(t *testing.T, e *rcEnv, p rcProcess, x *rcoTx) {
		x.reserve(t, e, p)
		x.pin(t, e, p)
	}
	then := func(stages ...stage) stage {
		return func(t *testing.T, e *rcEnv, p rcProcess, x *rcoTx) {
			for _, s := range stages {
				s(t, e, p, x)
			}
		}
	}
	// lapse moves true time well past the reservation's expiry and every lease its admission held.
	lapse := func(t *testing.T, e *rcEnv, _ rcProcess, x *rcoTx) {
		res := x.reservation(t, e)
		e.fb.clock.Advance(res.GetExpiresAt().AsTime().Sub(e.fb.clock.Now()) + 2*time.Minute)
	}
	// expiring moves true time exactly to the reservation's expiry, inside every server time interval that covers it.
	expiring := func(t *testing.T, e *rcEnv, _ rcProcess, x *rcoTx) {
		res := x.reservation(t, e)
		e.fb.clock.Advance(res.GetExpiresAt().AsTime().Sub(e.fb.clock.Now()))
	}
	releaseTicket := func(t *testing.T, _ *rcEnv, p rcProcess, x *rcoTx) {
		if err := p.s.ReleaseReservation(t.Context(), x.ticket); err != nil {
			t.Fatalf("ReleaseReservation: %v", err)
		}
	}
	release := func(t *testing.T, _ *rcEnv, p rcProcess, x *rcoTx) {
		if err := p.s.Release(t.Context(), catalog.ReleaseArgs{Registration: x.reg, Cause: rcoCause(t)}); err != nil {
			t.Fatalf("Release: %v", err)
		}
	}
	pinRead := func(t *testing.T, e *rcEnv, p rcProcess, x *rcoTx) { x.pin(t, e, p) }
	unknown := func(*rcoTx) model.TransactionID {
		d := sha256.Sum256([]byte(uuid.New().String()))
		return model.TransactionID(hex.EncodeToString(d[:]))
	}
	none := func(*rcoTx) model.TransactionResult { return rcoIndeterminate(model.ObjectRef{}) }
	uncommitted := func(kind errors.Type) func(*rcoTx) model.TransactionResult {
		return func(*rcoTx) model.TransactionResult { return rcoUncommitted(kind) }
	}
	pending := func(*rcoTx) model.ExecutionResult { return rcoPending() }
	published := func(kind errors.Type) func(*rcoTx) model.ExecutionResult {
		return func(*rcoTx) model.ExecutionResult { return rcoPublished(rcoUncommitted(kind)) }
	}
	const (
		admissionFailed = storage.AttemptOutcome_ATTEMPT_OUTCOME_ADMISSION_FAILED
		uncommittedOut  = storage.AttemptOutcome_ATTEMPT_OUTCOME_DEFINITIVELY_UNCOMMITTED
		readFailed      = storage.AttemptOutcome_ATTEMPT_OUTCOME_READ_FAILED
		nonterminal     = storage.AttemptOutcome_ATTEMPT_OUTCOME_UNSPECIFIED
	)

	tests := []struct {
		name string
		read bool
		// stage drives the transaction through the actual methods after Identify.
		stage stage
		// tx, when set, is the ID resolved instead of the transaction's.
		tx func(*rcoTx) model.TransactionID
		// want is ResolveTransaction's result; unset is the zero result.
		want     func(*rcoTx) model.TransactionResult
		wantErr  bool
		wantType errors.Type
		perm     rcPermanence
		// fence allows a resolution of a nonterminal attempt fresh-lease acquisitions, and writes allows the first
		// resolution the status and registry writes of a fence. noIO forbids any request.
		fence, writes, noIO bool
		// outcome is the attempt's stored outcome once the first resolution returns; nonterminal requires it not terminal.
		outcome storage.AttemptOutcome
		// lookup is the receipt state Lookup returns in both modes. With lookup unset, Lookup fails with lookupType
		// unless that is unset too, which skips Lookup.
		lookup     func(*rcoTx) model.ExecutionResult
		lookupType errors.Type
		lookupPerm rcPermanence
	}{
		{
			name: "Error: an identity without an attempt stays indeterminate",
			want: none, wantErr: true, wantType: errors.TypeIndeterminateCommit, perm: rcRetryable, lookup: pending,
		},
		{
			name: "Error: a live admitting reservation stays indeterminate", stage: reserve,
			want: none, wantErr: true, wantType: errors.TypeIndeterminateCommit, perm: rcRetryable, lookup: pending,
		},
		{
			name: "Error: a live writer without a capability stays indeterminate", stage: writer,
			want: none, wantErr: true, wantType: errors.TypeIndeterminateCommit, perm: rcRetryable, lookup: pending,
		},
		{
			name: "Error: a reservation at its expiry instant is neither live nor fenced", stage: then(reserve, expiring), fence: true,
			want: none, wantErr: true, wantType: errors.TypeIndeterminateCommit, perm: rcRetryable, lookup: pending,
		},
		{
			name: "Error: a writer whose reservation is at its expiry instant is neither live nor fenced", stage: then(writer, expiring),
			fence: true, want: none, wantErr: true, wantType: errors.TypeIndeterminateCommit, perm: rcRetryable, lookup: pending,
		},
		{
			name: "Success: a lapsed admitting reservation is fenced as a failed admission", stage: then(reserve, lapse),
			fence: true, writes: true, want: uncommitted(errors.TypeTemporaryUnavailable), outcome: admissionFailed,
			lookup: published(errors.TypeTemporaryUnavailable),
		},
		{
			name: "Success: a lapsed writer without a capability is fenced as definitively uncommitted", stage: then(writer, lapse),
			fence: true, writes: true, want: uncommitted(errors.TypeTemporaryUnavailable), outcome: uncommittedOut,
			lookup: published(errors.TypeTemporaryUnavailable),
		},
		{
			name: "Success: a released reservation resolves as its cancelled admission", stage: then(reserve, releaseTicket),
			want: uncommitted(errors.TypeCanceled), outcome: admissionFailed, lookup: published(errors.TypeCanceled),
		},
		{
			name: "Success: a writer whose reservation was released resolves as definitively uncommitted", stage: then(writer, releaseTicket),
			want: uncommitted(errors.TypeCanceled), outcome: uncommittedOut, lookup: published(errors.TypeCanceled),
		},
		{
			name: "Success: a writer released with a cause resolves with the cause it recorded", stage: then(writer, release),
			want: uncommitted(errors.TypeResourceExhausted), outcome: uncommittedOut, lookup: published(errors.TypeResourceExhausted),
		},
		{
			name: "Error: a live durable read is not resolved as a publication", read: true, stage: pinRead,
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent, lookup: pending,
		},
		{
			name: "Error: a released durable read returns the failure it recorded", read: true, stage: then(pinRead, release),
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent, outcome: readFailed,
			lookupType: errors.TypeResourceExhausted, lookupPerm: rcRetryable,
		},
		{
			name: "Error: an unknown transaction is not found", stage: reserve, tx: unknown,
			wantErr: true, wantType: errors.TypeNotFound, perm: rcAnyPermanence,
		},
		{
			name: "Error: an uppercase transaction ID is refused before any I/O", stage: reserve,
			tx: func(x *rcoTx) model.TransactionID {
				return model.TransactionID(strings.ToUpper(string(x.id.Transaction)))
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent, noIO: true,
		},
		{
			name: "Error: a truncated transaction ID is refused before any I/O", stage: reserve,
			tx:      func(x *rcoTx) model.TransactionID { return x.id.Transaction[:63] },
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent, noIO: true,
		},
		{
			name: "Error: a transaction ID naming another directory is refused before any I/O", stage: reserve,
			tx:      func(x *rcoTx) model.TransactionID { return "../" + x.id.Transaction[3:] },
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent, noIO: true,
		},
	}

	for _, test := range tests {
		ctx := t.Context()
		e := newRCEnv(t, rcOptions{})
		p := e.open()
		e.bootstrap(p)
		x := rcoIdentify(t, e, p, test.read)
		if test.stage != nil {
			test.stage(t, e, p, x)
		}
		tx := x.id.Transaction
		if test.tx != nil {
			tx = test.tx(x)
		}
		want := model.TransactionResult{}
		if test.want != nil {
			want = test.want(x)
		}
		statusRel := rtTxRel(x.id.Transaction, rcoStatus)
		before := [][]byte{rcoData(e, statusRel), rcoData(e, rcoLifetimes)}
		resolveIO := rcoIO{acquires: test.fence, none: test.noIO}
		if test.writes {
			resolveIO.puts = []string{statusRel, rcoLifetimes}
		}

		mark := len(e.fb.events())
		got, err := p.s.ResolveTransaction(ctx, tx)
		if msg := rcCheckErr(err, test.wantErr, test.wantType, test.perm); msg != "" {
			t.Errorf("TestRCOutcomeActual(%s): ResolveTransaction: %s", test.name, msg)
			continue
		}
		if got != want {
			t.Errorf("TestRCOutcomeActual(%s): ResolveTransaction: got %+v, want %+v", test.name, got, want)
		}
		for _, msg := range rcoAudit(e, rcoSent(e, mark), rcoLeases(e, mark), resolveIO) {
			t.Errorf("TestRCOutcomeActual(%s): ResolveTransaction %s", test.name, msg)
		}
		a := rcoAttemptOf(t, e, x.id.Transaction, x.n)
		switch terminal := a.GetPhase() == storage.AttemptPhase_ATTEMPT_PHASE_TERMINAL; {
		case test.outcome == nonterminal && terminal:
			t.Errorf("TestRCOutcomeActual(%s): attempt %d became terminal %v", test.name, x.n, a.GetOutcome())
		case test.outcome != nonterminal && (!terminal || a.GetOutcome() != test.outcome):
			t.Errorf("TestRCOutcomeActual(%s): attempt %d is %v/%v, want terminal %v", test.name, x.n, a.GetPhase(), a.GetOutcome(), test.outcome)
		}
		if !test.writes {
			for i, rel := range []string{statusRel, rcoLifetimes} {
				if !bytes.Equal(before[i], rcoData(e, rel)) {
					t.Errorf("TestRCOutcomeActual(%s): ResolveTransaction changed %s", test.name, rel)
				}
			}
		}

		// A restarted process concludes the same; a stored outcome is only read.
		q := e.open()
		againIO := rcoIO{acquires: test.fence && test.outcome == nonterminal, none: test.noIO}
		mark = len(e.fb.events())
		again, err := q.s.ResolveTransaction(ctx, tx)
		if msg := rcCheckErr(err, test.wantErr, test.wantType, test.perm); msg != "" {
			t.Errorf("TestRCOutcomeActual(%s): restarted ResolveTransaction: %s", test.name, msg)
		}
		if again != want {
			t.Errorf("TestRCOutcomeActual(%s): restarted ResolveTransaction: got %+v, want %+v", test.name, again, want)
		}
		for _, msg := range rcoAudit(e, rcoSent(e, mark), rcoLeases(e, mark), againIO) {
			t.Errorf("TestRCOutcomeActual(%s): restarted ResolveTransaction %s", test.name, msg)
		}

		if test.lookup != nil || test.lookupType != errors.TypeUnknown {
			var wantReceipt model.Receipt
			if test.lookup != nil {
				wantReceipt = model.Receipt{Transaction: x.id.Transaction, Attempt: x.n, Principal: x.principal, State: test.lookup(x)}
			}
			for _, only := range []bool{true, false} {
				calls, mark := len(e.access.calls()), len(e.fb.events())
				r, err := q.s.Lookup(ctx, catalog.LookupArgs{
					Credential: e.access.credential(x.principal), Key: x.cmd.Key(), OutcomeOnly: only,
				})
				if msg := rcCheckErr(err, test.lookup == nil, test.lookupType, test.lookupPerm); msg != "" {
					t.Errorf("TestRCOutcomeActual(%s): Lookup(OutcomeOnly=%t): %s", test.name, only, msg)
				}
				if msg := rcoReceiptDiff(r, wantReceipt); msg != "" {
					t.Errorf("TestRCOutcomeActual(%s): Lookup(OutcomeOnly=%t): %s", test.name, only, msg)
				}
				for _, msg := range rcoAudit(e, rcoSent(e, mark), rcoLeases(e, mark), againIO) {
					t.Errorf("TestRCOutcomeActual(%s): Lookup(OutcomeOnly=%t) %s", test.name, only, msg)
				}
				for _, msg := range rcoLookupAudit(e.access.calls()[calls:], x.principal, model.Principal{}, model.SnapshotID{}, false) {
					t.Errorf("TestRCOutcomeActual(%s): Lookup(OutcomeOnly=%t) %s", test.name, only, msg)
				}
			}
		}
		if msg := chCheckBound(e.control); msg != "" {
			t.Errorf("TestRCOutcomeActual(%s): %s", test.name, msg)
		}
		for _, line := range rcBodies(e) {
			t.Errorf("TestRCOutcomeActual(%s): %s", test.name, line)
		}
	}
}

// TestRCLookupNoData looks up a live publication attempt as its owner, as another principal and as an administrator,
// in both modes. A request that fails authentication, key validation or authorization, or that names a key its target
// never used, returns no receipt and never reads the owner's transaction; authorization is checked against the current
// snapshot before any transaction is read.
func TestRCLookupNoData(t *testing.T) {
	t.Parallel()

	// target values: the caller names nobody, the owner, or itself.
	const (
		nobody = iota
		owner
		itself
	)
	ownerKey := func(x *rcoTx) string { return x.cmd.Key() }
	allow := func(e *rcEnv, caller model.Principal) { e.access.policy.allow(caller, "administer") }
	tests := []struct {
		name string
		// other makes the caller a fresh principal other than the owner.
		other  bool
		target int
		key    func(*rcoTx) string
		forget bool
		// grant runs before each lookup.
		grant func(e *rcEnv, caller model.Principal)
		// pending is whether the lookup returns the owner's pending receipt instead of an error.
		pending  bool
		wantType errors.Type
		perm     rcPermanence
		// reads allows reads under transactions/ other than the owner's; owned allows reads of the owner's transaction.
		reads, owned bool
	}{
		{
			name: "Error: a forgotten credential reads no transaction", key: ownerKey, forget: true,
			wantType: errors.TypeUnauthenticated, perm: rcPermanent,
		},
		{
			name: "Error: an empty key reads no transaction", key: func(*rcoTx) string { return "" },
			wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			name: "Error: a key that is not valid UTF-8 reads no transaction", key: func(x *rcoTx) string { return x.cmd.Key() + "\xff" },
			wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			name: "Error: the owner's key in another principal's own namespace is not found", other: true, key: ownerKey,
			wantType: errors.TypeNotFound, perm: rcAnyPermanence, reads: true,
		},
		{
			name: "Error: a principal that may not administer the owner learns nothing", other: true, target: owner, key: ownerKey,
			wantType: errors.TypeUnauthorized, perm: rcPermanent,
		},
		{
			name: "Error: a revoked administrator learns nothing", other: true, target: owner, key: ownerKey,
			grant: func(e *rcEnv, caller model.Principal) {
				allow(e, caller)
				e.access.policy.revoke(caller)
			},
			wantType: errors.TypeUnauthorized, perm: rcPermanent,
		},
		{
			name: "Error: an unavailable administer policy stays retryable and reads nothing", other: true, target: owner, key: ownerKey,
			grant: func(e *rcEnv, caller model.Principal) {
				allow(e, caller)
				e.access.policy.unavailable(1)
			},
			wantType: errors.TypeTemporaryUnavailable, perm: rcRetryable,
		},
		{
			name: "Error: an administrator naming the owner with a key it never used finds nothing", other: true, target: owner,
			key: func(*rcoTx) string { return "rc-" + uuid.New().String() }, grant: allow,
			wantType: errors.TypeNotFound, perm: rcAnyPermanence, reads: true,
		},
		{
			name: "Success: an administrator sees the owner's live attempt as pending", other: true, target: owner, key: ownerKey,
			grant: allow, pending: true, reads: true, owned: true,
		},
		{
			name: "Success: an owner naming itself makes no administer check", target: itself, key: ownerKey,
			pending: true, reads: true, owned: true,
		},
	}

	for _, test := range tests {
		ctx := t.Context()
		e := newRCEnv(t, rcOptions{})
		p := e.open()
		view := e.bootstrap(p)
		x := rcoIdentify(t, e, p, false)
		x.reserve(t, e, p)
		caller := x.principal
		if test.other {
			caller = newTestPrincipal()
		}
		var target model.Principal
		switch test.target {
		case owner:
			target = x.principal
		case itself:
			target = caller
		}
		// Only a target other than the caller is checked, and only once the credential and key are valid.
		checked := target
		if target == caller || test.forget || test.wantType == errors.TypeInvalidArgument {
			checked = model.Principal{}
		}
		io := rcoIO{}
		switch {
		case !test.reads:
			io.hidden = []string{"transactions/"}
		case !test.owned:
			io.hidden = []string{rtTxRel(x.id.Transaction, "")}
		}
		var want model.Receipt
		if test.pending {
			want = model.Receipt{Transaction: x.id.Transaction, Attempt: x.n, Principal: x.principal, State: rcoPending()}
		}
		q := e.open()
		for _, only := range []bool{true, false} {
			if test.grant != nil {
				test.grant(e, caller)
			}
			cred := e.access.credential(caller)
			if test.forget {
				e.access.forget(cred)
			}
			calls, mark := len(e.access.calls()), len(e.fb.events())
			r, err := q.s.Lookup(ctx, catalog.LookupArgs{
				Credential: cred, Principal: target, Key: test.key(x), OutcomeOnly: only,
			})
			if msg := rcCheckErr(err, !test.pending, test.wantType, test.perm); msg != "" {
				t.Errorf("TestRCLookupNoData(%s): Lookup(OutcomeOnly=%t): %s", test.name, only, msg)
			}
			if msg := rcoReceiptDiff(r, want); msg != "" {
				t.Errorf("TestRCLookupNoData(%s): Lookup(OutcomeOnly=%t): %s", test.name, only, msg)
			}
			for _, msg := range rcoAudit(e, rcoSent(e, mark), rcoLeases(e, mark), io) {
				t.Errorf("TestRCLookupNoData(%s): Lookup(OutcomeOnly=%t) %s", test.name, only, msg)
			}
			for _, msg := range rcoLookupAudit(e.access.calls()[calls:], caller, checked, view.Snapshot.GetID(), test.forget) {
				t.Errorf("TestRCLookupNoData(%s): Lookup(OutcomeOnly=%t) %s", test.name, only, msg)
			}
		}
		for _, line := range rcBodies(e) {
			t.Errorf("TestRCLookupNoData(%s): %s", test.name, line)
		}
	}
}
