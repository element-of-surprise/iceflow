package catalog_test

// Support for runtime tests of the native catalog. An rcEnv is one authorized genesis and its table closure on the
// fake Blob backend of fakeblob_test.go, one shared stateful control dispatcher of controlfake_test.go, and policy
// providers that genuinely decide: signatures are Ed25519 JWS verified by testTrust, access and publisher authority
// come from testPolicy grants a test can deny or revoke, and closures are walked from the objects' own bytes. Every
// provider records what it was asked, including the view it decided against; none has a permissive fallback.

import (
	"cmp"
	"crypto/sha256"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/gostdlib/base/concurrency/sync"
	"github.com/gostdlib/base/values/immutable"
	"github.com/gostdlib/base/values/sizes"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/element-of-surprise/iceflow/proto/admin"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

const (
	// rcEnvelope is the completion budget the catalog reserves for each attempt it admits and every attempt's
	// beginning envelope: int64(maxRecordBytes), the 64 MiB record bound.
	rcEnvelope = 64 * sizes.MiB
	// rcWriters is an env's Writers limit and the default number of attempt envelopes its capacity funds at once.
	rcWriters = 8
)

// rcClock is the test deployment's clock policy, a test assumption rather than a production default. Every field is
// chosen. The fake server's Dates are truncated from the same clock its leases and conditions use, so any
// ServerTimeError bound holds; a nonzero one keeps its term in every calibrated interval, [D-ServerTimeError,
// D+1s+serverMax(rtt)+ServerTimeError]. Validation requires 2*ServerTimeError < 2*MaxUncertainty-1s, and a sample is
// unusable once serverMax(rtt) exceeds 2*MaxUncertainty-1s-2*ServerTimeError: 500ms here, a local rtt just under it.
var rcClock = catalog.ClockPolicy{
	MaxUncertainty: time.Second, ServerTimeError: 250 * time.Millisecond, MaxRateErrorPPM: 1000, MaxSampleAge: time.Minute,
}

// rcPermanence is what a row requires of an error's permanence.
type rcPermanence uint8

const (
	rcAnyPermanence rcPermanence = iota
	rcPermanent
	rcRetryable
)

// rcCheckErr compares err with a row's expectation as a caller across the service boundary classifies it.
func rcCheckErr(err error, wantErr bool, wantType errors.Type, perm rcPermanence) string {
	switch {
	case err == nil && wantErr:
		return "got err == nil, want err != nil"
	case err != nil && !wantErr:
		return fmt.Sprintf("got err == %v, want err == nil", err)
	case err == nil:
		return ""
	}
	d := errors.Details(err)
	if got := errors.Type(d.GetKind()); wantType != errors.TypeUnknown && got != wantType {
		return fmt.Sprintf("got error type %v, want %v: %v", got, wantType, err)
	}
	switch {
	case perm == rcPermanent && !d.GetPermanent():
		return fmt.Sprintf("got a retryable error, want a permanent one: %v", err)
	case perm == rcRetryable && d.GetPermanent():
		return fmt.Sprintf("got a permanent error, want a retryable one: %v", err)
	}
	return ""
}

// rcSignatures adapts testTrust to catalog.SignatureVerifier. It rebuilds the detached compact JWS from the check and
// has testTrust verify it, so the runtime's signing input, header parse and signature bytes are all checked by the
// independent verifier. fail, when set, is returned instead, as an unavailable key service would.
type rcSignatures struct {
	trust *testTrust

	mu     sync.Mutex
	checks []catalog.SignatureCheck
	fail   error
}

func (v *rcSignatures) VerifySignature(ctx context.Context, c catalog.SignatureCheck) error {
	v.mu.Lock()
	v.checks = append(v.checks, c)
	fail := v.fail
	v.mu.Unlock()
	if fail != nil {
		return fail
	}
	header64, payload64, ok := strings.Cut(string(c.SigningInput), ".")
	if !ok || strings.Contains(payload64, ".") {
		return errors.ErrUnauthorized(ctx, errors.New("rc signatures: signing input is not header.payload"))
	}
	header, err := jwsDecode(header64)
	if err != nil {
		return errors.ErrUnauthorized(ctx, fmt.Errorf("rc signatures: protected header: %w", err))
	}
	alg, kid, err := jwsHeader(header)
	switch {
	case err != nil:
		return errors.ErrUnauthorized(ctx, fmt.Errorf("rc signatures: %w", err))
	case alg != c.Algorithm || kid != c.KeyID:
		return errors.ErrUnauthorized(ctx, fmt.Errorf("rc signatures: check names %q/%q, protected header %q/%q", c.Algorithm, c.KeyID, alg, kid))
	}
	payload, err := jwsDecode(payload64)
	if err != nil {
		return errors.ErrUnauthorized(ctx, fmt.Errorf("rc signatures: payload: %w", err))
	}
	return v.trust.verifyJWS(ctx, header64+".."+jwsBase64.EncodeToString(c.Signature), payload)
}

func (v *rcSignatures) calls() []catalog.SignatureCheck {
	v.mu.Lock()
	defer v.mu.Unlock()
	return slices.Clone(v.checks)
}

func (v *rcSignatures) setFail(err error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.fail = err
}

// rcAccessCall is one call an rcAccess answered. Current is the catalog snapshot a check was decided against.
type rcAccessCall struct {
	// Op is "authenticate", "read", "execute" or "administer".
	Op string
	// Principal is the principal an authentication proved, or the principal a check decided for.
	Principal model.Principal
	Target    model.Principal
	Sources   []model.TableID
	Command   model.FrozenCommand
	Current   model.ImCatalogSnapshot
	Err       error
}

// rcAccess adapts testPolicy to catalog.AccessChecker. Authenticate maps a fresh bearer token to the principal it was
// minted for, and a forgotten or unknown token fails Unauthenticated. CheckRead asks policy for "read", CheckExecute
// for the command's kind and CheckAdminister for "administer", each against the check's current snapshot. Once use
// installs a real checker, that checker makes every later decision instead, and authenticates through tokens. It
// records authentications with their proven principals and decisions, never tokens.
type rcAccess struct {
	policy *testPolicy

	mu     sync.Mutex
	tokens map[string]model.Principal
	real   catalog.AccessChecker
	log    []rcAccessCall
}

// rcTokens authenticates an rcAccess's minted tokens for a real checker.
type rcTokens struct{ a *rcAccess }

func (t rcTokens) Authenticate(ctx context.Context, c auth.Credential) (model.Principal, error) {
	return t.a.token(ctx, c)
}

// use makes checker decide every later call; checker authenticates through rcTokens{a}.
func (a *rcAccess) use(checker catalog.AccessChecker) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.real = checker
}

func (a *rcAccess) checker() catalog.AccessChecker {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.real
}

// token returns the principal of a fresh minted bearer token.
func (a *rcAccess) token(ctx context.Context, c auth.Credential) (model.Principal, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if p, ok := a.tokens[c.Token]; ok && c.Scheme == "Bearer" {
		return p, nil
	}
	return model.Principal{}, errors.ErrUnauthenticated(ctx, errors.New("rc access: credential proves no principal"))
}

// credential mints a fresh credential that proves p.
func (a *rcAccess) credential(p model.Principal) auth.Credential {
	a.mu.Lock()
	defer a.mu.Unlock()
	token := uuid.New().String()
	a.tokens[token] = p
	return auth.Credential{Scheme: "Bearer", Token: token}
}

func (a *rcAccess) forget(c auth.Credential) {
	a.mu.Lock()
	defer a.mu.Unlock()
	delete(a.tokens, c.Token)
}

func (a *rcAccess) Authenticate(ctx context.Context, c auth.Credential) (model.Principal, error) {
	var p model.Principal
	var err error
	if real := a.checker(); real != nil {
		p, err = real.Authenticate(ctx, c)
	} else {
		p, err = a.token(ctx, c)
	}
	a.record(rcAccessCall{Op: "authenticate", Principal: p, Err: err})
	return p, err
}

func (a *rcAccess) CheckRead(ctx context.Context, c catalog.ReadCheck) error {
	var err error
	if real := a.checker(); real != nil {
		err = real.CheckRead(ctx, c)
	} else {
		err = a.policy.check(ctx, c.Principal, "read", c.Current.GetID())
	}
	a.record(rcAccessCall{Op: "read", Principal: c.Principal, Sources: c.Sources.Copy(), Current: c.Current, Err: err})
	return err
}

func (a *rcAccess) CheckExecute(ctx context.Context, c catalog.ExecuteCheck) error {
	var err error
	if real := a.checker(); real != nil {
		err = real.CheckExecute(ctx, c)
	} else {
		err = a.policy.check(ctx, c.Principal, c.Command.Kind(), c.Current.GetID())
	}
	a.record(rcAccessCall{Op: "execute", Principal: c.Principal, Command: c.Command, Current: c.Current, Err: err})
	return err
}

func (a *rcAccess) CheckAdminister(ctx context.Context, c catalog.AdministerCheck) error {
	var err error
	if real := a.checker(); real != nil {
		err = real.CheckAdminister(ctx, c)
	} else {
		err = a.policy.check(ctx, c.Principal, "administer", c.Current.GetID())
	}
	a.record(rcAccessCall{Op: "administer", Principal: c.Principal, Target: c.Target, Current: c.Current, Err: err})
	return err
}

func (a *rcAccess) record(c rcAccessCall) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.log = append(a.log, c)
}

// calls returns every call so far, in order.
func (a *rcAccess) calls() []rcAccessCall {
	a.mu.Lock()
	defer a.mu.Unlock()
	return slices.Clone(a.log)
}

// rcStages are the publisher stages an attached process is granted by default.
var rcStages = []string{
	rcStage(catalog.StageAdmission), rcStage(catalog.StagePublication), rcStage(catalog.StageActivation),
}

// rcStage is the testPolicy method of a publisher stage. An unknown stage has a method no grant names.
func rcStage(s catalog.PublisherStage) string {
	switch s {
	case catalog.StageAdmission:
		return "publisher/admission"
	case catalog.StagePublication:
		return "publisher/publication"
	case catalog.StageActivation:
		return "publisher/activation"
	}
	return fmt.Sprintf("publisher/unknown-%d", s)
}

// rcPublishers is the deployment's publisher policy. A catalog process publishes as the principal its incarnation
// names, so a test can deny or revoke one process's publisher authority and keep its successor's; a check naming an
// incarnation nothing attached is refused.
type rcPublishers struct {
	policy *testPolicy
	tenant string

	mu  sync.Mutex
	log []catalog.PublisherCheck
}

// process returns the principal of the process with incarnation.
func (p *rcPublishers) process(incarnation string) model.Principal {
	return model.Principal{Provider: "iceflow-process", TenantID: p.tenant, SubjectID: incarnation}
}

func (p *rcPublishers) CheckPublisher(ctx context.Context, c catalog.PublisherCheck) error {
	p.mu.Lock()
	p.log = append(p.log, c)
	p.mu.Unlock()
	return p.policy.check(ctx, p.process(c.Incarnation), rcStage(c.Stage), c.Current.Snapshot.GetID())
}

// checks returns every publisher check so far, in order.
func (p *rcPublishers) checks() []catalog.PublisherCheck {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.log)
}

// rcRoles maps a testClosure object kind to its closure role.
var rcRoles = map[string]catalog.ObjectRole{
	"data":           catalog.RoleData,
	"metadata":       catalog.RoleIcebergMetadata,
	"manifest":       catalog.RoleIcebergManifest,
	"manifest-list":  catalog.RoleIcebergManifestList,
	"index-manifest": catalog.RoleIndexManifest,
	"index-run":      catalog.RoleIndexRun,
}

// rcClosure adapts testClosure to catalog.ClosureResolver. It resolves each requested table from the metadata the
// snapshot binds it to and returns the union of their complete closures, sorted by location, each object with its
// exact size and role. A table the snapshot does not have is refused; a missing or changed object fails the whole
// closure rather than shortening it. fail, when set, is returned instead.
type rcClosure struct {
	objects *testClosure

	mu   sync.Mutex
	log  []catalog.ClosureArgs
	fail error
}

func (r *rcClosure) Resolve(ctx context.Context, a catalog.ClosureArgs) (immutable.Slice[catalog.ClosureObject], error) {
	r.mu.Lock()
	r.log = append(r.log, a)
	fail := r.fail
	r.mu.Unlock()
	if fail != nil {
		return immutable.Slice[catalog.ClosureObject]{}, fail
	}
	found := map[string]catalog.ClosureObject{}
	for _, id := range a.Tables.All() {
		var root model.ObjectRef
		ok := false
		for _, t := range a.Snapshot.GetTables().All() {
			if t.GetID() == id {
				root, ok = t.GetMetadata(), true
				break
			}
		}
		if !ok {
			return immutable.Slice[catalog.ClosureObject]{}, errors.ErrInvalidArgument(ctx,
				fmt.Errorf("rc closure: table %s is not in snapshot %s", id, a.Snapshot.GetID()))
		}
		refs, err := r.objects.resolve(ctx, root)
		if err != nil {
			return immutable.Slice[catalog.ClosureObject]{}, err
		}
		for _, ref := range refs {
			o, err := r.role(ctx, ref)
			if err != nil {
				return immutable.Slice[catalog.ClosureObject]{}, err
			}
			if prev, dup := found[ref.Location]; dup && prev != o {
				return immutable.Slice[catalog.ClosureObject]{}, errors.E(ctx, errors.CatCatalog, errors.TypeCorruptMetadata,
					fmt.Errorf("rc closure: %s resolves differently from two tables", ref.Location))
			}
			found[ref.Location] = o
		}
	}
	out := make([]catalog.ClosureObject, 0, len(found))
	for _, o := range found {
		out = append(out, o)
	}
	slices.SortFunc(out, func(a, b catalog.ClosureObject) int { return cmp.Compare(a.Ref.Location, b.Ref.Location) })
	return immutable.NewSlice(out), nil
}

// role classifies a resolved object by the kind its stored bytes declare. The object must still be the one resolved.
func (r *rcClosure) role(ctx context.Context, ref model.ObjectRef) (catalog.ClosureObject, error) {
	r.objects.mu.Lock()
	o, ok := r.objects.objects[ref.Location]
	r.objects.mu.Unlock()
	switch {
	case !ok:
		return catalog.ClosureObject{}, errors.E(ctx, errors.CatStorage, errors.TypeObjectUnavailable,
			fmt.Errorf("rc closure: %s does not exist", ref.Location))
	case sha256.Sum256(o.Raw) != ref.Digest:
		return catalog.ClosureObject{}, errors.E(ctx, errors.CatCatalog, errors.TypeCorruptMetadata,
			fmt.Errorf("rc closure: %s changed while it was resolved", ref.Location))
	}
	kind, _, err := closureDeps(o.Raw)
	role, known := rcRoles[kind]
	if err != nil || !known {
		return catalog.ClosureObject{}, errors.E(ctx, errors.CatCatalog, errors.TypeCorruptMetadata,
			fmt.Errorf("rc closure: %s has no known object kind", ref.Location))
	}
	return catalog.ClosureObject{Ref: ref, Role: role}, nil
}

// calls returns every resolution asked for so far, in order.
func (r *rcClosure) calls() []catalog.ClosureArgs {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.log)
}

func (r *rcClosure) setFail(err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.fail = err
}

// rcEnv is one scope's fake Blob backend, its shared control dispatcher and the providers of its catalog processes.
type rcEnv struct {
	t       *testing.T
	fb      *fakeBlob
	scope   catalog.Scope
	genesis *genesisFixture
	trust   *testTrust
	sigs    *rcSignatures
	access  *rcAccess
	pubs    *rcPublishers
	closure *rcClosure
	// tables are the bindings of the table closure seeded under the scope.
	tables closureTables
	// control is the scope's one dispatcher: every process of the env, restarts included, attaches through it.
	control  *chDispatcher
	capacity int64
	// resultBytes bounds a new store's retained results independently of the query schema.
	resultBytes int64
}

// rcOptions shapes an rcEnv. The zero value is a one-member genesis signed by a trusted key in the default scope.
type rcOptions struct {
	genesis genesisOptions
	// epoch overrides the default manual time when a caller also enforces the registration's local wall deadline.
	epoch time.Time
	// untrusted signs the genesis with a key the deployment does not trust.
	untrusted bool
	// attempts is how many attempt envelopes the scope's capacity funds at once; zero is rcWriters.
	attempts int
}

// newRCEnv seeds the genesis authorization and generation and every table closure object, then binds the scope's
// dispatcher. Seeding precedes the dispatcher's first Refresh, so its first cut observes all of it. The scope's
// retained-control capacity funds opts.attempts concurrent attempt envelopes, the anchor pools and one more envelope of
// headroom for retained growth; it is not sized to absorb envelopes that are never released.
func newRCEnv(t *testing.T, opts rcOptions) *rcEnv {
	t.Helper()
	signer := newTestSigner(t)
	trusted := signer
	if opts.untrusted {
		trusted = newTestSigner(t)
	}
	trust := newTestTrust(trusted)
	epoch := opts.epoch
	if epoch.IsZero() {
		epoch = fakeEpoch
	}
	g := newGenesisFixture(t, signer, epoch, opts.genesis)
	fb := newFakeBlob(t, g.Scope.Container, g.Scope.Prefix)
	fb.clock.now = epoch
	objects, tables := newTestClosure(t, g.Scope)
	for _, o := range g.inputs() {
		fb.seed(o.Rel, o.Raw)
	}
	for _, o := range objects.all() {
		fb.seed(o.Rel, o.Raw)
	}
	scope := catalog.Scope{Account: g.Scope.Account, Container: g.Scope.Container, Prefix: g.Scope.Prefix}
	policy := chDefaultPolicy(scope, 0)
	var anchors int64
	for _, pool := range policy.Anchors {
		anchors += pool
	}
	policy.Capacity = int64(cmp.Or(opts.attempts, rcWriters)+1)*rcEnvelope + anchors
	return &rcEnv{
		t: t, fb: fb, scope: scope, genesis: g, trust: trust, sigs: &rcSignatures{trust: trust},
		access:  &rcAccess{policy: newTestPolicy(), tokens: map[string]model.Principal{}},
		pubs:    &rcPublishers{policy: newTestPolicy(), tenant: uuid.New().String()},
		closure: &rcClosure{objects: objects}, tables: tables,
		control: newCHDispatcher(t, fb, policy), capacity: policy.Capacity, resultBytes: sizes.MiB,
	}
}

// args returns complete, valid NewArgs of a process with incarnation and the fixture's current result byte limit.
func (e *rcEnv) args(incarnation string) catalog.NewArgs {
	return catalog.NewArgs{
		Scope: e.scope, Incarnation: incarnation,
		Dependencies: catalog.Dependencies{
			Signatures: e.sigs, Access: e.access, Publishers: e.pubs, Closure: e.closure, Control: e.control,
		},
		Retention:            catalog.Retention{History: time.Hour, ResultPayload: time.Hour, OrphanGrace: time.Hour},
		Readers:              8,
		Writers:              rcWriters,
		PublicationQueue:     4,
		ResultRows:           1000,
		ResultBytes:          e.resultBytes,
		RetainedControlBytes: e.capacity,
		ClockPolicy:          rcClock,
		PairedSection:        10 * time.Second,
		MaximumLifetime:      10 * time.Minute,
		PublicationWait:      5 * time.Second,
	}
}

// rcProcess is one catalog process attached through its env's dispatcher.
type rcProcess struct {
	s           *catalog.Store
	incarnation string
	// client is the name of the fake Blob client the dispatcher attached it with.
	client string
}

// open starts a catalog process with a fresh incarnation, as a restart does.
func (e *rcEnv) open() rcProcess {
	e.t.Helper()
	p, err := e.attach(uuid.New().String())
	if err != nil {
		e.t.Fatalf("rcEnv.open: %v", err)
	}
	return p
}

// attach starts a catalog process with incarnation, whose publisher principal is first granted every stage. Its sleeps
// advance the manual clock instead of waiting, and its cleanup waits at most fakeGuard for its calls.
func (e *rcEnv) attach(incarnation string) (rcProcess, error) {
	e.t.Helper()
	return e.attachContext(e.t.Context(), incarnation)
}

// attachContext attaches as for attach, using ctx for construction and its telemetry provider.
func (e *rcEnv) attachContext(ctx context.Context, incarnation string) (rcProcess, error) {
	e.t.Helper()
	e.pubs.policy.allow(e.pubs.process(incarnation), rcStages...)
	s, err := catalog.New(ctx, e.args(incarnation))
	if err != nil {
		return rcProcess{}, err
	}
	e.control.mu.Lock()
	client := fmt.Sprintf("catalog-ch%d", e.control.clients)
	e.control.mu.Unlock()
	s.SetTestClock(e.fb.clock.Now, func(ctx context.Context, d time.Duration) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		e.fb.clock.Advance(d)
		return nil
	})
	e.t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), fakeGuard)
		defer cancel()
		if err := s.Close(ctx); err != nil {
			e.t.Errorf("rcEnv: closing catalog process %s: %v", client, err)
		}
	})
	return rcProcess{s: s, incarnation: incarnation, client: client}, nil
}

// bootstrap initializes the catalog through p from the env's genesis with a fresh snapshot ID.
func (e *rcEnv) bootstrap(p rcProcess) catalog.View {
	e.t.Helper()
	v, err := p.s.Bootstrap(e.t.Context(), catalog.GenesisArgs{
		Authorization: rcRef(e.t, e.genesis.AuthObject), Generation: rcRef(e.t, e.genesis.GenObject),
		Snapshot: model.SnapshotID(uuid.New()),
	})
	if err != nil {
		e.t.Fatalf("rcEnv.bootstrap: %v", err)
	}
	return v
}

// rcRef returns the runtime reference of a fixture object.
func rcRef(t *testing.T, o genesisObject) model.ObjectRef {
	t.Helper()
	ref := model.ObjectRef{Location: o.Location, Digest: sha256.Sum256(o.Raw), Size: int64(len(o.Raw))}
	if fmt.Sprintf("%x", ref.Digest[:]) != o.Sha256 {
		t.Fatalf("rcRef(%s): fixture digest %s is not its bytes' SHA-256", o.Rel, o.Sha256)
	}
	return ref
}

// rcDrain freezes a DrainMember command of node under a fresh key for principal, requested at requested.
func rcDrain(t *testing.T, principal model.Principal, node string, requested time.Time) model.FrozenCommand {
	t.Helper()
	cmd, err := model.FreezeDrainMember(t.Context(), principal, &admin.DrainMemberRequest{
		Identity: &admin.ControlIdentity{IdempotencyKey: "rc-" + uuid.New().String(), Deadline: timestamppb.New(requested)},
		NodeId:   node,
	})
	if err != nil {
		t.Fatalf("rcDrain: %v", err)
	}
	return cmd
}

// rcBodies reports every Blob body a catalog process read without a body error but did not read to its verified end
// and close.
func rcBodies(e *rcEnv) []string {
	var out []string
	for _, b := range e.fb.bodyStates() {
		if strings.HasPrefix(b.Client, "catalog-") && b.Err == nil && (!b.EOF || !b.Verified || !b.Closed) {
			out = append(out, fmt.Sprintf("%s read %d of %d bytes of %s without verifying its end and closing it", b.Client, b.Read, b.Size, b.Name))
		}
	}
	return out
}
