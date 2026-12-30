package catalog_test

// Runtime tests of catalog.New, Current, At and Identify against the fake Blob backend of fakeblob_test.go and the
// signed genesis fixture of genesisfixture_test.go. Every authorization signature is a genuine Ed25519 detached JWS
// that the independent testTrust verifier checks; every expected digest comes from the independent CPB1 oracle of
// persisted_gate_test.go, never from the catalog's own codec.

import (
	"bytes"
	"encoding/hex"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/gostdlib/base/concurrency/sync"
	"github.com/gostdlib/base/values/immutable"
	"github.com/gostdlib/base/values/sizes"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/element-of-surprise/iceflow/proto/admin"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// rtPermanence is what a row requires of an error's permanence.
type rtPermanence uint8

const (
	rtAnyPermanence rtPermanence = iota
	rtPermanent
	rtRetryable
)

// rtCheckErr compares err with a row's expectation as a caller across the service boundary classifies it.
func rtCheckErr(err error, wantErr bool, wantType errors.Type, perm rtPermanence) string {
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
	case perm == rtPermanent && !d.GetPermanent():
		return fmt.Sprintf("got a retryable error, want a permanent one: %v", err)
	case perm == rtRetryable && d.GetPermanent():
		return fmt.Sprintf("got a permanent error, want a retryable one: %v", err)
	}
	return ""
}

// rtSignatures adapts testTrust to catalog.SignatureVerifier. It rebuilds the detached compact JWS from the check and
// has testTrust verify it, so the runtime's signing input, header parse and signature bytes are all checked by the
// independent verifier. fail, when set, is returned instead, as an unavailable key service would.
type rtSignatures struct {
	trust *testTrust

	mu     sync.Mutex
	checks []catalog.SignatureCheck
	fail   error
}

func (v *rtSignatures) VerifySignature(ctx context.Context, c catalog.SignatureCheck) error {
	v.mu.Lock()
	v.checks = append(v.checks, c)
	fail := v.fail
	v.mu.Unlock()
	if fail != nil {
		return fail
	}
	header64, payload64, ok := strings.Cut(string(c.SigningInput), ".")
	if !ok || strings.Contains(payload64, ".") {
		return errors.ErrUnauthorized(ctx, errors.New("rt signatures: signing input is not header.payload"))
	}
	header, err := jwsDecode(header64)
	if err != nil {
		return errors.ErrUnauthorized(ctx, fmt.Errorf("rt signatures: protected header: %w", err))
	}
	alg, kid, err := jwsHeader(header)
	switch {
	case err != nil:
		return errors.ErrUnauthorized(ctx, fmt.Errorf("rt signatures: %w", err))
	case alg != c.Algorithm || kid != c.KeyID:
		return errors.ErrUnauthorized(ctx, fmt.Errorf("rt signatures: check names %q/%q, protected header %q/%q", c.Algorithm, c.KeyID, alg, kid))
	}
	payload, err := jwsDecode(payload64)
	if err != nil {
		return errors.ErrUnauthorized(ctx, fmt.Errorf("rt signatures: payload: %w", err))
	}
	return v.trust.verifyJWS(ctx, header64+".."+jwsBase64.EncodeToString(c.Signature), payload)
}

func (v *rtSignatures) calls() []catalog.SignatureCheck {
	v.mu.Lock()
	defer v.mu.Unlock()
	return slices.Clone(v.checks)
}

func (v *rtSignatures) setFail(err error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.fail = err
}

// rtAccess adapts testPolicy to catalog.AccessChecker. Authenticate maps a fresh bearer token to the principal it was
// minted for, and a forgotten or unknown token fails Unauthenticated; the checks ask testPolicy. It counts
// authentications and checks, never recording tokens.
type rtAccess struct {
	policy *testPolicy

	mu              sync.Mutex
	tokens          map[string]model.Principal
	authentications int
	checks          int
}

// credential mints a fresh credential that proves p.
func (a *rtAccess) credential(p model.Principal) auth.Credential {
	a.mu.Lock()
	defer a.mu.Unlock()
	token := uuid.New().String()
	a.tokens[token] = p
	return auth.Credential{Scheme: "Bearer", Token: token}
}

func (a *rtAccess) forget(c auth.Credential) {
	a.mu.Lock()
	defer a.mu.Unlock()
	delete(a.tokens, c.Token)
}

func (a *rtAccess) Authenticate(ctx context.Context, c auth.Credential) (model.Principal, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.authentications++
	p, ok := a.tokens[c.Token]
	if c.Scheme != "Bearer" || !ok {
		return model.Principal{}, errors.ErrUnauthenticated(ctx, errors.New("rt access: credential proves no principal"))
	}
	return p, nil
}

func (a *rtAccess) CheckRead(ctx context.Context, c catalog.ReadCheck) error {
	a.count()
	return a.policy.check(ctx, c.Principal, "read", c.Current.GetID())
}

func (a *rtAccess) CheckExecute(ctx context.Context, c catalog.ExecuteCheck) error {
	a.count()
	return a.policy.check(ctx, c.Principal, c.Command.Kind(), c.Current.GetID())
}

func (a *rtAccess) CheckAdminister(ctx context.Context, c catalog.AdministerCheck) error {
	a.count()
	return a.policy.check(ctx, c.Principal, "administer", c.Current.GetID())
}

func (a *rtAccess) count() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.checks++
}

func (a *rtAccess) calls() (authentications, checks int) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.authentications, a.checks
}

// rtRefusals is the publisher checker and closure resolver of operations that must consult neither: it records and
// refuses every call, so a missing provider can never become a success.
type rtRefusals struct {
	mu         sync.Mutex
	publishers int
	closures   int
}

func (r *rtRefusals) CheckPublisher(ctx context.Context, c catalog.PublisherCheck) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.publishers++
	return errors.ErrUnauthorized(ctx, fmt.Errorf("rt refusals: publisher check at stage %d is refused", c.Stage))
}

func (r *rtRefusals) Resolve(ctx context.Context, c catalog.ClosureArgs) (immutable.Slice[catalog.ClosureObject], error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.closures++
	return immutable.Slice[catalog.ClosureObject]{}, errors.E(ctx, errors.CatInternal, errors.TypeInternal,
		errors.New("rt refusals: closure resolution is refused"))
}

func (r *rtRefusals) calls() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.publishers + r.closures
}

// rtEnv is a fake Blob backend for one authorized genesis and the test providers of its catalog processes.
type rtEnv struct {
	t       *testing.T
	fb      *fakeBlob
	genesis *genesisFixture
	trust   *testTrust
	sigs    *rtSignatures
	access  *rtAccess
	refuse  *rtRefusals
	stores  int
	// control is the scope's shared control dispatcher; every process attaches to it.
	control *chDispatcher
	// transport, when set, wraps the transport of the next process that attaches.
	transport func(*fakeStore) blob.Store
}

// rtOptions shapes an rtEnv. The zero value is a one-member genesis signed by a trusted key in the default scope.
type rtOptions struct {
	genesis genesisOptions
	// untrusted signs the genesis with a key the deployment does not trust.
	untrusted bool
}

func newRTEnv(t *testing.T, opts rtOptions) *rtEnv {
	t.Helper()
	signer := newTestSigner(t)
	trusted := signer
	if opts.untrusted {
		trusted = newTestSigner(t)
	}
	trust := newTestTrust(trusted)
	// The fixture's observation is the manual clock's reading, which starts at fakeEpoch.
	g := newGenesisFixture(t, signer, fakeEpoch, opts.genesis)
	fb := newFakeBlob(t, g.Scope.Container, g.Scope.Prefix)
	scope := catalog.Scope{Account: g.Scope.Account, Container: g.Scope.Container, Prefix: g.Scope.Prefix}
	return &rtEnv{
		t: t, fb: fb, genesis: g, trust: trust, sigs: &rtSignatures{trust: trust},
		access: &rtAccess{policy: newTestPolicy(), tokens: map[string]model.Principal{}}, refuse: &rtRefusals{},
		control: newCHDispatcher(t, fb, chDefaultPolicy(scope, rtCapacity)),
	}
}

// rtCapacity is the scope's retained-control capacity. The fake dispatcher never releases a completion budget, so it
// funds many attempts' 64 MiB envelopes.
const rtCapacity = sizes.TiB

// rtClock is the test deployment's clock policy. It is a test assumption, not a production default.
var rtClock = catalog.ClockPolicy{MaxUncertainty: time.Second, MaxRateErrorPPM: 1000, MaxSampleAge: time.Minute}

// args returns complete, valid NewArgs attached to the scope's shared dispatcher.
func (e *rtEnv) args() catalog.NewArgs {
	return catalog.NewArgs{
		Scope:       catalog.Scope{Account: e.genesis.Scope.Account, Container: e.genesis.Scope.Container, Prefix: e.genesis.Scope.Prefix},
		Incarnation: uuid.New().String(),
		Dependencies: catalog.Dependencies{
			Signatures: e.sigs, Access: e.access, Publishers: e.refuse, Closure: e.refuse, Control: e.control,
		},
		Retention:            catalog.Retention{History: time.Hour, ResultPayload: time.Hour, OrphanGrace: time.Hour},
		Readers:              8,
		Writers:              8,
		PublicationQueue:     4,
		ResultRows:           1000,
		ResultBytes:          sizes.MiB,
		RetainedControlBytes: rtCapacity,
		ClockPolicy:          rtClock,
		PairedSection:        10 * time.Second,
		MaximumLifetime:      10 * time.Minute,
		PublicationWait:      5 * time.Second,
	}
}

// lastClient is the name of the fake client the latest process attached through the shared dispatcher.
func (e *rtEnv) lastClient() string {
	e.control.mu.Lock()
	defer e.control.mu.Unlock()
	return fmt.Sprintf("catalog-ch%d", e.control.clients)
}

// open returns a new catalog process with its own fake client, running on the manual clock. Its sleeps advance the
// manual clock instead of waiting.
func (e *rtEnv) open() *catalog.Store {
	e.t.Helper()
	e.stores++
	s, err := catalog.New(e.t.Context(), e.args())
	if err != nil {
		e.t.Fatalf("rtEnv.open: catalog.New: %v", err)
	}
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
			e.t.Errorf("rtEnv: closing a catalog process: %v", err)
		}
	})
	return s
}

func (e *rtEnv) seed(objects []genesisObject) map[string]blob.ETag {
	e.t.Helper()
	etags := map[string]blob.ETag{}
	for _, o := range objects {
		etags[o.Rel] = e.fb.seed(o.Rel, o.Raw)
	}
	return etags
}

// graph returns the coherent graph of the env's genesis, committed logically at the fixture's observation.
func (e *rtEnv) graph() genesisGraph {
	e.t.Helper()
	return e.genesis.initialized(e.t, e.genesis.Observed)
}

// sent returns the requests clients sent, in order.
func (e *rtEnv) sent() []fakeRequest {
	var out []fakeRequest
	for _, ev := range e.fb.journal(fakeSent, nil) {
		out = append(out, ev.Request)
	}
	return out
}

// rtOps counts sent requests by operation.
func rtOps(reqs []fakeRequest) map[fakeOp]int {
	ops := map[fakeOp]int{}
	for _, r := range reqs {
		ops[r.Op]++
	}
	return ops
}

// rtOnlyReads reports a sent request that is neither a Get nor a List.
func rtOnlyReads(reqs []fakeRequest) string {
	for _, r := range reqs {
		if r.Op != fakeGet && r.Op != fakeList {
			return fmt.Sprintf("got a %s of %q, want only reads", r.Op, r.Name)
		}
	}
	return ""
}

func rtWithout(objects []genesisObject, rels ...string) []genesisObject {
	return slices.DeleteFunc(slices.Clone(objects), func(o genesisObject) bool { return slices.Contains(rels, o.Rel) })
}

func rtReplace(objects []genesisObject, o genesisObject) []genesisObject {
	out := slices.Clone(objects)
	for i := range out {
		if out[i].Rel == o.Rel {
			out[i] = o
		}
	}
	return out
}

// rtResign attaches to the genesis authorization an authentic signature by its own signer over another body, then
// re-derives the generation record that references it: a cut-and-paste signature.
func rtResign(t *testing.T, g *genesisFixture) {
	t.Helper()
	other := proto.Clone(g.Auth.Body).(*storage.AuthorizationBody)
	other.Reason = "another authorization body"
	g.Auth.Signature = proto.String(g.Signer.sign(t, other))
	g.AuthObject = g.encode(t, g.AuthObject.Rel, g.Auth, false)
	g.Gen.Authorization = g.AuthObject.ref()
	g.GenObject = g.encode(t, "control/generations/"+g.Gen.Generation+"/<sha256>.pb", g.Gen, false)
}

// rtVerify is what a row requires of the runtime's signature checks.
type rtVerify uint8

const (
	// rtUnchecked requires that the verifier was never consulted.
	rtUnchecked rtVerify = iota
	// rtAccepted requires one check of the stored authorization, which the independent verifier accepted.
	rtAccepted
	// rtRefused requires one check of the stored authorization, which the independent verifier refused.
	rtRefused
	// rtUnanswered requires one check of the stored authorization, which the signature service failed to answer.
	rtUnanswered
)

// rtVerified checks the runtime's signature checks against want: every check must name the signer's algorithm and
// kid and carry, as its signing input, the protected header and the oracle's signing payload of the stored body.
func rtVerified(e *rtEnv, want rtVerify) string {
	checks := e.sigs.calls()
	vs := e.trust.verifications()
	if want == rtUnchecked {
		if len(checks) != 0 || len(vs) != 0 {
			return fmt.Sprintf("got %d signature checks and %d verifications, want none", len(checks), len(vs))
		}
		return ""
	}
	payload, err := semanticPayload("authorization", e.genesis.Auth.Body)
	if err != nil {
		return err.Error()
	}
	if len(checks) != 1 {
		return fmt.Sprintf("got %d signature checks, want 1", len(checks))
	}
	c := checks[0]
	if c.Algorithm != jwsAlg || c.KeyID != e.genesis.Signer.kid {
		return fmt.Sprintf("got signature check %s/%s, want %s/%s", c.Algorithm, c.KeyID, jwsAlg, e.genesis.Signer.kid)
	}
	header64, payload64, _ := strings.Cut(string(c.SigningInput), ".")
	if header64 != strings.SplitN(e.genesis.Auth.GetSignature(), ".", 2)[0] || payload64 != jwsBase64.EncodeToString(payload) {
		return "got a signing input other than the stored protected header and the oracle's payload of the stored body"
	}
	switch {
	case want == rtUnanswered && len(vs) != 0:
		return fmt.Sprintf("got %d verifications, want none from an unavailable signature service", len(vs))
	case want == rtUnanswered:
		return ""
	case len(vs) != 1:
		return fmt.Sprintf("got %d verifications, want 1", len(vs))
	case !bytes.Equal(vs[0].Payload, payload):
		return "got a verification of another payload, want the oracle's payload of the stored body"
	case want == rtAccepted && vs[0].Err != nil:
		return fmt.Sprintf("got verification error %v, want acceptance", vs[0].Err)
	case want == rtRefused && vs[0].Err == nil:
		return "got an accepted verification, want a refusal"
	}
	return ""
}

func TestRuntimeNew(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		mutate  func(*catalog.NewArgs)
		wantErr bool
	}{
		{name: "Success: every field", mutate: func(*catalog.NewArgs) {}},
		{name: "Error: no control dispatcher", mutate: func(a *catalog.NewArgs) { a.Dependencies.Control = nil }, wantErr: true},
		{name: "Error: no signature verifier", mutate: func(a *catalog.NewArgs) { a.Dependencies.Signatures = nil }, wantErr: true},
		{name: "Error: no access checker", mutate: func(a *catalog.NewArgs) { a.Dependencies.Access = nil }, wantErr: true},
		{name: "Error: no publisher checker", mutate: func(a *catalog.NewArgs) { a.Dependencies.Publishers = nil }, wantErr: true},
		{name: "Error: no closure resolver", mutate: func(a *catalog.NewArgs) { a.Dependencies.Closure = nil }, wantErr: true},
		{name: "Error: typed nil dispatcher", mutate: func(a *catalog.NewArgs) { a.Dependencies.Control = (*chDispatcher)(nil) }, wantErr: true},
		{name: "Error: typed nil verifier", mutate: func(a *catalog.NewArgs) { a.Dependencies.Signatures = (*rtSignatures)(nil) }, wantErr: true},
		{name: "Error: typed nil access", mutate: func(a *catalog.NewArgs) { a.Dependencies.Access = (*rtAccess)(nil) }, wantErr: true},
		{name: "Error: typed nil publisher", mutate: func(a *catalog.NewArgs) { a.Dependencies.Publishers = (*rtRefusals)(nil) }, wantErr: true},
		{name: "Error: typed nil closure", mutate: func(a *catalog.NewArgs) { a.Dependencies.Closure = (*rtRefusals)(nil) }, wantErr: true},
		{name: "Error: noncanonical incarnation", mutate: func(a *catalog.NewArgs) { a.Incarnation = strings.ToUpper(a.Incarnation) }, wantErr: true},
		{name: "Error: nil incarnation", mutate: func(a *catalog.NewArgs) { a.Incarnation = uuid.Nil().String() }, wantErr: true},
		{name: "Error: invalid account", mutate: func(a *catalog.NewArgs) { a.Scope.Account = "Iceflow_Test" }, wantErr: true},
		{name: "Error: no history retention", mutate: func(a *catalog.NewArgs) { a.Retention.History = 0 }, wantErr: true},
		{name: "Error: paired section does not fit the gate lease", mutate: func(a *catalog.NewArgs) { a.PairedSection = 15 * time.Second }, wantErr: true},
		{name: "Error: paired section outlasts the rate-adjusted gate lease", mutate: func(a *catalog.NewArgs) { a.PairedSection = 14990 * time.Millisecond }, wantErr: true},
		{name: "Error: no clock policy", mutate: func(a *catalog.NewArgs) { a.ClockPolicy = catalog.ClockPolicy{} }, wantErr: true},
		{name: "Error: rate error of a whole clock", mutate: func(a *catalog.NewArgs) { a.ClockPolicy.MaxRateErrorPPM = 1_000_000 }, wantErr: true},
		{name: "Error: maximum lifetime within the expiry uncertainty", mutate: func(a *catalog.NewArgs) { a.MaximumLifetime = 2 * time.Second }, wantErr: true},
	}

	for _, test := range tests {
		e := newRTEnv(t, rtOptions{})
		e.seed(e.graph().Objects)
		args := e.args()
		test.mutate(&args)

		s, err := catalog.New(t.Context(), args)
		if msg := rtCheckErr(err, test.wantErr, errors.TypeInvalidArgument, rtPermanent); msg != "" {
			t.Errorf("TestRuntimeNew(%s): %s", test.name, msg)
			continue
		}
		if got := e.sent(); len(got) != 0 {
			t.Errorf("TestRuntimeNew(%s): got %d requests, want New to perform no I/O", test.name, len(got))
		}
		if err != nil {
			continue
		}
		if err := s.Close(t.Context()); err != nil {
			t.Errorf("TestRuntimeNew(%s): Close: got err == %v, want err == nil", test.name, err)
		}
	}
}

// TestRuntimeCanceledConstruction requires a pre-canceled startup to return no reader and acquire no attachment.
func TestRuntimeCanceledConstruction(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	e := newRTEnv(t, rtOptions{})
	args := e.args()
	args.Dependencies.Control = storeIdentityDispatch(func(catalog.ControlAttachArgs) (catalog.ControlClient, error) {
		t.Fatal("canceled construction attempted attachment")
		return nil, nil
	})
	for _, a := range []catalog.NewArgs{args, {}} {
		if store, err := catalog.New(ctx, a); store != nil || err != ctx.Err() {
			t.Fatalf("canceled catalog construction returned %v, %v", store, err)
		}
	}
	if reader, err := catalog.NewMetadata(ctx, catalog.MetadataArgs{}); reader != nil || err != ctx.Err() {
		t.Fatalf("canceled metadata construction returned %v, %v", reader, err)
	}
}

// TestRuntimeEmptyAttachment refuses a dispatcher's apparent success that contains no usable control client.
func TestRuntimeEmptyAttachment(t *testing.T) {
	t.Parallel()
	e := newRTEnv(t, rtOptions{})
	args := e.args()
	args.Dependencies.Control = storeIdentityDispatch(func(catalog.ControlAttachArgs) (catalog.ControlClient, error) {
		return (*chClient)(nil), nil
	})
	s, err := catalog.New(t.Context(), args)
	if s != nil || fakeTypeOf(err) != errors.TypeInternal || len(e.sent()) != 0 {
		t.Fatal("broken attachment must not publish a store or start I/O", s, err)
	}
}

func TestRuntimeCurrent(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		opts rtOptions
		// state returns the objects to seed; nil seeds the coherent initialized graph.
		state func(t *testing.T, e *rtEnv, gr genesisGraph) []genesisObject
		// prepare runs after seeding: it arms faults, damages objects at rest, revokes keys or moves the clock.
		prepare  func(t *testing.T, e *rtEnv, gr genesisGraph)
		wantErr  bool
		wantType errors.Type
		perm     rtPermanence
		verify   rtVerify
	}{
		{name: "Success: initialized genesis graph", verify: rtAccepted},
		{
			name:    "Success: bodies that report EOF after their last bytes",
			prepare: func(t *testing.T, e *rtEnv, gr genesisGraph) { e.fb.setEOFShape(fakeEOFAfterData) },
			verify:  rtAccepted,
		},
		{
			name: "Success: an activated generation outlives its authorization's expiry",
			prepare: func(t *testing.T, e *rtEnv, gr genesisGraph) {
				e.fb.clock.Advance(2 * time.Hour)
			},
			verify: rtAccepted,
		},
		{
			name:     "Error: an empty container is not bootstrapped",
			state:    func(t *testing.T, e *rtEnv, gr genesisGraph) []genesisObject { return nil },
			wantErr:  true,
			wantType: errors.TypeNotFound,
		},
		{
			name:     "Error: genesis inputs alone are not bootstrapped",
			state:    func(t *testing.T, e *rtEnv, gr genesisGraph) []genesisObject { return e.genesis.inputs() },
			wantErr:  true,
			wantType: errors.TypeNotFound,
		},
		{
			name:     "Error: authorization signed by an untrusted key",
			opts:     rtOptions{untrusted: true},
			wantErr:  true,
			wantType: errors.TypeCorruptMetadata,
			perm:     rtPermanent,
			verify:   rtRefused,
		},
		{
			name:     "Error: authorization signed by a revoked key",
			prepare:  func(t *testing.T, e *rtEnv, gr genesisGraph) { e.trust.revoke(e.genesis.Signer.kid) },
			wantErr:  true,
			wantType: errors.TypeCorruptMetadata,
			perm:     rtPermanent,
			verify:   rtRefused,
		},
		{
			name:     "Error: unsigned authorization",
			opts:     rtOptions{genesis: genesisOptions{Unsigned: true}},
			wantErr:  true,
			wantType: errors.TypeCorruptMetadata,
			perm:     rtPermanent,
		},
		{
			name: "Error: authentic signature over another body",
			state: func(t *testing.T, e *rtEnv, gr genesisGraph) []genesisObject {
				rtResign(t, e.genesis)
				return e.graph().Objects
			},
			wantErr:  true,
			wantType: errors.TypeCorruptMetadata,
			perm:     rtPermanent,
			verify:   rtRefused,
		},
		{
			name: "Error: authentic authorization for another account",
			opts: rtOptions{genesis: genesisOptions{Fault: func(m proto.Message) {
				if b, ok := m.(*storage.AuthorizationBody); ok {
					b.Catalog.Account = "otheraccount"
				}
			}}},
			wantErr:  true,
			wantType: errors.TypeCorruptMetadata,
			perm:     rtPermanent,
		},
		{
			name: "Error: authentic authorization for another member set",
			opts: rtOptions{genesis: genesisOptions{Fault: func(m proto.Message) {
				if b, ok := m.(*storage.AuthorizationBody); ok {
					b.MemberSetSha256 = sha([]byte("another member set"))
				}
			}}},
			wantErr:  true,
			wantType: errors.TypeCorruptMetadata,
			perm:     rtPermanent,
		},
		{
			name: "Error: genesis receipt validates a nonempty catalog",
			opts: rtOptions{genesis: genesisOptions{Fault: func(m proto.Message) {
				if r, ok := m.(*storage.GenesisValidationRecord); ok {
					r.FinalTableStateSha256 = sha([]byte("a nonempty table state"))
				}
			}}},
			wantErr:  true,
			wantType: errors.TypeCorruptMetadata,
			perm:     rtPermanent,
			verify:   rtAccepted,
		},
		{
			name: "Error: current pointer names other snapshot bytes",
			state: func(t *testing.T, e *rtEnv, gr genesisGraph) []genesisObject {
				ptr := proto.Clone(gr.Pointer.Msg).(*storage.CurrentRecord)
				ptr.GetGenesis().SnapshotSha256 = sha([]byte("other snapshot bytes"))
				return rtReplace(gr.Objects, e.genesis.encode(t, gr.Pointer.Rel, ptr, true))
			},
			wantErr:  true,
			wantType: errors.TypeCorruptMetadata,
			perm:     rtPermanent,
		},
		{
			name: "Error: missing genesis receipt",
			state: func(t *testing.T, e *rtEnv, gr genesisGraph) []genesisObject {
				return rtWithout(gr.Objects, gr.Receipt.Rel)
			},
			wantErr:  true,
			wantType: errors.TypeCorruptMetadata,
			perm:     rtPermanent,
			verify:   rtAccepted,
		},
		{
			name: "Error: missing authorization",
			state: func(t *testing.T, e *rtEnv, gr genesisGraph) []genesisObject {
				return rtWithout(gr.Objects, e.genesis.AuthObject.Rel)
			},
			wantErr:  true,
			wantType: errors.TypeCorruptMetadata,
			perm:     rtPermanent,
		},
		{
			name: "Error: generation record damaged at rest",
			prepare: func(t *testing.T, e *rtEnv, gr genesisGraph) {
				raw := slices.Clone(e.genesis.GenObject.Raw)
				raw[len(raw)-1] ^= 0x01
				e.fb.corrupt(e.genesis.GenObject.Rel, raw)
			},
			wantErr:  true,
			wantType: errors.TypeObjectUnavailable,
			perm:     rtPermanent,
		},
		{
			name: "Error: current pointer body ends short",
			prepare: func(t *testing.T, e *rtEnv, gr genesisGraph) {
				e.fb.arm(fakeFault{Match: e.fb.on(fakeGet, gr.Pointer.Rel), Body: fakeBodyShort, BodyAt: 3})
			},
			wantErr:  true,
			wantType: errors.TypeObjectUnavailable,
			perm:     rtRetryable,
		},
		{
			name: "Error: snapshot body connection reset",
			prepare: func(t *testing.T, e *rtEnv, gr genesisGraph) {
				e.fb.arm(fakeFault{Match: e.fb.on(fakeGet, gr.Snapshot.Rel), Body: fakeBodyReset, BodyAt: 1})
			},
			wantErr:  true,
			wantType: errors.TypeTemporaryUnavailable,
			perm:     rtRetryable,
		},
		{
			name: "Error: no connection for the pointer read",
			prepare: func(t *testing.T, e *rtEnv, gr genesisGraph) {
				e.fb.arm(fakeFault{Match: e.fb.on(fakeGet, gr.Pointer.Rel), Unsent: fakeNoConnection})
			},
			wantErr:  true,
			wantType: errors.TypeTemporaryUnavailable,
			perm:     rtRetryable,
		},
		{
			name: "Error: signature service unavailable",
			prepare: func(t *testing.T, e *rtEnv, gr genesisGraph) {
				e.sigs.setFail(errors.E(t.Context(), errors.CatResource, errors.TypeTemporaryUnavailable,
					errors.New("rt signatures: key service unavailable")))
			},
			wantErr:  true,
			wantType: errors.TypeTemporaryUnavailable,
			perm:     rtRetryable,
			verify:   rtUnanswered,
		},
	}

	for _, test := range tests {
		e := newRTEnv(t, test.opts)
		gr := e.graph()
		objects := gr.Objects
		if test.state != nil {
			objects = test.state(t, e, gr)
			gr = e.graph()
		}
		etags := e.seed(objects)
		if test.prepare != nil {
			test.prepare(t, e, gr)
		}
		s := e.open()

		v, err := s.Current(t.Context())
		if msg := rtCheckErr(err, test.wantErr, test.wantType, test.perm); msg != "" {
			t.Errorf("TestRuntimeCurrent(%s): %s", test.name, msg)
			continue
		}
		if msg := rtOnlyReads(e.sent()); msg != "" || rtOps(e.sent())[fakeList] != 0 {
			t.Errorf("TestRuntimeCurrent(%s): %s; Current must only Get", test.name, msg)
		}
		if authentications, checks := e.access.calls(); authentications != 0 || checks != 0 || e.refuse.calls() != 0 {
			t.Errorf("TestRuntimeCurrent(%s): got %d authentications, %d access checks and %d publisher or closure calls, want none", test.name, authentications, checks, e.refuse.calls())
		}
		if msg := rtVerified(e, test.verify); msg != "" {
			t.Errorf("TestRuntimeCurrent(%s): %s", test.name, msg)
		}
		if err != nil {
			continue
		}

		switch {
		case v.Snapshot.GetID().String() != gr.SnapshotID || v.Pointer.SnapshotID.String() != gr.SnapshotID:
			t.Errorf("TestRuntimeCurrent(%s): got snapshot %s/%s, want %s", test.name, v.Snapshot.GetID(), v.Pointer.SnapshotID, gr.SnapshotID)
		case v.ETag != etags[gr.Pointer.Rel]:
			t.Errorf("TestRuntimeCurrent(%s): got ETag %s, want the pointer's %s", test.name, v.ETag, etags[gr.Pointer.Rel])
		case hex.EncodeToString(v.Pointer.Snapshot.Digest[:]) != gr.Snapshot.Sha256 || v.Pointer.Snapshot.Location != gr.Snapshot.Location:
			t.Errorf("TestRuntimeCurrent(%s): got snapshot ref %s, want %s at %s", test.name, v.Pointer.Snapshot.Location, gr.Snapshot.Sha256, gr.Snapshot.Location)
		case v.Pointer.GenerationProof.Location != e.genesis.GenObject.Location || hex.EncodeToString(v.Pointer.GenerationProof.Digest[:]) != e.genesis.GenObject.Sha256:
			t.Errorf("TestRuntimeCurrent(%s): got generation proof %s, want %s", test.name, v.Pointer.GenerationProof.Location, e.genesis.GenObject.Location)
		case v.Snapshot.GetSequence() != 0 || v.Snapshot.GetGeneration().String() != e.genesis.Gen.Generation:
			t.Errorf("TestRuntimeCurrent(%s): got sequence %d of generation %s, want 0 of %s", test.name, v.Snapshot.GetSequence(), v.Snapshot.GetGeneration(), e.genesis.Gen.Generation)
		}
		for _, b := range e.fb.bodyStates() {
			if b.Read != b.Size || !b.Verified {
				t.Errorf("TestRuntimeCurrent(%s): got %d of %d bytes of %s read (verified %t), want whole verified reads", test.name, b.Read, b.Size, b.Name, b.Verified)
			}
		}
	}
}

func TestRuntimeAt(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		unbootstrapped bool
		// id returns the snapshot ID to read.
		id       func(gr genesisGraph) model.SnapshotID
		wantErr  bool
		wantType errors.Type
		perm     rtPermanence
		// wantIO is false when the call must fail before any request.
		wantIO bool
	}{
		{
			name:   "Success: the genesis snapshot",
			id:     func(gr genesisGraph) model.SnapshotID { return modelID(t, model.ParseSnapshotID, gr.SnapshotID) },
			wantIO: true,
		},
		{
			name:     "Error: a snapshot outside the ancestry",
			id:       func(gr genesisGraph) model.SnapshotID { return model.SnapshotID(uuid.New()) },
			wantErr:  true,
			wantType: errors.TypeNotFound,
			perm:     rtPermanent,
			wantIO:   true,
		},
		{
			name:     "Error: the nil snapshot ID",
			id:       func(gr genesisGraph) model.SnapshotID { return model.SnapshotID{} },
			wantErr:  true,
			wantType: errors.TypeInvalidArgument,
			perm:     rtPermanent,
		},
		{
			name:           "Error: an unbootstrapped catalog",
			unbootstrapped: true,
			id:             func(gr genesisGraph) model.SnapshotID { return modelID(t, model.ParseSnapshotID, gr.SnapshotID) },
			wantErr:        true,
			wantType:       errors.TypeNotFound,
			wantIO:         true,
		},
	}

	for _, test := range tests {
		e := newRTEnv(t, rtOptions{})
		gr := e.graph()
		if test.unbootstrapped {
			e.seed(e.genesis.inputs())
		} else {
			e.seed(gr.Objects)
		}
		s := e.open()

		snap, err := s.At(t.Context(), test.id(gr))
		if msg := rtCheckErr(err, test.wantErr, test.wantType, test.perm); msg != "" {
			t.Errorf("TestRuntimeAt(%s): %s", test.name, msg)
			continue
		}
		sent := e.sent()
		switch {
		case !test.wantIO && len(sent) != 0:
			t.Errorf("TestRuntimeAt(%s): got %d requests, want none", test.name, len(sent))
		case rtOnlyReads(sent) != "" || rtOps(sent)[fakeList] != 0:
			t.Errorf("TestRuntimeAt(%s): got requests %v, want only Gets", test.name, rtOps(sent))
		}
		if err == nil && snap.GetID().String() != gr.SnapshotID {
			t.Errorf("TestRuntimeAt(%s): got snapshot %s, want %s", test.name, snap.GetID(), gr.SnapshotID)
		}
	}
}

// rtCredential selects the credential an Identify call presents.
type rtCredential uint8

const (
	// rtOwnCredential proves the command's principal.
	rtOwnCredential rtCredential = iota
	// rtOtherCredential proves another principal.
	rtOtherCredential
	// rtForgottenCredential was minted for the principal and then forgotten by the access checker.
	rtForgottenCredential
)

// rtDrain freezes a DrainMember command of node under key for principal.
func rtDrain(t *testing.T, principal model.Principal, key, node string, requested time.Time) model.FrozenCommand {
	t.Helper()
	cmd, err := model.FreezeDrainMember(t.Context(), principal, &admin.DrainMemberRequest{
		Identity: &admin.ControlIdentity{IdempotencyKey: key, Deadline: timestamppb.New(requested)},
		NodeId:   node,
	})
	if err != nil {
		t.Fatalf("rtDrain: %v", err)
	}
	return cmd
}

// rtTransaction returns the oracle's transaction ID and request digest of cmd in scope.
func rtTransaction(t *testing.T, scope *storage.Scope, cmd model.FrozenCommand) (model.TransactionID, string) {
	t.Helper()
	p := cmd.Principal()
	tx := fixtureHash(t, "transaction_identity", &storage.TransactionIdentityPreimage{
		FormatVersion: 1, Catalog: scope, Principal: testPBPrincipal(p), IdempotencyKey: cmd.Key(),
	})
	normalized, err := cpb1(cmd.Normalized().ProtoReflect())
	if err != nil {
		t.Fatalf("rtTransaction: %v", err)
	}
	digest := fixtureHash(t, "request", &storage.RequestPreimage{FormatVersion: 1, RequestKind: cmd.Kind(), NormalizedRequest: normalized})
	return model.TransactionID(tx), digest
}

func TestRuntimeIdentify(t *testing.T) {
	t.Parallel()

	const (
		identity = "identity.pb"
		status   = "status.pb"
	)
	tests := []struct {
		name           string
		opts           rtOptions
		unbootstrapped bool
		// prior identifies a DrainMember of prior under the same principal and key first, one second earlier; ""
		// identifies nothing first. The prior command keeps the call's requested deadline unless priorRequested moves
		// it, so a prior "node-a" is the same command and any other prior is a semantic change.
		prior          string
		priorRequested time.Duration
		// admitted is the admitted deadline's offset from the manual clock; zero is one minute.
		admitted time.Duration
		// requested is the requested deadline's offset from the manual clock; zero is two minutes.
		requested  time.Duration
		credential rtCredential
		// faults arms faults on the call's requests; rel names an object of its transaction.
		faults func(e *rtEnv, rel func(string) string)
		// wantPuts is the number of Puts the call sends.
		wantPuts int
		wantErr  bool
		wantType errors.Type
		perm     rtPermanence
		// leaves is set when a failed call leaves an applied, unresolved identity record.
		leaves bool
		// untrusted is set when the call must fail on the catalog's state before it observes capacity or writes.
		untrusted    bool
		wantExisting bool
	}{
		{name: "Success: a new identity", wantPuts: 2},
		{
			name:  "Success: a repeated command returns the existing identity and its admitted deadline",
			prior: "node-a", admitted: 30 * time.Second, wantPuts: 2, wantExisting: true,
		},
		{
			// The retry's whole-second admitted deadline encodes shorter than the stored record's, whose answer to the
			// rejected create is lost: the fresh read must still compare the stored identity.
			name:  "Success: a repeated command whose rejected identity write is answered by a lost response",
			prior: "node-a", admitted: 30*time.Second - 250*time.Millisecond, wantPuts: 2, wantExisting: true,
			faults: func(e *rtEnv, rel func(string) string) {
				e.fb.arm(fakeFault{Match: e.fb.on(fakePut, rel(identity)), Reply: fakeLost})
			},
		},
		{
			name: "Success: identity write applied with its answer lost attaches to the stored identity",
			faults: func(e *rtEnv, rel func(string) string) {
				e.fb.arm(fakeFault{Match: e.fb.on(fakePut, rel(identity)), Reply: fakeLost})
			},
			wantPuts: 2, wantExisting: true,
		},
		{
			name: "Success: identity write lost before the backend applied it is resent once",
			faults: func(e *rtEnv, rel func(string) string) {
				e.fb.arm(fakeFault{Match: e.fb.on(fakePut, rel(identity)), Reply: fakeDropped})
			},
			wantPuts: 3,
		},
		{
			name: "Success: identity write applied but answered 412 attaches to the stored identity",
			faults: func(e *rtEnv, rel func(string) string) {
				e.fb.arm(fakeFault{Match: e.fb.on(fakePut, rel(identity)), Reply: fakeRejected})
			},
			wantPuts: 2, wantExisting: true,
		},
		{
			name: "Success: status write applied with its answer lost",
			faults: func(e *rtEnv, rel func(string) string) {
				e.fb.arm(fakeFault{Match: e.fb.on(fakePut, rel(status)), Reply: fakeLost})
			},
			wantPuts: 2,
		},
		{
			name: "Error: identity write lost unapplied twice stays unresolved",
			faults: func(e *rtEnv, rel func(string) string) {
				e.fb.arm(fakeFault{Match: e.fb.on(fakePut, rel(identity)), Reply: fakeDropped})
				e.fb.arm(fakeFault{Match: e.fb.on(fakePut, rel(identity)), Reply: fakeDropped})
			},
			wantPuts: 2,
			wantErr:  true,
			wantType: errors.TypeIndeterminateCommit,
		},
		{
			name:       "Error: credential proves another principal",
			credential: rtOtherCredential,
			wantErr:    true,
			wantType:   errors.TypeUnauthorized,
			perm:       rtPermanent,
		},
		{
			name:       "Error: forgotten credential",
			credential: rtForgottenCredential,
			wantErr:    true,
			wantType:   errors.TypeUnauthenticated,
			perm:       rtPermanent,
		},
		{
			name:     "Error: admitted deadline has passed",
			admitted: -time.Second,
			wantErr:  true,
			wantType: errors.TypeDeadlineExceeded,
			perm:     rtPermanent,
		},
		{
			name:      "Error: admitted deadline after the requested deadline",
			admitted:  3 * time.Minute,
			requested: 2 * time.Minute,
			wantErr:   true,
			wantType:  errors.TypeInvalidArgument,
			perm:      rtPermanent,
		},
		{
			name:     "Error: the same key for another command",
			prior:    "node-b",
			wantPuts: 1,
			wantErr:  true,
			wantType: errors.TypeIdempotencyMismatch,
			perm:     rtPermanent,
		},
		{
			name:  "Error: the same key for another command whose rejected identity write is answered by a lost response",
			prior: "node-b", admitted: 30*time.Second - 250*time.Millisecond,
			faults: func(e *rtEnv, rel func(string) string) {
				e.fb.arm(fakeFault{Match: e.fb.on(fakePut, rel(identity)), Reply: fakeLost})
			},
			wantPuts: 1,
			wantErr:  true,
			wantType: errors.TypeIdempotencyMismatch,
			perm:     rtPermanent,
		},
		{
			name:           "Error: the same key with another requested deadline",
			prior:          "node-a",
			priorRequested: time.Minute,
			wantPuts:       1,
			wantErr:        true,
			wantType:       errors.TypeIdempotencyMismatch,
			perm:           rtPermanent,
		},
		{
			name: "Error: identity write applied with its answer and the reconciling read lost stays retryable",
			faults: func(e *rtEnv, rel func(string) string) {
				e.fb.arm(fakeFault{Match: e.fb.on(fakePut, rel(identity)), Reply: fakeLost})
				e.fb.arm(fakeFault{Match: e.fb.on(fakeGet, rel(identity)), Unsent: fakeNoConnection})
			},
			wantPuts: 1,
			wantErr:  true,
			perm:     rtRetryable,
			leaves:   true,
		},
		{
			name: "Error: retained capacity cannot be observed",
			faults: func(e *rtEnv, rel func(string) string) {
				e.fb.arm(fakeFault{Match: func(r fakeRequest) bool { return r.Op == fakeList }, Unsent: fakeNoConnection})
			},
			wantErr:  true,
			wantType: errors.TypeTemporaryUnavailable,
			perm:     rtRetryable,
		},
		{
			// New documents that an unbootstrapped catalog rejects everything but Bootstrap.
			name:           "Error: an unbootstrapped catalog",
			unbootstrapped: true,
			untrusted:      true,
			wantErr:        true,
			wantType:       errors.TypeNotFound,
		},
		{
			name:      "Error: a catalog whose current view does not authenticate",
			opts:      rtOptions{untrusted: true},
			untrusted: true,
			wantErr:   true,
			wantType:  errors.TypeCorruptMetadata,
			perm:      rtPermanent,
		},
	}

	for _, test := range tests {
		e := newRTEnv(t, test.opts)
		if test.unbootstrapped {
			e.seed(e.genesis.inputs())
		} else {
			e.seed(e.graph().Objects)
		}
		s := e.open()
		principal := newTestPrincipal()
		key := "rt-" + uuid.New().String()
		requested := e.fb.clock.Now().Add(cmpDuration(test.requested, 2*time.Minute))

		var prior catalog.Identity
		if test.prior != "" {
			cmd := rtDrain(t, principal, key, test.prior, requested.Add(test.priorRequested))
			var err error
			prior, err = s.Identify(t.Context(), catalog.IdentityArgs{
				Command: cmd, Credential: e.access.credential(principal), Deadline: e.fb.clock.Now().Add(time.Minute),
			})
			if err != nil {
				t.Errorf("TestRuntimeIdentify(%s): prior Identify: got err == %v, want err == nil", test.name, err)
				continue
			}
			e.fb.clock.Advance(time.Second)
		}

		cmd := rtDrain(t, principal, key, "node-a", requested)
		tx, digest := rtTransaction(t, e.genesis.Scope, cmd)
		rel := func(name string) string { return "transactions/" + string(tx) + "/" + name }
		if test.faults != nil {
			test.faults(e, rel)
		}
		var cred auth.Credential
		switch test.credential {
		case rtOwnCredential:
			cred = e.access.credential(principal)
		case rtOtherCredential:
			cred = e.access.credential(newTestPrincipal())
		case rtForgottenCredential:
			cred = e.access.credential(principal)
			e.access.forget(cred)
		}
		before := len(e.sent())
		authenticated, _ := e.access.calls()
		now := e.fb.clock.Now()
		admitted := now.Add(cmpDuration(test.admitted, time.Minute))
		priorIdentity, priorExists := e.fb.object(rel(identity))

		id, err := s.Identify(t.Context(), catalog.IdentityArgs{Command: cmd, Credential: cred, Deadline: admitted})
		if msg := rtCheckErr(err, test.wantErr, test.wantType, test.perm); msg != "" {
			t.Errorf("TestRuntimeIdentify(%s): %s", test.name, msg)
			continue
		}
		sent := e.sent()[before:]
		if got := rtOps(sent)[fakePut]; got != test.wantPuts {
			t.Errorf("TestRuntimeIdentify(%s): got %d Puts, want %d: %v", test.name, got, test.wantPuts, sent)
		}
		if msg := rtOnlyReads(sent); test.untrusted && (msg != "" || rtOps(sent)[fakeList] != 0) {
			t.Errorf("TestRuntimeIdentify(%s): got requests %v, want only the Gets that read the catalog's state", test.name, rtOps(sent))
		}
		for _, r := range e.sent() {
			if r.Op == fakePut && bytes.Contains(r.body, []byte(cred.Token)) {
				t.Errorf("TestRuntimeIdentify(%s): a Put of %s holds the credential", test.name, r.Name)
			}
			if r.Op == fakePut && (r.Lease != blob.LeaseID(uuid.Nil()) || !r.IfNoneMatch) {
				t.Errorf("TestRuntimeIdentify(%s): got a Put of %s with lease %v and If-None-Match %t, want an unleased create", test.name, r.Name, r.Lease, r.IfNoneMatch)
			}
		}
		if _, checks := e.access.calls(); checks != 0 || e.refuse.calls() != 0 {
			t.Errorf("TestRuntimeIdentify(%s): got %d access checks and %d publisher or closure calls, want none", test.name, checks, e.refuse.calls())
		}
		got, exists := e.fb.object(rel(identity))
		if err != nil {
			switch {
			case priorExists && (!exists || got.ETag != priorIdentity.ETag):
				t.Errorf("TestRuntimeIdentify(%s): the prior identity changed", test.name)
			case !priorExists && exists && !test.leaves:
				t.Errorf("TestRuntimeIdentify(%s): got an identity record after a failed Identify, want none", test.name)
			case !priorExists && !exists && test.leaves:
				t.Errorf("TestRuntimeIdentify(%s): got no identity record, want the applied one", test.name)
			}
			continue
		}
		if got, _ := e.access.calls(); got != authenticated+1 {
			t.Errorf("TestRuntimeIdentify(%s): Identify authenticated %d times, want once", test.name, got-authenticated)
		}

		wantAdmitted := admitted
		// Without a prior identity, an attached one is this call's own unanswered write, holding its admitted deadline.
		if test.wantExisting && test.prior != "" {
			wantAdmitted = prior.Deadline
		}
		switch {
		case id.Transaction != tx || hex.EncodeToString(id.Digest[:]) != digest:
			t.Errorf("TestRuntimeIdentify(%s): got transaction %s digest %x, want the oracle's %s %s", test.name, id.Transaction, id.Digest, tx, digest)
		case id.Existing != test.wantExisting:
			t.Errorf("TestRuntimeIdentify(%s): got Existing %t, want %t", test.name, id.Existing, test.wantExisting)
		case !id.Deadline.Equal(wantAdmitted):
			t.Errorf("TestRuntimeIdentify(%s): got admitted deadline %s, want %s", test.name, id.Deadline, wantAdmitted)
		case id.Kind != model.KindDrainMember || id.Mode != model.ModePublication || id.Attempt != 0:
			t.Errorf("TestRuntimeIdentify(%s): got kind %s mode %v attempt %d, want %s publication without attempt", test.name, id.Kind, id.Mode, id.Attempt, model.KindDrainMember)
		case !exists:
			t.Errorf("TestRuntimeIdentify(%s): got no identity record", test.name)
			continue
		case id.Record.Location != e.fb.location(rel(identity)) || id.Record.Digest != got.Digest || id.Record.Size != int64(len(got.Data)):
			t.Errorf("TestRuntimeIdentify(%s): got record ref %s, want the stored identity", test.name, id.Record.Location)
		}

		record := &storage.IdentityRecord{}
		if err := proto.Unmarshal(got.Data, record); err != nil {
			t.Errorf("TestRuntimeIdentify(%s): stored identity: %v", test.name, err)
			continue
		}
		switch {
		case record.GetTransactionId() != string(tx) || !proto.Equal(record.GetCatalog(), e.genesis.Scope):
			t.Errorf("TestRuntimeIdentify(%s): stored identity binds %s in %v, want %s in %v", test.name, record.GetTransactionId(), record.GetCatalog(), tx, e.genesis.Scope)
		case !proto.Equal(record.GetPrincipal(), testPBPrincipal(principal)) || record.GetIdempotencyKey() != key:
			t.Errorf("TestRuntimeIdentify(%s): stored identity binds another principal or key", test.name)
		case record.GetRequestKind() != model.KindDrainMember || record.GetRequestDigest() != digest:
			t.Errorf("TestRuntimeIdentify(%s): stored identity binds request %s %s, want %s %s", test.name, record.GetRequestKind(), record.GetRequestDigest(), model.KindDrainMember, digest)
		case !record.GetRequestedDeadline().AsTime().Equal(requested) || !record.GetAdmittedDeadline().AsTime().Equal(wantAdmitted):
			t.Errorf("TestRuntimeIdentify(%s): stored deadlines %s/%s, want %s/%s", test.name, record.GetRequestedDeadline().AsTime(), record.GetAdmittedDeadline().AsTime(), requested, wantAdmitted)
		}
		st, ok := e.fb.object(rel(status))
		statusRecord := &storage.StatusRecord{}
		switch {
		case !ok:
			t.Errorf("TestRuntimeIdentify(%s): got no status record", test.name)
		case proto.Unmarshal(st.Data, statusRecord) != nil:
			t.Errorf("TestRuntimeIdentify(%s): stored status does not decode", test.name)
		case statusRecord.GetTransactionId() != string(tx) || statusRecord.GetRequestDigest() != digest || len(statusRecord.GetAttempts()) != 0 || statusRecord.ActiveAttempt != nil:
			t.Errorf("TestRuntimeIdentify(%s): got status %v, want an initial status of %s", test.name, statusRecord, tx)
		}
	}
}

func cmpDuration(d, def time.Duration) time.Duration {
	if d == 0 {
		return def
	}
	return d
}
