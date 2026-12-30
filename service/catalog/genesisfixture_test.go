package catalog_test

// This file is secure test data for catalog runtime tests. It is test support, not a runtime acceptance test: its
// own checks prove only that the fixtures are coherent and that the test providers verify and refuse as documented.
//
//   - testSigner signs an AuthorizationBody with an ephemeral Ed25519 key as a detached compact JWS whose protected
//     header holds only alg and kid. The signed payload is ASCII "iceflow/authorization/1", one NUL byte and the CPB1
//     encoding of the body, computed by the independent test oracle semanticPayload, not by production code.
//   - testTrust is a trusted key policy and a real Ed25519 verifier. It fails closed when nil or empty.
//   - genesisFixture is a signed genesis authorization and its generation for one canonical scope with fresh UUIDs.
//     Its inputs are the only objects an operator writes before Bootstrap; initialized extends them to the complete
//     graph a successful Bootstrap leaves. Every reference carries the SHA-256 of the exact bytes stored at its
//     location. checkGenesisStore checks such a graph wherever it came from, including an actual Bootstrap.
//   - testPolicy is principal/method expectations with explicit denial and revocation; it records every decision and
//     the snapshot each was made against. It can also be unavailable, failing retryably without deciding.
//   - testClosure is a hash-linked object graph from table metadata to every transitive dependency. Resolving a
//     missing or corrupt object is an error, never an empty or partial success.
//
// Physical times come from the test's manual clock observation, never from a logical committed_at.

import (
	"bytes"
	"cmp"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
	"uuid"

	"github.com/gostdlib/base/concurrency/sync"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

const (
	// jwsAlg is the RFC 8037 Ed25519 algorithm, the only one a testSigner uses.
	jwsAlg = "EdDSA"
	// genesisMaxMembers keeps replica IDs single-digit, so their decimal set keys also sort numerically.
	genesisMaxMembers = 5
	// closureLimit is the default bound of one closure walk.
	closureLimit = 64
	// closureHeader starts every closure test object, followed by "<kind> <unique nonce>" so that no two objects
	// share bytes; each following line is "<sha256> <size> <location>".
	closureHeader = "iceflow-test-object/1 "
)

// jwsBase64 is RFC 7515 base64url without padding, rejecting nonzero trailing bits.
var jwsBase64 = base64.RawURLEncoding.Strict()

// testSigner is an ephemeral Ed25519 authorization signer.
type testSigner struct {
	kid string
	key ed25519.PrivateKey
	pub ed25519.PublicKey
}

func newTestSigner(t *testing.T) *testSigner {
	t.Helper()
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return &testSigner{kid: uuid.New().String(), key: key, pub: pub}
}

// header returns the only protected header a signer emits.
func (s *testSigner) header() []byte {
	header, err := json.Marshal(struct {
		Alg string `json:"alg"`
		Kid string `json:"kid"`
	}{jwsAlg, s.kid})
	if err != nil {
		panic(err)
	}
	return header
}

// signRaw returns a detached compact JWS over payload under the given protected header bytes, so a check can sign a
// malformed header with a genuine key.
func (s *testSigner) signRaw(header, payload []byte) string {
	protected := jwsBase64.EncodeToString(header)
	sig := ed25519.Sign(s.key, []byte(protected+"."+jwsBase64.EncodeToString(payload)))
	return protected + ".." + jwsBase64.EncodeToString(sig)
}

// sign returns the detached compact JWS of body.
func (s *testSigner) sign(t *testing.T, body *storage.AuthorizationBody) string {
	t.Helper()
	payload, err := semanticPayload("authorization", body)
	if err != nil {
		t.Fatal(err)
	}
	return s.signRaw(s.header(), payload)
}

type testTrusted struct {
	alg string
	pub ed25519.PublicKey
}

// testVerification is one verification testTrust performed. Payload is the exact signed payload it was given.
type testVerification struct {
	Kid     string
	Payload []byte
	Err     error
}

// testTrust is the deployment's trusted signature policy: the keys and algorithms it accepts.
type testTrust struct {
	mu      sync.Mutex
	keys    map[string]testTrusted
	revoked map[string]bool
	log     []testVerification
}

// newTestTrust trusts each signer's key for EdDSA. With no signers it trusts nothing and refuses every signature.
func newTestTrust(signers ...*testSigner) *testTrust {
	tr := &testTrust{keys: map[string]testTrusted{}, revoked: map[string]bool{}}
	for _, s := range signers {
		tr.keys[s.kid] = testTrusted{alg: jwsAlg, pub: s.pub}
	}
	return tr
}

// trustAs trusts pub for kid only under alg.
func (tr *testTrust) trustAs(kid, alg string, pub ed25519.PublicKey) {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	tr.keys[kid] = testTrusted{alg: alg, pub: pub}
}

// revoke refuses kid from now on.
func (tr *testTrust) revoke(kid string) {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	tr.revoked[kid] = true
}

// verifications returns a copy of every verification so far.
func (tr *testTrust) verifications() []testVerification {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	return slices.Clone(tr.log)
}

// verify checks that rec carries a trusted signature over its body. A signature is mandatory.
func (tr *testTrust) verify(ctx context.Context, rec *storage.AuthorizationRecord) error {
	switch {
	case tr == nil:
		return errors.ErrUnauthorized(ctx, errors.New("test trust: no signature policy"))
	case rec.GetBody() == nil:
		return errors.ErrUnauthorized(ctx, errors.New("test trust: authorization has no body"))
	case rec.Signature == nil:
		return errors.ErrUnauthorized(ctx, errors.New("test trust: authorization is unsigned"))
	}
	payload, err := semanticPayload("authorization", rec.Body)
	if err != nil {
		return errors.ErrUnauthorized(ctx, fmt.Errorf("test trust: authorization body: %w", err))
	}
	return tr.verifyJWS(ctx, rec.GetSignature(), payload)
}

// verifyJWS checks that compact is a detached compact JWS over payload by a trusted, unrevoked key.
func (tr *testTrust) verifyJWS(ctx context.Context, compact string, payload []byte) error {
	if tr == nil {
		return errors.ErrUnauthorized(ctx, errors.New("test trust: no signature policy"))
	}
	tr.mu.Lock()
	defer tr.mu.Unlock()
	kid, err := tr.check(compact, payload)
	if err != nil {
		err = errors.ErrUnauthorized(ctx, fmt.Errorf("test trust: %w", err))
	}
	tr.log = append(tr.log, testVerification{Kid: kid, Payload: slices.Clone(payload), Err: err})
	return err
}

func (tr *testTrust) check(compact string, payload []byte) (string, error) {
	parts := strings.Split(compact, ".")
	if len(parts) != 3 || parts[1] != "" {
		return "", errors.New("not a detached compact JWS")
	}
	header, err := jwsDecode(parts[0])
	if err != nil {
		return "", fmt.Errorf("protected header: %w", err)
	}
	sig, err := jwsDecode(parts[2])
	if err != nil {
		return "", fmt.Errorf("signature: %w", err)
	}
	alg, kid, err := jwsHeader(header)
	if err != nil {
		return "", err
	}
	key, ok := tr.keys[kid]
	switch {
	case !ok:
		return kid, fmt.Errorf("kid %q is not trusted", kid)
	case tr.revoked[kid]:
		return kid, fmt.Errorf("kid %q is revoked", kid)
	case alg != jwsAlg || key.alg != alg:
		return kid, fmt.Errorf("alg %q does not match kid %q's %q key", alg, kid, key.alg)
	case len(sig) != ed25519.SignatureSize:
		return kid, fmt.Errorf("signature is %d bytes", len(sig))
	case !ed25519.Verify(key.pub, []byte(parts[0]+"."+jwsBase64.EncodeToString(payload)), sig):
		return kid, errors.New("signature does not verify")
	}
	return kid, nil
}

// jwsDecode decodes one nonempty canonical base64url segment. The decoder ignores line breaks, so the segment must
// also be the exact encoding of what it decodes to.
func jwsDecode(s string) ([]byte, error) {
	b, err := jwsBase64.DecodeString(s)
	if err != nil {
		return nil, err
	}
	if len(b) == 0 || jwsBase64.EncodeToString(b) != s {
		return nil, errors.New("not canonical base64url")
	}
	return b, nil
}

// jwsHeader parses a protected header that is one JSON object with exactly the string members alg and kid.
func jwsHeader(header []byte) (alg, kid string, err error) {
	if !utf8.Valid(header) {
		return "", "", errors.New("protected header is not UTF-8")
	}
	dec := json.NewDecoder(bytes.NewReader(header))
	if tok, err := dec.Token(); err != nil || tok != json.Delim('{') {
		return "", "", errors.New("protected header is not a JSON object")
	}
	members := map[string]string{}
	for dec.More() {
		tok, err := dec.Token()
		if err != nil {
			return "", "", fmt.Errorf("protected header: %w", err)
		}
		name := tok.(string)
		if tok, err = dec.Token(); err != nil {
			return "", "", fmt.Errorf("protected header: %w", err)
		}
		value, ok := tok.(string)
		_, dup := members[name]
		switch {
		case name != "alg" && name != "kid":
			return "", "", fmt.Errorf("protected header member %q is not permitted", name)
		case !ok:
			return "", "", fmt.Errorf("protected header member %q is not a string", name)
		case dup:
			return "", "", fmt.Errorf("protected header member %q is duplicated", name)
		}
		members[name] = value
	}
	if tok, err := dec.Token(); err != nil || tok != json.Delim('}') {
		return "", "", errors.New("protected header object is not closed")
	}
	if _, err := dec.Token(); err != io.EOF {
		return "", "", errors.New("protected header has trailing data")
	}
	alg, okAlg := members["alg"]
	kid, okKid := members["kid"]
	if !okAlg || !okKid {
		return "", "", errors.New("protected header lacks alg or kid")
	}
	return alg, kid, nil
}

// genesisObject is one object of a genesis graph, named relative to the scope prefix.
type genesisObject struct {
	Rel      string
	Location string
	Raw      []byte
	Sha256   string
	// Mutable reports a record the runtime replaces by ETag-conditioned writes: the current pointer and the registry.
	Mutable bool
	// Msg is the encoded record; nil for a zero-byte lease anchor.
	Msg proto.Message
}

func (o genesisObject) ref() *storage.Ref {
	return &storage.Ref{Location: o.Location, Sha256: o.Sha256}
}

// genesisOptions selects a fixture's scope, members and validity window. Zero fields select the defaults.
type genesisOptions struct {
	// Account, Container and Prefix default to iceflowtest, warehouse and iceflow.
	Account, Container, Prefix string
	// Members is the number of bootstrap members, 1 by default and at most genesisMaxMembers.
	Members int
	// NotBefore and ExpiresAt are offsets from the observation, -5m and +1h by default. Issuance is the observation
	// or NotBefore, whichever is earlier.
	NotBefore, ExpiresAt time.Duration
	// Unsigned omits the signature.
	Unsigned bool
	// Fault, when set, may change each record before it is signed or encoded: the AuthorizationBody before signing,
	// so the signature stays authentic, and every other record before encoding. A changed record must still pass the
	// persisted-format gate; this models a semantically wrong, authentically signed genesis.
	Fault func(proto.Message)
}

func (o genesisOptions) defaults() genesisOptions {
	o.Account = cmp.Or(o.Account, "iceflowtest")
	o.Container = cmp.Or(o.Container, "warehouse")
	o.Prefix = cmp.Or(o.Prefix, "iceflow")
	o.Members = cmp.Or(o.Members, 1)
	o.NotBefore = cmp.Or(o.NotBefore, -5*time.Minute)
	o.ExpiresAt = cmp.Or(o.ExpiresAt, time.Hour)
	if o.Fault == nil {
		o.Fault = func(proto.Message) {}
	}
	return o
}

// genesisFixture is an authorized genesis for one scope.
type genesisFixture struct {
	Scope *storage.Scope
	// Observed is the manual clock observation the validity window derives from, truncated to the second.
	Observed time.Time
	Signer   *testSigner
	Issuer   model.Principal
	Members  *storage.MemberSetPreimage
	Auth     *storage.AuthorizationRecord
	Gen      *storage.GenerationRecord
	// AuthObject and GenObject are Auth and Gen as stored.
	AuthObject, GenObject genesisObject

	fault func(proto.Message)
}

// newGenesisFixture builds a genesis authorization signed by signer and its generation, with fresh authorization,
// generation, member incarnation and issuer UUIDs. observed must be the test's manual clock reading.
func newGenesisFixture(t *testing.T, signer *testSigner, observed time.Time, opts genesisOptions) *genesisFixture {
	t.Helper()
	opts = opts.defaults()
	if observed.IsZero() || (signer == nil && !opts.Unsigned) || opts.Members < 1 || opts.Members > genesisMaxMembers {
		t.Fatalf("newGenesisFixture: want a clock observation, a signer and 1 to %d members", genesisMaxMembers)
	}
	at := observed.UTC().Truncate(time.Second)
	g := &genesisFixture{
		Scope:    &storage.Scope{Account: opts.Account, Container: opts.Container, Prefix: opts.Prefix},
		Observed: at, Signer: signer, Issuer: newTestPrincipal(),
		Members: &storage.MemberSetPreimage{FormatVersion: 1},
		fault:   opts.Fault,
	}
	for i := range opts.Members {
		node := "node-" + string(rune('a'+i))
		g.Members.Members = append(g.Members.Members, &storage.Member{
			NodeId: node, ProcessIncarnation: uuid.New().String(), ReplicaId: uint64(i + 1),
			Endpoint: "dns:///" + node + ".iceflow:443", RaftEndpoint: node + ":26000", Weight: 1,
		})
	}
	digest := fixtureHash(t, "member_set", g.Members)
	generation := uuid.New().String()
	body := &storage.AuthorizationBody{
		FormatVersion: 1, AuthorizationId: uuid.New().String(),
		Origin:  &storage.AuthorizationBody_Genesis{Genesis: &storage.GenesisOrigin{}},
		Catalog: proto.Clone(g.Scope).(*storage.Scope), TargetGeneration: generation, MemberSetSha256: digest,
		IssuedBy: testPBPrincipal(g.Issuer), IssuedAt: timestamppb.New(at.Add(min(opts.NotBefore, 0))),
		NotBefore: timestamppb.New(at.Add(opts.NotBefore)), ExpiresAt: timestamppb.New(at.Add(opts.ExpiresAt)),
		Reason: "catalog runtime test genesis",
	}
	g.fault(body)
	g.Auth = &storage.AuthorizationRecord{FormatVersion: 1, Body: body}
	if !opts.Unsigned {
		g.Auth.Signature = proto.String(signer.sign(t, body))
	}
	g.AuthObject = g.encode(t, "control/genesis/"+body.AuthorizationId+".pb", g.Auth, false)
	g.Gen = &storage.GenerationRecord{
		FormatVersion: 1, Generation: generation,
		Origin:        &storage.GenerationRecord_Genesis{Genesis: &storage.GenesisOrigin{}},
		Authorization: g.AuthObject.ref(), MemberSetSha256: digest,
		Members:   proto.Clone(g.Members).(*storage.MemberSetPreimage).Members,
		CreatedAt: timestamppb.New(at),
	}
	g.fault(g.Gen)
	g.GenObject = g.encode(t, "control/generations/"+g.Gen.Generation+"/<sha256>.pb", g.Gen, false)
	return g
}

// inputs returns the authorization and generation, the only objects written before an actual Bootstrap.
func (g *genesisFixture) inputs() []genesisObject {
	return []genesisObject{g.AuthObject, g.GenObject}
}

// genesisGraph is the complete state a successful genesis leaves.
type genesisGraph struct {
	SnapshotID                            string
	Receipt, Snapshot, Pointer, Lifetimes genesisObject
	// Objects is every object in genesis write order: authorization, generation, receipt, snapshot, current pointer,
	// then the empty revision-zero lifetime registry and the zero-byte publication and GC lease anchors.
	Objects []genesisObject
}

// initialized returns the coherent graph of an already-initialized catalog with a fresh snapshot ID. committedAt is
// the logical commit and validation time recorded in the receipt and snapshot; it is not a clock reading.
func (g *genesisFixture) initialized(t *testing.T, committedAt time.Time) genesisGraph {
	t.Helper()
	if committedAt.IsZero() {
		t.Fatal("genesisFixture.initialized: want a logical commit time")
	}
	logical := timestamppb.New(committedAt)
	gr := genesisGraph{SnapshotID: uuid.New().String()}
	receipt := &storage.GenesisValidationRecord{
		FormatVersion: 1, ValidatorVersion: 1, State: storage.ValidationState_VALIDATION_STATE_VALID,
		Mode: storage.ValidationMode_VALIDATION_MODE_GENESIS, GenerationRecord: g.GenObject.ref(),
		FinalTableStateSha256: fixtureHash(t, "table_state", &storage.TableStatePreimage{FormatVersion: 1}),
		ConstraintGraphSha256: fixtureHash(t, "constraint_graph", &storage.ConstraintGraphPreimage{FormatVersion: 1}),
		ValidatedAt:           logical,
	}
	g.fault(receipt)
	gr.Receipt = g.encode(t, "control/genesis/receipts/<sha256>.pb", receipt, false)
	snapshot := &storage.SnapshotRecord{
		FormatVersion: 1, Snapshot: &storage.SnapshotRecord_Genesis{Genesis: &storage.GenesisSnapshot{
			SnapshotId: gr.SnapshotID, CommittedAt: logical, ClusterGeneration: g.Gen.Generation,
			GenerationRecord: g.GenObject.ref(), GenesisValidation: gr.Receipt.ref(),
		}},
	}
	g.fault(snapshot)
	gr.Snapshot = g.encode(t, "catalog/snapshots/"+gr.SnapshotID+".pb", snapshot, false)
	pointer := &storage.CurrentRecord{
		FormatVersion: 1, Pointer: &storage.CurrentRecord_Genesis{Genesis: &storage.GenesisPointer{
			SnapshotId: gr.SnapshotID, SnapshotLocation: gr.Snapshot.Location, SnapshotSha256: gr.Snapshot.Sha256,
			GenerationRecord: g.GenObject.ref(),
		}},
	}
	g.fault(pointer)
	gr.Pointer = g.encode(t, "catalog/current.pb", pointer, true)
	lifetimes := &storage.LifetimesRecord{FormatVersion: 1}
	g.fault(lifetimes)
	gr.Lifetimes = g.encode(t, "control/lifetimes.pb", lifetimes, true)
	gr.Objects = []genesisObject{
		g.AuthObject, g.GenObject, gr.Receipt, gr.Snapshot, gr.Pointer, gr.Lifetimes,
		g.anchor("control/publication"), g.anchor("maintenance/gc-lease"),
	}
	return gr
}

func (g *genesisFixture) encode(t *testing.T, rel string, m proto.Message, mutable bool) genesisObject {
	t.Helper()
	if err := checkFixtureMessage(m); err != nil {
		t.Fatalf("genesis fixture %s: %v", rel, err)
	}
	raw, err := proto.MarshalOptions{Deterministic: true}.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	digest := sha(raw)
	rel = strings.ReplaceAll(rel, "<sha256>", digest)
	return genesisObject{
		Rel: rel, Location: genesisLocation(g.Scope, rel), Raw: raw, Sha256: digest, Mutable: mutable, Msg: m,
	}
}

func (g *genesisFixture) anchor(rel string) genesisObject {
	return genesisObject{Rel: rel, Location: genesisLocation(g.Scope, rel), Raw: []byte{}, Sha256: sha(nil)}
}

// genesisLocation returns the canonical location of rel, a name relative to scope's prefix.
func genesisLocation(scope *storage.Scope, rel string) string {
	name := rel
	if scope.Prefix != "" {
		name = scope.Prefix + "/" + rel
	}
	return canonicalLocation(scope.Container, name)
}

// genesisRel returns the name relative to scope's prefix that location addresses.
func genesisRel(scope *storage.Scope, location string) (string, error) {
	root := strings.TrimSuffix(genesisLocation(scope, "x"), "x")
	rel, ok := strings.CutPrefix(location, root)
	if !ok || rel == "" || genesisLocation(scope, rel) != location {
		return "", fmt.Errorf("%q is not a location in the catalog scope", location)
	}
	return rel, nil
}

// checkGenesisStore checks the state a completed genesis leaves in scope, reading objects by name relative to the
// prefix: a genesis current pointer, its snapshot, the content-addressed receipt and generation, an authorization
// for this scope that trust verifies, every reference matching the SHA-256 of the exact stored bytes, the empty
// revision-zero lifetime registry and both zero-byte lease anchors. It checks the state immediately after genesis,
// not later changes to the mutable records, and does not judge authorization validity times.
func checkGenesisStore(ctx context.Context, trust *testTrust, scope *storage.Scope, read func(rel string) ([]byte, bool)) error {
	load := func(location, digest string, m proto.Message) (string, error) {
		rel, err := genesisRel(scope, location)
		if err != nil {
			return "", err
		}
		raw, ok := read(rel)
		switch {
		case !ok:
			return "", fmt.Errorf("%s is missing", rel)
		case digest != "" && sha(raw) != digest:
			return "", fmt.Errorf("%s: stored bytes hash to %s, referenced as %s", rel, sha(raw), digest)
		}
		if err := decodeStrict(raw, m); err != nil {
			return "", fmt.Errorf("%s: %w", rel, err)
		}
		if err := checkFixtureMessage(m); err != nil {
			return "", fmt.Errorf("%s: %w", rel, err)
		}
		return rel, nil
	}
	current := &storage.CurrentRecord{}
	if _, err := load(genesisLocation(scope, "catalog/current.pb"), "", current); err != nil {
		return err
	}
	pointer := current.GetGenesis()
	if pointer == nil {
		return errors.New("current pointer is not a genesis pointer")
	}
	record := &storage.SnapshotRecord{}
	rel, err := load(pointer.SnapshotLocation, pointer.SnapshotSha256, record)
	if err != nil {
		return err
	}
	snapshot := record.GetGenesis()
	switch {
	case snapshot == nil:
		return errors.New("current snapshot is not a genesis snapshot")
	case snapshot.SnapshotId != pointer.SnapshotId || rel != "catalog/snapshots/"+snapshot.SnapshotId+".pb":
		return fmt.Errorf("snapshot %s at %s does not match the pointer's %s", snapshot.SnapshotId, rel, pointer.SnapshotId)
	case !proto.Equal(snapshot.GenerationRecord, pointer.GenerationRecord):
		return errors.New("pointer and snapshot name different generation records")
	}
	receipt := &storage.GenesisValidationRecord{}
	if rel, err = load(snapshot.GenesisValidation.Location, snapshot.GenesisValidation.Sha256, receipt); err != nil {
		return err
	}
	tables, err := hsem("table_state", &storage.TableStatePreimage{FormatVersion: 1})
	if err != nil {
		return err
	}
	graph, err := hsem("constraint_graph", &storage.ConstraintGraphPreimage{FormatVersion: 1})
	if err != nil {
		return err
	}
	switch {
	case rel != "control/genesis/receipts/"+snapshot.GenesisValidation.Sha256+".pb":
		return fmt.Errorf("receipt %s is not content-addressed", rel)
	case !proto.Equal(receipt.GenerationRecord, snapshot.GenerationRecord):
		return errors.New("receipt validates another generation record")
	case receipt.FinalTableStateSha256 != tables || receipt.ConstraintGraphSha256 != graph:
		return errors.New("receipt does not validate the empty catalog")
	}
	gen := &storage.GenerationRecord{}
	if rel, err = load(snapshot.GenerationRecord.Location, snapshot.GenerationRecord.Sha256, gen); err != nil {
		return err
	}
	members, err := hsem("member_set", &storage.MemberSetPreimage{FormatVersion: 1, Members: gen.Members})
	if err != nil {
		return err
	}
	switch {
	case rel != "control/generations/"+gen.Generation+"/"+snapshot.GenerationRecord.Sha256+".pb":
		return fmt.Errorf("generation record %s is not content-addressed under its generation", rel)
	case gen.GetGenesis() == nil:
		return errors.New("generation record is not a genesis generation")
	case gen.Generation != snapshot.ClusterGeneration:
		return errors.New("snapshot cluster generation differs from its generation record")
	case gen.MemberSetSha256 != members:
		return errors.New("generation member digest does not match its members")
	}
	auth := &storage.AuthorizationRecord{}
	if rel, err = load(gen.Authorization.Location, gen.Authorization.Sha256, auth); err != nil {
		return err
	}
	body := auth.Body
	switch {
	case rel != "control/genesis/"+body.AuthorizationId+".pb":
		return fmt.Errorf("authorization %s is not stored under its ID", rel)
	case body.GetGenesis() == nil:
		return errors.New("authorization is not a genesis authorization")
	case !proto.Equal(body.Catalog, scope):
		return errors.New("authorization is for another catalog scope")
	case body.TargetGeneration != gen.Generation || body.MemberSetSha256 != gen.MemberSetSha256:
		return errors.New("authorization does not authorize this generation and member set")
	}
	if err := trust.verify(ctx, auth); err != nil {
		return err
	}
	lifetimes := &storage.LifetimesRecord{}
	if _, err := load(genesisLocation(scope, "control/lifetimes.pb"), "", lifetimes); err != nil {
		return err
	}
	if !proto.Equal(lifetimes, &storage.LifetimesRecord{FormatVersion: 1}) {
		return errors.New("lifetime registry is not empty at revision zero")
	}
	for _, rel := range []string{"control/publication", "maintenance/gc-lease"} {
		if raw, ok := read(rel); !ok || len(raw) != 0 {
			return fmt.Errorf("lease anchor %s is missing or not empty", rel)
		}
	}
	return nil
}

func newTestPrincipal() model.Principal {
	return model.Principal{Provider: "entra", TenantID: uuid.New().String(), SubjectID: uuid.New().String()}
}

func testPBPrincipal(p model.Principal) *pb.Principal {
	return &pb.Principal{Provider: p.Provider, TenantId: p.TenantID, SubjectId: p.SubjectID}
}

// testDecision is one testPolicy decision. View is the snapshot the caller presented as its current view.
type testDecision struct {
	Principal model.Principal
	Method    string
	View      model.SnapshotID
	Allowed   bool
	// Expected reports that the principal and method were explicitly allowed or denied, not refused by default.
	Expected bool
	// Unavailable reports that the policy was unavailable and decided nothing.
	Unavailable bool
}

type testGrant struct {
	principal model.Principal
	method    string
}

// testPolicy answers whether a principal may call a method. Anything not explicitly allowed is refused; an
// explicit denial overrides an allowance, and a revoked principal is refused everything. Method is whatever name
// the runtime's checker passes: an RPC, a permission or a permission on a table.
type testPolicy struct {
	mu        sync.Mutex
	allowed   map[testGrant]bool
	denied    map[testGrant]bool
	revoked   map[model.Principal]bool
	outages   int
	decisions []testDecision
}

func newTestPolicy() *testPolicy {
	return &testPolicy{allowed: map[testGrant]bool{}, denied: map[testGrant]bool{}, revoked: map[model.Principal]bool{}}
}

func (p *testPolicy) allow(principal model.Principal, methods ...string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, m := range methods {
		p.allowed[testGrant{principal, m}] = true
	}
}

func (p *testPolicy) deny(principal model.Principal, methods ...string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, m := range methods {
		p.denied[testGrant{principal, m}] = true
	}
}

// revoke refuses principal everything from now on.
func (p *testPolicy) revoke(principal model.Principal) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.revoked[principal] = true
}

// unavailable makes the next n checks fail as an unreachable policy service would: retryably, with
// TemporaryUnavailable, before deciding anything. Such a failure is neither a denial nor an allowance.
func (p *testPolicy) unavailable(n int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.outages = n
}

// check decides and records whether principal may call method against the view snapshot.
func (p *testPolicy) check(ctx context.Context, principal model.Principal, method string, view model.SnapshotID) error {
	if p == nil {
		return errors.ErrUnauthorized(ctx, errors.New("test policy: no access policy"))
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	g := testGrant{principal, method}
	d := testDecision{Principal: principal, Method: method, View: view, Expected: p.allowed[g] || p.denied[g]}
	if p.outages > 0 {
		p.outages--
		d.Unavailable = true
		p.decisions = append(p.decisions, d)
		return errors.E(ctx, errors.CatResource, errors.TypeTemporaryUnavailable, fmt.Errorf("test policy: unavailable for %s", method))
	}
	var reason string
	switch {
	case p.revoked[principal]:
		reason = "is revoked"
	case p.denied[g]:
		reason = "is denied"
	case !p.allowed[g]:
		reason = "is not allowed"
	default:
		d.Allowed = true
	}
	p.decisions = append(p.decisions, d)
	if !d.Allowed {
		return errors.ErrUnauthorized(ctx, fmt.Errorf("test policy: %s/%s %s %s", principal.TenantID, principal.SubjectID, reason, method))
	}
	return nil
}

// log returns a copy of every decision so far.
func (p *testPolicy) log() []testDecision {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.decisions)
}

// testObject is one stored closure object. Its bytes name each direct dependency by digest, size and location.
type testObject struct {
	Rel  string
	Kind string
	Ref  model.ObjectRef
	Raw  []byte
}

// testBinding binds one input table to the metadata object its closure starts from.
type testBinding struct {
	Namespace, Table string
	TableID          model.TableID
	Metadata         model.ObjectRef
}

// closureTables are the bindings of a testClosure. OrdersV2 succeeds OrdersV1 in another attempt and shares its
// first manifest, both its data files and its index; Items is another table with a disjoint closure.
type closureTables struct {
	OrdersV1, OrdersV2, Items testBinding
}

// testClosure resolves an object's complete transitive dependency closure from the objects' own bytes.
type testClosure struct {
	mu      sync.Mutex
	objects map[string]testObject
	limit   int
	asked   []model.ObjectRef
}

// newTestClosure builds Iceberg-shaped table objects under scope's Blob layout: metadata, manifest list, manifests,
// data files, an index manifest and its run.
func newTestClosure(t *testing.T, scope *storage.Scope) (*testClosure, closureTables) {
	t.Helper()
	c := &testClosure{objects: map[string]testObject{}, limit: closureLimit}
	add := func(rel, kind string, deps ...model.ObjectRef) model.ObjectRef {
		var b strings.Builder
		b.WriteString(closureHeader + kind + " " + uuid.New().String() + "\n")
		for _, d := range deps {
			fmt.Fprintf(&b, "%s %d %s\n", hex.EncodeToString(d.Digest[:]), d.Size, d.Location)
		}
		raw := []byte(b.String())
		ref := model.ObjectRef{Location: genesisLocation(scope, rel), Digest: sha256.Sum256(raw), Size: int64(len(raw))}
		if _, dup := c.objects[ref.Location]; dup {
			t.Fatalf("newTestClosure: duplicate object %s", rel)
		}
		c.objects[ref.Location] = testObject{Rel: rel, Kind: kind, Ref: ref, Raw: raw}
		return ref
	}
	attempt := func(table string) string {
		return "tables/sales/" + table + "/attempts/" + sha([]byte(uuid.New().String())) + "/1/"
	}
	id := func() string { return uuid.New().String() }
	o1, o2, it, index := attempt("orders"), attempt("orders"), attempt("items"), id()
	d1 := add(o1+"data/"+id()+".parquet", "data")
	d2 := add(o1+"data/"+id()+".parquet", "data")
	run := add(o1+"indexes/"+index+"/"+id()+".sst", "index-run")
	im := add(o1+"indexes/"+index+"/"+id()+".pb", "index-manifest", run)
	m1 := add(o1+"metadata/"+id()+"-m0.avro", "manifest", d1, d2)
	v1 := add(o1+"metadata/00001-"+id()+".metadata.json", "metadata",
		add(o1+"metadata/snap-"+id()+".avro", "manifest-list", m1), im)
	m2 := add(o2+"metadata/"+id()+"-m0.avro", "manifest", add(o2+"data/"+id()+".parquet", "data"))
	v2 := add(o2+"metadata/00002-"+id()+".metadata.json", "metadata",
		add(o2+"metadata/snap-"+id()+".avro", "manifest-list", m1, m2), im)
	m3 := add(it+"metadata/"+id()+"-m0.avro", "manifest", add(it+"data/"+id()+".parquet", "data"))
	v3 := add(it+"metadata/00001-"+id()+".metadata.json", "metadata",
		add(it+"metadata/snap-"+id()+".avro", "manifest-list", m3))
	orders := model.TableID(uuid.New())
	return c, closureTables{
		OrdersV1: testBinding{Namespace: "sales", Table: "orders", TableID: orders, Metadata: v1},
		OrdersV2: testBinding{Namespace: "sales", Table: "orders", TableID: orders, Metadata: v2},
		Items:    testBinding{Namespace: "sales", Table: "items", TableID: model.TableID(uuid.New()), Metadata: v3},
	}
}

// resolve returns root's complete closure, root included, sorted by location, each with its exact size. Every
// object's bytes must match the digest it was referenced by. A root that may come from a decoded snapshot may have
// size zero; any other size must match.
func (c *testClosure) resolve(ctx context.Context, root model.ObjectRef) ([]model.ObjectRef, error) {
	if c == nil {
		return nil, errors.E(ctx, errors.CatInternal, errors.TypeInternal, errors.New("test closure: no closure resolver"))
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.asked = append(c.asked, root)
	corrupt := func(format string, args ...any) error {
		return errors.E(ctx, errors.CatCatalog, errors.TypeCorruptMetadata, fmt.Errorf("test closure: "+format, args...))
	}
	found := map[string]model.ObjectRef{}
	for work := []model.ObjectRef{root}; len(work) > 0; {
		ref := work[len(work)-1]
		work = work[:len(work)-1]
		if seen, ok := found[ref.Location]; ok {
			if seen.Digest != ref.Digest {
				return nil, corrupt("%s is referenced with two digests", ref.Location)
			}
			continue
		}
		if len(found) == c.limit {
			return nil, errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted,
				fmt.Errorf("test closure: more than %d objects", c.limit))
		}
		obj, ok := c.objects[ref.Location]
		if !ok {
			return nil, errors.E(ctx, errors.CatStorage, errors.TypeObjectUnavailable,
				fmt.Errorf("test closure: %s does not exist", ref.Location))
		}
		if sha256.Sum256(obj.Raw) != ref.Digest || (ref.Size != 0 && ref.Size != int64(len(obj.Raw))) {
			return nil, corrupt("%s does not match its reference", ref.Location)
		}
		_, deps, err := closureDeps(obj.Raw)
		if err != nil {
			return nil, corrupt("%s: %v", ref.Location, err)
		}
		found[ref.Location] = model.ObjectRef{Location: ref.Location, Digest: ref.Digest, Size: int64(len(obj.Raw))}
		work = append(work, deps...)
	}
	return slices.SortedFunc(maps.Values(found), func(a, b model.ObjectRef) int {
		return cmp.Compare(a.Location, b.Location)
	}), nil
}

// all returns every stored object sorted by location, for seeding a Blob store.
func (c *testClosure) all() []testObject {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.SortedFunc(maps.Values(c.objects), func(a, b testObject) int {
		return cmp.Compare(a.Ref.Location, b.Ref.Location)
	})
}

// drop removes the object at location, as lost data.
func (c *testClosure) drop(location string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.objects, location)
}

// replace changes the stored bytes at location, keeping every reference to it.
func (c *testClosure) replace(location string, raw []byte) {
	c.mu.Lock()
	defer c.mu.Unlock()
	o := c.objects[location]
	o.Raw = slices.Clone(raw)
	c.objects[location] = o
}

func (c *testClosure) setLimit(n int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.limit = n
}

// roots returns every root resolve was asked for.
func (c *testClosure) roots() []model.ObjectRef {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.asked)
}

// closureDeps parses a closure object's kind and direct dependencies.
func closureDeps(raw []byte) (string, []model.ObjectRef, error) {
	lines := strings.Split(string(raw), "\n")
	if !utf8.Valid(raw) || len(lines) < 2 || lines[len(lines)-1] != "" {
		return "", nil, errors.New("not a closure test object")
	}
	header, ok := strings.CutPrefix(lines[0], closureHeader)
	kind, nonce, _ := strings.Cut(header, " ")
	if !ok || kind == "" || nonce == "" {
		return "", nil, errors.New("no closure test object header")
	}
	var deps []model.ObjectRef
	for _, line := range lines[1 : len(lines)-1] {
		fields := strings.Split(line, " ")
		if len(fields) != 3 {
			return "", nil, fmt.Errorf("malformed dependency %q", line)
		}
		digest, err := hex.DecodeString(fields[0])
		if err != nil || len(digest) != sha256.Size {
			return "", nil, fmt.Errorf("malformed dependency digest %q", fields[0])
		}
		size, err := strconv.ParseInt(fields[1], 10, 64)
		if err != nil || size <= 0 {
			return "", nil, fmt.Errorf("malformed dependency size %q", fields[1])
		}
		deps = append(deps, model.ObjectRef{Location: fields[2], Digest: model.Digest(digest), Size: size})
	}
	return kind, deps, nil
}
