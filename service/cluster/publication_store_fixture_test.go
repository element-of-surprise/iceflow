package cluster

// This file is the narrow private fixture under the publisher/catalog integration gate in publication_store_test.go.
// It composes the real catalog.Store with strict, decision-making stand-ins for the catalog's external dependencies:
// an Ed25519 trust policy, bearer-token access, publisher incarnation grants, a data-closure resolver, an in-memory
// Blob backend with conditional writes and finite leases, and a stateful control dispatcher. It supports only the
// bounded schedules the gate declares and refuses or records a violation outside them; it never manufactures a
// catalog outcome.

import (
	"bytes"
	"cmp"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"io"
	"maps"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
	"uuid"

	"github.com/element-of-surprise/iceflow/proto/raft"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/blobname"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/concurrency/sync"
	"github.com/gostdlib/base/values/chans"
	"github.com/gostdlib/base/values/immutable"
	"github.com/gostdlib/base/values/isset"
	"github.com/gostdlib/base/values/sizes"
	"github.com/lni/dragonboat/v3"
	"github.com/lni/dragonboat/v3/client"
	sm "github.com/lni/dragonboat/v3/statemachine"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/timestamppb"

	pb "github.com/element-of-surprise/iceflow/proto"
)

const (
	psAccount   = "iceflowtest"
	psContainer = "warehouse"
	psPrefix    = "iceflow"
	// psRecordBytes is the largest control object the dispatcher admits, far below the catalog's own ceiling.
	psRecordBytes = int64(sizes.MiB)
	// psBudget is the catalog's attempt completion budget, its 64 MiB record ceiling.
	psBudget = 64 * int64(sizes.MiB)
	// psAnchorBytes caps the size of each anchor maintenance write. It is an individual cap: the dispatcher's aggregate
	// admission accounting neither charges nor reserves anchor maintenance.
	psAnchorBytes = int64(sizes.MiB)
	// psCapacity is the scope's retained-control ceiling, numerically sixteen attempt budgets and four anchor caps. The
	// dispatcher admits new growth and work funding against it; anchor maintenance is not charged to it.
	psCapacity = 16*psBudget + 4*psAnchorBytes
	// psMaxPending bounds the dispatcher's in-flight writes.
	psMaxPending = 32
	// psCutAge is how long a client's observation of retained bytes admits new growth.
	psCutAge = 30 * time.Second
	// psMaxClosure bounds the objects of one closure.
	psMaxClosure = 64
	// psAuthorizationDomain prefixes the CPB1 bytes of an authorization body in its signed payload.
	psAuthorizationDomain = "iceflow/authorization/1\x00"
	// psObjectFormat is the first word of every table object the closure resolver reads.
	psObjectFormat = "iceflow-test-object/1"
)

var (
	psScope = catalog.Scope{Account: psAccount, Container: psContainer, Prefix: psPrefix}
	psB64   = base64.RawURLEncoding.Strict()
	// psAnchors are the scope's anchors, the only objects scope-funded maintenance may write.
	psAnchors = immutable.NewSet([]string{"catalog/current.pb", "control/lifetimes.pb", "control/publication", "maintenance/gc-lease"})
	// psCounted are the prefixes whose bytes the dispatcher counts as retained control bytes.
	psCounted = immutable.NewSlice([]string{"catalog/", "control/", "maintenance/", "transactions/"})
	psOrders  = model.NewTableName("sales", "orders")
	psItems   = model.NewTableName("sales", "items")
	psNames   = immutable.NewSlice([]model.TableName{psOrders, psItems})
)

// psIsCounted reports whether rel is beneath one of the counted control prefixes.
func psIsCounted(rel string) bool {
	for _, p := range psCounted.All() {
		if strings.HasPrefix(rel, p) {
			return true
		}
	}
	return false
}

// psLocation returns the canonical location of rel, a name relative to the catalog prefix.
func psLocation(rel string) string {
	return "az://" + psContainer + "/" + blobname.Escape(psPrefix+"/"+rel)
}

// psRel returns the name relative to the catalog prefix of a canonical location beneath it.
func psRel(location string) (string, error) {
	rest, ok := strings.CutPrefix(location, "az://"+psContainer+"/")
	if !ok {
		return "", fmt.Errorf("%q is not in container %s", location, psContainer)
	}
	name, err := url.PathUnescape(rest)
	if err != nil || blobname.Escape(name) != rest || blobname.Name(name) != nil {
		return "", fmt.Errorf("%q is not a canonical location", location)
	}
	rel, ok := strings.CutPrefix(name, psPrefix+"/")
	if !ok || rel == "" {
		return "", fmt.Errorf("%q is not beneath the catalog prefix", location)
	}
	return rel, nil
}

// psSets are the only repeated fields psCPB1 encodes, the declared sets of the preimages the fixture builds, each
// keyed by the field that must strictly increase.
var psSets = immutable.NewMap(map[protoreflect.FullName]protoreflect.Name{
	"iceflow.storage.MemberSetPreimage.members":      "replica_id",
	"iceflow.storage.TableStatePreimage.tables":      "table_uuid",
	"iceflow.storage.ConstraintGraphPreimage.tables": "table_uuid",
})

// psKinds maps each semantic kind the fixture hashes or signs to its root message.
var psKinds = immutable.NewMap(map[string]protoreflect.FullName{
	"member_set":        "iceflow.storage.MemberSetPreimage",
	"table_state":       "iceflow.storage.TableStatePreimage",
	"constraint_set":    "iceflow.storage.ConstraintSetPreimage",
	"constraint_graph":  "iceflow.storage.ConstraintGraphPreimage",
	"index_descriptors": "iceflow.storage.IndexDescriptorsPreimage",
	"authorization":     "iceflow.storage.AuthorizationBody",
})

// psCPB1 encodes the messages the fixture builds canonically: present fields in increasing number order, strings,
// booleans, enums, integers and nested messages only, and repeated fields only for psSets. It fails on anything else
// rather than guessing an encoding.
func psCPB1(m protoreflect.Message) ([]byte, error) {
	if len(m.GetUnknown()) != 0 {
		return nil, fmt.Errorf("%s has unknown fields", m.Descriptor().FullName())
	}
	var err error
	m.Range(func(fd protoreflect.FieldDescriptor, _ protoreflect.Value) bool {
		if fd.IsExtension() {
			err = fmt.Errorf("%s has an extension", m.Descriptor().FullName())
		}
		return err == nil
	})
	if err != nil {
		return nil, err
	}
	fds := m.Descriptor().Fields()
	ordered := make([]protoreflect.FieldDescriptor, fds.Len())
	for i := range ordered {
		ordered[i] = fds.Get(i)
	}
	slices.SortFunc(ordered, func(a, b protoreflect.FieldDescriptor) int { return cmp.Compare(a.Number(), b.Number()) })
	var out []byte
	for _, fd := range ordered {
		if !m.Has(fd) {
			continue
		}
		switch {
		case fd.IsMap():
			return nil, fmt.Errorf("%s is a map, which the fixture does not encode", fd.FullName())
		case fd.IsList():
			key, ok := psSets.Get(fd.FullName())
			if !ok || fd.Kind() != protoreflect.MessageKind {
				return nil, fmt.Errorf("%s is a repeated field the fixture does not encode", fd.FullName())
			}
			list := m.Get(fd).List()
			for i := range list.Len() {
				if i > 0 && psCompare(list.Get(i-1).Message(), list.Get(i).Message(), key) >= 0 {
					return nil, fmt.Errorf("%s is not strictly increasing by %s", fd.FullName(), key)
				}
				if out, err = psValue(out, fd, list.Get(i)); err != nil {
					return nil, err
				}
			}
		default:
			if out, err = psValue(out, fd, m.Get(fd)); err != nil {
				return nil, err
			}
		}
	}
	return out, nil
}

// psCompare orders two set elements by their key field, a uint64 or a string.
func psCompare(a, b protoreflect.Message, key protoreflect.Name) int {
	fd := a.Descriptor().Fields().ByName(key)
	if fd.Kind() == protoreflect.StringKind {
		return strings.Compare(a.Get(fd).String(), b.Get(fd).String())
	}
	return cmp.Compare(a.Get(fd).Uint(), b.Get(fd).Uint())
}

// psValue appends one tagged value of fd.
func psValue(out []byte, fd protoreflect.FieldDescriptor, v protoreflect.Value) ([]byte, error) {
	switch fd.Kind() {
	case protoreflect.StringKind:
		if !utf8.ValidString(v.String()) {
			return nil, fmt.Errorf("%s is not valid UTF-8", fd.FullName())
		}
		out = protowire.AppendTag(out, fd.Number(), protowire.BytesType)
		return protowire.AppendString(out, v.String()), nil
	case protoreflect.BoolKind:
		out = protowire.AppendTag(out, fd.Number(), protowire.VarintType)
		return protowire.AppendVarint(out, protowire.EncodeBool(v.Bool())), nil
	case protoreflect.EnumKind:
		if fd.Enum().Values().ByNumber(v.Enum()) == nil {
			return nil, fmt.Errorf("%s has an unknown enum number", fd.FullName())
		}
		out = protowire.AppendTag(out, fd.Number(), protowire.VarintType)
		return protowire.AppendVarint(out, uint64(v.Enum())), nil
	case protoreflect.Int32Kind, protoreflect.Int64Kind:
		out = protowire.AppendTag(out, fd.Number(), protowire.VarintType)
		return protowire.AppendVarint(out, uint64(v.Int())), nil
	case protoreflect.Uint32Kind, protoreflect.Uint64Kind:
		out = protowire.AppendTag(out, fd.Number(), protowire.VarintType)
		return protowire.AppendVarint(out, v.Uint()), nil
	case protoreflect.MessageKind:
		inner, err := psCPB1(v.Message())
		if err != nil {
			return nil, err
		}
		out = protowire.AppendTag(out, fd.Number(), protowire.BytesType)
		return protowire.AppendBytes(out, inner), nil
	}
	return nil, fmt.Errorf("%s has a kind the fixture does not encode", fd.FullName())
}

// psPreimage returns ASCII("iceflow/" + kind + "/1") || 0x00 || CPB1(m); m must be kind's root message.
func psPreimage(kind string, m proto.Message) ([]byte, error) {
	name, ok := psKinds.Get(kind)
	if !ok || m.ProtoReflect().Descriptor().FullName() != name {
		return nil, fmt.Errorf("semantic kind %q does not take %s", kind, m.ProtoReflect().Descriptor().FullName())
	}
	data, err := psCPB1(m.ProtoReflect())
	if err != nil {
		return nil, err
	}
	return append([]byte("iceflow/"+kind+"/1\x00"), data...), nil
}

// psDigest returns the semantic digest of m, a preimage of kind.
func psDigest(t *testing.T, kind string, m proto.Message) model.Digest {
	t.Helper()
	if kind == "authorization" {
		t.Fatal("psDigest: an authorization is signed, not hashed")
	}
	p, err := psPreimage(kind, m)
	if err != nil {
		t.Fatalf("psDigest: %v", err)
	}
	return model.Digest(sha256.Sum256(p))
}

func psHex(d model.Digest) string { return hex.EncodeToString(d[:]) }

// psLog records the fixture's decisions: refusals are its policy denying a request, and violations are requests
// outside the contract or the subset it supports. Every row checks both.
type psLog struct {
	mu         sync.Mutex
	refused    []string
	violations []string
}

func (l *psLog) refuse(tag string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.refused = append(l.refused, tag)
}

func (l *psLog) violate(format string, args ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.violations = append(l.violations, fmt.Sprintf(format, args...))
}

// refusals and broken return copies of the refusals and violations.
func (l *psLog) refusals() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.refused)
}

func (l *psLog) broken() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.violations)
}

// psSigner signs authorizations with a fresh Ed25519 key under its key ID.
type psSigner struct {
	kid string
	key ed25519.PrivateKey
}

func newPSSigner(t *testing.T) *psSigner {
	t.Helper()
	_, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("newPSSigner: %v", err)
	}
	return &psSigner{kid: "ps-" + uuid.New().String(), key: key}
}

// psHeader is the base64url protected header {"alg":"EdDSA","kid":kid}; key IDs are fixture-made and need no escaping.
func psHeader(kid string) string {
	return psB64.EncodeToString([]byte(`{"alg":"EdDSA","kid":"` + kid + `"}`))
}

// sign returns body's detached compact JWS over the authorization payload.
func (s *psSigner) sign(t *testing.T, body *storage.AuthorizationBody) string {
	t.Helper()
	payload, err := psPreimage("authorization", body)
	if err != nil {
		t.Fatalf("psSigner.sign: %v", err)
	}
	input := psHeader(s.kid) + "." + psB64.EncodeToString(payload)
	return psHeader(s.kid) + ".." + psB64.EncodeToString(ed25519.Sign(s.key, []byte(input)))
}

// psTrust verifies EdDSA signatures by the keys it trusts, over exactly the signing input of an authorization.
type psTrust struct {
	log  *psLog
	keys map[string]ed25519.PublicKey
}

func (r *psTrust) VerifySignature(ctx context.Context, c catalog.SignatureCheck) error {
	refuse := func(why string) error {
		r.log.refuse("trust: " + why)
		return errors.ErrUnauthorized(ctx, fmt.Errorf("authorization signature refused: %s", why))
	}
	key, ok := r.keys[c.KeyID]
	if c.Algorithm != "EdDSA" || !ok {
		return refuse("untrusted algorithm or key")
	}
	header, payload, ok := strings.Cut(string(c.SigningInput), ".")
	if !ok || strings.Contains(payload, ".") || header != psHeader(c.KeyID) {
		return refuse("signing input is not the trusted header and one payload")
	}
	raw, err := psB64.DecodeString(payload)
	if err != nil || !bytes.HasPrefix(raw, []byte(psAuthorizationDomain)) {
		return refuse("payload is not an authorization")
	}
	if len(c.Signature) != ed25519.SignatureSize || !ed25519.Verify(key, c.SigningInput, c.Signature) {
		return refuse("signature does not verify")
	}
	return nil
}

// psAccess authenticates only the live bearer tokens it minted and allows each principal only what it was granted:
// "read", "administer" of its own outcomes, and the command kinds it may execute as itself.
type psAccess struct {
	log    *psLog
	mu     sync.Mutex
	tokens map[string]psToken
	grants map[psGrant]bool
}

// psGrant is one method a principal was granted.
type psGrant struct {
	principal model.Principal
	method    string
}

type psToken struct {
	principal model.Principal
	expires   time.Time
}

// mint returns a fresh credential proving p for ten minutes.
func (a *psAccess) mint(p model.Principal) auth.Credential {
	token := "ps-" + uuid.New().String()
	a.mu.Lock()
	defer a.mu.Unlock()
	a.tokens[token] = psToken{principal: p, expires: time.Now().Add(10 * time.Minute)}
	return auth.Credential{Scheme: "Bearer", Token: token}
}

// grant allows p each of methods.
func (a *psAccess) grant(p model.Principal, methods ...string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, m := range methods {
		a.grants[psGrant{principal: p, method: m}] = true
	}
}

// allowed reports whether p was granted method.
func (a *psAccess) allowed(p model.Principal, method string) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.grants[psGrant{principal: p, method: method}]
}

func (a *psAccess) Authenticate(ctx context.Context, c auth.Credential) (model.Principal, error) {
	a.mu.Lock()
	tok, ok := a.tokens[c.Token]
	a.mu.Unlock()
	if c.Scheme != "Bearer" || !ok || !time.Now().Before(tok.expires) {
		a.log.refuse("access: authenticate")
		return model.Principal{}, errors.ErrUnauthenticated(ctx, errors.New("credential is not a live fixture token"))
	}
	return tok.principal, nil
}

func (a *psAccess) CheckRead(ctx context.Context, c catalog.ReadCheck) error {
	tables := map[model.TableID]bool{}
	for _, t := range c.Current.GetTables().All() {
		tables[t.GetID()] = true
	}
	ok := a.allowed(c.Principal, "read")
	for i := range c.Sources.Len() {
		ok = ok && tables[c.Sources.Get(i)]
	}
	if !ok {
		a.log.refuse("access: read")
		return errors.ErrUnauthorized(ctx, errors.New("read is not granted"))
	}
	return nil
}

func (a *psAccess) CheckExecute(ctx context.Context, c catalog.ExecuteCheck) error {
	if !a.allowed(c.Principal, c.Command.Kind()) || c.Command.Principal() != c.Principal || !c.Command.Valid() {
		a.log.refuse("access: execute")
		return errors.ErrUnauthorized(ctx, fmt.Errorf("executing a %v command is not granted", c.Command.Kind()))
	}
	return nil
}

func (a *psAccess) CheckAdminister(ctx context.Context, c catalog.AdministerCheck) error {
	if !a.allowed(c.Principal, "administer") || c.Target != c.Principal {
		a.log.refuse("access: administer")
		return errors.ErrUnauthorized(ctx, errors.New("administering another principal's outcomes is not granted"))
	}
	return nil
}

// psPublishers allows only granted catalog incarnations to publish, and only Execute, RecoverGeneration and
// ReassignOwners commands at admission and publication: an admission has no candidate and one view, a recovery's
// candidate is of another generation, any other candidate keeps the current generation and record, and every
// candidate table is owned in the candidate's generation.
type psPublishers struct {
	log     *psLog
	mu      sync.Mutex
	granted map[string]bool
}

func (p *psPublishers) grant(incarnation string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.granted[incarnation] = true
}

func (p *psPublishers) CheckPublisher(ctx context.Context, c catalog.PublisherCheck) error {
	refuse := func(why string) error {
		p.log.refuse("publisher: " + why)
		return errors.ErrUnauthorized(ctx, fmt.Errorf("publication refused: %s", why))
	}
	p.mu.Lock()
	granted := p.granted[c.Incarnation]
	p.mu.Unlock()
	kind, cur, cand := c.Command.Kind(), c.Current.Snapshot, c.Candidate
	recovery := kind == model.KindRecoverGeneration
	switch {
	case !granted:
		return refuse("incarnation not granted")
	case kind != model.KindExecute && !recovery && kind != model.KindReassignOwners:
		return refuse("command kind outside the fixture subset")
	}
	switch c.Stage {
	case catalog.StageAdmission:
		if !cand.Generation.IsZero() || cand.Tables.Len() != 0 || c.Base.ETag != c.Current.ETag {
			return refuse("admission has a candidate or two views")
		}
		return nil
	case catalog.StagePublication:
	default:
		return refuse("stage outside the fixture subset")
	}
	switch {
	case recovery && cand.Generation == cur.GetGeneration():
		return refuse("recovery keeps the current generation")
	case !recovery && (cand.Generation != cur.GetGeneration() || cand.GenerationProof != cur.GetGenerationProof()):
		return refuse("candidate changes the generation")
	}
	for _, t := range cand.Tables.All() {
		if t.GetOwner().Generation != cand.Generation {
			return refuse("candidate owner is of another generation")
		}
	}
	return nil
}

// psEdges are the references each table object kind may make; a data file makes none.
var psEdges = immutable.NewMap(map[string]string{"metadata": "manifest-list", "manifest-list": "manifest", "manifest": "data"})

var psRoles = immutable.NewMap(map[string]catalog.ObjectRole{
	"metadata": catalog.RoleIcebergMetadata, "manifest-list": catalog.RoleIcebergManifestList,
	"manifest": catalog.RoleIcebergManifest, "data": catalog.RoleData,
})

// psObject returns a table object of kind that references deps, unique by a fresh nonce.
func psObject(kind string, deps ...model.ObjectRef) []byte {
	var b strings.Builder
	fmt.Fprintf(&b, "%s %s %s\n", psObjectFormat, kind, uuid.New())
	for _, d := range deps {
		fmt.Fprintf(&b, "%x %d %s\n", d.Digest[:], d.Size, d.Location)
	}
	return []byte(b.String())
}

// psParse returns the references of data, which must be a well-formed table object of kind.
func psParse(data []byte, kind string) ([]model.ObjectRef, error) {
	lines := strings.Split(string(data), "\n")
	if len(lines) < 2 || lines[len(lines)-1] != "" {
		return nil, errors.New("table object is not newline-terminated lines")
	}
	head := strings.Split(lines[0], " ")
	if len(head) != 3 || head[0] != psObjectFormat || head[1] != kind {
		return nil, fmt.Errorf("table object is not a %s", kind)
	}
	lines = lines[1 : len(lines)-1]
	if (kind == "data") != (len(lines) == 0) {
		return nil, fmt.Errorf("table object %s has %d references", kind, len(lines))
	}
	var refs []model.ObjectRef
	for _, line := range lines {
		f := strings.Split(line, " ")
		if len(f) != 3 {
			return nil, errors.New("table object reference is malformed")
		}
		d, err := hex.DecodeString(f[0])
		size, serr := strconv.ParseInt(f[1], 10, 64)
		if err != nil || len(d) != sha256.Size || hex.EncodeToString(d) != f[0] || serr != nil || strconv.FormatInt(size, 10) != f[1] || size < 0 {
			return nil, errors.New("table object reference is malformed")
		}
		refs = append(refs, model.ObjectRef{Location: f[2], Digest: model.Digest(d), Size: size})
	}
	return refs, nil
}

// psClosure resolves a table's closure by reading and verifying each object from the backend, from its metadata
// through manifest lists and manifests to data files. A reference's zero Size is unknown, as a decoded snapshot's
// is; any other must match. It returns the complete closure with observed sizes or an error, never a part.
type psClosure struct {
	log     *psLog
	backend *psBackend
}

func (c *psClosure) Resolve(ctx context.Context, args catalog.ClosureArgs) (immutable.Slice[catalog.ClosureObject], error) {
	none := immutable.NewSlice[catalog.ClosureObject](nil)
	if err := ctx.Err(); err != nil {
		return none, psContextError(ctx)
	}
	tables := map[model.TableID]model.ImTable{}
	for _, t := range args.Snapshot.GetTables().All() {
		tables[t.GetID()] = t
	}
	found := map[string]catalog.ClosureObject{}
	corrupt := func(format string, args ...any) error {
		c.log.refuse("closure: corrupt")
		return errors.E(ctx, errors.CatCatalog, errors.TypeCorruptMetadata, errors.Join(fmt.Errorf(format, args...), errors.ErrPermanent))
	}
	var walk func(ref model.ObjectRef, kind string) error
	walk = func(ref model.ObjectRef, kind string) error {
		role, _ := psRoles.Get(kind)
		if o, ok := found[ref.Location]; ok {
			if o.Ref.Digest != ref.Digest || ref.Size != 0 && ref.Size != o.Ref.Size || o.Role != role {
				return corrupt("%s is referenced twice differently", ref.Location)
			}
			return nil
		}
		if len(found) == psMaxClosure {
			c.log.refuse("closure: too large")
			return errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, fmt.Errorf("closure exceeds %d objects", psMaxClosure),
				errors.WithLogLevel(errors.LevelWarn))
		}
		rel, err := psRel(ref.Location)
		if err != nil {
			return corrupt("%v", err)
		}
		data, ok := c.backend.object(rel)
		if !ok {
			c.log.refuse("closure: unavailable")
			return errors.E(ctx, errors.CatStorage, errors.TypeObjectUnavailable, fmt.Errorf("table object %s is missing", rel))
		}
		if model.Digest(sha256.Sum256(data)) != ref.Digest || ref.Size != 0 && ref.Size != int64(len(data)) {
			return corrupt("table object %s is not its reference's bytes", rel)
		}
		deps, err := psParse(data, kind)
		if err != nil {
			return corrupt("%s: %v", rel, err)
		}
		found[ref.Location] = catalog.ClosureObject{Ref: model.ObjectRef{Location: ref.Location, Digest: ref.Digest, Size: int64(len(data))}, Role: role}
		edge, _ := psEdges.Get(kind)
		for _, d := range deps {
			if err := walk(d, edge); err != nil {
				return err
			}
		}
		return nil
	}
	for i := range args.Tables.Len() {
		t, ok := tables[args.Tables.Get(i)]
		if !ok {
			c.log.refuse("closure: unknown table")
			return none, errors.ErrInvalidArgument(ctx, fmt.Errorf("table %s is not in snapshot %s", args.Tables.Get(i), args.Snapshot.GetID()))
		}
		if err := walk(t.GetMetadata(), "metadata"); err != nil {
			return none, err
		}
	}
	out := make([]catalog.ClosureObject, 0, len(found))
	for _, o := range found {
		out = append(out, o)
	}
	slices.SortFunc(out, func(a, b catalog.ClosureObject) int { return strings.Compare(a.Ref.Location, b.Ref.Location) })
	return immutable.NewSlice(out), nil
}

// psBackend is the in-memory Blob container. It enforces create-only and ETag-conditioned writes, finite leases
// under caller-proposed IDs, and cancellation before dispatch; it stores and returns copies, and every write creates
// a fresh ETag.
type psBackend struct {
	mu      sync.Mutex
	objects map[string]*psStored
	etags   uint64
	writes  map[string]int
}

type psStored struct {
	data   []byte
	etag   blob.ETag
	digest model.Digest
	lease  blob.LeaseID
	expiry time.Time
	period time.Duration
}

func (o *psStored) leased(now time.Time) bool {
	return o.lease != (blob.LeaseID{}) && now.Before(o.expiry)
}

// psContextError classifies ctx's end as the Blob adapter does.
func psContextError(ctx context.Context) error {
	if errors.Is(ctx.Err(), context.Canceled) {
		return errors.E(ctx, errors.CatRequest, errors.TypeCanceled, ctx.Err())
	}
	return errors.E(ctx, errors.CatRequest, errors.TypeDeadlineExceeded, ctx.Err())
}

// psReject classifies a definite 4xx answer as the Blob adapter does.
func psReject(ctx context.Context, status int, code string) error {
	cause := &blob.ResponseError{StatusCode: status, Code: code, RequestID: "ps-" + uuid.New().String()}
	if status == 404 {
		return errors.E(ctx, errors.CatStorage, errors.TypeNotFound, cause)
	}
	return errors.E(ctx, errors.CatStorage, errors.TypePreconditionFailed, cause)
}

func psTiming(sent time.Time) blob.Time {
	now := time.Now()
	return blob.Time{Sent: sent, Received: now, Server: now.UTC().Truncate(time.Second), Dispatched: true}
}

// seed creates an operator, worker or data input at rel, which must not exist, and returns its reference.
func (b *psBackend) seed(t *testing.T, rel string, data []byte) model.ObjectRef {
	t.Helper()
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, ok := b.objects[rel]; ok {
		t.Fatalf("psBackend.seed: %s exists", rel)
	}
	digest := model.Digest(sha256.Sum256(data))
	b.etags++
	b.objects[rel] = &psStored{data: bytes.Clone(data), etag: psETag(b.etags), digest: digest}
	return model.ObjectRef{Location: psLocation(rel), Digest: digest, Size: int64(len(data))}
}

func psETag(n uint64) blob.ETag { return blob.ETag(fmt.Sprintf("\"0x8DE%012X\"", n)) }

// object returns a copy of the bytes at rel.
func (b *psBackend) object(rel string) ([]byte, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	o, ok := b.objects[rel]
	if !ok {
		return nil, false
	}
	return bytes.Clone(o.data), true
}

// puts returns how many writes created a version of rel.
func (b *psBackend) puts(rel string) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.writes[rel]
}

// counted returns the retained bytes under the counted control prefixes.
func (b *psBackend) counted() int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	var n int64
	for rel, o := range b.objects {
		if psIsCounted(rel) {
			n += int64(len(o.data))
		}
	}
	return n
}

func (b *psBackend) get(ctx context.Context, rel string) (blob.Object, error) {
	if ctx.Err() != nil {
		return blob.Object{}, psContextError(ctx)
	}
	sent := time.Now()
	b.mu.Lock()
	o, ok := b.objects[rel]
	var obj blob.Object
	if ok {
		obj = blob.Object{
			Body: io.NopCloser(bytes.NewReader(bytes.Clone(o.data))), ETag: o.etag,
			Ref: model.ObjectRef{Location: psLocation(rel), Digest: o.digest, Size: int64(len(o.data))},
		}
	}
	b.mu.Unlock()
	obj.Timing = psTiming(sent)
	if !ok {
		return obj, psReject(ctx, 404, "BlobNotFound")
	}
	return obj, nil
}

// put applies a write of data, whose size and digest the dispatcher verified, and returns the definite status of a
// refusal. A write whose ctx has ended is never dispatched.
func (b *psBackend) put(ctx context.Context, rel string, p blob.PutArgs, data []byte) (blob.WriteResult, int, error) {
	sent := time.Now()
	if ctx.Err() != nil {
		return blob.WriteResult{Timing: blob.Time{Sent: sent, Received: sent}}, 0, psContextError(ctx)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	o, ok := b.objects[rel]
	now := time.Now()
	live := ok && o.leased(now)
	status, code := 0, ""
	switch {
	case p.IfMatch != "" && (!ok || o.etag != p.IfMatch):
		status, code = 412, "ConditionNotMet"
	case p.IfNoneMatch && ok:
		status, code = 409, "BlobAlreadyExists"
	case live && p.LeaseID == (blob.LeaseID{}):
		status, code = 412, "LeaseIdMissing"
	case live && p.LeaseID != o.lease:
		status, code = 412, "LeaseIdMismatchWithBlobOperation"
	case !live && p.LeaseID != (blob.LeaseID{}):
		status, code = 412, "LeaseNotPresentWithBlobOperation"
	}
	if status != 0 {
		return blob.WriteResult{Timing: psTiming(sent)}, status, psReject(ctx, status, code)
	}
	b.etags++
	n := &psStored{data: bytes.Clone(data), etag: psETag(b.etags), digest: p.SHA256}
	if live {
		n.lease, n.expiry, n.period = o.lease, o.expiry, o.period
	}
	b.objects[rel] = n
	b.writes[rel]++
	return blob.WriteResult{ETag: n.etag, Timing: psTiming(sent)}, 201, nil
}

func (b *psBackend) acquire(ctx context.Context, rel string, a blob.LeaseArgs) (blob.Time, error) {
	if ctx.Err() != nil {
		return blob.Time{}, psContextError(ctx)
	}
	sent := time.Now()
	b.mu.Lock()
	defer b.mu.Unlock()
	o, ok := b.objects[rel]
	now := time.Now()
	switch {
	case !ok:
		return psTiming(sent), psReject(ctx, 404, "BlobNotFound")
	case o.leased(now) && o.lease != a.ID:
		return psTiming(sent), psReject(ctx, 409, "LeaseAlreadyPresent")
	}
	o.lease, o.expiry, o.period = a.ID, now.Add(a.Duration), a.Duration
	return psTiming(sent), nil
}

func (b *psBackend) renew(ctx context.Context, rel string, id blob.LeaseID) (blob.Time, error) {
	if ctx.Err() != nil {
		return blob.Time{}, psContextError(ctx)
	}
	sent := time.Now()
	b.mu.Lock()
	defer b.mu.Unlock()
	o, ok := b.objects[rel]
	now := time.Now()
	switch {
	case !ok:
		return psTiming(sent), psReject(ctx, 404, "BlobNotFound")
	case !o.leased(now) || o.lease != id:
		return psTiming(sent), psReject(ctx, 409, "LeaseIdMismatchWithLeaseOperation")
	}
	o.expiry = now.Add(o.period)
	return psTiming(sent), nil
}

// release ends id's lease, live or lapsed, unless another lease replaced it.
func (b *psBackend) release(ctx context.Context, rel string, id blob.LeaseID) error {
	if ctx.Err() != nil {
		return psContextError(ctx)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	o, ok := b.objects[rel]
	switch {
	case !ok:
		return psReject(ctx, 404, "BlobNotFound")
	case o.lease != id:
		return psReject(ctx, 409, "LeaseIdMismatchWithLeaseOperation")
	}
	o.lease, o.expiry, o.period = blob.LeaseID{}, time.Time{}, 0
	return nil
}

// psDispatcher is the scope's control dispatcher, shared by every catalog process the scope attaches. It attaches
// only enrolled fresh incarnations of exactly its scope and ceiling, keeps its accounting and every write's outcome
// across clients, admits new growth against a client's fresh observation and backed writes against their work's
// completion budget, caps each anchor maintenance write's size without charging it, never sends a write ID twice, and
// keeps every reserve, including the funding a refused beginning added: retiring work is outside its subset.
type psDispatcher struct {
	log     *psLog
	backend *psBackend

	mu       sync.Mutex
	enrolled map[string]bool
	attached map[string]bool
	works    map[catalog.ControlWork]int64
	// debt is the envelope of writes in flight, settled the envelope of applied growth, and reserved every
	// enrolled work's remaining budget. Anchor maintenance is in none of them: each anchor write is only capped
	// at psAnchorBytes.
	debt, settled, reserved int64
	versions                map[string]psVersion
	ops                     map[uuid.UUID]*psOp
	pending                 int
}

type psVersion struct {
	etag blob.ETag
	size int64
}

// psOp is one admitted write: its fingerprint, the envelope it was charged, whether its work's completion budget backed
// that envelope, and its outcome once settled.
type psOp struct {
	print    string
	envelope int64
	backed   bool
	settled  bool
	result   blob.WriteResult
	err      error
}

func (d *psDispatcher) enroll(incarnation string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.enrolled[incarnation] = true
}

func (d *psDispatcher) Attach(a catalog.ControlAttachArgs) (catalog.ControlClient, error) {
	ctx := context.Background()
	d.mu.Lock()
	defer d.mu.Unlock()
	refuse := func(why string) (catalog.ControlClient, error) {
		d.log.refuse("control: attach " + why)
		return nil, errors.ErrInvalidArgument(ctx, fmt.Errorf("control dispatcher refuses to attach: %s", why))
	}
	id, err := uuid.Parse(a.Incarnation)
	switch {
	case a.Scope != psScope:
		return refuse("scope")
	case a.RetainedControlBytes != psCapacity:
		return refuse("capacity")
	case err != nil || id == uuid.Nil() || id.String() != a.Incarnation:
		return refuse("incarnation not canonical")
	case !d.enrolled[a.Incarnation]:
		return refuse("incarnation not enrolled")
	case d.attached[a.Incarnation]:
		return refuse("incarnation reused")
	}
	d.attached[a.Incarnation] = true
	return &psClient{d: d}, nil
}

// rel returns the name of a location in the scope, recording a violation for any other.
func (d *psDispatcher) rel(ctx context.Context, location string) (string, error) {
	rel, err := psRel(location)
	if err != nil {
		d.log.violate("control: %v", err)
		return "", errors.ErrInvalidArgument(ctx, err)
	}
	return rel, nil
}

// psClient is one catalog process's attachment. Its observation of retained bytes is its own; everything else is
// the dispatcher's.
type psClient struct {
	d *psDispatcher
	// Guarded by d.mu.
	cut    psCut
	active int
	closed bool
	idle   chan struct{}
}

// psCut is a client's observation: the counted bytes and the dispatcher's settled growth when it was made.
type psCut struct {
	seq            int
	observed, mark int64
	at             time.Time
}

func (c *psClient) enter(ctx context.Context) error {
	c.d.mu.Lock()
	defer c.d.mu.Unlock()
	if c.closed {
		c.d.log.violate("control: call after Close")
		return errors.E(ctx, errors.CatResource, errors.TypeTemporaryUnavailable, errors.New("control client is closed"),
			errors.WithLogLevel(errors.LevelWarn))
	}
	c.active++
	return nil
}

func (c *psClient) exit() {
	c.d.mu.Lock()
	defer c.d.mu.Unlock()
	c.active--
	if c.closed && c.active == 0 && c.idle != nil {
		close(c.idle)
		c.idle = nil
	}
}

func (c *psClient) Get(ctx context.Context, location string) (blob.Object, error) {
	if err := c.enter(ctx); err != nil {
		return blob.Object{}, err
	}
	defer c.exit()
	rel, err := c.d.rel(ctx, location)
	if err != nil {
		return blob.Object{}, err
	}
	return c.d.backend.get(ctx, rel)
}

func (c *psClient) List(ctx context.Context, prefix string, _ func(blob.ObjectInfo) error) error {
	c.d.log.violate("control: List(%s) is outside the fixture subset", prefix)
	return errors.ErrInvalidArgument(ctx, errors.New("listing is outside the fixture subset"))
}

func (c *psClient) Delete(ctx context.Context, location string, _ blob.ETag) error {
	c.d.log.violate("control: Delete(%s) is outside the fixture subset", location)
	return errors.ErrInvalidArgument(ctx, errors.New("deletion is outside the fixture subset"))
}

func (c *psClient) AcquireLease(ctx context.Context, a blob.LeaseArgs) (blob.Time, error) {
	if err := c.enter(ctx); err != nil {
		return blob.Time{}, err
	}
	defer c.exit()
	rel, err := c.d.rel(ctx, a.Location)
	if err != nil {
		return blob.Time{}, err
	}
	if a.ID == (blob.LeaseID{}) || a.Duration < 15*time.Second || a.Duration > 60*time.Second || a.Duration%time.Second != 0 {
		c.d.log.violate("control: lease of %s with ID %v for %v", rel, a.ID, a.Duration)
		return blob.Time{}, errors.ErrInvalidArgument(ctx, errors.New("a lease needs an ID and 15 to 60 whole seconds"))
	}
	return c.d.backend.acquire(ctx, rel, a)
}

func (c *psClient) RenewLease(ctx context.Context, location string, id blob.LeaseID) (blob.Time, error) {
	if err := c.enter(ctx); err != nil {
		return blob.Time{}, err
	}
	defer c.exit()
	rel, err := c.d.rel(ctx, location)
	if err != nil {
		return blob.Time{}, err
	}
	return c.d.backend.renew(ctx, rel, id)
}

func (c *psClient) ReleaseLease(ctx context.Context, location string, id blob.LeaseID) error {
	if err := c.enter(ctx); err != nil {
		return err
	}
	defer c.exit()
	rel, err := c.d.rel(ctx, location)
	if err != nil {
		return err
	}
	return c.d.backend.release(ctx, rel, id)
}

func (c *psClient) Refresh(ctx context.Context) error {
	if err := c.enter(ctx); err != nil {
		return err
	}
	defer c.exit()
	if ctx.Err() != nil {
		return psContextError(ctx)
	}
	c.d.mu.Lock()
	defer c.d.mu.Unlock()
	c.cut = psCut{seq: c.cut.seq + 1, observed: c.d.backend.counted(), mark: c.d.settled, at: time.Now()}
	return nil
}

// Reconcile settles nothing: retirement is outside the fixture subset, so the work's reserve and pending effects
// stay held.
func (c *psClient) Reconcile(ctx context.Context, _ catalog.ControlWork) error {
	if err := c.enter(ctx); err != nil {
		return err
	}
	defer c.exit()
	return errors.E(ctx, errors.CatResource, errors.TypeTemporaryUnavailable,
		errors.New("retirement is outside the fixture subset; the work's reserve stays held"), errors.WithLogLevel(errors.LevelWarn))
}

func (c *psClient) Close(ctx context.Context) error {
	c.d.mu.Lock()
	if c.closed {
		c.d.mu.Unlock()
		c.d.log.violate("control: second Close")
		return errors.E(ctx, errors.CatResource, errors.TypeTemporaryUnavailable, errors.New("control client is closed"),
			errors.WithLogLevel(errors.LevelWarn))
	}
	c.closed = true
	var idle chan struct{}
	if c.active > 0 {
		idle = make(chan struct{})
		c.idle = idle
	}
	c.d.mu.Unlock()
	if idle == nil {
		return nil
	}
	if _, r := chans.Get(ctx, idle); r != chans.ResultClosed {
		return psContextError(ctx)
	}
	return nil
}

// Write stages w, then sends it and settles its charge by the backend's definite answer.
func (c *psClient) Write(ctx context.Context, w catalog.ControlWrite) (blob.WriteResult, error) {
	if err := c.enter(ctx); err != nil {
		return blob.WriteResult{}, err
	}
	defer c.exit()
	s, done, res, err := c.stage(ctx, w)
	if done {
		return res, err
	}
	return c.d.send(ctx, s)
}

// psStaged is a write its client admitted and has not sent: its name, its verified body and the charge admit
// recorded under its ID.
type psStaged struct {
	rel  string
	w    catalog.ControlWrite
	data []byte
	op   *psOp
}

// stage checks w, reads and verifies its body, and admits it once by ID. done reports that w is not to be sent, and
// res and err are then the outcome admit recorded for its ID or why w was refused; otherwise s is the admitted write.
func (c *psClient) stage(ctx context.Context, w catalog.ControlWrite) (s psStaged, done bool, res blob.WriteResult, err error) {
	d := c.d
	rel, err := d.check(ctx, w)
	if err != nil {
		return psStaged{}, true, blob.WriteResult{}, err
	}
	data, err := psRead(ctx, w.Put.Body, w.Put.Size)
	if err != nil {
		return psStaged{}, true, blob.WriteResult{}, err
	}
	if int64(len(data)) != w.Put.Size || model.Digest(sha256.Sum256(data)) != w.Put.SHA256 {
		d.log.violate("control: write of %s is not its declared size and SHA-256", rel)
		return psStaged{}, true, blob.WriteResult{}, errors.ErrInvalidArgument(ctx, errors.New("control write body is not its declared size and SHA-256"))
	}
	op, done, res, err := c.admit(ctx, rel, w)
	if done {
		return psStaged{}, true, res, err
	}
	return psStaged{rel: rel, w: w, data: data, op: op}, false, blob.WriteResult{}, nil
}

// send dispatches s to the backend and settles its charge by the backend's answer.
func (d *psDispatcher) send(ctx context.Context, s psStaged) (blob.WriteResult, error) {
	res, status, err := d.backend.put(ctx, s.rel, s.w.Put, s.data)
	d.settle(s.rel, s.w, s.op, res, status, err)
	return res, err
}

// check returns the name of w's location, recording a violation for a write outside the dispatcher's contract.
func (d *psDispatcher) check(ctx context.Context, w catalog.ControlWrite) (string, error) {
	rel, err := d.rel(ctx, w.Put.Location)
	if err != nil {
		return "", err
	}
	zero := w.Work == (catalog.ControlWork{})
	why := ""
	switch {
	case w.ID == uuid.Nil():
		why = "has no ID"
	case w.Use != catalog.ControlNewGrowth && w.Use != catalog.ControlRequired:
		why = "has no use"
	case w.Begin != nil && (w.Use != catalog.ControlNewGrowth || zero || w.Begin.RetainedBytes < 0):
		why = "begins outside new growth of work"
	case w.Work.Attempt != 0 && w.Work.Transaction == "":
		why = "names an attempt of no transaction"
	case !psIsCounted(rel):
		why = "is outside the counted control prefixes"
	case (w.Put.IfMatch != "") == w.Put.IfNoneMatch:
		why = "is not exactly one of a create and a replacement"
	case w.Put.Body == nil || w.Put.Size < 0 || w.Put.Size > psRecordBytes:
		why = "has no body or an unsupported size"
	case w.Use == catalog.ControlRequired && zero && !psAnchors.Contains(rel):
		why = "funds maintenance of a non-anchor"
	}
	if why != "" {
		d.log.violate("control: write of %s %s", rel, why)
		return "", errors.ErrInvalidArgument(ctx, fmt.Errorf("control write of %s %s", rel, why))
	}
	return rel, nil
}

// psRead reads a write's body to its end, failing once it holds more than size bytes.
func psRead(ctx context.Context, r blob.Reader, size int64) ([]byte, error) {
	out := make([]byte, 0, size)
	buf := make([]byte, 32*sizes.KiB)
	for empty := 0; empty < 100; {
		n, err := r.ReadContext(ctx, buf)
		out = append(out, buf[:n]...)
		switch {
		case int64(len(out)) > size:
			return nil, errors.ErrInvalidArgument(ctx, errors.New("control write body is longer than its size"))
		case errors.Is(err, io.EOF):
			return out, nil
		case err != nil:
			return nil, err
		case n == 0:
			empty++
		}
	}
	return nil, errors.ErrInvalidArgument(ctx, errors.New("control write body makes no progress"))
}

// admit charges w and records it in flight under its ID. New growth is charged against the client's fresh observation,
// and a beginning also funds its work up to its budget, funding that stays once admitted; a backed write spends its
// work's funding, and anchor maintenance is only size-capped, outside the aggregate accounting. done reports that w is
// not to be sent: its ID was seen before, and res and err are that write's recorded outcome, or it was refused.
func (c *psClient) admit(ctx context.Context, rel string, w catalog.ControlWrite) (op *psOp, done bool, res blob.WriteResult, err error) {
	d := c.d
	d.mu.Lock()
	defer d.mu.Unlock()
	begin := int64(-1)
	if w.Begin != nil {
		begin = w.Begin.RetainedBytes
	}
	fp := fmt.Sprintf("%q %d %d %d %s %d %x %q %t %v", w.Work.Transaction, w.Work.Attempt, w.Use, begin, rel, w.Put.Size,
		w.Put.SHA256[:], w.Put.IfMatch, w.Put.IfNoneMatch, w.Put.LeaseID)
	fail := func(err error) (*psOp, bool, blob.WriteResult, error) { return nil, true, blob.WriteResult{}, err }
	if prior, ok := d.ops[w.ID]; ok {
		switch {
		case prior.print != fp:
			return fail(errors.E(ctx, errors.CatRequest, errors.TypeIdempotencyMismatch,
				errors.Join(errors.New("control write ID names another write"), errors.ErrPermanent)))
		case !prior.settled:
			return fail(errors.E(ctx, errors.CatConflict, errors.TypeIndeterminateCommit, errors.New("control write is in flight"),
				errors.WithLogLevel(errors.LevelWarn)))
		}
		return nil, true, prior.result, prior.err
	}
	if d.pending >= psMaxPending {
		d.log.refuse("control: pending")
		return fail(errors.E(ctx, errors.CatResource, errors.TypeTemporaryUnavailable, errors.New("too many control writes are in flight"),
			errors.WithLogLevel(errors.LevelWarn)))
	}
	envelope := w.Put.Size
	if v, ok := d.versions[rel]; ok && w.Put.IfMatch == v.etag {
		envelope = max(0, w.Put.Size-v.size)
	}
	op = &psOp{print: fp, envelope: envelope}
	exhausted := func(format string, args ...any) (*psOp, bool, blob.WriteResult, error) {
		return fail(errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, fmt.Errorf(format, args...),
			errors.WithLogLevel(errors.LevelWarn)))
	}
	switch {
	case w.Use == catalog.ControlRequired && w.Work == (catalog.ControlWork{}):
		if w.Put.Size > psAnchorBytes {
			d.log.violate("control: anchor %s exceeds the anchor size cap", rel)
			return exhausted("anchor %s exceeds the anchor size cap", rel)
		}
		op.envelope = 0
	case w.Use == catalog.ControlRequired:
		remaining, ok := d.works[w.Work]
		if !ok || envelope > remaining {
			d.log.violate("control: backed write of %s exceeds work %v's budget (enrolled %t)", rel, w.Work, ok)
			return exhausted("backed write of %s exceeds its work's budget", rel)
		}
		d.works[w.Work] = remaining - envelope
		d.reserved -= envelope
		op.backed = true
	default:
		if c.cut.seq == 0 || time.Since(c.cut.at) > psCutAge {
			d.log.violate("control: new growth of %s without a fresh observation", rel)
			return fail(errors.E(ctx, errors.CatResource, errors.TypeTemporaryUnavailable, errors.New("no fresh observation of retained bytes"),
				errors.WithLogLevel(errors.LevelWarn)))
		}
		_, enrolled := d.works[w.Work]
		if w.Begin == nil && w.Work != (catalog.ControlWork{}) && !enrolled {
			d.log.violate("control: growth of %s for work %v that never began", rel, w.Work)
			return fail(errors.ErrInvalidArgument(ctx, errors.New("growth of work that never began")))
		}
		var topUp int64
		if w.Begin != nil {
			topUp = max(0, w.Begin.RetainedBytes-d.works[w.Work])
		}
		used := c.cut.observed + d.settled - c.cut.mark + d.debt + d.reserved
		if envelope+topUp > psCapacity-used {
			d.log.refuse("control: capacity")
			return exhausted("growth of %d and a reserve of %d exceed the %d bytes left", envelope, topUp, psCapacity-used)
		}
		if w.Begin != nil {
			d.works[w.Work] += topUp
			d.reserved += topUp
		}
	}
	d.debt += op.envelope
	d.pending++
	d.ops[w.ID] = op
	return op, false, blob.WriteResult{}, nil
}

// settle records op's outcome: an applied write's charge becomes settled growth, a write that certainly had no
// effect has its envelope refunded, to its work when the work's budget backed it, and any other outcome stays charged
// and in flight, outside the fixture subset. A refused beginning keeps the funding it added to its work: another
// beginning of the work may rely on or have spent it, and the fixture never retires work.
func (d *psDispatcher) settle(rel string, w catalog.ControlWrite, op *psOp, res blob.WriteResult, status int, err error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	op.result, op.err = res, err
	switch {
	case err == nil:
		d.versions[rel] = psVersion{etag: res.ETag, size: w.Put.Size}
		d.debt -= op.envelope
		d.settled += op.envelope
	case !res.Timing.Dispatched || status >= 400 && status < 500 && status != 408:
		d.debt -= op.envelope
		if op.backed {
			d.works[w.Work] += op.envelope
			d.reserved += op.envelope
		}
	default:
		d.log.violate("control: write of %s has an uncertain outcome", rel)
		return
	}
	op.settled = true
	d.pending--
}

// psEnv is one catalog scope: the fixture dependencies every Store opened on it shares, and the principals that
// legitimately supply its operator, worker and data inputs.
type psEnv struct {
	t          *testing.T
	log        *psLog
	backend    *psBackend
	dispatcher *psDispatcher
	trust      *psTrust
	signer     *psSigner
	access     *psAccess
	publishers *psPublishers
	closure    *psClosure
	// operator recovers generations and creator creates tables.
	operator, creator model.Principal
	// members and first are each generation's members and activation snapshot.
	members map[model.GenerationID][]*storage.Member
	first   map[model.GenerationID]*storage.SnapshotRef

	mu     sync.Mutex
	closed map[*catalog.Store]bool
}

// newPSEnv returns a fresh catalog scope for t whose dispatcher and providers share one psLog: an empty backend, a
// dispatcher that enrolled no incarnation, trust of only a new signer's key, a closure resolver over the backend and
// no publisher grant. Its access provider grants read and administer, with generation recovery to a fresh operator,
// with execute to a fresh creator and with owner reassignment to the package's controller.
func newPSEnv(t *testing.T) *psEnv {
	t.Helper()
	log := &psLog{}
	backend := &psBackend{objects: map[string]*psStored{}, writes: map[string]int{}}
	signer := newPSSigner(t)
	e := &psEnv{
		t: t, log: log, backend: backend, signer: signer,
		dispatcher: &psDispatcher{
			log: log, backend: backend, enrolled: map[string]bool{}, attached: map[string]bool{},
			works: map[catalog.ControlWork]int64{}, versions: map[string]psVersion{}, ops: map[uuid.UUID]*psOp{},
		},
		trust:      &psTrust{log: log, keys: map[string]ed25519.PublicKey{signer.kid: signer.key.Public().(ed25519.PublicKey)}},
		access:     &psAccess{log: log, tokens: map[string]psToken{}, grants: map[psGrant]bool{}},
		publishers: &psPublishers{log: log, granted: map[string]bool{}},
		closure:    &psClosure{log: log, backend: backend},
		operator:   psPrincipal(), creator: psPrincipal(),
		members: map[model.GenerationID][]*storage.Member{}, first: map[model.GenerationID]*storage.SnapshotRef{},
		closed: map[*catalog.Store]bool{},
	}
	e.access.grant(e.operator, "read", "administer", model.KindRecoverGeneration)
	e.access.grant(e.creator, "read", "administer", model.KindExecute)
	e.access.grant(controller, "read", "administer", model.KindReassignOwners)
	return e
}

func psPrincipal() model.Principal {
	return model.Principal{Provider: "entra", TenantID: uuid.New().String(), SubjectID: uuid.New().String()}
}

func psPB(p model.Principal) *pb.Principal {
	return &pb.Principal{Provider: p.Provider, TenantId: p.TenantID, SubjectId: p.SubjectID}
}

func psMember(node string, replica uint64) *storage.Member {
	return &storage.Member{
		NodeId: node, ProcessIncarnation: uuid.New().String(), ReplicaId: replica,
		Endpoint: "dns:///" + node + ".iceflow:443", RaftEndpoint: node + ":26000", Weight: 1,
	}
}

// psOwner is m's ownership in generation at epoch.
func psOwner(m *storage.Member, generation model.GenerationID, epoch uint64) model.Owner {
	return model.Owner{
		Node: model.NodeID(m.GetNodeId()), Incarnation: m.GetProcessIncarnation(), ReplicaID: m.GetReplicaId(),
		Endpoint: m.GetEndpoint(), Generation: generation, Epoch: epoch,
	}
}

func psRef(r model.ObjectRef) *storage.Ref {
	return &storage.Ref{Location: r.Location, Sha256: psHex(r.Digest)}
}

func psIdent(name model.TableName) *pb.TableIdentifier {
	return &pb.TableIdentifier{Namespace: name.Namespace(), Name: name.Name()}
}

// open enrolls and grants a fresh incarnation and opens a Store of it.
func (e *psEnv) open() *catalog.Store {
	e.t.Helper()
	incarnation := uuid.New().String()
	e.dispatcher.enroll(incarnation)
	e.publishers.grant(incarnation)
	s, err := e.tryOpen(incarnation, psCapacity)
	if err != nil {
		e.t.Fatalf("psEnv.open: %v", err)
	}
	return s
}

// tryOpen opens a Store of incarnation that declares the retained-control ceiling capacity, closed at cleanup.
func (e *psEnv) tryOpen(incarnation string, capacity int64) (*catalog.Store, error) {
	s, err := catalog.New(e.t.Context(), catalog.NewArgs{
		Scope: psScope, Incarnation: incarnation,
		Dependencies: catalog.Dependencies{
			Signatures: e.trust, Access: e.access, Publishers: e.publishers, Closure: e.closure, Control: e.dispatcher,
		},
		Retention: catalog.Retention{History: time.Hour, ResultPayload: time.Hour, OrphanGrace: time.Hour},
		Readers:   8, Writers: 8, PublicationQueue: 4, ResultRows: 1000, ResultBytes: int64(sizes.MiB),
		RetainedControlBytes: capacity,
		ClockPolicy: catalog.ClockPolicy{
			MaxUncertainty: time.Second, ServerTimeError: 250 * time.Millisecond, MaxRateErrorPPM: 1000, MaxSampleAge: time.Minute,
		},
		PairedSection: 10 * time.Second, MaximumLifetime: 10 * time.Minute, PublicationWait: 5 * time.Second,
	})
	if err != nil {
		return nil, err
	}
	e.t.Cleanup(func() { e.close(s) })
	return s, nil
}

// close closes s once, joining its running operations.
func (e *psEnv) close(s *catalog.Store) {
	e.mu.Lock()
	done := e.closed[s]
	e.closed[s] = true
	e.mu.Unlock()
	if done {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := s.Close(ctx); err != nil {
		e.t.Errorf("psEnv.close: %v", err)
	}
}

// seed stores m's deterministic encoding as an operator or worker upload at rel, whose "<sha256>" is replaced by the
// encoding's digest, and returns its reference.
func (e *psEnv) seed(rel string, m proto.Message) model.ObjectRef {
	e.t.Helper()
	raw, err := proto.MarshalOptions{Deterministic: true}.Marshal(m)
	if err != nil {
		e.t.Fatalf("psEnv.seed(%s): %v", rel, err)
	}
	sum := sha256.Sum256(raw)
	return e.backend.seed(e.t, strings.ReplaceAll(rel, "<sha256>", hex.EncodeToString(sum[:])), raw)
}

// decode decodes the stored object at rel into m.
func (e *psEnv) decode(rel string, m proto.Message) {
	e.t.Helper()
	data, ok := e.backend.object(rel)
	if !ok {
		e.t.Fatalf("psEnv.decode: no %s", rel)
	}
	if err := proto.Unmarshal(data, m); err != nil {
		e.t.Fatalf("psEnv.decode(%s): %v", rel, err)
	}
}

// authorization completes body, the operator's authorization of its target generation and origin, for members,
// signs it with signer and seeds it under dir.
func (e *psEnv) authorization(signer *psSigner, dir string, body *storage.AuthorizationBody, members []*storage.Member) model.ObjectRef {
	e.t.Helper()
	now := time.Now().UTC().Truncate(time.Second)
	body.FormatVersion, body.AuthorizationId = 1, uuid.New().String()
	body.Catalog = &storage.Scope{Account: psAccount, Container: psContainer, Prefix: psPrefix}
	body.MemberSetSha256 = psHex(psDigest(e.t, "member_set", &storage.MemberSetPreimage{FormatVersion: 1, Members: members}))
	body.IssuedBy, body.Reason = psPB(e.operator), "cluster publication gate "+dir
	body.IssuedAt, body.NotBefore = timestamppb.New(now.Add(-time.Minute)), timestamppb.New(now.Add(-time.Minute))
	body.ExpiresAt = timestamppb.New(now.Add(time.Hour))
	record := &storage.AuthorizationRecord{FormatVersion: 1, Body: body, Signature: proto.String(signer.sign(e.t, body))}
	return e.seed("control/"+dir+"/"+body.GetAuthorizationId()+".pb", record)
}

// tryBootstrap seeds a genesis whose one member is node-a, authorized by signer, and bootstraps s from it.
func (e *psEnv) tryBootstrap(s *catalog.Store, signer *psSigner) (catalog.View, error) {
	e.t.Helper()
	generation := model.GenerationID(uuid.New())
	members := []*storage.Member{psMember("node-a", 1)}
	body := &storage.AuthorizationBody{
		TargetGeneration: generation.String(), Origin: &storage.AuthorizationBody_Genesis{Genesis: &storage.GenesisOrigin{}},
	}
	auth, digest := e.authorization(signer, "genesis", body, members), body.GetMemberSetSha256()
	record := e.seed("control/generations/"+generation.String()+"/<sha256>.pb", &storage.GenerationRecord{
		FormatVersion: 1, Generation: generation.String(), Origin: &storage.GenerationRecord_Genesis{Genesis: &storage.GenesisOrigin{}},
		Authorization: psRef(auth), MemberSetSha256: digest, Members: psClone(members),
		CreatedAt: timestamppb.New(time.Now().UTC().Truncate(time.Second)),
	})
	e.members[generation] = members
	v, err := s.Bootstrap(e.t.Context(), catalog.GenesisArgs{Authorization: auth, Generation: record, Snapshot: model.SnapshotID(uuid.New())})
	if err != nil {
		return catalog.View{}, err
	}
	e.first[generation] = e.snapshotRef(v)
	return v, nil
}

func psClone[M proto.Message](in []M) []M {
	out := make([]M, len(in))
	for i, m := range in {
		out[i] = proto.Clone(m).(M)
	}
	return out
}

// tableObjects seeds a worker's table objects of name, a metadata file through its manifest list and manifest to one
// data file, and returns the metadata's reference. Without metadata the metadata file is not stored.
func (e *psEnv) tableObjects(name model.TableName, metadata bool) model.ObjectRef {
	e.t.Helper()
	sum := sha256.Sum256([]byte(uuid.New().String()))
	dir := "tables/" + name.Namespace() + "/" + name.Name() + "/attempts/" + hex.EncodeToString(sum[:]) + "/1/"
	add := func(rel string, data []byte) model.ObjectRef { return e.backend.seed(e.t, dir+rel, data) }
	id := func() string { return uuid.New().String() }
	data := add("data/"+id()+".parquet", psObject("data"))
	manifest := add("metadata/"+id()+"-m0.avro", psObject("manifest", data))
	list := add("metadata/snap-"+id()+".avro", psObject("manifest-list", manifest))
	raw := psObject("metadata", list)
	rel := dir + "metadata/00001-" + id() + ".metadata.json"
	if !metadata {
		return model.ObjectRef{Location: psLocation(rel), Digest: sha256.Sum256(raw), Size: int64(len(raw))}
	}
	return e.backend.seed(e.t, rel, raw)
}

// execute freezes p's Execute of ops that declares writes.
func (e *psEnv) execute(p model.Principal, writes immutable.Slice[model.TableName], ops ...*pb.Operation) model.FrozenCommand {
	e.t.Helper()
	req := &pb.ExecuteTransactionRequest{
		Version: 1, IdempotencyKey: "ps-" + uuid.New().String(), Deadline: timestamppb.New(time.Now().Add(9 * time.Minute)), Operations: ops,
	}
	for _, w := range writes.All() {
		req.WriteSet = append(req.WriteSet, psIdent(w))
	}
	r, err := model.FreezeRequest(e.t.Context(), p, req)
	if err != nil {
		e.t.Fatalf("psEnv.execute: FreezeRequest: %v", err)
	}
	cmd, err := model.FreezeExecute(e.t.Context(), r)
	if err != nil {
		e.t.Fatalf("psEnv.execute: FreezeExecute: %v", err)
	}
	return cmd
}

// tryCreate has p create both tables, each from a worker's fresh table objects and owned by the generation's first
// member at epoch 1, and publishes the create. Without metadata a table's metadata file is not stored; flip
// misstates the orders table's metadata digest.
func (e *psEnv) tryCreate(s *catalog.Store, p model.Principal, cred auth.Credential, metadata, flip bool) error {
	e.t.Helper()
	base, err := s.Current(e.t.Context())
	if err != nil {
		return err
	}
	generation := base.Snapshot.GetGeneration()
	acl := []model.Grant{{Principal: p, Permission: pb.TablePermission_TABLE_PERMISSION_READ_WRITE}}
	tables := base.Snapshot.GetTables().Copy()
	var ops []*pb.Operation
	for _, name := range psNames.All() {
		ops = append(ops, &pb.Operation{Operation: &pb.Operation_Create{Create: &pb.CreateTable{
			Table: psIdent(name), Acl: []*pb.Grant{{Principal: psPB(p), Permission: pb.TablePermission_TABLE_PERMISSION_READ_WRITE}},
			Schema: &pb.Schema{Fields: []*pb.Field{{
				Id: 1, Name: "id", Required: true, Type: &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}},
			}}},
		}}})
		ref := e.tableObjects(name, metadata)
		if flip && name == psOrders {
			ref.Digest[0] ^= 1
		}
		t := model.Table{Name: name, ID: model.TableID(uuid.New()), Metadata: ref, Owner: psOwner(e.members[generation][0], generation, 1), ACL: acl}
		tables[name] = t.Immutable()
	}
	cand := catalog.CatalogState{
		Tables: immutable.NewMap(tables), CreateGrants: base.Snapshot.GetCreateGrants(), Generation: generation,
		GenerationProof: base.Snapshot.GetGenerationProof(),
	}
	return e.publish(s, e.execute(p, psNames, ops...), cred, cand)
}

// states returns the table states of tables, none of which has constraints or indexes, and their table-state and
// constraint-graph digests.
func (e *psEnv) states(tables immutable.Map[model.TableName, model.ImTable]) (map[model.TableID]*storage.TableState, string, model.Digest) {
	e.t.Helper()
	states := map[model.TableID]*storage.TableState{}
	pre := &storage.TableStatePreimage{FormatVersion: 1}
	graph := &storage.ConstraintGraphPreimage{FormatVersion: 1}
	for _, tb := range tables.All() {
		id := tb.GetID().String()
		cs := psDigest(e.t, "constraint_set", &storage.ConstraintSetPreimage{FormatVersion: 1, TableUuid: id})
		st := &storage.TableState{
			TableUuid: id, Metadata: psRef(tb.GetMetadata()), ConstraintsSha256: psHex(cs),
			IndexDescriptorsSha256: psHex(psDigest(e.t, "index_descriptors", &storage.IndexDescriptorsPreimage{FormatVersion: 1, TableUuid: id})),
		}
		states[tb.GetID()] = st
		pre.Tables = append(pre.Tables, st)
		graph.Tables = append(graph.Tables, &storage.TableConstraintSet{TableUuid: id, ConstraintSetSha256: psHex(cs)})
	}
	slices.SortFunc(pre.Tables, func(a, b *storage.TableState) int { return strings.Compare(a.GetTableUuid(), b.GetTableUuid()) })
	slices.SortFunc(graph.Tables, func(a, b *storage.TableConstraintSet) int { return strings.Compare(a.GetTableUuid(), b.GetTableUuid()) })
	return states, psHex(psDigest(e.t, "table_state", pre)), psDigest(e.t, "constraint_graph", graph)
}

// plan is the plan of a command on base that publishes cand and writes exactly the tables cand creates, the only
// writes the fixture's commands declare.
func (e *psEnv) plan(base catalog.View, cand catalog.CatalogState) catalog.ExecutionPlan {
	e.t.Helper()
	bindings := map[model.TableName]model.TableID{}
	defs := map[model.TableID]model.Digest{}
	var ids []model.TableID
	for name, t := range cand.Tables.All() {
		if _, ok := base.Snapshot.GetTables().Get(name); ok {
			continue
		}
		bindings[name] = t.GetID()
		defs[t.GetID()] = psDigest(e.t, "constraint_set", &storage.ConstraintSetPreimage{FormatVersion: 1, TableUuid: t.GetID().String()})
		ids = append(ids, t.GetID())
	}
	slices.SortFunc(ids, model.TableID.Compare)
	_, _, graph := e.states(cand.Tables)
	return catalog.ExecutionPlan{
		Sets:     model.EffectiveSets{Writes: immutable.NewSlice(ids), Definitions: immutable.NewMap(defs)},
		Bindings: immutable.NewMap(bindings), ConstraintGraph: graph,
	}
}

// publish identifies, reserves and pins cmd as a writer of its plan on s's current catalog, seeds its worker's
// uploads, a VALID validation of exactly the change from the pinned base's table states to cand's and an empty
// inventory, prepares and commits it, and releases its reservation. It returns the first error, or an error if the
// commit did not commit.
func (e *psEnv) publish(s *catalog.Store, cmd model.FrozenCommand, cred auth.Credential, cand catalog.CatalogState) error {
	e.t.Helper()
	ctx, now := e.t.Context(), time.Now()
	base, err := s.Current(ctx)
	if err != nil {
		return err
	}
	plan := e.plan(base, cand)
	id, err := s.Identify(ctx, catalog.IdentityArgs{Command: cmd, Credential: cred, Deadline: now.Add(5 * time.Minute)})
	if err != nil {
		return err
	}
	ticket, err := s.Reserve(ctx, catalog.ReserveArgs{Identity: id, Command: cmd, Credential: cred, Deadline: now.Add(4 * time.Minute)})
	if err != nil {
		return err
	}
	defer func() {
		if err := s.ReleaseReservation(context.WithoutCancel(ctx), ticket); err != nil {
			e.t.Errorf("psEnv.publish: ReleaseReservation: %v", err)
		}
	}()
	pinned, err := s.Pin(ctx, catalog.PinArgs{
		Kind: catalog.PinWriter, Deadline: now.Add(3 * time.Minute), Credential: cred, Identity: &id, Command: cmd, Plan: &plan,
		Reservation: &ticket,
	})
	if err != nil {
		return err
	}
	n := uint64(pinned.Registration.Attempt)
	dir := "transactions/" + string(id.Transaction) + "/attempts/" + strconv.FormatUint(n, 10) + "/"
	intent := &storage.IntentRecord{}
	e.decode(dir+"intent.pb", intent)
	before, bs, _ := e.states(pinned.View.Snapshot.GetTables())
	after, as, _ := e.states(cand.Tables)
	v := &storage.ValidationRecord{
		FormatVersion: 1, ValidatorVersion: 1, State: storage.ValidationState_VALIDATION_STATE_VALID,
		Mode: storage.ValidationMode_VALIDATION_MODE_CONTROL, TransactionId: string(id.Transaction), AttemptId: n,
		RequestDigest: intent.GetRequestDigest(), Base: intent.GetBase(), BaseTableStateSha256: bs, FinalTableStateSha256: as,
		ConstraintGraphSha256: intent.GetConstraintGraphSha256(), EffectiveReads: intent.GetEffectiveReads(),
		EffectiveWrites: intent.GetEffectiveWrites(), ValidatedAt: timestamppb.New(now),
	}
	var ids []model.TableID
	for tid := range before {
		ids = append(ids, tid)
	}
	for tid := range after {
		if before[tid] == nil {
			ids = append(ids, tid)
		}
	}
	slices.SortFunc(ids, model.TableID.Compare)
	for _, tid := range ids {
		if !proto.Equal(before[tid], after[tid]) {
			v.ValidatedTables = append(v.ValidatedTables, &storage.ValidatedTable{TableUuid: tid.String(), Before: before[tid], After: after[tid]})
		}
	}
	if len(v.ValidatedTables) != 0 {
		v.Mode = storage.ValidationMode_VALIDATION_MODE_DATA
	}
	validation := e.seed(dir+"validation.pb", v)
	inventory := e.seed(dir+"objects.pb", &storage.InventoryRecord{FormatVersion: 1, TransactionId: string(id.Transaction), AttemptId: n})
	pp, err := s.Prepare(ctx, catalog.PreparedArgs{
		Identity: id, Command: cmd, Pin: pinned, Reservation: ticket, Plan: plan, Candidate: cand, Inventory: inventory,
		Validation: validation, Result: immutable.NewSlice[model.Batch](nil),
	})
	if err != nil {
		return err
	}
	res, err := s.Commit(ctx, catalog.CommitArgs{Proposal: pp, Command: cmd, Credential: cred})
	switch {
	case err != nil:
		return err
	case res.Type() != model.TransactionResultTypeCommitted:
		return fmt.Errorf("commit of %s is %v, not committed", id.Transaction, res.Type())
	}
	return nil
}

// recover seeds the operator's recovery of s's current generation into a fresh one of members, whose first member
// owns every table at its current epoch plus one, and publishes it as the recovery's first snapshot.
func (e *psEnv) recover(s *catalog.Store, members []*storage.Member) catalog.View {
	e.t.Helper()
	base := e.current(s)
	prev, generation := base.Snapshot.GetGeneration(), model.GenerationID(uuid.New())
	activation := e.first[prev]
	body := &storage.AuthorizationBody{
		TargetGeneration: generation.String(),
		Origin: &storage.AuthorizationBody_Recovery{Recovery: &storage.AuthorizationPredecessor{
			Generation: prev.String(), ActivationSnapshot: proto.Clone(activation).(*storage.SnapshotRef),
		}},
	}
	auth, digest := e.authorization(e.signer, "recovery", body, members), body.GetMemberSetSha256()
	rec := &storage.GenerationRecord{
		FormatVersion: 1, Generation: generation.String(),
		Origin: &storage.GenerationRecord_Recovery{Recovery: &storage.GenerationPredecessor{
			Generation: prev.String(), ActivationSnapshot: proto.Clone(activation).(*storage.SnapshotRef),
			GenerationRecord: psRef(base.Snapshot.GetGenerationProof()),
		}},
		Authorization: psRef(auth), MemberSetSha256: digest, Members: psClone(members),
		CreatedAt: timestamppb.New(time.Now().UTC().Truncate(time.Second)),
	}
	tables := base.Snapshot.GetTables().Copy()
	names := slices.SortedFunc(maps.Keys(tables), func(a, b model.TableName) int {
		return cmp.Or(strings.Compare(a.Namespace(), b.Namespace()), strings.Compare(a.Name(), b.Name()))
	})
	for _, name := range names {
		t := tables[name]
		o := psOwner(members[0], generation, t.GetOwner().Epoch+1)
		rec.Assignments = append(rec.Assignments, &storage.TableAssignment{
			Table: &storage.TableID{Table: psIdent(name), TableUuid: t.GetID().String()},
			Owner: &pb.Owner{
				NodeId: string(o.Node), ProcessIncarnation: o.Incarnation, ReplicaId: o.ReplicaID, Endpoint: o.Endpoint,
				Generation: generation.String(), Epoch: o.Epoch,
			},
		})
		tables[name] = t.SetOwner(o)
	}
	record := e.seed("control/generations/"+generation.String()+"/<sha256>.pb", rec)
	e.members[generation] = members
	v, err := model.NewRecoverGeneration(e.t.Context(), auth)
	if err != nil {
		e.t.Fatalf("psEnv.recover: %v", err)
	}
	var c model.Command
	c.SetRecoverGeneration(v)
	cmd, err := model.FreezeInternal(e.t.Context(), model.InternalArgs{
		Principal: e.operator, Key: "ps-" + uuid.New().String(), Deadline: time.Now().Add(9 * time.Minute), Command: c,
	})
	if err != nil {
		e.t.Fatalf("psEnv.recover: %v", err)
	}
	cand := catalog.CatalogState{
		Tables: immutable.NewMap(tables), CreateGrants: base.Snapshot.GetCreateGrants(), Generation: generation, GenerationProof: record,
	}
	if err := e.publish(s, cmd, e.access.mint(e.operator), cand); err != nil {
		e.t.Fatalf("psEnv.recover: %v", err)
	}
	view := e.current(s)
	e.first[generation] = e.snapshotRef(view)
	return view
}

func (e *psEnv) current(s *catalog.Store) catalog.View {
	e.t.Helper()
	v, err := s.Current(e.t.Context())
	if err != nil {
		e.t.Fatalf("psEnv.current: %v", err)
	}
	return v
}

// snapshotRef is the stored reference of v's snapshot.
func (e *psEnv) snapshotRef(v catalog.View) *storage.SnapshotRef {
	e.t.Helper()
	rel := "catalog/snapshots/" + v.Snapshot.GetID().String() + ".pb"
	data, ok := e.backend.object(rel)
	if !ok {
		e.t.Fatalf("psEnv.snapshotRef: no %s", rel)
	}
	sum := sha256.Sum256(data)
	return &storage.SnapshotRef{
		SnapshotId: v.Snapshot.GetID().String(), Location: psLocation(rel), Sha256: hex.EncodeToString(sum[:]), Sequence: v.Snapshot.GetSequence(),
	}
}

// pointer returns the stored current pointer's body, or nil before a publication; a genesis pointer has sequence 0.
func (e *psEnv) pointer() *storage.PointerBody {
	e.t.Helper()
	if _, ok := e.backend.object("catalog/current.pb"); !ok {
		return nil
	}
	r := &storage.CurrentRecord{}
	e.decode("catalog/current.pb", r)
	if g := r.GetGenesis(); g != nil {
		return &storage.PointerBody{SnapshotId: g.GetSnapshotId(), SnapshotLocation: g.GetSnapshotLocation(), GenerationRecord: g.GetGenerationRecord()}
	}
	return r.GetPublished().GetBody()
}

// seq is the stored current pointer's sequence, unset if there is none.
func (e *psEnv) seq() isset.Uint64 {
	var s isset.Uint64
	if p := e.pointer(); p != nil {
		s = s.Set(p.GetSequence())
	}
	return s
}

// psHost is a run's raft host: lockedHost over the real adapter, which can lose the reply of one applied Command, as
// a proposal applied after its caller timed out loses its reply.
type psHost struct {
	locked *lockedHost

	mu   sync.Mutex
	lost int
	lose func(*raft.Command) bool
}

// loseNext loses the reply of the next applied Command that lose matches.
func (h *psHost) loseNext(lose func(*raft.Command) bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.lose = lose
}

func (h *psHost) GetNoOPSession(shard uint64) *client.Session { return h.locked.GetNoOPSession(shard) }

func (h *psHost) SyncRead(ctx context.Context, shard uint64, query any) (any, error) {
	return h.locked.SyncRead(ctx, shard, query)
}

func (h *psHost) SyncPropose(ctx context.Context, s *client.Session, cmd []byte) (sm.Result, error) {
	res, err := h.locked.SyncPropose(ctx, s, cmd)
	h.mu.Lock()
	defer h.mu.Unlock()
	if err != nil || res.Value != uint64(raft.Status_STATUS_APPLIED) || h.lose == nil {
		return res, err
	}
	c := &raft.Command{}
	if proto.Unmarshal(cmd, c) != nil || !h.lose(c) {
		return res, err
	}
	h.lose = nil
	h.lost++
	return sm.Result{}, dragonboat.ErrTimeout
}

// losses returns how many applied replies the host lost.
func (h *psHost) losses() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.lost
}

// state renders the adapter's machine.
func (h *psHost) state() string {
	h.locked.mu.Lock()
	defer h.locked.mu.Unlock()
	return stateOf(h.locked.adapter.machine)
}

func psProposes(c *raft.Command) bool  { return c.GetPropose() != nil }
func psActivates(c *raft.Command) bool { return c.GetActivatePending() != nil }

// psFault is a catalog boundary fault around one PublishOwnership.
type psFault uint8

const (
	psNoFault psFault = iota
	// psLoseReply loses the reply of a publication the Store made.
	psLoseReply
	// psCloseBefore closes the Store before the publication is asked of it.
	psCloseBefore
	// psCloseAfter closes the Store after it made the publication, whose reply is lost.
	psCloseAfter
)

// psCatalog is the publisher's catalog: the current real Store, which a reopen replaces, behind a boundary that
// counts the publisher's calls, can inject one psFault and can hold PublishOwnership calls at a psGate.
type psCatalog struct {
	e *psEnv

	mu                      sync.Mutex
	store                   *catalog.Store
	fault, reached          psFault
	gate                    *psGate
	ats, lookups, publishes int
	last                    catalog.OwnershipArgs
}

func (c *psCatalog) use(s *catalog.Store) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.store = s
}

func (c *psCatalog) arm(f psFault) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.fault = f
}

// hold passes every later PublishOwnership through g, or through none if g is nil.
func (c *psCatalog) hold(g *psGate) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.gate = g
}

// get returns the current Store, counting the call in count unless it is nil.
func (c *psCatalog) get(count *int) *catalog.Store {
	c.mu.Lock()
	defer c.mu.Unlock()
	if count != nil {
		*count++
	}
	return c.store
}

func (c *psCatalog) Current(ctx context.Context) (catalog.View, error) {
	return c.get(nil).Current(ctx)
}

func (c *psCatalog) At(ctx context.Context, id model.SnapshotID) (model.ImCatalogSnapshot, error) {
	return c.get(&c.ats).At(ctx, id)
}

func (c *psCatalog) Lookup(ctx context.Context, args catalog.LookupArgs) (model.Receipt, error) {
	return c.get(&c.lookups).Lookup(ctx, args)
}

func (c *psCatalog) PublishOwnership(ctx context.Context, args catalog.OwnershipArgs) (model.Receipt, error) {
	c.mu.Lock()
	s, fault, gate := c.store, c.fault, c.gate
	c.publishes++
	c.last, c.fault = args, psNoFault
	c.mu.Unlock()
	if gate != nil {
		if err := gate.pass(ctx, args.Key); err != nil {
			return model.Receipt{}, err
		}
	}
	if fault == psCloseBefore {
		c.e.close(s)
		c.reach(fault)
	}
	r, err := s.PublishOwnership(ctx, args)
	if gate != nil {
		gate.answered(r, err)
	}
	if err != nil || fault == psNoFault || fault == psCloseBefore {
		return r, err
	}
	if fault == psCloseAfter {
		c.e.close(s)
	}
	c.reach(fault)
	return model.Receipt{}, errors.E(ctx, errors.CatResource, errors.TypeTemporaryUnavailable, errors.New("the catalog's reply was lost"),
		errors.WithLogLevel(errors.LevelWarn))
}

func (c *psCatalog) reach(f psFault) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.reached = f
}

// faulted returns the fault the catalog reached.
func (c *psCatalog) faulted() psFault {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.reached
}

// counts returns the publisher's Lookup, PublishOwnership and At calls.
func (c *psCatalog) counts() [3]int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return [3]int{c.lookups, c.publishes, c.ats}
}

// psGate gathers the PublishOwnership calls of concurrent publishers: it forwards none to the Store until want calls
// arrived, then forwards each. It records what arrived and what reached the Store, the schedule's witness that the
// publishers asked for their publication together before the Store made any of it. A call that observes its ctx done
// while the gate is still unopened is not forwarded and fails as the ctx ended. An observed open gate wins even over a
// done ctx: such a call, the final arrival that opened the gate included, is forwarded with its ctx unchanged.
type psGate struct {
	want int
	// open is closed once want calls arrived.
	open chan struct{}

	mu sync.Mutex
	// keys are the idempotency keys of the calls that arrived, in arrival order.
	keys []string
	// first is how many calls had arrived when the first was forwarded to the Store.
	first int
	// forwarded are the calls forwarded to the Store, and committed those it answered with its committed attempt.
	forwarded, committed int
}

func newPSGate(want int) *psGate {
	return &psGate{want: want, open: make(chan struct{})}
}

// pass records the arrival of a call for key and waits, holding no lock, until want calls arrived or ctx ends.
func (g *psGate) pass(ctx context.Context, key string) error {
	g.mu.Lock()
	g.keys = append(g.keys, key)
	if len(g.keys) == g.want {
		close(g.open)
	}
	g.mu.Unlock()
	if _, r := chans.Get(ctx, g.open); r != chans.ResultClosed {
		return psContextError(ctx)
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.forwarded == 0 {
		g.first = len(g.keys)
	}
	g.forwarded++
	return nil
}

// answered records the Store's answer to a forwarded call.
func (g *psGate) answered(r model.Receipt, err error) {
	if err != nil || !psCommitted(r) {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	g.committed++
}

// witness returns the keys of the calls that arrived, how many had arrived when the first was forwarded, and how
// many were forwarded and answered with the committed attempt.
func (g *psGate) witness() (keys []string, first, forwarded, committed int) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return slices.Clone(g.keys), g.first, g.forwarded, g.committed
}

// psRun is one reassignment schedule. Its env created orders and items in genesis and recovered them into
// generation, of node-a and node-b, with node-a owning both; the real ownership machine of generation activated on
// that recovery's snapshot, its basis; and with node-a draining, every publisher plans to move both tables to
// node-b at the next epoch.
type psRun struct {
	t          *testing.T
	e          *psEnv
	host       *psHost
	catalog    *psCatalog
	basis      catalog.View
	generation model.GenerationID
	members    immutable.Slice[Member]
	next       immutable.Map[model.TableID, model.Owner]
	cred       auth.Credential
	deadline   time.Time
	// puts is the current pointer's writes before the schedule.
	puts int
}

func newPSRun(t *testing.T) *psRun {
	t.Helper()
	e := newPSEnv(t)
	s := e.open()
	if _, err := e.tryBootstrap(s, e.signer); err != nil {
		t.Fatalf("newPSRun: Bootstrap: %v", err)
	}
	if err := e.tryCreate(s, e.creator, e.access.mint(e.creator), true, false); err != nil {
		t.Fatalf("newPSRun: create: %v", err)
	}
	basis := e.recover(s, []*storage.Member{psMember("node-a", 1), psMember("node-b", 2)})
	tables := basis.Snapshot.GetTables()
	if tables.Len() != psNames.Len() {
		t.Fatalf("newPSRun: the basis has %d tables, want %d", tables.Len(), psNames.Len())
	}
	for _, name := range psNames.All() {
		if _, ok := tables.Get(name); !ok {
			t.Fatalf("newPSRun: the basis has no table %s", name)
		}
	}
	generation := basis.Snapshot.GetGeneration()
	adapter, err := newStateMachine(t.Context(), generation)
	if err != nil {
		t.Fatalf("newPSRun: newStateMachine: %v", err)
	}
	r := &psRun{
		t: t, e: e, host: &psHost{locked: &lockedHost{adapter: adapter}}, catalog: &psCatalog{e: e, store: s},
		basis: basis, generation: generation, cred: e.access.mint(controller),
		deadline: time.Now().Add(8 * time.Minute), puts: e.backend.puts("catalog/current.pb"),
	}
	activate, err := marshalRaft(t.Context(), &raft.Command{
		Version: raftFormat, GenerationUuid: generation.String(),
		Operation: &raft.Command_ActivateGeneration{ActivateGeneration: &raft.ActivateGeneration{Snapshot: wireEvidence(evidenceFor(t, basis.Snapshot))}},
	})
	if err != nil {
		t.Fatalf("newPSRun: %v", err)
	}
	ctx, cancel := contextOf(t, dated)
	defer cancel()
	if err := r.client().propose(ctx, activate); err != nil {
		t.Fatalf("newPSRun: activating generation %s: %v", generation, err)
	}
	var members []Member
	for i, m := range e.members[generation] {
		state := stateActive
		if i == 0 {
			state = stateDraining
		}
		members = append(members, Member{Owner: psOwner(m, generation, 0), RaftEndpoint: m.GetRaftEndpoint(), Weight: m.GetWeight(), State: state})
	}
	r.members = immutable.NewSlice(members)
	next := map[model.TableID]model.Owner{}
	for _, tb := range tables.All() {
		next[tb.GetID()] = psOwner(e.members[generation][1], generation, tb.GetOwner().Epoch+1)
	}
	r.next = immutable.NewMap(next)
	return r
}

func (r *psRun) client() *raftClient {
	r.t.Helper()
	c, err := newRaftClient(r.t.Context(), r.host, hostShard, r.generation)
	if err != nil {
		r.t.Fatalf("newRaftClient: %v", err)
	}
	return c
}

// publisher returns a new controller publisher of the run's generation over its catalog and a new raft client.
func (r *psRun) publisher() *publisher {
	r.t.Helper()
	p, err := newPublisher(r.t.Context(), publisherArgs{Generation: r.generation, Principal: controller, Catalog: r.catalog, Raft: r.client()})
	if err != nil {
		r.t.Fatalf("newPublisher: %v", err)
	}
	return p
}

// step runs one step of p.
func (r *psRun) step(p *publisher) (stepResult, error) {
	ctx, cancel := contextOf(r.t, dated)
	defer cancel()
	return p.step(ctx, stepArgs{Credential: r.cred, Deadline: r.deadline, Members: r.members})
}

// reopen replaces the publisher's Store with a new process's Store on the same scope.
func (r *psRun) reopen() { r.catalog.use(r.e.open()) }

// replay asks the Store for the last publication again, which must answer with its one committed attempt and
// publish nothing.
func (r *psRun) replay() {
	r.t.Helper()
	puts := r.e.backend.puts("catalog/current.pb")
	r.catalog.mu.Lock()
	s, args := r.catalog.store, r.catalog.last
	r.catalog.mu.Unlock()
	got, err := s.PublishOwnership(r.t.Context(), args)
	if err != nil || !psCommitted(got) {
		r.t.Fatalf("psRun.replay: got attempt %d, state %v, %v, want the committed attempt 1", got.Attempt, got.State.Type(), err)
	}
	if n := r.e.backend.puts("catalog/current.pb"); n != puts {
		r.t.Fatalf("psRun.replay: the current pointer was written %d times, want none", n-puts)
	}
}

// psCommitted reports whether r is a committed receipt of the one attempt.
func psCommitted(r model.Receipt) bool {
	if r.Attempt != soleAttempt || r.State.Type() != model.ExecutionResultTypePublicationComplete {
		return false
	}
	outcome := r.State.PublicationComplete().Outcome
	return outcome.Type() == model.TransactionResultTypeCommitted
}

// recoverAfter recovers the catalog from the run's generation into a successor of node-b alone.
func (r *psRun) recoverAfter() {
	r.t.Helper()
	r.catalog.mu.Lock()
	s := r.catalog.store
	r.catalog.mu.Unlock()
	r.e.recover(s, []*storage.Member{psMember("node-b", 2)})
}

// activated is the machine after the run's one proposal activated own, its publication.
func (r *psRun) activated(own model.ImCatalogSnapshot) string {
	return stateOf(&machine{
		generation: r.generation, anchor: evidenceFor(r.t, own).snapshot, active: r.next, revision: 1, activated: 1,
	})
}

// pending is the machine with the run's one proposal pending on its basis.
func (r *psRun) pending() string {
	ev := evidenceFor(r.t, r.basis.Snapshot)
	return stateOf(&machine{
		generation: r.generation, anchor: ev.snapshot, active: ev.owners, revision: 1,
		pending: &proposal{revision: 1, basis: basis{evidence: ev, record: refOf(r.basis.Pointer.Snapshot)}, next: r.next},
	})
}
