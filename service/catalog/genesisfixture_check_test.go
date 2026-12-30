package catalog_test

// These are checks of the secure test fixtures in genesisfixture_test.go. They are not runtime acceptance tests:
// no catalog runtime runs here.

import (
	"bytes"
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"
	"uuid"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// genesisObserved is a manual clock reading with a fraction of a second, which fixtures truncate.
var genesisObserved = time.Date(2026, time.October, 25, 12, 0, 0, 250_000_000, time.UTC)

func genesisErrIs(err error, want errors.Type) bool {
	got, ok := errors.AsType[errors.Error](err)
	return ok && got.Type == want
}

// genesisReader reads objects by name relative to the scope prefix.
func genesisReader(objects []genesisObject) func(string) ([]byte, bool) {
	stored := map[string][]byte{}
	for _, o := range objects {
		stored[o.Rel] = o.Raw
	}
	return func(rel string) ([]byte, bool) {
		raw, ok := stored[rel]
		return raw, ok
	}
}

func TestGenesisSignature(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	signer, other := newTestSigner(t), newTestSigner(t)
	g := newGenesisFixture(t, signer, genesisObserved, genesisOptions{})
	payload, err := semanticPayload("authorization", g.Auth.Body)
	if err != nil {
		t.Fatal(err)
	}
	kid, authentic := signer.kid, g.Auth.GetSignature()
	parts := strings.Split(authentic, ".")
	protected, signature := parts[0], parts[2]
	const alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
	last := strings.IndexByte(alphabet, signature[len(signature)-1])
	domain := len("iceflow/authorization/1")
	signed := func(header string, payload []byte) *string {
		s := signer.signRaw([]byte(header), payload)
		return &s
	}
	str := func(s string) *string { return &s }
	revoked := func() *testTrust {
		tr := newTestTrust(signer)
		tr.revoke(kid)
		return tr
	}

	tests := []struct {
		name     string
		trust    func() *testTrust
		sig      *string
		unsigned bool
		body     func(*storage.AuthorizationBody)
		wantErr  bool
	}{
		{name: "Success: authentic genesis signature"},
		{name: "Success: trust holding other keys too", trust: func() *testTrust { return newTestTrust(other, signer) }},
		{name: "Error: no signature policy", trust: func() *testTrust { return nil }, wantErr: true},
		{name: "Error: policy trusting no keys", trust: func() *testTrust { return newTestTrust() }, wantErr: true},
		{name: "Error: unsigned authorization", unsigned: true, wantErr: true},
		{name: "Error: empty signature", sig: str(""), wantErr: true},
		{name: "Error: reason changed after signing", body: func(b *storage.AuthorizationBody) { b.Reason += "!" }, wantErr: true},
		{
			name: "Error: prefix changed after signing", wantErr: true,
			body: func(b *storage.AuthorizationBody) { b.Catalog.Prefix = "other" },
		},
		{
			name: "Error: target generation changed after signing", wantErr: true,
			body: func(b *storage.AuthorizationBody) { b.TargetGeneration = uuid.New().String() },
		},
		{
			name: "Error: expiry extended after signing", wantErr: true,
			body: func(b *storage.AuthorizationBody) {
				b.ExpiresAt = timestamppb.New(b.ExpiresAt.AsTime().Add(time.Second))
			},
		},
		{
			name: "Error: issuer changed after signing", wantErr: true,
			body: func(b *storage.AuthorizationBody) { b.IssuedBy = testPBPrincipal(newTestPrincipal()) },
		},
		{name: "Error: alg none", sig: signed(`{"alg":"none","kid":"`+kid+`"}`, payload), wantErr: true},
		{
			name: "Error: alg none without a signature", wantErr: true,
			sig: str(jwsBase64.EncodeToString([]byte(`{"alg":"none","kid":"`+kid+`"}`)) + ".."),
		},
		{name: "Error: crit and b64 members", sig: signed(`{"alg":"EdDSA","kid":"`+kid+`","crit":["b64"],"b64":false}`, payload), wantErr: true},
		{name: "Error: b64 member", sig: signed(`{"alg":"EdDSA","kid":"`+kid+`","b64":true}`, payload), wantErr: true},
		{name: "Error: jku remote key URL", sig: signed(`{"alg":"EdDSA","kid":"`+kid+`","jku":"https://keys.invalid/jwks"}`, payload), wantErr: true},
		{name: "Error: x5u remote key URL", sig: signed(`{"alg":"EdDSA","kid":"`+kid+`","x5u":"https://keys.invalid/x5c"}`, payload), wantErr: true},
		{
			name: "Error: embedded jwk", wantErr: true,
			sig: signed(`{"alg":"EdDSA","kid":"`+kid+`","jwk":{"kty":"OKP","crv":"Ed25519","x":"`+jwsBase64.EncodeToString(signer.pub)+`"}}`, payload),
		},
		{name: "Error: duplicate kid member", sig: signed(`{"alg":"EdDSA","kid":"`+kid+`","kid":"`+kid+`"}`, payload), wantErr: true},
		{name: "Error: escaped duplicate alg member", sig: signed(`{"alg":"EdDSA","\u0061lg":"EdDSA","kid":"`+kid+`"}`, payload), wantErr: true},
		{name: "Error: missing kid", sig: signed(`{"alg":"EdDSA"}`, payload), wantErr: true},
		{name: "Error: numeric kid", sig: signed(`{"alg":"EdDSA","kid":7}`, payload), wantErr: true},
		{name: "Error: header is an array", sig: signed(`["EdDSA","`+kid+`"]`, payload), wantErr: true},
		{name: "Error: data after the header object", sig: signed(`{"alg":"EdDSA","kid":"`+kid+`"}{}`, payload), wantErr: true},
		{name: "Error: unknown kid", sig: str(other.sign(t, g.Auth.Body)), wantErr: true},
		{name: "Error: trusted kid signed by another key", sig: str(other.signRaw(signer.header(), payload)), wantErr: true},
		{name: "Error: revoked kid", trust: revoked, wantErr: true},
		{
			name: "Error: key trusted only for another algorithm", wantErr: true,
			trust: func() *testTrust {
				tr := newTestTrust()
				tr.trustAs(kid, "ES256", signer.pub)
				return tr
			},
		},
		{name: "Error: padded signature", sig: str(authentic + "=="), wantErr: true},
		{
			name: "Error: signature with nonzero trailing bits", wantErr: true,
			sig: str(protected + ".." + signature[:len(signature)-1] + string(alphabet[last^1])),
		},
		{name: "Error: line break inside the signature", sig: str(protected + ".." + signature[:40] + "\n" + signature[40:]), wantErr: true},
		{name: "Error: attached payload", sig: str(protected + "." + jwsBase64.EncodeToString(payload) + "." + signature), wantErr: true},
		{name: "Error: two segments", sig: str(protected + "." + signature), wantErr: true},
		{
			name: "Error: JSON serialization with an unprotected header", wantErr: true,
			sig: str(`{"protected":"` + protected + `","header":{"kid":"` + kid + `"},"signature":"` + signature + `"}`),
		},
		{
			name: "Error: signature in another domain", wantErr: true,
			sig: signed(string(signer.header()), append([]byte("iceflow/authorization/2"), payload[domain:]...)),
		},
		{name: "Error: signature over the body without its domain", sig: signed(string(signer.header()), payload[domain+1:]), wantErr: true},
	}

	for _, test := range tests {
		tr := newTestTrust(signer)
		if test.trust != nil {
			tr = test.trust()
		}
		rec := proto.Clone(g.Auth).(*storage.AuthorizationRecord)
		if test.sig != nil {
			rec.Signature = test.sig
		}
		if test.unsigned {
			rec.Signature = nil
		}
		if test.body != nil {
			test.body(rec.Body)
		}
		err := tr.verify(ctx, rec)
		switch {
		case err == nil && test.wantErr:
			t.Errorf("TestGenesisSignature(%s): got err == nil, want err != nil", test.name)
			continue
		case err != nil && !test.wantErr:
			t.Errorf("TestGenesisSignature(%s): got err == %v, want err == nil", test.name, err)
			continue
		case err != nil:
			if !genesisErrIs(err, errors.TypeUnauthorized) {
				t.Errorf("TestGenesisSignature(%s): got err == %v, want type %v", test.name, err, errors.TypeUnauthorized)
			}
			continue
		}
		if log := tr.verifications(); len(log) != 1 || log[0].Kid != kid || !bytes.Equal(log[0].Payload, payload) {
			t.Errorf("TestGenesisSignature(%s): got verifications %+v, want one by %s over the oracle payload", test.name, log, kid)
		}
	}
}

// checkGenesisFixture checks one fixture and its initialized graph. seen collects UUIDs across fixtures.
func checkGenesisFixture(ctx context.Context, trust *testTrust, g *genesisFixture, gr genesisGraph, opts genesisOptions,
	committedAt time.Time, seen map[string]bool) error {
	body := g.Auth.Body
	ids := []string{body.AuthorizationId, g.Gen.Generation, gr.SnapshotID, g.Issuer.TenantID, g.Issuer.SubjectID}
	for _, m := range g.Members.Members {
		ids = append(ids, m.ProcessIncarnation)
	}
	for _, id := range ids {
		if id == uuid.Nil().String() || seen[id] {
			return fmt.Errorf("UUID %s is nil or reused", id)
		}
		seen[id] = true
	}
	opts = opts.defaults()
	digest, err := hsem("member_set", g.Members)
	if err != nil {
		return err
	}
	at := genesisObserved.Truncate(time.Second)
	switch {
	case len(g.Members.Members) != opts.Members || len(g.Gen.Members) != opts.Members:
		return fmt.Errorf("%d members, want %d", len(g.Gen.Members), opts.Members)
	case body.MemberSetSha256 != digest || g.Gen.MemberSetSha256 != digest:
		return errors.New("member digests differ from the oracle digest of the member set")
	case !proto.Equal(body.Catalog, g.Scope) || g.Scope.Account != opts.Account ||
		g.Scope.Container != opts.Container || g.Scope.Prefix != opts.Prefix:
		return errors.New("authorization scope differs from the requested scope")
	case body.TargetGeneration != g.Gen.Generation || !proto.Equal(g.Gen.Authorization, g.AuthObject.ref()):
		return errors.New("generation and authorization are not bound to each other")
	case !g.Observed.Equal(at) || !g.Gen.CreatedAt.AsTime().Equal(at):
		return fmt.Errorf("observation %v, want %v", g.Observed, at)
	case !body.NotBefore.AsTime().Equal(at.Add(opts.NotBefore)) || !body.ExpiresAt.AsTime().Equal(at.Add(opts.ExpiresAt)) ||
		!body.IssuedAt.AsTime().Equal(at.Add(min(opts.NotBefore, 0))):
		return errors.New("validity window does not derive from the observation")
	}
	rels := []string{
		"control/genesis/" + body.AuthorizationId + ".pb",
		"control/generations/" + g.Gen.Generation + "/" + g.GenObject.Sha256 + ".pb",
		"control/genesis/receipts/" + gr.Receipt.Sha256 + ".pb",
		"catalog/snapshots/" + gr.SnapshotID + ".pb",
		"catalog/current.pb", "control/lifetimes.pb", "control/publication", "maintenance/gc-lease",
	}
	if len(gr.Objects) != len(rels) {
		return fmt.Errorf("%d objects, want %d", len(gr.Objects), len(rels))
	}
	for i, o := range gr.Objects {
		switch {
		case o.Rel != rels[i]:
			return fmt.Errorf("object %d is %s, want %s", i, o.Rel, rels[i])
		case o.Location != genesisLocation(g.Scope, o.Rel):
			return fmt.Errorf("%s: location %s", o.Rel, o.Location)
		case sha(o.Raw) != o.Sha256:
			return fmt.Errorf("%s: SHA-256 is not of the stored bytes", o.Rel)
		case o.Mutable != (o.Rel == "catalog/current.pb" || o.Rel == "control/lifetimes.pb"):
			return fmt.Errorf("%s: mutable %v", o.Rel, o.Mutable)
		case o.Msg == nil && len(o.Raw) != 0:
			return fmt.Errorf("%s: lease anchor has bytes", o.Rel)
		case o.Msg == nil:
			continue
		}
		decoded := o.Msg.ProtoReflect().New().Interface()
		if err := decodeStrict(o.Raw, decoded); err != nil {
			return fmt.Errorf("%s: %w", o.Rel, err)
		}
		if !proto.Equal(decoded, o.Msg) {
			return fmt.Errorf("%s: stored bytes decode to another record", o.Rel)
		}
		if err := checkFixtureMessage(decoded); err != nil {
			return fmt.Errorf("%s: %w", o.Rel, err)
		}
	}
	if in := g.inputs(); len(in) != 2 || in[0].Rel != rels[0] || in[1].Rel != rels[1] {
		return errors.New("inputs are not the authorization and generation")
	}
	var snapshotDigest model.Digest
	if _, err := hex.Decode(snapshotDigest[:], []byte(gr.Snapshot.Sha256)); err != nil {
		return err
	}
	snapshot, err := catalog.DecodeSnapshot(ctx, gr.Snapshot.Raw, snapshotDigest)
	switch {
	case err != nil:
		return fmt.Errorf("production snapshot codec: %w", err)
	case snapshot.GetID().String() != gr.SnapshotID || snapshot.GetSequence() != 0 ||
		snapshot.GetGeneration().String() != g.Gen.Generation || !snapshot.GetCommittedAt().Equal(committedAt):
		return errors.New("production snapshot codec decodes another genesis snapshot")
	}
	if err := checkGenesisStore(ctx, trust, g.Scope, genesisReader(gr.Objects)); err != nil {
		return err
	}
	if err := checkGenesisStore(ctx, trust, g.Scope, genesisReader(g.inputs())); err == nil {
		return errors.New("Bootstrap inputs alone pass as an initialized catalog")
	}
	return trust.verify(ctx, g.Auth)
}

func TestGenesisFixture(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	signer := newTestSigner(t)
	trust := newTestTrust(signer)

	tests := []struct {
		name        string
		opts        genesisOptions
		committedAt time.Time
	}{
		{name: "Success: default scope and one bootstrap member", committedAt: genesisObserved},
		{
			name:        "Success: custom scope and three bootstrap members",
			opts:        genesisOptions{Account: "acct01", Container: "cat-a", Prefix: "x/y", Members: 3},
			committedAt: genesisObserved.Add(time.Minute),
		},
		{name: "Success: logical commit time far after the observation", committedAt: time.Date(2099, 1, 2, 3, 4, 5, 6, time.UTC)},
		{name: "Success: logical commit time long before the observation", committedAt: time.Date(2001, 1, 1, 0, 0, 0, 0, time.UTC)},
		{
			name:        "Success: validity window opening after the observation",
			opts:        genesisOptions{NotBefore: time.Hour, ExpiresAt: 2 * time.Hour},
			committedAt: genesisObserved,
		},
		{
			name:        "Success: validity window closing a minute after the observation",
			opts:        genesisOptions{ExpiresAt: time.Minute},
			committedAt: genesisObserved,
		},
	}

	seen := map[string]bool{}
	for _, test := range tests {
		g := newGenesisFixture(t, signer, genesisObserved, test.opts)
		gr := g.initialized(t, test.committedAt)
		if err := checkGenesisFixture(ctx, trust, g, gr, test.opts, test.committedAt, seen); err != nil {
			t.Errorf("TestGenesisFixture(%s): got err == %v, want a coherent fixture", test.name, err)
		}
	}
}

func TestGenesisStoreCheck(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	signer, other := newTestSigner(t), newTestSigner(t)
	trust := newTestTrust(signer)
	wrong := sha([]byte("not the expected digest"))
	fault := func(change func(proto.Message)) genesisOptions { return genesisOptions{Fault: change} }

	tests := []struct {
		name   string
		signer *testSigner
		opts   genesisOptions
		scope  func(*storage.Scope)
		tamper func(store map[string][]byte, g *genesisFixture, gr genesisGraph)
		// relocate moves inputs before the graph is built, so every reference to them stays coherent.
		relocate func(g *genesisFixture)
		// authDigest reports a fault that changes the authorized member digest itself.
		authDigest bool
		// wantErr expects the check to reject the graph.
		wantErr bool
	}{
		{name: "Success: coherent initialized graph"},
		{
			name:    "Error: no current pointer",
			tamper:  func(s map[string][]byte, _ *genesisFixture, _ genesisGraph) { delete(s, "catalog/current.pb") },
			wantErr: true,
		},
		{
			name:    "Error: no lifetime registry",
			tamper:  func(s map[string][]byte, _ *genesisFixture, _ genesisGraph) { delete(s, "control/lifetimes.pb") },
			wantErr: true,
		},
		{
			name:    "Error: no publication lease anchor",
			tamper:  func(s map[string][]byte, _ *genesisFixture, _ genesisGraph) { delete(s, "control/publication") },
			wantErr: true,
		},
		{
			name:    "Error: GC lease anchor has bytes",
			tamper:  func(s map[string][]byte, _ *genesisFixture, _ genesisGraph) { s["maintenance/gc-lease"] = []byte{0} },
			wantErr: true,
		},
		{
			name: "Error: registry past revision zero",
			opts: fault(func(m proto.Message) {
				if v, ok := m.(*storage.LifetimesRecord); ok {
					v.Revision = 1
				}
			}),
			wantErr: true,
		},
		{
			name: "Error: snapshot bytes replaced after the pointer was written",
			tamper: func(s map[string][]byte, _ *genesisFixture, gr genesisGraph) {
				changed := proto.Clone(gr.Snapshot.Msg).(*storage.SnapshotRecord)
				changed.GetGenesis().CommittedAt = timestamppb.New(genesisObserved.Add(time.Second))
				s[gr.Snapshot.Rel], _ = proto.Marshal(changed)
			},
			wantErr: true,
		},
		{
			name: "Error: generation bytes replaced at its content address",
			tamper: func(s map[string][]byte, g *genesisFixture, _ genesisGraph) {
				changed := proto.Clone(g.Gen).(*storage.GenerationRecord)
				changed.CreatedAt = timestamppb.New(genesisObserved.Add(time.Second))
				s[g.GenObject.Rel], _ = proto.Marshal(changed)
			},
			wantErr: true,
		},
		{
			name: "Error: authorization bytes replaced by an unsigned copy",
			tamper: func(s map[string][]byte, g *genesisFixture, _ genesisGraph) {
				changed := proto.Clone(g.Auth).(*storage.AuthorizationRecord)
				changed.Signature = nil
				s[g.AuthObject.Rel], _ = proto.Marshal(changed)
			},
			wantErr: true,
		},
		{name: "Error: coherent graph with an unsigned authorization", opts: genesisOptions{Unsigned: true}, wantErr: true},
		{name: "Error: coherent graph signed by an untrusted key", signer: other, wantErr: true},
		{name: "Error: checked for another account", scope: func(s *storage.Scope) { s.Account = "otheraccount" }, wantErr: true},
		{name: "Error: checked under another prefix", scope: func(s *storage.Scope) { s.Prefix = "other" }, wantErr: true},
		{
			name: "Error: both records carry a digest that is not of the members",
			opts: fault(func(m proto.Message) {
				switch v := m.(type) {
				case *storage.AuthorizationBody:
					v.MemberSetSha256 = wrong
				case *storage.GenerationRecord:
					v.MemberSetSha256 = wrong
				}
			}),
			authDigest: true,
			wantErr:    true,
		},
		{
			name: "Error: authorized member digest differs from the generation's",
			opts: fault(func(m proto.Message) {
				if v, ok := m.(*storage.AuthorizationBody); ok {
					v.MemberSetSha256 = wrong
				}
			}),
			authDigest: true,
			wantErr:    true,
		},
		{
			name: "Error: authorization targets another generation",
			opts: fault(func(m proto.Message) {
				if v, ok := m.(*storage.AuthorizationBody); ok {
					v.TargetGeneration = uuid.New().String()
				}
			}),
			wantErr: true,
		},
		{
			name: "Error: snapshot names another cluster generation",
			opts: fault(func(m proto.Message) {
				if v, ok := m.(*storage.SnapshotRecord); ok {
					v.GetGenesis().ClusterGeneration = uuid.New().String()
				}
			}),
			wantErr: true,
		},
		{
			name: "Error: receipt validates a nonempty table state",
			opts: fault(func(m proto.Message) {
				if v, ok := m.(*storage.GenesisValidationRecord); ok {
					v.FinalTableStateSha256 = wrong
				}
			}),
			wantErr: true,
		},
		{
			name: "Error: receipt validates another generation record",
			opts: fault(func(m proto.Message) {
				if v, ok := m.(*storage.GenesisValidationRecord); ok {
					v.GenerationRecord.Sha256 = wrong
				}
			}),
			wantErr: true,
		},
		{
			name: "Error: pointer names another snapshot ID",
			opts: fault(func(m proto.Message) {
				if v, ok := m.(*storage.CurrentRecord); ok {
					v.GetGenesis().SnapshotId = uuid.New().String()
				}
			}),
			wantErr: true,
		},
		{
			name: "Error: pointer snapshot digest differs",
			opts: fault(func(m proto.Message) {
				if v, ok := m.(*storage.CurrentRecord); ok {
					v.GetGenesis().SnapshotSha256 = wrong
				}
			}),
			wantErr: true,
		},
		{
			name: "Error: current pointer carries an unknown field",
			tamper: func(s map[string][]byte, _ *genesisFixture, gr genesisGraph) {
				s[gr.Pointer.Rel] = protowire.AppendVarint(protowire.AppendTag(slices.Clone(gr.Pointer.Raw), 1000, protowire.VarintType), 1)
			},
			wantErr: true,
		},
		{
			name: "Error: receipt stored outside its content address",
			tamper: func(s map[string][]byte, g *genesisFixture, gr genesisGraph) {
				moved := "control/genesis/receipts/" + wrong + ".pb"
				s[moved] = s[gr.Receipt.Rel]
				delete(s, gr.Receipt.Rel)
				snapshot := proto.Clone(gr.Snapshot.Msg).(*storage.SnapshotRecord)
				snapshot.GetGenesis().GenesisValidation.Location = genesisLocation(g.Scope, moved)
				raw, _ := proto.MarshalOptions{Deterministic: true}.Marshal(snapshot)
				s[gr.Snapshot.Rel] = raw
				pointer := proto.Clone(gr.Pointer.Msg).(*storage.CurrentRecord)
				pointer.GetGenesis().SnapshotSha256 = sha(raw)
				s[gr.Pointer.Rel], _ = proto.Marshal(pointer)
			},
			wantErr: true,
		},
		{
			name: "Error: generation stored outside its content address",
			relocate: func(g *genesisFixture) {
				g.GenObject.Rel = "control/generations/" + g.Gen.Generation + "/" + wrong + ".pb"
				g.GenObject.Location = genesisLocation(g.Scope, g.GenObject.Rel)
			},
			wantErr: true,
		},
		{
			name: "Error: authorization stored under another ID",
			relocate: func(g *genesisFixture) {
				g.AuthObject.Rel = "control/genesis/" + uuid.New().String() + ".pb"
				g.AuthObject.Location = genesisLocation(g.Scope, g.AuthObject.Rel)
				g.Gen.Authorization = g.AuthObject.ref()
				g.GenObject = g.encode(t, "control/generations/"+g.Gen.Generation+"/<sha256>.pb", g.Gen, false)
			},
			wantErr: true,
		},
		{
			name: "Error: generation members changed after authorization",
			opts: fault(func(m proto.Message) {
				if v, ok := m.(*storage.GenerationRecord); ok {
					v.Members[0].Endpoint = "dns:///elsewhere.iceflow:443"
				}
			}),
			wantErr: true,
		},
	}

	for _, test := range tests {
		s := signer
		if test.signer != nil {
			s = test.signer
		}
		g := newGenesisFixture(t, s, genesisObserved, test.opts)
		if test.relocate != nil {
			test.relocate(g)
		}
		gr := g.initialized(t, genesisObserved)
		// A fault changes stored records, never the member preimage the authorization was signed for.
		if digest := fixtureHash(t, "member_set", g.Members); digest != g.Auth.Body.MemberSetSha256 && !test.authDigest {
			t.Errorf("TestGenesisStoreCheck(%s): got fixture members hashing to %s, want the authorized %s", test.name, digest, g.Auth.Body.MemberSetSha256)
		}
		store := map[string][]byte{}
		for _, o := range gr.Objects {
			store[o.Rel] = o.Raw
		}
		if test.tamper != nil {
			test.tamper(store, g, gr)
		}
		scope := proto.Clone(g.Scope).(*storage.Scope)
		if test.scope != nil {
			test.scope(scope)
		}
		err := checkGenesisStore(ctx, trust, scope, func(rel string) ([]byte, bool) {
			raw, ok := store[rel]
			return raw, ok
		})
		switch {
		case err == nil && test.wantErr:
			t.Errorf("TestGenesisStoreCheck(%s): got err == nil, want err != nil", test.name)
		case err != nil && !test.wantErr:
			t.Errorf("TestGenesisStoreCheck(%s): got err == %v, want err == nil", test.name, err)
		}
	}
}

func TestTestPolicy(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	alice, bob := newTestPrincipal(), newTestPrincipal()
	stale, fresh := model.SnapshotID(uuid.New()), model.SnapshotID(uuid.New())
	allowed := func() *testPolicy {
		p := newTestPolicy()
		p.allow(alice, "Pin", "Renew")
		return p
	}

	tests := []struct {
		name      string
		policy    func() *testPolicy
		principal model.Principal
		method    string
		wantErr   bool
		// wantType is the error's type when wantErr; zero means TypeUnauthorized, a permanent refusal.
		wantType errors.Type
		wantLog  []testDecision
	}{
		{
			name: "Success: explicitly allowed method", policy: allowed, principal: alice, method: "Pin",
			wantLog: []testDecision{{Principal: alice, Method: "Pin", View: fresh, Allowed: true, Expected: true}},
		},
		{
			name: "Error: allowed principal calling another method", policy: allowed, principal: alice, method: "Commit",
			wantErr: true, wantLog: []testDecision{{Principal: alice, Method: "Commit", View: fresh}},
		},
		{
			name: "Error: another principal", policy: allowed, principal: bob, method: "Pin",
			wantErr: true, wantLog: []testDecision{{Principal: bob, Method: "Pin", View: fresh}},
		},
		{
			name: "Error: explicit denial overrides an allowance", principal: alice, method: "Pin", wantErr: true,
			policy: func() *testPolicy {
				p := allowed()
				p.deny(alice, "Pin")
				return p
			},
			wantLog: []testDecision{{Principal: alice, Method: "Pin", View: fresh, Expected: true}},
		},
		{
			name: "Error: revoked after an allowed decision", principal: alice, method: "Renew", wantErr: true,
			policy: func() *testPolicy {
				p := allowed()
				if err := p.check(ctx, alice, "Pin", stale); err != nil {
					t.Fatal(err)
				}
				p.revoke(alice)
				return p
			},
			wantLog: []testDecision{
				{Principal: alice, Method: "Pin", View: stale, Allowed: true, Expected: true},
				{Principal: alice, Method: "Renew", View: fresh, Expected: true},
			},
		},
		{
			name: "Success: revoking another principal", principal: alice, method: "Renew",
			policy: func() *testPolicy {
				p := allowed()
				p.revoke(bob)
				return p
			},
			wantLog: []testDecision{{Principal: alice, Method: "Renew", View: fresh, Allowed: true, Expected: true}},
		},
		{name: "Error: no policy", policy: func() *testPolicy { return nil }, principal: alice, method: "Pin", wantErr: true},
		{
			name: "Error: an unavailable policy fails retryably and decides nothing", principal: alice, method: "Pin",
			wantErr: true, wantType: errors.TypeTemporaryUnavailable,
			policy: func() *testPolicy {
				p := allowed()
				p.unavailable(1)
				return p
			},
			wantLog: []testDecision{{Principal: alice, Method: "Pin", View: fresh, Expected: true, Unavailable: true}},
		},
		{
			name: "Error: an unavailable policy does not refuse a revoked principal", principal: alice, method: "Pin",
			wantErr: true, wantType: errors.TypeTemporaryUnavailable,
			policy: func() *testPolicy {
				p := allowed()
				p.revoke(alice)
				p.unavailable(1)
				return p
			},
			wantLog: []testDecision{{Principal: alice, Method: "Pin", View: fresh, Expected: true, Unavailable: true}},
		},
		{
			name: "Success: the policy decides again after its outage", principal: alice, method: "Renew",
			policy: func() *testPolicy {
				p := allowed()
				p.unavailable(1)
				if err := p.check(ctx, alice, "Pin", stale); !genesisErrIs(err, errors.TypeTemporaryUnavailable) {
					t.Fatalf("outage check: got %v, want TemporaryUnavailable", err)
				}
				return p
			},
			wantLog: []testDecision{
				{Principal: alice, Method: "Pin", View: stale, Expected: true, Unavailable: true},
				{Principal: alice, Method: "Renew", View: fresh, Allowed: true, Expected: true},
			},
		},
	}

	for _, test := range tests {
		p := test.policy()
		err := p.check(ctx, test.principal, test.method, fresh)
		switch {
		case err == nil && test.wantErr:
			t.Errorf("TestTestPolicy(%s): got err == nil, want err != nil", test.name)
		case err != nil && !test.wantErr:
			t.Errorf("TestTestPolicy(%s): got err == %v, want err == nil", test.name, err)
		case err != nil && !genesisErrIs(err, cmp.Or(test.wantType, errors.TypeUnauthorized)):
			t.Errorf("TestTestPolicy(%s): got err == %v, want type %v", test.name, err, cmp.Or(test.wantType, errors.TypeUnauthorized))
		case err != nil && test.wantType == errors.TypeTemporaryUnavailable && errors.Is(err, errors.ErrPermanent):
			t.Errorf("TestTestPolicy(%s): got permanent err == %v, want it retryable", test.name, err)
		}
		if p == nil {
			continue
		}
		if got := p.log(); !slices.Equal(got, test.wantLog) {
			t.Errorf("TestTestPolicy(%s): got decisions %+v, want %+v", test.name, got, test.wantLog)
		}
	}
}

func TestTestClosure(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	scope := &storage.Scope{Account: "iceflowtest", Container: "warehouse", Prefix: "iceflow"}
	// attempt returns the attempt directory b's metadata was written in.
	attempt := func(b testBinding) string {
		rel, err := genesisRel(scope, b.Metadata.Location)
		if err != nil {
			t.Fatal(err)
		}
		return rel[:strings.Index(rel, "metadata/")]
	}
	// expected derives each closure from paths and kinds, independently of the dependency lines: a table version's
	// closure is everything its attempt wrote plus the manifests, data and index it reuses from an earlier attempt.
	expected := func(c *testClosure, tables closureTables, which string) []model.ObjectRef {
		var want []model.ObjectRef
		for _, o := range c.all() {
			own := strings.HasPrefix(o.Rel, attempt(tables.OrdersV1))
			switch which {
			case "orders-v1":
			case "orders-v2":
				own = strings.HasPrefix(o.Rel, attempt(tables.OrdersV2)) ||
					own && o.Kind != "metadata" && o.Kind != "manifest-list"
			case "items":
				own = strings.HasPrefix(o.Rel, attempt(tables.Items))
			}
			if own {
				want = append(want, o.Ref)
			}
		}
		return want
	}
	find := func(c *testClosure, b testBinding, kind string) testObject {
		for _, o := range c.all() {
			if o.Kind == kind && strings.HasPrefix(o.Rel, attempt(b)) {
				return o
			}
		}
		t.Fatalf("TestTestClosure: no %s object in %s", kind, attempt(b))
		return testObject{}
	}

	tests := []struct {
		name      string
		root      func(closureTables) model.ObjectRef
		mutate    func(*testClosure, closureTables)
		rootBytes func(*testClosure, closureTables) []byte
		nilGraph  bool
		want      string
		wantType  errors.Type
	}{
		{name: "Success: historical orders metadata", root: func(b closureTables) model.ObjectRef { return b.OrdersV1.Metadata }, want: "orders-v1"},
		{
			name: "Success: current orders metadata sharing its predecessor's manifest, data and index",
			root: func(b closureTables) model.ObjectRef { return b.OrdersV2.Metadata }, want: "orders-v2",
		},
		{name: "Success: unrelated table", root: func(b closureTables) model.ObjectRef { return b.Items.Metadata }, want: "items"},
		{
			name: "Success: root decoded from a snapshot without a size", want: "orders-v2",
			root: func(b closureTables) model.ObjectRef {
				ref := b.OrdersV2.Metadata
				ref.Size = 0
				return ref
			},
		},
		{
			name: "Error: missing root", wantType: errors.TypeObjectUnavailable,
			root: func(b closureTables) model.ObjectRef {
				ref := b.OrdersV2.Metadata
				ref.Location = genesisLocation(scope, "tables/sales/orders/missing.metadata.json")
				return ref
			},
		},
		{
			name: "Error: root digest differs", wantType: errors.TypeCorruptMetadata,
			root: func(b closureTables) model.ObjectRef {
				ref := b.OrdersV2.Metadata
				ref.Digest[0] ^= 1
				return ref
			},
		},
		{
			name: "Error: root size differs", wantType: errors.TypeCorruptMetadata,
			root: func(b closureTables) model.ObjectRef {
				ref := b.OrdersV2.Metadata
				ref.Size++
				return ref
			},
		},
		{
			name: "Error: shared manifest lost", wantType: errors.TypeObjectUnavailable,
			root:   func(b closureTables) model.ObjectRef { return b.OrdersV2.Metadata },
			mutate: func(c *testClosure, b closureTables) { c.drop(find(c, b.OrdersV1, "manifest").Ref.Location) },
		},
		{
			name: "Success: another table's lost manifest", want: "items",
			root:   func(b closureTables) model.ObjectRef { return b.Items.Metadata },
			mutate: func(c *testClosure, b closureTables) { c.drop(find(c, b.OrdersV1, "manifest").Ref.Location) },
		},
		{
			name: "Error: data file bytes changed", wantType: errors.TypeCorruptMetadata,
			root: func(b closureTables) model.ObjectRef { return b.OrdersV2.Metadata },
			mutate: func(c *testClosure, b closureTables) {
				c.replace(find(c, b.OrdersV2, "data").Ref.Location, []byte(closureHeader+"data "+uuid.New().String()+"\n"))
			},
		},
		{
			name: "Error: index run lost", wantType: errors.TypeObjectUnavailable,
			root:   func(b closureTables) model.ObjectRef { return b.OrdersV1.Metadata },
			mutate: func(c *testClosure, b closureTables) { c.drop(find(c, b.OrdersV1, "index-run").Ref.Location) },
		},
		{
			name: "Error: closure larger than the limit", wantType: errors.TypeResourceExhausted,
			root:   func(b closureTables) model.ObjectRef { return b.OrdersV2.Metadata },
			mutate: func(c *testClosure, _ closureTables) { c.setLimit(8) },
		},
		{
			name: "Success: closure exactly at the limit", want: "orders-v2",
			root:   func(b closureTables) model.ObjectRef { return b.OrdersV2.Metadata },
			mutate: func(c *testClosure, _ closureTables) { c.setLimit(9) },
		},
		{
			name: "Error: no closure resolver", nilGraph: true, wantType: errors.TypeInternal,
			root: func(b closureTables) model.ObjectRef { return b.OrdersV2.Metadata },
		},
		{
			name: "Error: root bytes are not a closure object", wantType: errors.TypeCorruptMetadata,
			root:      func(b closureTables) model.ObjectRef { return b.OrdersV2.Metadata },
			rootBytes: func(*testClosure, closureTables) []byte { return []byte("PAR1 not a closure object\n") },
		},
		{
			name: "Error: one location referenced by two digests", wantType: errors.TypeCorruptMetadata,
			root: func(b closureTables) model.ObjectRef { return b.OrdersV2.Metadata },
			rootBytes: func(c *testClosure, b closureTables) []byte {
				m := find(c, b.OrdersV2, "manifest").Ref
				other := m
				other.Digest[0] ^= 1
				// The bad reference is listed first so that the walk reaches the good one, and its closure, first.
				return fmt.Appendf(nil, "%smetadata %s\n%s %d %s\n%s %d %s\n", closureHeader, uuid.New(),
					hex.EncodeToString(other.Digest[:]), other.Size, other.Location, hex.EncodeToString(m.Digest[:]), m.Size, m.Location)
			},
		},
	}

	for _, test := range tests {
		c, tables := newTestClosure(t, scope)
		var want []model.ObjectRef
		if test.want != "" {
			want = expected(c, tables, test.want)
		}
		if test.mutate != nil {
			test.mutate(c, tables)
		}
		root := test.root(tables)
		if test.rootBytes != nil {
			raw := test.rootBytes(c, tables)
			c.replace(root.Location, raw)
			root.Digest, root.Size = sha256.Sum256(raw), int64(len(raw))
		}
		if test.nilGraph {
			c = nil
		}
		got, err := c.resolve(ctx, root)
		switch {
		case err != nil && test.wantType == errors.TypeUnknown:
			t.Errorf("TestTestClosure(%s): got err == %v, want err == nil", test.name, err)
			continue
		case err == nil && test.wantType != errors.TypeUnknown:
			t.Errorf("TestTestClosure(%s): got closure of %d objects, want error type %v", test.name, len(got), test.wantType)
			continue
		case err != nil:
			if !genesisErrIs(err, test.wantType) || got != nil {
				t.Errorf("TestTestClosure(%s): got (%v, %v), want (nil, %v error)", test.name, got, err, test.wantType)
			}
			continue
		}
		if len(want) == 0 || !slices.Equal(got, want) {
			t.Errorf("TestTestClosure(%s): got closure %v, want %v", test.name, got, want)
		}
		if asked := c.roots(); len(asked) != 1 || asked[0] != root {
			t.Errorf("TestTestClosure(%s): got recorded roots %v, want [%v]", test.name, asked, root)
		}
		digests := map[model.Digest]bool{}
		for _, o := range c.all() {
			kind, deps, err := closureDeps(o.Raw)
			if err != nil || kind != o.Kind || o.Ref.Size != int64(len(o.Raw)) || o.Ref.Digest != sha256.Sum256(o.Raw) ||
				(o.Kind == "data" || o.Kind == "index-run") != (len(deps) == 0) || digests[o.Ref.Digest] {
				t.Errorf("TestTestClosure(%s): object %s is not truthful or not unique", test.name, o.Rel)
			}
			digests[o.Ref.Digest] = true
		}
	}
}
