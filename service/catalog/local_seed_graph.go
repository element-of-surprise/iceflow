//go:build iceflow_local_seed

package catalog

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/pem"
	"fmt"
	"time"
	"uuid"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"google.golang.org/protobuf/proto"
)

// seedGraph accumulates fixture file bytes in memory. It cannot access storage and never holds a private key.
type seedGraph struct {
	layout layout
	files  map[string][]byte
}

// object adds exact encoded bytes and returns their canonical reference inside the fixed local catalog.
func (g *seedGraph) object(rel string, b []byte) *storage.Ref {
	g.files["objects/"+g.layout.name(rel)] = b
	return &storage.Ref{Location: g.layout.location(rel), Sha256: digestText(sha256.Sum256(b))}
}

// seedPrincipal creates a synthetic identity that is never used by a deployment authentication provider.
func seedPrincipal() *pb.Principal {
	return &pb.Principal{Provider: "local-demo", TenantId: uuid.New().String(), SubjectId: uuid.New().String()}
}

// seedSignature signs one fixture authorization with a new disposable key. Only the detached JWS and public PEM
// escape; callers supply neither a key nor a target account. It never creates a reusable signing service.
func seedSignature(ctx context.Context, body *storage.AuthorizationBody) (string, []byte, error) {
	payload, err := authorizationPayload(ctx, body)
	if err != nil {
		return "", nil, err
	}
	public, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return "", nil, err
	}
	der, err := x509.MarshalPKIXPublicKey(public)
	if err != nil {
		return "", nil, err
	}
	b64 := base64.RawURLEncoding
	header := b64.EncodeToString(fmt.Appendf(nil, `{"alg":"EdDSA","kid":"%x"}`, sha256.Sum256(der)))
	sig := ed25519.Sign(key, []byte(header+"."+b64.EncodeToString(payload)))
	return header + ".." + b64.EncodeToString(sig), pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: der}), nil
}

// genesis records the fixed-scope authorization and its verified-format generation and genesis snapshot. No
// NodeHost is started, and this synthetic membership declaration grants no operational authority.
func (g *seedGraph) genesis(ctx context.Context, at time.Time, member *storage.Member) (*storage.SnapshotBody, error) {
	scope := g.layout.scope
	wire := &storage.Scope{Account: scope.Account, Container: scope.Container, Prefix: scope.Prefix}
	data, err := proto.Marshal(wire)
	if err != nil {
		return nil, err
	}
	g.files["scope.pb"] = data
	members := &storage.MemberSetPreimage{FormatVersion: recordFormat, Members: []*storage.Member{member}}
	sum, err := semanticDigest(ctx, kindMemberSet, members)
	if err != nil {
		return nil, err
	}
	id := model.GenerationID(uuid.New())
	body := &storage.AuthorizationBody{
		FormatVersion: recordFormat, AuthorizationId: uuid.New().String(),
		Origin: &storage.AuthorizationBody_Genesis{Genesis: &storage.GenesisOrigin{}}, Catalog: wire,
		TargetGeneration: id.String(), MemberSetSha256: digestText(sum), IssuedBy: seedPrincipal(),
		IssuedAt: storedTime(at.Add(-time.Minute)), NotBefore: storedTime(at.Add(-time.Minute)), ExpiresAt: storedTime(at.Add(time.Hour)),
		Reason: "offline local read fixture",
	}
	sig, public, err := seedSignature(ctx, body)
	if err != nil {
		return nil, err
	}
	g.files["catalog-public.pem"] = public
	data, err = encode(ctx, &storage.AuthorizationRecord{FormatVersion: recordFormat, Body: body, Signature: &sig})
	if err != nil {
		return nil, err
	}
	auth := g.object(genesisAuthorizationName(body.AuthorizationId), data)
	data, err = encode(ctx, &storage.GenerationRecord{
		FormatVersion: recordFormat, Generation: id.String(), Origin: &storage.GenerationRecord_Genesis{Genesis: &storage.GenesisOrigin{}},
		Authorization: auth, MemberSetSha256: digestText(sum), Members: members.Members, CreatedAt: storedTime(at),
	})
	if err != nil {
		return nil, err
	}
	gen := g.object(generationName(id, digestText(sha256.Sum256(data))), data)
	tables, graph, err := emptyDigests(ctx)
	if err != nil {
		return nil, err
	}
	data, err = encode(ctx, &storage.GenesisValidationRecord{
		FormatVersion: recordFormat, ValidatorVersion: 1, State: storage.ValidationState_VALIDATION_STATE_VALID,
		Mode: storage.ValidationMode_VALIDATION_MODE_GENESIS, GenerationRecord: gen, ValidatedAt: storedTime(at),
		FinalTableStateSha256: digestText(tables), ConstraintGraphSha256: digestText(graph),
	})
	if err != nil {
		return nil, err
	}
	receipt := g.object(genesisReceiptName(digestText(sha256.Sum256(data))), data)
	snap := model.SnapshotID(uuid.New())
	data, err = proto.Marshal(&storage.SnapshotRecord{FormatVersion: snapshotFormat, Snapshot: &storage.SnapshotRecord_Genesis{
		Genesis: &storage.GenesisSnapshot{SnapshotId: snap.String(), CommittedAt: storedTime(at), ClusterGeneration: id.String(),
			GenerationRecord: gen, GenesisValidation: receipt},
	}})
	if err != nil {
		return nil, err
	}
	parent := g.object(snapshotName(snap), data)
	return &storage.SnapshotBody{ParentSnapshotId: snap.String(), ParentSnapshotLocation: parent.Location,
		ParentSnapshotSha256: parent.Sha256, ClusterGeneration: id.String(), GenerationRecord: gen, Sequence: 1, CommittedAt: storedTime(at)}, nil
}

// LocalSeedCatalog builds only the control files for an offline sales.items read fixture. Its caller owns the
// returned relative file names and bytes, must supply the exact confirmed metadata roots in chronological order
// (one or two), and must install the pointer last in a fresh private directory. It performs no filesystem or Blob
// I/O. The fixture has no writer, proposal history, reusable signing key or deployment identity.
func LocalSeedCatalog(ctx context.Context, table model.TableID, metadata []model.ObjectRef) (map[string][]byte, error) {
	return localSeedCatalog(ctx, []LocalSeedTable{{table, metadata}})
}

// LocalSeedTable identifies one fixture table and its metadata roots, in historical order.
type LocalSeedTable struct {
	// ID is the native Iceberg table UUID.
	ID model.TableID
	// Metadata contains one or two confirmed metadata objects.
	Metadata []model.ObjectRef
}

// LocalSeedPair builds an offline catalog for sales.items and sales.orders under the same snapshots and reader.
// The two tables must have distinct UUIDs and the same number of roots. Like LocalSeedCatalog it performs no I/O.
func LocalSeedPair(ctx context.Context, items, orders LocalSeedTable) (map[string][]byte, error) {
	if items.ID == orders.ID || len(items.Metadata) != len(orders.Metadata) {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("paired seed requires distinct tables with aligned metadata histories"))
	}
	return localSeedCatalog(ctx, []LocalSeedTable{items, orders})
}

// localSeedCatalog encodes one or two validated fixture histories, publishing each aligned set in a single snapshot.
func localSeedCatalog(ctx context.Context, tables []LocalSeedTable) (map[string][]byte, error) {
	scope := localScope()
	names := [...]string{"items", "orders"}
	for i, t := range tables {
		if t.ID.IsZero() || len(t.Metadata) < 1 || len(t.Metadata) > 2 {
			return nil, errors.ErrInvalidArgument(ctx, errors.New("expected a local table UUID and one or two metadata roots"))
		}
		for _, ref := range t.Metadata {
			if ref.Size <= 0 || !scope.MatchesTableObject(ref.Location, model.NewTableName("sales", names[i]), RoleIcebergMetadata, "") {
				return nil, errors.ErrInvalidArgument(ctx, errors.New("metadata is not in the selected fixture table directory"))
			}
		}
	}
	g := seedGraph{layout: newLayout(scope), files: make(map[string][]byte)}
	member := &storage.Member{NodeId: "local", ProcessIncarnation: uuid.New().String(), ReplicaId: 1,
		Endpoint: "dns:///localhost:443", RaftEndpoint: "localhost:26000", Weight: 1}
	body, err := g.genesis(ctx, time.Now().UTC().Truncate(time.Second), member)
	if err != nil {
		return nil, err
	}
	reader := seedPrincipal()
	g.files["reader.pb"], err = proto.Marshal(reader)
	if err != nil {
		return nil, err
	}
	for i := range tables[0].Metadata {
		snap := model.SnapshotID(uuid.New())
		body.SnapshotId, body.TransactionId = snap.String(), digestText(sha256.Sum256([]byte(uuid.New().String())))
		body.RequestDigest, body.AttemptId = digestText(sha256.Sum256([]byte(uuid.New().String()))), 1
		body.Tables = nil
		for j, t := range tables {
			m := t.Metadata[i]
			body.Tables = append(body.Tables, &storage.CatalogTable{Table: &pb.TableIdentifier{Namespace: "sales", Name: names[j]}, TableUuid: t.ID.String(),
				MetadataLocation: m.Location, MetadataSha256: digestText(m.Digest),
				Owner: &pb.Owner{NodeId: member.NodeId, ProcessIncarnation: member.ProcessIncarnation, ReplicaId: member.ReplicaId,
					Endpoint: member.Endpoint, Generation: body.ClusterGeneration, Epoch: 1},
				Acl: []*pb.Grant{{Principal: reader, Permission: pb.TablePermission_TABLE_PERMISSION_READ}}})
		}
		// This is fixture lineage, not a proposal that was submitted to the publication lane.
		proposal := digestText(sha256.Sum256([]byte(uuid.New().String())))
		s, err := parseRecord(ctx, &storage.SnapshotRecord{FormatVersion: snapshotFormat, Snapshot: &storage.SnapshotRecord_Published{
			Published: &storage.PublishedSnapshot{Body: body, ProposalDigest: proposal},
		}})
		if err != nil {
			return nil, err
		}
		data, _, err := EncodeSnapshot(ctx, s)
		if err != nil {
			return nil, err
		}
		ref := g.object(snapshotName(snap), data)
		ptr, err := encode(ctx, &storage.CurrentRecord{FormatVersion: recordFormat, Pointer: &storage.CurrentRecord_Published{
			Published: &storage.PublishedPointer{Body: &storage.PointerBody{
				SnapshotId: snap.String(), SnapshotLocation: ref.Location, Sequence: body.Sequence, TransactionId: body.TransactionId,
				AttemptId: 1, RequestDigest: body.RequestDigest, GenerationRecord: body.GenerationRecord,
			}, SnapshotSha256: ref.Sha256, ProposalDigest: proposal},
		}})
		if err != nil {
			return nil, err
		}
		g.object(currentName, ptr)
		body.ParentSnapshotId, body.ParentSnapshotLocation, body.ParentSnapshotSha256 = snap.String(), ref.Location, ref.Sha256
		body.Sequence++
	}
	data, err := encode(ctx, &storage.LifetimesRecord{FormatVersion: recordFormat})
	if err != nil {
		return nil, err
	}
	g.object(lifetimesName, data)
	g.object(publicationName, nil)
	g.object(gcLeaseName, nil)
	return g.files, nil
}
