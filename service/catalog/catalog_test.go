package catalog_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	"github.com/gostdlib/base/values/sizes"
	"google.golang.org/protobuf/encoding/prototext"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/testing/protocmp"
	"google.golang.org/protobuf/types/known/timestamppb"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

func TestEncodeSnapshotWideIntegers(t *testing.T) {
	t.Parallel()
	const generation = "0199a370-6a14-7452-9b70-ae7f12f02817"
	generationDigest := sha256.Sum256([]byte("generation"))
	snapshot := model.CatalogSnapshot{
		Version: 1, ID: modelID(t, model.ParseSnapshotID, "0199a37e-94cb-7f74-b0f0-9cf892634c81"),
		ParentID: modelID(t, model.ParseSnapshotID, "0199a37d-b657-7396-9f24-7e13e7da24a2"),
		Parent: model.ObjectRef{
			Location: "az://warehouse/iceflow/catalog/snapshots/0199a37d-b657-7396-9f24-7e13e7da24a2.pb",
			Digest:   sha256.Sum256([]byte("parent")),
		},
		Sequence: 9007199254740993, CommittedAt: time.Unix(1, 0).UTC(),
		Transaction: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", Attempt: 1,
		RequestDigest: sha256.Sum256([]byte("request")), ProposalDigest: sha256.Sum256([]byte("proposal")),
		Generation: modelID(t, model.ParseGenerationID, generation),
		// Generation records are content-addressed by the SHA-256 of their exact bytes.
		GenerationProof: model.ObjectRef{
			Location: fmt.Sprintf("az://warehouse/iceflow/control/generations/%s/%x.pb", generation, generationDigest),
			Digest:   generationDigest,
		},
		CreateGrants: []model.NamespaceGrant{}, Tables: map[model.TableName]model.ImTable{},
	}
	data, digest, err := catalog.EncodeSnapshot(t.Context(), snapshot.Immutable())
	if err != nil {
		t.Fatal(err)
	}
	if digest != sha256.Sum256(data) {
		t.Fatal("digest does not cover the exact persisted bytes")
	}
	var stored storage.SnapshotRecord
	if err := proto.Unmarshal(data, &stored); err != nil {
		t.Fatal(err)
	}
	if got := stored.GetPublished().GetBody().GetSequence(); got != snapshot.Sequence {
		t.Fatalf("stored sequence = %d, want exact uint64 %d", got, snapshot.Sequence)
	}
	decoded, err := catalog.DecodeSnapshot(t.Context(), data, digest)
	if err != nil {
		t.Fatal(err)
	}
	if decoded.GetSequence() != snapshot.Sequence {
		t.Fatal("wide sequence was not preserved")
	}
	// Re-encoding must preserve the decoded record's fields, not necessarily its bytes.
	again, _, err := catalog.EncodeSnapshot(t.Context(), decoded)
	if err != nil {
		t.Fatal(err)
	}
	var reencoded storage.SnapshotRecord
	if err := proto.Unmarshal(again, &reencoded); err != nil {
		t.Fatal(err)
	}
	if diff := cmp.Diff(&stored, &reencoded, protocmp.Transform()); diff != "" {
		t.Fatalf("decoded snapshot changed on re-encode (-want +got):\n%s", diff)
	}
}

func TestDecodeSnapshotRejectsDigest(t *testing.T) {
	t.Parallel()
	const generation = "0199a370-6a14-7452-9b70-ae7f12f02817"
	generationDigest := sha256.Sum256([]byte("generation"))
	receiptDigest := sha256.Sum256([]byte("genesis validation"))
	data, err := proto.Marshal(&storage.SnapshotRecord{
		FormatVersion: 1,
		Snapshot: &storage.SnapshotRecord_Genesis{Genesis: &storage.GenesisSnapshot{
			SnapshotId:        "0199a37d-b657-7396-9f24-7e13e7da24a2",
			CommittedAt:       timestamppb.New(time.Unix(1, 0).UTC()),
			ClusterGeneration: generation,
			GenerationRecord: &storage.Ref{
				Location: fmt.Sprintf("az://warehouse/iceflow/control/generations/%s/%x.pb", generation, generationDigest),
				Sha256:   fmt.Sprintf("%x", generationDigest),
			},
			GenesisValidation: &storage.Ref{
				Location: fmt.Sprintf("az://warehouse/iceflow/control/genesis/receipts/%x.pb", receiptDigest),
				Sha256:   fmt.Sprintf("%x", receiptDigest),
			},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	// The bytes are a valid record; only the expected digest is wrong.
	_, err = catalog.DecodeSnapshot(t.Context(), data, sha256.Sum256([]byte("different bytes")))
	classified, ok := errors.AsType[errors.Error](err)
	// Readers must fail closed on corruption, not treat it as an absent snapshot.
	if !ok || classified.Type != errors.TypeCorruptMetadata || !errors.Is(err, errors.ErrPermanent) {
		t.Fatalf("corruption branch was not preserved: %v", err)
	}
}

func TestEncodeSnapshot(t *testing.T) {
	t.Parallel()
	parentID, customersID := modelID(t, model.ParseSnapshotID, fixtureUUID(2)), modelID(t, model.ParseTableID, fixtureUUID(100))
	otherGeneration := modelID(t, model.ParseGenerationID, fixtureUUID(3000))
	edit := func(f func(*model.CatalogSnapshot)) func(*testing.T, *model.CatalogSnapshot) {
		return func(_ *testing.T, s *model.CatalogSnapshot) { f(s) }
	}
	table := func(name model.TableName, f func(*model.Table)) func(*testing.T, *model.CatalogSnapshot) {
		return func(_ *testing.T, s *model.CatalogSnapshot) { codecEditTable(s, name, f) }
	}
	constraint := func(name model.TableName, c *pb.Constraint) func(*testing.T, *model.CatalogSnapshot) {
		return func(t *testing.T, s *model.CatalogSnapshot) { codecSetConstraint(t, s, name, c) }
	}
	rename := func(to model.TableName) func(*testing.T, *model.CatalogSnapshot) {
		return edit(func(s *model.CatalogSnapshot) {
			accounts := s.Tables[codecAccounts]
			renamed := accounts.Mutable()
			renamed.Name = to
			delete(s.Tables, codecAccounts)
			s.Tables[to] = renamed.Immutable()
		})
	}
	parent := func(location string) func(*testing.T, *model.CatalogSnapshot) {
		return edit(func(s *model.CatalogSnapshot) { s.Parent.Location = location })
	}
	// foreignKey edits a copy of the orders_customer foreign key, keeping its other fields and flags.
	foreignKey := func(f func(*pb.ForeignKeyConstraint)) func(*testing.T, *model.CatalogSnapshot) {
		return func(t *testing.T, s *model.CatalogSnapshot) {
			orders := s.Tables[codecOrders]
			for _, c := range orders.GetConstraints().All() {
				if wire := c.Wire(); wire.GetId() == fixtureUUID(206) {
					f(wire.GetForeignKey())
					codecSetConstraint(t, s, codecOrders, wire)
					return
				}
			}
			t.Fatal("orders has no orders_customer foreign key")
		}
	}
	tests := []struct {
		name string
		pair func(*testing.T) snapshotPair
		// native edits the snapshot to encode and stored edits the record it must encode to.
		native   func(*testing.T, *model.CatalogSnapshot)
		stored   func(*storage.SnapshotRecord)
		ctx      func(*testing.T) context.Context
		wantErr  bool
		wantType errors.Type
	}{
		{name: "Success: genesis snapshot", pair: codecGenesis},
		{name: "Success: published snapshot without grants or tables", pair: codecPublished},
		{name: "Success: published snapshot with grants, tables, constraints and indexes", pair: codecPopulated},
		{name: "Success: native sets in any order are stored in key order", pair: codecPopulated, native: codecReverseSets},
		{name: "Success: runtime enrichment is omitted", pair: codecPopulated, native: codecEnrich},
		{
			name: "Success: unsigned integers and committed time at their maxima", pair: codecPopulated,
			native: func(t *testing.T, s *model.CatalogSnapshot) {
				s.Sequence, s.Attempt, s.CommittedAt = math.MaxUint64, math.MaxUint64, codecMaxTime
				codecEditTable(s, codecAccounts, func(table *model.Table) {
					table.Owner.ReplicaID, table.Owner.Epoch = math.MaxUint64, math.MaxUint64
				})
			},
			stored: func(r *storage.SnapshotRecord) {
				body := codecBody(r)
				body.Sequence, body.AttemptId, body.CommittedAt = math.MaxUint64, math.MaxUint64, timestamppb.New(codecMaxTime)
				body.Tables[2].Owner.ReplicaId, body.Tables[2].Owner.Epoch = math.MaxUint64, math.MaxUint64
			},
		},
		{
			name: "Success: committed time at the earliest instant", pair: codecGenesis,
			native: edit(func(s *model.CatalogSnapshot) { s.CommittedAt = codecMinTime }),
			stored: func(r *storage.SnapshotRecord) {
				r.GetGenesis().CommittedAt = &timestamppb.Timestamp{Seconds: codecYearOne}
			},
		},
		{
			name: "Success: committed time is the zero time.Time", pair: codecPublished,
			native: edit(func(s *model.CatalogSnapshot) { s.CommittedAt = time.Time{} }),
			stored: func(r *storage.SnapshotRecord) {
				codecBody(r).CommittedAt = &timestamppb.Timestamp{Seconds: codecYearOne}
			},
		},
		{
			name: "Success: committed time in another zone is stored as its UTC instant", pair: codecPublished,
			native: edit(func(s *model.CatalogSnapshot) { s.CommittedAt = codecTime.In(time.FixedZone("IST", 19800)) }),
		},
		{
			name: "Success: generation record has the all-zero digest", pair: codecPublished,
			native: edit(func(s *model.CatalogSnapshot) { s.GenerationProof.Digest = model.Digest{} }),
			stored: func(r *storage.SnapshotRecord) { codecBody(r).GenerationRecord.Sha256 = codecZeroSHA },
		},
		{
			name: "Success: genesis validation receipt has the all-zero digest", pair: codecGenesis,
			native: edit(func(s *model.CatalogSnapshot) { s.GenesisValidation.Digest = model.Digest{} }),
			stored: func(r *storage.SnapshotRecord) { r.GetGenesis().GenesisValidation.Sha256 = codecZeroSHA },
		},
		{
			name: "Success: parent reference has the all-zero digest", pair: codecPublished,
			native: edit(func(s *model.CatalogSnapshot) { s.Parent.Digest = model.Digest{} }),
			stored: func(r *storage.SnapshotRecord) { codecBody(r).ParentSnapshotSha256 = codecZeroSHA },
		},
		{
			name: "Success: request digest is all zeros", pair: codecPublished,
			native: edit(func(s *model.CatalogSnapshot) { s.RequestDigest = model.Digest{} }),
			stored: func(r *storage.SnapshotRecord) { codecBody(r).RequestDigest = codecZeroSHA },
		},
		{
			name: "Success: proposal digest is all zeros", pair: codecPublished,
			native: edit(func(s *model.CatalogSnapshot) { s.ProposalDigest = model.Digest{} }),
			stored: func(r *storage.SnapshotRecord) { r.GetPublished().ProposalDigest = codecZeroSHA },
		},
		{
			name: "Success: table metadata has the all-zero digest", pair: codecPopulated,
			native: table(codecAccounts, func(table *model.Table) { table.Metadata.Digest = model.Digest{} }),
			stored: func(r *storage.SnapshotRecord) { codecBody(r).Tables[2].MetadataSha256 = codecZeroSHA },
		},
		{
			name: "Success: index manifest has the all-zero digest", pair: codecPopulated,
			native: table(codecCustomers, func(table *model.Table) { table.Indexes[0].Manifest.Digest = model.Digest{} }),
			stored: func(r *storage.SnapshotRecord) {
				codecBody(r).Tables[0].ConstraintIndexes[0].ManifestSha256 = codecZeroSHA
			},
		},
		{
			name: "Success: location escapes reserved bytes and dot segments and keeps empty segments", pair: codecPublished,
			native: parent(codecEscaped),
			stored: func(r *storage.SnapshotRecord) { codecBody(r).ParentSnapshotLocation = codecEscaped },
		},
		{name: "Error: canceled context", pair: codecPopulated, ctx: codecCanceled, wantErr: true, wantType: errors.TypeCanceled},
		{
			name: "Error: expired deadline", pair: codecPopulated, ctx: codecExpired, wantErr: true,
			wantType: errors.TypeDeadlineExceeded,
		},
		{
			name: "Error: context canceled after the snapshot is converted", pair: codecGenesis, ctx: codecCancelDuring,
			wantErr: true, wantType: errors.TypeCanceled,
		},
		{name: "Error: version is not 1", pair: codecPublished, native: edit(func(s *model.CatalogSnapshot) { s.Version = 2 }), wantErr: true},
		{
			name: "Error: snapshot ID is the nil UUID", pair: codecPublished, wantErr: true,
			native: edit(func(s *model.CatalogSnapshot) { s.ID = model.SnapshotID{} }),
		},
		{
			name: "Error: committed time is before year 0001", pair: codecPublished, wantErr: true,
			native: edit(func(s *model.CatalogSnapshot) { s.CommittedAt = codecMinTime.Add(-time.Nanosecond) }),
		},
		{
			name: "Error: committed time is after year 9999", pair: codecPublished, wantErr: true,
			native: edit(func(s *model.CatalogSnapshot) { s.CommittedAt = codecMaxTime.Add(time.Nanosecond) }),
		},
		{
			name: "Error: cluster generation is the nil UUID", pair: codecPublished, wantErr: true,
			native: edit(func(s *model.CatalogSnapshot) { s.Generation = model.GenerationID{} }),
		},
		{
			name: "Error: generation record is unset", pair: codecPublished, wantErr: true,
			native: edit(func(s *model.CatalogSnapshot) { s.GenerationProof = model.ObjectRef{} }),
		},
		{
			name: "Error: genesis snapshot has a parent ID", pair: codecGenesis, wantErr: true,
			native: edit(func(s *model.CatalogSnapshot) { s.ParentID = parentID }),
		},
		{
			name: "Error: genesis snapshot has a parent reference", pair: codecGenesis, wantErr: true,
			native: edit(func(s *model.CatalogSnapshot) { s.Parent = codecRef("catalog/snapshots/parent.pb") }),
		},
		{
			name: "Error: genesis snapshot has a transaction", pair: codecGenesis, wantErr: true,
			native: edit(func(s *model.CatalogSnapshot) { s.Transaction = model.TransactionID(codecTransaction) }),
		},
		{
			name: "Error: genesis snapshot has an attempt", pair: codecGenesis, wantErr: true,
			native: edit(func(s *model.CatalogSnapshot) { s.Attempt = 1 }),
		},
		{
			name: "Error: genesis snapshot has a request digest", pair: codecGenesis, wantErr: true,
			native: edit(func(s *model.CatalogSnapshot) { s.RequestDigest = sha256.Sum256([]byte("request")) }),
		},
		{
			name: "Error: genesis snapshot has a proposal digest", pair: codecGenesis, wantErr: true,
			native: edit(func(s *model.CatalogSnapshot) { s.ProposalDigest = sha256.Sum256([]byte("proposal")) }),
		},
		{
			name: "Error: genesis snapshot has create grants", pair: codecGenesis, wantErr: true,
			native: edit(func(s *model.CatalogSnapshot) {
				s.CreateGrants = []model.NamespaceGrant{{Namespace: "sales", Principal: codecAlice}}
			}),
		},
		{
			name: "Error: genesis snapshot has tables", pair: codecGenesis, wantErr: true,
			native: func(t *testing.T, s *model.CatalogSnapshot) {
				accounts, _ := codecTableSpec{name: codecAccounts, id: 102, owner: codecOwner(t)}.build(t)
				s.Tables = map[model.TableName]model.ImTable{codecAccounts: accounts}
			},
		},
		{
			name: "Error: genesis snapshot lacks its validation receipt", pair: codecGenesis, wantErr: true,
			native: edit(func(s *model.CatalogSnapshot) { s.GenesisValidation = model.ObjectRef{} }),
		},
		{
			name: "Error: published snapshot has a genesis validation receipt", pair: codecPublished, wantErr: true,
			native: edit(func(s *model.CatalogSnapshot) { s.GenesisValidation = codecRef("control/genesis/receipts/genesis.pb") }),
		},
		{
			name: "Error: published snapshot lacks its parent ID", pair: codecPublished, wantErr: true,
			native: edit(func(s *model.CatalogSnapshot) { s.ParentID = model.SnapshotID{} }),
		},
		{
			name: "Error: published snapshot is its own parent", pair: codecPublished, wantErr: true,
			native: edit(func(s *model.CatalogSnapshot) { s.ParentID = s.ID }),
		},
		{
			name: "Error: attempt is zero", pair: codecPublished, wantErr: true,
			native: edit(func(s *model.CatalogSnapshot) { s.Attempt = 0 }),
		},
		{
			name: "Error: transaction ID is not lowercase hex", pair: codecPublished, wantErr: true,
			native: edit(func(s *model.CatalogSnapshot) { s.Transaction = model.TransactionID(strings.ToUpper(codecTransaction)) }),
		},
		{name: "Error: location has an unescaped space", pair: codecPublished, native: parent("az://warehouse/iceflow/a b"), wantErr: true},
		{name: "Error: location uses lowercase escapes", pair: codecPublished, native: parent("az://warehouse/iceflow/caf%c3%a9"), wantErr: true},
		{name: "Error: location escapes an unreserved byte", pair: codecPublished, native: parent("az://warehouse/iceflow/%61"), wantErr: true},
		{name: "Error: location escapes a structural slash", pair: codecPublished, native: parent("az://warehouse/iceflow%2Fa"), wantErr: true},
		{name: "Error: location has an unescaped dot segment", pair: codecPublished, native: parent("az://warehouse/iceflow/../a"), wantErr: true},
		{name: "Error: location has a trailing slash", pair: codecPublished, native: parent("az://warehouse/iceflow/"), wantErr: true},
		{name: "Error: location has no blob name", pair: codecPublished, native: parent("az://warehouse/"), wantErr: true},
		{name: "Error: location has an invalid container", pair: codecPublished, native: parent("az://Warehouse/iceflow/a"), wantErr: true},
		{name: "Error: location is not an az URI", pair: codecPublished, native: parent("https://warehouse/iceflow/a"), wantErr: true},
		{name: "Error: location has a query", pair: codecPublished, native: parent("az://warehouse/iceflow/a?b"), wantErr: true},
		{name: "Error: location has user information", pair: codecPublished, native: parent("az://user@warehouse/iceflow/a"), wantErr: true},
		{name: "Error: location escapes invalid UTF-8", pair: codecPublished, native: parent("az://warehouse/iceflow/%FF"), wantErr: true},
		{name: "Error: location has a malformed escape", pair: codecPublished, native: parent("az://warehouse/iceflow/%G1"), wantErr: true},
		{
			name: "Error: create grant namespace contains a slash", pair: codecPopulated, wantErr: true,
			native: edit(func(s *model.CatalogSnapshot) { s.CreateGrants[0].Namespace = "sales/eu" }),
		},
		{
			name: "Error: create grants repeat a key", pair: codecPopulated, wantErr: true,
			native: edit(func(s *model.CatalogSnapshot) { s.CreateGrants = append(s.CreateGrants, s.CreateGrants[0]) }),
		},
		{
			name: "Error: entra principal subject is not a UUID", pair: codecPopulated, wantErr: true,
			native: edit(func(s *model.CatalogSnapshot) { s.CreateGrants[1].Principal.SubjectID = "alice" }),
		},
		{
			name: "Error: principal provider is empty", pair: codecPopulated, wantErr: true,
			native: edit(func(s *model.CatalogSnapshot) { s.CreateGrants[0].Principal.Provider = "" }),
		},
		{
			name: "Error: principal tenant is not valid UTF-8", pair: codecPopulated, wantErr: true,
			native: edit(func(s *model.CatalogSnapshot) { s.CreateGrants[0].Principal.TenantID = "\xff" }),
		},
		{
			name: "Error: table map key differs from the table name", pair: codecPopulated, wantErr: true,
			native: edit(func(s *model.CatalogSnapshot) {
				s.Tables[model.NewTableName("sales.eu", "other")] = s.Tables[codecAccounts]
				delete(s.Tables, codecAccounts)
			}),
		},
		{
			name: "Error: table name contains a control character", pair: codecPopulated, wantErr: true,
			native: rename(model.NewTableName("sales.eu", "acc\x00ounts")),
		},
		{name: "Error: table namespace is empty", pair: codecPopulated, native: rename(model.NewTableName("", "accounts")), wantErr: true},
		{
			name: "Error: table ID is the nil UUID", pair: codecPopulated, wantErr: true,
			native: table(codecAccounts, func(table *model.Table) { table.ID = model.TableID{} }),
		},
		{
			name: "Error: tables repeat a UUID", pair: codecPopulated, wantErr: true,
			native: table(codecAccounts, func(table *model.Table) { table.ID = customersID }),
		},
		{
			name: "Error: table metadata location is not canonical", pair: codecPopulated, wantErr: true,
			native: table(codecAccounts, func(table *model.Table) { table.Metadata.Location = "az://warehouse/iceflow/a b" }),
		},
		{
			name: "Error: owner has no node", pair: codecPopulated, wantErr: true,
			native: table(codecAccounts, func(table *model.Table) { table.Owner.Node = "" }),
		},
		{
			name: "Error: owner has no endpoint", pair: codecPopulated, wantErr: true,
			native: table(codecAccounts, func(table *model.Table) { table.Owner.Endpoint = "" }),
		},
		{
			name: "Error: owner replica ID is zero", pair: codecPopulated, wantErr: true,
			native: table(codecAccounts, func(table *model.Table) { table.Owner.ReplicaID = 0 }),
		},
		{
			name: "Error: owner incarnation is not a UUID", pair: codecPopulated, wantErr: true,
			native: table(codecAccounts, func(table *model.Table) { table.Owner.Incarnation = "incarnation" }),
		},
		{
			name: "Error: owner generation is the nil UUID", pair: codecPopulated, wantErr: true,
			native: table(codecAccounts, func(table *model.Table) { table.Owner.Generation = model.GenerationID{} }),
		},
		{
			name: "Error: owner generation is not the snapshot's cluster generation", pair: codecPopulated, wantErr: true,
			native: table(codecAccounts, func(table *model.Table) { table.Owner.Generation = otherGeneration }),
		},
		{
			name: "Error: ACL permission is unspecified", pair: codecPopulated, wantErr: true,
			native: table(codecCustomers, func(table *model.Table) {
				table.ACL[0].Permission = pb.TablePermission_TABLE_PERMISSION_UNSPECIFIED
			}),
		},
		{
			name: "Error: ACL permission is unknown", pair: codecPopulated, wantErr: true,
			native: table(codecCustomers, func(table *model.Table) { table.ACL[0].Permission = 7 }),
		},
		{
			name: "Error: ACL repeats a principal", pair: codecPopulated, wantErr: true,
			native: table(codecCustomers, func(table *model.Table) {
				table.ACL = append(table.ACL, model.Grant{Principal: codecAlice, Permission: pb.TablePermission_TABLE_PERMISSION_READ})
			}),
		},
		{
			name: "Error: restore grants repeat a principal", pair: codecPopulated, wantErr: true,
			native: table(codecCustomers, func(table *model.Table) { table.RestoreGrants = append(table.RestoreGrants, codecBob) }),
		},
		{
			name: "Error: reference grants repeat a principal", pair: codecPopulated, wantErr: true,
			native: table(codecCustomers, func(table *model.Table) {
				table.ReferenceGrants = append(table.ReferenceGrants, codecOctocat)
			}),
		},
		{
			name: "Error: constraint is the zero value", pair: codecPopulated, wantErr: true,
			native: table(codecAccounts, func(table *model.Table) { table.Constraints = []model.Constraint{{}} }),
		},
		{
			name: "Error: constraints repeat an ID", pair: codecPopulated, wantErr: true,
			native: func(t *testing.T, s *model.CatalogSnapshot) {
				codecEditTable(s, codecCustomers, func(table *model.Table) {
					table.Constraints = append(table.Constraints, codecFreeze(t, codecNotNull(201, "customers_name_present", 2)))
				})
			},
		},
		{
			name: "Error: constraint ID repeats one of another table", pair: codecPopulated, wantErr: true,
			native: constraint(codecAccounts, codecNotNull(201, "accounts_id_present", 1)),
		},
		{
			name: "Error: constraints repeat a name", pair: codecPopulated, wantErr: true,
			native: constraint(codecCustomers, codecNotNull(209, "customers_pk", 2)),
		},
		{
			name: "Error: table has two primary keys", pair: codecPopulated, wantErr: true,
			native: constraint(codecCustomers, codecKey(209, "customers_alternate", true, 2)),
		},
		{
			name: "Error: index names a constraint absent from the table", pair: codecPopulated, wantErr: true,
			native: table(codecCustomers, func(table *model.Table) { table.Indexes = append(table.Indexes, codecIndex(table.Name, 205)) }),
		},
		{
			name: "Error: index names a NOT NULL constraint", pair: codecPopulated, wantErr: true,
			native: table(codecCustomers, func(table *model.Table) { table.Indexes = append(table.Indexes, codecIndex(table.Name, 203)) }),
		},
		{
			name: "Error: index names a CHECK constraint", pair: codecPopulated, wantErr: true,
			native: table(codecCustomers, func(table *model.Table) { table.Indexes = append(table.Indexes, codecIndex(table.Name, 204)) }),
		},
		{
			name: "Error: indexes repeat a constraint", pair: codecPopulated, wantErr: true,
			native: table(codecCustomers, func(table *model.Table) { table.Indexes = append(table.Indexes, table.Indexes[0]) }),
		},
		{
			name: "Error: foreign key parent table is absent", pair: codecPopulated, wantErr: true,
			native: foreignKey(func(fk *pb.ForeignKeyConstraint) { fk.ParentTableUuid = fixtureUUID(199) }),
		},
		{
			name: "Error: foreign key parent constraint is absent", pair: codecPopulated, wantErr: true,
			native: foreignKey(func(fk *pb.ForeignKeyConstraint) { fk.ParentConstraintId = fixtureUUID(299) }),
		},
		{
			name: "Error: foreign key parent constraint is in another table", pair: codecPopulated, wantErr: true,
			native: foreignKey(func(fk *pb.ForeignKeyConstraint) { fk.ParentTableUuid = fixtureUUID(101) }),
		},
		{
			name: "Error: foreign key parent is not a key", pair: codecPopulated, wantErr: true,
			native: foreignKey(func(fk *pb.ForeignKeyConstraint) { fk.ParentConstraintId = fixtureUUID(203) }),
		},
		{
			name: "Error: foreign key parent key is deferrable", pair: codecPopulated, wantErr: true,
			native: func(t *testing.T, s *model.CatalogSnapshot) {
				key := codecKey(201, "customers_pk", true, 1)
				key.Deferrable = true
				codecSetConstraint(t, s, codecCustomers, key)
			},
		},
		{
			name: "Error: foreign key arity differs from its parent key", pair: codecPopulated, wantErr: true,
			native: foreignKey(func(fk *pb.ForeignKeyConstraint) { fk.ChildFieldIds = []int32{2, 3} }),
		},
	}

	for _, test := range tests {
		pair := test.pair(t)
		if test.native != nil {
			test.native(t, &pair.native)
		}
		if test.stored != nil {
			test.stored(pair.stored)
		}
		ctx := t.Context()
		if test.ctx != nil {
			ctx = test.ctx(t)
		}
		input := pair.native.Immutable()
		before := input.Mutable()

		data, digest, err := catalog.EncodeSnapshot(ctx, input)
		switch {
		case err == nil && test.wantErr:
			t.Errorf("TestEncodeSnapshot(%s): got err == nil, want err != nil", test.name)
			continue
		case err != nil && !test.wantErr:
			t.Errorf("TestEncodeSnapshot(%s): got err == %s, want err == nil", test.name, err)
			continue
		case err != nil:
			want := test.wantType
			if want == errors.TypeUnknown {
				want = errors.TypeInvalidArgument
			}
			if err := checkCodecError(err, want); err != nil {
				t.Errorf("TestEncodeSnapshot(%s): %s", test.name, err)
			}
			if data != nil || digest != (model.Digest{}) {
				t.Errorf("TestEncodeSnapshot(%s): got bytes or a digest with an error", test.name)
			}
			continue
		}
		if diff := cmp.Diff(before, input.Mutable(), snapshotCmp); diff != "" {
			t.Errorf("TestEncodeSnapshot(%s): changed its input (-before +after):\n%s", test.name, diff)
		}
		if digest != sha256.Sum256(data) {
			t.Errorf("TestEncodeSnapshot(%s): digest does not cover the exact returned bytes", test.name)
		}
		// The persisted-format reference checks the bytes independently of the codec.
		var got storage.SnapshotRecord
		if err := decodeStrict(data, &got); err != nil {
			t.Errorf("TestEncodeSnapshot(%s): reference strict decode: %s", test.name, err)
			continue
		}
		if err := checkFixtureMessage(&got); err != nil {
			t.Errorf("TestEncodeSnapshot(%s): reference validation: %s", test.name, err)
		}
		if diff := recordDiff(pair.stored, &got); diff != "" {
			t.Errorf("TestEncodeSnapshot(%s): stored record differs:\n%s", test.name, diff)
		}
	}
}

func TestDecodeSnapshot(t *testing.T) {
	t.Parallel()
	body := func(f func(*storage.SnapshotBody)) func(*storage.SnapshotRecord) {
		return func(r *storage.SnapshotRecord) { f(codecBody(r)) }
	}
	table := func(i int, f func(*storage.CatalogTable)) func(*storage.SnapshotRecord) {
		return func(r *storage.SnapshotRecord) { f(codecBody(r).Tables[i]) }
	}
	constraint := func(i, j int, f func(*pb.Constraint)) func(*storage.SnapshotRecord) {
		return table(i, func(t *storage.CatalogTable) { f(t.Constraints[j]) })
	}
	foreignKey := func(j int, f func(*pb.ForeignKeyConstraint)) func(*storage.SnapshotRecord) {
		return constraint(1, j, func(c *pb.Constraint) { f(c.GetForeignKey()) })
	}
	genesis := func(f func(*storage.GenesisSnapshot)) func(*storage.SnapshotRecord) {
		return func(r *storage.SnapshotRecord) { f(r.GetGenesis()) }
	}
	unknown := protowire.AppendVarint(protowire.AppendTag(nil, 99, protowire.VarintType), 1)
	tests := []struct {
		name string
		pair func(*testing.T) snapshotPair
		// stored edits the record before it is marshaled, native edits the snapshot it must decode to, and data
		// rewrites the marshaled bytes.
		stored   func(*storage.SnapshotRecord)
		native   func(*testing.T, *model.CatalogSnapshot)
		data     func(*testing.T, []byte) []byte
		ctx      func(*testing.T) context.Context
		wantErr  bool
		wantType errors.Type
	}{
		{name: "Success: genesis record", pair: codecGenesis},
		{name: "Success: published record without grants or tables", pair: codecPublished},
		{name: "Success: published record with grants, tables, constraints and indexes", pair: codecPopulated},
		{name: "Success: fields in descending number order at every depth", pair: codecPopulated, data: codecReorder},
		{
			name: "Success: repeated singular field keeps its last value", pair: codecPublished,
			data: func(_ *testing.T, data []byte) []byte {
				return protowire.AppendVarint(protowire.AppendTag(data, 1, protowire.VarintType), 1)
			},
		},
		{
			name: "Success: CHECK predicate at the model's nesting limit", pair: codecPopulated,
			stored: constraint(0, 3, func(c *pb.Constraint) { c.GetCheck().Predicate = codecNested(62) }),
			native: func(t *testing.T, s *model.CatalogSnapshot) {
				codecSetConstraint(t, s, codecCustomers, codecCheck(204, "customers_id_positive", codecNested(62)))
			},
		},
		{name: "Success: repeated numbers unpacked at every depth", pair: codecPopulated, data: codecUnpack},
		{
			name: "Success: a repeated singular message merges into the first", pair: codecPublished,
			// A later body carrying only the commit seconds keeps the earlier body's other fields and the nanos.
			data: func(t *testing.T, data []byte) []byte {
				seconds := codecNumber(&timestamppb.Timestamp{}, "seconds")
				leaf := protowire.AppendVarint(protowire.AppendTag(nil, seconds, protowire.VarintType), uint64(codecTime.Unix()))
				return codecWrap(t, data, leaf, &storage.SnapshotRecord{}, "published", "body", "committed_at")
			},
		},
		{
			name: "Success: reference digest is all zeros", pair: codecGenesis,
			stored: genesis(func(g *storage.GenesisSnapshot) { g.GenesisValidation.Sha256 = codecZeroSHA }),
			native: func(_ *testing.T, s *model.CatalogSnapshot) { s.GenesisValidation.Digest = model.Digest{} },
		},
		{
			name: "Success: committed time is 0001-01-01T00:00:00Z", pair: codecGenesis,
			stored: genesis(func(g *storage.GenesisSnapshot) { g.CommittedAt = &timestamppb.Timestamp{Seconds: codecYearOne} }),
			native: func(_ *testing.T, s *model.CatalogSnapshot) { s.CommittedAt = time.Time{} },
		},
		{
			name: "Success: parent, request and proposal digests are all zeros", pair: codecPublished,
			stored: func(r *storage.SnapshotRecord) {
				body := codecBody(r)
				body.ParentSnapshotSha256, body.RequestDigest, r.GetPublished().ProposalDigest = codecZeroSHA, codecZeroSHA, codecZeroSHA
			},
			native: func(_ *testing.T, s *model.CatalogSnapshot) {
				s.Parent.Digest, s.RequestDigest, s.ProposalDigest = model.Digest{}, model.Digest{}, model.Digest{}
			},
		},
		{name: "Error: canceled context", pair: codecPopulated, ctx: codecCanceled, wantErr: true, wantType: errors.TypeCanceled},
		{
			name: "Error: expired deadline", pair: codecPopulated, ctx: codecExpired, wantErr: true,
			wantType: errors.TypeDeadlineExceeded,
		},
		{
			name: "Error: context canceled after the bytes are parsed", pair: codecGenesis, ctx: codecCancelDuring, wantErr: true,
			wantType: errors.TypeCanceled,
		},
		{name: "Error: data is empty", pair: codecPublished, data: func(*testing.T, []byte) []byte { return nil }, wantErr: true},
		{
			name: "Error: data is not protobuf", pair: codecPublished, wantErr: true,
			data: func(*testing.T, []byte) []byte { return []byte{0xff, 0xff} },
		},
		{
			name: "Error: data is truncated", pair: codecPublished, wantErr: true,
			data: func(_ *testing.T, data []byte) []byte { return data[:len(data)-1] },
		},
		{name: "Error: format version is 0", pair: codecPublished, stored: func(r *storage.SnapshotRecord) { r.FormatVersion = 0 }, wantErr: true},
		{name: "Error: format version is 2", pair: codecPublished, stored: func(r *storage.SnapshotRecord) { r.FormatVersion = 2 }, wantErr: true},
		{name: "Error: record has no snapshot", pair: codecPublished, stored: func(r *storage.SnapshotRecord) { r.Snapshot = nil }, wantErr: true},
		{
			name: "Error: published snapshot has no body", pair: codecPublished, wantErr: true,
			stored: func(r *storage.SnapshotRecord) { r.GetPublished().Body = nil },
		},
		{
			name: "Error: record has an unknown field", pair: codecPublished, wantErr: true,
			data: func(_ *testing.T, data []byte) []byte { return append(data, unknown...) },
		},
		{
			name: "Error: owner has an unknown field", pair: codecPopulated, wantErr: true,
			stored: table(0, func(t *storage.CatalogTable) { t.Owner.ProtoReflect().SetUnknown(unknown) }),
		},
		{
			name: "Error: known field has the wrong wire type", pair: codecPublished, wantErr: true,
			data: func(_ *testing.T, data []byte) []byte {
				version := codecNumber(&storage.SnapshotRecord{}, "format_version")
				return protowire.AppendFixed32(protowire.AppendTag(data, version, protowire.Fixed32Type), 1)
			},
		},
		{
			name: "Error: message field is encoded as a group", pair: codecPublished, wantErr: true,
			data: func(_ *testing.T, data []byte) []byte {
				published := codecNumber(&storage.SnapshotRecord{}, "published")
				return protowire.AppendTag(protowire.AppendTag(data, published, protowire.StartGroupType), published, protowire.EndGroupType)
			},
		},
		{
			name: "Error: packed numbers end inside a varint", pair: codecPublished, wantErr: true,
			data: func(t *testing.T, data []byte) []byte {
				fields := codecNumber(&pb.KeyConstraint{}, "field_ids")
				leaf := protowire.AppendBytes(protowire.AppendTag(nil, fields, protowire.BytesType), []byte{1, 0x80})
				return codecWrap(t, data, leaf, &storage.SnapshotRecord{}, "published", "body", "tables", "constraints", "primary_key")
			},
		},
		{
			name: "Error: constraint has an unknown field", pair: codecPopulated, wantErr: true,
			stored: constraint(0, 0, func(c *pb.Constraint) { c.ProtoReflect().SetUnknown(unknown) }),
		},
		{
			name: "Error: ACL permission is an unknown enum value", pair: codecPopulated, wantErr: true,
			stored: table(0, func(t *storage.CatalogTable) { t.Acl[0].Permission = 99 }),
		},
		{
			name: "Error: foreign key action is an unknown enum value", pair: codecPopulated, wantErr: true,
			stored: foreignKey(1, func(fk *pb.ForeignKeyConstraint) { fk.OnDelete = 99 }),
		},
		{
			name: "Error: ACL permission is unspecified", pair: codecPopulated, wantErr: true,
			stored: table(0, func(t *storage.CatalogTable) { t.Acl[0].Permission = pb.TablePermission_TABLE_PERMISSION_UNSPECIFIED }),
		},
		{
			name: "Error: genesis lacks its generation record", pair: codecGenesis, wantErr: true,
			stored: genesis(func(g *storage.GenesisSnapshot) { g.GenerationRecord = nil }),
		},
		{
			name: "Error: genesis lacks its validation receipt", pair: codecGenesis, wantErr: true,
			stored: genesis(func(g *storage.GenesisSnapshot) { g.GenesisValidation = nil }),
		},
		{
			name: "Error: reference digest is uppercase hex", pair: codecGenesis, wantErr: true,
			stored: genesis(func(g *storage.GenesisSnapshot) {
				g.GenerationRecord.Sha256 = strings.ToUpper(g.GenerationRecord.Sha256)
			}),
		},
		{
			name: "Error: reference digest is short", pair: codecGenesis, wantErr: true,
			stored: genesis(func(g *storage.GenesisSnapshot) { g.GenesisValidation.Sha256 = g.GenesisValidation.Sha256[:63] }),
		},
		{
			name: "Error: snapshot ID is uppercase", pair: codecPublished, wantErr: true,
			stored: body(func(b *storage.SnapshotBody) { b.SnapshotId = "0199A37E-94CB-7F74-B0F0-9CF892634C81" }),
		},
		{
			name: "Error: cluster generation is not a UUID", pair: codecPublished, wantErr: true,
			stored: body(func(b *storage.SnapshotBody) { b.ClusterGeneration = "generation-7" }),
		},
		{
			name: "Error: committed time is missing", pair: codecPublished, wantErr: true,
			stored: body(func(b *storage.SnapshotBody) { b.CommittedAt = nil }),
		},
		{
			name: "Error: committed time has out-of-range nanos", pair: codecPublished, wantErr: true,
			stored: body(func(b *storage.SnapshotBody) { b.CommittedAt.Nanos = 1_000_000_000 }),
		},
		{
			name: "Error: committed time is before year 0001", pair: codecPublished, wantErr: true,
			stored: body(func(b *storage.SnapshotBody) { b.CommittedAt = &timestamppb.Timestamp{Seconds: codecYearOne - 1} }),
		},
		{
			name: "Error: committed time is after year 9999", pair: codecPublished, wantErr: true,
			stored: body(func(b *storage.SnapshotBody) { b.CommittedAt = &timestamppb.Timestamp{Seconds: 253402300800} }),
		},
		{name: "Error: sequence is zero", pair: codecPublished, stored: body(func(b *storage.SnapshotBody) { b.Sequence = 0 }), wantErr: true},
		{name: "Error: attempt is zero", pair: codecPublished, stored: body(func(b *storage.SnapshotBody) { b.AttemptId = 0 }), wantErr: true},
		{
			name: "Error: parent ID equals snapshot ID", pair: codecPublished, wantErr: true,
			stored: body(func(b *storage.SnapshotBody) { b.ParentSnapshotId = b.SnapshotId }),
		},
		{
			name: "Error: parent location uses lowercase escapes", pair: codecPublished, wantErr: true,
			stored: body(func(b *storage.SnapshotBody) { b.ParentSnapshotLocation = "az://warehouse/iceflow/caf%c3%a9" }),
		},
		{
			name: "Error: parent location escapes an unreserved byte", pair: codecPublished, wantErr: true,
			stored: body(func(b *storage.SnapshotBody) { b.ParentSnapshotLocation = "az://warehouse/iceflow/%61" }),
		},
		{
			name: "Error: proposal digest is missing", pair: codecPublished, wantErr: true,
			stored: func(r *storage.SnapshotRecord) { r.GetPublished().ProposalDigest = "" },
		},
		{
			name: "Error: transaction ID is not hex", pair: codecPublished, wantErr: true,
			stored: body(func(b *storage.SnapshotBody) { b.TransactionId = "transaction" }),
		},
		{
			name: "Error: create grants are out of order", pair: codecPopulated, wantErr: true,
			stored: body(func(b *storage.SnapshotBody) {
				b.NamespaceCreateGrants[0], b.NamespaceCreateGrants[1] = b.NamespaceCreateGrants[1], b.NamespaceCreateGrants[0]
			}),
		},
		{
			name: "Error: create grants repeat a key", pair: codecPopulated, wantErr: true,
			stored: body(func(b *storage.SnapshotBody) {
				b.NamespaceCreateGrants[2] = proto.Clone(b.NamespaceCreateGrants[1]).(*storage.NamespaceGrant)
			}),
		},
		{
			name: "Error: tables are out of order", pair: codecPopulated, wantErr: true,
			stored: body(func(b *storage.SnapshotBody) { b.Tables[0], b.Tables[1] = b.Tables[1], b.Tables[0] }),
		},
		{
			name: "Error: tables repeat a name", pair: codecPopulated, wantErr: true,
			stored: body(func(b *storage.SnapshotBody) {
				b.Tables[2].Table = proto.Clone(b.Tables[1].Table).(*pb.TableIdentifier)
			}),
		},
		{
			name: "Error: tables repeat a UUID", pair: codecPopulated, wantErr: true,
			stored: body(func(b *storage.SnapshotBody) { b.Tables[2].TableUuid = b.Tables[0].TableUuid }),
		},
		{
			name: "Error: table UUID is not a UUID", pair: codecPopulated, wantErr: true,
			stored: table(2, func(t *storage.CatalogTable) { t.TableUuid = "accounts" }),
		},
		{
			name: "Error: table identifier is missing", pair: codecPopulated, wantErr: true,
			stored: table(2, func(t *storage.CatalogTable) { t.Table = nil }),
		},
		{
			name: "Error: table name contains a slash", pair: codecPopulated, wantErr: true,
			stored: table(2, func(t *storage.CatalogTable) { t.Table.Name = "acc/ounts" }),
		},
		{
			name: "Error: ACL is out of order", pair: codecPopulated, wantErr: true,
			stored: table(0, func(t *storage.CatalogTable) { t.Acl[0], t.Acl[1] = t.Acl[1], t.Acl[0] }),
		},
		{
			name: "Error: ACL repeats a principal with another permission", pair: codecPopulated, wantErr: true,
			stored: table(0, func(t *storage.CatalogTable) {
				t.Acl[1] = &pb.Grant{Principal: codecPrincipal(codecAlice), Permission: pb.TablePermission_TABLE_PERMISSION_READ}
			}),
		},
		{
			name: "Error: restore grants are out of order", pair: codecPopulated, wantErr: true,
			stored: table(0, func(t *storage.CatalogTable) { slices.Reverse(t.RestoreGrants) }),
		},
		{
			name: "Error: reference grants repeat a principal", pair: codecPopulated, wantErr: true,
			stored: table(0, func(t *storage.CatalogTable) {
				t.ReferenceGrants = append(t.ReferenceGrants, codecPrincipal(codecOctocat))
			}),
		},
		{
			name: "Error: constraints are out of order", pair: codecPopulated, wantErr: true,
			stored: table(0, func(t *storage.CatalogTable) { t.Constraints[0], t.Constraints[1] = t.Constraints[1], t.Constraints[0] }),
		},
		{
			name: "Error: constraints repeat an ID", pair: codecPopulated, wantErr: true,
			stored: table(0, func(t *storage.CatalogTable) { t.Constraints[2].Id = t.Constraints[1].Id }),
		},
		{
			name: "Error: constraint ID repeats one of another table", pair: codecPopulated, wantErr: true,
			stored: table(2, func(t *storage.CatalogTable) {
				t.Constraints = append(t.Constraints, codecNotNull(201, "accounts_id_present", 1))
			}),
		},
		{
			name: "Error: constraint indexes are out of order", pair: codecPopulated, wantErr: true,
			stored: table(0, func(t *storage.CatalogTable) {
				t.ConstraintIndexes[0], t.ConstraintIndexes[1] = t.ConstraintIndexes[1], t.ConstraintIndexes[0]
			}),
		},
		{
			name: "Error: constraint has no definition", pair: codecPopulated, wantErr: true,
			stored: constraint(0, 2, func(c *pb.Constraint) { c.Definition = nil }),
		},
		{
			name: "Error: constraints repeat a name", pair: codecPopulated, wantErr: true,
			stored: constraint(0, 2, func(c *pb.Constraint) { c.Name = "customers_pk" }),
		},
		{
			name: "Error: table has two primary keys", pair: codecPopulated, wantErr: true,
			stored: constraint(0, 1, func(c *pb.Constraint) {
				c.Definition = &pb.Constraint_PrimaryKey{PrimaryKey: c.GetUnique()}
			}),
		},
		{
			name: "Error: index names a CHECK constraint", pair: codecPopulated, wantErr: true,
			stored: table(0, func(t *storage.CatalogTable) {
				t.ConstraintIndexes = append(t.ConstraintIndexes, codecDescriptor(codecCustomers, 204))
			}),
		},
		{
			name: "Error: index names a constraint absent from the table", pair: codecPopulated, wantErr: true,
			stored: table(0, func(t *storage.CatalogTable) {
				t.ConstraintIndexes = append(t.ConstraintIndexes, codecDescriptor(codecCustomers, 205))
			}),
		},
		{
			name: "Error: foreign key parent table is absent", pair: codecPopulated, wantErr: true,
			stored: foreignKey(1, func(fk *pb.ForeignKeyConstraint) { fk.ParentTableUuid = fixtureUUID(199) }),
		},
		{
			name: "Error: foreign key parent constraint is in another table", pair: codecPopulated, wantErr: true,
			stored: foreignKey(1, func(fk *pb.ForeignKeyConstraint) { fk.ParentTableUuid = fixtureUUID(101) }),
		},
		{
			name: "Error: foreign key parent key is deferrable", pair: codecPopulated, wantErr: true,
			stored: constraint(0, 0, func(c *pb.Constraint) { c.Deferrable = true }),
		},
		{
			name: "Error: foreign key arity differs from its parent key", pair: codecPopulated, wantErr: true,
			stored: foreignKey(3, func(fk *pb.ForeignKeyConstraint) { fk.ChildFieldIds = []int32{4} }),
		},
		{
			name: "Error: entra principal tenant is not a UUID", pair: codecPopulated, wantErr: true,
			stored: body(func(b *storage.SnapshotBody) { b.NamespaceCreateGrants[3].Principal.TenantId = "contoso" }),
		},
		{
			name: "Error: principal subject is empty", pair: codecPopulated, wantErr: true,
			stored: body(func(b *storage.SnapshotBody) { b.NamespaceCreateGrants[0].Principal.SubjectId = "" }),
		},
		{name: "Error: owner is missing", pair: codecPopulated, stored: table(2, func(t *storage.CatalogTable) { t.Owner = nil }), wantErr: true},
		{
			name: "Error: owner replica ID is zero", pair: codecPopulated, wantErr: true,
			stored: table(2, func(t *storage.CatalogTable) { t.Owner.ReplicaId = 0 }),
		},
		{
			name: "Error: owner incarnation is uppercase", pair: codecPopulated, wantErr: true,
			stored: table(2, func(t *storage.CatalogTable) { t.Owner.ProcessIncarnation = "0199A370-6A14-7452-9B70-AE7F12F02817" }),
		},
		{
			name: "Error: owner generation is not a UUID", pair: codecPopulated, wantErr: true,
			stored: table(2, func(t *storage.CatalogTable) { t.Owner.Generation = "generation" }),
		},
		{
			name: "Error: owner generation is not the snapshot's cluster generation", pair: codecPopulated, wantErr: true,
			stored: table(2, func(t *storage.CatalogTable) { t.Owner.Generation = fixtureUUID(3000) }),
		},
		{
			name: "Error: CHECK predicate exceeds the model's nesting limit", pair: codecPopulated, wantErr: true,
			stored: constraint(0, 3, func(c *pb.Constraint) { c.GetCheck().Predicate = codecNested(63) }),
		},
	}

	for _, test := range tests {
		pair := test.pair(t)
		if test.stored != nil {
			test.stored(pair.stored)
		}
		if test.native != nil {
			test.native(t, &pair.native)
		}
		data, err := proto.Marshal(pair.stored)
		if err != nil {
			t.Fatalf("TestDecodeSnapshot(%s): marshaling the record: %s", test.name, err)
		}
		if test.data != nil {
			data = test.data(t, data)
		}
		ctx := t.Context()
		if test.ctx != nil {
			ctx = test.ctx(t)
		}
		owned := bytes.Clone(data)

		got, err := catalog.DecodeSnapshot(ctx, owned, sha256.Sum256(data))
		switch {
		case err == nil && test.wantErr:
			t.Errorf("TestDecodeSnapshot(%s): got err == nil, want err != nil", test.name)
			continue
		case err != nil && !test.wantErr:
			t.Errorf("TestDecodeSnapshot(%s): got err == %s, want err == nil", test.name, err)
			continue
		case err != nil:
			want := test.wantType
			if want == errors.TypeUnknown {
				want = errors.TypeCorruptMetadata
			}
			if err := checkCodecError(err, want); err != nil {
				t.Errorf("TestDecodeSnapshot(%s): %s", test.name, err)
			}
			if got.GetVersion() != 0 || !got.GetID().IsZero() {
				t.Errorf("TestDecodeSnapshot(%s): got a snapshot with an error", test.name)
			}
			continue
		}
		// The snapshot must own its values rather than alias the caller's buffer.
		clear(owned)
		if diff := cmp.Diff(pair.native, got.Mutable(), snapshotCmp); diff != "" {
			t.Errorf("TestDecodeSnapshot(%s): snapshot (-want +got):\n%s", test.name, diff)
		}
		again, _, err := catalog.EncodeSnapshot(t.Context(), got)
		if err != nil {
			t.Errorf("TestDecodeSnapshot(%s): re-encoding: %s", test.name, err)
			continue
		}
		var stored storage.SnapshotRecord
		if err := proto.Unmarshal(again, &stored); err != nil {
			t.Fatalf("TestDecodeSnapshot(%s): unmarshaling the re-encoded record: %s", test.name, err)
		}
		if diff := recordDiff(pair.stored, &stored); diff != "" {
			t.Errorf("TestDecodeSnapshot(%s): re-encoded record differs:\n%s", test.name, diff)
		}
	}
}

// TestDecodeSnapshotFixtures decodes the frozen persisted-format goldens, which the persisted reference validates
// independently of the codec.
func TestDecodeSnapshotFixtures(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		file string
	}{
		{name: "Success: genesis snapshot fixture", file: "genesis-snapshot.pb"},
		{name: "Success: published snapshot fixture", file: "published-snapshot.pb"},
	}

	for _, test := range tests {
		data, err := os.ReadFile(filepath.Join(fixtureDir, test.file))
		if err != nil {
			t.Fatalf("TestDecodeSnapshotFixtures(%s): %s", test.name, err)
		}
		var want storage.SnapshotRecord
		if err := decodeStrict(data, &want); err != nil {
			t.Fatalf("TestDecodeSnapshotFixtures(%s): reference strict decode: %s", test.name, err)
		}
		got, err := catalog.DecodeSnapshot(t.Context(), data, sha256.Sum256(data))
		if err != nil {
			t.Errorf("TestDecodeSnapshotFixtures(%s): got err == %s, want err == nil", test.name, err)
			continue
		}
		if id, sequence := snapshotIdentity(&want); got.GetID().String() != id || got.GetSequence() != sequence {
			t.Errorf("TestDecodeSnapshotFixtures(%s): got snapshot %s at %d, want %s at %d", test.name, got.GetID(), got.GetSequence(), id, sequence)
		}
		again, _, err := catalog.EncodeSnapshot(t.Context(), got)
		if err != nil {
			t.Errorf("TestDecodeSnapshotFixtures(%s): re-encoding: %s", test.name, err)
			continue
		}
		var stored storage.SnapshotRecord
		if err := proto.Unmarshal(again, &stored); err != nil {
			t.Fatalf("TestDecodeSnapshotFixtures(%s): unmarshaling the re-encoded record: %s", test.name, err)
		}
		if diff := recordDiff(&want, &stored); diff != "" {
			t.Errorf("TestDecodeSnapshotFixtures(%s): re-encoded record differs:\n%s", test.name, diff)
		}
	}
}

// TestSnapshotCodecCeilings checks the codec's resource ceilings of 100,000 message occurrences, 64 MiB of expanded
// payload and 64 MiB of record bytes, and that a rejection or cancellation comes before the conversion, unmarshal or
// marshal work that the ceilings bound, or soon after that work starts. That is measured as the heap allocated during
// the call. The allocation counters are process-wide, so this test is not parallel: top-level parallel tests start
// only after every sequential one has returned.
func TestSnapshotCodecCeilings(t *testing.T) {
	// earlyAlloc leaves room for an error and lazy initialization, yet is at most half of the 8 MiB or more that
	// converting or unmarshaling any input here allocates, and under a quarter of the 18 MiB or more that a whole
	// call on a 100,000-message input allocates.
	const earlyAlloc = 4 * sizes.MiB
	encode := func(pair snapshotPair) func(context.Context) error {
		snapshot := pair.native.Immutable()
		return func(ctx context.Context) error {
			_, _, err := catalog.EncodeSnapshot(ctx, snapshot)
			return err
		}
	}
	decode := func(data []byte) func(context.Context) error {
		digest := sha256.Sum256(data)
		return func(ctx context.Context) error {
			_, err := catalog.DecodeSnapshot(ctx, data, digest)
			return err
		}
	}
	tests := []struct {
		name string
		// call prepares the input outside the measured call.
		call     func(*testing.T) func(context.Context) error
		ctx      func(*testing.T) context.Context
		wantErr  bool
		wantType errors.Type
	}{
		{
			name: "Success: encode exactly 100,000 messages",
			call: func(t *testing.T) func(context.Context) error { return encode(codecBroad(t, 49_996, 0)) },
		},
		{
			name: "Success: decode exactly 100,000 messages",
			call: func(t *testing.T) func(context.Context) error {
				return decode(codecMarshal(t, codecBroad(t, 49_996, 0).stored))
			},
		},
		{
			name: "Success: encode a record of exactly 64 MiB",
			call: func(t *testing.T) func(context.Context) error { return encode(codecSized(t, 64*sizes.MiB)) },
		},
		{
			name: "Success: decode a record of exactly 64 MiB",
			call: func(t *testing.T) func(context.Context) error {
				data := codecMarshal(t, codecSized(t, 64*sizes.MiB).stored)
				if len(data) != 64*sizes.MiB {
					t.Fatalf("the record is %d bytes, want exactly 64 MiB", len(data))
				}
				return decode(data)
			},
		},
		{
			name: "Error: encode 100,001 messages", wantErr: true, wantType: errors.TypeInvalidArgument,
			call: func(t *testing.T) func(context.Context) error { return encode(codecBroad(t, 49_996, 1)) },
		},
		{
			name: "Error: decode 100,001 messages", wantErr: true, wantType: errors.TypeCorruptMetadata,
			call: func(t *testing.T) func(context.Context) error {
				return decode(codecMarshal(t, codecBroad(t, 49_996, 1).stored))
			},
		},
		{
			// 65 grants share one 1 MiB tenant: 1 MiB in memory but 65 MiB once each grant holds its own copy.
			name: "Error: encode one shared string expanding past 64 MiB of payload", wantErr: true,
			wantType: errors.TypeInvalidArgument,
			call:     func(t *testing.T) func(context.Context) error { return encode(codecShared(t, 65, sizes.MiB)) },
		},
		{
			name: "Error: encode a record of more than 64 MiB", wantErr: true, wantType: errors.TypeInvalidArgument,
			call: func(t *testing.T) func(context.Context) error {
				// 64 grants share a tenant long enough that the payload is within 64 MiB but the record's bytes are not.
				base := codecStrings(codecShared(t, 64, 0).stored.ProtoReflect())
				pair := codecShared(t, 64, (64*sizes.MiB-base)/64)
				if codecStrings(pair.stored.ProtoReflect()) > 64*sizes.MiB || proto.Size(pair.stored) <= 64*sizes.MiB {
					t.Fatal("the shared-tenant record is not within the payload ceiling and over the byte ceiling")
				}
				return encode(pair)
			},
		},
		{
			// One canonical location fills the payload to exactly 64 MiB, so only the record's tags and lengths take
			// it past the byte ceiling, which must be found before the location is checked by escaping it again.
			name: "Error: encode a long location in a record of more than 64 MiB", wantErr: true,
			wantType: errors.TypeInvalidArgument,
			call: func(t *testing.T) func(context.Context) error {
				pair := codecGenesis(t)
				proof := pair.native.GenerationProof
				proof.Location += strings.Repeat("a", 64*sizes.MiB-codecStrings(pair.stored.ProtoReflect()))
				pair.native.GenerationProof = proof
				pair.stored.GetGenesis().GenerationRecord = codecStoredRef(proof)
				if codecStrings(pair.stored.ProtoReflect()) != 64*sizes.MiB || proto.Size(pair.stored) <= 64*sizes.MiB {
					t.Fatal("the long-location record is not exactly at the payload ceiling and over the byte ceiling")
				}
				return encode(pair)
			},
		},
		{
			// One byte over the byte ceiling, with its payload within 64 MiB, so only the byte ceiling rejects it.
			name: "Error: decode a record of more than 64 MiB", wantErr: true, wantType: errors.TypeCorruptMetadata,
			call: func(t *testing.T) func(context.Context) error {
				pair := codecSized(t, 64*sizes.MiB+1)
				if codecStrings(pair.stored.ProtoReflect()) > 64*sizes.MiB {
					t.Fatal("the record's payload is not within the payload ceiling")
				}
				return decode(codecMarshal(t, pair.stored))
			},
		},
		{
			name: "Error: decode packed numbers expanding past 64 MiB of payload", wantErr: true,
			wantType: errors.TypeCorruptMetadata,
			call: func(t *testing.T) func(context.Context) error {
				// A later table's primary key packs 16 Mi + 1 one-byte field IDs: 16 MiB of bytes but over 64 MiB as
				// int32s.
				data := codecWrap(t, codecMarshal(t, codecPublished(t).stored), codecOnes(16<<20+1),
					&storage.SnapshotRecord{}, "published", "body", "tables", "constraints", "primary_key")
				return decode(data)
			},
		},
		{
			// Unmarshaling copies a list's earlier numbers into a new array for each nonempty packed run, and
			// nothing for an empty one, so the runs here are charged 4*(1+2+...+5,792) bytes.
			name: "Success: decode packed runs that unmarshaling copies up to 64 MiB of payload",
			call: func(t *testing.T) func(context.Context) error { return decode(codecRuns(t, 0)) },
		},
		{
			name: "Error: decode packed runs that unmarshaling copies past 64 MiB of payload", wantErr: true,
			wantType: errors.TypeCorruptMetadata,
			call:     func(t *testing.T) func(context.Context) error { return decode(codecRuns(t, 1)) },
		},
		{
			// 850 occurrences of one primary key, each adding 50 field IDs, merge into one list, so unmarshaling
			// copies 4*50*(1+2+...+850) bytes. A field outside the definition between them does not stop the merging.
			name: "Error: decode merged key definitions that unmarshaling copies past 64 MiB of payload", wantErr: true,
			wantType: errors.TypeCorruptMetadata,
			call: func(t *testing.T) func(context.Context) error {
				deferrable := protowire.AppendTag(nil, codecNumber(&pb.Constraint{}, "deferrable"), protowire.VarintType)
				deferrable = protowire.AppendVarint(deferrable, 0)
				var definitions [][]byte
				for i := range int32(850) {
					primary := codecMember(t, "primary_key", codecRun(codecIDs(50*i+1, 50*i+50)...))
					definitions = append(definitions, primary, deferrable)
				}
				return decode(codecKeyed(t, codecPublished(t), codecConstraint(t, 300, "pk", definitions...)))
			},
		},
		{
			// A key's first 65,536 field IDs are unpacked and its next 256 come one per packed run, each of which
			// copies every ID before it.
			name:     "Error: decode packed runs after unpacked IDs that unmarshaling copies past 64 MiB of payload",
			wantErr:  true,
			wantType: errors.TypeCorruptMetadata,
			call: func(t *testing.T) func(context.Context) error {
				number := codecNumber(&pb.KeyConstraint{}, "field_ids")
				var fields []byte
				for _, id := range codecIDs(1, 65_536) {
					fields = protowire.AppendVarint(protowire.AppendTag(fields, number, protowire.VarintType), uint64(id))
				}
				for _, id := range codecIDs(65_537, 65_536+256) {
					fields = append(fields, codecRun(id)...)
				}
				key := codecConstraint(t, 300, "pk", codecMember(t, "primary_key", fields))
				return decode(codecKeyed(t, codecPublished(t), key))
			},
		},
		{
			// 5,000 unique constraints each merge two definitions of one field ID. Each constraint is a new message
			// with its own list, so no run copies another constraint's IDs.
			name: "Success: decode many constraints that each merge two key definitions",
			call: func(t *testing.T) func(context.Context) error {
				constraints := make([][]byte, 0, 5_000)
				for i := range int32(5_000) {
					constraints = append(constraints, codecConstraint(t, 10_000+int(i), fmt.Sprintf("unique_%04d", i),
						codecMember(t, "unique", codecRun(2*i+1)), codecMember(t, "unique", codecRun(2*i+2))))
				}
				return decode(codecKeyed(t, codecPublished(t), constraints...))
			},
		},
		{
			// Each key of 1 Mi field IDs is replaced by another member of its definition, and that by a key merged
			// from 16 definitions of one ID each. Replacing by any member starts a new list, so no later run copies
			// the first key's IDs, though they stay charged.
			name: "Success: decode key definitions replaced by every other member",
			call: func(t *testing.T) func(context.Context) error {
				replaced := func(id int, name string, key, other protoreflect.Name, first int32) []byte {
					definitions := [][]byte{codecMember(t, key, codecOnes(1<<20)), codecMember(t, other, nil)}
					for _, field := range codecIDs(first, first+15) {
						definitions = append(definitions, codecMember(t, key, codecRun(field)))
					}
					return codecConstraint(t, id, name, definitions...)
				}
				return decode(codecKeyed(t, codecPublished(t),
					replaced(300, "pk", "primary_key", "unique", 1), replaced(301, "unique_a", "unique", "not_null", 17),
					replaced(302, "unique_b", "unique", "check", 33), replaced(303, "unique_c", "unique", "foreign_key", 49)))
			},
		},
		{
			// Two primary keys of 8 Mi + 1 field IDs, each replaced by a unique key, and the last unique key is a
			// valid definition. Each primary key is allocated before it is replaced, so its charge stands; refunding
			// it would accept the record.
			name: "Error: decode key definitions that replace one another past 64 MiB of payload", wantErr: true,
			wantType: errors.TypeCorruptMetadata,
			call: func(t *testing.T) func(context.Context) error {
				primary := codecMember(t, "primary_key", codecOnes(8<<20+1))
				key := codecConstraint(t, 300, "pk", primary, codecMember(t, "unique", codecRun(1)), primary,
					codecMember(t, "unique", codecRun(2)))
				return decode(codecKeyed(t, codecPublished(t), key))
			},
		},
		{
			name: "Error: encode canceled during a broad snapshot", ctx: codecCancelDuring, wantErr: true,
			wantType: errors.TypeCanceled,
			call:     func(t *testing.T) func(context.Context) error { return encode(codecBroad(t, 49_996, 0)) },
		},
		{
			// Converting keeps checking: cancellation once 1 MiB is allocated is noticed long before the snapshot
			// is fully converted.
			name: "Error: encode canceled while converting a broad snapshot", ctx: codecCancelAfter(sizes.MiB),
			wantErr: true, wantType: errors.TypeCanceled,
			call: func(t *testing.T) func(context.Context) error { return encode(codecBroad(t, 49_996, 0)) },
		},
		{
			name: "Error: decode canceled during a broad record", ctx: codecCancelDuring, wantErr: true,
			wantType: errors.TypeCanceled,
			call: func(t *testing.T) func(context.Context) error {
				return decode(codecMarshal(t, codecBroad(t, 49_996, 0).stored))
			},
		},
	}

	// Lazy initialization on the codec's first use is not what the allocation bound measures.
	warm := codecPopulated(t)
	if err := encode(warm)(t.Context()); err != nil {
		t.Fatalf("TestSnapshotCodecCeilings: warming the encoder: %s", err)
	}
	if err := decode(codecMarshal(t, warm.stored))(t.Context()); err != nil {
		t.Fatalf("TestSnapshotCodecCeilings: warming the decoder: %s", err)
	}
	for _, test := range tests {
		call := test.call(t)
		ctx := t.Context()
		if test.ctx != nil {
			ctx = test.ctx(t)
		}
		var before, after runtime.MemStats
		runtime.GC()
		runtime.ReadMemStats(&before)
		err := call(ctx)
		runtime.ReadMemStats(&after)

		switch {
		case err == nil && test.wantErr:
			t.Errorf("TestSnapshotCodecCeilings(%s): got err == nil, want err != nil", test.name)
			continue
		case err != nil && !test.wantErr:
			t.Errorf("TestSnapshotCodecCeilings(%s): got err == %s, want err == nil", test.name, err)
			continue
		case err == nil:
			continue
		}
		if err := checkCodecError(err, test.wantType); err != nil {
			t.Errorf("TestSnapshotCodecCeilings(%s): %s", test.name, err)
		}
		if allocated := after.TotalAlloc - before.TotalAlloc; allocated >= earlyAlloc {
			t.Errorf("TestSnapshotCodecCeilings(%s): allocated %d bytes before failing, want fewer than %d", test.name, allocated, earlyAlloc)
		}
	}
}

const (
	codecGeneration = "0199a370-6a14-7452-9b70-ae7f12f02817"
	// codecEscaped escapes a space, UTF-8, reserved bytes and complete dot segments, and keeps an empty segment.
	codecEscaped = "az://$root/a%20b//%2E/%2E%2E/caf%C3%A9%3F%25~_-."
	// codecYearOne is 0001-01-01T00:00:00Z, the zero time.Time, in Unix seconds.
	codecYearOne = -62135596800
)

var (
	codecTime = time.Date(2026, 10, 25, 9, 41, 7, 123456789, time.UTC)
	// The latest and the earliest instants the persisted format holds; the earliest is the zero time.Time.
	codecMaxTime     = time.Date(9999, 12, 31, 23, 59, 59, 999999999, time.UTC)
	codecMinTime     = time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC)
	codecZeroSHA     = strings.Repeat("0", 64)
	codecTransaction = fmt.Sprintf("%x", sha256.Sum256([]byte("transaction")))
	codecCustomers   = model.NewTableName("sales", "customers")
	codecOrders      = model.NewTableName("sales", "orders")
	// The (namespace, name) key orders sales.eu/accounts last, though "sales.eu.accounts" sorts before "sales.orders".
	codecAccounts = model.NewTableName("sales.eu", "accounts")
	codecAlice    = model.Principal{Provider: "entra", TenantID: fixtureUUID(1000), SubjectID: fixtureUUID(1001)}
	codecBob      = model.Principal{Provider: "entra", TenantID: fixtureUUID(1000), SubjectID: fixtureUUID(1002)}
	codecOctocat  = model.Principal{Provider: "github", TenantID: "acme", SubjectID: "octocat"}
)

// codecOwner is the owner of most codec test tables, in the codec snapshots' cluster generation.
func codecOwner(t *testing.T) model.Owner {
	t.Helper()
	return model.Owner{
		Node: "node-a", Incarnation: fixtureUUID(2000), ReplicaID: 3, Endpoint: "node-a.iceflow.internal:7443",
		Generation: modelID(t, model.ParseGenerationID, codecGeneration), Epoch: 11,
	}
}

// snapshotCmp compares native snapshots by content; frozen protobuf wrappers compare by their wire values.
var snapshotCmp = cmp.Options{
	cmp.Comparer(func(a, b model.TableName) bool { return a == b }),
	cmp.Comparer(func(a, b model.Constraint) bool { return proto.Equal(a.Wire(), b.Wire()) }),
	cmp.Comparer(func(a, b model.Schema) bool { return proto.Equal(a.Wire(), b.Wire()) }),
	cmp.Transformer("Mutable", func(table model.ImTable) model.Table { return table.Mutable() }),
	cmpopts.EquateEmpty(),
}

// recordDiff reports how got differs from want. proto.Equal decides, and a mismatch prints both records in full,
// because protocmp's slice diffing is exponential in the nesting depth the expression-depth rows reach.
func recordDiff(want, got proto.Message) string {
	if proto.Equal(want, got) {
		return ""
	}
	return fmt.Sprintf("want:\n%s\ngot:\n%s", prototext.Format(want), prototext.Format(got))
}

// modelID parses s, the canonical text of a model ID, with parse, such as model.ParseTableID. A fixture that is not
// canonical text fails the test rather than becoming an ID it does not spell.
func modelID[ID any](t *testing.T, parse func(context.Context, string) (ID, error), s string) ID {
	t.Helper()
	id, err := parse(t.Context(), s)
	if err != nil {
		t.Fatalf("model ID %q: %v", s, err)
	}
	return id
}

// snapshotPair is a native snapshot whose sets are in key order and without runtime enrichment, and the record it
// is stored as. The record is written out by hand rather than derived by the codec.
type snapshotPair struct {
	native model.CatalogSnapshot
	stored *storage.SnapshotRecord
}

func codecGenesis(t *testing.T) snapshotPair {
	generation := codecRef("control/generations/" + codecGeneration + "/genesis.pb")
	validation := codecRef("control/genesis/receipts/genesis.pb")
	return snapshotPair{
		native: model.CatalogSnapshot{
			Version: 1, ID: modelID(t, model.ParseSnapshotID, fixtureUUID(1)), CommittedAt: codecTime,
			Generation: modelID(t, model.ParseGenerationID, codecGeneration), GenerationProof: generation, GenesisValidation: validation,
		},
		stored: &storage.SnapshotRecord{FormatVersion: 1, Snapshot: &storage.SnapshotRecord_Genesis{Genesis: &storage.GenesisSnapshot{
			SnapshotId: fixtureUUID(1), CommittedAt: timestamppb.New(codecTime), ClusterGeneration: codecGeneration,
			GenerationRecord: codecStoredRef(generation), GenesisValidation: codecStoredRef(validation),
		}}},
	}
}

func codecPublished(t *testing.T) snapshotPair {
	parent := codecRef("catalog/snapshots/" + fixtureUUID(2) + ".pb")
	generation := codecRef("control/generations/" + codecGeneration + "/published.pb")
	request, proposal := sha256.Sum256([]byte("request")), sha256.Sum256([]byte("proposal"))
	return snapshotPair{
		native: model.CatalogSnapshot{
			Version: 1, ID: modelID(t, model.ParseSnapshotID, fixtureUUID(3)), ParentID: modelID(t, model.ParseSnapshotID, fixtureUUID(2)),
			Parent: parent, Sequence: 2, CommittedAt: codecTime, Transaction: model.TransactionID(codecTransaction), Attempt: 4,
			RequestDigest: request, ProposalDigest: proposal, Generation: modelID(t, model.ParseGenerationID, codecGeneration),
			GenerationProof: generation,
		},
		stored: &storage.SnapshotRecord{FormatVersion: 1, Snapshot: &storage.SnapshotRecord_Published{Published: &storage.PublishedSnapshot{
			Body: &storage.SnapshotBody{
				SnapshotId: fixtureUUID(3), ParentSnapshotId: fixtureUUID(2), ParentSnapshotLocation: parent.Location,
				ParentSnapshotSha256: codecHex(parent.Digest), Sequence: 2, CommittedAt: timestamppb.New(codecTime),
				TransactionId: codecTransaction, AttemptId: 4, RequestDigest: codecHex(request),
				ClusterGeneration: codecGeneration, GenerationRecord: codecStoredRef(generation),
			},
			ProposalDigest: codecHex(proposal),
		}}},
	}
}

// codecPopulated is a published snapshot whose case-distinct grants, three tables, every constraint kind,
// same-table and cross-table foreign keys and key-count indexes are all in key order.
func codecPopulated(t *testing.T) snapshotPair {
	pair := codecPublished(t)
	body := codecBody(pair.stored)
	pair.native.CreateGrants = []model.NamespaceGrant{
		{Namespace: "Sales", Principal: codecOctocat}, {Namespace: "sales", Principal: codecAlice},
		{Namespace: "sales", Principal: codecBob}, {Namespace: "sales.eu", Principal: codecAlice},
	}
	for _, grant := range pair.native.CreateGrants {
		body.NamespaceCreateGrants = append(body.NamespaceCreateGrants, &storage.NamespaceGrant{
			Namespace: grant.Namespace, Principal: codecPrincipal(grant.Principal),
		})
	}
	read, write := pb.TablePermission_TABLE_PERMISSION_READ, pb.TablePermission_TABLE_PERMISSION_WRITE
	email := codecKey(202, "customers_email", false, 3, 2)
	pastDue := codecForeignKey(206, "orders_customer", 100, 201, 2)
	pastDue.Deferrable, pastDue.InitiallyDeferred = true, true
	self := codecForeignKey(207, "orders_parent", 101, 205, 3)
	self.GetForeignKey().OnDelete = pb.ReferenceAction_REFERENCE_ACTION_NO_ACTION
	specs := []codecTableSpec{
		{
			name: codecCustomers, id: 100, owner: codecOwner(t),
			acl: []model.Grant{
				{Principal: codecAlice, Permission: pb.TablePermission_TABLE_PERMISSION_READ_WRITE},
				{Principal: codecOctocat, Permission: read},
			},
			restore: []model.Principal{codecAlice, codecBob}, reference: []model.Principal{codecOctocat},
			constraints: []*pb.Constraint{
				codecKey(201, "customers_pk", true, 1), email, codecNotNull(203, "customers_id_present", 1),
				codecCheck(204, "customers_id_positive", codecCall(pb.Function_FUNCTION_GREATER, codecColumn(1), codecZero())),
			},
			indexes: []int{201, 202},
		},
		{
			name: codecOrders, id: 101, owner: codecOwner(t),
			acl: []model.Grant{{Principal: codecBob, Permission: write}},
			constraints: []*pb.Constraint{
				codecKey(205, "orders_pk", true, 1), pastDue, self, codecForeignKey(208, "orders_email", 100, 202, 4, 5),
			},
			indexes: []int{205, 206},
		},
		{name: codecAccounts, id: 102, owner: model.Owner{
			Node: "node-b", Incarnation: fixtureUUID(2001), ReplicaID: 4, Endpoint: "node-b.iceflow.internal:7443",
			Generation: modelID(t, model.ParseGenerationID, codecGeneration),
		}},
	}
	pair.native.Tables = map[model.TableName]model.ImTable{}
	for _, spec := range specs {
		native, stored := spec.build(t)
		pair.native.Tables[spec.name] = native
		body.Tables = append(body.Tables, stored)
	}
	return pair
}

// codecBroad is a published snapshot of grants create grants and one table with restore restore grants. Its record
// holds 8+2*grants+restore messages: itself, the published snapshot, body, commit time and generation reference; each
// grant and its principal; the table, its identifier and owner; and each restore principal.
func codecBroad(t *testing.T, grants, restore int) snapshotPair {
	pair := codecPublished(t)
	body := codecBody(pair.stored)
	principal := func(i int) model.Principal {
		return model.Principal{Provider: "github", TenantID: "acme", SubjectID: fmt.Sprintf("%06d", i)}
	}
	pair.native.CreateGrants = make([]model.NamespaceGrant, 0, grants)
	body.NamespaceCreateGrants = make([]*storage.NamespaceGrant, 0, grants)
	for i := range grants {
		p := principal(i)
		pair.native.CreateGrants = append(pair.native.CreateGrants, model.NamespaceGrant{Namespace: "sales", Principal: p})
		body.NamespaceCreateGrants = append(body.NamespaceCreateGrants, &storage.NamespaceGrant{Namespace: "sales", Principal: codecPrincipal(p)})
	}
	spec := codecTableSpec{name: codecAccounts, id: 102, owner: codecOwner(t)}
	for i := range restore {
		spec.restore = append(spec.restore, principal(i))
	}
	native, stored := spec.build(t)
	pair.native.Tables = map[model.TableName]model.ImTable{codecAccounts: native}
	body.Tables = []*storage.CatalogTable{stored}
	return pair
}

// codecShared is a published snapshot of n create grants that all share one tenant string of the given length.
func codecShared(t *testing.T, n, tenant int) snapshotPair {
	pair := codecPublished(t)
	body := codecBody(pair.stored)
	shared := strings.Repeat("t", tenant)
	for i := range n {
		p := model.Principal{Provider: "github", TenantID: shared, SubjectID: fmt.Sprintf("%06d", i)}
		pair.native.CreateGrants = append(pair.native.CreateGrants, model.NamespaceGrant{Namespace: "sales", Principal: p})
		body.NamespaceCreateGrants = append(body.NamespaceCreateGrants, &storage.NamespaceGrant{Namespace: "sales", Principal: codecPrincipal(p)})
	}
	return pair
}

// codecStrings is the total length of m's strings at every depth, which is the expanded payload of a record without
// bytes or repeated numbers.
func codecStrings(m protoreflect.Message) int {
	total := 0
	add := func(fd protoreflect.FieldDescriptor, v protoreflect.Value) {
		switch fd.Kind() {
		case protoreflect.StringKind:
			total += len(v.String())
		case protoreflect.MessageKind:
			total += codecStrings(v.Message())
		}
	}
	m.Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		if !fd.IsList() {
			add(fd, v)
			return true
		}
		for i := range v.List().Len() {
			add(fd, v.List().Get(i))
		}
		return true
	})
	return total
}

type codecTableSpec struct {
	name        model.TableName
	id          int
	owner       model.Owner
	acl         []model.Grant
	restore     []model.Principal
	reference   []model.Principal
	constraints []*pb.Constraint
	indexes     []int
}

// build returns the native table and the stored table it must encode to, keeping every set in the given order.
func (s codecTableSpec) build(t *testing.T) (model.ImTable, *storage.CatalogTable) {
	t.Helper()
	metadata := codecRef("tables/" + s.name.Namespace() + "/" + s.name.Name() + "/metadata/00003.metadata.json")
	native := model.Table{
		Name: s.name, ID: modelID(t, model.ParseTableID, fixtureUUID(s.id)), Metadata: metadata, Owner: s.owner, ACL: s.acl,
		RestoreGrants: s.restore, ReferenceGrants: s.reference,
	}
	stored := &storage.CatalogTable{
		Table:     &pb.TableIdentifier{Namespace: s.name.Namespace(), Name: s.name.Name()},
		TableUuid: fixtureUUID(s.id), MetadataLocation: metadata.Location, MetadataSha256: codecHex(metadata.Digest),
		Owner: &pb.Owner{
			NodeId: string(s.owner.Node), ProcessIncarnation: s.owner.Incarnation, ReplicaId: s.owner.ReplicaID,
			Endpoint: s.owner.Endpoint, Generation: s.owner.Generation.String(), Epoch: s.owner.Epoch,
		},
	}
	for _, grant := range s.acl {
		stored.Acl = append(stored.Acl, &pb.Grant{Principal: codecPrincipal(grant.Principal), Permission: grant.Permission})
	}
	for _, p := range s.restore {
		stored.RestoreGrants = append(stored.RestoreGrants, codecPrincipal(p))
	}
	for _, p := range s.reference {
		stored.ReferenceGrants = append(stored.ReferenceGrants, codecPrincipal(p))
	}
	for _, c := range s.constraints {
		native.Constraints = append(native.Constraints, codecFreeze(t, c))
		stored.Constraints = append(stored.Constraints, proto.Clone(c).(*pb.Constraint))
	}
	for _, id := range s.indexes {
		native.Indexes = append(native.Indexes, codecIndex(s.name, id))
		stored.ConstraintIndexes = append(stored.ConstraintIndexes, codecDescriptor(s.name, id))
	}
	return native.Immutable(), stored
}

// codecRef names an object below the test catalog root; its digest stands in for the object's bytes.
func codecRef(name string) model.ObjectRef {
	return model.ObjectRef{Location: "az://warehouse/iceflow/" + name, Digest: sha256.Sum256([]byte(name))}
}

func codecStoredRef(r model.ObjectRef) *storage.Ref {
	return &storage.Ref{Location: r.Location, Sha256: codecHex(r.Digest)}
}

func codecHex(d model.Digest) string { return hex.EncodeToString(d[:]) }

func codecPrincipal(p model.Principal) *pb.Principal {
	return &pb.Principal{Provider: p.Provider, TenantId: p.TenantID, SubjectId: p.SubjectID}
}

func codecIndex(table model.TableName, id int) model.IndexRef {
	manifest := codecRef("tables/" + table.Namespace() + "/" + table.Name() + "/indexes/" + fixtureUUID(id) + ".pb")
	return model.IndexRef{ConstraintID: fixtureUUID(id), Manifest: manifest}
}

func codecDescriptor(table model.TableName, id int) *storage.IndexDescriptor {
	index := codecIndex(table, id)
	return &storage.IndexDescriptor{
		ConstraintId: index.ConstraintID, ManifestLocation: index.Manifest.Location, ManifestSha256: codecHex(index.Manifest.Digest),
	}
}

func codecKey(id int, name string, primary bool, fields ...int32) *pb.Constraint {
	key := &pb.KeyConstraint{FieldIds: fields}
	c := &pb.Constraint{Id: fixtureUUID(id), Name: name, Definition: &pb.Constraint_Unique{Unique: key}}
	if primary {
		c.Definition = &pb.Constraint_PrimaryKey{PrimaryKey: key}
	}
	return c
}

func codecForeignKey(id int, name string, parentTable, parentKey int, fields ...int32) *pb.Constraint {
	return &pb.Constraint{Id: fixtureUUID(id), Name: name, Definition: &pb.Constraint_ForeignKey{ForeignKey: &pb.ForeignKeyConstraint{
		ChildFieldIds: fields, ParentTableUuid: fixtureUUID(parentTable), ParentConstraintId: fixtureUUID(parentKey),
		OnDelete: pb.ReferenceAction_REFERENCE_ACTION_CASCADE, OnUpdate: pb.ReferenceAction_REFERENCE_ACTION_RESTRICT,
	}}}
}

func codecNotNull(id int, name string, field int32) *pb.Constraint {
	return &pb.Constraint{Id: fixtureUUID(id), Name: name, Definition: &pb.Constraint_NotNull{NotNull: &pb.NotNullConstraint{FieldId: field}}}
}

func codecCheck(id int, name string, predicate *pb.Expression) *pb.Constraint {
	return &pb.Constraint{Id: fixtureUUID(id), Name: name, Definition: &pb.Constraint_Check{Check: &pb.CheckConstraint{Predicate: predicate}}}
}

func codecColumn(field int32) *pb.Expression {
	return &pb.Expression{Node: &pb.Expression_Column{Column: &pb.ColumnReference{Column: &pb.ColumnReference_FieldId{FieldId: field}}}}
}

func codecZero() *pb.Expression {
	return &pb.Expression{Node: &pb.Expression_Literal{Literal: &pb.Scalar{
		Type: primitive(pb.PrimitiveType_PRIMITIVE_TYPE_INT64), Value: &pb.Scalar_Integer{Integer: 0},
	}}}
}

func codecCall(f pb.Function, args ...*pb.Expression) *pb.Expression {
	return &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: f, Arguments: args}}}
}

// codecNested is column 1 under nots NOT calls. Counting its constraint as level one, its deepest message is at
// level 4+2*nots, so 62 calls reach the model's 128-level limit and 63 exceed it.
func codecNested(nots int) *pb.Expression {
	e := codecColumn(1)
	for range nots {
		e = codecCall(pb.Function_FUNCTION_NOT, e)
	}
	return e
}

func codecFreeze(t *testing.T, c *pb.Constraint) model.Constraint {
	t.Helper()
	frozen, err := model.FreezeConstraint(t.Context(), c)
	if err != nil {
		t.Fatalf("FreezeConstraint(%s): %s", c.GetName(), err)
	}
	return frozen
}

func codecBody(r *storage.SnapshotRecord) *storage.SnapshotBody { return r.GetPublished().GetBody() }

func codecEditTable(s *model.CatalogSnapshot, name model.TableName, edit func(*model.Table)) {
	frozen := s.Tables[name]
	table := frozen.Mutable()
	edit(&table)
	s.Tables[name] = table.Immutable()
}

// codecSetConstraint replaces the table's constraint with c's ID, or adds c.
func codecSetConstraint(t *testing.T, s *model.CatalogSnapshot, name model.TableName, c *pb.Constraint) {
	codecEditTable(s, name, func(table *model.Table) {
		for i, existing := range table.Constraints {
			if existing.Wire().GetId() == c.GetId() {
				table.Constraints[i] = codecFreeze(t, c)
				return
			}
		}
		table.Constraints = append(table.Constraints, codecFreeze(t, c))
	})
}

// codecReverseSets reverses every set; the ordered key lists inside constraints keep their order.
func codecReverseSets(_ *testing.T, s *model.CatalogSnapshot) {
	slices.Reverse(s.CreateGrants)
	for name := range s.Tables {
		codecEditTable(s, name, func(table *model.Table) {
			slices.Reverse(table.ACL)
			slices.Reverse(table.RestoreGrants)
			slices.Reverse(table.ReferenceGrants)
			slices.Reverse(table.Constraints)
			slices.Reverse(table.Indexes)
		})
	}
}

// codecEnrich sets the runtime enrichment that the persisted format does not carry.
func codecEnrich(t *testing.T, s *model.CatalogSnapshot) {
	schema, err := model.FreezeSchema(t.Context(), &pb.Schema{Fields: []*pb.Field{
		{Id: 1, Name: "id", Type: primitive(pb.PrimitiveType_PRIMITIVE_TYPE_INT64)},
	}})
	if err != nil {
		t.Fatalf("FreezeSchema: %s", err)
	}
	s.Parent.Size, s.GenerationProof.Size = 1, 2
	for name := range s.Tables {
		codecEditTable(s, name, func(table *model.Table) {
			table.Metadata.Size, table.Schema = 3, schema
			for i := range table.Indexes {
				table.Indexes[i].Definition = sha256.Sum256([]byte(table.Indexes[i].ConstraintID))
				table.Indexes[i].CodecVersion, table.Indexes[i].Manifest.Size = 1, 4
			}
		})
	}
}

// codecReorder rewrites a record with every message's fields in descending field-number order and repeated elements
// in their original order: another valid protobuf encoding of the same record.
func codecReorder(t *testing.T, data []byte) []byte {
	t.Helper()
	reordered := reorderMessage(t, data, (&storage.SnapshotRecord{}).ProtoReflect().Descriptor())
	if bytes.Equal(reordered, data) {
		t.Fatal("codecReorder: the record's field order did not change")
	}
	return reordered
}

func reorderMessage(t *testing.T, data []byte, md protoreflect.MessageDescriptor) []byte {
	type field struct {
		number protowire.Number
		raw    []byte
	}
	var fields []field
	for len(data) > 0 {
		number, typ, n := protowire.ConsumeTag(data)
		if n < 0 {
			t.Fatalf("reorderMessage: %s", protowire.ParseError(n))
		}
		m := protowire.ConsumeFieldValue(number, typ, data[n:])
		if m < 0 {
			t.Fatalf("reorderMessage: %s", protowire.ParseError(m))
		}
		raw := data[:n+m]
		if fd := md.Fields().ByNumber(number); fd != nil && fd.Message() != nil {
			value, _ := protowire.ConsumeBytes(data[n:])
			raw = protowire.AppendBytes(protowire.AppendTag(nil, number, typ), reorderMessage(t, value, fd.Message()))
		}
		fields = append(fields, field{number: number, raw: raw})
		data = data[n+m:]
	}
	slices.SortStableFunc(fields, func(a, b field) int { return int(b.number) - int(a.number) })
	var out []byte
	for _, f := range fields {
		out = append(out, f.raw...)
	}
	return out
}

// codecUnpack rewrites a record with every packed repeated number as one occurrence per element: another valid
// protobuf encoding of the same record.
func codecUnpack(t *testing.T, data []byte) []byte {
	t.Helper()
	unpacked := unpackMessage(t, data, (&storage.SnapshotRecord{}).ProtoReflect().Descriptor())
	if bytes.Equal(unpacked, data) {
		t.Fatal("codecUnpack: the record has no packed numbers")
	}
	return unpacked
}

func unpackMessage(t *testing.T, data []byte, md protoreflect.MessageDescriptor) []byte {
	var out []byte
	for len(data) > 0 {
		number, typ, n := protowire.ConsumeTag(data)
		if n < 0 {
			t.Fatalf("unpackMessage: %s", protowire.ParseError(n))
		}
		m := protowire.ConsumeFieldValue(number, typ, data[n:])
		if m < 0 {
			t.Fatalf("unpackMessage: %s", protowire.ParseError(m))
		}
		raw := data[:n+m]
		value, _ := protowire.ConsumeBytes(data[n : n+m])
		data = data[n+m:]
		fd := md.Fields().ByNumber(number)
		switch {
		case fd != nil && fd.Message() != nil:
			out = protowire.AppendBytes(protowire.AppendTag(out, number, typ), unpackMessage(t, value, fd.Message()))
		case fd != nil && fd.IsList() && typ == protowire.BytesType && fd.Kind() != protoreflect.StringKind &&
			fd.Kind() != protoreflect.BytesKind:
			// Every repeated number this schema holds is a varint.
			for len(value) > 0 {
				v, k := protowire.ConsumeVarint(value)
				if k < 0 {
					t.Fatalf("unpackMessage: %s", protowire.ParseError(k))
				}
				out = protowire.AppendVarint(protowire.AppendTag(out, number, protowire.VarintType), v)
				value = value[k:]
			}
		default:
			out = append(out, raw...)
		}
	}
	return out
}

// codecWrap appends to data the encoding of leaf, the encoded fields of the message at the end of path, nested in one
// occurrence of each message field along path from root. leaf is copied once.
func codecWrap(t *testing.T, data, leaf []byte, root proto.Message, path ...protoreflect.Name) []byte {
	t.Helper()
	md := root.ProtoReflect().Descriptor()
	numbers := make([]protowire.Number, 0, len(path))
	for _, name := range path {
		fd := md.Fields().ByName(name)
		if fd == nil || fd.Message() == nil {
			t.Fatalf("codecWrap: %s has no message field %s", md.FullName(), name)
		}
		numbers, md = append(numbers, fd.Number()), fd.Message()
	}
	// sizes[i] is the length of the value of numbers[i], and sizes[len(numbers)] is leaf's.
	sizes := make([]int, len(numbers)+1)
	sizes[len(numbers)] = len(leaf)
	for i := len(numbers) - 1; i >= 0; i-- {
		sizes[i] = protowire.SizeTag(numbers[i]) + protowire.SizeBytes(sizes[i+1])
	}
	data = slices.Grow(data, sizes[0])
	for i, number := range numbers {
		data = protowire.AppendVarint(protowire.AppendTag(data, number, protowire.BytesType), uint64(sizes[i+1]))
	}
	return append(data, leaf...)
}

func codecNumber(m proto.Message, name protoreflect.Name) protowire.Number {
	return m.ProtoReflect().Descriptor().Fields().ByName(name).Number()
}

func codecMarshal(t *testing.T, m proto.Message) []byte {
	t.Helper()
	data, err := proto.Marshal(m)
	if err != nil {
		t.Fatalf("proto.Marshal: %s", err)
	}
	return data
}

// codecSized is a published snapshot of one create grant whose tenant makes the record exactly size bytes, so its
// payload is size less the record's tags and lengths.
func codecSized(t *testing.T, size int) snapshotPair {
	t.Helper()
	pair := codecShared(t, 1, 0)
	tenant := strings.Repeat("t", size)
	resize := func(n int) int {
		pair.native.CreateGrants[0].Principal.TenantID = tenant[:n]
		codecBody(pair.stored).NamespaceCreateGrants[0].Principal.TenantId = tenant[:n]
		return proto.Size(pair.stored)
	}
	// Each tenant byte adds one record byte, except where the tenant widens the lengths that enclose it.
	n := size - resize(0)
	n += size - resize(n)
	if got := resize(n); got != size {
		t.Fatalf("codecSized: record is %d bytes, want %d", got, size)
	}
	return pair
}

// codecRuns is a record whose one key gets 5,792 field IDs a packed run at a time, each run followed by an empty
// one, so that decoding charges the runs 4*(1+2+...+5,792) bytes for the IDs unmarshaling copies. Its create grant's
// tenant brings that payload to 64 MiB and extra bytes.
func codecRuns(t *testing.T, extra int) []byte {
	t.Helper()
	const n = 5_792
	var fields []byte
	for _, id := range codecIDs(1, n) {
		fields = append(append(fields, codecRun(id)...), codecRun()...)
	}
	var record storage.SnapshotRecord
	if err := proto.Unmarshal(codecKeyed(t, codecShared(t, 1, 0), codecConstraint(t, 300, "pk")), &record); err != nil {
		t.Fatalf("codecRuns: %s", err)
	}
	tenant := 64*sizes.MiB + extra - 2*n*(n+1) - codecStrings(record.ProtoReflect())
	return codecKeyed(t, codecShared(t, 1, tenant), codecConstraint(t, 300, "pk", codecMember(t, "primary_key", fields)))
}

// codecKeyed is the record of base, which holds no tables, with a table sales.eu.accounts of the given encoded
// constraints.
func codecKeyed(t *testing.T, base snapshotPair, constraints ...[]byte) []byte {
	t.Helper()
	_, stored := codecTableSpec{name: codecAccounts, id: 102, owner: codecOwner(t)}.build(t)
	table := codecMarshal(t, stored)
	for _, c := range constraints {
		table = codecWrap(t, table, c, &storage.CatalogTable{}, "constraints")
	}
	return codecWrap(t, codecMarshal(t, base.stored), table, &storage.SnapshotRecord{}, "published", "body", "tables")
}

// codecConstraint is the encoding of a constraint with fixtureUUID(id) and name followed by fields, such as
// occurrences of its definition.
func codecConstraint(t *testing.T, id int, name string, fields ...[]byte) []byte {
	t.Helper()
	c := codecMarshal(t, &pb.Constraint{Id: fixtureUUID(id), Name: name})
	for _, f := range fields {
		c = append(c, f...)
	}
	return c
}

// codecMember is one occurrence of the constraint definition member holding a key's encoded fields.
func codecMember(t *testing.T, member protoreflect.Name, fields []byte) []byte {
	t.Helper()
	return codecWrap(t, nil, fields, &pb.Constraint{}, member)
}

// codecRun is one packed run of a key's field IDs.
func codecRun(ids ...int32) []byte {
	var run []byte
	for _, id := range ids {
		run = protowire.AppendVarint(run, uint64(id))
	}
	return protowire.AppendBytes(protowire.AppendTag(nil, codecNumber(&pb.KeyConstraint{}, "field_ids"), protowire.BytesType), run)
}

// codecOnes is one packed run of n field IDs of 1, a byte each.
func codecOnes(n int) []byte {
	run := protowire.AppendVarint(protowire.AppendTag(nil, codecNumber(&pb.KeyConstraint{}, "field_ids"), protowire.BytesType), uint64(n))
	return append(run, bytes.Repeat([]byte{1}, n)...)
}

// codecIDs is the field IDs from first to last.
func codecIDs(first, last int32) []int32 {
	ids := make([]int32, 0, last-first+1)
	for id := first; id <= last; id++ {
		ids = append(ids, id)
	}
	return ids
}

func codecCanceled(t *testing.T) context.Context {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	return ctx
}

func codecExpired(t *testing.T) context.Context {
	ctx, cancel := context.WithDeadline(t.Context(), time.Unix(0, 0))
	t.Cleanup(cancel)
	return ctx
}

// codecCancelDuring returns a context that is canceled as soon as the codec first checks it, so only a later check
// observes the cancellation.
func codecCancelDuring(t *testing.T) context.Context {
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	return cancelOnCheck{Context: ctx, cancel: cancel}
}

type cancelOnCheck struct {
	context.Context
	cancel context.CancelFunc
}

func (c cancelOnCheck) Err() error {
	err := c.Context.Err()
	c.cancel()
	return err
}

// codecCancelAfter returns a context canceled at the first check after the process has allocated n more bytes, so a
// call that checks as it allocates fails soon after. Allocation is counted process-wide, so only a test that runs
// alone may use it.
func codecCancelAfter(n uint64) func(*testing.T) context.Context {
	return func(t *testing.T) context.Context {
		ctx, cancel := context.WithCancel(t.Context())
		t.Cleanup(cancel)
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		return cancelAfterAlloc{Context: ctx, cancel: cancel, at: m.TotalAlloc + n}
	}
}

type cancelAfterAlloc struct {
	context.Context
	cancel context.CancelFunc
	at     uint64
}

func (c cancelAfterAlloc) Err() error {
	err := c.Context.Err()
	var m runtime.MemStats
	if runtime.ReadMemStats(&m); m.TotalAlloc >= c.at {
		c.cancel()
	}
	return err
}

// checkCodecError checks the classification callers branch on. Retries stop on errors.ErrPermanent and
// errors.ToStatus derives the RPC code from the type, so a reader fails closed on CorruptMetadata rather than
// treating a stored snapshot as absent, a writer does not retry a snapshot it cannot encode, and a canceled call
// stays retryable with its context cause.
func checkCodecError(err error, want errors.Type) error {
	category, permanent, cause := errors.CatRequest, true, error(nil)
	switch want {
	case errors.TypeCorruptMetadata:
		category = errors.CatCatalog
	case errors.TypeCanceled:
		permanent, cause = false, context.Canceled
	case errors.TypeDeadlineExceeded:
		permanent, cause = false, context.DeadlineExceeded
	}
	got, ok := errors.AsType[errors.Error](err)
	if !ok || got.Category != category || got.Type != want || errors.Is(err, errors.ErrPermanent) != permanent ||
		cause != nil && !errors.Is(err, cause) {
		return fmt.Errorf("got err == %v, want a %v %v error with permanent == %t", err, category, want, permanent)
	}
	return nil
}
