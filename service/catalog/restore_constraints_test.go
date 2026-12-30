//go:build iceflow_iceberg_interop && iceflow_duckdb_interop

package catalog_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/integrity"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query/compile"
	"github.com/element-of-surprise/iceflow/service/tableio"
	"github.com/gostdlib/base/values/immutable"
	"github.com/gostdlib/base/values/sizes"
)

// restoreProbe reads fixture-selected versions under their own fresh cursor and exact catalog and table bindings.
type restoreProbe struct {
	ctx  context.Context
	a    integrity.DeletePreviewArgs
	view model.ImCatalogSnapshot
	read func(int, testBinding) compile.RowsSource
}

// TestRestoreWriterRows checks actual registered restore selections against a current FK, using distinct
// protected native rows for each version and table. It supplies neither the checked rows nor the read set.
func TestRestoreWriterRows(t *testing.T) {
	t.Parallel()
	runRestoreWriter(t, restoreRows, restoreFlat)
}

// TestRestoreWriterBuild requires local children of the current parents with historical rows in the exact
// registered attempt. Failed FK checks and output or capture budgets return no partial build.
func TestRestoreWriterBuild(t *testing.T) {
	t.Parallel()
	runRestoreWriter(t, restoreBuild, restoreFlat)
}

// TestRestoreCandidate checks one and two confirmed targets on a two-table base with no constraints,
// including current-only RESTORE grants, owner and generation preservation, and an untouched peer for one target.
func TestRestoreCandidate(t *testing.T) {
	t.Parallel()
	for _, mode := range []restoreFixtureMode{restoreOne, restoreBoth} {
		runRestoreWriter(t, mode, restoreFlat)
	}
}

// TestRestoreEvolvedCandidate prepares one registered restore with both a changed-schema and an unchanged-schema
// target, then refuses replay after READ is withdrawn even though the exact payloads have been confirmed.
func TestRestoreEvolvedCandidate(t *testing.T) {
	t.Parallel()
	runRestoreWriter(t, restoreBoth, restoreSchemaChange)
	runRestoreWriter(t, restoreBlocked, restoreSchemaChange)
}

// checkRestoreReceipt decodes the actual bytes and compares both whole-state hashes and every named participant.
func checkRestoreReceipt(t *testing.T, validated *integrity.ValidatedRestore, reg model.Registration) {
	t.Helper()
	c := validated.Candidate
	var v storage.ValidationRecord
	if err := v.UnmarshalVT(validated.Receipt); err != nil {
		t.Fatal(err)
	}
	l, r := c.Before[0], c.After[0]
	if v.FormatVersion != 1 || v.ValidatorVersion != 1 || v.State != storage.ValidationState_VALIDATION_STATE_VALID ||
		v.Mode != storage.ValidationMode_VALIDATION_MODE_DATA || v.ValidatedAt.CheckValid() != nil ||
		v.TransactionId != string(reg.Transaction) || v.AttemptId != uint64(reg.Attempt) ||
		v.RequestDigest != hex.EncodeToString(c.RequestDigest[:]) || !v.Base.EqualVT(c.Base) ||
		v.BaseTableStateSha256 != hex.EncodeToString(l.State[:]) || v.FinalTableStateSha256 != hex.EncodeToString(r.State[:]) ||
		v.ConstraintGraphSha256 != hex.EncodeToString(r.Graph[:]) || len(v.ValidatedTables) != len(c.Before) ||
		len(v.EffectiveReads) != reg.Dependencies.Reads.Len() || len(v.EffectiveWrites) != len(c.Before) ||
		len(v.EffectiveWrites) != reg.Dependencies.Writes.Len() {
		t.Fatal("receipt differs from the admitted attempt or its replay")
	}
	for i, read := range v.EffectiveReads {
		tb, ok := c.State.Tables.Get(model.NewTableName(read.GetTable().GetNamespace(), read.GetTable().GetName()))
		if !ok || tb.GetID() != reg.Dependencies.Reads.Get(i) || read.GetTableUuid() != tb.GetID().String() {
			t.Fatal("restore receipt omits or substitutes an admitted read dependency")
		}
	}
	for i, vt := range v.ValidatedTables {
		id := v.EffectiveWrites[i]
		name := model.NewTableName(id.GetTable().GetNamespace(), id.GetTable().GetName())
		tb, ok := c.State.Tables.Get(name)
		if !ok || tb.GetID().String() != id.TableUuid || vt.TableUuid != id.TableUuid || tb.GetID() != reg.Dependencies.Writes.Get(i) ||
			!vt.Before.EqualVT(c.Before[i].Table) || !vt.After.EqualVT(c.After[i].Table) || i > 0 && v.ValidatedTables[i-1].TableUuid >= vt.TableUuid {
			t.Fatalf("receipt participant %d differs from its replay", i)
		}
	}
}

// TestRestorePointer checks an installed, dropped or delayed pointer PUT for a prepared two-table restore,
// including a refill whose empty parent and populated peer must both survive either uninstalled outcome. For flat
// populated targets a fresh store completes the deletion seal before both tables are read from the resolved snapshot.
func TestRestorePointer(t *testing.T) {
	t.Parallel()
	for _, mode := range []restoreFixtureMode{restoreInstalled, restoreDropped, restoreFenced} {
		runRestoreWriter(t, mode, restoreFlat)
		runRestoreWriter(t, mode, restoreEmptyParent)
	}
}

// TestRestoreConstrainedPointer checks both sides of a current FK on a joint same-schema restore after each
// interrupted pointer outcome. Restoring either table alone would violate the rule in this fixture.
func TestRestoreConstrainedPointer(t *testing.T) {
	t.Parallel()
	for _, mode := range []restoreFixtureMode{restoreInstalled, restoreDropped, restoreFenced} {
		runRestoreWriter(t, mode, restoreClosedFK)
	}
}

// TestRestorePeerPointer checks both directions of an FK with one restore target and one read-only peer.
// Withdrawal of only the peer's READ prevents another validation.
func TestRestorePeerPointer(t *testing.T) {
	t.Parallel()
	for _, mode := range []restoreFixtureMode{restoreBoth, restoreInstalled, restoreDropped, restoreFenced} {
		runRestoreWriter(t, mode, restoreParentPeer)
		runRestoreWriter(t, mode, restoreChildPeer)
	}
}

// TestRestoreScanPeerPointer checks that restore by scanning removes only the target's index in both FK directions.
// Validation still needs READ on the unchanged peer. A dropped or fenced request must keep the original descriptors.
func TestRestoreScanPeerPointer(t *testing.T) {
	t.Parallel()
	for _, mode := range []restoreFixtureMode{restoreBoth, restoreInstalled, restoreDropped, restoreFenced} {
		runRestoreWriter(t, mode, restoreIndexedParentPeer)
		runRestoreWriter(t, mode, restoreIndexedChildPeer)
	}
}

// TestRestoreEvolvedPointer checks both tables through cold protected reads after each interrupted mixed-schema
// restore, starting from either a populated or empty evolved table. Only installation restores the historical
// schema, duplicates and NULL.
func TestRestoreEvolvedPointer(t *testing.T) {
	t.Parallel()
	for _, mode := range []restoreFixtureMode{restoreInstalled, restoreDropped, restoreFenced} {
		runRestoreWriter(t, mode, restoreSchemaChange)
		runRestoreWriter(t, mode, restoreEmptyEvolved)
	}
}

// restoreFixtureMode selects the actual operation and current catalog for an independent fixture.
type restoreFixtureMode int

const (
	restoreRows restoreFixtureMode = iota
	restoreBuild
	restoreOne
	restoreBoth
	restoreBlocked
	restoreInstalled
	restoreDropped
	restoreFenced
)

// restoreProfile chooses the native source schemas and current constraint graph for the restore fixture.
type restoreProfile uint8

const (
	restoreFlat restoreProfile = iota
	restoreSchemaChange
	restoreClosedFK
	restoreParentPeer
	restoreChildPeer
	restoreIndexedParentPeer
	restoreIndexedChildPeer
	restoreEmptyParent
	restoreEmptyEvolved
)

// runRestoreWriter exercises row checking, staging or publication on the selected graph and real flat images.
func runRestoreWriter(t *testing.T, mode restoreFixtureMode, shape restoreProfile) {
	t.Helper()
	indexed := shape == restoreIndexedParentPeer || shape == restoreIndexedChildPeer
	switch shape {
	case restoreIndexedParentPeer:
		shape = restoreParentPeer
	case restoreIndexedChildPeer:
		shape = restoreChildPeer
	}
	evolved := shape == restoreSchemaChange || shape == restoreEmptyEvolved
	peer := shape == restoreParentPeer || shape == restoreChildPeer
	build, constrained := mode != restoreRows, mode == restoreRows || mode == restoreBuild || mode == restoreBlocked || shape == restoreClosedFK || peer
	e := newGGEnv(t, ggOptions{})
	// Each protected peer or target scan during build and validation consumes fresh lease IDs.
	// Size the fixture's control clients before attachment; exhausted IDs are never recycled.
	if peer {
		e.control.policy.Acquisitions = 128
	}
	profile := "restore-shift"
	if evolved {
		profile = "evolved-restore"
		if shape == restoreEmptyEvolved {
			profile = "evolved-restore-empty"
		}
	} else if shape == restoreEmptyParent {
		profile = "restore-empty"
	} else if peer {
		profile = "self-update"
	}
	op, cp := writeNamedFlatRoots(t, e, flatWriter{binding: e.tables.Items, dir: t.TempDir(), profile: profile})
	childProfile := "restore-shift"
	if shape == restoreChildPeer {
		childProfile = "self-update"
	}
	oc, cc := writeNamedFlatRoots(t, e, flatWriter{binding: e.tables.OrdersV2, dir: t.TempDir(), profile: childProfile})
	principal := newTestPrincipal()
	grant := &pb.Grant{Principal: testPBPrincipal(principal), Permission: pb.TablePermission_TABLE_PERMISSION_READ_WRITE}
	pk := ckPK("00000000-0000-4000-8000-000000000057", "parent_key", 1)
	fk := ckFK("00000000-0000-4000-8000-000000000058", "child_parent", cp.TableID, pk.Id, pb.ReferenceAction_REFERENCE_ACTION_CASCADE)
	if shape == restoreChildPeer {
		fk.GetForeignKey().ChildFieldIds = []int32{2}
	}
	var indexedTables []*storage.CatalogTable
	for i, pair := range [][2]testBinding{{op, oc}, {cp, cc}, {cp, cc}} {
		parent, child := ggTable(e, pair[0]), ggTable(e, pair[1])
		parent.Acl, child.Acl = []*pb.Grant{grant}, []*pb.Grant{grant}
		if i == 2 {
			if constrained {
				parent.Constraints, child.Constraints = []*pb.Constraint{pk}, []*pb.Constraint{fk}
			}
			parent.RestoreGrants, child.RestoreGrants = []*pb.Principal{grant.Principal}, []*pb.Principal{grant.Principal}
			if peer {
				unchanged := parent
				if shape == restoreChildPeer {
					unchanged = child
				}
				unchanged.Acl = []*pb.Grant{{Principal: grant.Principal, Permission: pb.TablePermission_TABLE_PERMISSION_READ}}
				unchanged.RestoreGrants = nil
			}
		}
		ptr := e.publish(e.fb.clock.Now(), parent, child)
		e.fb.seed(ptr.Rel, ptr.Raw)
		if indexed && i == 2 {
			indexedTables = []*storage.CatalogTable{parent, child}
		}
	}
	e.access.use(ckAccess(t, e.access))
	if indexed {
		c := ccCase{t: t, e: e.rcEnv, p: attachTableResolver(t, e), principal: principal}
		for _, tb := range indexedTables {
			seedRewriteIndex(t, e, &c, tb)
		}
		ptr := e.publish(e.fb.clock.Now(), indexedTables...)
		e.fb.seed(ptr.Rel, ptr.Raw)
	}
	ctx := auth.WithPrincipal(t.Context(), principal)
	cred := e.access.credential(principal)
	now := e.fb.clock.Now()
	native := nativePreviewArgs(t, e, catalog.PinArgs{Credential: cred, Deadline: now.Add(3 * time.Minute)}, crClient)
	read := integrity.RestoreCheckArgs{Tables: native.Tables, Database: native.Database, Compiler: native.Compiler, Credential: cred, Deadline: native.Deadline, CloseTimeout: time.Second, Rows: 16}
	old := modelID(t, model.ParseSnapshotID, e.ids[3])
	parent := model.NewTableName(cp.Namespace, cp.Table)
	child := model.NewTableName(cc.Namespace, cc.Table)
	type scenario struct {
		name       string
		targets    []model.TableName
		mixed      bool
		wantErr    bool
		inputBytes int64
		objects    int
		late       int // One-based declaration position to hold past the reply.
	}
	tests := []scenario{
		{"Error: historical parent and unchanged current child disagree", []model.TableName{parent}, false, true, sizes.MiB, 16, 0},
		{"Error: historical child and unchanged current parent disagree", []model.TableName{child}, false, true, sizes.MiB, 16, 0},
		{"Error: both explicit targets use distinct non-base roots with incompatible rows", []model.TableName{child, parent}, true, true, sizes.MiB, 16, 0},
		{"Success: both requested historical versions agree", []model.TableName{parent, child}, false, false, sizes.MiB, 16, 0},
	}
	if build {
		tests = append(tests, scenario{"Error: capture bytes exhausted", []model.TableName{parent, child}, false, true, 1, 16, 0},
			scenario{"Error: second child exceeds aggregate output count", []model.TableName{parent, child}, false, true, sizes.MiB, 4, 0},
			scenario{"Success: lost middle declaration cannot be retried", []model.TableName{parent, child}, false, false, sizes.MiB, 16, 4},
			scenario{"Success: late final declaration completes the observed inventory", []model.TableName{parent, child}, false, false, sizes.MiB, 16, 8})
	}
	if mode == restoreBlocked {
		tests = []scenario{{"Error: evolved target has current key and inbound FK", []model.TableName{parent}, false, true, sizes.MiB, 16, 0}}
	}
	if peer {
		tests = []scenario{{"Success: unchanged parent has both current and restored child keys", []model.TableName{child}, false, false, sizes.MiB, 16, 0}}
		if shape == restoreChildPeer {
			tests = []scenario{{"Success: unchanged child references only the retained parent key", []model.TableName{parent}, false, false, sizes.MiB, 16, 0}}
		}
	}
	for _, test := range tests {
		if (!constrained || shape == restoreClosedFK) && (test.wantErr || test.late != 0) {
			continue
		}
		if mode == restoreOne {
			test.targets = []model.TableName{parent}
		}
		p := attachTableResolver(t, e)
		c := ccCase{t: t, e: e.rcEnv, p: p, principal: principal}
		var ops []*pb.Operation
		for _, name := range test.targets {
			id := cp.TableID
			source := old
			if name == child {
				id = cc.TableID
				if test.mixed {
					source = modelID(t, model.ParseSnapshotID, e.ids[4])
				}
			}
			ops = append(ops, ckRestore(name, source, id))
		}
		cmd := c.execute(test.targets, ops...)
		command := cmd.Command()
		planner := integrity.PlanRestore
		if indexed {
			planner = integrity.PlanScanRestore
		}
		plan, err := planner(ctx, integrity.RestorePlanArgs{Store: p.s, Request: command.Request(), Credential: cred, Limits: integrity.UpdateRuleLimits{Tables: 2, Definitions: 2}, Participants: 2})
		if err != nil {
			t.Fatal(err)
		}
		if peer && (plan.Execution().Sets.Reads.Len() != 2 || plan.Execution().Sets.Writes.Len() != 1) {
			t.Fatal("single-target restore did not register exactly two readers and one writer")
		}
		x := pcTx{t: t, e: c.e, p: p, principal: principal, cmd: cmd}
		x.identify(now)
		ticket, err := p.s.Reserve(ctx, catalog.ReserveArgs{Identity: x.id, Command: cmd, Credential: cred, Deadline: now.Add(4 * time.Minute)})
		if err != nil {
			t.Fatal(err)
		}
		writer, err := plan.AdmitWriter(ctx, integrity.WriterPinArgs{Identity: x.id, Reservation: ticket, Credential: cred, Deadline: read.Deadline})
		if err != nil {
			t.Fatal(err)
		}
		want := errors.TypeConstraintViolation
		if build {
			ids := map[model.TableID]int64{}
			for _, name := range test.targets {
				if name == parent {
					ids[cp.TableID] = 76543
				} else {
					ids[cc.TableID] = 76544
				}
			}
			a := integrity.RestoreBuildArgs{Snapshots: ids, TimestampMS: time.Now().Add(time.Hour).UnixMilli(), Staging: nativeMutationStage(t, 2),
				FileBytes: sizes.KiB * 64, InputBytes: test.inputBytes, OutputBytes: sizes.MiB, Objects: test.objects}
			if test.wantErr && !test.mixed && len(test.targets) == 2 {
				want = errors.TypeResourceExhausted
			}
			if mode == restoreBlocked {
				want = errors.TypeUnsupportedOperation
			}
			var built *integrity.RestoreBuild
			built, err = writer.Build(ctx, read, a)
			if err != nil && built != nil {
				t.Fatalf("%s: partial children returned", test.name)
			}
			if err == nil {
				children := built.Children
				var files []catalog.ClosureObject
				bodies := make(map[string][]byte)
				var payload []byte
				heads := make(map[model.TableID]model.ObjectRef)
				if len(children) != len(ids) {
					t.Fatalf("%s: wrong child set", test.name)
				}
				for id := range ids {
					img := children[id]
					heads[id] = img.Table.GetMetadata()
					attempt, err := e.scope.IcebergAttempt(ctx, model.NewAttemptKey(x.id.Transaction, ticket.Attempt))
					if err != nil {
						t.Fatal(err)
					}
					for _, o := range img.Objects {
						files = append(files, o.Object)
						bodies[o.Object.Ref.Location] = o.Bytes
						payload = o.Bytes
						if !attempt.Matches(o.Object.Ref.Location, img.Table.GetName(), o.Object.Role) {
							t.Fatal("child escaped registered attempt")
						}
					}
					rows, err := tableio.ReadFlatImage(ctx, img)
					if err != nil || img.Table.GetID() != id {
						t.Fatalf("%s: wrong child image: %v", test.name, err)
					}
					if evolved && id == cp.TableID {
						checkHistoricalRows(t, rows)
					} else if rows.Batch.NumRows() != 1 || rows.Batch.Wire().Rows[0].Values[0].GetInteger() != 1 {
						t.Fatalf("%s: not historical row of requested table: %v", test.name, err)
					}
				}
				slices.SortFunc(files, func(x, y catalog.ClosureObject) int { return strings.Compare(x.Ref.Location, y.Ref.Location) })
				attempt, err := e.scope.IcebergAttempt(ctx, model.NewAttemptKey(x.id.Transaction, ticket.Attempt))
				if err != nil {
					t.Fatal(err)
				}
				want, raw, err := attempt.Inventory(ctx, files, sizes.MiB)
				if err != nil {
					t.Fatal(err)
				}
				clear(children)
				got, encoded, err := built.Inventory(ctx, len(raw))
				if err != nil || got != want || !bytes.Equal(raw, encoded) || got.Digest != sha256.Sum256(encoded) {
					t.Fatalf("inventory did not preserve original files: %v", err)
				}
				if ref, b, err := built.Inventory(ctx, len(raw)-1); err == nil || ref != (model.ObjectRef{}) || b != nil {
					t.Fatal("inventory exceeds byte limit")
				}
				mark := len(e.fb.events())
				if err := built.CheckDeclarations(ctx, e.access.credential(newTestPrincipal()), len(raw)); fakeTypeOf(err) != errors.TypeUnauthorized || len(e.fb.events()) != mark {
					t.Fatalf("foreign credential reached declaration records: %v", err)
				}
				if len(files) != 4*len(ids) {
					t.Fatalf("expected four outputs per target, got %d", len(files))
				}
				if test.late != 0 {
					copyBuild := *built
					replay := &copyBuild
					if test.late == len(files) {
						writerCopy := *writer
						replay, err = writerCopy.Build(ctx, read, a)
						if err != nil {
							t.Fatalf("independent local build before declaration: %v", err)
						}
					}
					x.pinned = writer.Pinned()
					x.lateIntent(ctx, cred, test.late-1, declarationProbe{built, replay, files})
				} else {
					if constrained {
						if candidate, err := built.ReadbackCandidate(ctx, cred, len(raw)); candidate != nil || fakeTypeOf(err) != errors.TypeUnsupportedOperation || len(e.fb.events()) != mark {
							t.Fatalf("constrained candidate reached storage: %v", err)
						}
					}
					if err := built.DeclareOutputs(ctx, cred, len(raw)-1); fakeTypeOf(err) != errors.TypeResourceExhausted || len(e.fb.events()) != mark {
						t.Fatalf("invalid inventory reached storage: %v", err)
					}
					if err := built.DeclareOutputs(ctx, cred, len(raw)); err != nil {
						t.Fatal(err)
					}
					if err := built.CheckDeclarations(ctx, cred, len(raw)); err != nil {
						t.Fatalf("complete fixture declarations not observed: %v", err)
					}
					mark := len(e.fb.events())
					if ref, b, err := built.ConfirmInventory(ctx, auth.Credential{}, len(raw)); fakeTypeOf(err) != errors.TypeUnauthenticated || ref != (model.ObjectRef{}) || b != nil || len(e.fb.events()) != mark {
						t.Fatalf("uncredentialed confirmation consulted storage: %v", err)
					}
					payloadClient := e.fb.client("restore-test-payload", 1)
					for i, file := range files {
						loc := file.Ref.Location
						put := fakePutArgs(loc, bodies[loc])
						put.IfNoneMatch = true
						if i < len(files)-1 {
							if _, err := payloadClient.Put(ctx, put); err != nil {
								t.Fatal(err)
							}
							continue
						}
						on := e.fb.on(fakePut, e.rel(loc))
						held := e.fb.arm(fakeFault{Match: on, Hold: true})
						call := chGo(ctx, func() error { _, err := payloadClient.Put(ctx, put); return err })
						held.InFlight()
						held.Respond(fakeLost)
						if err := call.wait(t); err == nil {
							t.Fatal("fixture did not lose payload reply")
						}
						if ref, b, err := built.ConfirmInventory(ctx, cred, len(raw)); err == nil || ref != (model.ObjectRef{}) || b != nil {
							t.Fatalf("confirmed before last payload arrived: %v", err)
						}
						if !constrained {
							if candidate, err := built.ReadbackCandidate(ctx, cred, len(raw)); candidate != nil || err == nil {
								t.Fatalf("incomplete payloads returned a candidate: %v", err)
							}
						}
						if ev := held.Apply(); ev.Status != 201 {
							t.Fatalf("late payload did not land: %v", ev)
						}
						ref, b, err := built.ConfirmInventory(ctx, cred, len(raw))
						sends := 0
						for _, ev := range e.fb.events()[mark:] {
							if ev.Kind == fakeSent && on(ev.Request) {
								sends++
							}
						}
						if err != nil || ref != want || !bytes.Equal(b, raw) || sends != 1 {
							t.Fatalf("late payload confirmation after %d sends: %v", sends, err)
						}
						if !constrained || shape == restoreClosedFK || peer {
							validated, err := built.Validate(ctx, read, len(raw)+8*sizes.KiB)
							if err != nil {
								t.Fatal(err)
							}
							candidate := validated.Candidate
							checkRestoreReceipt(t, validated, writer.Pinned().Registration)
							base := plan.Base().Snapshot
							if candidate.RequestDigest != x.id.Digest || !candidate.Base.EqualVT(c.snapshotRef(plan.Base())) {
								t.Fatal("candidate is not bound to the recorded restore command and base")
							}
							state := candidate.State
							writes := plan.Execution().Sets.Writes
							old, updated := ckStates(t, base.GetTables()), ckStates(t, state.Tables)
							if len(candidate.Before) != writes.Len() || len(candidate.After) != writes.Len() {
								t.Fatal("missing restore projections")
							}
							for i, id := range writes.All() {
								l, r := candidate.Before[i], candidate.After[i]
								if !l.Table.EqualVT(old.tables[id]) || !r.Table.EqualVT(updated.tables[id]) || l.State != ckDigest(t, old.state) ||
									r.State != ckDigest(t, updated.state) || l.Graph != ckDigest(t, old.graph) || r.Graph != l.Graph {
									t.Fatalf("incorrect simultaneous projections for %s", id)
								}
							}
							if candidate.Inventory != ref || !bytes.Equal(candidate.InventoryBytes, raw) || state.Tables.Len() != base.GetTables().Len() ||
								state.Generation != base.GetGeneration() || state.GenerationProof != base.GetGenerationProof() || !reflect.DeepEqual(state.CreateGrants.Copy(), base.GetCreateGrants().Copy()) {
								t.Fatal("candidate changed catalog state outside the replacement")
							}
							for name, tb := range base.GetTables().All() {
								if replacement, ok := heads[tb.GetID()]; ok {
									if replacement == tb.GetMetadata() || tb.GetRestoreGrants().Len() == 0 {
										t.Fatal("fixture lacks changed head or current restore grant")
									}
									tb = tb.SetMetadata(replacement)
									if indexed {
										tb = tb.SetIndexes(immutable.Slice[model.IndexRef]{})
									}
								}
								got, ok := state.Tables.Get(name)
								if !ok || !reflect.DeepEqual(got.Mutable(), tb.Mutable()) {
									t.Fatalf("candidate overwrote non-target state for %v", name)
								}
							}
							x.pinned = writer.Pinned()
							pp := x.prepareRestore(ctx, cred, validated)
							if mode >= restoreInstalled {
								x.ticket = ticket
								probe := restorePointerProbe{pp: pp, mode: mode, heads: heads}
								if shape == restoreFlat {
									for _, file := range files {
										probe.outputs = append(probe.outputs, file.Ref)
									}
								}
								if shape == restoreEmptyParent || shape == restoreEmptyEvolved {
									probe.empty = cp.TableID
								}
								if evolved {
									probe.evolved = cp.TableID
								}
								if peer {
									probe.peer = cp.TableID
									if shape == restoreChildPeer {
										probe.peer, probe.keyParent = cc.TableID, cp.TableID
									}
								}
								x.checkRestorePointer(ctx, e, probe)
								return
							}
							// The fixture advances the observed head without READ on the target. An old cache
							// entry and matching output bytes cannot substitute for a fresh cursor grant.
							revoked := ggTable(e, cp)
							revoked.Acl = []*pb.Grant{{Principal: grant.Principal, Permission: pb.TablePermission_TABLE_PERMISSION_WRITE}}
							revoked.RestoreGrants = []*pb.Principal{grant.Principal}
							nextChild := ggTable(e, cc)
							if peer {
								revoked.Acl, revoked.RestoreGrants, revoked.Constraints = nil, nil, []*pb.Constraint{pk}
								nextChild.Acl, nextChild.RestoreGrants, nextChild.Constraints = []*pb.Grant{grant}, []*pb.Principal{grant.Principal}, []*pb.Constraint{fk}
								if shape == restoreChildPeer {
									revoked.Acl, nextChild.Acl = nextChild.Acl, nil
									revoked.RestoreGrants, nextChild.RestoreGrants = nextChild.RestoreGrants, nil
								}
							}
							ptr := e.publish(now, revoked, nextChild)
							e.fb.seed(ptr.Rel, ptr.Raw)
							if got, err := built.Validate(ctx, read, len(raw)); got != nil || fakeTypeOf(err) != errors.TypeUnauthorized {
								t.Fatalf("protected replay ignored revoked READ: %v", err)
							}
						}
					}
				}
				payload[0] ^= 1
				if ref, b, err := built.Inventory(ctx, len(raw)); err == nil || ref != (model.ObjectRef{}) || b != nil {
					t.Fatal("changed original payload accepted")
				}
			}
		} else {
			err = writer.CheckRows(ctx, read)
		}
		if (err != nil) != test.wantErr || err != nil && (fakeTypeOf(err) != want || want == errors.TypeConstraintViolation && errors.Details(err).GetConstraintId() != fk.Id) {
			t.Fatalf("%s: %v", test.name, err)
		}
		if !test.wantErr && !build {
			bad := read
			bad.Credential = e.access.credential(newTestPrincipal())
			mark := len(e.fb.events())
			if err := writer.CheckRows(ctx, bad); errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_UNAUTHORIZED || len(e.fb.events()) != mark {
				t.Fatalf("foreign credential reached storage: %v", err)
			}
			bad = read
			bad.Rows = 1
			if err := writer.CheckRows(ctx, bad); fakeTypeOf(err) != errors.TypeResourceExhausted {
				t.Fatalf("row limit did not refuse: %v", err)
			}
		}
		if err := p.s.Release(ctx, catalog.ReleaseArgs{Registration: writer.Pinned().Registration, Cause: errors.New("fixture ends after row checks")}); err != nil {
			t.Fatal(err)
		}
		if err := p.s.ReleaseReservation(ctx, ticket); err != nil {
			t.Fatal(err)
		}
	}
}

// checkHistoricalRows requires the original stable ID, column label, duplicate ones and one NULL in any order.
func checkHistoricalRows(t *testing.T, rows tableio.FlatTable) {
	t.Helper()
	fields := rows.Schema.Wire().Fields
	if len(fields) != 1 || fields[0].GetId() != 1 || fields[0].GetName() != "id" {
		t.Fatal("evolved restore did not recover the selected historical field")
	}
	ones, nulls := 0, 0
	for _, row := range rows.Batch.Wire().Rows {
		v := row.Values[0]
		if v.GetNull() != nil {
			nulls++
		} else if v.GetInteger() == 1 {
			ones++
		}
	}
	if rows.Batch.NumRows() != 3 || ones != 2 || nulls != 1 {
		t.Fatalf("historical row bag has %d rows, %d ones, %d NULLs", rows.Batch.NumRows(), ones, nulls)
	}
}

// prepareRestore delivers a previously unanswered fixture receipt and prepares without trusting public result fields.
func (x *pcTx) prepareRestore(ctx context.Context, cred auth.Credential, v *integrity.ValidatedRestore) model.PreparedProposal {
	x.t.Helper()
	probe := prepareProbe{receiptProbe{v.Candidate.Inventory, v.Candidate.InventoryBytes, v.Receipt, v.ConfirmStored}, v.PrepareStored, func() {
		v.Receipt[0] ^= 1
		v.Candidate.InventoryBytes[0] ^= 1
		v.Candidate.State = catalog.CatalogState{}
		v.Candidate = nil
	}}
	return x.prepareDelayed(ctx, cred, probe)
}

// prepareProbe exercises privately bound controls independently of the mutable, exported validation result.
type prepareProbe struct {
	receiptProbe
	prepare func(context.Context, auth.Credential) (model.PreparedProposal, error)
	discard func()
}

// prepareDelayed delays the validation upload, destroys the public result and checks preparation and its control hashes.
func (x *pcTx) prepareDelayed(ctx context.Context, cred auth.Credential, v prepareProbe) model.PreparedProposal {
	x.t.Helper()
	h := x.holdNativeReceipt(ctx, v.receiptProbe)
	before, ok := x.e.fb.object(currentRel)
	if !ok {
		x.t.Fatal("no current pointer before preparation")
	}
	mark := len(x.e.fb.events())
	if pp, err := v.prepare(ctx, cred); fakeTypeOf(err) != errors.TypeNotFound || pp != (model.PreparedProposal{}) ||
		cwReadsOnly(x.e.fb.events()[mark:]) != nil {
		x.t.Fatalf("prepared without stored receipt or wrote on refusal: %v", err)
	}
	if ev := h.Apply(); ev.Status != 201 {
		x.t.Fatal("late fixture receipt did not apply")
	}
	v.discard()
	if refs, err := v.confirm(ctx); err != nil || refs.Inventory != x.inventory || refs.Validation != x.validation {
		x.t.Fatalf("stored evidence differs from original validation: %v", err)
	}
	mark = len(x.e.fb.events())
	if pp, err := v.prepare(ctx, x.e.access.credential(newTestPrincipal())); fakeTypeOf(err) != errors.TypeUnauthorized ||
		pp != (model.PreparedProposal{}) || len(x.e.fb.events()) != mark {
		x.t.Fatalf("another principal advanced preparation: %v", err)
	}
	pp, err := v.prepare(ctx, cred)
	after, ok := x.e.fb.object(currentRel)
	if err != nil || pp.Transaction != x.id.Transaction || pp.Attempt != x.n() || !ok ||
		before.ETag != after.ETag || !bytes.Equal(before.Data, after.Data) {
		x.t.Fatalf("preparation failed or moved the pointer: %v", err)
	}
	proposal := &storage.ProposalRecord{}
	ocDecode(x.t, x.e, x.dir()+"proposal.pb", proposal)
	if x.attempt().GetPhase() != storage.AttemptPhase_ATTEMPT_PHASE_PREPARED ||
		proposal.ProposalDigest != hex.EncodeToString(pp.Proposal[:]) ||
		!proposal.Inventory.EqualVT(ccStoredRef(x.inventory)) || !proposal.GetPreimage().GetValidation().EqualVT(ccStoredRef(x.validation)) {
		x.t.Fatal("stored proposal does not bind the original controls")
	}
	return pp
}

// restorePointerProbe identifies the prepared proposal, dispatch schedule and expected new heads.
type restorePointerProbe struct {
	pp        model.PreparedProposal
	mode      restoreFixtureMode
	heads     map[model.TableID]model.ObjectRef
	outputs   []model.ObjectRef
	evolved   model.TableID
	empty     model.TableID
	peer      model.TableID
	keyParent model.TableID
}

// checkRestorePointer reads both tables from one exact catalog snapshot after an applied, dropped or fenced CAS.
// When outputs are supplied it nominates both old heads, their retained native files and the new outputs, then
// recovers the deletion seal on another store before reading either table.
func (x *pcTx) checkRestorePointer(ctx context.Context, e *ggEnv, probe restorePointerProbe) {
	x.t.Helper()
	pp, mode, heads := probe.pp, probe.mode, probe.heads
	pointer := x.resolvePointerFault(ctx, pp, mode)
	value := int64(1)
	if mode != restoreInstalled {
		value = 2
	}
	cold := attachTableResolver(x.t, e)
	view, err := cold.s.Current(ctx)
	expected := 2
	if !probe.peer.IsZero() {
		expected = 1
	}
	if err != nil || view.Pointer != pointer || len(heads) != expected || view.Snapshot.GetTables().Len() != 2 {
		x.t.Fatalf("fresh store did not observe the expected two-table snapshot: %v", err)
	}
	pin := catalog.PinArgs{Credential: e.access.credential(x.principal), Deadline: e.fb.clock.Now().Add(time.Minute)}
	if len(probe.outputs) != 0 {
		base := x.pinned.View.Snapshot
		history := catalog.PinArgs{Kind: catalog.PinCursor, Snapshot: base.GetID(), Principal: x.principal,
			Credential: pin.Credential, Sources: x.pinned.Registration.Dependencies.Writes}
		sweep := rewriteCollection{pin: history, outputs: probe.outputs, mode: mode}
		reader := nativePreviewArgs(x.t, e, pin, "restore-base-inventory")
		parent := x.pinned.View.Pointer.Snapshot
		for _, tb := range base.GetTables().All() {
			sweep.superseded = append(sweep.superseded, tb.GetMetadata())
			image, err := reader.Tables.CaptureFlat(ctx, cold.s, tableio.MetadataRead{Table: tb, Snapshot: base.GetID(),
				Record: model.NewObjectKey(parent.Location, parent.Digest), Credential: pin.Credential, Deadline: pin.Deadline, CloseTimeout: time.Second})
			if err != nil {
				x.t.Fatal("cannot capture original restore target", err)
			}
			for _, entry := range image.Image.Objects {
				if entry.Object.Role != catalog.RoleIcebergMetadata {
					sweep.untouched = append(sweep.untouched, entry.Object.Ref)
				}
			}
		}
		cold = checkRewriteGC(x.t, e, cold, sweep)
		view, err = cold.s.Current(ctx)
		if err != nil || view.Pointer != pointer || view.Snapshot.GetTables().Len() != 2 {
			x.t.Fatalf("restore sweep changed the resolved pointer or table inventory: %v", err)
		}
		pin.Deadline = e.fb.clock.Now().Add(time.Minute)
	}
	reader := nativePreviewArgs(x.t, e, pin, "restore-after-pointer")
	for name, tb := range view.Snapshot.GetTables().All() {
		want, ok := heads[tb.GetID()]
		peer := tb.GetID() == probe.peer
		if ok == peer {
			x.t.Fatal("restore head set differs from explicit targets")
		}
		base, exists := x.pinned.View.Snapshot.GetTables().Get(name)
		if !exists || base.GetID() != tb.GetID() {
			x.t.Fatal("missing base table")
		}
		if mode != restoreInstalled || peer {
			want = base.GetMetadata()
			if !slices.Equal(base.GetIndexes().Copy(), tb.GetIndexes().Copy()) {
				x.t.Fatal("unchanged restore head lost its original index descriptors")
			}
		} else if tb.GetIndexes().Len() != 0 {
			x.t.Fatal("restored head retained an old index descriptor")
		}
		ref := tb.GetMetadata()
		if ref.Location != want.Location || ref.Digest != want.Digest {
			x.t.Fatalf("unexpected metadata for %v", name)
		}
		rows, err := reader.Tables.ReadFlatTable(ctx, cold.s, tableio.MetadataRead{Table: tb, Snapshot: pointer.SnapshotID,
			Record:     model.NewObjectKey(pointer.Snapshot.Location, pointer.Snapshot.Digest),
			Credential: pin.Credential, Deadline: pin.Deadline, CloseTimeout: time.Second})
		if err != nil {
			x.t.Fatalf("protected read of %v: %v", name, err)
		}
		if peer || tb.GetID() == probe.keyParent {
			n := 2
			if !peer && mode == restoreInstalled {
				n = 1
			}
			seen := map[int64]bool{}
			for _, row := range rows.Batch.Wire().Rows {
				if len(row.Values) != 3 {
					x.t.Fatal("unexpected FK fixture row shape")
				}
				id := row.Values[0].GetInteger()
				if id < 1 || id > int64(n) || seen[id] || row.Values[1].GetInteger() != 1 || row.Values[2].GetInteger() != 3-id {
					x.t.Fatal("unexpected FK fixture row")
				}
				seen[id] = true
			}
			if len(seen) != n {
				x.t.Fatal("incomplete FK fixture rows")
			}
			continue
		}
		if tb.GetID() == probe.evolved {
			if mode == restoreInstalled {
				checkHistoricalRows(x.t, rows)
			} else {
				fields := rows.Schema.Wire().Fields
				if len(fields) != 2 || fields[0].GetName() != "renamed" || fields[0].GetId() != 1 ||
					fields[1].GetName() != "marker" || fields[1].GetId() != 2 {
					x.t.Fatal("uninstalled restore changed the base schema")
				}
				if tb.GetID() == probe.empty {
					if rows.Batch.NumRows() != 0 {
						x.t.Fatal("uninstalled restore populated the empty evolved table")
					}
					continue
				}
				if rows.Batch.NumRows() != 1 {
					x.t.Fatal("uninstalled restore changed the base row count")
				}
				values := rows.Batch.Wire().Rows[0].Values
				if len(values) != 2 || values[0].GetInteger() != 2 || values[1].GetInteger() != 91 {
					x.t.Fatal("uninstalled restore changed the base data")
				}
			}
			continue
		}
		if tb.GetID() == probe.empty && mode != restoreInstalled {
			fields := rows.Schema.Wire().GetFields()
			if len(fields) != 1 || fields[0].GetName() != "id" || fields[0].GetId() != 1 || rows.Batch.NumRows() != 0 {
				x.t.Fatal("uninstalled restore changed the empty table")
			}
			continue
		}
		if rows.Batch.NumRows() != 1 {
			x.t.Fatalf("unexpected row count for %v", name)
		}
		values := rows.Batch.Wire().Rows[0].Values
		if len(values) != 1 || values[0].GetInteger() != value {
			x.t.Fatalf("unexpected row for %v: %v", name, values)
		}
	}
}

// resolvePointerFault observes the installed outcome or fences the uninstalled request before returning
// the expected pointer. A delayed request is delivered only after resolution has fenced its lease.
func (x *pcTx) resolvePointerFault(ctx context.Context, pp model.PreparedProposal, mode restoreFixtureMode) model.CurrentPointer {
	x.t.Helper()
	e := x.e
	if mode == restoreInstalled {
		out := x.interruptNativePointer(pp, fakeLost)
		x.checkNativeCommit(ctx, pp, out)
		return pp.Pointer
	}
	if mode == restoreFenced || mode == restoreDropped {
		var late *fakeArmed
		if mode == restoreFenced {
			late = x.holdNativePointer(pp)
		} else {
			x.interruptNativePointer(pp, fakeDropped)
		}
		resolver := e.open()
		mark := len(e.fb.events())
		info, err := resolver.s.Lookup(ctx, catalog.LookupArgs{Credential: e.access.credential(x.principal), Key: x.cmd.Key(), OutcomeOnly: true})
		if err != nil || info.Attempt != x.n() || info.Transaction != x.id.Transaction || info.State.Type() != model.ExecutionResultTypePending ||
			cwReadsOnly(e.fb.events()[mark:]) != nil {
			x.t.Fatalf("lookup decided an unanswered publication: %v", err)
		}
		gate, ok := e.fb.object(rtGate)
		holder, found := e.fb.object(currentRel)
		if !ok || !found || !gate.Leased || !holder.Leased {
			x.t.Fatal("missing leases after unapplied pointer CAS")
		}
		now := e.fb.clock.Now()
		e.fb.clock.Advance(max(gate.LeaseUntil.Sub(now), holder.LeaseUntil.Sub(now), x.ticket.ExpiresAt.Sub(now)) + 2*time.Second)
		out, err := resolver.s.ResolveTransaction(ctx, x.id.Transaction)
		if err != nil || out.Type() != model.TransactionResultTypeUncommitted {
			x.t.Fatalf("cold resolution after expiry: %v, %v", out.Type(), err)
		}
		if late != nil {
			if ev := late.Apply(); ev.Status != 412 {
				x.t.Fatalf("original delayed pointer CAS escaped the fence: %v", ev)
			}
		}
		return x.pinned.View.Pointer
	}
	x.t.Fatal("unsupported pointer fault schedule")
	return model.CurrentPointer{}
}

// newRestoreProbe creates a native SQL runner and a protected reader for the two published fixture versions.
func newRestoreProbe(t *testing.T, e *ggEnv, tables ...model.TableID) restoreProbe {
	t.Helper()
	p := attachTableResolver(t, e)
	pin := e.cursor(4, tables...)
	ctx := auth.WithPrincipal(t.Context(), pin.Principal)
	a := nativePreviewArgs(t, e, pin, crClient)
	read := func(version int, b testBinding) compile.RowsSource {
		t.Helper()
		sid := modelID(t, model.ParseSnapshotID, e.ids[version])
		s, key, err := p.s.AtRecord(ctx, sid)
		if err != nil {
			t.Fatal(err)
		}
		tb, ok := s.GetTables().Get(model.NewTableName(b.Namespace, b.Table))
		if !ok || tb.GetID() != b.TableID {
			t.Fatal("wrong selected table")
		}
		rows, err := a.Tables.ReadFlatTable(ctx, p.s, tableio.MetadataRead{Table: tb, Snapshot: sid, Record: key, Credential: pin.Credential, Deadline: pin.Deadline, CloseTimeout: time.Second})
		if err != nil {
			t.Fatal(err)
		}
		return compile.RowsSource{Table: tb.SetSchema(rows.Schema), Batch: rows.Batch}
	}
	current, _, err := p.s.AtRecord(ctx, pin.Snapshot)
	if err != nil {
		t.Fatal(err)
	}
	return restoreProbe{ctx, a, current, read}
}

// TestRestoreCurrentCheck uses a later CHECK that passes the current rows and rejects the historical candidate.
// The evaluator discovers rules from the current view, not from either supplied image.
func TestRestoreCurrentCheck(t *testing.T) {
	t.Parallel()
	e := newGGEnv(t, ggOptions{})
	old, base := writeFlatRoots(t, e, false, t.TempDir(), nil)
	const id = "00000000-0000-4000-8000-000000000057"
	field := &pb.Expression{Node: &pb.Expression_Column{Column: &pb.ColumnReference{Column: &pb.ColumnReference_FieldId{FieldId: 1}}}}
	rule := &pb.Constraint{Id: id, Name: "after_first", Definition: &pb.Constraint_Check{Check: &pb.CheckConstraint{
		Predicate: &pb.Expression{Node: &pb.Expression_Call{Call: &pb.Call{Function: pb.Function_FUNCTION_LESS, Arguments: []*pb.Expression{cascadeLiteral(1), field}}}},
	}}}
	for i, b := range []testBinding{old, base} {
		tb := ggTable(e, b)
		if i == 1 {
			tb.Constraints = []*pb.Constraint{rule}
		}
		ptr := e.publish(e.fb.clock.Now(), tb)
		e.fb.seed(ptr.Rel, ptr.Raw)
	}
	p := newRestoreProbe(t, e, base.TableID)
	current, historical := p.read(4, base), p.read(3, old)
	if !current.Table.GetSchema().Equal(historical.Table.GetSchema()) || historical.Table.GetConstraints().Len() != 0 || current.Table.GetConstraints().Len() != 1 {
		t.Fatal("expected current-only rule with unchanged schema")
	}
	rules := integrity.RestoreRuleArgs{Snapshot: p.view, Targets: []model.TableID{base.TableID}, Limits: integrity.UpdateRuleLimits{Tables: 1, Definitions: 1}, Participants: 1}
	for _, test := range []struct {
		name    string
		rows    model.Batch
		wantErr bool
	}{
		{"Success: current rows pass current CHECK", current.Batch, false},
		{"Error: historical candidate fails current CHECK", historical.Batch, true},
	} {
		err := integrity.CheckRestoreRows(p.ctx, integrity.RestoreRowsArgs{Rules: rules, Database: p.a.Database, Compiler: p.a.Compiler,
			Images: map[model.TableID]integrity.RestoreImage{base.TableID: {Schema: current.Table.GetSchema(), Rows: test.rows}}})
		if (err != nil) != test.wantErr || err != nil && (fakeTypeOf(err) != errors.TypeConstraintViolation || errors.Details(err).GetConstraintId() != id) {
			t.Fatalf("%s: %v", test.name, err)
		}
	}
}

// TestRestoreCurrentFK checks a current CASCADE FK as an existence rule, never as an instruction to rewrite the
// peer. Either one-table restore breaks the current relation; explicitly restoring both passes the same rule.
func TestRestoreCurrentFK(t *testing.T) {
	t.Parallel()
	e := newGGEnv(t, ggOptions{})
	op, cp := writeNamedFlatRoots(t, e, flatWriter{binding: e.tables.Items, dir: t.TempDir(), profile: "restore-shift"})
	oc, cc := writeNamedFlatRoots(t, e, flatWriter{binding: e.tables.OrdersV2, dir: t.TempDir(), profile: "restore-shift"})
	pk := ckPK("00000000-0000-4000-8000-000000000057", "parent_key", 1)
	fk := ckFK("00000000-0000-4000-8000-000000000058", "child_parent", cp.TableID, pk.Id, pb.ReferenceAction_REFERENCE_ACTION_CASCADE)
	fk.GetForeignKey().OnUpdate = pb.ReferenceAction_REFERENCE_ACTION_CASCADE
	for i, pair := range [][2]testBinding{{op, oc}, {cp, cc}} {
		parent, child := ggTable(e, pair[0]), ggTable(e, pair[1])
		if i == 1 {
			parent.Constraints, child.Constraints = []*pb.Constraint{pk}, []*pb.Constraint{fk}
		}
		ptr := e.publish(e.fb.clock.Now(), parent, child)
		e.fb.seed(ptr.Rel, ptr.Raw)
	}
	p := newRestoreProbe(t, e, cp.TableID, cc.TableID)
	parent, child := p.read(4, cp), p.read(4, cc)
	oldParent, oldChild := p.read(3, op), p.read(3, oc)
	if !parent.Table.GetSchema().Equal(oldParent.Table.GetSchema()) || !child.Table.GetSchema().Equal(oldChild.Table.GetSchema()) ||
		oldChild.Table.GetConstraints().Len() != 0 || child.Table.GetConstraints().Len() != 1 {
		t.Fatal("expected current-only rule with both schemas unchanged")
	}
	both := []model.TableID{cp.TableID, cc.TableID}
	for _, test := range []struct {
		name              string
		parents, children model.Batch
		targets           []model.TableID
		wantErr           bool
	}{
		{"Success: current parent and child satisfy their FK", parent.Batch, child.Batch, both, false},
		{"Error: restoring parent leaves unchanged child without key two", oldParent.Batch, child.Batch, both[:1], true},
		{"Error: restoring child reintroduces key one absent from current parent", parent.Batch, oldChild.Batch, both[1:], true},
		{"Success: both explicitly selected historical images agree", oldParent.Batch, oldChild.Batch, both, false},
	} {
		rules := integrity.RestoreRuleArgs{Snapshot: p.view, Targets: test.targets, Limits: integrity.UpdateRuleLimits{Tables: 2, Definitions: 2}, Participants: 2}
		err := integrity.CheckRestoreRows(p.ctx, integrity.RestoreRowsArgs{Rules: rules, Database: p.a.Database, Compiler: p.a.Compiler,
			Images: map[model.TableID]integrity.RestoreImage{cp.TableID: {Schema: parent.Table.GetSchema(), Rows: test.parents}, cc.TableID: {Schema: child.Table.GetSchema(), Rows: test.children}}})
		if (err != nil) != test.wantErr || err != nil && (fakeTypeOf(err) != errors.TypeConstraintViolation || errors.Details(err).GetConstraintId() != fk.Id) {
			t.Fatalf("%s: %v", test.name, err)
		}
	}
}
