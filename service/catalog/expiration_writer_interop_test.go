//go:build iceflow_iceberg_interop && iceflow_duckdb_interop

package catalog_test

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"os"
	"os/exec"
	"strconv"
	"testing"
	"time"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/integrity"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/tableio"
	"github.com/gostdlib/base/values/immutable"
)

// TestExpirationWriter checks that the registered command alone supplies the explicit retained IDs.
// A protected historical ID prevents an otherwise eligible expiration; an unknown one fails closed.
func TestExpirationWriter(t *testing.T) {
	t.Parallel()
	for _, selection := range []string{"current", "historical", "unknown"} {
		runExpirationWriter(t, selection, restoreBuild)
	}
}

// TestExpirationPointer checks installed, dropped and late-fenced metadata publication. A historical catalog
// reader can still open the old metadata and data after removal of its snapshot from a newer metadata file.
// A later sweep distinguishes files unique to the expired snapshot from files still used by the current snapshot.
func TestExpirationPointer(t *testing.T) {
	t.Parallel()
	for _, mode := range []restoreFixtureMode{restoreInstalled, restoreDropped, restoreFenced} {
		runExpirationWriter(t, "current", mode)
	}
}

// runExpirationWriter registers the command over a real two-snapshot fixture and optionally interrupts its pointer.
func runExpirationWriter(t *testing.T, selection string, mode restoreFixtureMode) {
	t.Helper()
	e := newGGEnv(t, ggOptions{})
	dir := t.TempDir()
	old, current := writeNamedFlatRoots(t, e, flatWriter{binding: e.tables.Items, dir: dir, profile: "gc-enabled"})
	var ids []int64
	var parent []byte
	now := e.fb.clock.Now()
	for _, binding := range []testBinding{old, current} {
		rel, err := genesisRel(e.genesis.Scope, binding.Metadata.Location)
		if err != nil {
			t.Fatal(err)
		}
		obj, ok := e.fb.object(rel)
		var metadata struct {
			ID int64 `json:"current-snapshot-id"`
		}
		if !ok || json.Unmarshal(obj.Data, &metadata) != nil || metadata.ID <= 0 {
			t.Fatal("missing native snapshot ID")
		}
		ids = append(ids, metadata.ID)
		parent = obj.Data
		ptr := e.publish(now, ggTable(e, binding))
		e.fb.seed(ptr.Rel, ptr.Raw)
	}
	retain := ids[1]
	switch selection {
	case "historical":
		retain = ids[0]
	case "unknown":
		retain = 1
		for retain == ids[0] || retain == ids[1] {
			retain++
		}
	}
	p := attachTableResolver(t, e)
	pin := e.cursor(4, current.TableID)
	ctx := auth.WithPrincipal(t.Context(), pin.Principal)
	c := ccCase{t: t, e: e.rcEnv, p: p, principal: pin.Principal}
	v, err := model.NewExpire(ctx, current.TableID, []int64{retain})
	if err != nil {
		t.Fatal(err)
	}
	var op model.Command
	op.SetExpire(v)
	cmd := c.internal(op)
	e.access.policy.allow(c.principal, "read", "administer", cmd.Kind())
	plan, err := integrity.PlanMaintenance(ctx, integrity.MaintenancePlanArgs{Store: p.s, Command: cmd, Credential: pin.Credential,
		Limits: integrity.UpdateRuleLimits{Tables: 2, Definitions: 1}})
	if err != nil {
		t.Fatal(err)
	}
	x := pcTx{t: t, e: c.e, p: p, principal: c.principal, cmd: cmd}
	x.identify(now)
	ticket, err := p.s.Reserve(ctx, catalog.ReserveArgs{Identity: x.id, Command: cmd, Credential: pin.Credential, Deadline: now.Add(4 * time.Minute)})
	if err != nil {
		t.Fatal(err)
	}
	w, err := plan.AdmitWriter(ctx, integrity.WriterPinArgs{Identity: x.id, Reservation: ticket, Credential: pin.Credential, Deadline: now.Add(3 * time.Minute)})
	if err != nil {
		t.Fatal(err)
	}
	n := nativePreviewArgs(t, e, pin, crClient)
	read := integrity.MaintenanceRead{Tables: n.Tables, Credential: pin.Credential, Deadline: now.Add(time.Minute), CloseTimeout: time.Second}
	policy := fixtureExpirationPolicy(t, parent, ids[0])
	bad := policy
	bad.Retain = immutable.NewSlice([]int64{ids[1]})
	if got, err := w.BuildExpiration(ctx, read, bad); got != nil || err == nil {
		t.Fatal("registered expiration accepted a caller-supplied retain set")
	}
	b, err := w.BuildExpiration(ctx, read, policy)
	if (b != nil) != (selection == "current") || (err != nil) != (selection == "unknown") {
		t.Fatalf("%s: wrong child presence or error: %v", selection, err)
	}
	if b != nil {
		file := b.File()
		if file.Object.Role != catalog.RoleIcebergMetadata || file.Table != model.NewTableName(current.Namespace, current.Table) {
			t.Fatal("wrong expiration output role or table")
		}
		python := os.Getenv("ICEFLOW_ICEBERG_PYTHON")
		if python == "" {
			python = "python3"
		}
		verify := exec.CommandContext(ctx, python, "-B", "../testing/iceberg/protected_expiration_readback.py",
			dir, old.Metadata.Location, current.Metadata.Location, strconv.FormatInt(policy.AsOfMS, 10))
		verify.Stdin = bytes.NewReader(file.Bytes)
		if out, err := verify.CombinedOutput(); err != nil {
			t.Fatalf("registered child scan: %v: %s", err, out)
		}
		file.Bytes[0] ^= 1
		if err := b.Recheck(ctx, read); err != nil {
			t.Fatalf("caller changed privately retained expiration metadata: %v", err)
		}
		if err := b.DeclareOutput(ctx, pin.Credential, 4096); err != nil {
			t.Fatal(err)
		}
		if got, err := b.Validate(ctx, read, 4096); err == nil || got != nil {
			t.Fatal("declared but absent expiration metadata produced a receipt")
		}
		file = b.File()
		rel, err := genesisRel(e.genesis.Scope, file.Object.Ref.Location)
		if err != nil {
			t.Fatal(err)
		}
		e.fb.seed(rel, file.Bytes)
		proof, err := b.Validate(ctx, read, 4096)
		if err != nil {
			t.Fatal(err)
		}
		var inventory storage.InventoryRecord
		ref := file.Object.Ref
		if err := inventory.UnmarshalVT(proof.Inventory); err != nil || len(inventory.Objects) != 1 ||
			inventory.Objects[0].GetLocation() != ref.Location || inventory.Objects[0].GetSha256() != hex.EncodeToString(ref.Digest[:]) ||
			inventory.Objects[0].GetByteLength() != uint64(ref.Size) || inventory.Objects[0].GetRole() != storage.ObjectRole_OBJECT_ROLE_ICEBERG_METADATA {
			t.Fatalf("expiration inventory must contain only the exact new metadata: %v", err)
		}
		x.pinned, x.ticket = w.Pinned(), ticket
		probe := prepareProbe{receiptProbe{proof.InventoryRef, proof.Inventory, proof.Receipt, proof.ConfirmStored},
			proof.PrepareStored, func() {
				proof.Inventory[0] ^= 1
				proof.Receipt[0] ^= 1
			}}
		pp := x.prepareDelayed(ctx, pin.Credential, probe)
		if mode != restoreBuild {
			pointer := x.resolvePointerFault(ctx, pp, mode)
			cold := attachTableResolver(t, e)
			view, err := cold.s.Current(ctx)
			if err != nil || view.Pointer != pointer {
				t.Fatalf("cold expiration pointer: %v", err)
			}
			want := current.Metadata
			if mode == restoreInstalled {
				want = file.Object.Ref
			}
			name := model.NewTableName(current.Namespace, current.Table)
			deadline := e.fb.clock.Now().Add(time.Minute)
			reader := nativePreviewArgs(t, e, catalog.PinArgs{Credential: pin.Credential, Deadline: deadline}, "cold-expiration")
			sweep := rewriteCollection{pin: pin, mode: mode, superseded: []model.ObjectRef{current.Metadata}, outputs: []model.ObjectRef{ref}}
			live := make(map[string]bool)
			var currentRows model.Batch
			for _, sel := range []struct {
				id   model.SnapshotID
				head model.ObjectRef
				rows int
			}{{view.Pointer.SnapshotID, want, 2}, {modelID(t, model.ParseSnapshotID, e.ids[3]), old.Metadata, 1}} {
				s, key, err := cold.s.AtRecord(ctx, sel.id)
				if err != nil {
					t.Fatal(err)
				}
				tb, ok := s.GetTables().Get(name)
				if !ok || tb.GetMetadata().Location != sel.head.Location || tb.GetMetadata().Digest != sel.head.Digest {
					t.Fatal("cold reader selected incorrect expiration head")
				}
				image, err := reader.Tables.CaptureFlat(ctx, cold.s, tableio.MetadataRead{Table: tb, Snapshot: sel.id, Record: key,
					Credential: pin.Credential, Deadline: deadline, CloseTimeout: time.Second})
				if err != nil || image.Rows.Batch.NumRows() != sel.rows {
					t.Fatalf("cold reader lost retained rows: %v", err)
				}
				if sel.id == pointer.SnapshotID {
					currentRows = image.Rows.Batch
				}
				for _, obj := range image.Image.Objects {
					if obj.Object.Role == catalog.RoleIcebergMetadata {
						continue
					}
					r := obj.Object.Ref
					if sel.id == pointer.SnapshotID {
						live[r.Location] = true
						sweep.untouched = append(sweep.untouched, r)
					} else if !live[r.Location] {
						sweep.superseded = append(sweep.superseded, r)
					}
				}
			}
			if len(sweep.superseded) == 1 {
				t.Fatal("expiration fixture has no file unique to the historical snapshot")
			}
			cold = checkRewriteGC(t, e, cold, sweep)
			after, err := cold.s.Current(ctx)
			if err != nil || after.Pointer != pointer {
				t.Fatal("expiration sweep changed the resolved pointer", err)
			}
			tb, ok := after.Snapshot.GetTables().Get(name)
			if !ok {
				t.Fatal("expiration sweep lost the selected table")
			}
			deadline = e.fb.clock.Now().Add(time.Minute)
			reader = nativePreviewArgs(t, e, catalog.PinArgs{Credential: pin.Credential, Deadline: deadline}, "after-expiration-sweep")
			rows, err := reader.Tables.ReadFlatTable(ctx, cold.s, tableio.MetadataRead{Table: tb, Snapshot: pointer.SnapshotID,
				Record: model.NewObjectKey(pointer.Snapshot.Location, pointer.Snapshot.Digest), Credential: pin.Credential,
				Deadline: deadline, CloseTimeout: time.Second})
			if err != nil {
				t.Fatal(err)
			}
			if same, err := currentRows.SameRowBag(ctx, rows.Batch); err != nil || !same {
				t.Fatal("expiration sweep changed current rows", err)
			}
			return
		}
	}
	if err := p.s.Release(ctx, catalog.ReleaseArgs{Registration: w.Pinned().Registration, Cause: errors.New("fixture ends after expiration replay")}); err != nil {
		t.Fatal(err)
	}
	if err := p.s.ReleaseReservation(ctx, ticket); err != nil {
		t.Fatal(err)
	}
}
