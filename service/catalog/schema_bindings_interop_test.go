//go:build iceflow_iceberg_interop && iceflow_duckdb_interop

package catalog_test

import (
	"bytes"
	"encoding/hex"
	"math"
	"testing"
	"time"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/integrity"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query/compile"
	"github.com/element-of-surprise/iceflow/service/tableio"
	"github.com/gostdlib/base/values/sizes"
	"github.com/gostdlib/db/sqldb"
)

// TestSchemaBindings checks registered schema edits through real flat Parquet reads, native DuckDB
// field-ID projections and reverse typed-row comparison, then prepares only after the delayed receipt arrives.
// A metadata preview readable by PyIceberg cannot earn a receipt if the native input includes infinity.
func TestSchemaBindings(t *testing.T) {
	t.Parallel()
	for _, projection := range []string{"", "promote-float", "promote-infinity", "promote-decimal", "add-on-decimal", "rename-fixed", "drop", "drop-fixed", "reorder", "reorder-decimal", "swap", "rename-order", "around-order", "back-order", "rename-order-fixed"} {
		runSchemaPrepared(t, restoreOne, projection)
	}
}

// TestSchemaPointer resolves interrupted single and ordered schema edits. A newly admitted read must report
// the exact winning metadata, stable IDs, projected row shape and values, including typed decimal or fixed
// binary NULLs only when the corresponding ADD won, and the original row multiplicities when a DROP won.
// Reordering an already widened decimal changes its position only when installed, without changing either file's rows.
func TestSchemaPointer(t *testing.T) {
	t.Parallel()
	for _, mode := range []restoreFixtureMode{restoreInstalled, restoreDropped, restoreFenced} {
		runSchemaPrepared(t, mode, "")
		runSchemaPrepared(t, mode, "add-decimal")
		runSchemaPrepared(t, mode, "add-fixed")
		runSchemaPrepared(t, mode, "promote-float")
		runSchemaPrepared(t, mode, "promote-decimal")
		runSchemaPrepared(t, mode, "rename-fixed")
		runSchemaPrepared(t, mode, "drop")
		runSchemaPrepared(t, mode, "drop-fixed")
		runSchemaPrepared(t, mode, "rename-order-fixed")
		runSchemaPrepared(t, mode, "reorder")
		runSchemaPrepared(t, mode, "reorder-decimal")
		runSchemaPrepared(t, mode, "swap")
		runSchemaPrepared(t, mode, "rename-order")
		runSchemaPrepared(t, mode, "around-order")
		runSchemaPrepared(t, mode, "back-order")
	}
}

// runSchemaPrepared supplies native compute, checks the receipt and optionally exercises an interrupted pointer.
func runSchemaPrepared(t *testing.T, mode restoreFixtureMode, projection string) {
	t.Helper()
	db, err := sqldb.Open("duckdb", "?threads=1&enable_external_access=false&memory_limit=32MiB&max_temp_directory_size=0B",
		sqldb.NewDialect(sqldb.QuestionMark, sqldb.DoubleQuoteIdent))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	compiler, err := compile.New(t.Context(), compile.Limits{Nodes: 32, Depth: 4})
	if err != nil {
		t.Fatal(err)
	}
	compute := integrity.SchemaCompute{Database: db, Compiler: compiler, Bytes: sizes.MiB}
	var pp model.PreparedProposal
	var finish schemaPointerCheck
	if mode >= restoreInstalled {
		finish = func(ctx context.Context, e *ggEnv, x *pcTx, child model.ObjectRef) {
			ptr := x.resolvePointerFault(ctx, pp, mode)
			cold := attachTableResolver(t, e)
			view, err := cold.s.Current(ctx)
			if err != nil || view.Pointer != ptr || view.Snapshot.GetTables().Len() != 1 {
				t.Fatalf("unexpected cold schema head: %v", err)
			}
			pin := catalog.PinArgs{Credential: e.access.credential(x.principal), Deadline: e.fb.clock.Now().Add(time.Minute)}
			reader := nativePreviewArgs(t, e, pin, "schema-after-pointer")
			for name, tb := range view.Snapshot.GetTables().All() {
				want, typ := child, pb.PrimitiveType_PRIMITIVE_TYPE_INT64
				base, ok := x.pinned.View.Snapshot.GetTables().Get(name)
				if !ok || tb.GetID() != base.GetID() {
					t.Fatal("schema publication changed the table identity")
				}
				if mode != restoreInstalled {
					want, typ = base.GetMetadata(), pb.PrimitiveType_PRIMITIVE_TYPE_INT32
				} else if projection == "add-decimal" || projection == "add-fixed" {
					typ = pb.PrimitiveType_PRIMITIVE_TYPE_INT32
				}
				ref := tb.GetMetadata()
				if ref.Location != want.Location || ref.Digest != want.Digest {
					t.Fatal("cold store selected wrong schema metadata")
				}
				rows, err := reader.Tables.ReadFlatTable(ctx, cold.s, tableio.MetadataRead{Table: tb, Snapshot: ptr.SnapshotID,
					Record: model.NewObjectKey(ptr.Snapshot.Location, ptr.Snapshot.Digest), Credential: pin.Credential, Deadline: pin.Deadline, CloseTimeout: time.Second})
				if err != nil {
					t.Fatal(err)
				}
				fields := rows.Schema.Wire().Fields
				if projection == "promote-float" {
					checkColdFloat(t, rows, mode == restoreInstalled)
					continue
				}
				if projection == "promote-decimal" {
					checkColdDecimal(t, rows, mode == restoreInstalled)
					continue
				}
				if projection == "reorder-decimal" {
					checkColdDecimalOrder(t, rows, mode == restoreInstalled)
					continue
				}
				if projection == "rename-fixed" {
					checkColdFixedRename(t, rows, mode == restoreInstalled)
					continue
				}
				if projection == "drop-fixed" || projection == "rename-order-fixed" {
					checkColdFixedProjection(t, rows, projection, mode == restoreInstalled)
					continue
				}
				if projection != "" && projection != "add-decimal" && projection != "add-fixed" {
					values := rows.Batch.Wire().Rows
					if len(values) != 1 {
						t.Fatalf("cold %s read lost its row", projection)
					}

					if mode == restoreInstalled && projection == "drop" {
						if len(fields) != 1 || fields[0].Id != 2 || fields[0].Name != "marker" ||
							len(values[0].Values) != 1 || values[0].Values[0].GetInteger() != 91 {
							t.Fatal("installed DROP did not preserve exactly the surviving column")
						}
					} else if mode == restoreInstalled && (projection == "swap" || projection == "back-order") {
						first, second := "marker", "renamed"
						if projection == "back-order" {
							first, second = "renamed", "second"
						}
						if len(fields) != 2 || fields[0].Id != 1 || fields[0].Name != first ||
							fields[1].Id != 2 || fields[1].Name != second || len(values[0].Values) != 2 ||
							values[0].Values[0].GetInteger() != 2 || values[0].Values[1].GetInteger() != 91 {
							t.Fatal("installed overlay changed values or misplaced final names")
						}
					} else if mode == restoreInstalled {
						name, marker := "renamed", "marker"
						if projection == "rename-order" || projection == "around-order" {
							name = "customer"
						}
						if projection == "around-order" {
							marker = "renamed"
						}
						if len(fields) != 2 || fields[0].Id != 2 || fields[0].Name != marker ||
							fields[1].Id != 1 || fields[1].Name != name || len(values[0].Values) != 2 ||
							values[0].Values[0].GetInteger() != 91 || values[0].Values[1].GetInteger() != 2 {
							t.Fatal("installed REORDER did not move values with stable field IDs")
						}
					} else if len(fields) != 2 || fields[0].Id != 1 || fields[0].Name != "renamed" ||
						fields[1].Id != 2 || fields[1].Name != "marker" || len(values[0].Values) != 2 ||
						values[0].Values[0].GetInteger() != 2 || values[0].Values[1].GetInteger() != 91 {
						t.Fatalf("uninstalled %s changed the cold schema or row", projection)
					}
					continue
				}
				width := 1
				if (projection == "add-decimal" || projection == "add-fixed") && mode == restoreInstalled {
					width = 2
					if len(fields) != width || fields[1].Id != 20 || fields[1].Name != "note" || fields[1].Required {
						t.Fatal("installed ADD lost its field identity or nullability")
					}
					typ := fields[1].Type
					if projection == "add-decimal" && (typ.GetDecimal().GetPrecision() != 38 || typ.GetDecimal().GetScale() != 7) ||
						projection == "add-fixed" && typ.GetFixedBytes() != 17 {
						t.Fatalf("installed %s lost its declared type: %v", projection, typ)
					}
				}
				if len(fields) != width || fields[0].Id != 1 || fields[0].Name != "id" || fields[0].Type.GetPrimitive() != typ || rows.Batch.NumRows() != 2 {
					t.Fatal("cold schema, stable ID or row count differs from the resolved outcome")
				}
				values := map[int64]int{}
				for _, row := range rows.Batch.Wire().Rows {
					if len(row.Values) != width || row.Values[0].GetType().GetPrimitive() != typ || row.Values[0].GetNull() != nil {
						t.Fatal("cold schema does not match decoded cell")
					}
					if width == 2 && (row.Values[1].GetNull() == nil || !row.Values[1].GetType().EqualVT(fields[1].Type)) {
						t.Fatal("old data file did not project a NULL of the added type")
					}
					values[row.Values[0].GetInteger()]++
				}
				if values[math.MinInt32] != 1 || values[math.MaxInt32] != 1 {
					t.Fatal("resolved schema lost signed values")
				}
			}
		}
	}
	runSchemaEdit(t, projection, func(ctx context.Context, x *pcTx, b *integrity.SchemaBuild, read integrity.SchemaPreviewArgs, _ int) (*integrity.SchemaCandidate, error) {
		v, err := b.Validate(ctx, read, compute, sizes.MiB)
		if err != nil {
			if v != nil {
				t.Fatal("failed schema validation returned a receipt owner")
			}
			return nil, err
		}
		c := v.Candidate
		var record storage.ValidationRecord
		if err := record.UnmarshalVT(v.Receipt); err != nil {
			t.Fatal(err)
		}
		if record.Mode != storage.ValidationMode_VALIDATION_MODE_DATA || record.State != storage.ValidationState_VALIDATION_STATE_VALID ||
			record.TransactionId != string(x.id.Transaction) || record.AttemptId != uint64(x.n()) || record.RequestDigest != hex.EncodeToString(x.id.Digest[:]) ||
			!record.Base.EqualVT(c.Base) || len(record.ValidatedTables) != 1 || !record.ValidatedTables[0].Before.EqualVT(c.Before.Table) ||
			!record.ValidatedTables[0].After.EqualVT(c.After.Table) || len(record.EffectiveReads) != 1 || len(record.EffectiveWrites) != 1 ||
			!record.EffectiveReads[0].EqualVT(record.EffectiveWrites[0]) || record.EffectiveWrites[0].TableUuid != c.Before.Table.TableUuid {
			t.Fatal("schema receipt does not bind the durable command, base, participant and both table images")
		}
		saved := *c
		saved.InventoryBytes = bytes.Clone(c.InventoryBytes)
		probe := prepareProbe{receiptProbe{c.Inventory, c.InventoryBytes, v.Receipt, v.ConfirmStored}, v.PrepareStored, func() {
			v.Receipt[0] ^= 1
			c.InventoryBytes[0] ^= 1
			c.State = catalog.CatalogState{}
			v.Candidate = nil
		}}
		pp = x.prepareDelayed(ctx, read.Credential, probe)
		return &saved, nil
	}, finish)
}

// checkColdDecimal requires the winning precision and unchanged unscaled values on a newly admitted read.
func checkColdDecimal(t *testing.T, data tableio.FlatTable, installed bool) {
	t.Helper()
	precision := uint32(9)
	if installed {
		precision = 38
	}
	fields := data.Schema.Wire().Fields
	if len(fields) != 1 || fields[0].Id != 1 || fields[0].Name != "id" ||
		fields[0].Type.GetDecimal().GetPrecision() != precision || fields[0].Type.GetDecimal().GetScale() != 4 {
		t.Fatal("cold decimal promotion has wrong field identity, precision or scale")
	}
	values := map[string]int{"-999999999": 1, "0": 1, "999999999": 1}
	nulls := 0
	for _, row := range data.Batch.Wire().Rows {
		if len(row.Values) != 1 || !row.Values[0].Type.EqualVT(fields[0].Type) {
			t.Fatal("cold decimal promotion has wrong cell type")
		}
		cell := row.Values[0]
		if cell.GetNull() != nil {
			nulls++
		} else if values[cell.GetDecimal()] != 1 {
			t.Fatal("cold decimal promotion changed or repeated an unscaled value")
		} else {
			delete(values, cell.GetDecimal())
		}
	}
	if nulls != 1 || len(values) != 0 {
		t.Fatal("cold decimal promotion lost an unscaled value or its NULL")
	}
}

// checkColdDecimalOrder checks the winning column order and exact ID/coefficient pairs across the narrow and wide files.
func checkColdDecimalOrder(t *testing.T, data tableio.FlatTable, installed bool) {
	t.Helper()
	id, amount := 0, 1
	if installed {
		id, amount = amount, id
	}
	fields := data.Schema.Wire().Fields
	if len(fields) != 2 || fields[id].Id != 1 || fields[id].Name != "id" || fields[id].Type.GetPrimitive() != pb.PrimitiveType_PRIMITIVE_TYPE_INT64 ||
		fields[amount].Id != 2 || fields[amount].Name != "amount" || fields[amount].Required ||
		fields[amount].Type.GetDecimal().GetPrecision() != 38 || fields[amount].Type.GetDecimal().GetScale() != 4 {
		t.Fatal("cold decimal reorder selected the wrong schema")
	}
	want := map[int64]string{1: "-10001", 2: "", 3: "-99999999999999999999999999999999999999", 4: "123400"}
	for _, row := range data.Batch.Wire().Rows {
		if len(row.Values) != 2 || !row.Values[id].GetType().EqualVT(fields[id].Type) || !row.Values[amount].GetType().EqualVT(fields[amount].Type) {
			t.Fatal("cold decimal reorder changed the row shape or cell types")
		}
		key, cell := row.Values[id].GetInteger(), row.Values[amount]
		n, ok := want[key]
		if !ok || (cell.GetNull() != nil) != (n == "") || cell.GetDecimal() != n {
			t.Fatalf("cold decimal reorder returned unexpected row %d: %v", key, cell)
		}
		delete(want, key)
	}
	if len(want) != 0 {
		t.Fatal("cold decimal reorder lost rows", want)
	}
}

// checkColdFixedProjection requires the original row bag projected onto the winning DROP or rename/reorder schema.
func checkColdFixedProjection(t *testing.T, data tableio.FlatTable, edit string, installed bool) {
	t.Helper()
	fields := data.Schema.Wire().Fields
	payload, id, width, name := 1, 0, 2, "old_payload"
	if installed {
		payload = 0
		if edit == "drop-fixed" {
			id, width = -1, 1
		} else {
			id, name = 1, "payload"
		}
	}
	if len(fields) != width || fields[payload].Id != 2 || fields[payload].Name != name ||
		fields[payload].Type.GetFixedBytes() != 16 || fields[payload].Required {
		t.Fatal(edit, "cold read lost or changed the fixed field")
	}
	if id >= 0 && (fields[id].Id != 1 || fields[id].Name != "id" || fields[id].Type.GetPrimitive() != pb.PrimitiveType_PRIMITIVE_TYPE_INT64) {
		t.Fatal(edit, "cold read changed the original ID column")
	}
	type key struct {
		id   int64
		data string
		null bool
	}
	want := make(map[key]int)
	for i, b := range [][]byte{nil, make([]byte, 16), make([]byte, 16), []byte("\xff\x00abcdefghijklmn")} {
		k := key{data: string(b), null: b == nil}
		if id >= 0 {
			k.id = int64(i + 1)
		}
		want[k]++
	}
	for _, row := range data.Batch.Wire().Rows {
		if len(row.Values) != len(fields) || !row.Values[payload].GetType().EqualVT(fields[payload].Type) {
			t.Fatal(edit, "cold read changed the row shape or payload type")
		}
		cell := row.Values[payload]
		k := key{data: string(cell.GetBinary()), null: cell.GetNull() != nil}
		if id >= 0 {
			k.id = row.Values[id].GetInteger()
		}
		if want[k] == 0 {
			t.Fatal(edit, "cold read returned an unexpected row or multiplicity")
		}
		want[k]--
	}
	if data.Batch.NumRows() != 4 {
		t.Fatal(edit, "cold read did not preserve all four rows")
	}
}

// checkColdFixedRename requires the winning name and unchanged fixed values paired with their original row IDs.
func checkColdFixedRename(t *testing.T, data tableio.FlatTable, installed bool) {
	t.Helper()
	name := "payload"
	if installed {
		name = "customer_key"
	}
	fields := data.Schema.Wire().Fields
	if len(fields) != 2 || fields[0].Id != 1 || fields[0].Name != "id" || fields[1].Id != 2 ||
		fields[1].Name != name || fields[1].Type.GetFixedBytes() != 16 || fields[1].Required {
		t.Fatal("cold fixed rename changed the schema or selected the wrong name")
	}
	want := map[int64][]byte{1: []byte("\xff\x00abcdefghijklmn"), 2: make([]byte, 16), 3: nil}
	for _, row := range data.Batch.Wire().Rows {
		if len(row.Values) != 2 || !row.Values[1].GetType().EqualVT(fields[1].Type) {
			t.Fatal("cold fixed rename changed the row shape or cell type")
		}
		id, cell := row.Values[0].GetInteger(), row.Values[1]
		b, ok := want[id]
		if !ok || (cell.GetNull() != nil) != (b == nil) || !bytes.Equal(cell.GetBinary(), b) {
			t.Fatalf("cold fixed rename changed or repeated row %d", id)
		}
		delete(want, id)
	}
	if len(want) != 0 {
		t.Fatal("cold fixed rename lost a row")
	}
}

// checkColdFloat requires the exact source or widened type and value bits on a fresh read of a resolved pointer.
func checkColdFloat(t *testing.T, data tableio.FlatTable, installed bool) {
	t.Helper()
	want := pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT32
	bits := map[uint64]int{1 << 31: 1, 1: 1, 0x7f7fffff: 1}
	if installed {
		want = pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT64
		bits = map[uint64]int{1 << 63: 1, 0x36a0000000000000: 1, 0x47efffffe0000000: 1}
	}
	fields := data.Schema.Wire().Fields
	if len(fields) != 1 || fields[0].Id != 1 || fields[0].Name != "id" || fields[0].Type.GetPrimitive() != want || data.Batch.NumRows() != 4 {
		t.Fatal("cold promotion read has wrong shape")
	}
	nulls := 0
	for _, row := range data.Batch.Wire().Rows {
		if len(row.Values) != 1 || row.Values[0].Type.GetPrimitive() != want {
			t.Fatal("cold promotion read has wrong cell type")
		}
		cell := row.Values[0]
		if cell.GetNull() != nil {
			nulls++
			continue
		}
		value := uint64(cell.GetFloat32Bits())
		if installed {
			value = cell.GetFloat64Bits()
		}
		if bits[value] != 1 {
			t.Fatalf("unexpected or repeated floating-point bits: %x", value)
		}
		delete(bits, value)
	}
	if nulls != 1 || len(bits) != 0 {
		t.Fatal("cold promotion read lost a value or its NULL")
	}
}
