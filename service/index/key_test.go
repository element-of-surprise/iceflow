package index

import (
	"encoding/binary"
	"encoding/hex"
	"math"
	"slices"
	"strings"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/gostdlib/base/values/sizes"
)

// encodeKey encodes a fixture tuple without lending a buffer so the test can retain the bytes.
func encodeKey(ctx context.Context, schema *storage.KeySchema, cells []*pb.Scalar, size, limit int) ([]byte, bool, error) {
	return encodeInto(ctx, schema, cells, size, limit, nil)
}

// keyType returns the primitive declaration shared by the fixture's schema and typed cell.
func keyType(p pb.PrimitiveType) *pb.DataType {
	return &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: p}}
}

// BenchmarkDecimalKey measures writing a validated decimal tuple into the scratch used for repeated index keys.
func BenchmarkDecimalKey(b *testing.B) {
	typ := &pb.DataType{Kind: &pb.DataType_Decimal{Decimal: &pb.DecimalType{Precision: 38, Scale: 2}}}
	for _, coefficient := range []string{"-128", "-" + strings.Repeat("9", 38)} {
		b.Run(coefficient, func(b *testing.B) {
			cells := []*pb.Scalar{{Type: typ, Value: &pb.Scalar_Decimal{Decimal: coefficient}}}
			dst := make([]byte, 20)
			ctx := b.Context()
			b.ReportAllocs()
			for b.Loop() {
				if _, _, err := encodeMeasured(ctx, cells, 20, dst); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// TestIndexFixedKeyFieldID checks both sides of the user/metadata column boundary on a complete key binding.
func TestIndexFixedKeyFieldID(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		id      int32
		wantErr bool
	}{
		{"Success: last user column", math.MaxInt32 - 200, false},
		{"Error: first metadata column", math.MaxInt32 - 199, true},
	}
	for _, test := range tests {
		schema := &storage.KeySchema{Fields: []*storage.KeyField{{FieldId: test.id, Type: keyType(pb.PrimitiveType_PRIMITIVE_TYPE_INT32)}},
			SemanticsVersion: 1, Collation: storage.KeyCollation_KEY_COLLATION_BINARY, NullPolicy: storage.KeyNullPolicy_KEY_NULL_POLICY_OMIT}
		if _, err := keyBaseSize(t.Context(), schema, 6); (err != nil) != test.wantErr {
			t.Errorf("%s: got %v, wantErr %t", test.name, err, test.wantErr)
		}
	}
}

// TestIndexFixedKeyEmptyRun checks that knowing all counts are zero does not waive validation of a later tuple.
func TestIndexFixedKeyEmptyRun(t *testing.T) {
	t.Parallel()
	typ := keyType(pb.PrimitiveType_PRIMITIVE_TYPE_STRING)
	s := &storage.KeySchema{Fields: []*storage.KeyField{{FieldId: 1, Type: typ}}, SemanticsVersion: 1,
		Collation: storage.KeyCollation_KEY_COLLATION_BINARY, NullPolicy: storage.KeyNullPolicy_KEY_NULL_POLICY_OMIT}
	text := func(v string) []*pb.Scalar { return []*pb.Scalar{{Type: typ, Value: &pb.Scalar_Text{Text: v}}} }
	marker := &pb.Null{}
	marker.ProtoReflect().SetUnknown([]byte{0x78, 1})
	for _, test := range []struct {
		name    string
		last    []*pb.Scalar
		wantErr bool
	}{
		{"Success: present empty string", text(""), false},
		{"Success: omitted NULL", []*pb.Scalar{{Type: typ, Value: &pb.Scalar_Null{Null: &pb.Null{}}}}, false},
		{"Error: NULL has an unknown marker field", []*pb.Scalar{{Type: typ, Value: &pb.Scalar_Null{Null: marker}}}, true},
		{"Error: NULL has no marker", []*pb.Scalar{{Type: typ, Value: &pb.Scalar_Null{}}}, true},
		{"Error: later tuple exceeds encoded byte budget", text("ab"), true},
		{"Error: later tuple has malformed text", text("\xff"), true},
	} {
		got, err := countTuples(t.Context(), s, [][]*pb.Scalar{text("x"), test.last}, 11, nil)
		if (err != nil) != test.wantErr || test.wantErr && got != nil || !test.wantErr && (len(got) != 2 || got[0] != 0 || got[1] != 0) {
			t.Errorf("%s: counts %v, err %v", test.name, got, err)
		}
	}
}

// TestIndexMultiRunProbe checks repeated misses before, between and after keys, hits, and backwards jumps.
func TestIndexMultiRunProbe(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	typ := keyType(pb.PrimitiveType_PRIMITIVE_TYPE_INT64)
	s := &storage.KeySchema{Fields: []*storage.KeyField{{FieldId: 1, Type: typ}}, SemanticsVersion: 1,
		Collation: storage.KeyCollation_KEY_COLLATION_BINARY, NullPolicy: storage.KeyNullPolicy_KEY_NULL_POLICY_OMIT}
	tuple := func(n int64) []*pb.Scalar { return []*pb.Scalar{{Type: typ, Value: &pb.Scalar_Integer{Integer: n}}} }
	const limit = 64
	size, err := keyBaseSize(ctx, s, limit)
	if err != nil {
		t.Fatal(err)
	}
	var verified []keyCount
	for _, n := range []int64{2, 4, 6} {
		key, present, err := encodeKey(ctx, s, tuple(n), size, limit)
		if err != nil || !present {
			t.Fatal("fixture key", err)
		}
		verified = append(verified, keyCount{string(key), uint64(n * 10)})
	}
	p := countProbe{}
	for _, n := range []int64{0, 1, 2, 3, 3, 4, 6, 8, 9, 6, 3, 2, 2, 6, 2, 5, 4, 6, 4, 2, 1, 4} {
		p.tuples = append(p.tuples, tuple(n))
	}
	want := []uint64{0, 0, 20, 0, 0, 40, 60, 0, 0, 60, 0, 20, 20, 60, 20, 0, 40, 60, 40, 20, 0, 40}
	if err := p.fromCounts(ctx, s, limit, verified); err != nil || !slices.Equal(p.counts, want) {
		t.Fatalf("counts %v, err %v; want %v", p.counts, err, want)
	}
}

// TestIndexMultiRunProbeOrders compares the cursor's answers with a row scan for every four-request sequence
// over six input values and every subset of three populated keys. Negative INT64s sort after positive values
// in the equality codec; SQL NULLs are omitted. It exercises the lookup, not the provenance of verified counts.
func TestIndexMultiRunProbeOrders(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	typ := keyType(pb.PrimitiveType_PRIMITIVE_TYPE_INT64)
	s := &storage.KeySchema{Fields: []*storage.KeyField{{FieldId: 1, Type: typ}}, SemanticsVersion: 1,
		Collation: storage.KeyCollation_KEY_COLLATION_BINARY, NullPolicy: storage.KeyNullPolicy_KEY_NULL_POLICY_OMIT}
	const limit = 64
	size, err := keyBaseSize(ctx, s, limit)
	if err != nil {
		t.Fatal(err)
	}
	// The first three keys are in encoded order; 1 falls in a gap, and -1 sorts after the final key.
	values := []int64{0, 2, -2, 1, -1}
	var probes [][]*pb.Scalar
	for _, n := range values {
		probes = append(probes, []*pb.Scalar{{Type: typ, Value: &pb.Scalar_Integer{Integer: n}}})
	}
	probes = append(probes, []*pb.Scalar{{Type: typ, Value: &pb.Scalar_Null{Null: &pb.Null{}}}})
	for mask := range 8 {
		var rows []int64
		var verified []keyCount
		for i, n := range values[:3] {
			if mask&(1<<i) != 0 {
				key, present, err := encodeKey(ctx, s, probes[i], size, limit)
				if !present || err != nil {
					t.Fatalf("fixture key %d: %v", n, err)
				}
				for range i + 1 {
					rows = append(rows, n)
				}
				verified = append(verified, keyCount{string(key), uint64(i + 1)})
			}
		}
		for seq := range 6 * 6 * 6 * 6 {
			p := countProbe{tuples: make([][]*pb.Scalar, 4)}
			var want [4]uint64
			v := seq
			for j := range want {
				k := v % len(probes)
				v /= len(probes)
				p.tuples[j] = probes[k]
				for _, n := range rows {
					if k < len(values) && values[k] == n {
						want[j]++
					}
				}
			}
			if err := p.fromCounts(ctx, s, limit, verified); err != nil || !slices.Equal(p.counts, want[:]) {
				t.Fatalf("inventory %03b sequence %d: got %v, want %v, err %v", mask, seq, p.counts, want, err)
			}
		}
	}
}

// BenchmarkOrderedMultiRunProbe measures only the lookup of 4096 requested keys in already verified scan counts.
// The input includes all keys once in ascending order. It excludes scanning, SSTable reconstruction and storage I/O.
func BenchmarkOrderedMultiRunProbe(b *testing.B) {
	for _, kind := range []pb.PrimitiveType{pb.PrimitiveType_PRIMITIVE_TYPE_INT64, pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMP, pb.PrimitiveType_PRIMITIVE_TYPE_UUID} {
		b.Run(kind.String(), func(b *testing.B) { benchmarkOrderedProbe(b, keyType(kind), 1, false, false) })
	}
	b.Run("fixed16", func(b *testing.B) {
		benchmarkOrderedProbe(b, &pb.DataType{Kind: &pb.DataType_FixedBytes{FixedBytes: 16}}, 1, false, false)
	})
}

// BenchmarkRepeatedMultiRunProbe measures batches of duplicate INT64 probes against the same verified inventory.
func BenchmarkRepeatedMultiRunProbe(b *testing.B) {
	benchmarkOrderedProbe(b, keyType(pb.PrimitiveType_PRIMITIVE_TYPE_INT64), 8, false, false)
}

// BenchmarkGapMultiRunProbe measures alternating hits and misses, with eight requests per input key.
func BenchmarkGapMultiRunProbe(b *testing.B) {
	benchmarkOrderedProbe(b, keyType(pb.PrimitiveType_PRIMITIVE_TYPE_INT64), 8, true, false)
}

// BenchmarkDescendingMultiRunProbe requests every verified INT64 key exactly once in decreasing order.
func BenchmarkDescendingMultiRunProbe(b *testing.B) {
	benchmarkOrderedProbe(b, keyType(pb.PrimitiveType_PRIMITIVE_TYPE_INT64), 1, false, true)
}

// benchmarkOrderedProbe repeats each request copies times, optionally leaving gaps or reversing request order.
func benchmarkOrderedProbe(b *testing.B, typ *pb.DataType, copies int, gaps, reverse bool) {
	ctx := b.Context()
	kind := typ.GetPrimitive()
	s := &storage.KeySchema{Fields: []*storage.KeyField{{FieldId: 1, Type: typ}}, SemanticsVersion: 1,
		Collation: storage.KeyCollation_KEY_COLLATION_BINARY, NullPolicy: storage.KeyNullPolicy_KEY_NULL_POLICY_OMIT}
	const limit = 64
	size, err := keyBaseSize(ctx, s, limit)
	if err != nil {
		b.Fatal(err)
	}
	verified := make([]keyCount, 4096)
	p := countProbe{tuples: make([][]*pb.Scalar, len(verified))}
	for i := range verified {
		v := &pb.Scalar{Type: typ, Value: &pb.Scalar_Integer{Integer: int64(i)}}
		if kind == pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMP {
			v.Value = &pb.Scalar_Temporal{Temporal: int64(i)}
		} else if kind == pb.PrimitiveType_PRIMITIVE_TYPE_UUID || typ.GetFixedBytes() == 16 {
			var id [16]byte
			binary.BigEndian.PutUint64(id[8:], uint64(i))
			v.Value = &pb.Scalar_Uuid{Uuid: id[:]}
			if typ.GetFixedBytes() == 16 {
				v.Value = &pb.Scalar_Binary{Binary: id[:]}
			}
		}
		p.tuples[i] = []*pb.Scalar{v}
		key, present, err := encodeKey(ctx, s, p.tuples[i], size, limit)
		if err != nil || !present {
			b.Fatal("setup key", err)
		}
		verified[i] = keyCount{string(key), uint64(i + 1)}
		if i > 0 && verified[i-1].key >= verified[i].key {
			b.Fatal("unordered fixture")
		}
	}
	for i := len(p.tuples) - 1; i >= 0; i-- {
		p.tuples[i] = p.tuples[i/copies]
	}
	if gaps {
		for i := range len(verified) / 2 {
			verified[i] = verified[2*i]
		}
		verified = verified[:len(verified)/2]
	}
	last := len(p.tuples) - 1
	want := uint64(last/copies + 1)
	if gaps && last/copies%2 != 0 {
		want = 0
	}
	if reverse {
		slices.Reverse(p.tuples)
		want = 1
	}
	b.ReportAllocs()
	for b.Loop() {
		if err := p.fromCounts(ctx, s, limit, verified); err != nil || p.counts[last] != want {
			b.Fatal("ordered lookup", err)
		}
	}
}

// BenchmarkEmptyRunProbe measures a batch of probes borrowing the same large text; each result still needs validation.
func BenchmarkEmptyRunProbe(b *testing.B) {
	typ := keyType(pb.PrimitiveType_PRIMITIVE_TYPE_STRING)
	s := &storage.KeySchema{Fields: []*storage.KeyField{{FieldId: 1, Type: typ}}, SemanticsVersion: 1,
		Collation: storage.KeyCollation_KEY_COLLATION_BINARY, NullPolicy: storage.KeyNullPolicy_KEY_NULL_POLICY_OMIT}
	const n = 64 * sizes.KiB
	cell := &pb.Scalar{Type: typ, Value: &pb.Scalar_Text{Text: strings.Repeat("x", n)}}
	tuples := make([][]*pb.Scalar, 64)
	for i := range tuples {
		tuples[i] = []*pb.Scalar{cell}
	}
	b.ReportAllocs()
	for b.Loop() {
		if _, err := countTuples(b.Context(), s, tuples, n+10, nil); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkPopulatedRunProbe measures a batch of large hits, same-size misses, short hits and omitted NULLs
// against a real local SSTable. Each returned count must match its original tuple position.
func BenchmarkPopulatedRunProbe(b *testing.B) {
	ctx := b.Context()
	typ := keyType(pb.PrimitiveType_PRIMITIVE_TYPE_STRING)
	s := &storage.KeySchema{Fields: []*storage.KeyField{{FieldId: 1, Type: typ}}, SemanticsVersion: 1,
		Collation: storage.KeyCollation_KEY_COLLATION_BINARY, NullPolicy: storage.KeyNullPolicy_KEY_NULL_POLICY_OMIT}
	text := func(v string) []*pb.Scalar { return []*pb.Scalar{{Type: typ, Value: &pb.Scalar_Text{Text: v}}} }
	const width = 64 * sizes.KiB
	short, hit, miss := text("x"), text(strings.Repeat("x", width)), text(strings.Repeat("y", width))
	null := []*pb.Scalar{{Type: typ, Value: &pb.Scalar_Null{Null: &pb.Null{}}}}
	base, err := keyBaseSize(ctx, s, width+10)
	if err != nil {
		b.Fatal(err)
	}
	var entries []keyCount
	for i, tuple := range [][]*pb.Scalar{short, hit} {
		key, present, err := encodeKey(ctx, s, tuple, base, width+10)
		if err != nil || !present {
			b.Fatal("setup key", err)
		}
		entries = append(entries, keyCount{string(key), uint64(i + 1)})
	}
	run := make([]byte, 4*width)
	n, err := writeCountRun(ctx, run, entries)
	if err != nil {
		b.Fatal(err)
	}
	var tuples [][]*pb.Scalar
	var want []uint64
	for range 16 {
		tuples = append(tuples, hit, null, short, miss)
		want = append(want, 2, 0, 1, 0)
	}
	b.ReportAllocs()
	for b.Loop() {
		got, err := countTuples(ctx, s, tuples, width+10, run[:n])
		if err != nil || !slices.Equal(got, want) {
			b.Fatalf("counts %v, err %v", got, err)
		}
	}
}

// TestIndexFixedKey fixes byte widths and tuple boundaries, and makes NULL omission distinct from failure.
func TestIndexFixedKey(t *testing.T) {
	t.Parallel()
	i32, i64, bit := keyType(pb.PrimitiveType_PRIMITIVE_TYPE_INT32), keyType(pb.PrimitiveType_PRIMITIVE_TYPE_INT64), keyType(pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN)
	num := func(typ *pb.DataType, v int64) *pb.Scalar {
		return &pb.Scalar{Type: typ, Value: &pb.Scalar_Integer{Integer: v}}
	}
	null := &pb.Scalar{Type: i32, Value: &pb.Scalar_Null{Null: &pb.Null{}}}
	truth := &pb.Scalar{Type: bit, Value: &pb.Scalar_Boolean{Boolean: true}}
	str, bin := keyType(pb.PrimitiveType_PRIMITIVE_TYPE_STRING), keyType(pb.PrimitiveType_PRIMITIVE_TYPE_BINARY)
	fixed := &pb.DataType{Kind: &pb.DataType_FixedBytes{FixedBytes: 2}}
	fixedValue := func(b ...byte) *pb.Scalar { return &pb.Scalar{Type: fixed, Value: &pb.Scalar_Binary{Binary: b}} }
	text := func(s string) *pb.Scalar { return &pb.Scalar{Type: str, Value: &pb.Scalar_Text{Text: s}} }
	raw := func(b ...byte) *pb.Scalar { return &pb.Scalar{Type: bin, Value: &pb.Scalar_Binary{Binary: b}} }
	date, clock := keyType(pb.PrimitiveType_PRIMITIVE_TYPE_DATE), keyType(pb.PrimitiveType_PRIMITIVE_TYPE_TIME)
	stamp, instant := keyType(pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMP), keyType(pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMPTZ)
	id := keyType(pb.PrimitiveType_PRIMITIVE_TYPE_UUID)
	temporal := func(typ *pb.DataType, v int64) *pb.Scalar {
		return &pb.Scalar{Type: typ, Value: &pb.Scalar_Temporal{Temporal: v}}
	}
	uuid := func(n int) *pb.Scalar { return &pb.Scalar{Type: id, Value: &pb.Scalar_Uuid{Uuid: make([]byte, n)}} }
	decimal := func(p, s uint32) *pb.DataType {
		return &pb.DataType{Kind: &pb.DataType_Decimal{Decimal: &pb.DecimalType{Precision: p, Scale: s}}}
	}
	d2, d3 := decimal(38, 2), decimal(38, 3)
	dec := func(typ *pb.DataType, v string) *pb.Scalar {
		return &pb.Scalar{Type: typ, Value: &pb.Scalar_Decimal{Decimal: v}}
	}
	reject, omit := storage.KeyNullPolicy_KEY_NULL_POLICY_REJECT, storage.KeyNullPolicy_KEY_NULL_POLICY_OMIT
	tests := []struct {
		name     string
		types    []*pb.DataType
		values   []*pb.Scalar
		nulls    storage.KeyNullPolicy
		required bool
		limit    int
		want     string
		wantErr  bool
	}{
		{"Success: minimum int32 at the exact limit", []*pb.DataType{i32}, []*pb.Scalar{num(i32, math.MinInt32)}, reject, true, 6, "010280000000", false},
		{"Success: negative one uses the declared int64 width", []*pb.DataType{i64}, []*pb.Scalar{num(i64, -1)}, reject, true, 10, "0103ffffffffffffffff", false},
		{"Success: ordered composite preserves widths", []*pb.DataType{bit, i32}, []*pb.Scalar{truth, num(i32, -1)}, omit, false, 8, "01010102ffffffff", false},
		{"Success: reversed components are distinct", []*pb.DataType{i32, bit}, []*pb.Scalar{num(i32, -1), truth}, omit, false, 8, "0102ffffffff0101", false},
		{"Success: nullable composite has no on-disk key", []*pb.DataType{i32, bit}, []*pb.Scalar{null, truth}, omit, false, 8, "", false},
		{"Error: omitted component cannot hide a type mismatch", []*pb.DataType{i32, i32}, []*pb.Scalar{null, truth}, omit, false, 11, "", true},
		{"Error: no loss of high bits", []*pb.DataType{i32}, []*pb.Scalar{num(i32, math.MaxInt32+1)}, reject, true, 6, "", true},
		{"Error: no implicit cross-width probe", []*pb.DataType{i64}, []*pb.Scalar{num(i32, 1)}, reject, true, 10, "", true},
		{"Error: primary NULL cannot become absence", []*pb.DataType{i32}, []*pb.Scalar{null}, reject, false, 6, "", true},
		{"Error: physical requiredness survives omit policy", []*pb.DataType{i32}, []*pb.Scalar{null}, omit, true, 6, "", true},
		{"Error: one byte short", []*pb.DataType{i32}, []*pb.Scalar{num(i32, 0)}, reject, true, 5, "", true},
		{"Success: signed pre-epoch day", []*pb.DataType{date}, []*pb.Scalar{temporal(date, -1)}, reject, true, 6, "0106ffffffff", false},
		{"Success: first microsecond", []*pb.DataType{clock}, []*pb.Scalar{temporal(clock, 1)}, reject, true, 10, "01070000000000000001", false},
		{"Success: wall-clock instant before epoch", []*pb.DataType{stamp}, []*pb.Scalar{temporal(stamp, -1)}, reject, true, 10, "0108ffffffffffffffff", false},
		{"Success: UTC instant uses a distinct tag", []*pb.DataType{instant}, []*pb.Scalar{temporal(instant, -1)}, reject, true, 10, "0109ffffffffffffffff", false},
		{"Success: all-zero UUID is not NULL", []*pb.DataType{id}, []*pb.Scalar{uuid(16)}, reject, true, 18, "010b00000000000000000000000000000000", false},
		{"Error: out-of-range day", []*pb.DataType{date}, []*pb.Scalar{temporal(date, math.MaxInt32+1)}, reject, true, 6, "", true},
		{"Error: clock cannot reach next midnight", []*pb.DataType{clock}, []*pb.Scalar{temporal(clock, 86_400_000_000)}, reject, true, 10, "", true},
		{"Error: short UUID cannot alias another component", []*pb.DataType{id}, []*pb.Scalar{uuid(15)}, reject, true, 18, "", true},
		{"Success: negative decimal uses signed unscaled bits", []*pb.DataType{d2}, []*pb.Scalar{dec(d2, "-128")}, reject, true, 20, "01802602ffffffffffffffffffffffffffffff80", false},
		{"Success: 38-digit maximum", []*pb.DataType{d2}, []*pb.Scalar{dec(d2, strings.Repeat("9", 38))}, reject, true, 20, "018026024b3b4ca85a86c47a098a223fffffffff", false},
		{"Success: 38-digit negative limit", []*pb.DataType{d2}, []*pb.Scalar{dec(d2, "-"+strings.Repeat("9", 38))}, reject, true, 20, "01802602b4c4b357a5793b85f675ddc000000001", false},
		{"Success: negative coefficient with zero low word", []*pb.DataType{d2}, []*pb.Scalar{dec(d2, "-18446744073709551616")}, reject, true, 20, "01802602ffffffffffffffff0000000000000000", false},
		{"Success: positive decimal retains scale", []*pb.DataType{d3}, []*pb.Scalar{dec(d3, "128")}, reject, true, 20, "0180260300000000000000000000000000000080", false},
		{"Error: no implicit decimal rescaling", []*pb.DataType{d2}, []*pb.Scalar{dec(d3, "1")}, reject, true, 20, "", true},
		{"Error: no noncanonical negative zero", []*pb.DataType{d2}, []*pb.Scalar{dec(d2, "-0")}, reject, true, 20, "", true},
		{"Success: binary isn't UTF-8 text", []*pb.DataType{bin}, []*pb.Scalar{raw(0xff, 0)}, reject, true, 12, "010c0000000000000002ff00", false},
		{"Success: empty string isn't NULL", []*pb.DataType{str}, []*pb.Scalar{text("")}, omit, false, 10, "010a0000000000000000", false},
		{"Error: UTF-8 lengths count bytes not runes", []*pb.DataType{str}, []*pb.Scalar{text("\u00e9")}, reject, true, 11, "", true},
		{"Error: invalid UTF-8", []*pb.DataType{str}, []*pb.Scalar{text("\xff")}, reject, true, 11, "", true},
		{"Error: omitted tuple still bounds binary component", []*pb.DataType{i32, bin}, []*pb.Scalar{null, raw(1, 2)}, omit, false, 16, "", true},
		{"Success: fixed binary binds declared width", []*pb.DataType{fixed}, []*pb.Scalar{fixedValue(0xff, 0)}, reject, true, 8, "018100000002ff00", false},
		{"Error: no padding a short fixed value", []*pb.DataType{fixed}, []*pb.Scalar{fixedValue(0xff)}, reject, true, 8, "", true},
		{"Error: binary cannot be probed as fixed", []*pb.DataType{fixed}, []*pb.Scalar{raw(0xff, 0)}, reject, true, 8, "", true},
		{"Error: absent fixed type wrapper", []*pb.DataType{{Kind: (*pb.DataType_FixedBytes)(nil)}}, []*pb.Scalar{fixedValue(1, 2)}, reject, true, 8, "", true},
		{"Error: absent cell primitive wrapper", []*pb.DataType{i32}, []*pb.Scalar{num(&pb.DataType{Kind: (*pb.DataType_Primitive)(nil)}, 1)}, reject, true, 6, "", true},
		{"Error: absent text wrapper", []*pb.DataType{str}, []*pb.Scalar{{Type: str, Value: (*pb.Scalar_Text)(nil)}}, omit, false, 10, "", true},
		{"Error: absent binary wrapper", []*pb.DataType{bin}, []*pb.Scalar{{Type: bin, Value: (*pb.Scalar_Binary)(nil)}}, omit, false, 10, "", true},
	}
	for _, test := range tests {
		schema := &storage.KeySchema{NullPolicy: test.nulls, Collation: storage.KeyCollation_KEY_COLLATION_BINARY, SemanticsVersion: 1}
		for i, typ := range test.types {
			schema.Fields = append(schema.Fields, &storage.KeyField{FieldId: int32(i + 1), Type: typ, Required: test.required})
		}
		var got []byte
		var present bool
		size, err := keyBaseSize(t.Context(), schema, test.limit)
		if err == nil {
			got, present, err = encodeKey(t.Context(), schema, test.values, size, test.limit)
		}
		if (err != nil) != test.wantErr || present != (test.want != "") || hex.EncodeToString(got) != test.want || !present && got != nil {
			t.Errorf("%s: got %x (present %t), %v", test.name, got, present, err)
		}
	}
}
