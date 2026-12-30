package index

import (
	"bytes"
	"encoding/binary"
	"maps"
	"slices"
	"strings"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/sizes"
)

// BenchmarkOneSidedChanges measures complete-image replacements where all distinct keys are new or removed.
func BenchmarkOneSidedChanges(b *testing.B) {
	ctx := b.Context()
	typ := keyType(pb.PrimitiveType_PRIMITIVE_TYPE_INT32)
	table, err := model.FreezeSchema(ctx, &pb.Schema{Fields: []*pb.Field{{Id: 1, Name: "n", Type: typ}}})
	if err != nil {
		b.Fatal(err)
	}
	key := &storage.KeySchema{Fields: []*storage.KeyField{{FieldId: 1, Type: typ}}, SemanticsVersion: 1,
		Collation: storage.KeyCollation_KEY_COLLATION_BINARY, NullPolicy: storage.KeyNullPolicy_KEY_NULL_POLICY_OMIT}
	p, err := bindIndexKey(ctx, table, key, 6)
	if err != nil {
		b.Fatal(err)
	}
	rows := make([]*pb.Row, 4096)
	for i := range rows {
		rows[i] = &pb.Row{Values: []*pb.Scalar{{Type: typ, Value: &pb.Scalar_Integer{Integer: int64(i)}}}}
	}
	for _, test := range []struct {
		name          string
		before, after []*pb.Row
		count         uint64
	}{{"insert", nil, rows, 1}, {"remove", rows, nil, 0}} {
		b.Run(test.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				got, err := p.changes(ctx, test.before, test.after, countLimits{len(rows), len(rows)})
				if err != nil || len(got) != len(rows) || got[0].count != test.count || got[len(rows)-1].count != test.count {
					b.Fatalf("unexpected %s counts: length %d, error %v", test.name, len(got), err)
				}
			}
		})
	}
}

// BenchmarkOmittedBinaryCounts measures scanning a composite key with a large binary value and a trailing NULL.
func BenchmarkOmittedBinaryCounts(b *testing.B) {
	ctx := b.Context()
	bin, num := keyType(pb.PrimitiveType_PRIMITIVE_TYPE_BINARY), keyType(pb.PrimitiveType_PRIMITIVE_TYPE_INT32)
	table, err := model.FreezeSchema(ctx, &pb.Schema{Fields: []*pb.Field{{Id: 1, Name: "b", Type: bin}, {Id: 2, Name: "n", Type: num}}})
	if err != nil {
		b.Fatal(err)
	}
	key := &storage.KeySchema{Fields: []*storage.KeyField{{FieldId: 1, Type: bin}, {FieldId: 2, Type: num}}, SemanticsVersion: 1,
		Collation: storage.KeyCollation_KEY_COLLATION_BINARY, NullPolicy: storage.KeyNullPolicy_KEY_NULL_POLICY_OMIT}
	const width = 64 * sizes.KiB
	p, err := bindIndexKey(ctx, table, key, width+15)
	if err != nil {
		b.Fatal(err)
	}
	row := &pb.Row{Values: []*pb.Scalar{{Type: bin, Value: &pb.Scalar_Binary{Binary: make([]byte, width)}},
		{Type: num, Value: &pb.Scalar_Null{Null: &pb.Null{}}}}}
	wire := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "b", Type: bin}, {Label: "n", Type: num}}}}
	for range 32 {
		wire.Rows = append(wire.Rows, row)
	}
	batch, err := model.FreezeBatch(ctx, wire)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		got, err := p.batchCounts(ctx, batch, countLimits{32, 1}, width)
		if err != nil || len(got) != 0 {
			b.Fatal("expected only omitted tuples", err)
		}
	}
}

// BenchmarkDuplicateBatchCounts measures a frozen batch with two differently sized text keys and omitted NULLs.
func BenchmarkDuplicateBatchCounts(b *testing.B) {
	ctx := b.Context()
	typ := keyType(pb.PrimitiveType_PRIMITIVE_TYPE_STRING)
	table, err := model.FreezeSchema(ctx, &pb.Schema{Fields: []*pb.Field{{Id: 1, Name: "s", Type: typ}}})
	if err != nil {
		b.Fatal(err)
	}
	const width = 64 * sizes.KiB
	key := &storage.KeySchema{Fields: []*storage.KeyField{{FieldId: 1, Type: typ}}, SemanticsVersion: 1,
		Collation: storage.KeyCollation_KEY_COLLATION_BINARY, NullPolicy: storage.KeyNullPolicy_KEY_NULL_POLICY_OMIT}
	p, err := bindIndexKey(ctx, table, key, width+10)
	if err != nil {
		b.Fatal(err)
	}
	wire := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "s", Type: typ}}}}
	long := strings.Repeat("x", width)
	for range 32 {
		for _, cell := range []*pb.Scalar{{Type: typ, Value: &pb.Scalar_Text{Text: long}},
			{Type: typ, Value: &pb.Scalar_Null{Null: &pb.Null{}}}, {Type: typ, Value: &pb.Scalar_Text{Text: "z"}}} {
			wire.Rows = append(wire.Rows, &pb.Row{Values: []*pb.Scalar{cell}})
		}
	}
	batch, err := model.FreezeBatch(ctx, wire)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		got, err := p.batchCounts(ctx, batch, countLimits{96, 2}, width+37)
		if err != nil || len(got) != 2 || got[0].count != 32 || got[1].count != 32 ||
			got[0].key[10:] != "z" || got[1].key[10:] != long {
			b.Fatal("incorrect batch counts", err)
		}
	}
}

// BenchmarkOrderedCounts measures ordered and pair-interleaved scans with two occurrences of each key.
// The encoder reuses its buffer so any retained identity must belong to the counter.
func BenchmarkOrderedCounts(b *testing.B) {
	ctx := b.Context()
	p := &keyProjection{key: &storage.KeySchema{}}
	for _, order := range []string{"ascending", "descending", "interleaved-pairs"} {
		b.Run(order, func(b *testing.B) {
			var buf [8]byte
			b.ReportAllocs()
			for b.Loop() {
				got, err := p.countKeys(ctx, 4096, countLimits{4096, 2048}, 2048*16, func(i int) ([]byte, bool, error) {
					if order == "descending" {
						i = 4095 - i
					}
					key := i / 2
					if order == "interleaved-pairs" {
						key = i/4*2 + i%2
					}
					binary.BigEndian.PutUint64(buf[:], uint64(key))
					return buf[:], true, nil
				})
				if err != nil || len(got) != 2048 || got[2047].count != 2 || binary.BigEndian.Uint64([]byte(got[2047].key)) != 2047 {
					b.Fatal("incorrect ordered counts", err)
				}
			}
		})
	}
}

// BenchmarkFullCountReversal measures refusal of a new minimum or a missing interior key at the key or byte limit.
func BenchmarkFullCountReversal(b *testing.B) {
	ctx := b.Context()
	p := &keyProjection{key: &storage.KeySchema{}}
	const keys = 4096
	for _, test := range []struct {
		name              string
		rows, limit, room int
		interior          bool
	}{
		{"key-limit", keys + 1, keys, (keys + 1) * 16, false},
		{"byte-limit", keys + 2, keys + 1, (keys+1)*16 - 1, false},
		{"interior-key-limit", keys + 2, keys, (keys + 1) * 16, true},
		{"interior-byte-limit", keys + 2, keys + 1, (keys+1)*16 - 1, true},
	} {
		b.Run(test.name, func(b *testing.B) {
			var buf [8]byte
			b.ReportAllocs()
			for b.Loop() {
				got, err := p.countKeys(ctx, test.rows, countLimits{test.rows, test.limit}, test.room, func(i int) ([]byte, bool, error) {
					key := 2 * ((i + 1) % (keys + 1))
					if test.interior && i == keys {
						key = keys + 1
					}
					binary.BigEndian.PutUint64(buf[:], uint64(key))
					return buf[:], true, nil
				})
				if got != nil || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED {
					b.Fatal("expected capacity refusal", err)
				}
			}
		})
	}
}

// BenchmarkFullCountEndpoints measures revisits to both ends of an ordered prefix with no payload room left,
// both at the distinct-key limit and with one distinct-key slot still available.
func BenchmarkFullCountEndpoints(b *testing.B) {
	p := &keyProjection{key: &storage.KeySchema{}}
	const keys = 4096
	for _, test := range []struct {
		name  string
		limit int
	}{{"full", keys}, {"spare-slot", keys + 1}} {
		b.Run(test.name, func(b *testing.B) {
			var buf [8]byte
			b.ReportAllocs()
			for b.Loop() {
				got, err := p.countKeys(b.Context(), keys+2, countLimits{keys + 2, test.limit}, keys*16, func(i int) ([]byte, bool, error) {
					if i >= keys {
						i = (i - keys) * (keys - 1)
					}
					binary.BigEndian.PutUint64(buf[:], uint64(i))
					return buf[:], true, nil
				})
				if err != nil || len(got) != keys || got[0].count != 2 || got[keys-1].count != 2 {
					b.Fatal("incorrect endpoint counts", err)
				}
			}
		})
	}
}

// BenchmarkFinalCountRevisit measures an ascending prefix whose final row revisits an interior key below capacity.
func BenchmarkFinalCountRevisit(b *testing.B) {
	ctx := b.Context()
	p := &keyProjection{key: &storage.KeySchema{}}
	const keys = 4096
	var buf [8]byte
	b.ReportAllocs()
	for b.Loop() {
		got, err := p.countKeys(ctx, keys+1, countLimits{keys + 1, keys + 1}, keys*16, func(i int) ([]byte, bool, error) {
			if i == keys {
				i = keys / 2
			}
			binary.BigEndian.PutUint64(buf[:], uint64(i))
			return buf[:], true, nil
		})
		if err != nil || len(got) != keys || got[keys/2].count != 2 {
			b.Fatal("incorrect final revisit", err)
		}
	}
}

// FuzzIndexCountBuild compares the ordered counter with a map of absolute multiplicities. Rows select omitted
// tuples, binary prefix neighbors or keys differing only in the last byte of a shared prefix. The encoder
// lends the same mutable buffer for every present tuple.
// The oracle checks which comes first: a capacity refusal or a row that fails to encode. Neither may return a prefix.
func FuzzIndexCountBuild(f *testing.F) {
	const faultyRow byte = 255
	encodeErr := errors.New("fixture row encoding failed")
	f.Add([]byte{1, 2, faultyRow, 3}, uint8(4), uint8(2), uint8(19))
	f.Add([]byte{1, 2, 3, faultyRow}, uint8(4), uint8(2), uint8(19))
	f.Add([]byte{faultyRow, 1}, uint8(1), uint8(1), uint8(9))
	f.Add([]byte{1, 2, 1, 3, 0, 1, 4, 2}, uint8(8), uint8(4), uint8(40))
	f.Add([]byte{4, 3, 2, 1, 0, 2}, uint8(6), uint8(3), uint8(40))
	f.Add([]byte{0, 1, 2, 1, 3}, uint8(5), uint8(4), uint8(28))
	f.Add([]byte{0, 0, 0}, uint8(2), uint8(1), uint8(1))
	f.Add([]byte{2, 3, 4, 1}, uint8(4), uint8(3), uint8(40))
	f.Add([]byte{3, 2, 1, 4}, uint8(4), uint8(3), uint8(40))
	f.Add([]byte{1, 2, 3, 1}, uint8(4), uint8(3), uint8(40))
	f.Add([]byte{3, 2, 1, 3}, uint8(4), uint8(3), uint8(40))
	f.Add([]byte{4, 3, 2, 1, 3}, uint8(5), uint8(4), uint8(48))
	f.Add([]byte{1, 2, 4, 3}, uint8(4), uint8(3), uint8(40))
	f.Add([]byte{1, 2, 4, 3}, uint8(4), uint8(4), uint8(40))
	f.Add([]byte{4, 2, 1, 3}, uint8(4), uint8(4), uint8(40))
	f.Add([]byte{1, 2, 3, 1, 3}, uint8(5), uint8(3), uint8(28))
	f.Add([]byte{3, 2, 1, 3, 1}, uint8(5), uint8(3), uint8(28))
	f.Add([]byte{1, 2, 3, 1, 4}, uint8(5), uint8(4), uint8(40))
	f.Add([]byte{4, 3, 2, 4, 1}, uint8(5), uint8(4), uint8(40))
	f.Add([]byte{2, 3, 4, 1, 2}, uint8(5), uint8(4), uint8(37))
	f.Add([]byte{3, 2, 1, 4, 3}, uint8(5), uint8(4), uint8(37))
	f.Add([]byte{1, 2, 4, 3, 1}, uint8(5), uint8(3), uint8(40))
	f.Add([]byte{4, 2, 1, 3, 4}, uint8(5), uint8(4), uint8(37))
	f.Add([]byte{1, 2, 3, 4, 2, 1}, uint8(6), uint8(4), uint8(38))
	f.Add([]byte{6, 8, 10, 12, 14, 16, 18, 12, 6}, uint8(9), uint8(7), uint8(100))
	f.Add([]byte{6, 8, 10, 12, 14, 16, 18, 13, 6}, uint8(9), uint8(7), uint8(100))
	f.Add([]byte{18, 16, 14, 12, 10, 8, 6, 13, 18}, uint8(9), uint8(8), uint8(77))
	keys := [256]string{"", "\x00", "\x00\xff", "\xff", "\xff\x00"}
	for i := 5; i < len(keys); i++ {
		keys[i] = string([]byte{0x80, 0, byte(i)})
	}
	f.Fuzz(func(t *testing.T, rows []byte, rowLimit, keyLimit, byteLimit uint8) {
		if len(rows) > 128 {
			return
		}
		lim := countLimits{max(1, int(rowLimit)), max(1, int(keyLimit))}
		room := max(1, int(byteLimit))
		oracle := map[string]uint64{}
		wantErr := len(rows) > lim.rows
		wantFault := false
		wantVisits, payload := 0, 0
		if !wantErr {
			for _, b := range rows {
				wantVisits++
				if b == faultyRow {
					wantErr, wantFault = true, true
					break
				}
				key := keys[b]
				if key == "" {
					continue
				}
				if oracle[key] == 0 {
					payload += len(key) + 8
				}
				oracle[key]++
				if len(oracle) > lim.keys || payload > room {
					wantErr = true
					break
				}
			}
		}
		var buf [3]byte
		visits := 0
		p := &keyProjection{key: &storage.KeySchema{}}
		got, err := p.countKeys(t.Context(), len(rows), lim, room, func(i int) ([]byte, bool, error) {
			visits++
			if rows[i] == faultyRow {
				return nil, false, encodeErr
			}
			key := keys[rows[i]]
			return buf[:copy(buf[:], key)], key != "", nil
		})
		clear(buf[:])
		if visits != wantVisits || (err != nil) != wantErr {
			t.Fatalf("visited %d, want %d; error %v, want refusal %t", visits, wantVisits, err, wantErr)
		}
		if wantErr {
			if got != nil || wantFault && err != encodeErr || !wantFault && errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED {
				t.Fatalf("wrong refusal or partial counts (want encoder fault %t): %v, %v", wantFault, got, err)
			}
			return
		}
		var want []keyCount
		for _, key := range slices.Sorted(maps.Keys(oracle)) {
			want = append(want, keyCount{key, oracle[key]})
		}
		if !slices.Equal(got, want) {
			t.Fatalf("counts %v, want %v", got, want)
		}
	})
}

// TestIndexFixedKeyCountCancellation cancels as the encoder returns a second distinct key. The unused key
// must not turn cancellation into a permanent capacity refusal or deliver counts for the prefix.
func TestIndexFixedKeyCountCancellation(t *testing.T) {
	t.Parallel()
	p := &keyProjection{key: &storage.KeySchema{}}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	got, err := p.countKeys(ctx, 2, countLimits{2, 1}, 9, func(i int) ([]byte, bool, error) {
		if i == 1 {
			cancel()
		}
		return []byte{byte(i)}, true, nil
	})
	if got != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled count returned %v, %v", got, err)
	}
}

// TestIndexFixedKeyDuplicateAllocations measures counting separately from encoding, using a borrowed buffer whose
// contents change at each row. It runs serially because AllocsPerRun measures process-wide allocations.
func TestIndexFixedKeyDuplicateAllocations(t *testing.T) {
	ctx := t.Context()
	p := &keyProjection{key: &storage.KeySchema{}}
	key := bytes.Repeat([]byte{'a'}, 64)
	first := string(key)
	key[0] = 'b'
	second := string(key)
	measure := func(n int) float64 {
		return testing.AllocsPerRun(5, func() {
			got, err := p.countKeys(ctx, n, countLimits{n, 2}, 2*(len(key)+8), func(i int) ([]byte, bool, error) {
				key[0] = "ba"[i%2]
				return key, true, nil
			})
			if err != nil || len(got) != 2 || got[0] != (keyCount{first, uint64(n / 2)}) || got[1] != (keyCount{second, uint64(n / 2)}) {
				t.Fatalf("%d rows: unexpected counts %v, %v", n, got, err)
			}
		})
	}
	if small, large := measure(2), measure(512); large > small+4 {
		t.Errorf("two distinct keys: %.0f allocations for two rows, %.0f for 512", small, large)
	}
}

// TestIndexFixedKeyRowScratch checks that repeated raw rows do not allocate an encoding per row, including
// after an omitted NULL. It runs serially because AllocsPerRun measures process-wide allocations.
func TestIndexFixedKeyRowScratch(t *testing.T) {
	ctx := t.Context()
	typ := keyType(pb.PrimitiveType_PRIMITIVE_TYPE_STRING)
	table, err := model.FreezeSchema(ctx, &pb.Schema{Fields: []*pb.Field{{Id: 1, Name: "s", Type: typ}}})
	if err != nil {
		t.Fatal(err)
	}
	key := &storage.KeySchema{Fields: []*storage.KeyField{{FieldId: 1, Type: typ}}, SemanticsVersion: 1,
		Collation: storage.KeyCollation_KEY_COLLATION_BINARY, NullPolicy: storage.KeyNullPolicy_KEY_NULL_POLICY_OMIT}
	p, err := bindIndexKey(ctx, table, key, 128)
	if err != nil {
		t.Fatal(err)
	}
	long := strings.Repeat("a", 100)
	pattern := []*pb.Row{
		{Values: []*pb.Scalar{{Type: typ, Value: &pb.Scalar_Text{Text: "z"}}}},
		{Values: []*pb.Scalar{{Type: typ, Value: &pb.Scalar_Text{Text: long}}}},
		{Values: []*pb.Scalar{{Type: typ, Value: &pb.Scalar_Null{Null: &pb.Null{}}}}},
	}
	measure := func(repeats int) float64 {
		rows := slices.Repeat(pattern, repeats)
		return testing.AllocsPerRun(5, func() {
			got, err := p.counts(ctx, rows, countLimits{len(rows), 2})
			if err != nil || len(got) != 2 || got[0].count != uint64(repeats) || got[1].count != uint64(repeats) ||
				len(got[0].key) != 11 || got[0].key[10:] != "z" || len(got[1].key) != 110 || got[1].key[10:] != long {
				t.Fatalf("%d repeats: counts %v, error %v", repeats, got, err)
			}
		})
	}
	if small, large := measure(2), measure(128); large > small+4 {
		t.Errorf("two distinct keys: %.0f allocations for six rows, %.0f for 384", small, large)
	}
}

// TestIndexFixedKeyBatchBudget checks composite byte and NULL rules on a frozen batch against the raw-row encoder.
func TestIndexFixedKeyBatchBudget(t *testing.T) {
	t.Parallel()
	text := keyType(pb.PrimitiveType_PRIMITIVE_TYPE_STRING)
	bin := keyType(pb.PrimitiveType_PRIMITIVE_TYPE_BINARY)
	fixed := &pb.DataType{Kind: &pb.DataType_FixedBytes{FixedBytes: 2}}
	types := []*pb.DataType{text, fixed, bin}
	table := &pb.Schema{}
	result := &pb.ResultSchema{}
	key := &storage.KeySchema{SemanticsVersion: 1, NullPolicy: storage.KeyNullPolicy_KEY_NULL_POLICY_OMIT,
		Collation: storage.KeyCollation_KEY_COLLATION_BINARY}
	for i, typ := range types {
		id, name := int32(i+1), []string{"s", "f", "b"}[i]
		table.Fields = append(table.Fields, &pb.Field{Id: id, Name: name, Type: typ, Required: i == 1})
		result.Columns = append(result.Columns, &pb.ResultColumn{Label: name, Type: typ})
		key.Fields = append(key.Fields, &storage.KeyField{FieldId: id, Type: typ, Required: i == 1})
	}
	schema, err := model.FreezeSchema(t.Context(), table)
	if err != nil {
		t.Fatal(err)
	}
	row := &pb.Row{Values: []*pb.Scalar{{Type: text, Value: &pb.Scalar_Text{Text: "ab"}},
		{Type: fixed, Value: &pb.Scalar_Binary{Binary: []byte{0, 1}}}, {Type: bin, Value: &pb.Scalar_Binary{Binary: []byte{2, 3}}}}}
	for _, test := range []struct {
		name      string
		limit     int
		null      bool
		fixedNull bool
		wantKind  pb.ErrorKind
	}{
		{"Success: combined bytes fit exactly", 30, false, false, 0},
		{"Error: each variable payload alone fits", 29, false, false, pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{"Success: omitted key at exact limit", 28, true, false, 0},
		{"Error: omitted tuple still exceeds combined bound", 27, true, false, pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{"Error: omitted tuple still has a required field", 28, true, true, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
	} {
		wire := &pb.Batch{Schema: result, Rows: []*pb.Row{row.CloneVT()}}
		if test.null {
			wire.Rows[0].Values[0].Value = &pb.Scalar_Null{Null: &pb.Null{}}
		}
		if test.fixedNull {
			wire.Rows[0].Values[1].Value = &pb.Scalar_Null{Null: &pb.Null{}}
		}
		// Follow the first tuple with a different binary-copy schedule to expose stale cells across rows.
		second := row.CloneVT()
		second.Values[0].Value = &pb.Scalar_Text{}
		second.Values[2].Value = &pb.Scalar_Binary{}
		wire.Rows = append(wire.Rows, second)
		batch, err := model.FreezeBatch(t.Context(), wire)
		if err != nil {
			t.Fatal(test.name, err)
		}
		p, err := bindIndexKey(t.Context(), schema, key, test.limit)
		if err != nil {
			t.Fatal(test.name, err)
		}
		want, rawErr := p.counts(t.Context(), wire.Rows, countLimits{2, 2})
		got, err := p.batchCounts(t.Context(), batch, countLimits{2, 2}, 76)
		wantErr := test.wantKind != 0
		if (rawErr != nil) != wantErr || (err != nil) != wantErr || !slices.Equal(got, want) ||
			wantErr && (errors.Details(err).GetKind() != test.wantKind || errors.Details(rawErr).GetKind() != test.wantKind) {
			t.Errorf("%s: raw %v, %v; frozen %v, %v", test.name, want, rawErr, got, err)
		}
	}
}

// TestIndexFixedKeyBatchBinding refuses a different result layout even when the key position still contains a
// valid scalar or an empty input would otherwise have produced no keys.
func TestIndexFixedKeyBatchBinding(t *testing.T) {
	t.Parallel()
	number := keyType(pb.PrimitiveType_PRIMITIVE_TYPE_INT32)
	schema, err := model.FreezeSchema(t.Context(), &pb.Schema{Fields: []*pb.Field{
		{Id: 7, Name: "id", Type: number}, {Id: 2, Name: "peer", Type: number},
	}})
	if err != nil {
		t.Fatal(err)
	}
	p, err := bindIndexKey(t.Context(), schema, &storage.KeySchema{Fields: []*storage.KeyField{{FieldId: 7, Type: number}},
		NullPolicy: storage.KeyNullPolicy_KEY_NULL_POLICY_OMIT, Collation: storage.KeyCollation_KEY_COLLATION_BINARY, SemanticsVersion: 1}, 6)
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name    string
		edit    func(*pb.Batch)
		wantErr bool
	}{
		{"Success: bound layout", nil, false},
		{"Error: same-type columns swapped", func(b *pb.Batch) {
			b.Schema.Columns[0], b.Schema.Columns[1] = b.Schema.Columns[1], b.Schema.Columns[0]
		}, true},
		{"Error: empty input with changed non-key type", func(b *pb.Batch) {
			b.Rows = nil
			b.Schema.Columns[1].Type = keyType(pb.PrimitiveType_PRIMITIVE_TYPE_INT64)
		}, true},
	}
	for _, test := range tests {
		wire := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "id", Type: number}, {Label: "peer", Type: number}}},
			Rows: []*pb.Row{{Values: []*pb.Scalar{{Type: number, Value: &pb.Scalar_Integer{Integer: 2}},
				{Type: number, Value: &pb.Scalar_Integer{Integer: 9}}}}}}
		if test.edit != nil {
			test.edit(wire)
		}
		batch, err := model.FreezeBatch(t.Context(), wire)
		if err != nil {
			t.Fatal(test.name, err)
		}
		counts, err := p.batchCounts(t.Context(), batch, countLimits{1, 1}, 14)
		if (err != nil) != test.wantErr || test.wantErr && counts != nil ||
			!test.wantErr && !slices.Equal(counts, []keyCount{{"\x01\x02\x00\x00\x00\x02", 1}}) {
			t.Errorf("%s: %v, %v", test.name, counts, err)
		}
	}
}

// TestIndexFixedKeyCounts exercises bounds before any row and after a valid prefix, including a duplicate
// at exact capacity. It fixes the byte order independently of Go map iteration and SQL numeric order.
// One replacement inserts, decreases, increases and deletes keys; its bound applies to all four SETs together.
func TestIndexFixedKeyCounts(t *testing.T) {
	t.Parallel()
	typ := keyType(pb.PrimitiveType_PRIMITIVE_TYPE_INT32)
	table, err := model.FreezeSchema(t.Context(), &pb.Schema{Fields: []*pb.Field{{Id: 1, Name: "n", Type: typ}}})
	if err != nil {
		t.Fatal(err)
	}
	p, err := bindIndexKey(t.Context(), table, &storage.KeySchema{Fields: []*storage.KeyField{{FieldId: 1, Type: typ}},
		NullPolicy: storage.KeyNullPolicy_KEY_NULL_POLICY_OMIT, Collation: storage.KeyCollation_KEY_COLLATION_BINARY, SemanticsVersion: 1}, 6)
	if err != nil {
		t.Fatal(err)
	}
	row := func(n int64) *pb.Row {
		return &pb.Row{Values: []*pb.Scalar{{Type: typ, Value: &pb.Scalar_Integer{Integer: n}}}}
	}
	null := &pb.Row{Values: []*pb.Scalar{{Type: typ, Value: &pb.Scalar_Null{Null: &pb.Null{}}}}}
	rows := []*pb.Row{row(-1), row(2), row(-1), null}
	for _, test := range []struct {
		name          string
		room, visited int
		wantErr       bool
	}{
		{"Success: only distinct keys consume payload bytes", 28, 4, false},
		{"Error: second key exceeds payload by one byte", 27, 2, true},
	} {
		visited := 0
		got, err := p.countKeys(t.Context(), len(rows), countLimits{4, 2}, test.room, func(i int) ([]byte, bool, error) {
			visited++
			return p.encode(t.Context(), rows[i])
		})
		if visited != test.visited || (err != nil) != test.wantErr ||
			test.wantErr && (got != nil || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED) ||
			!test.wantErr && !slices.Equal(got, []keyCount{{"\x01\x02\x00\x00\x00\x02", 1}, {"\x01\x02\xff\xff\xff\xff", 2}}) {
			t.Errorf("%s: visited %d, counts %v, error %v", test.name, visited, got, err)
		}
	}
	tests := []struct {
		name    string
		input   []*pb.Row
		limits  countLimits
		want    []keyCount
		wantErr pb.ErrorKind
	}{
		{"Success: absolute counts at both bounds", rows, countLimits{4, 2}, []keyCount{{"\x01\x02\x00\x00\x00\x02", 1}, {"\x01\x02\xff\xff\xff\xff", 2}}, 0},
		{"Success: late descent revisits a counted prefix at the key limit", []*pb.Row{row(2), null, row(2), row(-1), row(2)},
			countLimits{5, 2}, []keyCount{{"\x01\x02\x00\x00\x00\x02", 3}, {"\x01\x02\xff\xff\xff\xff", 1}}, 0},
		{"Success: descending encodings retain multiplicities across omitted rows", []*pb.Row{row(-1), null, row(-1), row(2)},
			countLimits{4, 2}, []keyCount{{"\x01\x02\x00\x00\x00\x02", 1}, {"\x01\x02\xff\xff\xff\xff", 2}}, 0},
		{"Success: nearby duplicate then an older key triggers general counting", []*pb.Row{row(2), row(3), row(2), row(4), row(2)},
			countLimits{5, 3}, []keyCount{{"\x01\x02\x00\x00\x00\x02", 3}, {"\x01\x02\x00\x00\x00\x03", 1}, {"\x01\x02\x00\x00\x00\x04", 1}}, 0},
		{"Success: NULL-only input", []*pb.Row{null}, countLimits{1, 1}, nil, 0},
		{"Error: omitted rows still count toward row limit", rows, countLimits{3, 2}, nil, pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{"Error: no prefix on distinct-key limit", rows, countLimits{4, 1}, nil, pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{"Error: missing row after valid input", []*pb.Row{row(2), nil}, countLimits{2, 1}, nil, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
	}
	for _, test := range tests {
		got, err := p.counts(t.Context(), test.input, test.limits)
		if (err != nil) != (test.wantErr != 0) || err != nil && (errors.Details(err).GetKind() != test.wantErr || got != nil) || !slices.Equal(got, test.want) {
			t.Errorf("%s: got %v, %v", test.name, got, err)
		}
	}
	before := []*pb.Row{row(-1), row(2), row(2), row(3)}
	after := []*pb.Row{row(1), row(2), row(3), row(3)}
	changes := []struct {
		name    string
		before  []*pb.Row
		after   []*pb.Row
		keys    int
		want    []keyCount
		wantErr bool
	}{
		{"Success: decreased positive multiplicity is an absolute count", rows, []*pb.Row{row(2), row(-1)}, 2, []keyCount{{"\x01\x02\xff\xff\xff\xff", 1}}, false},
		{"Success: equal counts in a different row order", rows, []*pb.Row{null, row(2), row(-1), row(-1)}, 2, nil, false},
		{"Success: physical deletion emits an explicit zero", []*pb.Row{row(2)}, nil, 1, []keyCount{{"\x01\x02\x00\x00\x00\x02", 0}}, false},
		{"Success: all prior keys omitted", []*pb.Row{null}, rows, 2, []keyCount{{"\x01\x02\x00\x00\x00\x02", 1}, {"\x01\x02\xff\xff\xff\xff", 2}}, false},
		{"Success: all final keys omitted", rows, []*pb.Row{null}, 2, []keyCount{{"\x01\x02\x00\x00\x00\x02", 0}, {"\x01\x02\xff\xff\xff\xff", 0}}, false},
		{"Error: each image fits but tombstone and insertion exceed replacement bound", []*pb.Row{row(2)}, []*pb.Row{row(-1)}, 1, nil, true},
		{"Success: four changes fit exactly despite only three keys in either image", before, after, 4, []keyCount{
			{"\x01\x02\x00\x00\x00\x01", 1}, {"\x01\x02\x00\x00\x00\x02", 1},
			{"\x01\x02\x00\x00\x00\x03", 2}, {"\x01\x02\xff\xff\xff\xff", 0},
		}, false},
		{"Error: trailing tombstone exceeds bound after three positive changes", before, after, 3, nil, true},
	}
	for _, test := range changes {
		got, err := p.changes(t.Context(), test.before, test.after, countLimits{4, test.keys})
		if (err != nil) != test.wantErr || err != nil && (errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED || got != nil) || !slices.Equal(got, test.want) {
			t.Errorf("%s: got %v, %v", test.name, got, err)
		}
	}
}
