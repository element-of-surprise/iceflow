package model_test

import (
	"slices"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/sizes"
)

// TestBatchCell checks typed NULL, independent binary storage, missing positions and cancellation at delivery.
func TestBatchCell(t *testing.T) {
	t.Parallel()
	wire := binaryBatch()
	b, err := model.FreezeBatch(t.Context(), wire)
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name        string
		row, column int
		wantErr     bool
	}{
		{"Success: binary payload", 0, 0, false},
		{"Success: typed SQL NULL", 1, 0, false},
		{"Error: row at end", 2, 0, true},
		{"Error: negative column", 0, -1, true},
		{"Error: column at end", 0, 1, true},
	} {
		v, err := b.Cell(t.Context(), test.row, test.column)
		if test.wantErr {
			if v != nil || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
				t.Fatal(test.name, v, err)
			}
			continue
		}
		if err != nil || !v.EqualVT(wire.Rows[test.row].Values[test.column]) {
			t.Fatal(test.name, v, err)
		}
		v.Type.Kind = nil
		if data := v.GetBinary(); len(data) > 0 {
			data[0]++
		}
		if !b.Wire().EqualVT(wire) {
			t.Fatal(test.name, "cell mutation changed frozen batch")
		}
	}
	child, cancel := context.WithCancel(t.Context())
	defer cancel()
	cut := &partitionCut{Context: child, cancel: cancel, remaining: 2}
	v, err := b.Cell(cut, 0, 0)
	if v != nil || !errors.Is(err, context.Canceled) || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_CANCELED {
		t.Fatal("cancellation at delivery must withhold the copied cell", v, err)
	}
}

// TestBatchSelectPositions checks ordered selection without multiplicity amplification or mutable row aliases.
func TestBatchSelectPositions(t *testing.T) {
	t.Parallel()
	wire := binaryBatch()
	wire.Rows = append(wire.Rows, &pb.Row{Values: []*pb.Scalar{binary(3)}})
	base, err := model.FreezeBatch(t.Context(), wire)
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name      string
		positions []int
		wantErr   bool
	}{
		{"Success: schema without rows", nil, false},
		{"Success: contiguous full selection", []int{0, 1, 2}, false},
		{"Success: full selection diverges after an unchanged prefix", []int{0, 2, 1}, false},
		{"Error: last position repeats one in the unchanged prefix", []int{0, 1, 0}, true},
		{"Success: sparse ordered selection", []int{0, 2}, false},
		{"Success: order changes after the first pair", []int{2, 0, 1}, false},
		{"Success: noncontiguous rows in reverse order", []int{2, 0}, false},
		{"Error: adjacent duplicate", []int{2, 2}, true},
		{"Error: repeated position", []int{1, 2, 1}, true},
		{"Error: position beyond input", []int{0, 3}, true},
		{"Error: negative position", []int{-1}, true},
	}
	for _, test := range tests {
		positions := slices.Clone(test.positions)
		got, err := base.SelectPositions(t.Context(), positions)
		if test.wantErr {
			if got.Wire() != nil || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
				t.Errorf("%s: got %v, %v", test.name, got.Wire(), err)
			}
			continue
		}
		expected := &pb.Batch{Schema: wire.Schema}
		for _, pos := range positions {
			expected.Rows = append(expected.Rows, wire.Rows[pos])
		}
		clear(positions)
		image := got.Wire()
		if err != nil || !image.EqualVT(expected) {
			t.Fatalf("%s: got %v, %v", test.name, image, err)
		}
		if len(image.Rows) != 0 {
			image.Rows[0].Values[0].GetBinary()[0]++
			if !base.Wire().EqualVT(wire) || !got.Wire().EqualVT(expected) {
				t.Fatal(test.name, "mutation escaped wire copy")
			}
		}
	}
	child, cancel := context.WithCancel(t.Context())
	defer cancel()
	cut := &partitionCut{Context: child, cancel: cancel, remaining: 3}
	got, err := base.SelectPositions(cut, []int{1})
	if got != (model.Batch{}) || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled selection delivered a batch: %v, %v", got.Wire(), err)
	}
	child, cancel = context.WithCancel(t.Context())
	defer cancel()
	cut = &partitionCut{Context: child, cancel: cancel, remaining: 5}
	got, err = base.SelectPositions(cut, []int{0, 1, 2})
	if got != (model.Batch{}) || !errors.Is(err, context.Canceled) {
		t.Fatalf("full selection reused the batch after cancellation: %v, %v", got.Wire(), err)
	}
}

// TestSelectionWordBoundaries checks reordered ordinals in adjacent and distant words of a frozen image.
func TestSelectionWordBoundaries(t *testing.T) {
	t.Parallel()
	wire := binaryBatch()
	wire.Rows = make([]*pb.Row, 1024)
	for i := range wire.Rows {
		wire.Rows[i] = &pb.Row{Values: []*pb.Scalar{binary(byte(i>>8), byte(i))}}
	}
	for _, test := range []struct {
		name      string
		positions []int
		wantErr   bool
	}{
		{"Success: same bit in adjacent words", []int{64, 0, 63, 127}, false},
		{"Error: repeated high bit across a word transition", []int{63, 127, 64, 63}, true},
		{"Success: sparse unordered ordinals", []int{1023, 0, 64}, false},
		{"Error: repeated ordinal after distant jump", []int{1023, 0, 1023}, true},
	} {
		input := &pb.Batch{Schema: wire.Schema, Rows: wire.Rows[:slices.Max(test.positions)+1]}
		base, err := model.FreezeBatch(t.Context(), input)
		if err != nil {
			t.Fatal(err)
		}
		got, err := base.SelectPositions(t.Context(), test.positions)
		if test.wantErr {
			if got.Wire() != nil || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
				t.Errorf("%s: got %v, %v", test.name, got.Wire(), err)
			}
			continue
		}
		expected := &pb.Batch{Schema: wire.Schema}
		for _, pos := range test.positions {
			expected.Rows = append(expected.Rows, wire.Rows[pos])
		}
		if err != nil || !got.Wire().EqualVT(expected) {
			t.Errorf("%s: wrong row sequence: %v", test.name, err)
		}
	}
}

// BenchmarkSelectPositions measures MERGE target selections in original, sparse, reverse and interleaved order.
func BenchmarkSelectPositions(b *testing.B) {
	wire := binaryBatch()
	wire.Rows = slices.Repeat(wire.Rows, 512)
	base, err := model.FreezeBatch(b.Context(), wire)
	if err != nil {
		b.Fatal(err)
	}
	ordered := make([]int, base.NumRows())
	var sparse []int
	for i := range ordered {
		ordered[i] = i
		if i%2 == 0 {
			sparse = append(sparse, i)
		}
	}
	reversed := slices.Clone(ordered)
	slices.Reverse(reversed)
	interleaved := slices.Clone(sparse)
	for _, even := range sparse {
		interleaved = append(interleaved, even+1)
	}
	for _, test := range []struct {
		name      string
		positions []int
	}{{"all", ordered}, {"alternate", sparse}, {"reverse", reversed}, {"interleaved", interleaved}} {
		b.Run(test.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				got, err := base.SelectPositions(b.Context(), test.positions)
				if err != nil || got.NumRows() != len(test.positions) {
					b.Fatal(got.NumRows(), err)
				}
			}
		})
	}
}

// TestFreezeBoundedBatch charges repeated rows and the schema before cloning and still validates exact-fit input.
func TestFreezeBoundedBatch(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name  string
		delta int
		short bool
		want  pb.ErrorKind
	}{
		{name: "Success: shared binary rows fit exactly"},
		{name: "Error: one encoded byte too many", delta: -1, want: pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{name: "Error: oversized invalid row refused at the size check", delta: -1, short: true, want: pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{name: "Error: exact fit still checks row width", short: true, want: pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
	} {
		wire := binaryBatch()
		wire.Rows = append(wire.Rows, wire.Rows[0])
		if test.short {
			wire.Rows[0].Values = nil
		}
		batch, err := model.FreezeBoundedBatch(t.Context(), wire, wire.SizeVT()+test.delta)
		if test.want != 0 {
			d := errors.Details(err)
			if batch.Wire() != nil || d.GetKind() != test.want || !d.GetPermanent() {
				t.Errorf("%s: got batch %v, error %v", test.name, batch.Wire(), err)
			}
			continue
		}
		before := wire.CloneVT()
		wire.Rows[0].Values = nil
		if err != nil || !batch.Wire().EqualVT(before) {
			t.Errorf("%s: size admission did not preserve private input: %v", test.name, err)
		}
	}
}

// TestWorkingPair checks the combined encoded ceiling including the peer's schema, even when it has no rows.
func TestWorkingPair(t *testing.T) {
	t.Parallel()
	empty := binaryBatch()
	empty.Rows = nil
	peer, err := model.FreezeBatch(t.Context(), empty)
	if err != nil {
		t.Fatal(err)
	}
	data := make([]byte, 4*sizes.MiB)
	w := binaryBatch()
	w.Rows = w.Rows[:1]
	w.Rows[0].Values[0] = binary(data...)
	room := len(data) - (w.SizeVT() - len(data)) - empty.SizeVT()
	for _, test := range []struct {
		name    string
		extra   int
		wantErr bool
	}{
		{"Success: both complete batches fit exactly", 0, false},
		{"Error: each fits alone but their sum exceeds the ceiling", 1, true},
	} {
		w.Rows[0].Values[0] = binary(data[:room+test.extra]...)
		if w.SizeVT()+empty.SizeVT() != 4*sizes.MiB+test.extra {
			t.Fatal("invalid encoded size fixture")
		}
		batch, err := model.FreezeBatch(t.Context(), w)
		if err != nil {
			t.Fatal(test.name, err)
		}
		for _, pair := range [][2]model.Batch{{batch, peer}, {peer, batch}} {
			err := pair[0].CheckWorkingPair(t.Context(), pair[1])
			if (err != nil) != test.wantErr || err != nil && errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED {
				t.Fatal(test.name, err)
			}
		}
	}
}

// TestWorkingPairAlias requires a frozen image used in both positions to consume the budget twice.
func TestWorkingPairAlias(t *testing.T) {
	t.Parallel()
	wire := binaryBatch()
	wire.Rows = wire.Rows[:1]
	payload := make([]byte, 2*sizes.MiB)
	// Measure overhead below the 2 MiB varint boundary, where the exact-fit payload also lies.
	sample := payload[:len(payload)-512]
	wire.Rows[0].Values[0] = binary(sample...)
	room := len(payload) - (wire.SizeVT() - len(sample))
	for _, test := range []struct {
		name    string
		extra   int
		wantErr bool
	}{
		{"Success: duplicated image fits exactly", 0, false},
		{"Error: both occurrences together exceed the limit", 1, true},
	} {
		wire.Rows[0].Values[0] = binary(payload[:room+test.extra]...)
		if wire.SizeVT() != len(payload)+test.extra {
			t.Fatal("invalid alias fixture")
		}
		b, err := model.FreezeBatch(t.Context(), wire)
		if err != nil {
			t.Fatal(err)
		}
		err = b.CheckWorkingPair(t.Context(), b)
		if (err != nil) != test.wantErr || err != nil && errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED {
			t.Errorf("%s: got %v", test.name, err)
		}
	}
}

// TestWorkingPairCancellation stops a sizing pass after entry. No interrupted pair may be admitted to local work.
func TestWorkingPairCancellation(t *testing.T) {
	t.Parallel()
	wire := binaryBatch()
	wire.Rows = slices.Repeat(wire.Rows, 128)
	left, err := model.FreezeBatch(t.Context(), wire)
	if err != nil {
		t.Fatal(err)
	}
	right, err := model.FreezeBatch(t.Context(), wire)
	if err != nil {
		t.Fatal(err)
	}
	for _, peer := range []model.Batch{left, right} {
		ctx, cancel := context.WithCancel(t.Context())
		cut := &partitionCut{Context: ctx, cancel: cancel, remaining: 3}
		err := left.CheckWorkingPair(cut, peer)
		cancel()
		if !errors.Is(err, context.Canceled) {
			t.Errorf("sizing returned %v instead of cancellation", err)
		}
	}
}

// TestSameRowBag distinguishes multiplicity, payload, schema and NULL without requiring physical file order,
// and checks the fixed bounds in both argument orders and when an oversized batch is compared to itself.
func TestSameRowBag(t *testing.T) {
	t.Parallel()
	freeze := func(w *pb.Batch) model.Batch {
		b, err := model.FreezeBatch(t.Context(), w)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	wire := binaryBatch()
	wire.Rows = append(wire.Rows, wire.Rows[0])
	left := freeze(wire)
	for _, test := range []struct {
		name string
		edit func(*pb.Batch)
		same bool
		want pb.ErrorKind
	}{
		{"Success: physical reorder", func(b *pb.Batch) { b.Rows[0], b.Rows[1] = b.Rows[1], b.Rows[0] }, true, 0},
		{"Success: same distinct set but different multiplicity", func(b *pb.Batch) { b.Rows[2] = b.Rows[1] }, false, 0},
		{"Success: empty bytes do not replace NULL", func(b *pb.Batch) { b.Rows[1].Values[0] = binary() }, false, 0},
		{"Success: same schema and count but different bytes", func(b *pb.Batch) { b.Rows[2].Values[0] = binary(2, 1) }, false, 0},
		{"Success: column label changed", func(b *pb.Batch) { b.Schema.Columns[0].Label = "other" }, false, 0},
		{"Error: row bound before count mismatch", func(b *pb.Batch) { b.Rows = slices.Repeat(b.Rows[:1], 4097) }, false, pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{"Error: byte bound before comparison", func(b *pb.Batch) { b.Rows[1].Values[0] = binary(make([]byte, 4*sizes.MiB)...) }, false, pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
	} {
		w := wire.CloneVT()
		test.edit(w)
		right := freeze(w)
		pairs := [][2]model.Batch{{left, right}, {right, left}}
		if test.want == pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED {
			pairs = append(pairs, [2]model.Batch{right, right})
		}
		for _, pair := range pairs {
			got, err := pair[0].SameRowBag(t.Context(), pair[1])
			if got != test.same || (err != nil) != (test.want != 0) || err != nil && errors.Details(err).GetKind() != test.want ||
				test.want == pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED && !errors.Is(err, errors.ErrPermanent) {
				t.Fatalf("%s: got %t, %v", test.name, got, err)
			}
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if same, err := left.SameRowBag(ctx, left); same || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled comparison: %t %v", same, err)
	}
	if same, err := left.SameRowBag(t.Context(), model.Batch{}); same || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
		t.Fatalf("unfrozen batch: %t %v", same, err)
	}
	atLimit := binaryBatch()
	atLimit.Rows = slices.Repeat(atLimit.Rows[:1], 4096)
	full := freeze(atLimit)
	if same, err := full.SameRowBag(t.Context(), full); !same || err != nil {
		t.Fatalf("inclusive row bound: %t %v", same, err)
	}
	atLimit.Rows = atLimit.Rows[:1]
	payload := make([]byte, 4*sizes.MiB)
	atLimit.Rows[0].Values[0] = binary(payload...)
	over := atLimit.SizeVT() - len(payload)
	atLimit.Rows[0].Values[0] = binary(payload[:len(payload)-over]...)
	if atLimit.SizeVT() != 4*sizes.MiB {
		t.Fatal("invalid exact byte boundary fixture")
	}
	full = freeze(atLimit)
	if same, err := full.SameRowBag(t.Context(), full); !same || err != nil {
		t.Fatalf("inclusive byte bound: %t %v", same, err)
	}
	atLimit.Schema.Columns[0].Type = primitive(float64Type)
	atLimit.Rows[0].Values[0] = float64Bits(0)
	positive := freeze(atLimit)
	atLimit.Rows[0].Values[0] = float64Bits(1 << 63)
	if same, err := positive.SameRowBag(t.Context(), freeze(atLimit)); same || err != nil {
		t.Fatalf("signed zero bit patterns: %t %v", same, err)
	}
}

// TestRowBagPermutations checks an exchange followed by a three-row cycle, including a same-size multiplicity change.
func TestRowBagPermutations(t *testing.T) {
	t.Parallel()
	freeze := func(values ...byte) model.Batch {
		wire := binaryBatch()
		wire.Rows = nil
		for _, v := range values {
			wire.Rows = append(wire.Rows, &pb.Row{Values: []*pb.Scalar{binary(v)}})
		}
		b, err := model.FreezeBatch(t.Context(), wire)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	left := freeze(0, 1, 2, 3, 4)
	for _, test := range []struct {
		name string
		last byte
		same bool
	}{
		{"Success: final row closes the cycle", 2, true},
		{"Success: final row duplicates a value", 3, false},
	} {
		right := freeze(1, 0, 3, 4, test.last)
		if same, err := left.SameRowBag(t.Context(), right); same != test.same || err != nil {
			t.Errorf("%s: got %t, %v", test.name, same, err)
		}
	}
}

// TestRowBagMultiplicity compares every pair of four-row images over three equal-width values with an independent
// histogram. Equal byte lengths force the comparison to distinguish real rotations from changes in multiplicity.
func TestRowBagMultiplicity(t *testing.T) {
	t.Parallel()
	type image struct {
		batch  model.Batch
		counts [3]int
	}
	var images [81]image
	for i := range images {
		wire := binaryBatch()
		wire.Rows = nil
		code := i
		for range 4 {
			v := code % 3
			code /= 3
			images[i].counts[v]++
			wire.Rows = append(wire.Rows, &pb.Row{Values: []*pb.Scalar{binary(byte(v))}})
		}
		batch, err := model.FreezeBatch(t.Context(), wire)
		if err != nil {
			t.Fatal(err)
		}
		images[i].batch = batch
	}
	for i, left := range images {
		for j, right := range images {
			same, err := left.batch.SameRowBag(t.Context(), right.batch)
			if same != (left.counts == right.counts) || err != nil {
				t.Fatalf("images %d and %d: counts %v and %v, same %t, err %v", i, j, left.counts, right.counts, same, err)
			}
		}
	}
}

// BenchmarkSameRowBag compares independently frozen batches in order, reordered or with a different final payload.
func BenchmarkSameRowBag(b *testing.B) {
	wire := binaryBatch()
	wire.Rows = slices.Repeat(wire.Rows, 512)
	left, err := model.FreezeBatch(b.Context(), wire)
	if err != nil {
		b.Fatal(err)
	}
	for _, name := range []string{"aligned", "middle-exchange", "end-exchange", "reversed", "changed-length"} {
		b.Run(name, func(b *testing.B) {
			peer := wire.CloneVT()
			if name == "middle-exchange" {
				peer.Rows[511], peer.Rows[512] = peer.Rows[512], peer.Rows[511]
			} else if name == "end-exchange" {
				last := len(peer.Rows) - 1
				peer.Rows[0], peer.Rows[last] = peer.Rows[last], peer.Rows[0]
			} else if name == "reversed" || name == "changed-length" {
				slices.Reverse(peer.Rows)
				if name == "changed-length" {
					peer.Rows[0].Values[0] = binary(1, 2, 3, 4)
				}
			}

			right, err := model.FreezeBatch(b.Context(), peer)
			if err != nil {
				b.Fatal(err)
			}
			ctx := b.Context()
			b.ReportAllocs()
			for b.Loop() {
				if same, err := left.SameRowBag(ctx, right); same != (name != "changed-length") || err != nil {
					b.Fatalf("equivalent bags: %t %v", same, err)
				}
			}
		})
	}
}

// BenchmarkRotatedRowBag compares independently frozen images with distinct equal-width values. One input moves its
// first row to the end; the reverse comparison moves its last row to the front.
func BenchmarkRotatedRowBag(b *testing.B) {
	wire := binaryBatch()
	wire.Rows = nil
	for i := range 1024 {
		wire.Rows = append(wire.Rows, &pb.Row{Values: []*pb.Scalar{binary(byte(i>>8), byte(i))}})
	}
	left, err := model.FreezeBatch(b.Context(), wire)
	if err != nil {
		b.Fatal(err)
	}
	first := wire.Rows[0]
	copy(wire.Rows, wire.Rows[1:])
	wire.Rows[len(wire.Rows)-1] = first
	right, err := model.FreezeBatch(b.Context(), wire)
	if err != nil {
		b.Fatal(err)
	}
	for _, pair := range []struct {
		name string
		a, b model.Batch
	}{{"left", left, right}, {"right", right, left}} {
		b.Run(pair.name, func(b *testing.B) {
			ctx := b.Context()
			b.ReportAllocs()
			for b.Loop() {
				if same, err := pair.a.SameRowBag(ctx, pair.b); !same || err != nil {
					b.Fatalf("rotated comparison: %t %v", same, err)
				}
			}
		})
	}
}
