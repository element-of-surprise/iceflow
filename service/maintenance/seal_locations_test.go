package maintenance

import (
	"fmt"
	"runtime"
	"testing"

	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
)

// TestListingSelection checks every division into managed and result listings, including overlapping ranges,
// duplicate nominations and mismatched seal evidence. The fence always sees the original concatenation.
func TestListingSelection(t *testing.T) {
	t.Parallel()
	a, b, c := model.ObjectRef{Location: "a"}, model.ObjectRef{Location: "b"}, model.ObjectRef{Location: "c"}
	resized, replaced := c, b
	resized.Size++
	replaced.Digest[0]++
	tests := []struct {
		name        string
		refs, seal  []model.ObjectRef
		wantErr     bool
		wantMatched bool
	}{
		{"Success: merge a sparse sorted subset", []model.ObjectRef{a, b, c}, []model.ObjectRef{a, c}, false, true},
		{"Success: seal alternates between two sorted listings", []model.ObjectRef{a, c, b}, []model.ObjectRef{a, b, c}, false, true},
		{"Error: interleaved second listing cannot substitute another digest", []model.ObjectRef{a, c, b}, []model.ObjectRef{replaced}, false, false},
		{"Error: duplicate inside overlapping sorted ranges", []model.ObjectRef{a, c, b, resized}, nil, true, false},
		{"Success: select across a descent", []model.ObjectRef{c, a, b}, []model.ObjectRef{b, c}, false, true},
		{"Success: select after an unordered first listing", []model.ObjectRef{b, a, c}, []model.ObjectRef{a, c}, false, true},
		{"Error: duplicate across a descent", []model.ObjectRef{b, a, replaced}, nil, true, false},
		{"Error: descent revisits the first location with a different digest", []model.ObjectRef{b, c, replaced}, nil, true, false},
		{"Error: descent revisits an interior location with a different digest", []model.ObjectRef{a, b, c, replaced}, nil, true, false},
		{"Error: adjacent locations with different digests", []model.ObjectRef{a, b, replaced}, nil, true, false},
		{"Error: shared boundary before an unordered suffix", []model.ObjectRef{a, c, resized, b}, nil, true, false},
		{"Error: descending result repeats a managed location with a different digest", []model.ObjectRef{a, b, c, {Location: "d"}, replaced}, nil, true, false},
		{"Error: empty location after valid nominations", []model.ObjectRef{a, b, {}}, nil, true, false},
		{"Error: ordered final nomination has negative size", []model.ObjectRef{a, b, {Location: "c", Size: -1}}, nil, true, false},
		{"Error: lower final location cannot hide an earlier overlap", []model.ObjectRef{c, resized, a}, nil, true, false},
		{"Error: sorted location with changed size", []model.ObjectRef{a, b, c}, []model.ObjectRef{resized}, false, false},
		{"Error: sorted location with changed digest", []model.ObjectRef{a, b, c}, []model.ObjectRef{replaced}, false, false},
		{"Error: unlisted location inside range", []model.ObjectRef{a, c}, []model.ObjectRef{b}, false, false},
		{"Error: unlisted location after range", []model.ObjectRef{a, b}, []model.ObjectRef{c}, false, false},
	}
	large := make([]model.ObjectRef, listingLimit)
	for i := range large {
		large[i] = model.ObjectRef{Location: fmt.Sprintf("candidate/%04d", i), Size: int64(i)}
	}
	refs := immutable.NewSlice(large)
	high, low := immutable.NewSlice(large[listingLimit/2:]), immutable.NewSlice(large[:listingLimit/2])
	wrapped := sweepNominations(high, low)
	index, err := indexListing(t.Context(), high)
	if err != nil {
		t.Fatal(err)
	}
	index, err = extendListing(t.Context(), high, low, index)
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name string
		last model.ObjectRef
		want bool
	}{
		{"Success: distant final nomination", large[listingLimit-1], true},
		{"Error: same final location with different evidence", model.ObjectRef{Location: large[listingLimit-1].Location}, false},
		{"Error: missing interior location", model.ObjectRef{Location: "candidate/3000a"}, false},
		{"Error: missing location between the two ranges", model.ObjectRef{Location: "candidate/2047a"}, false},
	} {
		seal := immutable.NewSlice([]model.ObjectRef{large[1], test.last})
		if got := sealedSubset(refs, listingIndex{}, seal); got != test.want {
			t.Errorf("%s: subset match %t, want %t", test.name, got, test.want)
		}
		if got := sealedSubset(wrapped, index, seal); got != test.want {
			t.Errorf("%s: wrapped subset match %t, want %t", test.name, got, test.want)
		}
	}
	adjacent := large[2050]
	adjacent.Digest[0]++
	for _, last := range []model.ObjectRef{adjacent, {Location: "candidate/2049a"}} {
		seal := immutable.NewSlice([]model.ObjectRef{large[2048], large[2049], last})
		if sealedSubset(refs, listingIndex{}, seal) || sealedSubset(wrapped, index, seal) {
			t.Fatalf("accepted unlisted evidence after adjacent sparse matches: %v", last)
		}
	}
	for _, test := range tests {
		refs := immutable.NewSlice(test.refs)
		for split := 0; split <= len(test.refs); split++ {
			prefix := immutable.NewSlice(test.refs[:split])
			index, err := indexListing(t.Context(), prefix)
			if err == nil {
				index, err = extendListing(t.Context(), prefix, immutable.NewSlice(test.refs[split:]), index)
			}
			if (err != nil) != test.wantErr {
				t.Fatalf("%s at split %d: %v", test.name, split, err)
			}
			if err == nil && sealedSubset(refs, index, immutable.NewSlice(test.seal)) != test.wantMatched {
				t.Errorf("%s at split %d: unexpected seal selection", test.name, split)
			}
		}
	}
}

// TestListingSelectionOracle compares seal matching to exact reference membership across every ordering and split
// of four nominations. Each ordered seal may omit a nomination, include it unchanged, or substitute other evidence.
func TestListingSelectionOracle(t *testing.T) {
	t.Parallel()
	candidates := []model.ObjectRef{{Location: "a", Size: 1}, {Location: "a/0", Size: 2},
		{Location: "a0", Size: 3}, {Location: "b", Size: 4}}
	known := make(map[model.ObjectRef]bool, len(candidates))
	for _, ref := range candidates {
		known[ref] = true
	}
	order := append([]model.ObjectRef(nil), candidates...)
	var visit func(int)
	visit = func(at int) {
		if at < len(order) {
			for i := at; i < len(order); i++ {
				order[i], order[at] = order[at], order[i]
				visit(at + 1)
				order[i], order[at] = order[at], order[i]
			}
			return
		}
		for split := 0; split <= len(order); split++ {
			left, right := immutable.NewSlice(order[:split]), immutable.NewSlice(order[split:])
			idx, err := indexListing(t.Context(), left)
			if err != nil {
				t.Fatal(err)
			}
			idx, err = extendListing(t.Context(), left, right, idx)
			if err != nil {
				t.Fatal(err)
			}
			list := sweepNominations(left, right)
			for mask := range 1 << (2 * len(candidates)) {
				var seal []model.ObjectRef
				for i, ref := range candidates {
					switch mask >> (2 * i) & 3 {
					case 0:
						continue
					case 2:
						ref.Size++
					case 3:
						ref.Digest[0]++
					}
					seal = append(seal, ref)
				}
				want := len(seal) != 0
				for _, ref := range seal {
					want = want && known[ref]
				}
				if got := sealedSubset(list, idx, immutable.NewSlice(seal)); got != want {
					t.Fatalf("order %v split %d seal %v: matched %t, want %t", order, split, seal, got, want)
				}
			}
		}
	}
	visit(0)
}

// BenchmarkRepeatedNomination measures refusal when only the last two locations of a full listing coincide.
func BenchmarkRepeatedNomination(b *testing.B) {
	list := make([]model.ObjectRef, listingLimit)
	for i := range list {
		list[i].Location = fmt.Sprintf("candidate/%04d", i)
	}
	list[len(list)-1] = list[len(list)-2]
	refs := immutable.NewSlice(list)
	b.ReportAllocs()
	for b.Loop() {
		if _, err := indexListing(b.Context(), refs); err == nil {
			b.Fatal("accepted repeated location")
		}
	}
}

// BenchmarkFirstNominationRepeat measures refusal when the last location returns to the start of an ordered prefix.
func BenchmarkFirstNominationRepeat(b *testing.B) {
	list := make([]model.ObjectRef, listingLimit)
	for i := range list {
		list[i].Location = fmt.Sprintf("candidate/%04d", i)
	}
	list[len(list)-1].Location = list[0].Location
	list[len(list)-1].Size = 1
	refs := immutable.NewSlice(list)
	b.ReportAllocs()
	for b.Loop() {
		if _, err := indexListing(b.Context(), refs); err == nil {
			b.Fatal("accepted repeated first location")
		}
	}
}

// BenchmarkListingBoundaryRepeat measures refusal when a sorted prefix ends at an unordered suffix's first location.
func BenchmarkListingBoundaryRepeat(b *testing.B) {
	list := make([]model.ObjectRef, listingLimit)
	for i := range list {
		list[i].Location = fmt.Sprintf("candidate/%04d", i)
	}
	prefix := immutable.NewSlice(list[:listingLimit-2])
	last := list[listingLimit-3]
	suffix := immutable.NewSlice([]model.ObjectRef{last, {Location: "a"}})
	ctx := b.Context()
	idx, err := indexListing(ctx, prefix)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		if _, err := extendListing(ctx, prefix, suffix, idx); err == nil {
			b.Fatal("accepted repeated boundary")
		}
	}
}

// BenchmarkListingDescentRepeat measures a result listing whose first descent revisits an interior managed location.
func BenchmarkListingDescentRepeat(b *testing.B) {
	list := make([]model.ObjectRef, listingLimit-2)
	for i := range list {
		list[i].Location = fmt.Sprintf("candidate/%04d", i)
	}
	prefix := immutable.NewSlice(list)
	repeat := list[len(list)/2]
	repeat.Size++
	suffix := immutable.NewSlice([]model.ObjectRef{{Location: "result/z"}, repeat})
	ctx := b.Context()
	idx, err := indexListing(ctx, prefix)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		if _, err := extendListing(ctx, prefix, suffix, idx); err == nil {
			b.Fatal("accepted repeated managed location")
		}
	}
}

// BenchmarkSparseSealMatch measures only the post-fence match of two distant entries in a full ordered inventory.
func BenchmarkSparseSealMatch(b *testing.B) {
	list := make([]model.ObjectRef, listingLimit)
	for i := range list {
		list[i] = model.ObjectRef{Location: fmt.Sprintf("candidate/%04d", i), Size: int64(i)}
	}
	refs := immutable.NewSlice(list)
	seal := immutable.NewSlice([]model.ObjectRef{list[listingLimit/2], list[listingLimit-1]})
	b.ReportAllocs()
	for b.Loop() {
		if !sealedSubset(refs, listingIndex{}, seal) {
			b.Fatal("valid subset refused")
		}
	}
}

// BenchmarkSparseClusteredSeal measures a small seal selecting a contiguous interior run of a full ordered listing.
func BenchmarkSparseClusteredSeal(b *testing.B) {
	list := make([]model.ObjectRef, listingLimit)
	for i := range list {
		list[i] = model.ObjectRef{Location: fmt.Sprintf("candidate/%04d", i), Size: int64(i)}
	}
	refs := immutable.NewSlice(list)
	seal := immutable.NewSlice(list[2048:2112])
	b.ReportAllocs()
	for b.Loop() {
		if !sealedSubset(refs, listingIndex{}, seal) {
			b.Fatal("valid subset refused")
		}
	}
}

// BenchmarkPartitionSelection measures validation and matching of one ordered listing with a half-size seal.
func BenchmarkPartitionSelection(b *testing.B) {
	list := make([]model.ObjectRef, listingLimit)
	var subset []model.ObjectRef
	for i := range list {
		list[i] = model.ObjectRef{Location: fmt.Sprintf("candidate/%04d", i), Size: int64(i)}
		if i%2 == 1 {
			subset = append(subset, list[i])
		}
	}
	refs, sealed := immutable.NewSlice(list), immutable.NewSlice(subset)
	for _, mode := range []string{"indexed", "ordered"} {
		b.Run(mode, func(b *testing.B) {
			ctx := b.Context()
			b.ReportAllocs()
			for b.Loop() {
				var index listingIndex
				var err error
				if mode == "ordered" {
					index, err = indexListing(ctx, refs)
				} else {
					index.positions = make(map[string]int, refs.Len())
					err = addObservations(ctx, index.positions, refs)
				}
				if err != nil || !sealedSubset(refs, index, sealed) {
					b.Fatalf("listing or seal refused: %v", err)
				}
			}
		})
	}
}

// BenchmarkSealedSubset compares validation and seal matching for two ordered listings whose concatenation
// stays sorted, wraps once between disjoint ranges, or interleaves. Fixture assembly is outside the timed section.
func BenchmarkSealedSubset(b *testing.B) {
	left, right, sorted := make([]model.ObjectRef, 2048), make([]model.ObjectRef, 2048), make([]model.ObjectRef, 4096)
	for i := range sorted {
		ref := model.ObjectRef{Location: fmt.Sprintf("candidate/%04d", i), Size: int64(i)}
		sorted[i] = ref
		if i%2 == 0 {
			left[i/2] = ref
		} else {
			right[i/2] = ref
		}
	}
	sealed := immutable.NewSlice(sorted)
	for _, mode := range []string{"interleaved", "ordered", "wrapped"} {
		b.Run(mode, func(b *testing.B) {
			tables, results := immutable.NewSlice(left), immutable.NewSlice(right)
			if mode == "ordered" {
				tables, results = immutable.NewSlice(sorted[:2048]), immutable.NewSlice(sorted[2048:])
			} else if mode == "wrapped" {
				tables, results = immutable.NewSlice(sorted[2048:]), immutable.NewSlice(sorted[:2048])
			}
			refs := sweepNominations(tables, results)
			ctx := b.Context()
			b.ReportAllocs()
			for b.Loop() {
				nominated, err := indexListing(ctx, tables)
				if err != nil {
					b.Fatal(err)
				}
				nominated, err = extendListing(ctx, tables, results, nominated)
				if err != nil || !sealedSubset(refs, nominated, sealed) {
					b.Fatalf("valid subset refused: %v", err)
				}
			}
		})
	}
}

// BenchmarkSparseListing measures extending a validated ordered inventory with two interleaved locations.
func BenchmarkSparseListing(b *testing.B) {
	list := make([]model.ObjectRef, listingLimit-2)
	for i := range list {
		list[i].Location = fmt.Sprintf("%05d", 2*i)
	}
	large := immutable.NewSlice(list)
	small := immutable.NewSlice([]model.ObjectRef{{Location: "04001"}, {Location: "08001"}})
	for _, firstLarge := range []bool{true, false} {
		b.Run(fmt.Sprintf("large-first=%t", firstLarge), func(b *testing.B) {
			a, c := large, small
			if !firstLarge {
				a, c = c, a
			}
			b.ReportAllocs()
			for b.Loop() {
				if _, err := extendListing(b.Context(), a, c, listingIndex{}); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkSweepNominations measures the inventory passed to one fence at the 4096-object sweep limit.
func BenchmarkSweepNominations(b *testing.B) {
	for _, tables := range []int{0, 2048, 4096} {
		b.Run(fmt.Sprintf("%d-tables", tables), func(b *testing.B) {
			managed := immutable.NewSlice(make([]model.ObjectRef, tables))
			results := immutable.NewSlice(make([]model.ObjectRef, 4096-tables))
			b.ReportAllocs()
			for b.Loop() {
				runtime.KeepAlive(sweepNominations(managed, results))
			}
		})
	}
}

// TestSealRunBoundary checks a long sorted run that straddles the smallest competing head. A skip may
// land on a shared location, including the last one in the run, but must leave it available for comparison.
func TestSealRunBoundary(t *testing.T) {
	t.Parallel()
	long := make([]model.ObjectRef, 256)
	for i := range long {
		long[i].Location = fmt.Sprintf("%04d", 2*i)
	}
	for _, test := range []struct {
		name    string
		key     int
		wantErr bool
	}{
		{"Success: competitor between run elements", 255, false},
		{"Error: equal at probe", 64, true},
		{"Error: equal inside run", 256, true},
		{"Error: equal at end of run", 510, true},
	} {
		plans := []catalog.DeletionFence{
			{Objects: immutable.NewSlice(long)},
			{Objects: immutable.NewSlice([]model.ObjectRef{{Location: fmt.Sprintf("%04d", test.key)}})},
		}
		plans = append(plans, catalog.DeletionFence{Objects: immutable.NewSlice([]model.ObjectRef{{Location: "9999"}})})
		for _, count := range []int{2, 3} {
			err := checkSealLocations(t.Context(), immutable.NewSlice(plans[:count]))
			if (err != nil) != test.wantErr || test.wantErr && !errors.Is(err, errors.ErrPermanent) {
				t.Errorf("%s (%d seals): %v", test.name, count, err)
			}
		}
	}
}

// TestSealLocationMerge checks interleaved sorted inventories and a shared location reached as another seal empties.
// The objects at the shared location have different sizes, which must not make them distinct candidates.
func TestSealLocationMerge(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name    string
		keys    [][]int
		wantErr bool
	}{
		{"Success: interleaved seals ending in different orders", [][]int{{4, 6}, {1, 3, 5, 8}, {2, 7}}, false},
		{"Success: separate ranges in unordered plans", [][]int{{7, 8, 9}, {1, 2, 3}, {4, 5, 6}}, false},
		{"Success: rotated descending ranges", [][]int{{3, 4}, {1, 2}, {7, 8}, {5, 6}}, false},
		{"Error: descending rotation shares a closing endpoint", [][]int{{3, 5}, {1, 2}, {7, 8}, {5, 6}}, true},
		{"Error: rotated ranges touch across the final boundary", [][]int{{5, 6}, {8, 9}, {1, 2}, {3, 5}}, true},
		{"Error: a second break conceals a duplicate", [][]int{{5, 6}, {8, 9}, {2, 4}, {1, 2}}, true},
		{"Error: final range overlaps first after two separated boundaries", [][]int{{1, 2}, {4, 5}, {7, 8}, {2, 3}}, true},
		{"Error: ranges touch at an endpoint", [][]int{{6, 8}, {1, 2, 3}, {3, 4, 5}}, true},
		{"Error: right heap child overlaps inside the first range", [][]int{{1, 3, 5}, {7, 9}, {3, 6}}, true},
		{"Error: shared interior location", [][]int{{4, 6}, {1, 3, 5, 8}, {2, 5, 7}}, true},
		{"Error: final remaining cursor starts at the last popped location", [][]int{{4, 8}, {1, 3, 5, 8}, {2, 7}}, true},
		{"Success: eight unordered seals outlive different siblings", [][]int{{7}, {4}, {2}, {1, 9}, {6}, {3}, {8}, {5}}, false},
		{"Error: late conflict after several seals exhaust", [][]int{{7}, {4}, {2, 9}, {1, 9}, {6}, {3}, {8}, {5}}, true},
	} {
		var plans []catalog.DeletionFence
		for i, keys := range test.keys {
			var refs []model.ObjectRef
			for _, k := range keys {
				refs = append(refs, model.ObjectRef{Location: fmt.Sprint(k), Size: int64(i)})
			}

			plans = append(plans, catalog.DeletionFence{Objects: immutable.NewSlice(refs)})
		}
		err := checkSealLocations(t.Context(), immutable.NewSlice(plans))
		if (err != nil) != test.wantErr || test.wantErr && !errors.Is(err, errors.ErrPermanent) {
			t.Errorf("%s: %v", test.name, err)
		}
	}
}

// TestSealLocationSubsets checks every ordered triple of nonempty subsets of four locations. The oracle uses
// only set intersection, independent of cursor order, range comparisons and heap merging. This checks candidate
// conflicts before completion, not the provenance of any fence or the safety of physical deletion.
func TestSealLocationSubsets(t *testing.T) {
	t.Parallel()
	const sets = 1 << 4
	var seals [3][sets]catalog.DeletionFence
	for owner := range seals {
		for mask := 1; mask < sets; mask++ {
			var refs []model.ObjectRef
			for bit, loc := range []string{"a", "a/b", "b", "c"} {
				if mask&(1<<bit) != 0 {
					refs = append(refs, model.ObjectRef{Location: loc, Size: int64(owner)})
				}
			}
			seals[owner][mask].Objects = immutable.NewSlice(refs)
		}
	}
	for a := 1; a < sets; a++ {
		for b := 1; b < sets; b++ {
			for c := 1; c < sets; c++ {
				plans := immutable.NewSlice([]catalog.DeletionFence{seals[0][a], seals[1][b], seals[2][c]})
				wantErr := a&b|a&c|b&c != 0
				err := checkSealLocations(t.Context(), plans)
				if (err != nil) != wantErr || wantErr && !errors.Is(err, errors.ErrPermanent) {
					t.Fatalf("location sets %04b/%04b/%04b: want conflict %t, got %v", a, b, c, wantErr, err)
				}
			}
		}
	}
}

// TestSealLocationLongRun checks every key and gap of a long sorted seal against a competing singleton.
// A third seal splits the run; varying plan order exercises the same conflicts independent of heap position.
func TestSealLocationLongRun(t *testing.T) {
	t.Parallel()
	ref := func(k int, size int64) model.ObjectRef {
		return model.ObjectRef{Location: fmt.Sprintf("candidate/%03d", k), Size: size}
	}
	var run []model.ObjectRef
	for i := range 128 {
		run = append(run, ref(2*i, 1))
	}
	long := catalog.DeletionFence{Objects: immutable.NewSlice(run)}
	middle := catalog.DeletionFence{Objects: immutable.NewSlice([]model.ObjectRef{ref(127, 2)})}
	for k := 0; k <= 255; k++ {
		probe := catalog.DeletionFence{Objects: immutable.NewSlice([]model.ObjectRef{ref(k, 3)})}
		for _, order := range [][]catalog.DeletionFence{{long, middle, probe}, {probe, long, middle}, {long, probe, middle}} {
			err := checkSealLocations(t.Context(), immutable.NewSlice(order))
			wantErr := k%2 == 0 || k == 127
			if (err != nil) != wantErr || wantErr && !errors.Is(err, errors.ErrPermanent) {
				t.Fatalf("probe %d, seal sizes %d/%d/%d: want conflict %t, got %v", k,
					order[0].Objects.Get(0).Size, order[1].Objects.Get(0).Size, order[2].Objects.Get(0).Size, wantErr, err)
			}
		}
	}
}

// BenchmarkSealLocations compares grouped and rotated ranges in either direction with overlapping seal layouts.
func BenchmarkSealLocations(b *testing.B) {
	for _, layout := range []string{"grouped", "rotated", "reverse-rotated", "blocks", "interleaved", "interleaved-pair", "narrow-pair"} {
		b.Run(layout, func(b *testing.B) {
			var plans []catalog.DeletionFence
			count := 4
			if layout == "interleaved-pair" || layout == "narrow-pair" {
				count = 2
			}
			for i := range count {
				refs := make([]model.ObjectRef, 4096)
				for j := range refs {
					k := len(refs)*i + j
					switch layout {
					case "rotated":
						k = len(refs)*((i+2)%4) + j
					case "reverse-rotated":
						k = len(refs)*((5-i)%4) + j
					case "blocks":
						k = (j/128*4+i)*128 + j%128
					case "interleaved", "interleaved-pair":
						k = j*count + i
					case "narrow-pair":
						k = 2*j + (2*len(refs)-3)*i
					}
					refs[j].Location = fmt.Sprintf("candidate/%05d", k)
				}
				plans = append(plans, catalog.DeletionFence{Objects: immutable.NewSlice(refs)})
			}
			inventory := immutable.NewSlice(plans)
			ctx := b.Context()
			b.ReportAllocs()
			for b.Loop() {
				if err := checkSealLocations(ctx, inventory); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// TestSealLocationAllocations runs serially because AllocsPerRun measures process-wide allocations. Both fixtures
// require the heap merge, and each seal stays active until the last four candidates.
func TestSealLocationAllocations(t *testing.T) {
	ctx := t.Context()
	measure := func(n int) float64 {
		var plans []catalog.DeletionFence
		for i := range 4 {
			refs := make([]model.ObjectRef, n)
			for j := range refs {
				refs[j].Location = fmt.Sprintf("candidate/%05d", 4*j+i)
			}
			plans = append(plans, catalog.DeletionFence{Objects: immutable.NewSlice(refs)})
		}
		inventory := immutable.NewSlice(plans)
		return testing.AllocsPerRun(5, func() {
			if err := checkSealLocations(ctx, inventory); err != nil {
				t.Fatal(err)
			}
		})
	}
	if small, large := measure(2), measure(4096); large > small+4 {
		t.Errorf("four interleaved seals: %.0f allocations with two candidates each, %.0f with 4096", small, large)
	}
}
