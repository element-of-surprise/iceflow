package model_test

import (
	"math"
	"slices"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// TestBatchCursorPagePrefixes compares each result with independently serialized candidate prefixes, including
// byte ceilings between valid pages and offsets where only an empty terminal page is possible.
func TestBatchCursorPagePrefixes(t *testing.T) {
	t.Parallel()
	w := binaryBatch()
	w.Rows = append(w.Rows, &pb.Row{Values: []*pb.Scalar{binary(make([]byte, 128)...)}}, w.Rows[0])
	b, err := model.FreezeBatch(t.Context(), w)
	if err != nil {
		t.Fatal(err)
	}
	for _, number := range []uint64{0, 127, 128, math.MaxUint64} {
		for offset := 0; offset <= len(w.Rows); offset++ {
			var sizes []int
			for end := offset; end <= len(w.Rows); end++ {
				page := &pb.FetchCursorResponse{Page: number, Batch: &pb.Batch{Schema: w.Schema, Rows: w.Rows[offset:end]}, Eof: end == len(w.Rows)}
				raw, err := page.MarshalVT()
				if err != nil {
					t.Fatal(err)
				}
				sizes = append(sizes, len(raw))
			}
			for limit := 1; limit <= len(w.Rows)+1; limit++ {
				for budget := 1; budget <= sizes[len(sizes)-1]+1; budget++ {
					want := -1
					for n, size := range sizes {
						last := offset+n == len(w.Rows)
						if n <= limit && size <= budget && (last || n > 0 && number < math.MaxUint64) {
							want = n
						}
					}
					got, eof, err := b.CursorPage(t.Context(), offset, number, limit, int64(budget))
					if want < 0 {
						e, ok := errors.AsType[errors.Error](err)
						if !ok || e.Type != errors.TypeResourceExhausted || eof || got != (model.Batch{}) {
							t.Fatalf("offset=%d page=%d rows=%d bytes=%d: expected capacity refusal; got EOF=%t err=%v", offset, number, limit, budget, eof, err)
						}
						continue
					}
					expected := &pb.Batch{Schema: w.Schema, Rows: w.Rows[offset : offset+want]}
					if err != nil || eof != (offset+want == len(w.Rows)) || !got.Wire().EqualVT(expected) {
						t.Fatalf("offset=%d page=%d rows=%d bytes=%d: expected %d rows; got %d EOF=%t err=%v", offset, number, limit, budget, want, got.NumRows(), eof, err)
					}
				}
			}
		}
	}
}

// BenchmarkCursorFinalRowLimit measures refusing a final page whose row bound alone rules out completion.
func BenchmarkCursorFinalRowLimit(b *testing.B) {
	w := binaryBatch()
	w.Rows = slices.Repeat(w.Rows, 512)
	input, err := model.FreezeBatch(b.Context(), w)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		if _, _, err := input.CursorPage(b.Context(), 0, math.MaxUint64, len(w.Rows)-1, math.MaxInt64); err == nil {
			b.Fatal("accepted nonterminal final page")
		}
	}
}

// TestWindowDeliveryCancellation ends the context at handoff, after all earlier size and row checks succeeded.
// Neither row-local projection nor cursor pagination may receive rows or a terminal flag.
func TestWindowDeliveryCancellation(t *testing.T) {
	t.Parallel()
	b, err := model.FreezeBatch(t.Context(), binaryBatch())
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name        string
		offset, max int
		cursor      bool
	}{
		{"Error: full projection window", 0, 2, false},
		{"Error: partial projection window", 1, 1, false},
		{"Error: nonterminal cursor page", 0, 1, true},
		{"Error: complete cursor page", 0, 2, true},
		{"Error: typed empty EOF", 2, 1, true},
	}
	for _, test := range tests {
		child, cancel := context.WithCancel(t.Context())
		at := 2 // Entry, then delivery; CursorPage also checks before sizing each row.
		if test.cursor {
			at += min(test.max, b.NumRows()-test.offset)
		}
		cut := &partitionCut{Context: child, cancel: cancel, remaining: at}
		var got model.Batch
		var eof bool
		if test.cursor {
			got, eof, err = b.CursorPage(cut, test.offset, 0, test.max, 4096)
		} else {
			got, err = b.RowWindow(cut, test.offset, test.max)
		}
		cancel()
		if got != (model.Batch{}) || eof || !errors.Is(err, context.Canceled) {
			t.Errorf("%s: rows=%d EOF=%t err=%v", test.name, got.NumRows(), eof, err)
		}
	}
}

// TestBatchCursorPage measures exact protobuf envelopes across length and page-number varint boundaries.
// The final row and a typed empty EOF must count the terminal flag. The last representable page must be terminal.
func TestBatchCursorPage(t *testing.T) {
	t.Parallel()
	w := binaryBatch()
	w.Rows[0].Values[0] = binary(make([]byte, 128)...)
	b, err := model.FreezeBatch(t.Context(), w)
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name           string
		offset, end    int
		number         uint64
		short, wantErr bool
	}{
		{"Success: exact nonterminal page exceeding one length octet", 0, 1, 128, false, false},
		{"Error: first row one byte too large", 0, 1, 128, true, true},
		{"Success: both rows including terminal flag", 0, 2, 127, false, false},
		{"Success: one byte short of EOF leaves final row for next page", 0, 2, 127, true, false},
		{"Error: final row one byte too large", 1, 2, 128, true, true},
		{"Success: exact typed empty EOF", 2, 2, 128, false, false},
		{"Error: typed empty EOF one byte too large", 2, 2, 128, true, true},
		{"Success: last page number holds all remaining rows", 0, 2, math.MaxUint64, false, false},
		{"Error: no page number left for the displaced final row", 0, 2, math.MaxUint64, true, true},
		{"Success: typed empty EOF at last page number", 2, 2, math.MaxUint64, false, false},
	}
	for _, test := range tests {
		expected := &pb.FetchCursorResponse{Page: test.number, Eof: test.end == len(w.Rows),
			Batch: &pb.Batch{Schema: w.Schema, Rows: w.Rows[test.offset:test.end]}}
		raw, err := expected.MarshalVT()
		if err != nil {
			t.Fatal(test.name, err)
		}
		limit := int64(len(raw))
		if test.short {
			limit--
		}
		got, eof, err := b.CursorPage(t.Context(), test.offset, test.number, 4, limit)
		if test.wantErr {
			e, ok := errors.AsType[errors.Error](err)
			if !ok || e.Type != errors.TypeResourceExhausted || eof || got != (model.Batch{}) {
				t.Fatal(test.name, err)
			}
			continue
		}
		if test.short {
			expected.Batch.Rows = w.Rows[test.offset : test.end-1]
			expected.Eof = false
		}
		if err != nil || eof != expected.Eof || !got.Wire().EqualVT(expected.Batch) {
			t.Fatal(test.name, err)
		}
	}
}
