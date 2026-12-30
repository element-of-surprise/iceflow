package catalog

import (
	"strings"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
)

// TestGCRecordFit counts the root and every occurrence, even when thousands of candidates share one object.
// A canceled fit is not evidence that the record is too large.
func TestGCRecordFit(t *testing.T) {
	t.Parallel()
	shared := &storage.Candidate{Object: &storage.Object{}}
	list := make([]*storage.Candidate, maxMessages)
	for i := range list {
		list[i] = shared
	}
	// One root, one bare candidate and two messages per remaining candidate.
	list[0] = &storage.Candidate{}
	for _, test := range []struct {
		name  string
		ctx   context.Context
		count int
		want  pb.ErrorKind
	}{
		{"Success: root and nested candidates exactly fit", t.Context(), maxMessages / 2, 0},
		{"Error: nested object exhausts count before byte sizing", t.Context(), maxMessages/2 + 1, pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{"Error: wide candidate list cannot fit under the root", t.Context(), maxMessages, pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{"Error: already canceled small record", canceled(t), 1, pb.ErrorKind_ERROR_KIND_CANCELED},
		{"Error: cancellation observed during a nested count", newCancelOnSecondCheck(t), maxMessages/2 + 1, pb.ErrorKind_ERROR_KIND_CANCELED},
	} {
		err := fits(test.ctx, "candidates", &storage.CandidatesRecord{Candidates: list[:test.count]})
		if (err != nil) != (test.want != 0) || err != nil && errors.Details(err).GetKind() != test.want {
			t.Errorf("%s: got %v; want %s", test.name, err, test.want)
		}
	}
}

// TestGCRecordFitBytes charges every encoded prefix after the root fits the message budget. The fixtures share
// string storage; checking the byte ceiling neither encodes the record nor validates prefix syntax or ordering.
func TestGCRecordFitBytes(t *testing.T) {
	t.Parallel()
	const frame = 1 << 16
	prefix := strings.Repeat("a", frame-4) // one tag byte and three length bytes
	prefixes := make([]string, maxRecordBytes/frame)
	for i := range prefixes {
		prefixes[i] = prefix
	}
	for _, test := range []struct {
		name    string
		extra   string
		wantErr bool
	}{
		{"Success: prefix frames exactly fill the byte budget", "", false},
		{"Error: one extra byte in the last prefix exceeds the ceiling", "b", true},
	} {
		prefixes[len(prefixes)-1] = prefix + test.extra
		err := fits(t.Context(), "roots", &storage.RootsRecord{OutputPrefixes: prefixes})
		if (err != nil) != test.wantErr || err != nil && errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED {
			t.Errorf("%s: unexpected preflight result: %v", test.name, err)
		}
	}
}

// BenchmarkGCRecordFitWide measures refusal of a candidate list whose length alone exceeds the remaining count.
func BenchmarkGCRecordFitWide(b *testing.B) {
	r := &storage.CandidatesRecord{Candidates: make([]*storage.Candidate, maxMessages)}
	c := &storage.Candidate{Object: &storage.Object{}}
	for i := range r.Candidates {
		r.Candidates[i] = c
	}
	ctx := b.Context()
	b.ReportAllocs()
	for b.Loop() {
		if err := fits(ctx, "candidates", r); err == nil {
			b.Fatal("over-limit candidate list was accepted")
		}
	}
}
