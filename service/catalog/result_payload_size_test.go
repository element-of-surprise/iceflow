package catalog

import (
	"bytes"
	"strings"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
	"google.golang.org/protobuf/proto"
)

// TestResultPayloadBudget checks both aggregate bounds for repeated occurrences of one frozen batch. The byte
// oracle is the actual persisted encoding, including each nested length prefix and the attempt's header.
func TestResultPayloadBudget(t *testing.T) {
	t.Parallel()
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_BINARY}}
	wire := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "payload", Type: typ}}},
		Rows: []*pb.Row{{Values: []*pb.Scalar{{Type: typ, Value: &pb.Scalar_Binary{Binary: make([]byte, 128)}}}}}}
	b, err := model.FreezeBatch(t.Context(), wire)
	if err != nil {
		t.Fatal(err)
	}
	r := &storage.ResultPayload{FormatVersion: 1, TransactionId: strings.Repeat("a", 64), AttemptId: 1,
		RequestDigest: strings.Repeat("b", 64), Results: []*pb.Batch{wire, wire}}
	want, err := proto.Marshal(r)
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name        string
		rows, bytes int64
		wantErr     bool
	}{
		{"Success: combined result fits exactly", 2, int64(len(want)), false},
		{"Error: second occurrence exceeds byte budget", 2, int64(len(want)) - 1, true},
		{"Error: second occurrence exceeds row budget", 1, int64(len(want)), true},
	} {
		s := Store{args: NewArgs{ResultRows: test.rows, ResultBytes: test.bytes}}
		p, got, err := s.resultPayload(t.Context(), model.TransactionID(r.TransactionId), 1, r.RequestDigest, immutable.NewSlice([]model.Batch{b, b}))
		if (err != nil) != test.wantErr || test.wantErr && (p != nil || got != nil || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED) ||
			!test.wantErr && (!proto.Equal(p, r) || !bytes.Equal(got, want)) {
			t.Fatalf("%s: got %d bytes, error %v", test.name, len(got), err)
		}
	}
}
