package adapter

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/sizes"
)

// BenchmarkObserveRead measures binary result conversion for the same payload spread across many rows or one.
func BenchmarkObserveRead(b *testing.B) {
	const snapshot = "00000000-0000-4000-8000-000000000001"
	expected, err := model.ParseSnapshotID(b.Context(), snapshot)
	if err != nil {
		b.Fatal(err)
	}
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_BINARY}}
	batch := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "payload", Type: typ}}}}
	reply := &pb.ExecuteTransactionResponse{Result: &pb.ExecutionResult{
		TransactionId: "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef", AttemptId: 1,
		State: &pb.ExecutionResult_ReadComplete{ReadComplete: &pb.ReadComplete{SnapshotId: snapshot}}, Results: []*pb.Batch{batch},
	}}
	for _, shape := range []struct {
		name string
		rows int
	}{{"64x4KiB", 64}, {"1x256KiB", 1}} {
		b.Run(shape.name, func(b *testing.B) {
			batch.Rows = nil
			for range shape.rows {
				cell := &pb.Scalar{Type: typ, Value: &pb.Scalar_Binary{Binary: make([]byte, 256*sizes.KiB/shape.rows)}}
				batch.Rows = append(batch.Rows, &pb.Row{Values: []*pb.Scalar{cell}})
			}
			b.ReportAllocs()
			for b.Loop() {
				if got, err := ObserveRead(b.Context(), expected, reply); err != nil || len(got.Rows) != len(batch.Rows) {
					b.Fatalf("observed %d rows: %v", len(got.Rows), err)
				}
			}
		})
	}
}

// TestObserveRead distinguishes NULL from empty text and a retained empty batch from an unavailable result.
// A successful observation survives reuse of the input. Unidentified or unrecognized receipts, unsupported columns
// and malformed or unrepresentable final rows cannot yield a partial observation.
func TestObserveRead(t *testing.T) {
	t.Parallel()
	text := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_STRING}}
	flag := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN}}
	base := &pb.ExecutionResult{TransactionId: "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef", AttemptId: 1,
		State: &pb.ExecutionResult_ReadComplete{ReadComplete: &pb.ReadComplete{
			SnapshotId: "00000000-0000-4000-8000-000000000001"}}, Results: []*pb.Batch{{
			Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "a", Type: text}, {Label: "b", Type: flag}}},
			Rows: []*pb.Row{
				{Values: []*pb.Scalar{{Type: text, Value: &pb.Scalar_Text{}}, {Type: flag, Value: &pb.Scalar_Boolean{Boolean: true}}}},
				{Values: []*pb.Scalar{{Type: text, Value: &pb.Scalar_Null{Null: &pb.Null{}}}, {Type: flag, Value: &pb.Scalar_Boolean{}}}},
			},
		}}}
	const header = `{"operation":0,"columns":[{"name":"a","type":"string"},{"name":"b","type":"bool"}],"rows":`
	expected, err := model.ParseSnapshotID(t.Context(), base.GetReadComplete().SnapshotId)
	if err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte{0xd3, 0x1e, 0x90}, 1367)
	const firstMicro, lastMicro int64 = -62135596800000000, 253402300799999999
	timestampRows := func(first, second int64) func(*pb.ExecutionResult) {
		return func(r *pb.ExecutionResult) {
			typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMPTZ}}
			b := r.Results[0]
			b.Schema.Columns = []*pb.ResultColumn{{Label: "t", Type: typ}}
			for i, micros := range []int64{first, second} {
				b.Rows[i].Values = []*pb.Scalar{{Type: typ, Value: &pb.Scalar_Temporal{Temporal: micros}}}
			}
		}
	}
	for _, test := range []struct {
		name    string
		edit    func(*pb.ExecutionResult)
		want    string
		wantErr bool
	}{
		{"Success: NULL, empty text and PostgreSQL boolean spellings", nil, header + `[["","t"],[null,"f"]]}`, false},
		{"Success: genuinely empty rows", func(r *pb.ExecutionResult) { r.Results[0].Rows = nil }, header + `[]}`, false},
		{"Success: first and last civil UTC microseconds", timestampRows(firstMicro, lastMicro),
			`{"operation":0,"columns":[{"name":"t","type":"timestamptz"}],"rows":[["0001-01-01 00:00:00+00"],["9999-12-31 23:59:59.999999+00"]]}`, false},
		{"Error: last row one microsecond before year one", timestampRows(firstMicro, firstMicro-1), "", true},
		{"Error: last row one microsecond after year 9999", timestampRows(firstMicro, lastMicro+1), "", true},
		{"Success: numeric typmod, full precision, leading fractional zeros and NULL", func(r *pb.ExecutionResult) {
			typ := &pb.DataType{Kind: &pb.DataType_Decimal{Decimal: &pb.DecimalType{Precision: 38, Scale: 4}}}
			b := r.Results[0]
			b.Schema.Columns = []*pb.ResultColumn{{Label: "n", Type: typ}}
			b.Rows = []*pb.Row{
				{Values: []*pb.Scalar{{Type: typ, Value: &pb.Scalar_Decimal{Decimal: "12345678901234567890123456789012345670"}}}},
				{Values: []*pb.Scalar{{Type: typ, Value: &pb.Scalar_Decimal{Decimal: "-1"}}}},
				{Values: []*pb.Scalar{{Type: typ, Value: &pb.Scalar_Null{Null: &pb.Null{}}}}},
			}
		}, `{"operation":0,"columns":[{"name":"n","type":"numeric(38,4)"}],"rows":[["1234567890123456789012345678901234.5670"],["-0.0001"],[null]]}`, false},
		{"Success: PostgreSQL bytea hex, empty bytes and NULL", func(r *pb.ExecutionResult) {
			typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_BINARY}}
			b := r.Results[0]
			b.Schema.Columns = []*pb.ResultColumn{{Label: "payload", Type: typ}}
			b.Rows = []*pb.Row{
				{Values: []*pb.Scalar{{Type: typ, Value: &pb.Scalar_Binary{Binary: []byte{0xff, 0, 0xaa}}}}},
				{Values: []*pb.Scalar{{Type: typ, Value: &pb.Scalar_Binary{Binary: []byte{0x12, 0x34}}}}},
				{Values: []*pb.Scalar{{Type: typ, Value: &pb.Scalar_Binary{}}}},
				{Values: []*pb.Scalar{{Type: typ, Value: &pb.Scalar_Null{Null: &pb.Null{}}}}},
			}
		}, `{"operation":0,"columns":[{"name":"payload","type":"binary"}],"rows":[["\\xff00aa"],["\\x1234"],["\\x"],[null]]}`, false},
		{"Success: long bytea survives input reuse", func(r *pb.ExecutionResult) {
			typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_BINARY}}
			b := r.Results[0]
			b.Schema.Columns = []*pb.ResultColumn{{Label: "payload", Type: typ}}
			b.Rows = []*pb.Row{{Values: []*pb.Scalar{{Type: typ, Value: &pb.Scalar_Binary{Binary: bytes.Clone(payload)}}}}}
		}, `{"operation":0,"columns":[{"name":"payload","type":"binary"}],"rows":[["\\x` + hex.EncodeToString(payload) + `"]]}`, false},
		{"Error: expired payload", func(r *pb.ExecutionResult) { r.ResultExpired = true }, "", true},
		{"Error: unknown execution result field", func(r *pb.ExecutionResult) {
			r.ProtoReflect().SetUnknown([]byte{0x78, 1})
		}, "", true},
		{"Error: unknown completion field", func(r *pb.ExecutionResult) {
			r.GetReadComplete().ProtoReflect().SetUnknown([]byte{0x78, 1})
		}, "", true},
		{"Error: absent completion wrapper", func(r *pb.ExecutionResult) {
			r.State = (*pb.ExecutionResult_ReadComplete)(nil)
		}, "", true},
		{"Error: retained rows without a transaction", func(r *pb.ExecutionResult) { r.TransactionId = "" }, "", true},
		{"Error: transaction has noncanonical hex", func(r *pb.ExecutionResult) { r.TransactionId = "A" + r.TransactionId[1:] }, "", true},
		{"Error: retained rows with zero attempt", func(r *pb.ExecutionResult) { r.AttemptId = 0 }, "", true},
		{"Error: valid rows of a different snapshot", func(r *pb.ExecutionResult) {
			r.GetReadComplete().SnapshotId = "00000000-0000-4000-8000-000000000002"
		}, "", true},
		{"Error: completed receipt without rows or schema", func(r *pb.ExecutionResult) { r.Results = nil }, "", true},
		{"Error: malformed late row", func(r *pb.ExecutionResult) { r.Results[0].Rows[1].Values = nil }, "", true},
		{"Error: unsupported type even when empty", func(r *pb.ExecutionResult) {
			r.Results[0].Rows = nil
			r.Results[0].Schema.Columns[0].Type = &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT64}}
		}, "", true},
	} {
		r := base.CloneVT()
		if test.edit != nil {
			test.edit(r)
		}
		got, err := ObserveRead(t.Context(), expected, &pb.ExecuteTransactionResponse{Result: r})
		if (err != nil) != test.wantErr || test.wantErr && (got.Rows != nil || got.Columns != nil) {
			t.Fatalf("%s: partial or unexpected observation: %v, %v", test.name, got, err)
		}
		if !test.wantErr {
			r.Results[0].Schema.Columns[0].Label = "reused"
			if len(r.Results[0].Rows) > 0 {
				clear(r.Results[0].Rows[0].Values[0].GetBinary())
				r.Results[0].Rows[0].Values[0].Value = &pb.Scalar_Null{Null: &pb.Null{}}
			}
			wire, err := json.Marshal(got)
			if err != nil || string(wire) != test.want {
				t.Fatalf("%s: got %s, %v", test.name, wire, err)
			}
		}
		reply := &pb.ExecuteTransactionResponse{Result: base}
		reply.ProtoReflect().SetUnknown([]byte{0x78, 1})
		if got, err := ObserveRead(t.Context(), expected, reply); err == nil || got.Columns != nil || got.Rows != nil {
			t.Fatalf("unknown response field yielded %v, %v", got, err)
		}
	}
}
