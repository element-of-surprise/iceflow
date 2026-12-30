package catalog

import (
	"crypto/sha256"
	"math"
	"strings"
	"testing"
	"uuid"

	"github.com/element-of-surprise/iceflow/proto/dispatch"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// TestTerminalReceiptBytes compares the projection with actual receipt wire lengths at independent condition
// and body encoding boundaries. The large arithmetic-only case must need neither a 64 MiB body nor a 4 GiB tag.
func TestTerminalReceiptBytes(t *testing.T) {
	t.Parallel()
	fields := (&dispatch.AttemptTerminal{}).ProtoReflect().Descriptor().Fields()
	shape := []struct {
		name protoreflect.Name
		kind protoreflect.Kind
	}{
		{"operation_id", protoreflect.StringKind}, {"if_match", protoreflect.StringKind}, {"body", protoreflect.BytesKind},
		{"sha256", protoreflect.BytesKind}, {"observed", protoreflect.BoolKind},
	}
	if fields.Len() != len(shape) {
		t.Fatalf("receipt schema has %d fields; funding projects %d", fields.Len(), len(shape))
	}
	for i, field := range shape {
		f := fields.ByNumber(protoreflect.FieldNumber(i + 1))
		if f == nil || f.Name() != field.name || f.Kind() != field.kind || f.HasPresence() || f.IsList() || f.IsMap() {
			t.Fatalf("receipt field %d no longer has the projected wire shape", i+1)
		}
	}
	tests := []struct {
		name        string
		body, match uint32
		wantErr     errors.Type
	}{
		{"Success: minimum nonempty body and quoted condition", 1, 2, 0},
		{"Success: condition below varint boundary", 128, 127, 0},
		{"Success: body below varint boundary", 127, 128, 0},
		{"Success: body and condition cross different length prefixes", 16384, 128, 0},
		{"Success: body immediately below three-byte length prefix", 16383, 128, 0},
		{"Success: body needs a four-byte length prefix", 1 << 21, 18, 0},
		{"Success: compact target but condition alone fills v1 root", 128, slotLimit, 0},
		{"Success: receipt exactly at protobuf message ceiling", maxRecordBytes, math.MaxInt32 - maxRecordBytes - 85, 0},
		{"Error: receipt one byte past protobuf message ceiling", maxRecordBytes, math.MaxInt32 - maxRecordBytes - 84, errors.TypeUnsupportedOperation},
		{"Error: condition alone cannot fit in a message", maxRecordBytes, math.MaxUint32, errors.TypeUnsupportedOperation},
		{"Error: no possible terminal body", 0, 18, errors.TypeInvalidArgument},
		{"Error: body exceeds catalog encoding ceiling", maxRecordBytes + 1, 18, errors.TypeInvalidArgument},
		{"Error: no declared condition bound", 64, 0, errors.TypeInvalidArgument},
		{"Error: no strong version fits", 64, 1, errors.TypeInvalidArgument},
		{"Error: canceled projection", 64, 18, errors.TypeCanceled},
	}
	for _, test := range tests {
		ctx := t.Context()
		if test.wantErr == errors.TypeCanceled {
			stopped, cancel := context.WithCancel(ctx)
			cancel()
			ctx = stopped
		}
		got, err := terminalReceiptBytes(ctx, test.body, test.match)
		if (err != nil) != (test.wantErr != 0) || err != nil && got != 0 {
			t.Errorf("%s: got %d bytes, err %v", test.name, got, err)
			continue
		}
		if err != nil {
			// A malformed length is not an unsupported wire size; cancellation is not a permanent format refusal.
			switch {
			case ctx.Err() != nil:
				if !errors.Is(err, context.Canceled) {
					t.Errorf("%s: wrong cancellation: %v", test.name, err)
				}
			case kindOf(err) != test.wantErr:
				t.Errorf("%s: wrong length refusal: %v", test.name, err)
			}
			continue
		}
		if test.body == maxRecordBytes {
			// Four 1-byte tags, 1+5+4+1 length bytes, 36 UUID bytes, 32 hash bytes and a 2-byte bool.
			if got != math.MaxInt32 {
				t.Errorf("%s: got %d bytes, want %d", test.name, got, math.MaxInt32)
			}
			continue
		}
		tag := blob.ETag(`"` + strings.Repeat("x", int(test.match)-2) + `"`)
		if !tag.Valid() {
			t.Fatalf("%s: fixture ETag syntax is invalid", test.name)
		}
		body := make([]byte, test.body)
		sum := sha256.Sum256(body)
		wire, err := proto.Marshal(&dispatch.AttemptTerminal{OperationId: uuid.New().String(), IfMatch: string(tag), Body: body, Sha256: sum[:], Observed: true})
		if err != nil || got != int64(len(wire)) {
			t.Errorf("%s: projected %d bytes, encoded %d: %v", test.name, got, len(wire), err)
		}
		if test.match == slotLimit && got <= slotLimit {
			t.Errorf("%s: receipt alone should exceed the whole v1 root ceiling", test.name)
		}
	}
}
