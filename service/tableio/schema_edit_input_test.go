package tableio

import (
	"strings"
	"testing"

	ice "github.com/apache/iceberg-go"
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// TestSchemaEditInput checks caller-controlled field identity and text before either editor requires catalog admission.
func TestSchemaEditInput(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	r := MetadataRead{Record: model.NewObjectKey("selected", [32]byte{})}
	invalid, full := pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED
	tests := []struct {
		name        string
		id          int32
		label, doc  string
		add, rename pb.ErrorKind
	}{
		{"Success: last user ID with Unicode name", ice.MaxStructFieldID, "naïve", "μs", 0, 0},
		{"Error: reserved field ID", ice.MaxStructFieldID + 1, "id", "", invalid, invalid},
		{"Error: empty label", 1, "", "", invalid, invalid},
		{"Error: name is not UTF-8", 1, "\xff", "", invalid, invalid},
		{"Error: documentation is not UTF-8", 1, "a", "\xff", invalid, 0},
		{"Error: combined text cannot fit in a schema", 1, "ab", strings.Repeat("x", flatLimit-1), full, 0},
	}

	for _, test := range tests {
		field := &pb.Field{Id: test.id, Name: test.label, Documentation: test.doc,
			Type: &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_STRING}}}
		a := AddColumnArgs{Field: field, TimestampMS: 1}
		b := RenameColumnArgs{FieldID: test.id, Name: test.label, TimestampMS: 1}
		if err := a.validate(ctx, r); (err != nil) != (test.add != 0) || err != nil && errors.Details(err).GetKind() != test.add {
			t.Errorf("%s: ADD returned %v", test.name, err)
		}
		if err := b.validate(ctx, r); (err != nil) != (test.rename != 0) || err != nil && errors.Details(err).GetKind() != test.rename {
			t.Errorf("%s: RENAME returned %v", test.name, err)
		}
	}
}

// TestAddPrimitive distinguishes an absent scalar selection from an undeclared protobuf enum number before a read.
func TestAddPrimitive(t *testing.T) {
	t.Parallel()
	r := MetadataRead{Record: model.NewObjectKey("selected", [32]byte{})}
	tests := []struct {
		name string
		typ  pb.PrimitiveType
		want pb.ErrorKind
	}{
		{"Success: declared binary type", pb.PrimitiveType_PRIMITIVE_TYPE_BINARY, 0},
		{"Error: unspecified scalar", pb.PrimitiveType_PRIMITIVE_TYPE_UNSPECIFIED, pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION},
		{"Error: unknown scalar", pb.PrimitiveType(1000), pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
	}
	for _, test := range tests {
		field := &pb.Field{Id: 1, Name: "payload", Type: &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: test.typ}}}
		err := checkAddField(t.Context(), r, field)
		if (err != nil) != (test.want != 0) || err != nil && errors.Details(err).GetKind() != test.want {
			t.Errorf("%s: got %v", test.name, err)
		}
	}
}
