package catalog

import (
	"encoding/hex"
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
)

// TestCPB1SharedName checks that CPB1 encodes each message by its own descriptor's fields when distinct descriptors
// share a full name.
func TestCPB1SharedName(t *testing.T) {
	t.Parallel()

	shared := func(fields ...string) protoreflect.MessageDescriptor {
		var fds []*descriptorpb.FieldDescriptorProto
		for i, name := range fields {
			fds = append(fds, &descriptorpb.FieldDescriptorProto{
				Name: proto.String(name), Number: proto.Int32(int32(i + 1)), JsonName: proto.String(name),
				Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
				Type:  descriptorpb.FieldDescriptorProto_TYPE_INT32.Enum(),
			})
		}
		fd, err := protodesc.NewFile(&descriptorpb.FileDescriptorProto{
			Name: proto.String("iceflow/test/cpb1shared.proto"), Package: proto.String("iceflow.test.cpb1shared"),
			Syntax:      proto.String("proto3"),
			MessageType: []*descriptorpb.DescriptorProto{{Name: proto.String("Shared"), Field: fds}},
		}, nil)
		if err != nil {
			t.Fatalf("TestCPB1SharedName: %s", err)
		}
		return fd.Messages().Get(0)
	}

	tests := []struct {
		name   string
		fields []string
		want   string
	}{
		{name: "Success: one field", fields: []string{"a"}, want: "0801"},
		{name: "Success: same name, two fields", fields: []string{"a", "b"}, want: "08011002"},
	}

	for _, test := range tests {
		m := dynamicpb.NewMessage(shared(test.fields...))
		for i := range test.fields {
			m.Set(m.Descriptor().Fields().Get(i), protoreflect.ValueOfInt32(int32(i+1)))
		}
		got, err := cpb1(t.Context(), m)
		switch {
		case err != nil:
			t.Errorf("TestCPB1SharedName(%s): got err == %s, want err == nil", test.name, err)
		case hex.EncodeToString(got) != test.want:
			t.Errorf("TestCPB1SharedName(%s): got %x, want %s", test.name, got, test.want)
		}
	}
}
