package catalog

import (
	"slices"
	"testing"

	"github.com/element-of-surprise/iceflow/proto/dispatch"
	"github.com/element-of-surprise/iceflow/service/errors"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"
)

// TestProviderWireVersion isolates additive descriptor changes from the v1 wire admission rules. For each
// v1 message it checks the last real and first past-v1 fields under the same widened descriptor. The identity
// and pool cases also check the recursive path from each loader root to a future field.
func TestProviderWireVersion(t *testing.T) {
	t.Parallel()
	file := protodesc.ToFileDescriptorProto((&dispatch.ScopeCells{}).ProtoReflect().Descriptor().ParentFile())
	// Identify the boundaries by their v1 meanings, not by v1LastField or the newest descriptor's last field.
	ends := map[string]protoreflect.Name{
		"IdentitySlot": "status_observed", "InitialStatusCreate": "sha256", "IdentityCreate": "completion_bytes",
		"ScopeCells": "cursors", "CursorLease": "renewal_grant", "CursorRenewal": "prior_size", "CursorRelease": "observed",
		"CursorRoots": "ticket_id", "ReadCreate": "observed", "CellAllocation": "first_attempt",
		"FirstAttemptBegin": "read_admission", "ReadAdmission": "observed", "RegistryReservation": "renewals",
		"TicketRenewal": "observed", "RegistryClear": "observed", "AttemptTerminal": "observed",
	}
	for _, m := range file.MessageType {
		end, known := ends[m.GetName()]
		if !known {
			continue
		}
		i := slices.IndexFunc(m.Field, func(f *descriptorpb.FieldDescriptorProto) bool { return f.GetName() == string(end) })
		if i < 0 {
			t.Fatalf("%s no longer contains v1 field %s", m.GetName(), end)
		}
		next := m.Field[i].GetNumber() + 1
		if slices.ContainsFunc(m.Field, func(f *descriptorpb.FieldDescriptorProto) bool { return f.GetNumber() == next }) {
			continue
		}
		m.Field = append(m.Field, &descriptorpb.FieldDescriptorProto{
			Name: proto.String("future_bytes"), Number: proto.Int32(next),
			Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_BYTES.Enum(),
		})
	}
	file.MessageType = append(file.MessageType, &descriptorpb.DescriptorProto{Name: proto.String("FutureRecord")})
	wide, err := protodesc.NewFile(file, nil)
	if err != nil {
		t.Fatal(err)
	}
	for i := range wide.Messages().Len() {
		md := wide.Messages().Get(i)
		end, ok := ends[string(md.Name())]
		if !ok {
			if diff := bcCheckErr(checkProviderWire(t.Context(), nil, md), true, errors.TypeCorruptMetadata, true); diff != "" {
				t.Errorf("Error: message outside v1 (%s): %s", md.FullName(), diff)
			}
			continue
		}
		delete(ends, string(md.Name()))
		last := md.Fields().ByName(end)
		if last == nil {
			t.Fatalf("%s no longer contains v1 field %s", md.FullName(), end)
		}
		tests := []struct {
			name    string
			field   protoreflect.FieldNumber
			wantErr bool
		}{
			{"Success: last v1 field remains readable", last.Number(), false},
			{"Error: descriptor recognizes the first field outside v1", last.Number() + 1, true},
		}
		for _, test := range tests {
			fd := md.Fields().ByNumber(test.field)
			typ := wireType(fd.Kind())
			b := protowire.AppendTag(nil, fd.Number(), typ)
			switch typ {
			case protowire.BytesType:
				b = protowire.AppendBytes(b, nil)
			case protowire.VarintType:
				b = protowire.AppendVarint(b, 1)
			default:
				t.Fatalf("unexpected wire type %v in %s", typ, fd.FullName())
			}
			root := md
			wrap := func(n protowire.Number) {
				b = protowire.AppendBytes(protowire.AppendTag(nil, n, protowire.BytesType), b)
			}
			switch md.Name() {
			case "IdentityCreate":
				wrap(4) // IdentitySlot.create.
				root = wide.Messages().ByName("IdentitySlot")
			case "FirstAttemptBegin":
				wrap(4) // CellAllocation.first_attempt.
				wrap(6) // ScopeCells.allocations.
				root = wide.Messages().ByName("ScopeCells")
			}
			err := checkProviderWire(t.Context(), b, root)
			if test.wantErr {
				if diff := bcCheckErr(err, true, errors.TypeCorruptMetadata, true); diff != "" {
					t.Errorf("%s (%s): %s", test.name, fd.FullName(), diff)
				}
			} else if err != nil {
				t.Errorf("%s (%s): %v", test.name, fd.FullName(), err)
			}
		}
	}
	if len(ends) != 0 {
		t.Fatalf("missing v1 message types: %v", ends)
	}
}
