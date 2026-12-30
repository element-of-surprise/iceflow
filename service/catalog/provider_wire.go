package catalog

import (
	"math"

	"github.com/element-of-surprise/iceflow/service/context"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// observedRecord is a provider message whose implicit-presence observed bit is set on confirmation.
type observedRecord interface {
	proto.Message
	GetObserved() bool
}

// confirmedSize measures the final encoding without mutating evidence or cloning its payload. The caller supplies
// a message of the same type with only its observed bit set; its encoding is absent from a pending proto3 record.
func confirmedSize[M observedRecord](m, marker M) int {
	n := proto.Size(m)
	if !m.GetObserved() {
		n += proto.Size(marker)
	}
	return n
}

// v1LastField returns the last field number in each v1 provider message. Every number from one through that
// number is occupied in v1. Keep this inventory independent of the generated descriptor: adding a field to a
// newer codec must not teach the v1 loader to accept it under the old format. Zero denotes an unknown message.
func v1LastField(name protoreflect.FullName) protowire.Number {
	switch name {
	case "iceflow.dispatch.InitialStatusCreate":
		return 3
	case "iceflow.dispatch.IdentityCreate", "iceflow.dispatch.ReadCreate", "iceflow.dispatch.CellAllocation":
		return 4
	case "iceflow.dispatch.ReadAdmission", "iceflow.dispatch.AttemptTerminal":
		return 5
	case "iceflow.dispatch.TicketRenewal", "iceflow.dispatch.RegistryClear":
		return 6
	case "iceflow.dispatch.IdentitySlot", "iceflow.dispatch.CursorRenewal", "iceflow.dispatch.CursorRelease":
		return 8
	case "iceflow.dispatch.CursorRoots", "iceflow.dispatch.RegistryReservation":
		return 9
	case "iceflow.dispatch.ScopeCells", "iceflow.dispatch.FirstAttemptBegin":
		return 10
	case "iceflow.dispatch.CursorLease":
		return 12
	}
	return 0
}

// checkProviderWire validates the shallow v1 provider records before protobuf merges singular fields or allocates
// lists. The root inventories share one entry bound; each cursor or ticket renewal history has its own bound.
// Unknown fields, wrong types and ambiguous singular records fail closed before semantic validation. Raw uint32
// values must fit before narrowing, and observation flags must encode zero or one, not an arbitrary nonzero varint.
func checkProviderWire(ctx context.Context, data []byte, md protoreflect.MessageDescriptor) error {
	last := v1LastField(md.FullName())
	if last == 0 {
		return corrupt(ctx, "unknown v1 provider message %s", md.FullName())
	}
	var seen uint64
	var count int
	for len(data) > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		number, typ, n := protowire.ConsumeTag(data)
		if n < 0 || number < 1 || number > last || number >= 64 {
			return corrupt(ctx, "invalid %s field tag", md.FullName())
		}
		fd := md.Fields().ByNumber(number)
		if fd == nil || wireType(fd.Kind()) != typ {
			return corrupt(ctx, "unknown or mistyped %s field %d", md.FullName(), number)
		}
		if fd.IsList() {
			limit := maxCellAllocations
			switch fd.FullName() {
			case "iceflow.dispatch.ScopeCells.allocations", "iceflow.dispatch.ScopeCells.cursor_roots", "iceflow.dispatch.ScopeCells.cursors":
			case "iceflow.dispatch.CursorLease.renewals":
				limit = maxCursorRenewals
			case "iceflow.dispatch.RegistryReservation.renewals":
				limit = maxTicketRenewals
			default:
				return corrupt(ctx, "unsupported repeated provider field %s", fd.FullName())
			}
			count++
			if count > limit {
				return corrupt(ctx, "scope pool exceeds allocation bound")
			}
		} else {
			bit := uint64(1) << number
			if seen&bit != 0 {
				return corrupt(ctx, "duplicate provider field %s", fd.FullName())
			}
			seen |= bit
		}
		value := data[n:]
		var m int
		if typ == protowire.VarintType {
			var u uint64
			u, m = protowire.ConsumeVarint(value)
			if m >= 0 && (fd.Kind() == protoreflect.Uint32Kind && u > math.MaxUint32 || fd.Kind() == protoreflect.BoolKind && u > 1) {
				return corrupt(ctx, "out-of-range provider scalar %s", fd.FullName())
			}
		} else {
			m = protowire.ConsumeFieldValue(number, typ, value)
		}
		if m < 0 {
			return corrupt(ctx, "truncated provider field %s", fd.FullName())
		}
		if fd.Kind() == protoreflect.MessageKind {
			nested, _ := protowire.ConsumeBytes(value[:m])
			if err := checkProviderWire(ctx, nested, fd.Message()); err != nil {
				return err
			}
		}
		data = value[m:]
	}
	return nil
}
