package catalog

import (
	"bytes"
	"testing"

	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// compareWriterFunding prices a body-only test fixture without inventing a physical request ID.
func (p scopeCells) compareWriterFunding(ctx context.Context, tx model.TransactionID, b []byte, l writerWireLimits) (writerFunding, error) {
	return p.priceWriter(ctx, writerProposal{tx: tx, body: b}, l)
}

// checkWriterListing contradicts each of the two verified targets in the otherwise stationary counted listing.
// A lower byte count cannot make a short grant pass, even if an unrelated object could mask the difference.
func checkWriterListing(t *testing.T, p scopeCells, f *heFixture, body []byte, l writerWireLimits, list writerListed) {
	t.Helper()
	tests := []struct {
		name string
		want errors.Type
		edit func(*blob.ObjectInfo)
	}{
		{"Error: target omitted", errors.TypeTemporaryUnavailable, func(o *blob.ObjectInfo) { *o = blob.ObjectInfo{} }},
		{"Error: different listed version", errors.TypeTemporaryUnavailable, func(o *blob.ObjectInfo) { o.ETag = `"other"` }},
		{"Error: same version with fewer bytes", errors.TypeCorruptMetadata, func(o *blob.ObjectInfo) { o.Ref.Size-- }},
		{"Error: same version with another digest", errors.TypeCorruptMetadata, func(o *blob.ObjectInfo) { o.Ref.Digest[0] ^= 0xff }},
	}
	for _, status := range []bool{false, true} {
		for _, test := range tests {
			v := list
			item := &v.reg
			if status {
				item = &v.status
			}
			test.edit(item)
			p.targets = v
			got, err := p.compareWriterFunding(t.Context(), f.tx, body, l)
			if diff := bcCheckErr(err, true, test.want, test.want == errors.TypeCorruptMetadata); diff != "" || got != (writerFunding{}) {
				t.Errorf("%s (status %t): funding %+v: %s", test.name, status, got, diff)
			}
		}
	}
}

// checkFundingConditions changes one target independently of the provider fixture. Each refusal must discard
// all costs, including after a replacement with identical bytes during the comparison.
func checkFundingConditions(t *testing.T, s *heStore, p scopeCells, f *heFixture, body []byte, limits writerWireLimits) {
	t.Helper()
	layout := newLayout(p.scope)
	for _, status := range []bool{false, true} {
		loc, spent := layout.location(lifetimesName), f.attempt.Reservation.IfMatch
		if status {
			loc, spent = layout.location(statusName(f.tx)), f.attempt.IfMatch
		}
		old := s.objects[loc]
		tests := []struct {
			name string
			want errors.Type
		}{
			{"Success: current condition at its own exact width", 0},
			{"Error: current condition one byte over its own bound", errors.TypeUnsupportedOperation},
			{"Error: old bytes at spent target version", errors.TypeTemporaryUnavailable},
			{"Error: no strong version on otherwise exact content", errors.TypeCorruptMetadata},
			{"Error: changed bytes of identical length", errors.TypeTemporaryUnavailable},
			{"Error: same bytes at new version before listing", errors.TypeTemporaryUnavailable},
		}
		for _, test := range tests {
			obj, l := old, limits
			list := p.targets.(writerListed)
			report := &list.reg
			if status {
				report = &list.status
			}
			obj.tag = `"a-longer-registry-tag"`
			if status {
				obj.tag = `"a-still-longer-status-condition"`
			}
			width := uint32(len(obj.tag))
			switch test.want {
			case errors.TypeUnsupportedOperation:
				width--
			case errors.TypeCorruptMetadata:
				obj.tag = `W/"1"`
			case errors.TypeTemporaryUnavailable:
				switch test.name {
				case "Error: old bytes at spent target version":
					obj.tag = blob.ETag(spent)
				case "Error: changed bytes of identical length":
					obj.data = bytes.Clone(old.data)
					obj.data[0] ^= 0xff
				default:
					s.onGet = func(h *hpStore, name string) {
						if name == loc {
							h.onGet = nil
							h.set(loc, old.data)
						}
					}
					// Leave room for the fresh tag: it is the change, not its width, that must refuse.
					width = 128
				}
			}
			if status {
				l.statusTag = width
			} else {
				l.registryTag = width
			}
			s.objects[loc] = obj
			report.ETag = obj.tag
			probe := p
			probe.targets = list
			got, err := probe.compareWriterFunding(t.Context(), f.tx, body, l)
			s.objects[loc], s.onGet = old, nil
			if diff := bcCheckErr(err, test.want != 0, test.want, test.want == errors.TypeUnsupportedOperation || test.want == errors.TypeCorruptMetadata); diff != "" ||
				test.want != 0 && got != (writerFunding{}) || test.want == 0 && got.encoded <= 0 {
				t.Errorf("%s (%s): funding %+v: %s", test.name, loc, got, diff)
			}
		}
	}
}
