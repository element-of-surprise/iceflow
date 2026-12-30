package catalog

import (
	"crypto/sha256"
	"math"
	"testing"

	"github.com/element-of-surprise/iceflow/proto/dispatch"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// writerListed reports the two independently seeded mutable targets and synthetic occupancy for other objects.
type writerListed struct {
	blob.Store
	item        blob.ObjectInfo
	reg, status blob.ObjectInfo
}

// List returns at most one fixture object per counted prefix; a missing location omits that item.
func (s writerListed) List(ctx context.Context, prefix string, visit func(blob.ObjectInfo) error) error {
	var info blob.ObjectInfo
	switch prefix {
	case "catalog/":
		info = s.item
	case "control/":
		info = s.reg
	case "transactions/":
		info = s.status
	}
	if info.Ref.Location != "" {
		return visit(info)
	}
	return nil
}

// TestCompareWriterTargets checks the comparison's wiring at exact v1 net pending and catalog inventory limits.
// A synthetic listing supplies sizes only. Replacements after reading the measured root or the identity cell
// test their binding to the subsequent stable inventory cut, independently of a change during listing.
func TestCompareWriterTargets(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	cfg := hpConfig{kind: model.KindDrainMember, mode: storage.ExecutionMode_EXECUTION_MODE_PUBLICATION, key: "drain-5"}
	f := newHEFixture(t, ctx, cfg, heSucc{kind: cfg.kind, mode: cfg.mode})
	f.attempt.Terminal, f.status = nil, f.admitting
	m, base := f.manifest(t, ctx, hpWriter, true)
	v := f.intent(t, ctx, m, base, hpID(), f.holder, true)
	f.addRoots(m)
	if i, ok := allocationIndex(f.root, f.tx); !ok || i == 0 || f.root.CursorRoots[0] != m {
		t.Fatal("fixture requires different allocation and manifest positions for the writer")
	}
	row := hpReader(m, base, v)
	row.Kind = storage.RegistrationKind_REGISTRATION_KIND_WRITER
	var reg storage.LifetimesRecord
	if err := decodeRecord(ctx, f.latest, &reg); err != nil {
		t.Fatal(err)
	}
	reg.Registrations, reg.Revision = []*storage.Registration{row}, reg.Revision+1
	body := hpEncode(t, ctx, &reg)
	s, p := newHEPool(t, ctx, f)
	w, err := p.measureWriter(ctx, f.root, writerProposal{tx: f.tx, body: body})
	if err != nil {
		t.Fatal(err)
	}
	balance, err := p.observe(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// Six slots: v1 attempt and ticket, writer insertion, NEW, writer-only removal, and the recovery clear.
	// The attempt already reserves its full terminal; top up the ticket's clear rather than counting it twice.
	totalBytes := int64(len(f.admitting)) + attemptBudget + w.registryBytes + w.statusBytes + 3*maxRecordBytes
	listed := hpCapacity - balance.held - balance.reserved - w.registryGrowth
	tests := []struct {
		name        string
		ops         uint32
		bytes, used int64
		turn        string
		wantErr     errors.Type
	}{
		{"Success: exact pending and counted room", 6, totalBytes, listed, "", 0},
		{"Error: one missing slot after v1 charges", 5, totalBytes, listed, "", errors.TypeResourceExhausted},
		{"Error: one missing byte after v1 charges", 6, totalBytes - 1, listed, "", errors.TypeResourceExhausted},
		{"Error: one missing byte after inventory", 6, totalBytes, listed + 1, "", errors.TypeResourceExhausted},
		{"Error: stable inventory refers to another provider version", 6, totalBytes, listed, p.root, errors.TypeTemporaryUnavailable},
		{"Error: stable inventory refers to another identity version", 6, totalBytes, listed, p.slot(f.tx).cell, errors.TypeTemporaryUnavailable},
	}
	targets := p.targets
	l := newLayout(hpScope)
	info := func(name string) blob.ObjectInfo {
		loc := l.location(name)
		o := s.objects[loc]
		return blob.ObjectInfo{Ref: model.ObjectRef{Location: loc, Size: int64(len(o.data)), Digest: sha256.Sum256(o.data)}, ETag: o.tag}
	}
	regInfo, statusInfo := info(lifetimesName), info(statusName(f.tx))
	for _, test := range tests {
		f.root.PendingOperations, f.root.PendingBytes = proto.Uint32(test.ops), proto.Int64(test.bytes)
		f.save(t, s, p)
		inventory := writerListed{Store: targets, reg: regInfo, status: statusInfo, item: blob.ObjectInfo{
			Ref: model.ObjectRef{Location: l.location("catalog/occupied"), Size: test.used - regInfo.Ref.Size - statusInfo.Ref.Size}, ETag: `"occupied"`}}
		p.targets = inventory
		turn := func() {
			if test.turn == "" {
				return
			}
			s.onGet = func(h *hpStore, loc string) {
				if loc == test.turn {
					h.onGet = nil
					h.set(loc, h.objects[loc].data)
				}
			}
		}
		turn()
		got, err := p.compareWriterTargets(ctx, f.tx, body)
		if diff := bcCheckErr(err, test.wantErr != 0, test.wantErr, false); diff != "" ||
			test.wantErr != 0 && got != (writerTargetCosts{}) || test.wantErr == 0 &&
			(got.retained.registryNeed != w.registryGrowth || got.pending.operations != 3 ||
				got.pending.bytes != w.registryBytes+w.statusBytes+2*maxRecordBytes-w.ticketCredit) {
			t.Errorf("%s: costs %+v: %s", test.name, got, diff)
		}
		turn()
		limits := writerWireLimits{rootBytes: math.MaxInt32, registryTag: 37, statusTag: 18}
		funding, err := p.compareWriterFunding(ctx, f.tx, body, limits)
		if diff := bcCheckErr(err, test.wantErr != 0, test.wantErr, false); diff != "" ||
			test.wantErr != 0 && funding != (writerFunding{}) || funding.targets != got {
			t.Fatalf("%s: mismatched joint comparison %+v: %s", test.name, funding, diff)
		}
		if err == nil {
			// A GET of the provider after the second status read would mix a different root into the price.
			statusReads := 0
			s.onGet = func(_ *hpStore, loc string) {
				if loc == statusInfo.Ref.Location {
					statusReads++
				}
				if statusReads == 2 && loc == p.root {
					t.Fatal("reread provider after funding cut")
				}
			}
			if _, err := p.compareWriterFunding(ctx, f.tx, body, limits); err != nil || statusReads != 2 {
				t.Fatalf("stationary funding cut read %d status versions: %v", statusReads, err)
			}
			s.onGet = nil
			// A different transaction's settled identity is also part of the collected cut.
			proposal := writerProposal{tx: f.tx, body: body, op: f.cells[f.rival].Create.OperationId}
			if got, err := p.priceWriter(ctx, proposal, limits); bcCheckErr(err, true, errors.TypeIdempotencyMismatch, true) != "" || got != (writerFunding{}) {
				t.Fatalf("%s: writer priced with rival's retained operation ID: %+v, %v", test.name, got, err)
			}
			checkWriterListing(t, p, f, body, limits, inventory)
			checkFundingConditions(t, s, p, f, body, limits)
			h := writerHistorySizes{uint32(w.registryBytes), uint32(w.statusBytes), maxRecordBytes, maxRecordBytes, 18, 37}
			leaf, err := h.historyBytes(ctx)
			// For this small baseline both enclosing messages cross from a two- or three-byte
			// length to a five-byte length. Derive their original widths from completed v1 messages.
			i, _ := allocationIndex(f.root, f.tx)
			a := proto.CloneOf(f.root.Allocations[i])
			if a.FinalCharge == 0 {
				a.FinalCharge = a.Capacity
			}
			a.FirstAttempt.Terminal = &dispatch.AttemptTerminal{Body: make([]byte, failureLimit)}
			a.FirstAttempt.Reservation.Clear = &dispatch.RegistryClear{Sha256: make([]byte, clearLimit)}
			delta := int64(1 + protowire.SizeVarint(uint64(leaf)) + 10 -
				protowire.SizeVarint(uint64(proto.Size(a.FirstAttempt))) - protowire.SizeVarint(uint64(proto.Size(a))))
			want := int64(completionSize(f.root)) + leaf + delta
			if err != nil || funding.encoded != want || funding.encoded <= 5*maxRecordBytes {
				t.Fatalf("%s: measured encoding %d, want %d: %v", test.name, funding.encoded, want, err)
			}
			for _, invalid := range []writerWireLimits{{0, 37, 18}, {math.MaxInt32 + 1, 37, 18}, {math.MaxInt32, 1, 18}, {math.MaxInt32, 37, 1}} {
				before := s.reads
				got, err := p.compareWriterFunding(ctx, f.tx, body, invalid)
				if kindOf(err) != errors.TypeInvalidArgument || got != (writerFunding{}) || s.reads != before {
					t.Fatalf("invalid limits %+v: funding %+v, reads %d, err %v", invalid, got, s.reads-before, err)
				}
			}
			large := limits
			// Registry width occurs eight times. Leave the history representable but no room for its v1 baseline.
			large.registryTag += uint32((int64(math.MaxInt32) - leaf - 1000) / 8)
			h.registryTag = large.registryTag
			if leaf, err := h.historyBytes(ctx); err != nil || leaf >= math.MaxInt32 || leaf+int64(completionSize(f.root)) <= math.MaxInt32 {
				t.Fatalf("invalid enclosing overflow fixture: leaf %d, %v", leaf, err)
			}
			if got, err := p.compareWriterFunding(ctx, f.tx, body, large); kindOf(err) != errors.TypeUnsupportedOperation || got != (writerFunding{}) {
				t.Fatalf("unrepresentable enclosing root: funding %+v, err %v", got, err)
			}
			limits.rootBytes = funding.encoded
			exact, err := p.compareWriterFunding(ctx, f.tx, body, limits)
			if err != nil || exact != funding {
				t.Fatalf("%s: exact root fit refused: %+v, %v", test.name, exact, err)
			}
			limits.rootBytes--
			short, err := p.compareWriterFunding(ctx, f.tx, body, limits)
			if diff := bcCheckErr(err, true, errors.TypeResourceExhausted, false); diff != "" || short != (writerFunding{}) {
				t.Fatalf("%s: enclosing root short by a byte: %+v: %s", test.name, short, diff)
			}
		}
	}
}

// TestWriterTargetIdentity presents internally consistent candidate rows, costs and manifests that disagree
// only with the separately initialized identity. Neither a different publication kind nor a substituted
// immutable identity digest is a measurement of the first DrainMember writer.
func TestWriterTargetIdentity(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	tests := []struct {
		name string
		kind string
		swap bool
	}{
		{"Error: another publication kind", model.KindAddMember, false},
		{"Error: another immutable identity digest", model.KindDrainMember, true},
	}
	for _, test := range tests {
		cfg := hpConfig{kind: test.kind, mode: storage.ExecutionMode_EXECUTION_MODE_PUBLICATION}
		f := newHEFixture(t, ctx, cfg, heSucc{kind: cfg.kind, mode: cfg.mode})
		f.attempt.Terminal, f.status = nil, f.admitting
		m, base := f.manifest(t, ctx, hpWriter, true)
		v := f.intent(t, ctx, m, base, hpID(), f.holder, true)
		if test.swap {
			v.Identity.Sha256 = digestText(model.Digest(hpSum([]byte("another identity"))))
			m.Intent.Body = hpEncode(t, ctx, v)
			m.Intent.Sha256 = hpSum(m.Intent.Body)
		}
		f.addRoots(m)
		row := hpReader(m, base, v)
		row.Kind = storage.RegistrationKind_REGISTRATION_KIND_WRITER
		var reg storage.LifetimesRecord
		if err := decodeRecord(ctx, f.latest, &reg); err != nil {
			t.Fatal(err)
		}
		reg.Registrations, reg.Revision = []*storage.Registration{row}, reg.Revision+1
		body := hpEncode(t, ctx, &reg)
		_, p := newHEPool(t, ctx, f)
		if _, err := p.measureWriter(ctx, f.root, writerProposal{tx: f.tx, body: body}); err != nil {
			t.Fatalf("%s: invalid measurement fixture: %v", test.name, err)
		}
		got, err := p.compareWriterTargets(ctx, f.tx, body)
		if diff := bcCheckErr(err, true, errors.TypeCorruptMetadata, true); diff != "" || got != (writerTargetCosts{}) {
			t.Errorf("%s: costs %+v: %s", test.name, got, diff)
		}
	}
}

// TestWriterTargetsFit holds each independent envelope exactly at its limit and removes one unit at a time.
// The pool room is net of existing v1 charges but not of the proposed standing recovery envelope.
func TestWriterTargetsFit(t *testing.T) {
	t.Parallel()
	const registry, status, ticket = 300, 180, 220
	const writerBytes = registry + status + 2*maxRecordBytes - ticket
	const bytes = writerBytes + maxRecordBytes
	w := writerFootprint{registryBytes: registry, registryGrowth: registry - ticket, ticketCredit: ticket,
		statusBytes: status, statusGrowth: 30, cleanup: writerCleanupSize{remove: registry + 1, clear: 90, combined: 91}}
	const retained = registry + 1 - ticket
	tests := []struct {
		name        string
		free, bytes int64
		ops         uint32
		wantErr     bool
	}{
		{"Success: writer and separate recovery reserve fit exactly", retained, bytes, 4, false},
		{"Error: largest stationary registry is one byte short", retained - 1, bytes, 4, true},
		{"Error: recovery pending bytes are one byte short", retained, bytes - 1, 4, true},
		{"Error: recovery operation missing", retained, bytes, 3, true},
		{"Error: no slots to withhold", retained, bytes, 0, true},
		{"Error: too few bytes even for the standing reserve", retained, maxRecordBytes - 1, 4, true},
		{"Error: subtracting the reserve would wrap", retained, math.MinInt64, 4, true},
	}
	for _, test := range tests {
		got, err := writerTargetsFit(t.Context(), w, test.free, writerPending{operations: test.ops, bytes: test.bytes})
		if diff := bcCheckErr(err, test.wantErr, errors.TypeResourceExhausted, false); diff != "" {
			t.Errorf("%s: %s", test.name, diff)
		}
		want := writerTargetCosts{writerPending{3, writerBytes}, writerRetained{retained, attemptBudget - 30}}
		if test.wantErr {
			want = writerTargetCosts{}
		}
		if got != want {
			t.Errorf("%s: costs %+v, want %+v", test.name, got, want)
		}
	}
}
