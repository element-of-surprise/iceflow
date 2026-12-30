package catalog

import (
	"bytes"
	"crypto/sha256"
	"io"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// rrTarget serves one registry version to Get and counts every request, refusing all others, so a consumer refused
// before its own I/O leaves the count at what its caller's registry read made.
type rrTarget struct {
	location string
	data     []byte
	calls    int
}

// rrTag is the ETag of the registry version an rrTarget serves and every request is conditioned on.
const rrTag blob.ETag = `"0x1"`

// Get serves the registry version at its location and refuses any other read.
func (s *rrTarget) Get(_ context.Context, location string) (blob.Object, error) {
	s.calls++
	if location != s.location || s.data == nil {
		return blob.Object{}, errors.New("unexpected read")
	}
	return blob.Object{Body: io.NopCloser(bytes.NewReader(s.data)), ETag: rrTag, Ref: model.ObjectRef{Location: location, Digest: sha256.Sum256(s.data), Size: int64(len(s.data))}}, nil
}

// Put refuses a write.
func (s *rrTarget) Put(context.Context, blob.PutArgs) (blob.WriteResult, error) {
	s.calls++
	return blob.WriteResult{}, errors.New("unexpected write")
}

// Delete refuses a deletion.
func (s *rrTarget) Delete(context.Context, string, blob.ETag) error {
	s.calls++
	return errors.New("unexpected delete")
}

// List refuses a listing.
func (s *rrTarget) List(context.Context, string, func(blob.ObjectInfo) error) error {
	s.calls++
	return errors.New("unexpected list")
}

// AcquireLease refuses an acquisition.
func (s *rrTarget) AcquireLease(context.Context, blob.LeaseArgs) (blob.Time, error) {
	s.calls++
	return blob.Time{}, errors.New("unexpected acquisition")
}

// RenewLease refuses a renewal.
func (s *rrTarget) RenewLease(context.Context, string, blob.LeaseID) (blob.Time, error) {
	s.calls++
	return blob.Time{}, errors.New("unexpected renewal")
}

// ReleaseLease refuses a release.
func (s *rrTarget) ReleaseLease(context.Context, string, blob.LeaseID) error {
	s.calls++
	return errors.New("unexpected release")
}

// TestReceiptRefusal checks that each gate or lane receipt consumer of an attachment that acquired no lease refuses a
// request it can never serve permanently, though it also lacks the receipt, and a well-formed one with a retryable
// TemporaryUnavailable before any I/O of its own, so that a holder whose receipt another acquisition hides can retry.
// Clearing a reservation requires the immediate successor revision even when lease receipts are missing.
func TestReceiptRefusal(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	inc := uuid.New().String()
	scope := Scope{Container: "warehouse"}
	registry := newLayout(scope).location(lifetimesName)
	tx := model.TransactionID(strings.Repeat("ab", 32))
	gate, lane := blob.LeaseID(uuid.New()), blob.LeaseID(uuid.New())
	reader := model.RegistrationID(uuid.New())
	at := time.Date(2026, 10, 25, 12, 0, 0, 0, time.UTC)
	record := func(revision uint64, lane blob.LeaseID) []byte {
		r := &storage.LifetimesRecord{FormatVersion: 1, Revision: revision}
		if lane != (blob.LeaseID{}) {
			r.Reservation = &storage.Reservation{
				TicketId: uuid.New().String(), HolderIncarnation: inc, LaneLeaseId: uuid.UUID(lane).String(), TransactionId: string(tx),
				AttemptId: 1, ExpiresAt: storedTime(at), HardDeadline: storedTime(at.Add(time.Minute)),
			}
		}
		data, err := encode(ctx, r)
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	prior, reserved := record(1, blob.LeaseID{}), record(2, lane)
	cleared, err := clearedRegistry(ctx, reserved)
	if err != nil {
		t.Fatal(err)
	}
	put := func(body []byte, lease blob.LeaseID) blob.PutArgs {
		return blob.PutArgs{Location: registry, IfMatch: rrTag, LeaseID: lease, Body: &bodyReader{data: body}, Size: int64(len(body)), SHA256: sha256.Sum256(body)}
	}
	insert := func(lease blob.LeaseID) func(*dispatchClient) error {
		return func(c *dispatchClient) error {
			_, err := c.insertCursor(ctx, ControlWrite{ID: uuid.New(), Use: ControlNewGrowth, Put: put(prior, lease)})
			return err
		}
	}
	renew := func(id model.RegistrationID) func(*dispatchClient) error {
		return func(c *dispatchClient) error {
			rec := &storage.LifetimesRecord{Registrations: []*storage.Registration{{Id: reader.String(), Incarnation: inc}}}
			_, err := c.renewCursor(ctx, ControlWrite{ID: uuid.New(), Use: ControlRequired, RenewReader: id, Put: put(prior, gate)}, rec, prior, prior)
			return err
		}
	}
	release := func(holder string) func(*dispatchClient) error {
		return func(c *dispatchClient) error {
			g := &storage.Registration{Id: reader.String(), Incarnation: holder}
			_, err := c.releaseCursor(ctx, ControlWrite{ID: uuid.New(), Use: ControlRequired, Put: put(prior, gate)}, g, prior, prior)
			return err
		}
	}
	inspect := func(body []byte) func(*dispatchClient) error {
		return func(c *dispatchClient) error {
			w := ControlWrite{ID: uuid.New(), Work: ControlWork{Transaction: tx, Attempt: 1}, Use: ControlNewGrowth, Put: put(body, gate)}
			_, err := c.inspectReservation(ctx, w)
			return err
		}
	}
	clearing := func(body []byte) func(*dispatchClient) error {
		return func(c *dispatchClient) error {
			_, err := c.maintainRegistry(ctx, ControlWrite{ID: uuid.New(), Use: ControlRequired, Put: put(body, gate)})
			return err
		}
	}

	tests := []struct {
		name    string
		call    func(*dispatchClient) error
		serve   []byte
		kind    errors.Type
		retries bool
		calls   int
	}{
		{"Error: cursor insertion without a gate lease", insert(blob.LeaseID{}), nil, errors.TypeUnsupportedOperation, false, 0},
		{"Error: cursor insertion without a gate receipt", insert(gate), nil, errors.TypeTemporaryUnavailable, true, 0},
		{"Error: renewal of another reader", renew(model.RegistrationID(uuid.New())), nil, errors.TypeUnsupportedOperation, false, 0},
		{"Error: renewal without a gate receipt", renew(reader), nil, errors.TypeTemporaryUnavailable, true, 0},
		{"Error: release of another attachment's reader", release(uuid.New().String()), nil, errors.TypeUnsupportedOperation, false, 0},
		{"Error: release without a gate receipt", release(inc), nil, errors.TypeTemporaryUnavailable, true, 0},
		{"Error: reservation naming its gate as its lane", inspect(record(2, gate)), nil, errors.TypeInvalidArgument, false, 0},
		{"Error: reservation without lease receipts", inspect(reserved), nil, errors.TypeTemporaryUnavailable, true, 0},
		{"Error: reservation clearance skips the successor revision", clearing(record(4, blob.LeaseID{})), reserved, errors.TypeUnsupportedOperation, false, 1},
		{"Error: reservation clearance without lease receipts", clearing(cleared), reserved, errors.TypeTemporaryUnavailable, true, 1},
	}
	for _, test := range tests {
		target := &rrTarget{location: registry, data: test.serve}
		d := identityDomain{ready: true, pool: scopeCells{scope: scope, targets: target}}
		c := &dispatchClient{identityClient: d.attach(), incarnation: inc}
		err := test.call(c)
		if err == nil {
			t.Errorf("%s: got err == nil, want err != nil", test.name)
			continue
		}
		if d := errors.Details(err); errors.Type(d.GetKind()) != test.kind || d.GetPermanent() == test.retries {
			t.Errorf("%s: got %v (permanent %t), want %v (permanent %t)", test.name, err, d.GetPermanent(), test.kind, !test.retries)
		}
		if target.calls != test.calls {
			t.Errorf("%s: made %d target requests, want %d", test.name, target.calls, test.calls)
		}
	}
}
