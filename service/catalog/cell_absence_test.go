package catalog_test

import (
	"strings"
	"testing"
	"uuid"

	"github.com/element-of-surprise/iceflow/proto/dispatch"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// cellReadFault substitutes an Azure rejection for a missing object or adds an independent failure or body.
type cellReadFault struct {
	blob.Store
	location string
	nth      int
	calls    int
	fault    error
	body     *refusedBody
	response *blob.ResponseError
	compound bool
	nilBody  bool
	tag      blob.ETag
}

// Get substitutes or augments only the selected missing-object reply; later reads see ordinary absence.
func (s *cellReadFault) Get(ctx context.Context, loc string) (blob.Object, error) {
	obj, err := s.Store.Get(ctx, loc)
	if loc == s.location {
		s.calls++
		if s.calls == s.nth && fakeTypeOf(err) == errors.TypeNotFound {
			obj.ETag = s.tag
			if s.body != nil {
				obj.Body = s.body
			} else if s.response != nil {
				var cause error = s.response
				if s.compound {
					cause = errors.Join(cause, s.fault)
				}
				err = errors.E(ctx, errors.CatStorage, errors.TypeNotFound, cause)
				if s.nilBody {
					obj.Body = (*refusedBody)(nil)
				}
			} else {
				err = errors.Join(err, s.fault)
			}
		}
	}
	return obj, err
}

// TestCellReadFault checks each place an identity pool relies on an absent unprovisioned cell. A 404 joined with
// a cleanup failure must not authorize provisioning, a balance, recovery, or a send whose uniqueness scan failed.
func TestCellReadFault(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name, step string
		nth        int
	}{
		{"Error: missing during first collection", "balance", 1},
		{"Error: missing during confirming collection", "balance", 2},
		{"Error: missing during provisioning", "open", 1},
		{"Error: a body beside a 404 prevents provisioning even when closed cleanly", "body", 1},
		{"Error: BlobNotFound beside a typed-nil body cannot provision a cell", "nilBody", 1},
		{"Error: BlobNotFound accompanied by a version cannot provision a cell", "version", 1},
		{"Error: a missing Azure container is not a missing provider cell", "container", 1},
		{"Error: an unspecified Azure 404 is not a missing provider cell", "unspecified", 1},
		{"Error: typed NotFound with both BlobNotFound and a read fault is not absence", "compound", 1},
		{"Success: a direct Azure BlobNotFound allows provisioning", "blob", 1},
		{"Error: missing during cold recovery", "recover", 1},
		{"Error: missing during operation ID scan", "begin", 1},
	}
	for _, test := range tests {
		ctx := t.Context()
		rec, scope := slotIdentity(t)
		fb := newFakeBlob(t, scope.Container, scope.Prefix)
		const root = "pool.pb"
		tx := model.TransactionID(strings.Repeat("f", 64))
		cell := root + ".cells/" + string(tx) + ".pb"
		raw, status := chMarshal(t, rec), chMarshal(t, chStatusRecord(rec, 0, 0))
		grant := int64(len(raw) + len(status))
		capacity := grant + 1
		fb.seed(root, chMarshal(t, &dispatch.ScopeCells{FormatVersion: 1, Account: scope.Account, Container: scope.Container,
			Prefix: scope.Prefix, Capacity: capacity, Allocations: []*dispatch.CellAllocation{{Transaction: string(tx), Capacity: 1}}}))
		reader := &cellReadFault{Store: fb.client("provider", 1), location: fb.location(cell), fault: errors.New("cleanup failed")}
		pool := catalog.ProbeScopePool(reader, fb.client("targets", 1), fb.location(root), scope, capacity)
		var err error
		switch test.step {
		case "begin":
			s, openErr := catalog.ProbeOpenCell(pool, ctx, model.TransactionID(rec.TransactionId), grant)
			if openErr != nil {
				t.Fatal(openErr)
			}
			reader.nth = reader.calls + 1
			_, err = catalog.ProbeBegin(s, ctx, uuid.New(), raw, int64(len(status)))
		case "open", "body", "blob", "container", "unspecified", "compound", "version", "nilBody":
			reader.nth = test.nth
			switch test.step {
			case "body":
				reader.body = &refusedBody{}
			case "nilBody":
				reader.nilBody = true
				reader.response = &blob.ResponseError{StatusCode: 404, Code: "BlobNotFound"}
			case "version":
				reader.tag = `"v"`
				reader.response = &blob.ResponseError{StatusCode: 404, Code: "BlobNotFound"}
			case "blob", "container", "unspecified", "compound":
				reader.compound = test.step == "compound"
				reader.response = &blob.ResponseError{StatusCode: 404, Code: map[string]string{
					"blob": "BlobNotFound", "container": "ContainerNotFound", "compound": "BlobNotFound",
				}[test.step]}
			}
			_, err = catalog.ProbeOpenCell(pool, ctx, tx, 1)
		case "recover":
			reader.nth = test.nth
			err = catalog.ProbeRecoverPool(pool, ctx)
		case "balance":
			reader.nth = test.nth
			var balance [5]int64
			balance, err = catalog.ProbeScopeBalance(ctx, pool)
			if balance != [5]int64{} {
				t.Errorf("%s: partial accounting %v", test.name, balance)
			}
		}
		if reader.response != nil {
			if test.step == "blob" {
				if _, exists := fb.object(cell); !exists || err != nil {
					t.Errorf("%s: not provisioned after definitive absence: %v", test.name, err)
				}
				continue
			}
			if !errors.Is(err, reader.response) {
				t.Errorf("%s: missing original Azure rejection: %v", test.name, err)
			}
			if reader.compound && !errors.Is(err, reader.fault) {
				t.Errorf("%s: lost read failure: %v", test.name, err)
			}
		} else if reader.body != nil {
			if err == nil || reader.body.closes != 1 || reader.calls != 1 {
				t.Errorf("%s: error %v, closes %d, reads %d", test.name, err, reader.body.closes, reader.calls)
			}
		} else if !errors.Is(err, reader.fault) || reader.calls != reader.nth {
			t.Errorf("%s: got %v after %d reads; wanted the cleanup error on read %d", test.name, err, reader.calls, reader.nth)
		}

		if _, exists := fb.object(cell); exists || len(fb.journal(fakeSent, func(r fakeRequest) bool {
			return r.Client == "targets" && r.Op == fakePut
		})) != 0 {
			t.Errorf("%s: failed read provisioned the cell or sent the target", test.name)
		}
	}
}

// TestIdentityReadFault contrasts a compound 404 on an enrolled identity with the next clean missing-object
// observation. Neither may observe the cell or replay the create, but only the clean read can establish readiness.
func TestIdentityReadFault(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	rec, scope := slotIdentity(t)
	tx := model.TransactionID(rec.TransactionId)
	raw, status := chMarshal(t, rec), chMarshal(t, chStatusRecord(rec, 0, 0))
	capacity := int64(len(raw) + len(status))
	fb := newFakeBlob(t, scope.Container, scope.Prefix)
	root := catalog.ProbeCanonicalRoot
	fb.seed(root, canonicalRoot(t, scope, capacity))
	p, err := catalog.ProbeCanonicalPool(ctx, fakeClients(fb, "old", 1), scope, capacity)
	if err != nil {
		t.Fatal(err)
	}
	cell, err := catalog.ProbeOpenCell(p, ctx, tx, capacity)
	if err != nil {
		t.Fatal(err)
	}
	name := chTxRel(tx, "identity.pb")
	match := fb.on(fakePut, name)
	fb.arm(fakeFault{Match: match, Reply: fakeDropped})
	if _, err := catalog.ProbeBegin(cell, ctx, uuid.New(), raw, int64(len(status))); fakeTypeOf(err) != errors.TypeIndeterminateCommit {
		t.Fatalf("create was not abandoned: %v", err)
	}
	cellName := root + ".cells/" + string(tx) + ".pb"
	before, ok := fb.object(cellName)
	if !ok {
		t.Fatal("missing enrolled cell")
	}
	reader := &cellReadFault{Store: fb.client("cold", 1), location: fb.location(name), nth: 1, fault: errors.New("404 close fault")}
	p, err = catalog.ProbeCanonicalPool(ctx, func() blob.Store { return reader }, scope, capacity)
	if err != nil {
		t.Fatal(err)
	}
	d := catalog.ProbeIdentityDomain(p)
	if err := catalog.ProbeStartIdentity(d, ctx); !errors.Is(err, reader.fault) {
		t.Fatalf("cold recovery accepted or hid the compound rejection: %v", err)
	}
	if err := catalog.ProbeStartIdentity(d, ctx); err != nil {
		t.Fatalf("cold recovery refused the clean absence: %v", err)
	}
	after, ok := fb.object(cellName)
	if !ok || after.ETag != before.ETag || len(fb.journal(fakeSent, match)) != 1 {
		t.Fatal("a missing-target read changed the enrollment or replayed the create")
	}
}
