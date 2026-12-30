package catalog_test

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"os"
	"testing"
	"uuid"

	"github.com/element-of-surprise/iceflow/proto/dispatch"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/sizes"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// TestBoundNonIdentityGrowth checks the first status replacement and first cursor-roots enrollment with ample
// room. Neither may spend the identity-only exception. Both must work once exact readback resolves the old create.
func TestBoundNonIdentityGrowth(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	rec, sc := slotIdentity(t)
	const capacity = 128 * sizes.MiB
	fb := newFakeBlob(t, sc.Container, sc.Prefix)
	root := catalog.ProbeCanonicalRoot
	fb.seed(root, canonicalRoot(t, sc, capacity))
	p, err := catalog.ProbeCanonicalPool(ctx, fakeClients(fb, "provider", 1), sc, capacity)
	if err != nil {
		t.Fatal(err)
	}
	data, initial := chMarshal(t, rec), chMarshal(t, chStatusRecord(rec, 0, 0))
	tx := model.TransactionID(rec.TransactionId)
	cell, err := catalog.ProbeOpenCell(p, ctx, tx, int64(len(data)+len(initial)))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := catalog.ProbeBegin(cell, ctx, uuid.New(), data, int64(len(initial))); err != nil {
		t.Fatal(err)
	}
	if err := catalog.ProbeReconcile(cell, ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := catalog.ProbeComplete(cell, ctx, uuid.New()); err != nil {
		t.Fatal(err)
	}
	d := catalog.ProbeIdentityDomain(p)
	if err := catalog.ProbeStartIdentity(d, ctx); err != nil {
		t.Fatal(err)
	}
	client, err := catalog.ProbeBindCanonical(d, ctx, catalog.ControlAttachArgs{Scope: sc, Incarnation: uuid.New().String(),
		RetainedControlBytes: capacity})
	if err != nil {
		t.Fatal(err)
	}
	late, _ := slotIdentity(t)
	late.IdempotencyKey = "held"
	late.TransactionId = fixtureHash(t, "transaction_identity", &storage.TransactionIdentityPreimage{FormatVersion: 1,
		Catalog: late.Catalog, Principal: late.Principal, IdempotencyKey: late.IdempotencyKey})
	raw, status := chMarshal(t, late), chMarshal(t, chStatusRecord(late, 0, 0))
	lateTx := model.TransactionID(late.TransactionId)
	s, err := catalog.ProbeOpenCell(p, ctx, lateTx, int64(len(raw)+len(status)))
	if err != nil {
		t.Fatal(err)
	}
	h := fb.arm(fakeFault{Match: fb.on(fakePut, chTxRel(lateTx, "identity.pb")), Hold: true})
	g := context.Pool(ctx).Group()
	call, cancel := context.WithCancel(ctx)
	var sendErr error
	g.Go(ctx, func(context.Context) error {
		_, sendErr = catalog.ProbeBegin(s, call, uuid.New(), raw, int64(len(status)))
		return nil
	})
	h.InFlight()
	cancel()
	if err := g.Wait(ctx); err != nil || fakeTypeOf(sendErr) != errors.TypeIndeterminateCommit || !h.Abandoned() {
		t.Fatalf("missing ambiguous send: %v, join %v", sendErr, err)
	}
	roots, err := os.ReadFile("testdata/persisted/v1/read-roots.pb")
	if err != nil {
		t.Fatal(err)
	}
	var r storage.RootsRecord
	if err := proto.Unmarshal(roots, &r); err != nil {
		t.Fatal(err)
	}
	roots = chMarshal(t, &storage.RootsRecord{FormatVersion: 1, Snapshots: r.Snapshots})
	a := chAttemptStatus(1, chAdmitting, chPendingO)
	a.UpdatedAt = timestamppb.New(fb.clock.Now())
	attempt := chMarshal(t, chStatusRecord(rec, 1, 1, a))
	rel := chTxRel(tx, "status.pb")
	old, _ := fb.object(rel)
	for _, pending := range []bool{true, false} {
		if !pending {
			h.Apply()
			h.Respond(fakeLost)
			if err := client.Refresh(ctx); err != nil {
				t.Fatal(err)
			}
		}
		for _, w := range []catalog.ControlWrite{
			{ID: uuid.New(), Use: catalog.ControlNewGrowth, Work: catalog.ControlWork{Transaction: tx, Attempt: 1}, Begin: &catalog.ControlCompletionBudget{RetainedBytes: 64 * sizes.MiB},
				Put: blob.PutArgs{Location: fb.location(rel), IfMatch: old.ETag, Size: int64(len(attempt)), SHA256: sha256.Sum256(attempt), Body: &chBody{data: attempt}}},
			{ID: uuid.New(), Use: catalog.ControlNewGrowth, Put: blob.PutArgs{Location: fb.location(fmt.Sprintf("control/roots/%x.pb", sha256.Sum256(roots))),
				IfNoneMatch: true, Size: int64(len(roots)), SHA256: sha256.Sum256(roots), Body: &chBody{data: roots}}},
		} {
			match := func(r fakeRequest) bool { return r.Op == fakePut }
			before := len(fb.journal(fakeSent, match))
			prior, _ := fb.object(root)
			_, err := client.Write(ctx, w)
			if !pending {
				if err != nil {
					t.Fatalf("settled write to %s: %v", w.Put.Location, err)
				}
				if err := client.Refresh(ctx); err != nil {
					t.Fatal(err)
				}
				if w.Work.Attempt == 1 {
					checkBoundAfterAttempt(t, fb, sc, capacity)
				}
				continue
			}
			// Retry only after reconciliation; until then neither an enrollment nor a target send is permitted.
			if after, ok := fb.object(root); !ok || after.ETag != prior.ETag || len(fb.journal(fakeSent, match)) != before || fakeTypeOf(err) != errors.TypeTemporaryUnavailable {
				t.Fatalf("non-identity write to %s consumed relaxed admission: %v", w.Put.Location, err)
			}
		}
	}
}

// checkBoundAfterAttempt verifies that even a previously observed first-attempt replacement excludes the exception.
// The fixture has no cursor enrollment yet, so the attempt record alone distinguishes this cut.
func checkBoundAfterAttempt(t *testing.T, fb *fakeBlob, sc catalog.Scope, capacity int64) {
	t.Helper()
	ctx := t.Context()
	p, err := catalog.ProbeCanonicalPool(ctx, fakeClients(fb, "after-attempt", 1), sc, capacity)
	if err != nil {
		t.Fatal(err)
	}
	rec, _ := slotIdentity(t)
	rec.IdempotencyKey = "after-attempt"
	rec.TransactionId = fixtureHash(t, "transaction_identity", &storage.TransactionIdentityPreimage{FormatVersion: 1,
		Catalog: rec.Catalog, Principal: rec.Principal, IdempotencyKey: rec.IdempotencyKey})
	raw, status := chMarshal(t, rec), chMarshal(t, chStatusRecord(rec, 0, 0))
	tx := model.TransactionID(rec.TransactionId)
	cell, err := catalog.ProbeOpenCell(p, ctx, tx, int64(len(raw)+len(status)))
	if err != nil {
		t.Fatal(err)
	}
	h := fb.arm(fakeFault{Match: fb.on(fakePut, chTxRel(tx, "identity.pb")), Hold: true})
	call, cancel := context.WithCancel(ctx)
	g := context.Pool(ctx).Group()
	var sendErr error
	g.Go(ctx, func(context.Context) error {
		_, sendErr = catalog.ProbeBegin(cell, call, uuid.New(), raw, int64(len(status)))
		return nil
	})
	h.InFlight()
	cancel()
	if err := g.Wait(ctx); err != nil || fakeTypeOf(sendErr) != errors.TypeIndeterminateCommit || !h.Abandoned() {
		t.Fatalf("missing post-attempt ambiguity: %v, join %v", sendErr, err)
	}
	cold := catalog.ProbeIdentityDomain(p)
	prior, ok := fb.object(catalog.ProbeCanonicalRoot)
	// Recovery must not admit on an identity-only exception after an attempt has existed.
	if err := catalog.ProbeStartIdentity(cold, ctx); fakeTypeOf(err) != errors.TypeTemporaryUnavailable {
		t.Fatalf("cold recovery with attempt and absent identity: %v", err)
	}
	if after, exists := fb.object(catalog.ProbeCanonicalRoot); !ok || !exists || after.ETag != prior.ETag {
		t.Fatal("post-attempt refusal changed the allocation root")
	}
	h.Apply()
	h.Respond(fakeLost)
	if err := catalog.ProbeStartIdentity(cold, ctx); err != nil {
		t.Fatal(err)
	}
}

// TestBoundIdentityRecovery lets a newly opened domain do real unrelated work before the old request lands.
// Three stable, unpooled bytes distinguish listed headroom from the allocation root's greater apparent room.
func TestBoundIdentityRecovery(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name       string
		held       string
		wantErr    bool
		landAtPage string
		losePeer   bool
		latePair   bool
		peerFirst  bool
		loseThird  bool
	}{
		{name: "Success: fund another transaction while one immutable identity is absent", held: "identity.pb"},
		{name: "Success: a visible pending create is not refunded by its listing", held: "identity.pb", landAtPage: "transactions/"},
		{name: "Success: a single late create stays funded without a point check", held: "identity.pb", landAtPage: "maintenance/"},
		{name: "Success: two absent identities leave room for another initialization", held: "identity.pb", losePeer: true},
		{name: "Error: an omitted identity lands before the final page returns", held: "identity.pb", losePeer: true, latePair: true},
		{name: "Error: the second omitted identity lands before the final page returns", held: "identity.pb", losePeer: true, latePair: true, peerFirst: true},
		{name: "Error: three unobserved identities exceed the two-target probe bound", held: "identity.pb", losePeer: true, loseThird: true},
		{name: "Error: an absent initial mutable status still blocks cold admission", held: "status.pb", wantErr: true},
	}
	for _, test := range tests {
		ctx := t.Context()
		rec, scope := slotIdentity(t)
		tx := model.TransactionID(rec.TransactionId)
		second, _ := slotIdentity(t)
		second.IdempotencyKey = "cold-peer"
		second.TransactionId = fixtureHash(t, "transaction_identity", &storage.TransactionIdentityPreimage{
			FormatVersion: 1, Catalog: second.Catalog, Principal: second.Principal, IdempotencyKey: second.IdempotencyKey,
		})
		peerTx := model.TransactionID(second.TransactionId)
		raw, status := chMarshal(t, rec), chMarshal(t, chStatusRecord(rec, 0, 0))
		next, nextStatus := chMarshal(t, second), chMarshal(t, chStatusRecord(second, 0, 0))
		const background = "abc"
		capacity := int64(len(raw) + len(status) + len(next) + len(nextStatus) + len(background))
		third, _ := slotIdentity(t)
		third.IdempotencyKey = "another-cold-peer"
		third.TransactionId = fixtureHash(t, "transaction_identity", &storage.TransactionIdentityPreimage{
			FormatVersion: 1, Catalog: third.Catalog, Principal: third.Principal, IdempotencyKey: third.IdempotencyKey})
		thirdID := model.TransactionID(third.TransactionId)
		last, lastStatus := chMarshal(t, third), chMarshal(t, chStatusRecord(third, 0, 0))
		var spare int64
		if test.losePeer {
			spare = int64(len(last) + len(lastStatus))
			capacity += spare
		}
		fb := newFakeBlob(t, scope.Container, scope.Prefix)
		fb.setPageSize(1)
		root := catalog.ProbeCanonicalRoot
		fb.seed(root, chMarshal(t, &dispatch.ScopeCells{FormatVersion: 1, Account: scope.Account, Container: scope.Container, Prefix: scope.Prefix, Capacity: capacity}))
		fb.seed("maintenance/preexisting", []byte(background))
		p, err := catalog.ProbeCanonicalPool(ctx, fakeClients(fb, "old", 1), scope, capacity)
		if err != nil {
			t.Fatal(err)
		}
		d := catalog.ProbeIdentityDomain(p)
		if err := catalog.ProbeStartIdentity(d, ctx); err != nil {
			t.Fatal(err)
		}
		c := catalog.ProbeAttachIdentity(d)
		req := func(id model.TransactionID, name string, body []byte, completion int) catalog.ControlWrite {
			w := catalog.ControlWrite{ID: uuid.New(), Work: catalog.ControlWork{Transaction: id}, Use: catalog.ControlRequired,
				Put: blob.PutArgs{Location: fb.location(chTxRel(id, name)), Body: &chBody{data: body}, Size: int64(len(body)), SHA256: sha256.Sum256(body), IfNoneMatch: true}}
			if name == "identity.pb" {
				w.Use, w.Begin = catalog.ControlNewGrowth, &catalog.ControlCompletionBudget{RetainedBytes: int64(completion)}
			}
			return w
		}
		w := req(tx, "identity.pb", raw, len(status))
		if test.wantErr {
			if _, err := catalog.ProbeClientWrite(c, ctx, w); err != nil {
				t.Fatal(err)
			}
			w = req(tx, "status.pb", status, 0)
		}
		match := fb.on(fakePut, chTxRel(tx, test.held))
		h := fb.arm(fakeFault{Match: match, Hold: true})
		call, cancel := context.WithCancel(ctx)
		g := context.Pool(ctx).Group()
		var writeErr error
		g.Go(ctx, func(context.Context) error { _, writeErr = catalog.ProbeClientWrite(c, call, w); return nil })
		h.InFlight()
		cancel()
		// Ambiguous completion means the writer cannot refund or resend even after its call returns.
		if err := g.Wait(ctx); err != nil || fakeTypeOf(writeErr) != errors.TypeIndeterminateCommit || !h.Abandoned() {
			t.Fatalf("%s: missing abandoned write: %v, join %v", test.name, writeErr, err)
		}
		if err := catalog.ProbeIdentityClose(c, ctx); err != nil {
			t.Fatal(err)
		}
		q, err := catalog.ProbeCanonicalPool(ctx, fakeClients(fb, "cold", 1), scope, capacity)
		if err != nil {
			t.Fatal(err)
		}
		cold := catalog.ProbeIdentityDomain(q)
		peer := catalog.ProbeAttachIdentity(cold)
		startErr := catalog.ProbeStartIdentity(cold, ctx)
		if test.wantErr {
			if startErr == nil {
				t.Fatal("cold domain opened with an absent status")
			}
			if _, err := catalog.ProbeClientWrite(peer, ctx, req(peerTx, "identity.pb", next, len(nextStatus))); err == nil {
				t.Fatal("cold attachment wrote after refused recovery")
			}
		} else {
			if startErr != nil {
				t.Fatal(startErr)
			}
			if err := catalog.ProbeClientRefresh(peer, ctx); err != nil {
				t.Fatal(err)
			}
			prior, ok := fb.object(root)
			if !ok {
				t.Fatal("missing canonical root")
			}
			// This would fit the root's free bytes, but not the retained ceiling. Do not retry unchanged.
			if _, err := catalog.ProbeIdentityOpen(peer, ctx, peerTx, int64(len(next)+len(nextStatus)+1)+spare); fakeTypeOf(err) != errors.TypeResourceExhausted {
				t.Fatalf("one-byte overcommit not refused: %v", err)
			}
			if after, ok := fb.object(root); !ok || prior.ETag != after.ETag {
				t.Fatal("refused allocation changed the root")
			}
			if test.landAtPage != "" {
				page := fb.arm(fakeFault{Match: fb.on(fakeList, test.landAtPage), Hold: true})
				scan := context.Pool(ctx).Group()
				var grantErr error
				scan.Go(ctx, func(ctx context.Context) error {
					_, grantErr = catalog.ProbeIdentityOpen(peer, ctx, peerTx, int64(len(next)+len(nextStatus)))
					return nil
				})
				page.InFlight()
				h.Apply()
				h.Respond(fakeLost)
				page.Apply()
				page.Respond(fakeAnswered)
				// Only the transactions page sees the inserted bytes. The later insert stays fully funded, but
				// need not also be charged as listed: with only one insertion the earlier cut really existed.
				if err := scan.Wait(ctx); err != nil {
					t.Fatal(err)
				}
				if test.landAtPage == "transactions/" && fakeTypeOf(grantErr) != errors.TypeTemporaryUnavailable ||
					test.landAtPage == "maintenance/" && grantErr != nil {
					t.Fatalf("%s: grant returned %v", test.name, grantErr)
				}
				if err := catalog.ProbeClientRefresh(peer, ctx); err != nil {
					t.Fatal(err)
				}
			}
			var peerHold *fakeArmed
			if test.latePair {
				peerHold = fb.arm(fakeFault{Match: fb.on(fakePut, chTxRel(peerTx, "identity.pb")), Hold: true})
			} else if test.losePeer {
				fb.arm(fakeFault{Match: fb.on(fakePut, chTxRel(peerTx, "identity.pb")), Reply: fakeDropped})
			}
			if peerHold != nil {
				call, cancel := context.WithCancel(ctx)
				g := context.Pool(ctx).Group()
				g.Go(ctx, func(context.Context) error {
					_, err = catalog.ProbeClientWrite(peer, call, req(peerTx, "identity.pb", next, len(nextStatus)))
					return nil
				})
				peerHold.InFlight()
				cancel()
				if join := g.Wait(ctx); join != nil || !peerHold.Abandoned() {
					t.Fatalf("peer send did not outlast its caller: %v", join)
				}
			} else {
				_, err = catalog.ProbeClientWrite(peer, ctx, req(peerTx, "identity.pb", next, len(nextStatus)))
			}
			if test.losePeer {
				if fakeTypeOf(err) != errors.TypeIndeterminateCommit {
					t.Fatalf("missing ambiguous second create: %v", err)
				}
				fresh := catalog.ProbeIdentityDomain(q)
				if err := catalog.ProbeStartIdentity(fresh, ctx); err != nil {
					t.Fatal(err)
				}
				peer = catalog.ProbeAttachIdentity(fresh)
				if _, err := catalog.ProbeIdentityOpen(peer, ctx, thirdID, spare+1); fakeTypeOf(err) != errors.TypeResourceExhausted {
					t.Fatalf("the second absent create lost its charge: %v", err)
				}
				if !test.loseThird && !test.latePair {
					checkOmittedReadFaults(t, fb, scope, capacity, spare, [3]model.TransactionID{tx, peerTx, thirdID})
				}
				if test.latePair {
					// All transactions pages have returned, but the inventory has not finished.
					page := fb.arm(fakeFault{Match: fb.on(fakeList, "maintenance/"), Hold: true})
					work := context.Pool(ctx).Group()
					var openErr error
					work.Go(ctx, func(ctx context.Context) error {
						_, openErr = catalog.ProbeIdentityOpen(peer, ctx, thirdID, spare)
						return nil
					})
					page.InFlight()
					first, second := h, peerHold
					ids := [3]model.TransactionID{tx, peerTx, thirdID}
					if test.peerFirst {
						first, second = second, first
						ids[0], ids[1] = ids[1], ids[0]
					}
					first.Apply()
					first.Respond(fakeLost)
					page.Apply()
					page.Respond(fakeAnswered)
					if err := work.Wait(ctx); err != nil || fakeTypeOf(openErr) != errors.TypeTemporaryUnavailable {
						t.Fatalf("accepted omission after late insert: %v (join %v)", openErr, err)
					}
					checkListedPair(t, fb, scope, capacity, spare, ids)
					second.Apply()
					second.Respond(fakeLost)
					checkListedPair(t, fb, scope, capacity, spare, ids)
					if err := catalog.ProbeClientRefresh(peer, ctx); err != nil {
						t.Fatal(err)
					}
				}
				if test.loseThird {
					fb.arm(fakeFault{Match: fb.on(fakePut, chTxRel(thirdID, "identity.pb")), Reply: fakeDropped})
				}
				_, err = catalog.ProbeClientWrite(peer, ctx, req(thirdID, "identity.pb", last, len(lastStatus)))
				if test.loseThird {
					if fakeTypeOf(err) != errors.TypeIndeterminateCommit {
						t.Fatalf("expected third create to be ambiguous: %v", err)
					}
					if err := catalog.ProbeStartIdentity(catalog.ProbeIdentityDomain(q), ctx); fakeTypeOf(err) != errors.TypeTemporaryUnavailable {
						t.Fatalf("three absent identities did not block cold start: %v", err)
					}
				} else if err != nil {
					t.Fatal(err)
				} else if _, err := catalog.ProbeClientWrite(peer, ctx, req(thirdID, "status.pb", lastStatus, 0)); err != nil {
					t.Fatal(err)
				}
			} else {
				if err != nil {
					t.Fatal(err)
				}
				if _, err := catalog.ProbeClientWrite(peer, ctx, req(peerTx, "status.pb", nextStatus, 0)); err != nil {
					t.Fatal(err)
				}
			}
			if _, ok := fb.object(chTxRel(tx, test.held)); ok != (test.landAtPage != "" || test.latePair) {
				t.Fatal("successor replayed absent identity")
			}
		}
		if test.landAtPage == "" && !test.latePair {
			h.Apply()
			h.Respond(fakeLost)
		}
		if err := catalog.ProbeStartIdentity(cold, ctx); err != nil {
			t.Fatal(err)
		}
		if err := catalog.ProbeClientRefresh(peer, ctx); err != nil {
			t.Fatal(err)
		}
		if n := len(fb.journal(fakeSent, match)); n != 1 {
			t.Fatalf("%s: held target got %d sends", test.name, n)
		}
		if test.wantErr || test.losePeer {
			continue
		}
		if _, err := catalog.ProbeClientWrite(peer, ctx, req(tx, "status.pb", status, 0)); err != nil {
			t.Fatal(err)
		}
		for rel, want := range map[string][]byte{
			chTxRel(tx, "identity.pb"): raw, chTxRel(tx, "status.pb"): status,
			chTxRel(peerTx, "identity.pb"): next, chTxRel(peerTx, "status.pb"): nextStatus,
		} {
			if obj, ok := fb.object(rel); !ok || !bytes.Equal(obj.Data, want) {
				t.Fatalf("missing or changed target %s", rel)
			}
		}
		if _, used, err := catalog.ProbeInventory(ctx, q); err != nil || used != capacity {
			t.Fatalf("actual counted bytes %d, want exact ceiling %d: %v", used, capacity, err)
		}
	}
}
