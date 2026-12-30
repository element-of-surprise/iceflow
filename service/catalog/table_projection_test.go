package catalog_test

import (
	"slices"
	"testing"

	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"google.golang.org/protobuf/proto"
)

// TestProjectIndexEdit checks replacement of one of two same-table descriptors without changing the table or a peer.
func TestProjectIndexEdit(t *testing.T) {
	t.Parallel()
	c := newCCCase(t, ccTables)
	k := c.cand()
	for _, id := range []int{100, 101} {
		rule, err := model.FreezeConstraint(t.Context(), codecKey(id, fixtureUUID(id), false, 1))
		if err != nil {
			t.Fatal(err)
		}
		k.edit(t, ccOrders, func(tb *model.Table) {
			tb.Constraints = append(tb.Constraints, rule)
			tb.Indexes = append(tb.Indexes, codecIndex(ccOrders, id))
		})
	}
	base := c.base.Snapshot.SetTables(k.state().Tables)
	idx := codecIndex(ccOrders, 101)
	idx.Manifest.Digest[0] ^= 1
	idx.Manifest.Location += ".new"
	tests := []struct {
		name    string
		change  func(*ccCand, *catalog.IndexEdit)
		wantErr bool
	}{
		{name: "Success: replace only the second descriptor"},
		{"Error: different expected manifest", func(_ *ccCand, e *catalog.IndexEdit) { e.Index.Manifest.Digest[1] ^= 1 }, true},
		{"Error: missing key", func(_ *ccCand, e *catalog.IndexEdit) { e.Index.ConstraintID = fixtureUUID(999) }, true},
		{"Error: no persisted change", func(s *ccCand, e *catalog.IndexEdit) {
			e.Index = codecIndex(ccOrders, 101)
			s.edit(t, ccOrders, func(tb *model.Table) { tb.Indexes[1] = e.Index })
		}, true},
		{"Error: different bytes at the old immutable name", func(s *ccCand, e *catalog.IndexEdit) {
			e.Index.Manifest.Location = codecIndex(ccOrders, 101).Manifest.Location
			s.edit(t, ccOrders, func(tb *model.Table) { tb.Indexes[1] = e.Index })
		}, true},
		{"Error: sibling descriptor removed", func(s *ccCand, _ *catalog.IndexEdit) {
			s.edit(t, ccOrders, func(tb *model.Table) { tb.Indexes = tb.Indexes[1:] })
		}, true},
		{"Error: metadata changed", func(s *ccCand, _ *catalog.IndexEdit) {
			s.edit(t, ccOrders, func(tb *model.Table) { tb.Metadata.Digest[0] ^= 1 })
		}, true},
		{"Error: peer owner changed", func(s *ccCand, _ *catalog.IndexEdit) {
			s.edit(t, ccItems, func(tb *model.Table) { tb.Owner.Epoch++ })
		}, true},
	}
	for _, test := range tests {
		state := ckClone(k).edit(t, ccOrders, func(tb *model.Table) { tb.Indexes[1] = idx })
		edit := catalog.IndexEdit{Base: base, Table: ccOrders, Index: idx}
		if test.change != nil {
			test.change(state, &edit)
		}
		pre, post, err := state.state().ProjectIndexEdit(t.Context(), edit)
		if (err != nil) != test.wantErr || err != nil && (pre.Table != nil || post.Table != nil) {
			t.Fatalf("%s: wrong result: %v", test.name, err)
		}
		if err == nil && (pre.Graph != post.Graph || pre.State == post.State || pre.Table.IndexDescriptorsSha256 == post.Table.IndexDescriptorsSha256) {
			t.Fatal(test.name, "wrong semantic projections")
		}
	}
}

// TestProjectRebuiltHead compares one persisted head and a complete set of rebuilt keys, including an optional
// newly indexed constraint. Malformed declarations must fail even when the candidate agrees with them.
func TestProjectRebuiltHead(t *testing.T) {
	t.Parallel()
	c := newCCCase(t, ccTables)
	k := c.cand()
	var refs []model.IndexRef
	for _, id := range []int{100, 101, 102} {
		rule, err := model.FreezeConstraint(t.Context(), codecKey(id, fixtureUUID(id), false, 1))
		if err != nil {
			t.Fatal(err)
		}
		ref := codecIndex(ccOrders, id)
		k.edit(t, ccOrders, func(tb *model.Table) {
			tb.Constraints = append(tb.Constraints, rule)
			if id != 101 {
				tb.Indexes = append(tb.Indexes, ref)
			}
		})
		ref.Manifest.Location += ".new"
		ref.Manifest.Digest[0] ^= 1
		refs = append(refs, ref)
	}
	base := c.base.Snapshot.SetTables(k.state().Tables)
	tb, _ := base.GetTables().Get(ccOrders)
	head := tb.GetMetadata()
	head.Location += ".new"
	head.Digest[0] ^= 1
	tests := []struct {
		name    string
		change  func(*catalog.RebuiltHead)
		peer    bool
		wantErr bool
	}{
		{name: "Success: replace two descriptors and insert a new key between them"},
		{name: "Success: replace only the two base descriptors", change: func(e *catalog.RebuiltHead) {
			e.Indexes = slices.Delete(e.Indexes, 1, 2)
		}},
		{name: "Error: omit the last old key but install another", change: func(e *catalog.RebuiltHead) { e.Indexes = e.Indexes[:2] }, wantErr: true},
		{name: "Error: swap old manifest names", change: func(e *catalog.RebuiltHead) {
			e.Indexes[0].Manifest.Location = tb.GetIndexes().Get(1).Manifest.Location
		}, wantErr: true},
		{name: "Error: two keys share one fresh name", change: func(e *catalog.RebuiltHead) {
			e.Indexes[1].Manifest.Location = e.Indexes[0].Manifest.Location
		}, wantErr: true},
		{name: "Error: aliases new head", change: func(e *catalog.RebuiltHead) { e.Indexes[0].Manifest.Location = head.Location }, wantErr: true},
		{name: "Error: unordered rebuilds", change: func(e *catalog.RebuiltHead) { slices.Reverse(e.Indexes) }, wantErr: true},
		{name: "Error: duplicate key", change: func(e *catalog.RebuiltHead) { e.Indexes[1].ConstraintID = e.Indexes[0].ConstraintID }, wantErr: true},
		{name: "Error: peer owner changed", peer: true, wantErr: true},
	}
	for _, test := range tests {
		edit := catalog.RebuiltHead{Edit: catalog.MetadataEdit{Base: base, Table: ccOrders, Head: head}, Indexes: slices.Clone(refs)}
		if test.change != nil {
			test.change(&edit)
		}
		next := ckClone(k).edit(t, ccOrders, func(tb *model.Table) { tb.Metadata, tb.Indexes = head, slices.Clone(edit.Indexes) })
		if test.peer {
			next.edit(t, ccItems, func(tb *model.Table) { tb.Owner.Epoch++ })
		}
		pre, post, err := next.state().ProjectRebuiltHead(t.Context(), edit)
		if (err != nil) != test.wantErr || err != nil && (pre != (catalog.TableProjection{}) || post != (catalog.TableProjection{})) {
			t.Fatalf("%s: wrong result: %v", test.name, err)
		}
		if err == nil && (pre.State == post.State || pre.Graph != post.Graph || pre.Table.IndexDescriptorsSha256 == post.Table.IndexDescriptorsSha256) {
			t.Fatal(test.name, "wrong persisted projection")
		}
	}
}

// TestProjectIndexedHead rejects stale bindings even when the candidate makes exactly the requested substitutions.
func TestProjectIndexedHead(t *testing.T) {
	t.Parallel()
	c := newCCCase(t, ccTables)
	tests := []struct {
		name                            string
		sibling, sameHead, sameManifest bool
		wantErr                         bool
	}{
		{name: "Success: move both native head and only descriptor"},
		{name: "Error: retained sibling still binds the old head", sibling: true, wantErr: true},
		{name: "Error: reused native metadata name", sameHead: true, wantErr: true},
		{name: "Error: reused index manifest name", sameManifest: true, wantErr: true},
	}
	for _, test := range tests {
		k := c.cand()
		indexes := []int{100}
		if test.sibling {
			indexes = append(indexes, 101)
		}
		for _, id := range indexes {
			rule, err := model.FreezeConstraint(t.Context(), codecKey(id, fixtureUUID(id), false, 1))
			if err != nil {
				t.Fatal(err)
			}
			k.edit(t, ccOrders, func(tb *model.Table) {
				tb.Constraints = append(tb.Constraints, rule)
				tb.Indexes = append(tb.Indexes, codecIndex(ccOrders, id))
			})
		}
		base := c.base.Snapshot.SetTables(k.state().Tables)
		target, _ := base.GetTables().Get(ccOrders)
		head, idx := target.GetMetadata(), target.GetIndexes().Get(0)
		head.Digest[0] ^= 1
		idx.Manifest.Digest[0] ^= 1
		if !test.sameHead {
			head.Location += ".new"
		}
		if !test.sameManifest {
			idx.Manifest.Location += ".new"
		}
		next := ckClone(k).edit(t, ccOrders, func(tb *model.Table) { tb.Metadata, tb.Indexes[0] = head, idx })
		pre, post, err := next.state().ProjectIndexedHead(t.Context(), catalog.IndexEdit{Base: base, Table: ccOrders, Index: idx}, head)
		if (err != nil) != test.wantErr || err != nil && (pre.Table != nil || post.Table != nil) {
			t.Fatalf("%s: wrong result: %v", test.name, err)
		}
	}
}

// indexedScanBase supplies two distinct keys and descriptors so losing either changes the persisted table digest.
func indexedScanBase(t *testing.T) (model.ImCatalogSnapshot, *ccCand) {
	t.Helper()
	c := newCCCase(t, ccTables)
	k := c.cand()
	for i, name := range []model.TableName{ccOrders, ccItems} {
		id := 100 + i
		constraint, err := model.FreezeConstraint(t.Context(), codecKey(id, "uk", false, 1))
		if err != nil {
			t.Fatal(err)
		}
		k.edit(t, name, func(tb *model.Table) {
			tb.Constraints, tb.Indexes = []model.Constraint{constraint}, []model.IndexRef{codecIndex(name, id)}
		})
	}
	return c.base.Snapshot.SetTables(k.state().Tables), k
}

// TestProjectScanEdit requires exactly the target's descriptor removal and new metadata. The metadata-only
// projection must still reject that change; scan mode must not drop an index on any other table.
func TestProjectScanEdit(t *testing.T) {
	t.Parallel()
	base, k := indexedScanBase(t)
	target, _ := base.GetTables().Get(ccOrders)
	head := target.GetMetadata()
	head.Digest[0] ^= 1
	for _, test := range []struct {
		name                               string
		keepTarget, dropPeer, keepMetadata bool
		wantErr                            bool
	}{
		{name: "Success: replace only the indexed target"},
		{name: "Error: stale target descriptor", keepTarget: true, wantErr: true},
		{name: "Error: peer descriptor removed", dropPeer: true, wantErr: true},
		{name: "Error: remove index without replacing head", keepMetadata: true, wantErr: true},
	} {
		candidate := ckClone(k)
		expected := head
		if test.keepMetadata {
			expected = target.GetMetadata()
		}
		candidate.edit(t, ccOrders, func(tb *model.Table) {
			tb.Metadata = expected
			if !test.keepTarget {
				tb.Indexes = nil
			}
		})
		if test.dropPeer {
			candidate.edit(t, ccItems, func(tb *model.Table) { tb.Indexes = nil })
		}
		edit := catalog.MetadataEdit{Base: base, Table: ccOrders, Head: expected}
		state := candidate.state()
		pre, post, err := state.ProjectScanEdit(t.Context(), edit)
		if (err != nil) != test.wantErr {
			t.Fatalf("%s: %v", test.name, err)
		}
		if test.wantErr {
			if pre.Table != nil || post.Table != nil {
				t.Fatal(test.name, "partial projection")
			}
			continue
		}
		if pre.Table.IndexDescriptorsSha256 == post.Table.IndexDescriptorsSha256 || pre.Graph != post.Graph ||
			pre.Table.ConstraintsSha256 != post.Table.ConstraintsSha256 {
			t.Fatal(test.name, "wrong enforcement projection")
		}
		if _, _, err := state.ProjectEdit(t.Context(), edit); err == nil {
			t.Fatal(test.name, "metadata-only projection accepted dropped descriptor")
		}
	}
}

// TestProjectScanPair checks joint descriptor removal against the independently supplied metadata changes.
// The ordinary metadata-only projection must keep refusing the downgrade.
func TestProjectScanPair(t *testing.T) {
	t.Parallel()
	base, k := indexedScanBase(t)
	tests := []struct {
		name        string
		change, cut [2]bool
		wantErr     bool
	}{
		{"Success: both writers replaced", [2]bool{true, true}, [2]bool{true, true}, false},
		{"Success: one replacement and one unchanged index", [2]bool{false, true}, [2]bool{false, true}, false},
		{"Success: both targets miss", [2]bool{}, [2]bool{}, false},
		{"Error: retain stale descriptor after replacement", [2]bool{true, true}, [2]bool{true, false}, true},
		{"Error: remove descriptor of unchanged participant", [2]bool{true, false}, [2]bool{true, true}, true},
	}
	for _, test := range tests {
		candidate := ckClone(k)
		var heads []catalog.MetadataHead
		for i, name := range []model.TableName{ccItems, ccOrders} {
			tb, _ := base.GetTables().Get(name)
			head := tb.GetMetadata()
			if test.change[i] {
				head.Digest[0] ^= 1
			}
			heads = append(heads, catalog.MetadataHead{Table: name, Head: head})
			candidate.edit(t, name, func(tb *model.Table) {
				tb.Metadata = head
				if test.cut[i] {
					tb.Indexes = nil
				}
			})
		}
		state, edit := candidate.state(), catalog.HeadEdits{Base: base, Heads: heads}
		pre, post, err := state.ProjectScanPair(t.Context(), edit)
		if (err != nil) != test.wantErr || err != nil && (pre != nil || post != nil) {
			t.Fatal(test.name, "partial or unexpected projection", err)
		}
		if test.wantErr {
			continue
		}
		for i, h := range heads {
			tb, _ := base.GetTables().Get(h.Table)
			if pre[i].Table.TableUuid != tb.GetID().String() || pre[i].Graph != post[i].Graph ||
				(pre[i].Table.IndexDescriptorsSha256 != post[i].Table.IndexDescriptorsSha256) != test.cut[i] {
				t.Fatal(test.name, "wrong scan projection", i)
			}
		}
		if _, _, err := state.ProjectHeads(t.Context(), edit); (err != nil) != (test.cut != [2]bool{}) {
			t.Fatal(test.name, "wrong metadata-only result", err)
		}
	}
}

// TestProjectHeads checks a joint pair of metadata edits against independently encoded base and final states.
// Neither one edit nor a repeated target can stand in for the pair; input order selects output order only.
func TestProjectHeads(t *testing.T) {
	t.Parallel()
	c := newCCCase(t, ccTables)
	base := c.base.Snapshot
	k := c.cand()
	var heads []catalog.MetadataHead
	for _, name := range []model.TableName{ccOrders, ccItems} {
		tb, _ := base.GetTables().Get(name)
		ref := tb.GetMetadata()
		ref.Digest[0] ^= 1
		k.edit(t, name, func(t *model.Table) { t.Metadata = ref })
		heads = append(heads, catalog.MetadataHead{Table: name, Head: ref})
	}
	state := k.state()
	old, pre, graph := ccStates(t, base.GetTables())
	newTables, post, _ := ccStates(t, state.Tables)
	for _, test := range []struct {
		name    string
		heads   []catalog.MetadataHead
		wantErr bool
	}{
		{"Success: both edits in supplied order", heads, false},
		{"Success: reversed edits keep the same whole-state hashes", []catalog.MetadataHead{heads[1], heads[0]}, false},
		{"Error: second changed table omitted", heads[:1], true},
		{"Error: duplicate target", []catalog.MetadataHead{heads[0], heads[0]}, true},
		{"Error: no expected edit", nil, true},
	} {
		before, after, err := state.ProjectHeads(t.Context(), catalog.HeadEdits{Base: base, Heads: test.heads})
		if (err != nil) != test.wantErr || err != nil && (before != nil || after != nil) {
			t.Fatalf("%s: partial or unexpected projections: %v", test.name, err)
		}
		if test.wantErr {
			continue
		}
		if len(before) != len(test.heads) || len(after) != len(test.heads) {
			t.Fatal(test.name)
		}
		for i, h := range test.heads {
			tb, _ := base.GetTables().Get(h.Table)
			id := tb.GetID()
			if !proto.Equal(before[i].Table, old[id]) || !proto.Equal(after[i].Table, newTables[id]) || before[i].State != ckDigest(t, pre) || after[i].State != ckDigest(t, post) || before[i].Graph != ckDigest(t, graph) || after[i].Graph != before[i].Graph {
				t.Fatalf("%s: wrong joint projection for %s", test.name, id)
			}
		}
	}
}

// TestProjectEdit distinguishes the target metadata edit from changes that even a correct constraint-graph
// digest would miss. The expected head is supplied independently of the candidate. No case may access storage.
func TestProjectEdit(t *testing.T) {
	t.Parallel()
	c := newCCCase(t, ccTables)
	base := c.base.Snapshot
	target, ok := base.GetTables().Get(ccOrders)
	if !ok {
		t.Fatal("fixture has no target")
	}
	head := target.GetMetadata()
	head.Digest[0] ^= 1
	edit := catalog.MetadataEdit{Base: base, Table: ccOrders, Head: head}
	tests := []struct {
		name    string
		change  func(*ccCand)
		wantErr bool
	}{
		{name: "Success: only the expected target metadata changes"},
		{"Success: observed byte sizes are not persisted", func(k *ccCand) {
			k.edit(t, ccOrders, func(tb *model.Table) { tb.Metadata.Size++ })
			k.proof.Size++
		}, false},
		{"Error: target was not replaced", func(k *ccCand) {
			k.edit(t, ccOrders, func(tb *model.Table) { tb.Metadata = target.GetMetadata() })
		}, true},
		{"Error: wrong target head", func(k *ccCand) {
			k.edit(t, ccOrders, func(tb *model.Table) { tb.Metadata.Digest[1] ^= 1 })
		}, true},
		{"Error: unrelated table metadata also changes", func(k *ccCand) {
			k.edit(t, ccItems, func(tb *model.Table) { tb.Metadata.Digest[1] ^= 1 })
		}, true},
		{"Error: target drops its ACL", func(k *ccCand) {
			k.edit(t, ccOrders, func(tb *model.Table) { tb.ACL = nil })
		}, true},
		{"Error: target owner changed", func(k *ccCand) {
			k.edit(t, ccOrders, func(tb *model.Table) { tb.Owner.Epoch++ })
		}, true},
		{"Error: namespace grant added", func(k *ccCand) {
			k.grants = append(k.grants, model.NamespaceGrant{Namespace: "ops", Principal: c.other})
		}, true},
		{"Error: generation proof substituted", func(k *ccCand) { k.proof.Digest[0] ^= 1 }, true},
	}
	mark := len(c.e.fb.events())
	for _, test := range tests {
		k := c.cand().edit(t, ccOrders, func(tb *model.Table) { tb.Metadata = head })
		if test.change != nil {
			test.change(k)
		}
		state := k.state()
		before, after, err := state.ProjectEdit(t.Context(), edit)
		if (err != nil) != test.wantErr || len(c.e.fb.events()) != mark {
			t.Fatalf("%s: unexpected result or I/O: %v", test.name, err)
		}
		if test.wantErr {
			if before != (catalog.TableProjection{}) || after != (catalog.TableProjection{}) ||
				rcCheckErr(err, true, errors.TypeInvalidArgument, rcPermanent) != "" {
				t.Fatalf("%s: partial projection or wrong refusal: %v", test.name, err)
			}
			continue
		}
		old, pre, graph := ccStates(t, base.GetTables())
		newTables, post, _ := ccStates(t, state.Tables)
		id := target.GetID()
		if !proto.Equal(before.Table, old[id]) || !proto.Equal(after.Table, newTables[id]) ||
			before.State != ckDigest(t, pre) || after.State != ckDigest(t, post) || before.Graph != ckDigest(t, graph) || before.Graph != after.Graph {
			t.Fatalf("%s: unexpected target images or whole-catalog hashes", test.name)
		}
	}
}
