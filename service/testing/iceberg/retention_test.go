//go:build iceflow_iceberg_interop

package iceberg_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	ice "github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
)

// TestStagedExpirationPolicy exercises the pinned library's actual planner on fully loaded synthetic metadata
// with no usable filesystem or catalog. An expired branch loses its own retention floor, but not independent holds
// on its head or ancestor. A fork's retention floor follows parent IDs, not intervening sequence numbers on main.
// A tag on an expired fork head retains that snapshot without inheriting the branch's ancestor floor.
// A live fork's own snapshot-age window can retain its parent beyond the count floor without retaining main's sibling.
// Two branches on the same fork head retain ancestors under the surviving branch's policy, not the expired one's.
// A fork ref may expire even when the global age window retains every snapshot, including its former head.
// An unnamed fork head inside the global age window survives without retaining its old parent or acquiring a ref.
// At a recent fork head a one-hour ref survives as either a branch or a tag; only the branch has an ancestor floor.
// Extending only the alias lifetime lets its count floor protect the fork parent again. Surviving refs keep their
// original type, head and retention settings.
// An expired tag disappears even if main independently retains the tagged snapshot or a live branch on the same
// fork head retains both that snapshot and its parent. The transaction is never committed and the base still
// resolves each expired reference.
func TestStagedExpirationPolicy(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name           string
		min            int
		ref            table.RefType
		tagID          int64
		age            time.Duration
		branchAge      time.Duration
		expiringBranch bool
		liveAlias      bool
		expiringTag    bool
		fork           bool
		recentFork     bool
		wantShortHead  int64
		want           []int64
	}{
		{name: "Success: only the current snapshot remains", min: 1, age: time.Hour, want: []int64{3}},
		{name: "Success: an old unnamed fork head expires", min: 1, age: time.Hour, fork: true, want: []int64{3}},
		{name: "Success: a recent unnamed fork head survives without its parent", min: 1, age: time.Hour,
			fork: true, recentFork: true, want: []int64{3, 4}},
		{name: "Success: short-lived branch on a recent fork head retains its old parent", min: 1, age: time.Hour,
			fork: true, recentFork: true, expiringBranch: true, wantShortHead: 4, want: []int64{1, 3, 4}},
		{name: "Success: short-lived tag on a recent fork head retains no ancestor", min: 1, age: time.Hour,
			fork: true, recentFork: true, expiringTag: true, wantShortHead: 4, want: []int64{3, 4}},
		{name: "Success: count keeps the newest two ancestors", min: 2, age: time.Hour, want: []int64{2, 3}},
		{name: "Success: age protects snapshots even beyond minimum count", min: 1, age: 30 * 24 * time.Hour, want: []int64{1, 2, 3}},
		{name: "Success: an old tagged snapshot survives without its newer sibling", min: 1, ref: table.TagRef, tagID: 1, age: time.Hour, want: []int64{1, 3}},
		{name: "Success: secondary branch protects its head and retained ancestor", min: 1, ref: table.BranchRef, age: time.Hour, want: []int64{1, 2, 3}},
		{name: "Success: expired branch protects neither its head nor its ancestor", min: 1, age: time.Hour, expiringBranch: true, want: []int64{3}},
		{name: "Success: fork ref and otherwise unprotected snapshots expire", min: 1, age: time.Hour,
			fork: true, expiringBranch: true, want: []int64{3}},
		{name: "Success: fork ref alone expires with all snapshots inside the global window", min: 1, age: 30 * 24 * time.Hour,
			fork: true, expiringBranch: true, want: []int64{1, 2, 3, 4}},
		{name: "Success: main retains the expired branch head", min: 2, age: time.Hour, expiringBranch: true, want: []int64{2, 3}},
		{name: "Success: expiring a tag drops its otherwise unprotected snapshot", min: 1, age: time.Hour, expiringTag: true, want: []int64{3}},
		{name: "Success: expiring a fork tag drops its unprotected head and parent", min: 1, age: time.Hour,
			fork: true, expiringTag: true, want: []int64{3}},
		{name: "Success: branch on the expired tag's head retains its own parent", min: 1, age: time.Hour,
			fork: true, expiringTag: true, ref: table.BranchRef, want: []int64{1, 3, 4}},
		{name: "Success: tag expires but main retains its target", min: 2, age: time.Hour, expiringTag: true, want: []int64{2, 3}},
		{name: "Success: live tag retains only the expired branch ancestor", min: 1, ref: table.TagRef, tagID: 1, age: time.Hour, expiringBranch: true, want: []int64{1, 3}},
		{name: "Success: live fork retains its parent but not main's intervening snapshot", min: 1, ref: table.BranchRef, age: time.Hour, fork: true, want: []int64{1, 3, 4}},
		{name: "Success: a short fork window keeps only the two heads", min: 1, ref: table.BranchRef, age: time.Hour,
			fork: true, branchAge: time.Hour, want: []int64{3, 4}},
		{name: "Success: widening only the fork window retains its parent", min: 1, ref: table.BranchRef, age: time.Hour,
			fork: true, branchAge: 30 * 24 * time.Hour, want: []int64{1, 3, 4}},
		{name: "Success: surviving branch does not inherit expired alias's count floor", min: 1, ref: table.BranchRef,
			age: time.Hour, fork: true, branchAge: time.Hour, expiringBranch: true, want: []int64{3, 4}},
		{name: "Success: still-live alias independently retains the common fork parent", min: 1, ref: table.BranchRef,
			age: time.Hour, fork: true, branchAge: time.Hour, liveAlias: true, wantShortHead: 4, want: []int64{1, 3, 4}},
		{name: "Success: expiring alias does not shorten surviving branch's age window", min: 1, ref: table.BranchRef,
			age: time.Hour, fork: true, branchAge: 30 * 24 * time.Hour, expiringBranch: true, want: []int64{1, 3, 4}},
		{name: "Success: tag retains the fork point after its branch expires", min: 1, ref: table.TagRef, tagID: 1, age: time.Hour, fork: true, expiringBranch: true, want: []int64{1, 3}},
		{name: "Success: tag retains the fork head but not its expired branch floor", min: 1, ref: table.TagRef, tagID: 4,
			age: time.Hour, fork: true, expiringBranch: true, want: []int64{3, 4}},
		{name: "Success: main retains its own parent independently of the tagged fork head", min: 2, ref: table.TagRef, tagID: 4,
			age: time.Hour, fork: true, expiringBranch: true, want: []int64{2, 3, 4}},
	}
	for _, test := range tests {
		sc := ice.NewSchema(0, ice.NestedField{ID: 1, Name: "id", Type: ice.PrimitiveTypes.Int64})
		meta, err := table.NewMetadata(sc, ice.UnpartitionedSpec, table.UnsortedSortOrder, "file:///unused/retention", ice.Properties{table.PropertyFormatVersion: "2"})
		if err != nil {
			t.Fatal(err)
		}
		// Start the synthetic empty table before its first snapshot, without depending on sleep or clock overrides.
		epoch := time.Now().Add(-7 * 24 * time.Hour).UnixMilli()
		wire, err := json.Marshal(meta)
		if err != nil {
			t.Fatal(err)
		}
		var raw map[string]json.RawMessage
		if err := json.Unmarshal(wire, &raw); err != nil {
			t.Fatal(err)
		}
		raw["last-updated-ms"] = json.RawMessage(fmt.Sprint(epoch))
		wire, err = json.Marshal(raw)
		if err != nil {
			t.Fatal(err)
		}
		meta, err = table.ParseMetadataBytes(wire)
		if err != nil {
			t.Fatal(err)
		}
		b, err := table.MetadataBuilderFromBase(meta, "")
		if err != nil {
			t.Fatal(err)
		}
		for id := int64(1); id <= 3; id++ {
			s := &table.Snapshot{SnapshotID: id, SequenceNumber: id, TimestampMs: epoch + id, ManifestList: fmt.Sprintf("file:///unused/list-%d", id), Summary: &table.Summary{Operation: table.OpAppend}}
			if id > 1 {
				parent := id - 1
				s.ParentSnapshotID = &parent
			}
			if err := b.AddSnapshot(s); err != nil {
				t.Fatal(err)
			}
			if err := b.SetSnapshotRef(table.MainBranch, id, table.BranchRef); err != nil {
				t.Fatal(err)
			}
		}
		branchHead := int64(2)
		if test.fork {
			branchHead = 4
			parent := int64(1)
			timestamp := epoch + 4
			if test.recentFork {
				timestamp = time.Now().Add(-30 * time.Minute).UnixMilli()
			}
			err := b.AddSnapshot(&table.Snapshot{SnapshotID: branchHead, SequenceNumber: 4, ParentSnapshotID: &parent,
				TimestampMs: timestamp, ManifestList: "file:///unused/list-4", Summary: &table.Summary{Operation: table.OpAppend}})
			if err != nil {
				t.Fatal(err)
			}
		}
		switch test.ref {
		case table.TagRef:
			err = b.SetSnapshotRef("keep", test.tagID, table.TagRef)
		case table.BranchRef:
			if test.branchAge != 0 {
				err = b.SetSnapshotRef("keep", branchHead, table.BranchRef, table.WithMaxSnapshotAgeMs(test.branchAge.Milliseconds()))
			} else {
				err = b.SetSnapshotRef("keep", branchHead, table.BranchRef, table.WithMinSnapshotsToKeep(2))
			}
		}
		if err != nil {
			t.Fatal(err)
		}
		switch {
		case test.expiringBranch || test.liveAlias:
			refAge := time.Hour
			if test.liveAlias {
				refAge = 30 * 24 * time.Hour
			}
			err = b.SetSnapshotRef("short-lived", branchHead, table.BranchRef, table.WithMaxRefAgeMs(refAge.Milliseconds()), table.WithMinSnapshotsToKeep(2))
		case test.expiringTag:
			err = b.SetSnapshotRef("short-lived", branchHead, table.TagRef, table.WithMaxRefAgeMs(time.Hour.Milliseconds()))
		}
		if err != nil {
			t.Fatal(test.name, err)
		}
		base, err := b.Build()
		if err != nil {
			t.Fatal(err)
		}
		// Capture the values before staging without sharing any retention-setting pointers with the transaction.
		wire, err = json.Marshal(base)
		if err != nil {
			t.Fatal(test.name, err)
		}
		var original struct {
			Refs map[string]table.SnapshotRef `json:"refs"`
		}
		if err := json.Unmarshal(wire, &original); err != nil {
			t.Fatal(test.name, err)
		}
		ioCalls := 0
		deny := func(context.Context) (iceio.IO, error) {
			ioCalls++
			return nil, errors.New("staged expiration must not request FileIO")
		}
		tx := table.New(table.Identifier{"ns", "fixture"}, base, "file:///unused/base.metadata.json", deny, nil).NewTransaction()
		if err := tx.ExpireSnapshotsWithContext(t.Context(), table.WithOlderThan(test.age), table.WithRetainLast(test.min), table.WithPostCommit(false)); err != nil {
			t.Fatalf("%s: %v", test.name, err)
		}
		staged, err := tx.StagedTable()
		if err != nil {
			t.Fatal(err)
		}
		got := staged.Metadata()
		if len(base.Snapshots()) != int(max(3, branchHead)) {
			t.Fatalf("%s: staging changed the base snapshot inventory", test.name)
		}
		if test.expiringBranch || test.expiringTag {
			head := base.SnapshotByName("short-lived")
			if head == nil || head.SnapshotID != branchHead {
				t.Fatalf("%s: staging changed the base reference", test.name)
			}
		}
		var ids []int64
		for _, s := range got.Snapshots() {
			ids = append(ids, s.SnapshotID)
		}
		slices.Sort(ids)
		if !slices.Equal(ids, test.want) || got.CurrentSnapshot().SnapshotID != 3 || ioCalls != 0 {
			t.Fatalf("%s: got snapshots %v; FileIO requests %d", test.name, ids, ioCalls)
		}
		wantRefs := map[string]int64{table.MainBranch: 3}
		if test.wantShortHead != 0 {
			wantRefs["short-lived"] = test.wantShortHead
		}
		switch test.ref {
		case table.BranchRef:
			wantRefs["keep"] = branchHead
		case table.TagRef:
			wantRefs["keep"] = test.tagID
		}
		for name, ref := range got.Refs() {
			if id, ok := wantRefs[name]; !ok || id != ref.SnapshotID || name == "keep" && ref.Type != test.ref {
				t.Fatalf("%s: unexpected staged ref %s: %+v", test.name, name, ref)
			}
			prior, ok := original.Refs[name]
			if !ok || !ref.Equals(prior) {
				t.Fatalf("%s: staged ref %s differs from base: %+v, want %+v", test.name, name, ref, prior)
			}
			delete(wantRefs, name)
		}
		if len(wantRefs) != 0 {
			t.Fatalf("%s: missing staged refs %v", test.name, wantRefs)
		}
	}
}
