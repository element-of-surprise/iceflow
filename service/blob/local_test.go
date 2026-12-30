//go:build iceflow_local_demo

package blob_test

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"io"
	"testing"
	"time"

	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/errors"
)

// TestLocalReader proves that the client given to table I/O can read confirmed bytes but cannot create, replace,
// lease or delete anything in the same namespace, even with the real version and lease ID.
func TestLocalReader(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s, err := blob.NewLocal(ctx, "warehouse", "local")
	if err != nil {
		t.Fatal(err)
	}
	write, read := s.Client(), s.Reader()
	b := []byte("verified")
	a := blob.PutArgs{Location: "target", Body: newReader(b, nil), Size: int64(len(b)), SHA256: sha256.Sum256(b), IfNoneMatch: true}
	put, err := write.Put(ctx, a)
	if err != nil {
		t.Fatal(err)
	}
	lease := blob.LeaseArgs{Location: a.Location, ID: leaseA, Duration: 15 * time.Second}
	if _, err := write.AcquireLease(ctx, lease); err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name    string
		call    func() error
		wantErr bool
	}{
		{"Success: list the verified version", func() error {
			var entries []blob.ObjectInfo
			err := read.List(ctx, "", func(o blob.ObjectInfo) error { entries = append(entries, o); return nil })
			if len(entries) != 1 || entries[0].ETag != put.ETag || entries[0].Ref.Location != "az://warehouse/local/target" {
				t.Fatal("unexpected listing")
			}
			return err
		}, false},
		{"Error: create through reader", func() error { a.Location = "new"; a.Body = newReader(b, nil); _, err := read.Put(ctx, a); return err }, true},
		{"Error: replace with the real version and lease", func() error {
			a.Location, a.IfNoneMatch, a.IfMatch, a.LeaseID, a.Body = "target", false, put.ETag, leaseA, newReader(b, nil)
			_, err := read.Put(ctx, a)
			return err
		}, true},
		{"Error: delete with the real version", func() error { return read.Delete(ctx, "target", put.ETag) }, true},
		{"Error: acquire", func() error {
			_, err := read.AcquireLease(ctx, blob.LeaseArgs{Location: "target", ID: leaseB, Duration: 15 * time.Second})
			return err
		}, true},
		{"Error: renew the writer's actual lease", func() error { _, err := read.RenewLease(ctx, "target", leaseA); return err }, true},
		{"Error: release the writer's actual lease", func() error { return read.ReleaseLease(ctx, "target", leaseA) }, true},
	}
	for _, test := range tests {
		err := test.call()
		if (err != nil) != test.wantErr || test.wantErr && classOf(err).typ != errors.TypeUnsupportedOperation {
			t.Fatalf("%s: %v", test.name, err)
		}
	}
	if err := write.ReleaseLease(ctx, "target", leaseA); err != nil {
		t.Fatal(err)
	}
	o, err := read.Get(ctx, "target")
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(o.Body)
	if err := errors.Join(err, o.Body.Close()); err != nil || string(got) != string(b) || o.ETag != put.ETag {
		t.Fatalf("reader mutated target, %v", err)
	}
	if _, err := read.Get(ctx, "new"); !blob.MissingObject(err) {
		t.Fatalf("reader did not establish absence of the refused create: %v", err)
	}
	if blob.MissingObject(errors.E(ctx, errors.CatStorage, errors.TypeNotFound, errors.New("unqualified refusal"))) {
		t.Fatal("unqualified storage refusal established object absence")
	}
}

// TestLocalPutProgress distinguishes transient pauses from a stalled replacement, including during its EOF probe.
// Refused replacements must leave the preceding version and its bytes readable.
func TestLocalPutProgress(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	ns, err := blob.NewLocal(ctx, "warehouse", "local")
	if err != nil {
		t.Fatal(err)
	}
	c := ns.Client()
	old := []byte("old")
	tests := []struct {
		name          string
		before, after int
		reads         int
		wantErr       bool
	}{
		{"Success: progress resets the empty-read count", 99, 99, 200, false},
		{"Error: stalled payload", 100, 0, 100, true},
		{"Error: stalled EOF confirmation", 0, 100, 101, true},
	}
	for i, test := range tests {
		a := blob.PutArgs{Location: fmt.Sprintf("target%d", i), Body: newReader(old, nil), Size: int64(len(old)), SHA256: digest(old), IfNoneMatch: true}
		prior, err := c.Put(ctx, a)
		if err != nil {
			t.Fatal(err)
		}
		data := []byte("x")
		body := &pausingBody{data: data, before: test.before, after: test.after}
		a.Body, a.Size, a.SHA256, a.IfMatch, a.IfNoneMatch = body, int64(len(data)), digest(data), prior.ETag, false
		result, err := c.Put(ctx, a)
		if (err != nil) != test.wantErr || body.reads != test.reads ||
			test.wantErr && (!errors.Is(err, io.ErrNoProgress) || result != (blob.WriteResult{})) {
			t.Fatalf("%s: %d reads, result %+v: %v", test.name, body.reads, result, err)
		}
		want, tag := data, result.ETag
		if test.wantErr {
			want, tag = old, prior.ETag
		}
		o, err := ns.Reader().Get(ctx, a.Location)
		if err != nil {
			t.Fatal(err)
		}
		got, err := io.ReadAll(o.Body)
		if err := errors.Join(err, o.Body.Close()); err != nil || !bytes.Equal(got, want) || o.ETag != tag {
			t.Fatalf("%s: read back %q at %s: %v", test.name, got, o.ETag, err)
		}
	}
}

// TestLocalLeaseID checks that malformed renewals and releases yield no observation of the target or its lease.
func TestLocalLeaseID(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s, err := blob.NewLocal(ctx, "warehouse", "iceflow")
	if err != nil {
		t.Fatal(err)
	}
	c := s.Client()
	data := []byte("held")
	if _, err := c.Put(ctx, blob.PutArgs{Location: "held", Size: int64(len(data)), Body: newReader(data, nil),
		SHA256: sha256.Sum256(data), IfNoneMatch: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.AcquireLease(ctx, blob.LeaseArgs{Location: "held", ID: leaseA, Duration: 60 * time.Second}); err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name, target string
		id           blob.LeaseID
		release      bool
		wantErr      bool
	}{
		{"Error: renewal without an ID on an absent object", "absent", nilLease, false, true},
		{"Error: release without an ID on an absent object", "absent", nilLease, true, true},
		{"Error: renewal without an ID on a held object", "held", nilLease, false, true},
		{"Error: release without an ID on a held object", "held", nilLease, true, true},
		{"Success: original lease still renews", "held", leaseA, false, false},
		{"Success: original lease still releases", "held", leaseA, true, false},
	}
	for _, test := range tests {
		var timing blob.Time
		var err error
		if test.release {
			err = c.ReleaseLease(ctx, test.target, test.id)
		} else {
			timing, err = c.RenewLease(ctx, test.target, test.id)
		}
		// Callers must distinguish an invalid request from a storage observation or a lost grant.
		if (err != nil) != test.wantErr || test.wantErr && (classOf(err) != invalid || timing != (blob.Time{})) {
			t.Errorf("%s: timing %+v, error %v", test.name, timing, err)
		}
	}
}

// TestLocalVersions checks a conditional write while the old verified body remains open. Only a writer holding
// both this version and its own unexpired lease may replace it; a refused write leaves every observed byte intact.
func TestLocalVersions(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	tests := []struct {
		name    string
		fault   string
		wantErr bool
	}{
		{"Success: owner of version and lease", "", false},
		{"Error: stale version despite correct lease", "etag", true},
		{"Error: another client presenting the actual lease ID", "client", true},
		{"Error: missing lease on leased target", "lease", true},
		{"Error: forged body digest", "digest", true},
		{"Error: bytes beyond declared size", "size", true},
		{"Error: absolute location outside scope", "scope", true},
	}
	for _, test := range tests {
		s, err := blob.NewLocal(ctx, "warehouse", "iceflow")
		if err != nil {
			t.Fatal(err)
		}
		owner, other := s.Client(), s.Client()
		const name = "az://warehouse/iceflow/control/lifetimes.pb"
		data := []byte("initial")
		arg := blob.PutArgs{Location: name, Body: newReader(data, nil), Size: int64(len(data)), SHA256: sha256.Sum256(data), IfNoneMatch: true}
		first, err := owner.Put(ctx, arg)
		if err != nil || !first.ETag.Valid() || !first.Timing.Dispatched {
			t.Fatalf("%s: create: %v", test.name, err)
		}
		before, err := other.Get(ctx, "control/lifetimes.pb")
		if err != nil {
			t.Fatal(err)
		}
		lease := blob.LeaseArgs{Location: name, ID: leaseA, Duration: 15 * time.Second}
		if _, err := owner.AcquireLease(ctx, lease); err != nil {
			t.Fatal(err)
		}
		next := []byte("replacement")
		arg.Body, arg.Size, arg.SHA256 = newReader(next, nil), int64(len(next)), sha256.Sum256(next)
		arg.IfNoneMatch, arg.IfMatch, arg.LeaseID = false, first.ETag, leaseA
		client := owner
		switch test.fault {
		case "etag":
			arg.IfMatch = `"stale"`
		case "client":
			client = other
		case "lease":
			arg.LeaseID = nilLease
		case "digest":
			arg.SHA256[0] ^= 1
		case "size":
			arg.Size--
		case "scope":
			arg.Location = "az://warehouse/other/control/lifetimes.pb"
		}
		got, err := client.Put(ctx, arg)
		if (err != nil) != test.wantErr || test.wantErr && got.ETag != "" || !test.wantErr && got.ETag == first.ETag {
			t.Fatalf("%s: replacement: %v, %v", test.name, got, err)
		}
		if _, err := other.RenewLease(ctx, name, leaseA); classOf(err) != precondition {
			t.Fatalf("%s: foreign renewal: %v", test.name, err)
		}
		if err := other.ReleaseLease(ctx, name, leaseA); classOf(err) != precondition {
			t.Fatalf("%s: foreign release: %v", test.name, err)
		}
		if err := owner.ReleaseLease(ctx, name, leaseA); err != nil {
			t.Fatal(err)
		}
		if _, err := owner.AcquireLease(ctx, lease); classOf(err) != precondition {
			t.Fatalf("%s: replayed acquisition: %v", test.name, err)
		}
		after, err := other.Get(ctx, name)
		if err != nil {
			t.Fatal(err)
		}
		read := func(o blob.Object) string {
			t.Helper()
			raw, err := io.ReadAll(o.Body)
			if err := errors.Join(err, o.Body.Close()); err != nil {
				t.Fatal(err)
			}
			return string(raw)
		}
		want := string(next)
		if test.wantErr {
			want = string(data)
		}
		if read(before) != string(data) || read(after) != want {
			t.Fatalf("%s: stored or retained bytes changed", test.name)
		}
	}
}
