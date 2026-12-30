package catalog_test

import (
	"crypto/sha256"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// TestWriterIdentityProof exercises publication and durable-read paths with a consistent status-to-intent link.
// Neither recovery nor lookup may accept a substituted identity reference, replaced identity or excessive deadline.
func TestWriterIdentityProof(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name, change, action string
		active               bool
		wantErr              bool
	}{
		{"Success: fresh resolution verifies the original intent and identity", "", "resolve", false, false},
		{"Success: intent deadline may equal the admitted deadline", "equal", "resolve", false, false},
		{"Error: retained outcome intent names the wrong identity digest", "digest", "resolve", false, true},
		{"Error: retained outcome intent names the wrong identity location", "location", "resolve", false, true},
		{"Error: retained intent outlasts identity by one nanosecond", "deadline", "resolve", false, true},
		{"Error: publication receipt rejects an intent that outlasts its identity", "deadline", "receipt", false, true},
		{"Error: live attempt search refuses a substituted identity", "digest", "resolve", true, true},
		{"Error: live writer lookup refuses a substituted identity", "digest", "lookup", true, true},
		{"Error: retained proof refuses a replaced identity with the original intent", "identity", "resolve", false, true},
		{"Error: durable read release refuses a substituted identity", "digest", "read release", true, true},
		{"Error: terminal durable read lookup refuses a substituted identity", "digest", "read lookup", false, true},
		{"Error: release must not fence an active writer under the wrong identity", "digest", "release", true, true},
		{"Error: release refuses a deadline extended past admission", "deadline", "release", true, true},
	}
	for _, test := range tests {
		ctx := t.Context()
		fixture := pcWriter
		if strings.HasPrefix(test.action, "read ") {
			fixture = pcReader
		}
		x := fixture(t)
		cause := errors.E(ctx, errors.CatRequest, errors.TypeCanceled, errors.New("writer stopped"))
		release := catalog.ReleaseArgs{Registration: x.pinned.Registration, Cause: cause}
		if !test.active {
			if err := x.p.s.Release(ctx, release); err != nil {
				t.Fatal(err)
			}
		}
		if test.change == "identity" {
			rel := rtTxRel(x.id.Transaction, "identity.pb")
			var id storage.IdentityRecord
			ocDecode(t, x.e, rel, &id)
			id.CreatedAt = timestamppb.New(id.CreatedAt.AsTime().Add(-time.Nanosecond))
			body, err := proto.Marshal(&id)
			if err != nil {
				t.Fatal(err)
			}
			x.e.fb.seed(rel, body)
		} else if test.change != "" {
			v := proto.CloneOf(x.intent)
			switch test.change {
			case "digest":
				v.Identity.Sha256 = strings.Repeat("3", 64)
			case "location":
				v.Identity.Location += ".other"
			case "equal":
				v.AbsoluteDeadline = timestamppb.New(x.id.Deadline)
			case "deadline":
				v.AbsoluteDeadline = timestamppb.New(x.id.Deadline.Add(time.Nanosecond))
			}
			body, err := proto.Marshal(v)
			if err != nil {
				t.Fatal(err)
			}
			x.e.fb.seed(x.dir()+"intent.pb", body)
			rel := rtTxRel(x.id.Transaction, "status.pb")
			var st storage.StatusRecord
			ocDecode(t, x.e, rel, &st)
			ocAttempt(&st, 1).Execution.Intent.Sha256 = fmt.Sprintf("%x", sha256.Sum256(body))
			body, err = proto.Marshal(&st)
			if err != nil {
				t.Fatal(err)
			}
			x.e.fb.seed(rel, body)
		}
		mark := len(x.e.fb.events())
		var err error
		switch test.action {
		case "release", "read release":
			err = x.p.s.Release(ctx, release)
		case "lookup", "read lookup":
			_, err = x.e.open().s.Lookup(ctx, catalog.LookupArgs{Credential: x.e.access.credential(x.principal), Key: x.cmd.Key(), OutcomeOnly: true})
		case "receipt":
			_, err = x.e.open().s.ReadOutcome(ctx, x.e.access.credential(x.principal), x.cmd.Key())
		case "resolve":
			var res model.TransactionResult
			res, err = x.e.open().s.ResolveTransaction(ctx, x.id.Transaction)
			if err == nil && res.Type() != model.TransactionResultTypeUncommitted {
				t.Fatalf("%s: wrong recognized outcome: %v", test.name, res.Type())
			}
		}
		// Inconsistent identity evidence must stop recovery permanently, not classify the business failure.
		if diff := rcCheckErr(err, test.wantErr, errors.TypeCorruptMetadata, rcPermanent); diff != "" {
			t.Errorf("%s: %s", test.name, diff)
		}
		if puts := cwWrites(x.e.fb.events()[mark:], func(fakeRequest) bool { return true }); len(puts) != 0 {
			t.Errorf("%s: unexpected mutations: %v", test.name, puts)
		}
	}
}
