package catalog

import (
	"bytes"
	"crypto/sha256"
	"io"
	"strings"
	"testing"

	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/sizes"
)

// TestIcebergReadback verifies the pre-GET boundary, response bytes, ownership and close-before-success rule.
func TestIcebergReadback(t *testing.T) {
	t.Parallel()
	s := Scope{Account: "fixture", Container: "warehouse", Prefix: "area one"}
	tx := strings.Repeat("a", 64)
	a, err := s.IcebergAttempt(t.Context(), model.NewAttemptKey(model.TransactionID(tx), 2))
	if err != nil {
		t.Fatal(err)
	}
	data := bytes.Repeat([]byte{7}, 33*sizes.KiB)
	loc := "az://warehouse/area%20one/tables/ns/t/attempts/" + tx + "/2/data/part.parquet"
	ref := model.ObjectRef{Location: loc, Size: int64(len(data)), Digest: sha256.Sum256(data)}
	readFault, closeFault := errors.New("fixture read failure"), errors.New("fixture close failure")
	tests := []struct {
		name                                  string
		local                                 func(*IcebergReadbackArgs)
		response                              func(*blob.Object)
		badBytes, failClose                   bool
		short, long, failRead                 bool
		cancelAtClose, preCanceled, failedGet bool
		calls                                 int
		want                                  errors.Type
	}{
		{name: "Success: exact payload across read chunks", calls: 1},
		{name: "Error: context ended before GET", preCanceled: true},
		{name: "Error: nil GET", local: func(a *IcebergReadbackArgs) { a.Get = nil }, want: errors.TypeInvalidArgument},
		{name: "Error: empty payload", local: func(a *IcebergReadbackArgs) { a.Bytes = nil }, want: errors.TypeInvalidArgument},
		{name: "Error: local size differs", local: func(a *IcebergReadbackArgs) { a.Object.Ref.Size++ }, want: errors.TypeInvalidArgument},
		{name: "Error: wrong table", local: func(a *IcebergReadbackArgs) { a.Table = model.NewTableName("ns", "x") }, want: errors.TypeInvalidArgument},
		{name: "Error: role disagrees with path", local: func(a *IcebergReadbackArgs) { a.Object.Role = RoleIcebergMetadata }, want: errors.TypeInvalidArgument},
		{name: "Error: local digest changed", local: func(a *IcebergReadbackArgs) { a.Object.Ref.Digest[0]++ }, want: errors.TypeInvalidArgument},
		{name: "Error: payload exceeds flat limit", local: func(a *IcebergReadbackArgs) { a.Bytes = make([]byte, 4*sizes.MiB+1) }, want: errors.TypeResourceExhausted},
		{name: "Error: weak version", response: func(o *blob.Object) { o.ETag = `W/"1"` }, calls: 1, want: errors.TypeCorruptMetadata},
		{name: "Error: different Blob version content", response: func(o *blob.Object) { o.Ref.Digest[0]++ }, calls: 1, want: errors.TypeCorruptMetadata},
		{name: "Error: matching descriptor but different body", badBytes: true, calls: 1, want: errors.TypeCorruptMetadata},
		{name: "Error: matching descriptor but short body", short: true, calls: 1, want: errors.TypeCorruptMetadata},
		{name: "Error: matching descriptor but extra byte", long: true, calls: 1, want: errors.TypeCorruptMetadata},
		{name: "Error: read and close both failed", failRead: true, failClose: true, calls: 1, want: errors.TypeTemporaryUnavailable},
		{name: "Error: exact body but close failed", failClose: true, calls: 1, want: errors.TypeTemporaryUnavailable},
		{name: "Error: context ended during close", cancelAtClose: true, calls: 1},
		{name: "Error: cancellation with close failure", cancelAtClose: true, failClose: true, calls: 1},
		{name: "Error: failed GET returned a body with failing close", failedGet: true, failClose: true, calls: 1, want: errors.TypeCorruptMetadata},
	}
	for _, test := range tests {
		ctx, cancel := context.WithCancel(t.Context())
		gets, closes := 0, 0
		args := IcebergReadbackArgs{Table: model.NewTableName("ns", "t"), Object: ClosureObject{Ref: ref, Role: RoleData}, Bytes: data}
		args.Get = func(gctx context.Context, location string) (blob.Object, error) {
			gets++
			if gctx != ctx || location != loc {
				t.Fatalf("%s: wrong GET selection", test.name)
			}
			body := bytes.Clone(data)
			if test.badBytes {
				body[len(body)-1]++
			}
			if test.short {
				body = body[:len(body)-1]
			}
			if test.long {
				body = append(body, 7)
			}
			var end error = io.EOF
			if test.failRead {
				end = readFault
			}
			r := comparisonClose{&comparisonReader{Reader: bytes.NewReader(body), end: end}, func() error {
				closes++
				if test.cancelAtClose {
					cancel()
				}
				if test.failClose {
					return closeFault
				}
				return nil
			}}
			o := blob.Object{Body: r, Ref: ref, ETag: `"1"`}
			if test.response != nil {
				test.response(&o)
			}
			if test.failedGet {
				return o, readFault
			}
			return o, nil
		}
		if test.local != nil {
			test.local(&args)
		}
		if test.preCanceled {
			cancel()
		}
		err := a.CheckOutput(ctx, args)
		cancel()
		wantCanceled := test.cancelAtClose || test.preCanceled
		if wantCanceled != errors.Is(err, context.Canceled) || (err != nil) != (test.want != 0 || wantCanceled) ||
			test.want != 0 && kindOf(err) != test.want || gets != test.calls || closes != gets ||
			(test.failRead || test.failedGet) && !errors.Is(err, readFault) || test.failClose && !errors.Is(err, closeFault) ||
			test.want == errors.TypeResourceExhausted && !errors.Is(err, errors.ErrPermanent) {
			t.Fatalf("%s: GETs %d, closes %d, error %v", test.name, gets, closes, err)
		}
	}
}
