package main

import (
	"fmt"
	"io"
	"strings"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/gostdlib/base/values/sizes"
)

// TestTablePage keeps valid continuation strings opaque and refuses malformed requests before reading the credential.
func TestTablePage(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		args    []string
		size    uint32
		next    string
		wantErr bool
	}{
		{"Success: server default", []string{"tables", "ns"}, 0, "", false},
		{"Success: explicit default and opaque continuation", []string{"tables", "ns", "0", "case/Sensitive+chars="}, 0, "case/Sensitive+chars=", false},
		{"Success: token retains whitespace and non-ASCII text", []string{"tables", "ns", "1", " \u03bb/ "}, 1, " \u03bb/ ", false},
		{"Error: continuation cannot be a protobuf string", []string{"tables", "ns", "1", "\xff"}, 0, "", true},
		{"Success: largest page", []string{"tables", "ns", "1000"}, 1000, "", false},
		{"Error: negative size", []string{"tables", "ns", "-1"}, 0, "", true},
		{"Error: over the service limit", []string{"tables", "ns", "1001"}, 0, "", true},
		{"Error: namespace contains a separator", []string{"tables", "ns/other"}, 0, "", true},
	}
	for _, test := range tests {
		req, err := tablePage(test.args)
		if !validOperation(test.args) || (err != nil) != test.wantErr {
			t.Fatalf("%s: unexpected refusal: %v", test.name, err)
		}
		if test.wantErr {
			in := strings.NewReader("unread")
			args := append([]string{"-endpoint", "127.0.0.1:1"}, test.args...)
			if req != nil || run(t.Context(), args, in, io.Discard, io.Discard) == nil || in.Len() != 6 {
				t.Fatalf("%s: invalid page reached credential acquisition", test.name)
			}
		} else if req.Namespace != "ns" || req.PageSize != test.size || req.PageToken != test.next {
			t.Fatalf("%s: incorrect listing request", test.name)
		}
	}
}

// TestListAll checks bounded continuation over independent pages and refuses to return a prefix as an inventory.
func TestListAll(t *testing.T) {
	t.Parallel()
	type edit func(*pb.ListTablesResponse)
	tests := []struct {
		name        string
		total, size int
		editPage    int
		edit        edit
		calls       int
		wantErr     bool
	}{
		{"Success: full pages then a short final page", 5, 2, 0, nil, 3, false},
		{"Success: empty namespace", 0, 1, 0, nil, 1, false},
		{"Error: names go backwards across pages", 3, 1, 2, func(p *pb.ListTablesResponse) { p.Tables[0].Table.Name = "a00000" }, 2, true},
		{"Error: different names reuse a table ID", 3, 1, 2, func(p *pb.ListTablesResponse) { p.Tables[0].Uuid = "00000000-0000-0000-0000-000000000001" }, 2, true},
		{"Error: nonadjacent repeated token", 4, 1, 3, func(p *pb.ListTablesResponse) { p.NextPageToken = "next/1" }, 3, true},
		{"Error: token exceeds run byte budget", 2, 1, 1, func(p *pb.ListTablesResponse) { p.NextPageToken = strings.Repeat("x", 4*sizes.MiB) }, 1, true},
		{"Success: final page at page limit", 64, 1, 0, nil, 64, false},
		{"Error: continuation at page limit", 65, 1, 0, nil, 64, true},
		{"Success: final page at entry limit", 4096, 512, 0, nil, 8, false},
		{"Error: continuation at entry limit", 4097, 512, 0, nil, 8, true},
		{"Error: late page crosses entry limit", 4097, 1000, 0, nil, 5, true},
	}
	for _, test := range tests {
		ctx := t.Context()
		calls, offset, token := 0, 0, ""
		req := &pb.ListTablesRequest{Namespace: "ns", PageSize: uint32(test.size)}
		got, err := listAll(ctx, func(call context.Context, r *pb.ListTablesRequest) (*pb.ListTablesResponse, error) {
			calls++
			if call != ctx || r.Namespace != req.Namespace || r.PageSize != req.PageSize || r.PageToken != token || calls > test.calls {
				t.Fatalf("%s: unexpected request %v at call %d", test.name, r, calls)
			}
			page := &pb.ListTablesResponse{}
			for range min(test.total-offset, test.size) {
				offset++
				page.Tables = append(page.Tables, &pb.TableInfo{Table: &pb.TableIdentifier{Namespace: "ns", Name: fmt.Sprintf("a%05d", offset)},
					Uuid: fmt.Sprintf("00000000-0000-0000-0000-%012x", offset)})
			}
			if offset < test.total {
				page.NextPageToken = fmt.Sprintf("next/%d", calls)
			}
			if calls == test.editPage {
				test.edit(page)
			}
			token = page.NextPageToken
			return page, nil
		}, req, nil)
		if calls != test.calls || (err != nil) != test.wantErr || (got == nil) != test.wantErr ||
			!test.wantErr && (len(got.Tables) != test.total || got.NextPageToken != "") {
			t.Errorf("%s: calls %d, entries %d, error %v", test.name, calls, len(got.GetTables()), err)
		}
	}
}

// TestListAllByteBudget checks the cumulative wire size of independently valid pages. Opaque continuation bytes
// count even though the final inventory doesn't retain them; a late overflow must not return the earlier entries.
func TestListAllByteBudget(t *testing.T) {
	t.Parallel()
	const limit = 4 * sizes.MiB
	entry := func(name, id string) *pb.ListTablesResponse {
		return &pb.ListTablesResponse{Tables: []*pb.TableInfo{{Table: &pb.TableIdentifier{Namespace: "ns", Name: name}, Uuid: id}}}
	}
	first := entry("a", "00000000-0000-0000-0000-000000000001")
	second := entry("b", "00000000-0000-0000-0000-000000000002")
	last := entry("c", "00000000-0000-0000-0000-000000000003")
	first.NextPageToken = strings.Repeat("a", 3*limit/4)
	second.NextPageToken = strings.Repeat("b", limit/4)
	excess := first.SizeVT() + second.SizeVT() + last.SizeVT() - limit
	exact := second.NextPageToken[:len(second.NextPageToken)-excess]
	tests := []struct {
		name    string
		token   string
		wantErr bool
	}{
		{"Success: final reply fits exactly", exact, false},
		{"Error: final reply crosses cumulative wire limit by one byte", exact + "b", true},
	}
	for _, test := range tests {
		second.NextPageToken = test.token
		pages := [...]*pb.ListTablesResponse{first, second, last}
		wantSize := limit
		if test.wantErr {
			wantSize++
		}
		if first.SizeVT()+second.SizeVT()+last.SizeVT() != wantSize {
			t.Fatal(test.name, "incorrect fixture size")
		}
		calls := 0
		got, err := listAll(t.Context(), func(_ context.Context, req *pb.ListTablesRequest) (*pb.ListTablesResponse, error) {
			if calls >= len(pages) || calls > 0 && req.PageToken != pages[calls-1].NextPageToken {
				t.Fatalf("%s: unexpected continuation on call %d", test.name, calls+1)
			}
			page := pages[calls]
			calls++
			return page, nil
		}, &pb.ListTablesRequest{Namespace: "ns", PageSize: 1}, nil)
		if calls != len(pages) || (err != nil) != test.wantErr || (got == nil) != test.wantErr || got != nil && len(got.Tables) != 3 {
			t.Errorf("%s: calls %d, entries %d, error %v", test.name, calls, len(got.GetTables()), err)
		}
	}
}

// TestExpectedTables compares bounded pages against independent bindings and refuses invalid expectations before
// credential input. A mismatched first page must not request its continuation or deliver a partial response.
// An empty final page confirms an already complete set, but cannot supply a missing binding.
func TestExpectedTables(t *testing.T) {
	t.Parallel()
	const a = "00000000-0000-0000-0000-000000000001"
	const b = "00000000-0000-0000-0000-000000000002"
	const c = "00000000-0000-0000-0000-000000000003"
	for _, test := range []struct {
		name       string
		pairs      []string
		calls      int
		wantErr    bool
		emptyFinal bool
	}{
		{"Success: expectations may be in reverse page order", []string{"b", b, "a", a}, 2, false, false},
		{"Success: empty final page after matching the only expected table", []string{"a", a}, 2, false, true},
		{"Error: empty final page while a second binding is outstanding", []string{"a", a, "b", b}, 2, true, true},
		{"Error: wrong binding on first page", []string{"a", b, "b", a}, 1, true, false},
		{"Error: first page has already passed an expected name", []string{"b", b, "A", c, "a", a}, 1, true, false},
		{"Error: final page never reaches an expected name", []string{"c", c, "a", a, "b", b}, 2, true, false},
		{"Error: unexpected table on second page", []string{"a", a}, 2, true, false},
		{"Error: duplicate expected UUID", []string{"a", a, "b", a}, 0, true, false},
		{"Error: duplicate expected name", []string{"a", a, "a", b}, 0, true, false},
	} {
		if test.calls == 0 {
			in := strings.NewReader("unread")
			args := append([]string{"-endpoint", "127.0.0.1:1", "check-tables", "ns"}, test.pairs...)
			if run(t.Context(), args, in, io.Discard, io.Discard) == nil || in.Len() != 6 {
				t.Errorf("%s: invalid expectations reached credential acquisition", test.name)
			}
			continue
		}
		expected, err := tableExpectations(t.Context(), test.pairs)
		if err != nil {
			t.Fatal(test.name, err)
		}
		calls := 0
		got, err := listAll(t.Context(), func(_ context.Context, req *pb.ListTablesRequest) (*pb.ListTablesResponse, error) {
			calls++
			name, id, next := "a", a, "second"
			if calls > 1 {
				if req.PageToken != "second" || calls != 2 {
					t.Fatalf("%s: unexpected continuation on request %d: %q", test.name, calls, req.PageToken)
				}
				if test.emptyFinal {
					return &pb.ListTablesResponse{}, nil
				}
				name, id, next = "b", b, ""
			}
			return &pb.ListTablesResponse{Tables: []*pb.TableInfo{{Table: &pb.TableIdentifier{Namespace: "ns", Name: name},
				Uuid: id}}, NextPageToken: next}, nil
		}, &pb.ListTablesRequest{Namespace: "ns"}, expected)
		if calls != test.calls || (err != nil) != test.wantErr || (got == nil) != test.wantErr {
			t.Fatalf("%s: calls %d, response %v, error %v", test.name, calls, got, err)
		}
		if got != nil {
			if len(got.Tables) != len(expected) || got.NextPageToken != "" {
				t.Fatalf("%s: incomplete inventory %v", test.name, got)
			}
			for _, entry := range got.Tables {
				if expected[entry.Table.Name] != entry.Uuid {
					t.Fatalf("%s: unexpected binding %v", test.name, entry)
				}
			}
		}
	}
}

// TestListAllInterrupted rejects a partial inventory when the next RPC fails or cancellation races its final reply.
func TestListAllInterrupted(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name    string
		wantErr error
	}{
		{"Success: next observation completes the inventory", nil},
		{"Error: second RPC fails", io.ErrUnexpectedEOF},
		{"Error: caller canceled during final read", context.Canceled},
	} {
		ctx, cancel := context.WithCancel(t.Context())
		calls := 0
		got, err := listAll(ctx, func(context.Context, *pb.ListTablesRequest) (*pb.ListTablesResponse, error) {
			calls++
			if calls == 1 {
				return &pb.ListTablesResponse{Tables: []*pb.TableInfo{{Table: &pb.TableIdentifier{Namespace: "ns", Name: "first"},
					Uuid: "00000000-0000-0000-0000-000000000001"}}, NextPageToken: "second"}, nil
			}
			if test.wantErr == context.Canceled {
				cancel()
			} else if test.wantErr != nil {
				return nil, test.wantErr
			}
			return &pb.ListTablesResponse{}, nil
		}, &pb.ListTablesRequest{Namespace: "ns"}, nil)
		cancel()
		if calls != 2 || err != test.wantErr || (got == nil) != (err != nil) || err == nil && len(got.Tables) != 1 {
			t.Errorf("%s: calls %d, response %v, error %v", test.name, calls, got, err)
		}
	}
}

// TestCheckTablePage permits an opaque continuation but refuses contradictory pages and description-only metadata.
func TestCheckTablePage(t *testing.T) {
	t.Parallel()
	const id = "00000000-0000-0000-0000-000000000001"
	entry := func(ns, name, uuid string) *pb.TableInfo {
		return &pb.TableInfo{Table: &pb.TableIdentifier{Namespace: ns, Name: name}, Uuid: uuid}
	}
	a, b := entry("ns", "a", id), entry("ns", "b", "00000000-0000-0000-0000-000000000002")
	schema, constrained, owned := b.CloneVT(), b.CloneVT(), b.CloneVT()
	schema.Schema = &pb.Schema{}
	constrained.Constraints = []*pb.Constraint{{}}
	owned.Owner = &pb.Owner{Endpoint: "fixture:9030"}
	tests := []struct {
		name    string
		entries []*pb.TableInfo
		next    string
		wantErr bool
	}{
		{"Success: ordered page with opaque continuation", []*pb.TableInfo{a, b}, "??", false},
		{"Success: empty final page", nil, "", false},
		{"Success: exact name with spaces and punctuation", []*pb.TableInfo{entry("ns", "Q 1.0", id)}, "", false},
		{"Error: listed name contains a separator", []*pb.TableInfo{entry("ns", "a/b", id)}, "", true},
		{"Error: listed name contains a control", []*pb.TableInfo{entry("ns", "a\u0085b", id)}, "", true},
		{"Error: namespace changed", []*pb.TableInfo{entry("other", "a", id)}, "", true},
		{"Error: listed table includes schema", []*pb.TableInfo{a, schema}, "", true},
		{"Error: listed table includes constraints", []*pb.TableInfo{a, constrained}, "", true},
		{"Error: listed table includes owner endpoint", []*pb.TableInfo{a, owned}, "", true},
		{"Error: identity missing", []*pb.TableInfo{entry("ns", "a", "")}, "", true},
		{"Error: names reversed", []*pb.TableInfo{b, a}, "", true},
		{"Error: repeated name", []*pb.TableInfo{a, a}, "", true},
		{"Error: ordered distinct names share one UUID", []*pb.TableInfo{a, entry("ns", "b", id)}, "", true},
		{"Error: more rows than requested", []*pb.TableInfo{a, b, entry("ns", "c", "00000000-0000-0000-0000-000000000003")}, "", true},
		{"Error: empty page has continuation", nil, "??", true},
		{"Error: continuation unchanged", []*pb.TableInfo{a, b}, "prior", true},
		{"Error: continuation cannot round-trip in another request", []*pb.TableInfo{a, b}, "\xff", true},
	}
	req := &pb.ListTablesRequest{Namespace: "ns", PageSize: 2, PageToken: "prior"}
	for _, test := range tests {
		err := checkTablePage(t.Context(), req, &pb.ListTablesResponse{Tables: test.entries, NextPageToken: test.next})
		if (err != nil) != test.wantErr {
			t.Errorf("%s: got %v, wantErr %t", test.name, err, test.wantErr)
		}
	}
}
