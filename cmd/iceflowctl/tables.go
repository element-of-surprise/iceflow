package main

import (
	"maps"
	"slices"

	"github.com/element-of-surprise/iceflow/internal/catalogname"
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/sizes"
)

// listPage reads one authenticated page; the caller owns the returned reply.
type listPage func(context.Context, *pb.ListTablesRequest) (*pb.ListTablesResponse, error)

// tableExpectations binds a bounded list of name/UUID pairs before credential acquisition. An empty list explicitly
// expects an empty visible namespace; duplicate names or identities are not valid independent evidence.
func tableExpectations(ctx context.Context, pairs []string) (map[string]string, error) {
	if len(pairs)%2 != 0 || len(pairs) > 64 {
		return nil, errors.New("check-tables requires at most 32 table and UUID pairs")
	}
	names := make(map[string]string, len(pairs)/2)
	ids := make(map[model.TableID]bool, len(pairs)/2)
	for i := 0; i < len(pairs); i += 2 {
		name, raw := pairs[i], pairs[i+1]
		id, err := model.ParseTableID(ctx, raw)
		if err != nil {
			return nil, err
		}
		if !catalogname.Valid(name) || names[name] != "" || ids[id] {
			return nil, errors.New("invalid table name or repeated table identity in expected inventory")
		}
		names[name], ids[id] = raw, true
	}
	return names, nil
}

// tableInventory tracks UUID uniqueness and strict name order across the accepted pages of one namespace.
type tableInventory struct {
	last string
	ids  map[model.TableID]bool
}

// listAll follows opaque continuations from the beginning of a namespace under one deadline. No partial result
// escapes a failed read, a contradictory page, cancellation or a bound. With non-nil expectations, an unexpected
// binding or a skipped name fails before another RPC. Only a final page can confirm a match across all observations.
func listAll(ctx context.Context, read listPage, first *pb.ListTablesRequest, expected map[string]string) (*pb.ListTablesResponse, error) {
	const maxTables = 4096
	remaining := 4 * sizes.MiB
	out := &pb.ListTablesResponse{}
	tokens := map[string]bool{}
	names := slices.Sorted(maps.Keys(expected))
	var seen tableInventory
	next := ""
	for range 64 {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		req := &pb.ListTablesRequest{Namespace: first.Namespace, PageSize: first.PageSize, PageToken: next}
		page, err := read(ctx, req)
		if err != nil {
			return nil, err
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if len(page.GetTables()) > maxTables-len(out.Tables) {
			return nil, errors.New("table inventory exceeds 4096 entries")
		}
		if err := seen.accept(ctx, req, page); err != nil {
			return nil, err
		}
		if expected != nil {
			for _, entry := range page.Tables {
				if len(names) == 0 || entry.Table.Name != names[0] || expected[names[0]] != entry.Uuid {
					return nil, errors.New("visible table identity differs from expected inventory")
				}
				names = names[1:]
			}
			if page.NextPageToken == "" && len(names) != 0 {
				return nil, errors.New("visible table count differs from expected inventory")
			}
		}
		n := page.SizeVT()
		if n > remaining {
			return nil, errors.New("table listing pages exceed 4 MiB")
		}
		remaining -= n
		out.Tables = append(out.Tables, page.Tables...)
		next = page.NextPageToken
		if next == "" {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			return out, nil
		}
		if tokens[next] {
			return nil, errors.New("table inventory repeats a continuation")
		}
		if len(out.Tables) == maxTables {
			return nil, errors.New("unfinished table listing at the 4096-entry limit")
		}
		tokens[next] = true
	}
	return nil, errors.New("table listing requires more than 64 pages")
}
