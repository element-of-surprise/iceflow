package adapter

import (
	"encoding/json"
	"fmt"
	"slices"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/model"
	jsonv2 "github.com/go-json-experiment/json"
	"github.com/go-json-experiment/json/jsontext"
	"github.com/gostdlib/base/values/sizes"
)

// ReadRequest translates one protocol v2 request for a caller-selected case and fixture binding. It accepts
// one committed serializable read and an explicitly empty table-observation list. It sends nothing, returns no
// partial plan and limits the complete JSON document to 512 KiB. It neither creates nor authorizes the fixture.
func ReadRequest(ctx context.Context, data []byte, caseID string, binding *pb.TableInfo) (model.Query, error) {
	plans, err := readEnvelope(ctx, data, readProfile{id: caseID, left: binding, max: 1})
	if err != nil {
		return model.Query{}, err
	}
	return plans[0], nil
}

// ObservedRead plans a single read and a separate, unfiltered scan for its one required table-state observation.
// The request must name exactly the bound table in observe_tables. The caller must execute both plans as distinct
// reads and check both receipts against the schema binding. Neither a plan nor the first result is observed state.
func ObservedRead(ctx context.Context, data []byte, caseID string, binding *pb.TableInfo) (model.Query, model.Query, error) {
	plans, state, err := observedQueries(ctx, data, caseID, binding, 1)
	if err != nil {
		return model.Query{}, model.Query{}, err
	}
	return plans[0], state, nil
}

// ReadSequence translates one to eight separate one-read commit actions. It checks the entire request before
// returning any plans. Execute each plan as a distinct transaction in order, followed by its own execution
// of the returned state scan. Never use these plans to split a multi-operation transaction.
func ReadSequence(ctx context.Context, data []byte, caseID string, binding *pb.TableInfo) ([]model.Query, model.Query, error) {
	return observedQueries(ctx, data, caseID, binding, 8)
}

// observedQueries plans every action and the required full-state scan or returns neither.
func observedQueries(ctx context.Context, data []byte, caseID string, binding *pb.TableInfo, maxActions int) ([]model.Query, model.Query, error) {
	plans, err := readEnvelope(ctx, data, readProfile{id: caseID, left: binding, observe: []string{binding.GetTable().GetName()}, max: maxActions})
	if err != nil {
		return nil, model.Query{}, err
	}
	full, err := stateScan(ctx, binding)
	if err != nil {
		return nil, model.Query{}, err
	}
	return plans, full, nil
}

// JoinedSequence translates up to eight separate one-read commits and both required independent state scans.
// The request must observe two distinct bound names in argument order, even when a query joins one of them to itself.
// Describe both at one snapshot and check the receipt of every query and both post-action scans against that snapshot.
func JoinedSequence(ctx context.Context, data []byte, caseID string, left, right *pb.TableInfo) ([]model.Query, []model.Query, error) {
	if left == nil || right == nil {
		return nil, nil, fmt.Errorf("joined sequence requires two bindings")
	}
	if left.GetTable().GetName() == right.GetTable().GetName() {
		return nil, nil, fmt.Errorf("joined sequence requires distinct observed tables")
	}
	p := readProfile{id: caseID, left: left, right: right, observe: []string{left.GetTable().GetName(), right.GetTable().GetName()}, max: 8}
	plans, err := readEnvelope(ctx, data, p)
	if err != nil {
		return nil, nil, err
	}
	var states []model.Query
	for _, binding := range []*pb.TableInfo{left, right} {
		scan, err := stateScan(ctx, binding)
		if err != nil {
			return nil, nil, err
		}
		states = append(states, scan)
	}
	return plans, states, nil
}

// stateScan validates the observation schema independently of the query and projects its fields in schema order.
func stateScan(ctx context.Context, binding *pb.TableInfo) (model.Query, error) {
	if n := len(binding.GetSchema().GetFields()); n == 0 || n > maxTargets {
		return model.Query{}, fmt.Errorf("table observation outside projection limits")
	}
	schema, err := model.FreezeSchema(ctx, binding.Schema)
	if err != nil {
		return model.Query{}, err
	}
	state := &pb.QueryPlan{From: &pb.Relation{Source: &pb.Relation_Table{Table: &pb.Scan{Table: binding.Table}}}}
	for _, field := range schema.Wire().Fields {
		if _, err := columnType(field.Type); err != nil {
			return model.Query{}, fmt.Errorf("table observation column %s: %w", field.Name, err)
		}
		state.Select = append(state.Select, &pb.Projection{Expression: fieldExpr(field.Id), Label: field.Name})
	}
	return model.FreezeQuery(ctx, state)
}

// readProfile describes the exact bindings, case identity, state obligations and action limit the caller can execute.
type readProfile struct {
	id          string
	left, right *pb.TableInfo
	observe     []string
	max         int
}

// readEnvelope checks the entire request, including the exact observation obligation its caller can handle.
func readEnvelope(ctx context.Context, data []byte, profile readProfile) ([]model.Query, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if profile.id == "" || len(data) > 512*sizes.KiB {
		return nil, fmt.Errorf("missing case identity or request exceeds byte limit")
	}
	var req struct {
		Version       int      `json:"version"`
		CaseID        string   `json:"case_id"`
		ASTVersion    int      `json:"ast_version"`
		Isolation     string   `json:"isolation"`
		ObserveTables []string `json:"observe_tables"`
		Actions       []struct {
			End        string           `json:"end"`
			Operations []jsontext.Value `json:"operations"`
		} `json:"actions"`
	}
	if err := jsonv2.Unmarshal(data, &req, jsonv2.RejectUnknownMembers(true)); err != nil {
		return nil, fmt.Errorf("invalid adapter request: %w", err)
	}
	if req.Version != 2 || req.ASTVersion != 170007 || req.CaseID != profile.id || req.Isolation != "serializable" {
		return nil, fmt.Errorf("unsupported adapter request identity, version or isolation")
	}
	if req.ObserveTables == nil || len(req.Actions) == 0 || len(req.Actions) > profile.max {
		return nil, fmt.Errorf("unexpected action count or missing table-observation list")
	}
	if !slices.Equal(req.ObserveTables, profile.observe) {
		return nil, fmt.Errorf("unhandled table observations")
	}
	plans := make([]model.Query, 0, len(req.Actions))
	for i, a := range req.Actions {
		if len(a.Operations) != 1 {
			return nil, fmt.Errorf("action %d requires exactly one operation", i)
		}
		ops := []json.RawMessage{json.RawMessage(a.Operations[0])}
		var plan model.Query
		var err error
		if profile.right == nil {
			plan, err = ReadAction(ctx, a.End, ops, profile.left)
		} else {
			plan, err = ReadJoinedAction(ctx, a.End, ops, profile.left, profile.right)
		}
		if err != nil {
			return nil, fmt.Errorf("action %d: %w", i, err)
		}
		plans = append(plans, plan)
	}
	return plans, nil
}
