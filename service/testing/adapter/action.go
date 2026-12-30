package adapter

import (
	"encoding/json"
	"fmt"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/sizes"
	pg "github.com/pganalyze/pg_query_go/v6"
	"google.golang.org/protobuf/encoding/protojson"
)

// ReadAction translates the end and operations of one conformance protocol v2 action after envelope validation
// by its caller. Only an action committing one supported read is representable here: a rollback is never silently
// committed and a multi-operation transaction is never split. The generated AST is decoded without SQL or an
// expected answer, with a 256 KiB message limit and bounded recursion. It sends nothing and returns no partial plan.
func ReadAction(ctx context.Context, end string, operations []json.RawMessage, binding *pb.TableInfo) (model.Query, error) {
	node, err := singleReadNode(ctx, end, operations)
	if err != nil {
		return model.Query{}, err
	}
	return Projection(ctx, node, binding)
}

// ReadJoinedAction translates one committed conformance read for two caller-bound tables as JoinedProjection
// describes. It applies the same size, transaction-boundary and AST checks as ReadAction and sends no RPC.
func ReadJoinedAction(ctx context.Context, end string, ops []json.RawMessage, left, right *pb.TableInfo) (model.Query, error) {
	node, err := singleReadNode(ctx, end, ops)
	if err != nil {
		return model.Query{}, err
	}
	return JoinedProjection(ctx, node, left, right)
}

// singleReadNode decodes one complete operation without splitting transactions or accepting alternate endings.
func singleReadNode(ctx context.Context, end string, operations []json.RawMessage) (*pg.Node, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if end != "commit" || len(operations) != 1 {
		return nil, fmt.Errorf("only a single committed read action is supported")
	}
	if len(operations[0]) > 256*sizes.KiB {
		return nil, fmt.Errorf("read action exceeds the adapter AST byte limit")
	}
	var node pg.Node
	if err := (protojson.UnmarshalOptions{RecursionLimit: 64}).Unmarshal(operations[0], &node); err != nil {
		return nil, fmt.Errorf("invalid conformance operation AST: %w", err)
	}
	return &node, nil
}
