package main

import (
	"encoding/json"
	"fmt"

	pg "github.com/pganalyze/pg_query_go/v6"
	"google.golang.org/protobuf/encoding/protojson"
)

type action struct {
	sql      []string
	nodes    []*pg.Node
	rollback bool
}

// adapterVersion identifies the request and response contract that preserves transaction endings.
const adapterVersion = 2

// wireAction is one ordered transaction. End is the caller's instruction after its last operation succeeds,
// never a prediction of success. A statement error must still abort the action at that operation.
type wireAction struct {
	End        string            `json:"end"`
	Operations []json.RawMessage `json:"operations"`
}

type adapterRequest struct {
	Version       int          `json:"version"`
	CaseID        string       `json:"case_id"`
	ASTVersion    int32        `json:"ast_version"`
	Isolation     string       `json:"isolation"`
	Actions       []wireAction `json:"actions"`
	ObserveTables []string     `json:"observe_tables"`
}

// parseActions groups supported PostgreSQL AST operations by their original transaction boundaries.
// Concurrent index builds and drops cannot run within the transaction wrapping each action. Recognizing
// a node for reference execution does not imply the target backend can implement it. A rename is limited to
// an unqualified table or its column. TRUNCATE retains its entire target list as one
// operation on unqualified relations, preserving ONLY per target, RESTRICT or CASCADE, and the identity restart flag.
// Subsequent inserted values can witness a restart; the harness does not read sequence state. A local sequence may
// have a single integer START option and may acquire ownership by one unqualified table column. CREATE TABLE AS SELECT
// preserves column aliases, IF NOT EXISTS and WITH NO DATA on an unqualified table without storage options.
// Temporary materializations require an explicit ON COMMIT DELETE ROWS or DROP. A permanent materialization may
// carry ON COMMIT DELETE ROWS so the backend, rather than the adapter, reports the invalid table definition.
// Composite and enum type creation require an unqualified name and at least one attribute or label, respectively.
// It refuses embedded NULs rather than adapting only the prefix visible to the native parser. The reference
// receives the parser's exact statement byte span: trimming Unicode whitespace can change an unquoted identifier.
func parseActions(source string) ([]action, int32, error) {
	if err := checkSQLText(source); err != nil {
		return nil, 0, err
	}
	parsed, err := pg.Parse(source)
	if err != nil {
		return nil, 0, fmt.Errorf("parse pinned SQL: %w", err)
	}
	var actions []action
	var current *action
	for _, statement := range parsed.Stmts {
		node := statement.Stmt
		if tx := node.GetTransactionStmt(); tx != nil {
			if len(tx.Options) != 0 || tx.Chain || tx.Gid != "" || tx.SavepointName != "" {
				return nil, 0, fmt.Errorf("unadapted transaction options")
			}
			switch tx.Kind {
			case pg.TransactionStmtKind_TRANS_STMT_BEGIN, pg.TransactionStmtKind_TRANS_STMT_START:
				if current != nil {
					return nil, 0, fmt.Errorf("nested BEGIN is not supported")
				}
				current = &action{}
			case pg.TransactionStmtKind_TRANS_STMT_COMMIT, pg.TransactionStmtKind_TRANS_STMT_ROLLBACK:
				if current == nil || len(current.nodes) == 0 {
					return nil, 0, fmt.Errorf("transaction end without operations")
				}
				current.rollback = tx.Kind == pg.TransactionStmtKind_TRANS_STMT_ROLLBACK
				actions = append(actions, *current)
				current = nil
			default:
				return nil, 0, fmt.Errorf("unadapted transaction kind %s", tx.Kind)
			}
			continue
		}
		switch node.Node.(type) {
		case *pg.Node_CreateTableAsStmt:
			s := node.GetCreateTableAsStmt()
			into := s.GetInto()
			r := into.GetRel()
			permanent := r.GetRelpersistence() == "p" && (into.GetOnCommit() == pg.OnCommitAction_ONCOMMIT_NOOP ||
				into.GetOnCommit() == pg.OnCommitAction_ONCOMMIT_DELETE_ROWS)
			temp := r.GetRelpersistence() == "t" && (into.GetOnCommit() == pg.OnCommitAction_ONCOMMIT_DELETE_ROWS ||
				into.GetOnCommit() == pg.OnCommitAction_ONCOMMIT_DROP)
			if s.Objtype != pg.ObjectType_OBJECT_TABLE || s.IsSelectInto || s.Query.GetSelectStmt() == nil ||
				r.GetRelname() == "" || r.Schemaname != "" || r.Catalogname != "" || (!permanent && !temp) ||
				into.AccessMethod != "" || len(into.Options) != 0 ||
				into.TableSpaceName != "" || into.ViewQuery != nil {
				return nil, 0, fmt.Errorf("only plain unqualified CREATE TABLE AS SELECT is adapted")
			}
		case *pg.Node_CreateEnumStmt:
			s := node.GetCreateEnumStmt()
			if len(s.TypeName) != 1 || s.TypeName[0].GetString_().GetSval() == "" || len(s.Vals) == 0 {
				return nil, 0, fmt.Errorf("only unqualified nonempty enum creation is adapted")
			}
		case *pg.Node_CompositeTypeStmt:
			s := node.GetCompositeTypeStmt()
			r := s.Typevar
			if r.GetRelname() == "" || r.Schemaname != "" || r.Catalogname != "" || len(s.Coldeflist) == 0 {
				return nil, 0, fmt.Errorf("only unqualified nonempty composite type creation is adapted")
			}
		case *pg.Node_CreateSeqStmt:
			s := node.GetCreateSeqStmt()
			r := s.Sequence
			if r == nil || r.Relname == "" || r.Schemaname != "" || r.Catalogname != "" || r.Relpersistence != "p" ||
				len(s.Options) > 1 || s.IfNotExists || s.ForIdentity || s.OwnerId != 0 {
				return nil, 0, fmt.Errorf("only unqualified sequence creation with an optional integer start is adapted")
			}
			if len(s.Options) == 1 {
				opt := s.Options[0].GetDefElem()
				if opt.GetDefname() != "start" || opt.GetArg().GetInteger() == nil {
					return nil, 0, fmt.Errorf("only an integer sequence start is adapted")
				}
			}
		case *pg.Node_AlterSeqStmt:
			s := node.GetAlterSeqStmt()
			r := s.Sequence
			if r.GetRelname() == "" || r.Schemaname != "" || r.Catalogname != "" || len(s.Options) != 1 || s.MissingOk || s.ForIdentity {
				return nil, 0, fmt.Errorf("only unqualified sequence ownership is adapted")
			}
			opt := s.Options[0].GetDefElem()
			owner := opt.GetArg().GetList().GetItems()
			if opt.GetDefname() != "owned_by" || len(owner) != 2 || owner[0].GetString_().GetSval() == "" || owner[1].GetString_().GetSval() == "" {
				return nil, 0, fmt.Errorf("sequence owner must name an unqualified table and column")
			}
		case *pg.Node_TruncateStmt:
			tr := node.GetTruncateStmt()
			if len(tr.Relations) == 0 || (tr.Behavior != pg.DropBehavior_DROP_RESTRICT && tr.Behavior != pg.DropBehavior_DROP_CASCADE) {
				return nil, 0, fmt.Errorf("only restrict or cascade truncate is adapted")
			}
			for _, relation := range tr.Relations {
				r := relation.GetRangeVar()
				if r == nil || r.Relname == "" || r.Schemaname != "" || r.Catalogname != "" {
					return nil, 0, fmt.Errorf("only unqualified truncate relations are adapted")
				}
			}
		case *pg.Node_RenameStmt:
			r := node.GetRenameStmt()
			column := r.RenameType == pg.ObjectType_OBJECT_COLUMN && r.RelationType == pg.ObjectType_OBJECT_TABLE
			if (!column && r.RenameType != pg.ObjectType_OBJECT_TABLE) || r.Relation == nil || r.Relation.Schemaname != "" || r.Relation.Catalogname != "" {
				return nil, 0, fmt.Errorf("only unqualified table and table column renames are adapted")
			}
		case *pg.Node_IndexStmt:
			if node.GetIndexStmt().Concurrent {
				return nil, 0, fmt.Errorf("concurrent index build cannot run inside a transaction action")
			}
		case *pg.Node_DropStmt:
			if node.GetDropStmt().Concurrent {
				return nil, 0, fmt.Errorf("concurrent index drop cannot run inside a transaction action")
			}
		case *pg.Node_CreateStmt, *pg.Node_ViewStmt, *pg.Node_InsertStmt, *pg.Node_UpdateStmt, *pg.Node_DeleteStmt, *pg.Node_MergeStmt,
			*pg.Node_SelectStmt, *pg.Node_AlterTableStmt, *pg.Node_ConstraintsSetStmt:
		default:
			return nil, 0, fmt.Errorf("unadapted statement %T", node.Node)
		}
		start, end := int(statement.StmtLocation), len(source)
		if statement.StmtLen > 0 {
			end = start + int(statement.StmtLen)
		}
		sql := source[start:end]
		if current == nil {
			actions = append(actions, action{sql: []string{sql}, nodes: []*pg.Node{node}})
		} else {
			current.sql = append(current.sql, sql)
			current.nodes = append(current.nodes, node)
		}
	}
	if current != nil || len(actions) == 0 {
		return nil, 0, fmt.Errorf("empty case or unterminated transaction")
	}
	return actions, parsed.Version, nil
}

// requestFor encodes typed operations and commit or rollback instructions, without any oracle observations.
// A missing or unencodable operation invalidates the entire request, including preceding actions.
func requestFor(test regressionCase, actions []action, version int32) (adapterRequest, error) {
	request := adapterRequest{Version: adapterVersion, CaseID: test.ID, ASTVersion: version, Isolation: "serializable", ObserveTables: test.Observe}
	for i, item := range actions {
		wire := wireAction{End: "commit", Operations: make([]json.RawMessage, 0, len(item.nodes))}
		if item.rollback {
			wire.End = "rollback"
		}
		for j, node := range item.nodes {
			if node.GetNode() == nil {
				return adapterRequest{}, fmt.Errorf("action %d operation %d has no typed AST", i, j)
			}
			data, err := protojson.Marshal(node)
			if err != nil {
				return adapterRequest{}, fmt.Errorf("encode action %d operation %d: %w", i, j, err)
			}
			wire.Operations = append(wire.Operations, data)
		}
		request.Actions = append(request.Actions, wire)
	}
	return request, nil
}
