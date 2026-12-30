//go:build iceflow_local_demo

package adapter

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"syscall"
	"testing"
	"time"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/model"
	pg "github.com/pganalyze/pg_query_go/v6"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/encoding/prototext"
)

// TestLocalProjection binds a real parser AST against the public DescribeTable reply and sends only the translated
// typed plan through the local CLI. WHERE binds the input name even when ORDER BY uses a shadowing output label.
// With a bounded window, explicit NULL placement on that output must change which tied and untied rows survive.
// Offsets into a filtered tie use its secondary order; an exhausted window still returns the full result schema.
// For a NULL score, a false conjunct makes the negated conjunction true while a true conjunct leaves it unknown.
// Each read is a separate transaction. The standalone service owns admission
// and execution; this fixture does not establish a whole-case adapter, a deployment or an ACID outcome.
func TestLocalProjection(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	path := func(name string) string { return filepath.Join(dir, name) }
	for _, tool := range []struct{ name, tag, pkg string }{
		{"seed", "iceflow_local_seed", "github.com/element-of-surprise/iceflow/service/testing/local-seed"},
		{"server", "iceflow_local_demo", "./cmd/iceflow-local"},
		{"cli", "", "github.com/element-of-surprise/iceflow/cmd/iceflowctl"},
	} {
		cmd := exec.CommandContext(t.Context(), "go", "build", "-mod=readonly", "-tags", tool.tag, "-o", path(tool.name), tool.pkg)
		cmd.Dir = "../duckdb"
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("building %s: %v: %s", tool.name, err, out)
		}
	}
	for name, data := range map[string]string{
		"rows.csv": "id,score\n9,1\n1,2\n2,\\N\n3,2\n",
		"schema": `fields { id: 1 name: "id" required: true type { primitive: PRIMITIVE_TYPE_INT64 } }
fields { id: 2 name: "score" type { primitive: PRIMITIVE_TYPE_INT32 } }`,
	} {
		if err := os.WriteFile(path(name), []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, path("seed"), path("input"), path("rows.csv"), path("schema"))
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("preparing local fixture: %v: %s", err, out)
	}
	session := path("session")
	server := exec.CommandContext(ctx, path("server"), path("input"), session)
	ready, err := server.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := server.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := server.Process.Signal(syscall.SIGTERM); err != nil {
			t.Error(err)
		}
		if err := server.Wait(); err != nil {
			t.Error(err)
		}
	}()
	if _, err := bufio.NewReader(ready).ReadString('\n'); err != nil {
		t.Fatal("local endpoint not ready:", err)
	}
	out, err := exec.CommandContext(ctx, path("cli"), "-local-session", session, "snapshot").Output()
	if err != nil {
		t.Fatal(err)
	}
	var head pb.InspectSnapshotResponse
	if err := prototext.Unmarshal(out, &head); err != nil {
		t.Fatal(err)
	}
	id, err := model.ParseSnapshotID(ctx, head.GetSnapshot().GetId())
	if err != nil {
		t.Fatal(err)
	}
	describe := exec.CommandContext(ctx, path("cli"), "-local-session", session, "describe", "sales", "items", id.String())
	out, err = describe.Output()
	if err != nil {
		t.Fatal(err)
	}
	var reply pb.DescribeTableResponse
	if err := prototext.Unmarshal(out, &reply); err != nil {
		t.Fatal(err)
	}
	execute := func(key string, plan model.Query) Result {
		t.Helper()
		data, err := prototext.Marshal(plan.Wire())
		if err != nil {
			t.Fatal(err)
		}
		end := time.Now().UTC().Add(45 * time.Second).Format(time.RFC3339Nano)
		query := exec.CommandContext(ctx, path("cli"), "-local-session", session, "query", key, end, "-")
		query.Stdin = bytes.NewReader(data)
		out, err := query.Output()
		if err != nil {
			t.Fatalf("%s: %v", key, err)
		}
		var response pb.ExecuteTransactionResponse
		if err := prototext.Unmarshal(out, &response); err != nil {
			t.Fatal(err)
		}
		result, err := ObserveRead(ctx, id, &response)
		if err != nil {
			t.Fatal(err)
		}
		return result
	}
	const header = `{"operation":0,"columns":[{"name":"id","type":"int32"},{"name":"x","type":"int64"},{"name":"x","type":"int64"}],"rows":`
	const order = " ORDER BY id DESC, x"
	for i, test := range []struct{ clauses, rows string }{
		{order, `[[null,"2","2"],["2","1","1"],["2","3","3"],["1","9","9"]]`},
		{" WHERE score IS NULL" + order, `[[null,"2","2"]]`},
		{" WHERE score IS NOT NULL" + order, `[["2","1","1"],["2","3","3"],["1","9","9"]]`},
		{" WHERE id IS NULL" + order, `[]`},
		{" WHERE id > 1" + order, `[[null,"2","2"],["2","3","3"],["1","9","9"]]`},
		{" WHERE score > 1" + order, `[["2","1","1"],["2","3","3"]]`},
		{" WHERE NOT (score > 1 AND id < 2)" + order, `[[null,"2","2"],["2","3","3"],["1","9","9"]]`},
		{" WHERE NOT (score > 1 AND id > 1)" + order, `[["2","1","1"],["1","9","9"]]`},
		{" WHERE score > 1" + order + " OFFSET 1 LIMIT 1", `[["2","3","3"]]`},
		{" WHERE score > 1" + order + " OFFSET 2 LIMIT 1", `[]`},
		{" ORDER BY id DESC NULLS FIRST, x OFFSET 1 LIMIT 2", `[["2","1","1"],["2","3","3"]]`},
		{" ORDER BY id DESC NULLS LAST, x OFFSET 1 LIMIT 2", `[["2","3","3"],["1","9","9"]]`},
	} {
		ast, err := pg.Parse("SELECT score AS id, id AS x, id AS x FROM items" + test.clauses)
		if err != nil {
			t.Fatal(err)
		}
		wire, err := protojson.Marshal(ast.Stmts[0].Stmt)
		if err != nil {
			t.Fatal(err)
		}
		request := fmt.Sprintf(`{"version":2,"case_id":"local-read","ast_version":%d,"isolation":"serializable",`+
			`"actions":[{"end":"commit","operations":[%s]}],"observe_tables":["items"]}`, ast.Version, wire)
		plan, state, err := ObservedRead(ctx, []byte(request), "local-read", reply.Table)
		if err != nil {
			t.Fatal(err)
		}
		result := execute(fmt.Sprintf("ast-read-%d", i), plan)
		rowData, err := json.Marshal(result)
		if err != nil || string(rowData) != header+test.rows+"}" {
			t.Fatalf("translated SELECT%s: %s, %v", test.clauses, rowData, err)
		}
		full := execute(fmt.Sprintf("ast-state-%d", i), state)
		if !slices.Equal(full.Columns, []Column{{"id", "int64"}, {"score", "int32"}}) {
			t.Fatalf("unexpected state columns: %v", full.Columns)
		}
		var rows []string
		for _, row := range full.Rows {
			data, err := json.Marshal(row)
			if err != nil {
				t.Fatal(err)
			}
			rows = append(rows, string(data))
		}
		slices.Sort(rows)
		if !slices.Equal(rows, []string{`["1","2"]`, `["2",null]`, `["3","2"]`, `["9","1"]`}) {
			t.Fatalf("unexpected committed state after SELECT%s: %v", test.clauses, rows)
		}
	}
}
