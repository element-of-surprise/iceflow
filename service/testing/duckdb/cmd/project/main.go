// Command project runs one source-free Iceflow QueryPlan from standard input in a disposable local DuckDB.
// Input and output use protobuf text format. It is a developer tool, not an Iceflow RPC or a transaction.
package main

import (
	"fmt"
	"io"
	"os"
	"time"

	"github.com/element-of-surprise/iceflow/internal/input"
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/engine/duckdb"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query/compile"
	"github.com/element-of-surprise/iceflow/service/testing/duckdb/internal/localdb"
	"github.com/gostdlib/base/values/sizes"
	"google.golang.org/protobuf/encoding/prototext"
)

// main prints a batch only after execution and native cleanup have succeeded.
func main() {
	if len(os.Args) != 1 {
		fmt.Fprintln(os.Stderr, "usage: project < query.textproto")
		os.Exit(2)
	}
	if err := run(os.Stdin, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "project:", err)
		os.Exit(1)
	}
}

// run reads one bounded plan, refusing stalled input before starting the execution timeout. It cannot interrupt a blocked Read.
func run(in io.Reader, out io.Writer) error {
	const limit = 64 * sizes.KiB
	parent := context.Background()
	data, err := input.ReadLimited(parent, in, limit+1)
	if err != nil {
		return err
	}
	if len(data) > limit {
		return errors.New("plan exceeds 64 KiB")
	}
	var q pb.QueryPlan
	if err := (prototext.UnmarshalOptions{RecursionLimit: 96}).Unmarshal(data, &q); err != nil {
		return fmt.Errorf("invalid QueryPlan text protobuf: %w", err)
	}
	ctx, cancel := context.WithTimeout(parent, 10*time.Second)
	defer cancel()
	plan, err := model.FreezeQuery(ctx, &q)
	if err != nil {
		return err
	}
	c, err := compile.New(ctx, compile.Limits{Depth: 32, Nodes: 1024})
	if err != nil {
		return err
	}
	db, err := localdb.Open(ctx)
	if err != nil {
		return err
	}
	batch, err := duckdb.Project(ctx, duckdb.ProjectArgs{Compiler: c, Database: db, Plan: plan, Bytes: limit})
	if err := errors.Join(err, db.Close()); err != nil {
		return err
	}
	data, err = (prototext.MarshalOptions{Multiline: true}).Marshal(batch.Wire())
	if err != nil {
		return err
	}
	n, err := out.Write(data)
	if err == nil && n != len(data) {
		return io.ErrShortWrite
	}
	return err
}
