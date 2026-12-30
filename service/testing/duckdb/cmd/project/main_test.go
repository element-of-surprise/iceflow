package main

import (
	"bytes"
	"io"
	"strings"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/gostdlib/base/values/sizes"
	"google.golang.org/protobuf/encoding/prototext"
)

// stalledPlan returns empty reads before delivering the rest of an otherwise valid plan.
type stalledPlan struct {
	io.Reader
	empty int
}

// Read delegates once the scheduled empty reads are exhausted.
func (r *stalledPlan) Read(p []byte) (int, error) {
	if r.empty > 0 {
		r.empty--
		return 0, nil
	}
	return r.Reader.Read(p)
}

// TestRunStalledInput checks that intermittent stalls can complete but a stalled partial plan emits no batch.
func TestRunStalledInput(t *testing.T) {
	t.Parallel()
	const tail = `{label:"n" expression {literal {type {primitive:PRIMITIVE_TYPE_INT64} integer:7}}}`
	for _, test := range []struct {
		name    string
		empty   int
		wantErr error
	}{
		{"Success: input resumes before the stall limit", 99, nil},
		{"Error: incomplete plan stalls at the limit", 100, io.ErrNoProgress},
	} {
		var out bytes.Buffer
		in := io.MultiReader(strings.NewReader("select "), &stalledPlan{strings.NewReader(tail), test.empty})
		err := run(in, &out)
		if !errors.Is(err, test.wantErr) || (out.Len() == 0) != (test.wantErr != nil) {
			t.Errorf("%s: output %q, error %v", test.name, out.String(), err)
		}
	}
}

// TestRun checks a native value, the input boundary and refusals that must emit no success-shaped output.
func TestRun(t *testing.T) {
	t.Parallel()
	const plan = `select {label:"exact" expression {literal {type {primitive:PRIMITIVE_TYPE_INT64} integer:4294967300}}}`
	tests := []struct {
		name, input string
		wantErr     bool
	}{
		{"Success: boundary-sized typed input", plan + strings.Repeat(" ", 64*sizes.KiB-len(plan)), false},
		{"Error: oversized plan", plan + strings.Repeat(" ", 64*sizes.KiB-len(plan)+1), true},
		{"Error: raw SQL is not a plan", "SELECT 1", true},
		{"Error: unknown field", plan + " extra:1", true},
		{"Error: no table access", plan + ` from {table {table {namespace:"demo" name:"items"}}}`, true},
	}
	for _, test := range tests {
		var out bytes.Buffer
		err := run(strings.NewReader(test.input), &out)
		if (err != nil) != test.wantErr || test.wantErr && out.Len() != 0 {
			t.Fatalf("%s: error %v, output %q", test.name, err, out.String())
		}
		if !test.wantErr {
			var b pb.Batch
			if err := prototext.Unmarshal(out.Bytes(), &b); err != nil || len(b.Rows) != 1 || len(b.Rows[0].Values) != 1 ||
				b.Rows[0].Values[0].GetInteger() != 4294967300 || b.Schema.GetColumns()[0].GetLabel() != "exact" {
				t.Fatalf("%s: batch %v, %v", test.name, &b, err)
			}
		}
	}
}
