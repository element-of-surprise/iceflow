package engine_test

import (
	"testing"

	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/db/duckdbx"
	"github.com/element-of-surprise/iceflow/service/engine"
	"github.com/gostdlib/base/values/immutable"
	"github.com/gostdlib/db/safe"
)

// TestStatementValidate checks the safe SQL boundary, including mutable arguments hidden inside a frozen outer slice.
func TestStatementValidate(t *testing.T) {
	t.Parallel()
	query, args, err := duckdbx.Builder().Add("SELECT ").Value("bound").Build()
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name    string
		query   safe.Query
		args    []any
		cancel  bool
		wantErr bool
	}{
		{name: "Success: builder-produced statement", query: query, args: args},
		{name: "Success: bound NULL", query: query, args: []any{nil}},
		{name: "Error: untrusted zero-value query", wantErr: true},
		{name: "Error: mutable binary payload", query: query, args: []any{[]byte("bound")}, wantErr: true},
		{name: "Error: typed nil pointer is not bound NULL", query: query, args: []any{(*string)(nil)}, wantErr: true},
		{name: "Error: ended context", query: query, args: args, cancel: true, wantErr: true},
	}
	for _, test := range tests {
		ctx := t.Context()
		if test.cancel {
			canceled, cancel := context.WithCancel(ctx)
			cancel()
			ctx = canceled
		}
		statement := engine.Statement{Query: test.query, Args: immutable.NewSlice(test.args)}
		err := statement.Validate(ctx)
		if (err != nil) != test.wantErr {
			t.Errorf("%s: error=%v wantErr=%v", test.name, err, test.wantErr)
		}
	}
}
