package duckdb_test

import (
	"testing"

	native "github.com/duckdb/duckdb-go-bindings"
	"github.com/gostdlib/db/safe"
)

// TestNativeStreamProduction compares native work at the first chunk of a projection and a blocking sort,
// then checks whether discarding the unread result drains the producer before its connection can be reused.
// It uses the deprecated native execution entry point, not the database/sql driver.
func TestNativeStreamProduction(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name        string
		query       safe.Query
		smallBuffer bool
		wantFull    bool
	}{
		{"Success: default buffer", safe.NewSafe("SELECT nextval('probe') FROM range(1048576)"), false, true},
		{"Success: small buffer", safe.NewSafe("SELECT nextval('probe') FROM range(1048576)"), true, false},
		{"Success: small buffer with sort", safe.NewSafe("SELECT nextval('probe') FROM range(1048576) ORDER BY 1 DESC"), true, true},
	}
	for _, test := range tests {
		checkStreamProduction(t, test.name, test.query, test.smallBuffer, test.wantFull)
	}
}

// checkStreamProduction observes sequence advances across the first fetch, result destruction and connection reuse.
func checkStreamProduction(t *testing.T, name string, query safe.Query, smallBuffer, wantFull bool) {
	t.Helper()
	const total = 1048576
	var cfg native.Config
	defer native.DestroyConfig(&cfg)
	if native.CreateConfig(&cfg) != native.StateSuccess {
		t.Fatalf("%s: configuring native database", name)
	}
	for _, setting := range [][2]string{{"threads", "1"}, {"enable_external_access", "false"}} {
		if native.SetConfig(cfg, setting[0], setting[1]) != native.StateSuccess {
			t.Fatalf("%s: setting %s", name, setting[0])
		}
	}
	var db native.Database
	var msg string
	defer native.Close(&db)
	if native.OpenExt(":memory:", &db, cfg, &msg) != native.StateSuccess {
		t.Fatalf("%s: open: %s", name, msg)
	}
	var producer, observer native.Connection
	defer native.Disconnect(&producer)
	defer native.Disconnect(&observer)
	if native.Connect(db, &producer) != native.StateSuccess || native.Connect(db, &observer) != native.StateSuccess {
		t.Fatalf("%s: connecting to native database", name)
	}
	var setup native.Result
	defer native.DestroyResult(&setup)
	if smallBuffer {
		var buffer native.Result
		defer native.DestroyResult(&buffer)
		if native.Query(producer, safe.NewSafe("SET streaming_buffer_size = '64KiB'").String(), &buffer) != native.StateSuccess {
			t.Fatalf("%s: buffer: %s", name, native.ResultError(&buffer))
		}
	}
	if native.Query(producer, safe.NewSafe("CREATE SEQUENCE probe START 1").String(), &setup) != native.StateSuccess {
		t.Fatalf("%s: create sequence: %s", name, native.ResultError(&setup))
	}
	var stmt native.PreparedStatement
	defer native.DestroyPrepare(&stmt)
	if native.Prepare(producer, query.String(), &stmt) != native.StateSuccess {
		t.Fatalf("%s: prepare: %s", name, native.PrepareError(stmt))
	}
	produced := func() int64 {
		var r native.Result
		defer native.DestroyResult(&r)
		q := safe.NewSafe("SELECT coalesce(max(coalesce(last_value, 0)), -1) FROM duckdb_sequences() WHERE sequence_name = 'probe'")
		if native.Query(observer, q.String(), &r) != native.StateSuccess {
			t.Fatalf("%s: observe: %s", name, native.ResultError(&r))
		}
		return native.ValueInt64(&r, 0, 0)
	}
	before, after, n := firstProbeChunk(t, name, stmt, produced)
	t.Logf("%s: produced %d before fetch, %d after fetching %d of %d rows", name, before, after, n, total)
	if n <= 0 || n >= total || before != 0 || after <= n || after > total || (after == total) != wantFull {
		t.Fatalf("%s: unexpected native production", name)
	}
	var reused native.Result
	defer native.DestroyResult(&reused)
	if native.Query(producer, safe.NewSafe("SELECT 42").String(), &reused) != native.StateSuccess || native.ValueInt64(&reused, 0, 0) != 42 {
		t.Fatalf("%s: producer not reusable: %s", name, native.ResultError(&reused))
	}
	if got := produced(); got != after {
		t.Fatalf("%s: discarding the unread result and reusing its connection advanced the sequence from %d to %d", name, after, got)
	}
}

// firstProbeChunk samples production immediately before and after one fetch. It releases the chunk and unread result
// before returning to the caller, which still owns the prepared statement and connection.
func firstProbeChunk(t *testing.T, name string, stmt native.PreparedStatement, produced func() int64) (before, after, rows int64) {
	t.Helper()
	var result native.Result
	defer native.DestroyResult(&result)
	if native.ExecutePreparedStreaming(stmt, &result) != native.StateSuccess {
		t.Fatalf("%s: execute: %s", name, native.ResultError(&result))
	}
	if !native.ResultIsStreaming(result) {
		t.Fatalf("%s: native result not streaming", name)
	}
	before = produced()
	chunk := native.FetchChunk(result)
	if chunk.Ptr == nil {
		t.Fatalf("%s: no first chunk: %s", name, native.ResultError(&result))
	}
	defer native.DestroyDataChunk(&chunk)
	return before, produced(), int64(native.DataChunkGetSize(chunk))
}
