package blob_test

import (
	"bytes"
	"net/http"
	"slices"
	"testing"

	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/errors"
)

// TestReplacementReplyVersion requires a single fresh version to acknowledge a replacement, even when
// the fake service actually stored it. An echoed predecessor or ambiguous response does not suffice.
func TestReplacementReplyVersion(t *testing.T) {
	t.Parallel()
	const location = "transactions/example/status.pb"
	const name = prefix + "/" + location
	tests := []struct {
		name, fault string
		size        int
		ops         []string
		wantErr     class
	}{
		{"Success: Put Blob acknowledges successor", "", 8, []string{http.MethodPut}, class{}},
		{"Error: Put Blob echoes predecessor", "echo", 8, []string{http.MethodPut}, indeterminate},
		{"Error: Put Block List echoes predecessor", "echo", chunk + 1, []string{"block", "block", "blocklist"}, indeterminate},
		{"Error: Put Blob reports successor and predecessor", "two", 8, []string{http.MethodPut}, indeterminate},
		{"Error: Put Block List repeats successor", "repeat", chunk + 1, []string{"block", "block", "blocklist"}, indeterminate},
	}
	for _, test := range tests {
		svc := newService()
		base := blob.ETag(svc.seed(name, []byte("before")))
		data := pattern(test.size)
		changed := 0
		w := newWire(svc, func(req *http.Request, serve func() *http.Response) (*http.Response, error) {
			resp := serve()
			if req.Header.Get("If-Match") == string(base) && resp.StatusCode == http.StatusCreated {
				switch test.fault {
				case "echo":
					resp.Header.Set("ETag", string(base))
				case "two":
					resp.Header.Add("ETag", string(base))
				case "repeat":
					resp.Header.Add("ETag", resp.Header.Get("ETag"))
				}
				changed++
			}
			return resp, nil
		})
		result, err := newStore(t, w, 1).Put(t.Context(), blob.PutArgs{Location: location, IfMatch: base, Size: int64(len(data)), SHA256: digest(data), Body: newReader(data, nil)})
		head, ok := svc.get(name)
		// The catalog must reconcile the write, never interpret the stale acknowledgement as a new version.
		var wantTag blob.ETag
		if test.fault == "" {
			wantTag = blob.ETag(head.etag)
		}
		if classOf(err) != test.wantErr || !result.Timing.Dispatched || result.Timing.Server.IsZero() || result.ETag != wantTag || changed != 1 || w.open() != 0 || !slices.Equal(ops(w.requests()), test.ops) ||
			!ok || head.etag == string(base) || !bytes.Equal(head.data, data) {
			t.Errorf("TestReplacementReplyVersion(%s): stored version %q, returned %q, dispatched %t, ops %v: %v", test.name, head.etag, result.ETag, result.Timing.Dispatched, ops(w.requests()), err)
		}
	}
}

// TestStagedCreateFence verifies that the SDK places create-only on the final block list, never on a stage.
// The same dated 409 on stage two and on the commit must return different final-request timing and leave different
// staged payloads. Neither changes the previously committed object.
func TestStagedCreateFence(t *testing.T) {
	t.Parallel()
	const location = "transactions/example/immutable.pb"
	const name = prefix + "/" + location
	tests := []struct {
		name   string
		stage  bool
		ops    []string
		blocks int
	}{
		{"Error: occupied name refuses final create", false, []string{"block", "block", "blocklist"}, 2},
		{"Error: second stage refusal has no final dispatch", true, []string{"block", "block"}, 1},
	}
	for _, test := range tests {
		svc := newService()
		winner := []byte("winner")
		tag := svc.seed(name, winner)
		stages := 0
		w := newWire(svc, func(req *http.Request, serve func() *http.Response) (*http.Response, error) {
			if req.URL.Query().Get("comp") == "block" {
				stages++
				if test.stage && stages == 2 {
					return reply(req, 409, "BlobAlreadyExists"), nil
				}
			}
			return serve(), nil
		})
		data := pattern(chunk + 1)
		result, err := newStore(t, w, 1).Put(t.Context(), blob.PutArgs{Location: location, IfNoneMatch: true, Size: int64(len(data)), SHA256: digest(data), Body: newReader(data, nil)})
		var refused *blob.ResponseError
		if classOf(err) != precondition || !errors.As(err, &refused) || refused.StatusCode != 409 || refused.Code != "BlobAlreadyExists" || blob.ConditionNotMet(err) ||
			result.ETag != "" || test.stage && result != (blob.WriteResult{}) || !test.stage && (!result.Timing.Dispatched || result.Timing.Server.IsZero()) {
			t.Fatalf("%s: wrong create refusal or final dispatch: %+v %v", test.name, result, err)
		}
		reqs := w.requests()
		if !slices.Equal(ops(reqs), test.ops) || len(svc.blocks) != test.blocks || w.open() != 0 {
			t.Fatalf("unexpected requests %v, blocks %d or open bodies %d", ops(reqs), len(svc.blocks), w.open())
		}
		for i, req := range reqs {
			if req.name != name || req.header.Get("If-Match") != "" {
				t.Fatal("unexpected target or replacement condition")
			}
			if i < 2 {
				got, exists := svc.blocks[stagedBlock{name, req.query.Get("blockid")}]
				if req.header.Get("If-None-Match") != "" || exists != (i < test.blocks) || exists && !bytes.Equal(got, data[i*chunk:min(len(data), (i+1)*chunk)]) {
					t.Fatalf("stage %d was conditional or failed to retain its exact payload", i)
				}
			} else if req.header.Get("If-None-Match") != "*" {
				t.Fatal("commit missing its create-only condition")
			}
		}
		head, ok := svc.get(name)
		if !ok || head.etag != tag || !bytes.Equal(head.data, winner) {
			t.Fatal("refused staged create changed the winner")
		}
	}
}

// TestStagedReplacementFence spends a predecessor ETag through a second SDK client while the first client's
// first block is in flight or after it was stored and before the second block. The peer discards earlier stages,
// not ones that arrive later. The fixture measures outstanding fake blocks, not physical Azure retention.
func TestStagedReplacementFence(t *testing.T) {
	t.Parallel()
	const location = "transactions/example/status.pb"
	const name = prefix + "/" + location
	old, successor := pattern(chunk+1), []byte("successor")
	tests := []struct {
		name          string
		lost, between bool
		wantOps       []string
		wantErr       class
	}{
		{"Error: complete staged upload loses the final CAS", false, false, []string{"block", "block", "blocklist"}, precondition},
		{"Error: replacement between stages drops only the first", false, true, []string{"block", "block", "blocklist"}, precondition},
		{"Error: first block lands after caller returned without a commit", true, false, []string{"block"}, temporary},
	}
	for _, test := range tests {
		svc := newService()
		base := blob.ETag(svc.seed(name, []byte("predecessor")))
		peerWire := newWire(svc, nil)
		peer := newStore(t, peerWire, 1)
		var version blob.ETag
		win := func() {
			t.Helper()
			result, err := peer.Put(t.Context(), blob.PutArgs{Location: location, IfMatch: base, Size: int64(len(successor)),
				SHA256: digest(successor), Body: newReader(successor, nil)})
			if err != nil || !result.ETag.Valid() || result.ETag == base {
				t.Fatalf("%s: winner failed: %v, %v", test.name, result, err)
			}
			version = result.ETag
		}
		var delayed func() *http.Response
		w := newWire(svc, func(req *http.Request, serve func() *http.Response) (*http.Response, error) {
			if req.URL.Query().Get("comp") == "block" && version == "" && delayed == nil {
				if test.between {
					resp := serve()
					id := stagedBlock{name, req.URL.Query().Get("blockid")}
					if !bytes.Equal(svc.blocks[id], old[:chunk]) {
						t.Fatalf("%s: first block not stored before winner", test.name)
					}
					win()
					if _, ok := svc.blocks[id]; ok {
						t.Fatalf("%s: winner retained earlier block", test.name)
					}
					return resp, nil
				}
				if test.lost {
					delayed = serve
					return nil, errors.New("block response lost")
				}
				win()
			}
			return serve(), nil
		})
		result, err := newStore(t, w, 1).Put(t.Context(), blob.PutArgs{Location: location, IfMatch: base,
			Size: int64(len(old)), SHA256: digest(old), Body: newReader(old, nil)})
		reqs := w.requests()
		if classOf(err) != test.wantErr || result.ETag != "" || !slices.Equal(ops(reqs), test.wantOps) {
			t.Fatalf("%s: version %q, sent %v: %v", test.name, result.ETag, ops(reqs), err)
		}
		if test.lost {
			if delayed == nil || len(svc.blocks) != 0 {
				t.Fatalf("%s: expected exactly one unapplied stage", test.name)
			}
			win()
			resp := delayed()
			if err := resp.Body.Close(); err != nil || resp.StatusCode != http.StatusCreated {
				t.Fatalf("%s: delayed block refused: %d, %v", test.name, resp.StatusCode, err)
			}
		}
		staged := 0
		for _, req := range reqs {
			switch req.query.Get("comp") {
			case "block":
				id := stagedBlock{name, req.query.Get("blockid")}
				want := old[staged*chunk : min(len(old), (staged+1)*chunk)]
				got, exists := svc.blocks[id]
				discarded := test.between && staged == 0
				if id.id == "" || req.header.Get("If-Match") != "" || exists == discarded || (!discarded && !bytes.Equal(got, want)) {
					t.Fatalf("%s: missing independent stage or unexpected version condition", test.name)
				}
				staged++
			case "blocklist":
				if req.name != name || req.header.Get("If-Match") != string(base) {
					t.Fatalf("%s: commit did not contest the original version", test.name)
				}
			}
		}
		head, ok := svc.get(name)
		if test.between {
			staged--
		}
		if !ok || head.etag != string(version) || !bytes.Equal(head.data, successor) || len(svc.blocks) != staged ||
			!slices.Equal(ops(peerWire.requests()), []string{http.MethodPut}) {
			t.Fatalf("%s: lost winner or wrong staged inventory", test.name)
		}
	}
}
