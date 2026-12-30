package blob_test

import (
	"bytes"
	"encoding/xml"
	"net/http"
	"slices"
	"testing"

	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/errors"
)

// TestStagedCommitContest holds an abandoned SDK block-list commit while the same client stages a
// different complete replacement of the same version. Both complete sets of blocks coexist in the
// fake service, and either commit can win without publishing bytes staged by the other. The late
// answer is observed only at the fake backend, which checks conditions before block availability.
// Nothing here measures live Azure storage, refusal ordering or reclamation.
func TestStagedCommitContest(t *testing.T) {
	t.Parallel()
	const loc = "transactions/example/status.pb"
	const name = prefix + "/" + loc
	first := pattern(chunk + 1)
	second := bytes.Clone(first)
	for i := range second {
		second[i] ^= 0xff
	}
	tests := []struct {
		name     string
		lateWins bool
		wantErr  class
	}{
		{"Success: current caller wins before delayed first commit", false, class{}},
		{"Error: delayed first commit beats current caller", true, precondition},
	}
	for _, test := range tests {
		svc := newService()
		base := blob.ETag(svc.seed(name, []byte("original")))
		var delayed func() *http.Response
		a := newWire(svc, func(req *http.Request, serve func() *http.Response) (*http.Response, error) {
			if req.URL.Query().Get("comp") != "blocklist" {
				return serve(), nil
			}
			if delayed != nil {
				t.Fatalf("%s: first commit resent", test.name)
			}
			delayed = serve
			return nil, errors.New("lost final response")
		})
		store := newStore(t, a, 1)
		put := func(data []byte) (blob.WriteResult, error) {
			return store.Put(t.Context(), blob.PutArgs{Location: loc, IfMatch: base, Size: int64(len(data)), SHA256: digest(data), Body: newReader(data, nil)})
		}
		res, err := put(first)
		if classOf(err) != indeterminate || !res.Timing.Dispatched || res.ETag != "" || delayed == nil {
			t.Fatalf("%s: first caller: %+v / %v", test.name, res, err)
		}
		var lateTag blob.ETag
		apply := func(status int) {
			t.Helper()
			resp := delayed()
			delayed = nil
			if err := resp.Body.Close(); err != nil || resp.StatusCode != status {
				t.Fatalf("%s: delayed commit status %d, close %v", test.name, resp.StatusCode, err)
			}
			lateTag = blob.ETag(resp.Header.Get("ETag"))
		}
		checked := false
		a.hook = func(req *http.Request, serve func() *http.Response) (*http.Response, error) {
			if req.URL.Query().Get("comp") != "blocklist" {
				return serve(), nil
			}
			if checked {
				t.Fatalf("%s: second commit resent", test.name)
			}
			checked = true
			seen := map[string]bool{}
			all := a.requests()
			if len(all) != 6 {
				t.Fatalf("%s: expected six exchanges, got %v", test.name, ops(all))
			}
			for i, requests := range [][]sent{all[:3], all[3:]} {
				if !slices.Equal(ops(requests), []string{"block", "block", "blocklist"}) || requests[2].header.Get("If-Match") != string(base) {
					t.Fatalf("%s: expected one staged replacement on the shared condition", test.name)
				}
				var list struct {
					Latest []string `xml:"Latest"`
				}
				if err := xml.Unmarshal(requests[2].body, &list); err != nil || len(list.Latest) != 2 {
					t.Fatalf("%s: invalid commit list: %v", test.name, err)
				}
				data := first
				if i == 1 {
					data = second
				}
				for j, id := range list.Latest {
					block := data[j*chunk : min(len(data), (j+1)*chunk)]
					stage := requests[j]
					if seen[id] || id == "" || stage.query.Get("blockid") != id || stage.header.Get("If-Match") != "" || !bytes.Equal(svc.blocks[stagedBlock{name, id}], block) {
						t.Fatalf("%s: caller %d block %d aliases or differs from its stage", test.name, i, j)
					}
					seen[id] = true
				}
			}
			head, ok := svc.get(name)
			if !ok || head.etag != string(base) || !bytes.Equal(head.data, []byte("original")) || len(svc.blocks) != 4 {
				t.Fatalf("%s: wrong visible head or incomplete staging cut", test.name)
			}
			if test.lateWins {
				apply(http.StatusCreated)
			}
			return serve(), nil
		}
		got, err := put(second)
		if !checked || classOf(err) != test.wantErr || !got.Timing.Dispatched {
			t.Fatalf("%s: second caller: %+v / %v", test.name, got, err)
		}
		tag, data := got.ETag, second
		if test.lateWins {
			tag, data = lateTag, first
			if got.ETag != "" {
				t.Fatalf("%s: refusal returned a version", test.name)
			}
		} else {
			apply(http.StatusPreconditionFailed)
		}
		head, ok := svc.get(name)
		if !ok || !tag.Valid() || tag == base || head.etag != string(tag) || !bytes.Equal(head.data, data) || a.open() != 0 || len(a.requests()) != 6 {
			t.Fatalf("%s: final version %q, want %q; open responses %d", test.name, head.etag, tag, a.open())
		}
	}
}
