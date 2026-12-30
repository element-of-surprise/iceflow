package blob_test

import (
	"bytes"
	"encoding/xml"
	"io"
	"net/http"
	"slices"
	"testing"
	"time"

	"github.com/element-of-surprise/iceflow/service/blob"
)

// TestStagedBodyOwnership retains the original SDK block request bodies across two sequential Puts on one
// client. Its transport acknowledges each request without reading the block. The held readers must still
// yield their own bytes after both calls return. This tests neither backend block retention nor peak memory.
func TestStagedBodyOwnership(t *testing.T) {
	t.Parallel()
	type upload struct {
		data           []byte
		prior, next    blob.ETag
		bodies         []io.ReadCloser
		ids, committed []string
	}
	uploads := []upload{
		{data: pattern(2*chunk + 1), prior: `"before"`, next: `"first"`},
		{data: pattern(chunk + 1), prior: `"first"`, next: `"second"`},
	}
	for i := range uploads[1].data {
		uploads[1].data[i] ^= 0xff
	}
	t.Cleanup(func() {
		for _, u := range uploads {
			for _, b := range u.bodies {
				if err := b.Close(); err != nil {
					t.Errorf("closing retained stage: %v", err)
				}
			}
		}
	})
	var u *upload
	rt := roundTripper(func(req *http.Request) (*http.Response, error) {
		switch req.URL.Query().Get("comp") {
		case "block":
			u.bodies = append(u.bodies, req.Body)
			id := req.URL.Query().Get("blockid")
			if id == "" || slices.Contains(u.ids, id) || req.Header.Get("If-Match") != "" {
				t.Fatal("unexpected stage ID or version condition")
			}
			u.ids = append(u.ids, id)
		case "blocklist":
			var list struct {
				Latest []string `xml:"Latest"`
			}
			err := xml.NewDecoder(req.Body).Decode(&list)
			ce := req.Body.Close()
			if err != nil || ce != nil || req.Header.Get("If-Match") != string(u.prior) || u.committed != nil {
				t.Fatalf("invalid conditional final request: %v / %v", err, ce)
			}
			u.committed = list.Latest
		default:
			t.Fatal("unexpected SDK request")
		}
		header := make(http.Header)
		header.Set("ETag", string(u.next))
		header.Set("Date", time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).Format(http.TimeFormat))
		return &http.Response{StatusCode: http.StatusCreated, Header: header, Body: http.NoBody, Request: req}, nil
	})
	store := newStore(t, rt, 1)
	for i := range uploads {
		u = &uploads[i]
		got, err := store.Put(t.Context(), blob.PutArgs{Location: "transactions/example/status.pb", IfMatch: u.prior, Size: int64(len(u.data)), SHA256: digest(u.data), Body: newReader(u.data, nil)})
		if err != nil || got.ETag != u.next || len(u.bodies) != (len(u.data)+chunk-1)/chunk || !slices.Equal(u.ids, u.committed) {
			t.Fatalf("TestStagedBodyOwnership: upload %d: %q, %d bodies, %v", i, got.ETag, len(u.bodies), err)
		}
	}
	for i, upload := range uploads {
		for j, b := range upload.bodies {
			begin := j * chunk
			want := upload.data[begin:min(len(upload.data), begin+chunk)]
			got, err := io.ReadAll(io.LimitReader(b, int64(len(want)+1)))
			if err != nil || !bytes.Equal(got, want) {
				t.Errorf("TestStagedBodyOwnership: upload %d block %d: read %d bytes, want %d unchanged: %v", i, j, len(got), len(want), err)
			}
		}
	}
}
