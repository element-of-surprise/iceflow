package main

import (
	"bytes"
	"io"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
)

// TestPrivateCSVConversion checks that a late value refusal discards even rows already written to the private file.
// The same failure on the buffered stdout path exposes no bytes from that batch.
func TestPrivateCSVConversion(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	path := filepath.Join(dir, "rows.csv")
	e, err := newLocalExport(path)
	if err != nil {
		t.Fatal(err)
	}
	str := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_STRING}}
	f64 := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT64}}
	row := &pb.Row{Values: []*pb.Scalar{{Type: str, Value: &pb.Scalar_Text{Text: strings.Repeat("x,", 8192)}},
		{Type: f64, Value: &pb.Scalar_Float64Bits{Float64Bits: 0}}}}
	bad := row.CloneVT()
	bad.Values[1].Value = &pb.Scalar_Float64Bits{Float64Bits: math.Float64bits(math.Inf(1))}
	batch := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "text", Type: str}, {Label: "value", Type: f64}}},
		Rows: []*pb.Row{row, bad}}
	if err := encodeCSV(t.Context(), e.file, batch, true); err == nil {
		t.Error("encoded a nonfinite float")
	}
	if stat, err := e.file.Stat(); err != nil || stat.Size() == 0 {
		t.Error("valid prefix never reached the private file", stat, err)
	}
	if data, err := batchCSV(t.Context(), batch, true); err == nil || data != nil {
		t.Error("buffered batch exposed an incomplete export")
	}
	if err := e.cleanup(); err != nil {
		t.Fatal(err)
	}
	if names, err := os.ReadDir(dir); err != nil || len(names) != 0 {
		t.Fatal("late CSV error left a file", names, err)
	}
}

// TestPrivateParquetStream observes a completed group in a still-unpublished file. A second full group marked EOF
// must not reach the file before final transport status; a failed status must not append that group or a footer.
func TestPrivateParquetStream(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	path := filepath.Join(dir, "result.parquet")
	e, err := newLocalExport(path)
	if err != nil {
		t.Fatal(err)
	}
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}
	row := &pb.Row{Values: []*pb.Scalar{{Type: typ, Value: &pb.Scalar_Integer{Integer: 7}}}}
	batch := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "n", Type: typ}}}}
	for range parquetGroupRows {
		batch.Rows = append(batch.Rows, row)
	}
	const snapshot = "00000000-0000-4000-8000-000000000001"
	calls := 0
	var prefix []byte
	private := filepath.Join(dir, e.temp)
	err = encodeParquetStream(t.Context(), e.file, func() (*pb.ExecuteQueryResponse, error) {
		calls++
		if calls == 1 {
			return &pb.ExecuteQueryResponse{SnapshotId: snapshot, Page: &pb.FetchCursorResponse{Batch: batch}}, nil
		}
		data, err := os.ReadFile(private)
		if err != nil || len(data) <= 4 {
			t.Fatalf("no row group beyond the Parquet header before receive %d: %d bytes, %v", calls, len(data), err)
		}
		if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("published before terminal status: %v", err)
		}
		if calls == 2 {
			prefix = data
			return &pb.ExecuteQueryResponse{SnapshotId: snapshot, Page: &pb.FetchCursorResponse{Page: 1, Eof: true, Batch: batch}}, nil
		}
		if calls != 3 || !bytes.Equal(prefix, data) {
			t.Fatalf("unexpected receive %d or terminal group written before status", calls)
		}
		return nil, io.ErrClosedPipe
	})
	if calls != 3 || !errors.Is(err, io.ErrClosedPipe) {
		t.Errorf("expected terminal failure after three receives: calls=%d, err=%v", calls, err)
	}
	if data, err := os.ReadFile(private); err != nil || !bytes.Equal(data, prefix) {
		t.Errorf("private file changed after the receive failure: %d -> %d bytes, err=%v", len(prefix), len(data), err)
	}
	if err := e.cleanup(); err != nil {
		t.Fatal(err)
	}
	if names, err := os.ReadDir(dir); err != nil || len(names) != 0 {
		t.Fatal("late failure left a file", names, err)
	}
}

// TestLocalExportDirectoryMove verifies that publication and cleanup stay with the opened directory after a rename.
// A replacement directory containing an identically named temporary file must be left untouched.
func TestLocalExportDirectoryMove(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	original, moved := filepath.Join(root, "output"), filepath.Join(root, "moved")
	if err := os.Mkdir(original, 0700); err != nil {
		t.Fatal(err)
	}
	e, err := newLocalExport(filepath.Join(original, "result"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.file.WriteString("rows"); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(original, moved); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(original, 0700); err != nil {
		t.Fatal(err)
	}
	other := filepath.Join(original, e.temp)
	if err := os.WriteFile(other, []byte("other"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(e.publish(t.Context()), e.cleanup()); err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct{ path, want string }{{filepath.Join(moved, "result"), "rows"}, {other, "other"}} {
		if got, err := os.ReadFile(test.path); err != nil || string(got) != test.want {
			t.Fatalf("read %s: got %q, want %q, err=%v", test.path, got, test.want, err)
		}
	}
	for _, path := range []string{filepath.Join(original, "result"), filepath.Join(moved, e.temp)} {
		if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected %s absent: %v", path, err)
		}
	}
}

// TestLocalExportDanglingLink checks that a dangling destination name blocks both opening and late publication.
// Neither refusal may remove the link, create its target, or leave the private export file behind.
func TestLocalExportDanglingLink(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name string
		late bool
	}{
		{"Error: dangling link before opening", false},
		{"Error: dangling link after staging", true},
	} {
		dir := t.TempDir()
		dest := filepath.Join(dir, "result")
		const target = "absent"
		var staged *localExport
		if test.late {
			var err error
			staged, err = newLocalExport(dest)
			if err != nil {
				t.Fatal(test.name, err)
			}
			if _, err := staged.file.WriteString("rows"); err != nil {
				t.Fatal(test.name, errors.Join(err, staged.cleanup()))
			}
		}
		if err := os.Symlink(target, dest); err != nil {
			if staged != nil {
				err = errors.Join(err, staged.cleanup())
			}
			t.Fatal(test.name, err)
		}
		if test.late {
			err := staged.publish(t.Context())
			if cleanup := staged.cleanup(); !errors.Is(err, os.ErrExist) || cleanup != nil {
				t.Fatalf("%s: publish %v, cleanup %v", test.name, err, cleanup)
			}
		} else if e, err := newLocalExport(dest); e != nil || !errors.Is(err, os.ErrExist) {
			if e != nil {
				err = errors.Join(err, e.cleanup())
			}
			t.Fatal(test.name, "expected existing destination", err)
		}
		got, err := os.Readlink(dest)
		if err != nil || got != target {
			t.Fatalf("%s: link target %q, err %v", test.name, got, err)
		}
		if entries, err := os.ReadDir(dir); err != nil || len(entries) != 1 {
			t.Fatal(test.name, "expected only the original link", entries, err)
		}
	}
}

// TestLocalExport checks visibility before publication and cleanup of partial, canceled or unclosable exports.
// Two exports may both open the same absent destination; the first to publish wins even if it was the second to open.
func TestLocalExport(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name                                      string
		before, during, cancel, discard, preclose bool
		want                                      string
		publishErr                                error
	}{
		{name: "Success: complete file becomes visible", want: "rows"},
		{name: "Error: existing destination", before: true, want: "original"},
		{name: "Error: another writer publishes first", during: true, want: "original", publishErr: os.ErrExist},
		{name: "Error: late stream failure after another export publishes", during: true, discard: true, want: "original"},
		{name: "Error: cancellation before publication", cancel: true, publishErr: context.Canceled},
		{name: "Error: private file close fails before publication", preclose: true, publishErr: os.ErrClosed},
		{name: "Error: partial stream discarded", discard: true},
	} {
		dir := t.TempDir()
		dest := filepath.Join(dir, "result")
		if test.before {
			if err := os.WriteFile(dest, []byte("original"), 0600); err != nil {
				t.Fatal(err)
			}
		}
		e, err := newLocalExport(dest)
		if test.before {
			if e != nil || !errors.Is(err, os.ErrExist) {
				t.Fatal(test.name, err)
			}
		} else {
			if err != nil {
				t.Fatal(test.name, err)
			}
			if _, err := e.file.WriteString("rows"); err != nil {
				t.Fatal(err)
			}
			if _, err := os.Lstat(dest); !errors.Is(err, os.ErrNotExist) {
				t.Fatal(test.name, "partial file visible", err)
			}
			if test.during {
				competitor, err := newLocalExport(dest)
				if err != nil {
					t.Fatal(test.name, err)
				}
				if _, err := competitor.file.WriteString("original"); err != nil {
					t.Fatal(test.name, errors.Join(err, competitor.cleanup()))
				}
				if err := errors.Join(competitor.publish(t.Context()), competitor.cleanup()); err != nil {
					t.Fatal(test.name, err)
				}
			}
			if !test.discard {
				if test.preclose {
					if err := e.file.Close(); err != nil {
						t.Fatal(test.name, err)
					}
				}
				ctx, cancel := context.WithCancel(t.Context())
				if test.cancel {
					cancel()
				}
				err := e.publish(ctx)
				cancel()
				if !errors.Is(err, test.publishErr) {
					t.Fatalf("%s: publish returned %v, want %v", test.name, err, test.publishErr)
				}
				if test.publishErr != nil && test.want == "" {
					if _, err := os.Lstat(dest); !errors.Is(err, os.ErrNotExist) {
						t.Fatalf("%s: destination not absent before cleanup: %v", test.name, err)
					}
				}
			}
			if err := e.cleanup(); err != nil {
				t.Fatal(test.name, err)
			}
		}
		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		if test.want == "" {
			if len(entries) != 0 {
				t.Fatal(test.name, "left partial output", entries)
			}
			continue
		}
		data, err := os.ReadFile(dest)
		if err != nil || string(data) != test.want || len(entries) != 1 {
			t.Fatal(test.name, string(data), entries, err)
		}
	}
}
