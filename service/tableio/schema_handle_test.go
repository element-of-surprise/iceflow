package tableio

import (
	"bytes"
	"io"
	"testing"

	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
)

// closingRead supplies a complete in-memory object and runs the fixture's cleanup before releasing it.
type closingRead struct {
	data  *bytes.Reader
	close func() error
}

// Reader supplies the fixture's immutable contents.
func (h closingRead) Reader() io.ReaderAt { return h.data }

// Size returns the full object length.
func (h closingRead) Size() int64 { return h.data.Size() }

// Close runs the scheduled cleanup.
func (h closingRead) Close() error { return h.close() }

// shortRead returns EOF before the fixture's declared size and can cancel the caller during that read.
type shortRead struct {
	closingRead
	end func()
}

// Reader routes the handle read through the scheduled EOF.
func (h shortRead) Reader() io.ReaderAt { return h }

// ReadAt reports the short read after running its callback.
func (h shortRead) ReadAt([]byte, int64) (int, error) { h.end(); return 0, io.EOF }

// TestReadHandleShort distinguishes a truncated object from a short EOF observed after caller cancellation.
func TestReadHandleShort(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name    string
		cancel  bool
		wantErr error
	}{
		{"Error: live short read", false, io.ErrUnexpectedEOF},
		{"Error: canceled short read", true, context.Canceled},
	} {
		ctx, cancel := context.WithCancel(t.Context())
		closes := 0
		h := shortRead{closingRead{bytes.NewReader([]byte("row")), func() error { closes++; return nil }}, func() {
			if test.cancel {
				cancel()
			}
		}}
		got, err := readHandle(ctx, h, h.Size())
		cancel()
		if got != nil || closes != 1 || !errors.Is(err, test.wantErr) {
			t.Errorf("%s: bytes %q, closes %d, error %v", test.name, got, closes, err)
		}
	}
}

// TestReadHandleClose checks that cleanup completes before confirmed bytes are delivered to a live caller.
func TestReadHandleClose(t *testing.T) {
	t.Parallel()
	fault := errors.New("cleanup refused")
	for _, test := range []struct {
		name     string
		cancel   bool
		closeErr error
		wantErr  error
	}{
		{"Success: caller live after cleanup", false, nil, nil},
		{"Error: canceled during successful cleanup", true, nil, context.Canceled},
		{"Error: cleanup refused", false, fault, fault},
	} {
		ctx, cancel := context.WithCancel(t.Context())
		closes := 0
		h := closingRead{bytes.NewReader([]byte("row")), func() error {
			closes++
			if test.cancel {
				cancel()
			}
			return test.closeErr
		}}
		got, err := readHandle(ctx, h, h.Size())
		cancel()
		if closes != 1 || !errors.Is(err, test.wantErr) || test.wantErr == nil && string(got) != "row" || test.wantErr != nil && got != nil {
			t.Errorf("%s: bytes %q, closes %d, error %v", test.name, got, closes, err)
		}
	}
}
