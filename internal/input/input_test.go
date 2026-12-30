package input

import (
	"io"
	"testing"

	"github.com/element-of-surprise/iceflow/service/errors"
)

// readFunc supplies one synchronous read from the test schedule.
type readFunc func([]byte) (int, error)

// Read delegates to the scheduled read.
func (f readFunc) Read(p []byte) (int, error) { return f(p) }

// TestReadLimited checks that progress resets the empty-read allowance and any refusal discards earlier bytes.
func TestReadLimited(t *testing.T) {
	t.Parallel()
	fault := errors.New("source failure")
	for _, test := range []struct {
		name    string
		finish  readFunc
		want    string
		wantErr error
	}{
		{"Success: progress separates two tolerated stalls", func(p []byte) (int, error) { return copy(p, "b"), io.EOF }, "ab", nil},
		{"Error: persistent empty reads discard earlier bytes", func([]byte) (int, error) { return 0, nil }, "", io.ErrNoProgress},
		{"Error: negative count preserves source failure", func([]byte) (int, error) { return -1, fault }, "", fault},
		{"Error: oversized read count preserves source failure", func(p []byte) (int, error) { return len(p) + 1, fault }, "", fault},
	} {
		calls := 0
		data, err := ReadLimited(t.Context(), readFunc(func(p []byte) (int, error) {
			calls++
			switch {
			case calls == 100:
				return copy(p, "a"), nil
			case calls == 200:
				return test.finish(p)
			case calls > 200:
				t.Fatal(test.name, "read continued past its bound")
			}
			return 0, nil
		}), 4)
		if calls != 200 || !errors.Is(err, test.wantErr) || string(data) != test.want || err != nil && data != nil {
			t.Errorf("%s: reads %d, data %q, err %v", test.name, calls, data, err)
		}
	}

}

// TestReadLimitedBounds distinguishes an empty read budget from an invalid request without consulting a source.
func TestReadLimitedBounds(t *testing.T) {
	t.Parallel()
	unread := readFunc(func([]byte) (int, error) {
		t.Fatal("unexpected read")
		return 0, io.EOF
	})
	for _, test := range []struct {
		name    string
		source  io.Reader
		limit   int64
		wantErr bool
	}{
		{"Success: zero limit", unread, 0, false},
		{"Error: negative limit", unread, -1, true},
		{"Error: missing reader", nil, 1, true},
		{"Error: zero limit cannot hide missing reader", nil, 0, true},
	} {
		got, err := ReadLimited(t.Context(), test.source, test.limit)
		if (err != nil) != test.wantErr || len(got) != 0 || test.wantErr && got != nil {
			t.Errorf("%s: got %q, %v", test.name, got, err)
		}
	}
}
