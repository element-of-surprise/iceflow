//go:build iceflow_local_seed

// Package localseed prepares inputs for offline local fixtures. It does not open a catalog or contact Blob storage.
package localseed

import (
	"io"
	"os"
	"path/filepath"
	"syscall"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/tableio"
	"github.com/gostdlib/base/values/sizes"
	"google.golang.org/protobuf/encoding/prototext"
)

// Input returns the typed Arrow stream for two trusted absolute paths. Only two omitted paths select the
// built-in sample (nil, nil); malformed or incomplete declarations never select it.
func Input(ctx context.Context, csv, schema string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if csv == "" && schema == "" {
		return nil, nil
	}
	if !filepath.IsAbs(csv) || !filepath.IsAbs(schema) {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("CSV and schema must both be absolute regular files"))
	}
	b, err := read(ctx, schema, 32*sizes.KiB)
	if err != nil {
		return nil, err
	}
	var wire pb.Schema
	if err := (prototext.UnmarshalOptions{RecursionLimit: 32}).Unmarshal(b, &wire); err != nil {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("invalid local Schema protobuf text"))
	}
	s, err := model.FreezeSchema(ctx, &wire)
	if err != nil {
		return nil, err
	}
	data, err := read(ctx, csv, 256*sizes.KiB)
	if err != nil {
		return nil, err
	}
	return tableio.LocalSeedIPC(ctx, s, data)
}

// read accepts a nonempty regular file under a trusted parent and refuses a final symlink. It checks that
// the opened descriptor matches the inspected file, then reads its size plus at most one byte to detect growth.
// Cancellation before inspection or after reading returns no bytes; it cannot interrupt an ongoing filesystem call.
func read(ctx context.Context, path string, limit int64) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	st, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !st.Mode().IsRegular() || st.Size() <= 0 || st.Size() > limit {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("invalid or oversized local import file"))
	}
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return nil, err
	}
	actual, err := f.Stat()
	if err == nil && (!os.SameFile(st, actual) || st.Size() != actual.Size()) {
		err = errors.ErrInvalidArgument(ctx, errors.New("local import file changed before read"))
	}
	var b []byte
	if err == nil {
		b = make([]byte, st.Size()+1)
		n, readErr := io.ReadFull(f, b)
		switch {
		case readErr != nil && readErr != io.EOF && readErr != io.ErrUnexpectedEOF:
			err = readErr
		case int64(n) != st.Size():
			err = errors.ErrInvalidArgument(ctx, errors.New("local import file size changed during read"))
		default:
			b = b[:n:n]
		}
	}
	if err := errors.Join(err, f.Close()); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return b, nil
}
