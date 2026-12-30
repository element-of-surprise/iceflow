package config

import (
	"fmt"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"syscall"

	"github.com/element-of-surprise/iceflow/internal/input"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// decodeDepth limits message nesting, counting the outermost message, when decoding configuration. Records nest only a
// few messages deep, far below protobuf's default limit of 10,000.
const decodeDepth = 16

// readInRoot reads the regular file name beneath root and fails if it holds more than limit bytes. name must be local
// (see filepath.IsLocal), and root resolves it, including any symbolic links, without leaving the root. The open does
// not wait for a FIFO writer, and readFile rejects anything but a regular file before reading it.
func readInRoot(ctx context.Context, root *os.Root, name string, limit int64) ([]byte, error) {
	if !filepath.IsLocal(name) {
		return nil, errors.New("file name is not local")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	f, err := root.OpenFile(name, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	return readFile(ctx, f, limit)
}

// readFile reads all of f, which it closes, and fails unless f is a regular file of at most limit bytes. The limit
// counts bytes actually read, so a file that grows after Stat is still bounded; it must be in [0, math.MaxInt64).
// Cancellation observed on a successful read (including EOF) or after a successful close discards the bytes; 100 empty reads
// in succession fail for lack of progress. Errors are returned unclassified, except that a close failure, which discards
// any data, is joined by withClose, which classifies the earlier error first so the close failure cannot change it.
func readFile(ctx context.Context, f fs.File, limit int64) (data []byte, err error) {
	defer func() {
		if closeErr := f.Close(); closeErr != nil {
			data, err = nil, withClose(ctx, err, closeErr)
		} else if err == nil {
			if cause := ctx.Err(); cause != nil {
				data, err = nil, cause
			}
		}
	}()
	if limit < 0 || limit == math.MaxInt64 {
		return nil, fmt.Errorf("read limit %d is out of range", limit)
	}
	info, err := f.Stat()
	switch {
	case err != nil:
		return nil, err
	case !info.Mode().IsRegular():
		return nil, errors.New("not a regular file")
	case info.Size() > limit:
		return nil, fmt.Errorf("file is larger than %d bytes", limit)
	}
	// Reading one byte past limit detects growth after Stat without reading the rest of the file.
	data, err = input.ReadLimited(ctx, f, limit+1)
	switch {
	case err != nil:
		return nil, err
	case int64(len(data)) > limit:
		return nil, fmt.Errorf("file is larger than %d bytes", limit)
	}
	return data, nil
}

// decodeStrict replaces m with the message encoded in data. It keeps normal protobuf decoding semantics, such as the
// last value winning for a singular field, but fails on nesting deeper than decodeDepth and on any unknown field,
// unknown enum number or map field in the result. m must be discarded after an error.
func decodeStrict(data []byte, m proto.Message) error {
	if err := (proto.UnmarshalOptions{RecursionLimit: decodeDepth}).Unmarshal(data, m); err != nil {
		return err
	}
	return checkKnown(m.ProtoReflect())
}

// checkKnown fails on the first unknown field, unknown enum number or map field in m or a message it contains.
// Decoding drops unknown fields inside map entries, so no map can be shown to be free of them.
func checkKnown(m protoreflect.Message) error {
	if len(m.GetUnknown()) != 0 {
		return fmt.Errorf("%s has unknown fields", m.Descriptor().FullName())
	}
	var err error
	m.Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		switch {
		case fd.IsMap():
			err = fmt.Errorf("%s is an unsupported map field", fd.FullName())
		case fd.IsList():
			list := v.List()
			for i := 0; i < list.Len() && err == nil; i++ {
				err = checkKnownValue(fd, list.Get(i))
			}
		default:
			err = checkKnownValue(fd, v)
		}
		return err == nil
	})
	return err
}

// checkKnownValue checks one singular value or list element of fd.
func checkKnownValue(fd protoreflect.FieldDescriptor, v protoreflect.Value) error {
	switch fd.Kind() {
	case protoreflect.MessageKind, protoreflect.GroupKind:
		return checkKnown(v.Message())
	case protoreflect.EnumKind:
		if fd.Enum().Values().ByNumber(v.Enum()) == nil {
			return fmt.Errorf("%s has unknown enum number %d", fd.FullName(), v.Enum())
		}
	}
	return nil
}
