package main

import (
	"crypto/rand"
	"os"
	"path/filepath"

	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
)

// localExport owns one private temporary file in a caller-trusted destination directory until cleanup.
type localExport struct {
	root *os.Root
	file *os.File
	temp string
	dest string
}

// newLocalExport refuses an existing destination before any RPC. The later hard link, not this preliminary lookup,
// enforces no replacement if another writer creates the destination during the export. Publication and cleanup
// use the opened directory, not a later directory at the same path.
func newLocalExport(path string) (*localExport, error) {
	dir, dest := filepath.Split(path)
	if dest == "" || dest == "." || dest == ".." {
		return nil, errors.New("export destination needs a file name")
	}
	if dir == "" {
		dir = "."
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	if _, err := root.Lstat(dest); err == nil {
		return nil, errors.Join(&os.PathError{Op: "export", Path: path, Err: os.ErrExist}, root.Close())
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, errors.Join(err, root.Close())
	}
	prefix := ".iceflow-export-"
	if dest[0] == '.' {
		prefix = "iceflow-export-"
	}
	temp := prefix + rand.Text()
	file, err := root.OpenFile(temp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return nil, errors.Join(err, root.Close())
	}
	return &localExport{root, file, temp, dest}, nil
}

// publish closes the completed file and creates its destination name only while ctx is live. A nil receiver
// denotes stdout and has nothing to publish. Neither file nor directory is synced for crash durability.
func (e *localExport) publish(ctx context.Context) error {
	if e == nil {
		return nil
	}
	err := e.file.Close()
	e.file = nil
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return e.root.Link(e.temp, e.dest)
}

// cleanup closes any still-open file and removes only its private name, never the publication destination.
func (e *localExport) cleanup() error {
	var err error
	if e.file != nil {
		err = e.file.Close()
	}
	return errors.Join(err, e.root.Remove(e.temp), e.root.Close())
}
