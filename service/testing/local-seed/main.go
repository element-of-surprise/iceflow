//go:build iceflow_local_seed

// Command iceflow-local-seed prepares a new private directory for the volatile local read server, never a deployment.
package main

import (
	"crypto/sha256"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/localseed"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/sizes"
)

// main runs one offline preparation, refusing existing destinations even if they are empty.
func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "iceflow-local-seed:", err)
		os.Exit(1)
	}
}

// run accepts an absolute destination and optionally CSV and schema paths for items and then orders. Failed
// preparations may leave a private incomplete directory; they are never resumed. Cancellation observed before
// destination creation leaves the path available for a fresh preparation.
func run(ctx context.Context, args []string) (err error) {
	if (len(args) != 1 && len(args) != 3 && len(args) != 5) || !filepath.IsAbs(args[0]) {
		return errors.New("usage: iceflow-local-seed /absolute/new/seed [items.csv items.schema [orders.csv orders.schema]] (absolute paths)")
	}
	var inputs [2][]byte
	for i := 1; i < len(args); i += 2 {
		if args[i] == "" || args[i+1] == "" {
			return errors.New("custom import requires both CSV and schema")
		}
		inputs[i/2], err = localseed.Input(ctx, args[i], args[i+1])
		if err != nil {
			return err
		}
	}
	dir := args[0]
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := os.Mkdir(dir, 0700); err != nil {
		return err
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, root.Close()) }()
	if err := root.Mkdir("objects", 0700); err != nil {
		return err
	}
	build := func(name string, input []byte) (catalog.LocalSeedTable, error) {
		id, locations, err := writeTable(ctx, root, name, input)
		if err != nil {
			return catalog.LocalSeedTable{}, err
		}
		t := catalog.LocalSeedTable{ID: id}
		for _, location := range locations {
			ref, err := metadataRef(root, name, location)
			if err != nil {
				return catalog.LocalSeedTable{}, err
			}
			t.Metadata = append(t.Metadata, ref)
		}
		return t, nil
	}
	items, err := build("items", inputs[0])
	if err != nil {
		return err
	}
	var files map[string][]byte
	if len(args) == 5 {
		orders, buildErr := build("orders", inputs[1])
		if buildErr != nil {
			return buildErr
		}
		files, err = catalog.LocalSeedPair(ctx, items, orders)
	} else {
		files, err = catalog.LocalSeedCatalog(ctx, items.ID, items.Metadata)
	}
	if err != nil {
		return err
	}
	const pointer = "objects/iceflow/catalog/current.pb"
	for name, data := range files {
		if name == pointer {
			continue
		}
		if err := write(root, name, data); err != nil {
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// The seed root is exclusively ours. Never expose even a partial pointer after a short write or failed close.
	const pending = pointer + ".pending"
	if err := write(root, pending, files[pointer]); err != nil {
		return err
	}
	return root.Rename(pending, pointer)
}

// metadataRef hashes an exact bounded regular file written by the fixture writer, without opening its URI.
func metadataRef(root *os.Root, table, location string) (model.ObjectRef, error) {
	const prefix = "az://warehouse/"
	name, ok := strings.CutPrefix(location, prefix)
	if !ok || !strings.HasPrefix(name, "iceflow/tables/sales/"+table+"/") || !filepath.IsLocal(name) || filepath.Clean(name) != name {
		return model.ObjectRef{}, errors.New("unexpected fixture metadata location")
	}
	path := filepath.Join("objects", name)
	st, err := root.Lstat(path)
	if err != nil {
		return model.ObjectRef{}, err
	}
	if !st.Mode().IsRegular() || st.Size() < 1 || st.Size() > 4*sizes.MiB {
		return model.ObjectRef{}, errors.New("invalid local metadata file")
	}
	f, err := root.Open(path)
	if err != nil {
		return model.ObjectRef{}, err
	}
	h := sha256.New()
	n, readErr := io.Copy(h, io.LimitReader(f, st.Size()+1))
	if err := errors.Join(readErr, f.Close()); err != nil {
		return model.ObjectRef{}, err
	}
	if n != st.Size() {
		return model.ObjectRef{}, errors.New("metadata size changed while hashing")
	}
	return model.ObjectRef{Location: location, Size: n, Digest: model.Digest(h.Sum(nil))}, nil
}

// write exclusively creates one private record. A failed publication never replaces an existing file.
func write(root *os.Root, name string, data []byte) error {
	if err := root.MkdirAll(filepath.Dir(name), 0700); err != nil {
		return err
	}
	f, err := root.OpenFile(name, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	_, err = f.Write(data)
	return errors.Join(err, f.Close())
}
