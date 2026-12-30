//go:build iceflow_local_seed && iceflow_iceberg_interop

package catalog_test

import (
	"crypto/x509"
	"encoding/pem"
	"os"
	"path/filepath"
	"testing"
	"time"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/internal/localseed"
	"google.golang.org/protobuf/proto"
)

// TestLocalSeed creates an offline example for a standalone local reader. Its output is a new private directory
// under a trusted parent. It never accepts a Blob client or exports a signing key, token or deployment identity.
// Without an explicit destination it exercises the same generator in a temporary directory.
func TestLocalSeed(t *testing.T) {
	t.Parallel()
	dir := os.Getenv("ICEFLOW_LOCAL_SEED")
	if dir == "" {
		dir = filepath.Join(t.TempDir(), "seed")
	}
	if !filepath.IsAbs(dir) {
		t.Fatal("ICEFLOW_LOCAL_SEED must name a new absolute directory under a trusted parent")
	}
	input, err := localseed.Input(t.Context(), os.Getenv("ICEFLOW_LOCAL_CSV"), os.Getenv("ICEFLOW_LOCAL_SCHEMA"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := root.Close(); err != nil {
			t.Error(err)
		}
	}()
	write := func(name string, data []byte) {
		t.Helper()
		if err := root.MkdirAll(filepath.Dir(name), 0700); err != nil {
			t.Fatal(err)
		}
		file, err := root.OpenFile(name, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
		if err != nil {
			t.Fatal(err)
		}
		_, err = file.Write(data)
		closeErr := file.Close()
		if err != nil || closeErr != nil {
			t.Fatalf("write %s: %v; close: %v", name, err, closeErr)
		}
	}
	e, public, _ := signedMetadataEnv(t, ggOptions{epoch: time.Now().UTC()})
	if err := root.Mkdir("objects", 0700); err != nil {
		t.Fatal(err)
	}
	old, head := writeFlatRoots(t, e, input == nil, filepath.Join(dir, "objects"), input)
	e.snaps, e.ids = []genesisObject{e.graph.Snapshot}, []string{e.graph.SnapshotID}
	principal := newTestPrincipal()
	principal.Provider = "local-demo"
	var pointer genesisObject
	bindings := []testBinding{head}
	if old.Metadata != head.Metadata {
		bindings = []testBinding{old, head}
	}
	for _, binding := range bindings {
		table := ggTable(e, binding)
		table.Acl = []*pb.Grant{{Principal: testPBPrincipal(principal), Permission: pb.TablePermission_TABLE_PERMISSION_READ}}
		pointer = e.publish(e.fb.clock.Now(), table)
	}
	for _, obj := range e.graph.Objects {
		if obj.Rel != pointer.Rel {
			write(filepath.Join("objects", e.scope.Prefix, obj.Rel), obj.Raw)
		}
	}
	for _, snap := range e.snaps[1:] {
		write(filepath.Join("objects", e.scope.Prefix, snap.Rel), snap.Raw)
	}
	for name, m := range map[string]proto.Message{"scope.pb": e.genesis.Scope, "reader.pb": testPBPrincipal(principal)} {
		data, err := proto.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		write(name, data)
	}
	der, err := x509.MarshalPKIXPublicKey(public)
	if err != nil {
		t.Fatal(err)
	}
	write("catalog-public.pem", pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: der}))
	// Publish the local pointer last; a failed preparation must not announce a complete catalog.
	write(filepath.Join("objects", e.scope.Prefix, pointer.Rel), pointer.Raw)
}
