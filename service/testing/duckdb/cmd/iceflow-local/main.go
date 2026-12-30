//go:build iceflow_local_demo

// Command iceflow-local runs the disposable local read frontend on loopback. It requires a separately prepared
// signed fixture and a new private session directory. It has no cloud, mutation, publication or recovery mode.
package main

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/pem"
	"flag"
	"fmt"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/element-of-surprise/iceflow/internal/input"
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/authorize"
	"github.com/element-of-surprise/iceflow/service/cache"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/catalog/signature"
	"github.com/element-of-surprise/iceflow/service/config"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query/compile"
	"github.com/element-of-surprise/iceflow/service/tableio"
	"github.com/element-of-surprise/iceflow/service/testing/duckdb/internal/localdb"
	"github.com/element-of-surprise/iceflow/service/transport"
	"github.com/gostdlib/base/concurrency/sync"
	"github.com/gostdlib/base/values/immutable"
	"github.com/gostdlib/base/values/sizes"
	"google.golang.org/protobuf/proto"
)

// main optionally enables bounded joins and row-local windowed streams. A positive lifetime requests normal shutdown on an
// in-process timer independent of the launcher. By default only a signal or server failure ends the run.
func main() {
	windowed := flag.Bool("windowed-stream", false, "project row-local expressions in bounded windows instead of materializing stream results")
	joined := flag.Bool("joined-reads", false, "allow bounded durable queries over two local fixture tables")
	lifetime := flag.Duration("lifetime", 0, "request normal shutdown after this duration (zero disables the timer)")
	flag.Usage = func() {
		fmt.Fprintln(os.Stderr, "usage: iceflow-local [flags] ABSOLUTE-SEED-DIRECTORY NEW-ABSOLUTE-SESSION-DIRECTORY")
		flag.PrintDefaults()
	}
	flag.Parse()
	if flag.NArg() != 2 || *lifetime < 0 || !filepath.IsAbs(flag.Arg(0)) || !filepath.IsAbs(flag.Arg(1)) {
		flag.Usage()
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	var timer *time.Timer
	if *lifetime > 0 {
		timer = time.AfterFunc(*lifetime, stop)
	}
	err := run(ctx, flag.Arg(0), flag.Arg(1), *windowed, *joined)
	if timer != nil {
		timer.Stop()
	}
	stop()
	if err != nil {
		fmt.Fprintln(os.Stderr, "iceflow-local:", err)
		os.Exit(1)
	}
}

// localAuth verifies one process-specific random token without retaining its plaintext in the authenticator.
type localAuth struct {
	digest [sha256.Size]byte
	reader model.Principal
}

// Authenticate establishes only the seed's synthetic reader, never an Entra or deployment identity.
func (a localAuth) Authenticate(ctx context.Context, c auth.Credential) (model.Principal, error) {
	if err := ctx.Err(); err != nil {
		return model.Principal{}, err
	}
	sum := sha256.Sum256([]byte(c.Token))
	if c.Scheme != "Bearer" || subtle.ConstantTimeCompare(sum[:], a.digest[:]) != 1 {
		return model.Principal{}, errors.ErrUnauthenticated(ctx, errors.New("invalid local read credential"))
	}
	return a.reader, nil
}

// declaration loads one small regular protobuf file from the operator-owned, immutable-for-startup seed.
// It checks cancellation before inspecting the entry and between reads; neither interrupts a blocked filesystem call.
// Checking the entry before opening also avoids blocking on a fixture accidentally containing a FIFO.
func declaration(ctx context.Context, root *os.Root, name string, m proto.Message) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	st, err := root.Lstat(name)
	if err != nil {
		return err
	}
	if !st.Mode().IsRegular() || st.Size() <= 0 || st.Size() > 4*sizes.KiB {
		return fmt.Errorf("expected a small regular local fixture declaration: %s", name)
	}
	f, err := root.Open(name)
	if err != nil {
		return err
	}
	data, readErr := input.ReadLimited(ctx, f, 4*sizes.KiB+1)
	if err := errors.Join(readErr, f.Close(), ctx.Err()); err != nil {
		return err
	}
	if int64(len(data)) != st.Size() {
		return errors.New("local fixture declaration size changed during startup")
	}
	if err := proto.Unmarshal(data, m); err != nil {
		return err
	}
	if len(m.ProtoReflect().GetUnknown()) > 0 {
		return errors.New("unknown fields in local fixture declaration")
	}
	return nil
}

// run constructs resources from the private seed and releases them after transport joins. Windowed selects only
// the nonresumable stream mode; joined enables bounded durable joins. Neither changes the accepted local principal.
// An already canceled startup does not open the seed or inspect the session directory.
func run(ctx context.Context, seed, session string, windowed, joined bool) (err error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	clean := context.WithoutCancel(ctx)
	root, err := os.OpenRoot(seed)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, root.Close()) }()
	if err := separateSession(root, session); err != nil {
		return err
	}
	var identity pb.Principal
	var scope storage.Scope
	if err := declaration(ctx, root, "reader.pb", &identity); err != nil {
		return err
	}
	if err := declaration(ctx, root, "scope.pb", &scope); err != nil {
		return err
	}
	reader := model.Principal{Provider: identity.Provider, TenantID: identity.TenantId, SubjectID: identity.SubjectId}
	ns := catalog.Scope{Account: scope.Account, Container: scope.Container, Prefix: scope.Prefix}
	if reader.Provider != "local-demo" {
		return errors.New("reader.pb does not declare a local-demo reader")
	}
	if err := reader.Validate(ctx); err != nil {
		return errors.New("invalid reader.pb principal")
	}
	if ns != (catalog.Scope{Account: "iceflowtest", Container: "warehouse", Prefix: "iceflow"}) {
		return errors.New("scope.pb does not name the fixed local fixture namespace")
	}
	cfg := config.Config{TrustRoots: immutable.NewSlice([]string{filepath.Join(seed, "catalog-public.pem")})}
	keys, err := config.LoadSignatures(ctx, cfg.Immutable())
	if err != nil {
		return err
	}
	sig, err := signature.New(ctx, keys)
	if err != nil {
		return err
	}
	warehouse, err := catalog.NewLocalReads(ctx, root)
	if err != nil {
		return err
	}
	objects := warehouse.Objects()
	closure, err := tableio.NewClosureResolver(ctx, objects, ns, tableio.WithClosureBudget(64, 4*sizes.MiB))
	if err != nil {
		return err
	}
	var random [32]byte
	rand.Read(random[:])
	token := hex.EncodeToString(random[:])
	access, err := authorize.NewAccess(ctx, authorize.AccessArgs{Authenticator: localAuth{digest: sha256.Sum256([]byte(token)), reader: reader}})
	if err != nil {
		return err
	}
	store, err := warehouse.Open(ctx, sig, access, closure)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, store.Close(clean)) }()
	c, err := cache.New(ctx, cache.Args{Store: objects, MemoryBytes: 4 * sizes.MiB, Entries: 64, Handles: 4, Flights: 2, Waiters: 3, FetchTimeout: 10 * time.Second})
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, c.Close(clean)) }()
	tables, err := tableio.New(ctx, tableio.NewArgs{Store: objects, Cache: c, UploadLimit: 1})
	if err != nil {
		return err
	}
	db, err := localdb.Open(ctx)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, db.Close()) }()
	app, err := service.NewProjectionFrontend(ctx, service.ProjectionFrontendArgs{Store: store, Database: db, Tables: tables,
		FlatReads: true, JoinedReads: joined, StreamRows: 64, WindowedStream: windowed,
		Limits: compile.Limits{Depth: 16, Nodes: 128}, Concurrent: 1, Lifetime: time.Minute, Cleanup: 5 * time.Second,
		RequestBytes: sizes.MiB, Bytes: 64 * sizes.KiB})
	if err != nil {
		return err
	}
	return serve(ctx, app, session, token)
}

// separateSession refuses to create discovery files anywhere inside the seed. The trusted, stable session parent
// may itself be reached through a symlink or case alias; compare directory identities rather than path prefixes.
func separateSession(seed *os.Root, session string) error {
	if !filepath.IsAbs(session) || filepath.Clean(session) != session {
		return errors.New("session must be a clean absolute path")
	}
	info, err := seed.Stat(".")
	if err != nil {
		return err
	}
	dir, err := filepath.EvalSymlinks(filepath.Dir(session))
	if err != nil {
		return err
	}
	for {
		parent, err := os.Stat(dir)
		if err != nil {
			return err
		}
		if os.SameFile(info, parent) {
			return errors.New("local session must be outside the seed directory")
		}
		up := filepath.Dir(dir)
		if up == dir {
			return nil
		}
		dir = up
	}
}

// serve creates a fresh local TLS identity, binds both endpoints on loopback only and announces only the public
// address. The session directory is never adopted or replaced; it belongs solely to this run.
func serve(ctx context.Context, app *service.Application, session, token string) (err error) {
	clean := context.WithoutCancel(ctx)
	shutdown := sync.OnceValue(func() error { return app.Shutdown(clean) })
	defer func() { err = errors.Join(err, shutdown()) }()
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return err
	}
	now := time.Now()
	cert := &x509.Certificate{NotBefore: now.Add(-time.Minute), NotAfter: now.Add(24 * time.Hour), IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)},
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}
	der, err := x509.CreateCertificate(rand.Reader, cert, cert, pub, key)
	if err != nil {
		return err
	}
	tlsCfg := &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}}}
	s, err := transport.New(ctx, transport.NewArgs{PublicEndpoint: "127.0.0.1:0", AdminEndpoint: "127.0.0.1:0", TLS: tlsCfg,
		Application: app, Authenticator: app.Authenticator()})
	if err != nil {
		return err
	}
	if err := os.Mkdir(session, 0700); err != nil {
		return err
	}
	defer func() { err = errors.Join(err, os.Remove(session)) }()
	root, err := os.OpenRoot(session)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, root.Close()) }()
	g := context.Pool(ctx).Default().Group()
	var serving error
	g.Go(clean, func(context.Context) error { serving = s.Serve(ctx); return nil })
	join := sync.OnceValue(func() error { return g.Wait(clean) })
	defer func() {
		stopErr := s.StopAdmission(clean)
		shutdown()
		closeErr := s.Close(clean)
		joined := join()
		if ctx.Err() != nil && errors.Details(serving).GetKind() == pb.ErrorKind_ERROR_KIND_CANCELED && errors.Is(serving, ctx.Err()) {
			serving = nil
		}
		err = errors.Join(err, stopErr, closeErr, joined, serving)
	}()
	address, err := s.PublicAddress(ctx)
	if err != nil {
		return err
	}
	for _, f := range []struct {
		name string
		data []byte
	}{
		{"ca.pem", pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})}, {"token", []byte(token + "\n")}, {"endpoint.pending", []byte(address + "\n")},
	} {
		file, openErr := root.OpenFile(f.name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
		if openErr != nil {
			return openErr
		}
		owned := f.name
		defer func() { err = errors.Join(err, root.Remove(owned)) }()
		_, writeErr := file.Write(f.data)
		if err := errors.Join(writeErr, file.Close()); err != nil {
			return err
		}
		if owned == "endpoint.pending" {
			if err := root.Rename(owned, "endpoint"); err != nil {
				return err
			}
			owned = "endpoint"
		}
	}
	if _, err := fmt.Printf("Local Iceflow read endpoint %s; client files: %s\n", address, session); err != nil {
		return err
	}
	return join()
}
