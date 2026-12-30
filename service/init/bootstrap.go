package goinit

import (
	"time"

	"github.com/element-of-surprise/iceflow/service"
	"github.com/element-of-surprise/iceflow/service/config"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/transport"
)

type deploymentKey struct{}

// profileKey records an explicit reader selection independently of other selections.
type profileKey struct{ mode catalogReaderMode }

// catalogReaderMode selects a GET-only profile; an absent selection leaves the full composition unchanged.
type catalogReaderMode uint8

const (
	terminalReader catalogReaderMode = iota + 1
	headReader
)

type deployment struct {
	path string
	root string
}

// Written during ordered initialization, then read-only for the process lifetime.
var application *service.Application
var server *transport.Server

func init() {
	RegisterInit(start)
	RegisterClose(stop)
}

// Configure supplies the deployment manifest path and optional temporary-root override to initialization.
func Configure(args InitArgs, path string, root string) InitArgs {
	return WithValue(args, deploymentKey{}, deployment{path: path, root: root})
}

// CatalogOnly selects the GET-only metadata service rather than full database composition. It is never a fallback
// after full startup fails and does not change listener authentication or TLS. Combining it with
// [CatalogHeadObserver] refuses startup rather than silently picking one commit observation policy.
func CatalogOnly(args InitArgs) InitArgs { return WithValue(args, profileKey{terminalReader}, true) }

// CatalogHeadObserver selects the GET-only profile that can verify an unacknowledged, exactly installed commit.
// Like [CatalogOnly], it exposes neither data files nor write operations. The two selectors are mutually exclusive.
func CatalogHeadObserver(args InitArgs) InitArgs {
	return WithValue(args, profileKey{headReader}, true)
}

// readerMode resolves the explicit reader choice before any deployment I/O. Zero means full composition.
func readerMode(args InitArgs) (catalogReaderMode, error) {
	terminal := args.Value(profileKey{terminalReader}) != nil
	head := args.Value(profileKey{headReader}) != nil
	switch {
	case terminal && head:
		return 0, errors.New("catalog reader profiles are mutually exclusive")
	case terminal:
		return terminalReader, nil
	case head:
		return headReader, nil
	}
	return 0, nil
}

// start loads the deployment configuration that [Configure] attached to args, then builds the Application with
// [service.New], loads its TLS material with [config.LoadTLS] and builds the RPC transport with [transport.New], in
// that order, and publishes the Application and transport only once all of them have succeeded. A failure after
// service.New has built the Application returns that failure joined with the error of the Application's Shutdown.
// Full startup still fails closed for missing production providers. With [CatalogOnly], start instead builds the
// limited application with [service.NewCatalogOnly]; [CatalogHeadObserver] opts into [service.NewCatalogHeadObserver].
// The same TLS and transport initialization applies to both.
func start(args InitArgs) error {
	ctx := context.Background()
	mode, err := readerMode(args)
	if err != nil {
		return errors.ErrInvalidArgument(ctx, err)
	}
	deployment, ok := args.Value(deploymentKey{}).(deployment)
	if !ok {
		return errors.ErrInvalidArgument(ctx, errors.New("deployment configuration is required"))
	}
	var options []config.Option
	if deployment.root != "" {
		options = append(options, config.WithTemporaryRoot(deployment.root))
	}
	cfg, err := config.Load(ctx, deployment.path, options...)
	if err != nil {
		return err
	}
	build := service.New
	switch mode {
	case terminalReader:
		build = service.NewCatalogOnly
	case headReader:
		build = service.NewCatalogHeadObserver
	}
	app, err := build(ctx, cfg)
	if err != nil {
		return err
	}
	security, err := config.LoadTLS(ctx, cfg)
	if err != nil {
		return errors.Join(err, app.Shutdown(ctx))
	}
	rpc, err := transport.New(ctx, transport.NewArgs{
		Application: app, Authenticator: app.Authenticator(), PublicEndpoint: cfg.GetPublicEndpoint(),
		AdminEndpoint: cfg.GetAdminEndpoint(), TLS: security,
	})
	if err != nil {
		return errors.Join(err, app.Shutdown(ctx))
	}
	application, server = app, rpc
	return nil
}

// Serve runs the initialized public and admin transport until cancellation, shutdown or a serve failure.
// It returns a precondition error if startup has not published the server.
func Serve(ctx context.Context) error {
	if server == nil {
		return errors.E(ctx, errors.CatInternal, errors.TypePreconditionFailed, errors.New("service is not initialized"))
	}
	return server.Serve(ctx)
}

// stop shuts the service down, waiting at most 25 seconds in all: it closes the transport's admission, then shuts the
// Application down with [service.Application.Shutdown], which refuses calls the transport admitted earlier, cancels
// and joins the Application's work and only then closes its dependencies, and then closes the transport with
// [transport.Server.Close]. It logs every failure, including a Shutdown whose wait expired, as an incomplete
// shutdown. Such a Shutdown's operation continues, owning the dependencies it has not closed yet, and stop neither
// waits for it nor retries it. stop does nothing if start did not publish both.
func stop(args InitArgs) {
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	if server == nil || application == nil {
		return
	}
	admissionErr := server.StopAdmission(ctx)
	applicationErr := application.Shutdown(ctx)
	transportErr := server.Close(ctx)
	if err := errors.Join(admissionErr, applicationErr, transportErr); err != nil {
		context.Log(ctx).Error("service shutdown incomplete", "error", err)
	}
}
