// Command iceflowd serves Iceflow's RPC endpoints. Catalog-only mode serves verified metadata without a writer.
package main

import (
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/init"
)

var build = "blueprint"

// main serves the explicitly selected profile until interrupted, then joins its shutdown.
func main() {
	path := flag.String("config", "", "deployment configuration file")
	root := flag.String("temporary-root", "", "override the disposable local storage root")
	only := flag.Bool("catalog-only", false, "serve signed Azure catalog metadata only; no table files, writes, or maintenance")
	head := flag.Bool("observe-head-commit", false, "with -catalog-only, verify an unacknowledged commit at the exact current pointer")
	flag.Parse()
	if flag.NArg() != 0 {
		fmt.Fprintln(os.Stderr, "iceflowd takes flags only; refusing to ignore positional arguments")
		os.Exit(2)
	}
	if *head && !*only {
		fmt.Fprintln(os.Stderr, "-observe-head-commit requires -catalog-only")
		os.Exit(2)
	}
	initArgs := goinit.Configure(goinit.InitArgs{Meta: goinit.Meta{Service: "iceflow", Build: build}}, *path, *root)
	if *head {
		initArgs = goinit.CatalogHeadObserver(initArgs)
	} else if *only {
		initArgs = goinit.CatalogOnly(initArgs)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	goinit.Service(initArgs)
	defer goinit.Close(initArgs)

	if err := goinit.Serve(ctx); err != nil && !signalCancellation(ctx, err) {
		panic(err)
	}
}

// signalCancellation recognizes Serve's request cancellation after the signal context ends. A bind, serving or
// cleanup fault containing the same sentinel is still a failure, even if a signal arrived concurrently.
func signalCancellation(ctx context.Context, err error) bool {
	e, ok := err.(errors.Error)
	return ctx.Err() == context.Canceled && ok && e.Category == errors.CatRequest &&
		e.Type == errors.TypeCanceled && e.Msg == context.Canceled
}
