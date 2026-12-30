package catalog

import (
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/model"
)

// ProbeCanonicalRoot is the layout-relative name of every canonical pool root, relative to the scope prefix.
const ProbeCanonicalRoot = canonicalPoolRoot

// ProbeCanonicalPool constructs a bound pool only through the private canonical constructor. clients must return a
// fresh client of the backend that holds the scope's catalog objects on every call.
func ProbeCanonicalPool(ctx context.Context, clients func() blob.Store, scope Scope, capacity int64) (scopeCells, error) {
	return canonicalPool(ctx, clients, scope, capacity)
}

// ProbeBindCanonical attaches to a canonical pool's domain with a client from the pool's own factory.
var ProbeBindCanonical = (*identityDomain).bindCanonical

// ProbeReadUploadName returns the layout-relative upload declaration name of tx's first read in scope, built by the
// helper whose name the read path writes.
func ProbeReadUploadName(scope Scope, tx model.TransactionID) string {
	return scopeCells{scope: scope}.readName(tx, readUpload)
}

// ProbeCanonicalView returns the view that a canonical pool and its attachments place over store for scope's targets.
func ProbeCanonicalView(store blob.Store, scope Scope) blob.Store {
	return canonicalView{store: store, layout: newLayout(scope)}
}
