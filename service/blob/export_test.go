package blob

import (
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"

	"github.com/element-of-surprise/iceflow/service/context"
)

// NewAt is New with a clock, so tests can control request timing, token expiry and lease expiry.
func NewAt(ctx context.Context, args NewArgs, now func() time.Time, options ...Option) (*Azure, error) {
	return newAzure(ctx, args, now, options...)
}

// SDKCredential is the TokenSource New builds around an Azure SDK credential, so tests can check how it reports the
// credential's failures.
func SDKCredential(cred azcore.TokenCredential) TokenSource {
	return credential{cred: cred}
}
