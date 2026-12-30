package catalog

import (
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// writerStatusCAS borrows an unleased status replacement's exact target, sole version condition and body.
// It describes the target effect, not a provider receipt, operation identity or proof of dispatch.
type writerStatusCAS struct {
	location string
	match    blob.ETag
	body     []byte
}

// writerContest borrows the observed ADMITTING bytes and the registered writer, the version consumed to enter
// ADMITTING, and two competing conditional replacements. The caller must authenticate both enrollments and
// their operation identities, both predecessor versions and the ADMITTING observation, the installation and the
// failure decision. The inputs must not change during observation.
type writerContest struct {
	admission writerAdmission
	initial   blob.ETag
	admit     writerStatusCAS
	fail      writerStatusCAS
}

// contestBranch selects the one exact replacement to observe. Zero selects neither.
type contestBranch uint8

const (
	contestNEW contestBranch = iota + 1
	contestFailure
)

// observeContest checks that two supplied replacements are this build's NEW and admission failure for the
// same first writer at the same status version. It reads once only after both inputs match. The selected
// bytes at a fresh strong version show the competing request cannot subsequently spend the ADMITTING
// condition, assuming versions are never reused and the target cannot roll back. It does not identify a
// sender, establish actual enrollment, persist a fence, authorize a refund, or bound block staging.
// Neither the opposite branch nor a later terminal confirms the requested branch. Invalid target conditions,
// an unknown branch or a wrong admission failure are InvalidArgument,
// a different NEW is UnsupportedOperation, and malformed stored ADMITTING bytes are CorruptMetadata.
// A failed GET or mismatch follows exactWriterStatus. No version escapes a refusal.
func (s *Store) observeContest(ctx context.Context, c writerContest, branch contestBranch) (blob.ETag, error) {
	if err := s.begin(ctx); err != nil {
		return "", err
	}
	defer s.end()
	var body []byte
	switch branch {
	case contestNEW:
		body = c.admit.body
	case contestFailure:
		body = c.fail.body
	default:
		return "", errors.ErrInvalidArgument(ctx, errors.New("unknown writer contest branch"))
	}
	tx := model.TransactionID(c.admission.intent.GetTransactionId())
	match := c.admit.match
	if !tx.Valid() || !c.initial.Valid() || !match.Valid() || c.initial == match || c.fail.match != match ||
		c.admit.location != s.layout.location(statusName(tx)) || c.fail.location != c.admit.location {
		return "", errors.ErrInvalidArgument(ctx, errors.New("competing status writes require the same transaction target and ADMITTING version"))
	}
	if err := c.admission.check(ctx, c.admit.body); err != nil {
		return "", err
	}
	if err := checkFailureTransition(ctx, tx, c.admission.prior, c.fail.body); err != nil {
		return "", err
	}
	return s.exactWriterStatus(ctx, tx, []blob.ETag{c.initial, match}, body)
}
