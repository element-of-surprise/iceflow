// Package mutation is the only application entry to typed atomic data mutations.
package mutation

import (
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/engine"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/required"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query/compile"
	"github.com/element-of-surprise/iceflow/service/tableio"
	"github.com/element-of-surprise/iceflow/service/transaction"
)

type NewArgs struct {
	Transactions transaction.NewArgs
	Engine       engine.Factory
	Compiler     *compile.Compiler
	Tables       *tableio.Manager
}

// validate checks the executor's borrowed dependencies; transaction.New checks the coordinator's own arguments.
func (a NewArgs) validate() error {
	if required.Missing(a.Engine) || a.Compiler == nil || a.Tables == nil {
		return errors.New("mutation executor requires an engine factory, compiler and table manager")
	}
	return nil
}

// Service routes bounded mutation requests to its coordinator.
type Service struct {
	transactions *transaction.Coordinator
}

// New constructs the coordinator without opening an engine or starting a write.
func New(ctx context.Context, args NewArgs) (*Service, error) {
	if err := args.validate(); err != nil {
		return nil, errors.ErrInvalidArgument(ctx, err)
	}
	args.Transactions.Executor = &executor{engine: args.Engine, compiler: args.Compiler, tables: args.Tables}
	coordinator, err := transaction.New(ctx, args.Transactions)
	if err != nil {
		return nil, err
	}
	return &Service{transactions: coordinator}, nil
}

// Execute prepares the request under coordinator admission, then submits it with the separate credential for fresh
// replay authentication. Shutdown between preparation and replay refuses dispatch. It does not admit a new write.
func (s *Service) Execute(ctx context.Context, cred auth.Credential, wire *pb.ExecuteTransactionRequest) (model.Receipt, error) {
	request, err := s.transactions.FreezeRequest(ctx, wire)
	if err != nil {
		return model.Receipt{}, err
	}
	return s.transactions.Execute(ctx, cred, request)
}

// Lookup returns the caller's transaction outcome for key. The catalog authenticates the fresh credential itself.
func (s *Service) Lookup(ctx context.Context, credential auth.Credential, key string) (model.Receipt, error) {
	return s.transactions.Lookup(ctx, catalog.LookupArgs{Credential: credential, Key: key})
}

func (s *Service) Coordinator() *transaction.Coordinator { return s.transactions }
func (s *Service) Shutdown(ctx context.Context) error    { return s.transactions.Shutdown(ctx) }

type executor struct {
	engine   engine.Factory
	compiler *compile.Compiler
	tables   *tableio.Manager
}

func (e *executor) Run(ctx context.Context, args transaction.OperationArgs) (transaction.OperationResult, error) {
	panic("not implemented")
}
