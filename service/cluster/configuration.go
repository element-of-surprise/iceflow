package cluster

import (
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/netaddr"
	"github.com/element-of-surprise/iceflow/service/internal/required"
	"github.com/element-of-surprise/iceflow/service/model"
)

// validate checks constructor input without reading trust material, resolving routes or touching the disposable
// root. Local need not be a bootstrap member. Neither the roster nor these lexical checks confer authority.
func (a NewArgs) validate() error {
	if required.Missing(a.Catalog) || required.Missing(a.Store) {
		return errors.New("cluster requires a catalog and Blob store")
	}
	if !configPath(a.TemporaryRoot) || a.RaftBytes <= 0 || a.TemporaryHeadroomBytes <= 0 ||
		a.TemporaryTotalBytes <= a.TemporaryHeadroomBytes || a.RaftBytes > a.TemporaryTotalBytes-a.TemporaryHeadroomBytes {
		return errors.New("cluster requires a disposable root and a Raft ceiling that fits after headroom")
	}
	roots := map[string]bool{}
	for _, root := range a.TrustRoots.All() {
		if !configPath(root) || repeated(roots, root) {
			return errors.New("invalid or duplicate cluster trust root path")
		}
	}
	if err := validCandidate(a.Local); err != nil {
		return fmt.Errorf("local candidate: %w", err)
	}
	if a.Members.Len() == 0 {
		return errors.New("no bootstrap candidates configured")
	}
	nodes, processes, replicas := map[model.NodeID]bool{}, map[string]bool{}, map[uint64]bool{}
	endpoints, raft := map[string]bool{}, map[string]bool{}
	for i, m := range a.Members.All() {
		if err := validCandidate(m); err != nil {
			return fmt.Errorf("bootstrap candidate %d: %w", i, err)
		}
		o := m.Owner
		if repeated(nodes, o.Node) || repeated(processes, o.Incarnation) || repeated(replicas, o.ReplicaID) ||
			repeated(endpoints, o.Endpoint) || repeated(raft, m.RaftEndpoint) {
			return fmt.Errorf("bootstrap candidate %d repeats a node, incarnation, replica or endpoint", i)
		}
	}
	return nil
}

// configPath checks path text without cleaning it or inspecting the filesystem.
func configPath(s string) bool { return s != "" && utf8.ValidString(s) && strings.IndexByte(s, 0) < 0 }

// validCandidate checks a configured candidate, not an observed member. Configuration cannot supply live
// membership state, generation or ownership epoch; endpoints retain their exact configured spellings.
func validCandidate(m Member) error {
	if err := validProcess(m.Owner); err != nil {
		return err
	}
	if m.Weight == 0 || m.State != 0 || !m.Owner.Generation.IsZero() || m.Owner.Epoch != 0 {
		return errors.New("cluster candidate needs positive weight and no membership or ownership state")
	}
	if err := netaddr.Endpoint(m.Owner.Endpoint); err != nil {
		return fmt.Errorf("client endpoint: %w", err)
	}
	return netaddr.Endpoint(m.RaftEndpoint)
}
