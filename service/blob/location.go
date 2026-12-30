package blob

import (
	"fmt"
	"strings"

	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/blobname"
)

const locationScheme = "az://"

// scope is the configured container and blob-name prefix. Every name this client addresses, accepts or lists lies
// within it.
type scope struct {
	container string
	// base is the configured prefix followed by its boundary slash, or empty when the whole container is in scope.
	base string
}

func newScope(container, prefix string) scope {
	if prefix == "" {
		return scope{container: container}
	}
	return scope{container: container, base: prefix + "/"}
}

// resolve maps a blob name relative to the configured prefix, or a canonical az:// location within the scope, to the
// full blob name and its canonical location. A relative name is the decoded name, so it is never unescaped; it may
// not itself begin with az://. An az:// location must already be canonical: resolve never normalizes one.
func (s scope) resolve(location string) (name, canonical string, err error) {
	name, err = s.resolveName(location)
	if err != nil {
		return "", "", err
	}
	if strings.HasPrefix(location, locationScheme) {
		return name, location, nil
	}
	return name, s.locate(name), nil
}

// resolveName returns the validated full name without building a canonical location for callers that need only the name.
func (s scope) resolveName(location string) (string, error) {
	name, err := blobname.DecodeName(s.container, s.base, location)
	if err != nil {
		return "", err
	}
	if err := s.check(name); err != nil {
		return "", err
	}
	return name, nil
}

// check returns an error unless the full blob name lies strictly beneath the configured prefix, with a non-empty
// first segment, and is a name this adapter addresses exactly. Every name this client addresses or lists passes it.
func (s scope) check(name string) error {
	if !strings.HasPrefix(name, s.base) || len(name) == len(s.base) || name[len(s.base)] == '/' {
		return errors.New("location is outside the configured container and prefix")
	}
	if err := blobname.Name(name); err != nil {
		return fmt.Errorf("blob name %w", err)
	}
	return nil
}

// resolvePrefix maps a List prefix to the blob-name prefix sent to Azure. Empty selects the whole scope, including
// its boundary slash; otherwise it is relative to the configured prefix or a canonical az:// location prefix within
// the scope. Its final segment may be partial.
func (s scope) resolvePrefix(prefix string) (string, error) {
	return blobname.ListPrefix(s.container, s.base, prefix)
}

// locate returns the canonical az:// location of a full blob name, escaped by blobname.Escape.
func (s scope) locate(name string) string {
	return locationScheme + s.container + "/" + blobname.Escape(name)
}

// Valid reports whether e has the strong quoted entity-tag syntax accepted by the Blob adapter. It does not
// establish which object or version, if any, produced the tag.
func (e ETag) Valid() bool {
	s := string(e)
	if len(s) < 2 || s[0] != '"' || s[len(s)-1] != '"' {
		return false
	}
	for _, c := range []byte(s[1 : len(s)-1]) {
		if c <= ' ' || c == '"' || c >= 0x7f {
			return false
		}
	}
	return true
}
