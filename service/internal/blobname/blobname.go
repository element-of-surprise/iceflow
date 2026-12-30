// Package blobname validates the Azure Blob account URL, container and names that service/config loads and
// service/blob addresses, so both accept exactly the same configured scope, and escapes a blob name canonically for
// the az:// locations that service/blob addresses and service/catalog persists.
package blobname

import (
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/element-of-surprise/iceflow/service/errors"
)

const (
	// MaxRunes is the most characters (Unicode code points) of a blob name, Azure's limit for accounts without a
	// hierarchical namespace.
	MaxRunes = 1024
	// MaxSegments is the most slash-separated segments of a blob name, Azure's limit for accounts without a
	// hierarchical namespace.
	MaxSegments = 254
)

var containerText = regexp.MustCompile(`^[a-z0-9]+(-[a-z0-9]+)*$`)

// AccountURL returns an error unless raw is an https URL with a host and without user information, a path other
// than /, a query (such as a SAS) or a fragment. An explicit port must be between 1 and 65535.
// Plain http is refused because every request carries a bearer token. Errors never repeat raw, which may hold a credential.
func AccountURL(raw string) error {
	u, err := url.Parse(raw)
	switch {
	case err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.Opaque != "":
		return errors.New("is not an https URL with a host and no user information")
	case strings.ContainsAny(raw, "?#") || (u.Path != "" && u.Path != "/"):
		return errors.New("has a path, query or fragment")
	}
	if port := u.Port(); port != "" || strings.HasSuffix(u.Host, ":") {
		n, err := strconv.ParseUint(port, 10, 16)
		if err != nil || n == 0 {
			return errors.New("has a port outside 1 through 65535")
		}
	}
	return nil
}

// Container returns an error unless name is an ordinary Azure container name (3 to 63 lowercase letters, digits
// and single interior hyphens) or the reserved $root or $web. Whether the account permits a reserved container is
// checked by Azure.
func Container(name string) error {
	if name == "$root" || name == "$web" || len(name) >= 3 && len(name) <= 63 && containerText.MatchString(name) {
		return nil
	}
	return errors.New("is not an Azure container name")
}

// Name returns an error unless name is a blob name that is addressed exactly: valid UTF-8 of at most MaxRunes
// characters and MaxSegments segments, without a leading or trailing slash, backslash or control character, and
// without a segment ending with a dot (including . and ..), which HTTP stacks or the service may rewrite. Internal
// empty segments are allowed. Names too large to encode MaxRunes UTF-8 characters are refused before scanning.
func Name(name string) error {
	switch {
	case len(name) > MaxRunes*utf8.UTFMax:
		return errors.New("is longer than 1024 characters")
	case name == "" || !utf8.ValidString(name):
		return errors.New("is empty or not valid UTF-8")
	case strings.HasPrefix(name, "/") || strings.HasSuffix(name, "/"):
		return errors.New("has a leading or trailing slash")
	case strings.ContainsRune(name, '\\') || strings.ContainsFunc(name, unicode.IsControl):
		return errors.New("contains a backslash or control character")
	case utf8.RuneCountInString(name) > MaxRunes:
		return errors.New("is longer than 1024 characters")
	}
	if strings.Count(name, "/") >= MaxSegments {
		return errors.New("has more than 254 segments")
	}
	if strings.HasSuffix(name, ".") || strings.Contains(name, "./") {
		return errors.New("has a segment ending with a dot")
	}
	return nil
}

// IsSegment reports whether name can be addressed literally as one nonempty blob-name component.
// It refuses inputs too large to encode MaxRunes UTF-8 characters before scanning them. The caller must still
// check the length of any composed path against its configured scope.
func IsSegment(name string) bool {
	return len(name) <= MaxRunes*utf8.UTFMax && !strings.Contains(name, "/") && Name(name) == nil
}

// IsTransactionPrefix reports whether prefix is one through 64 lowercase hexadecimal digits, as required
// for traversal of transaction-partitioned table outputs and result payloads.
func IsTransactionPrefix(prefix string) bool {
	return len(prefix) >= 1 && len(prefix) <= 64 && strings.Trim(prefix, "0123456789abcdef") == ""
}

// Prefix returns an error unless prefix is empty, for the whole container, or a configured blob-name prefix that
// still leaves room for a blob beneath it. Every blob name in the scope is prefix, a slash and at least one
// character, so beyond the rules of Name the prefix has at most MaxRunes-2 characters and MaxSegments-1 segments.
func Prefix(prefix string) error {
	if prefix == "" {
		return nil
	}
	if err := Name(prefix); err != nil {
		return err
	}
	switch {
	case utf8.RuneCountInString(prefix) > MaxRunes-2:
		return errors.New("is longer than 1022 characters, leaving no room for a blob name beneath it")
	case strings.Count(prefix, "/") >= MaxSegments-1:
		return errors.New("has more than 253 segments, leaving no room for a blob name beneath it")
	}
	return nil
}

// DecodeName returns the full decoded name for a raw relative input or a canonical az:// location in container.
// base is an already validated scope prefix including its boundary slash, or empty. The caller must still check
// scope membership and the syntax appropriate to an object or listing. Excess wire and decoded lengths fail before unescaping;
// canonical spelling is compared against the original path without constructing a second escaped name.
func DecodeName(container, base, input string) (string, error) {
	const maxBytes = MaxRunes * utf8.UTFMax
	rest, absolute := strings.CutPrefix(input, "az://")
	if !absolute {
		if len(input) > maxBytes-len(base) {
			return "", errors.New("blob name exceeds the UTF-8 byte limit")
		}
		return base + input, nil
	}
	escaped, ok := strings.CutPrefix(rest, container+"/")
	if !ok {
		return "", errors.New("location is outside the configured container")
	}
	if len(escaped) > 3*maxBytes {
		return "", errors.New("escaped blob name exceeds the byte limit")
	}
	// In a valid path each '%' introduces one three-byte escape for one decoded byte. Invalid paths that fit
	// this size check are still rejected by PathUnescape.
	if len(escaped) > maxBytes && len(escaped)-2*strings.Count(escaped, "%") > maxBytes {
		return "", errors.New("location is not a canonical az:// blob name")
	}
	name, err := url.PathUnescape(escaped)
	if err != nil || !canonicalEscape(name, escaped) {
		return "", errors.New("location is not a canonical az:// blob name")
	}
	return name, nil
}

// ListPrefix resolves a raw relative or canonical listing prefix to its full decoded name within base.
// Empty selects the whole scope. Unlike an object name, the final segment may be empty or partial.
func ListPrefix(container, base, input string) (string, error) {
	name, err := DecodeName(container, base, input)
	if err != nil {
		return "", err
	}
	rel, ok := strings.CutPrefix(name, base)
	switch {
	case !ok:
		return "", errors.New("prefix is outside the configured container and prefix")
	case strings.HasPrefix(rel, "/") || !utf8.ValidString(name) || utf8.RuneCountInString(name) > MaxRunes:
		return "", errors.New("prefix is not a valid blob-name prefix")
	case strings.ContainsRune(name, '\\') || strings.ContainsFunc(name, unicode.IsControl):
		return "", errors.New("prefix contains a backslash or control character")
	}
	return name, nil
}

// hexDigits is the uppercase alphabet used for canonical percent escapes.
const hexDigits = "0123456789ABCDEF"

// unreserved reports whether a byte may appear literally inside a segment other than "." or "..".
func unreserved(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-' || c == '.' || c == '_' || c == '~'
}

// canonicalEscape checks that escaped is exactly the canonical spelling of its already unescaped name.
func canonicalEscape(name, escaped string) bool {
	first := true
	for segment := range strings.SplitSeq(name, "/") {
		if !first {
			var ok bool
			if escaped, ok = strings.CutPrefix(escaped, "/"); !ok {
				return false
			}
		}
		first = false
		dots := segment == "." || segment == ".."
		for i := range len(segment) {
			c := segment[i]
			if !dots && unreserved(c) {
				if len(escaped) == 0 || escaped[0] != c {
					return false
				}
				escaped = escaped[1:]
				continue
			}
			if len(escaped) < 3 || escaped[0] != '%' || escaped[1] != hexDigits[c>>4] || escaped[2] != hexDigits[c&15] {
				return false
			}
			escaped = escaped[3:]
		}
	}
	return len(escaped) == 0
}

// Escape returns the canonical escaped form of a blob name in an az:// location: every byte other than an unreserved
// character or a structural slash is percent-encoded once with uppercase hex, and a complete . or .. segment is
// encoded too. Already canonical raw names need no copy. A location is canonical when unescaping its name and
// escaping it again reproduces it exactly.
func Escape(name string) string {
	var b strings.Builder
	start, unchanged := 0, 0
	for segment := range strings.SplitSeq(name, "/") {
		dots := segment == "." || segment == ".."
		for i := range len(segment) {
			c := segment[i]
			if !dots && unreserved(c) {
				continue
			}
			if unchanged == 0 {
				end := i + 1
				for end < len(segment) && (dots || !unreserved(segment[end])) {
					end++
				}
				b.Grow(len(name) + 2*(end-i))
			}
			pos := start + i
			if pos > unchanged {
				b.WriteString(name[unchanged:pos])
			}
			b.WriteByte('%')
			b.WriteByte(hexDigits[c>>4])
			b.WriteByte(hexDigits[c&15])
			unchanged = pos + 1
		}
		start += len(segment) + 1
	}
	if unchanged == 0 {
		return name
	}
	b.WriteString(name[unchanged:])
	return b.String()
}
