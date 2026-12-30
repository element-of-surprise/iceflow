// Package catalogname checks namespace and table name components without normalizing them.
package catalogname

import (
	"unicode"
	"unicode/utf8"
)

// Valid reports whether s is nonempty UTF-8 containing neither a slash nor a Unicode control character.
// A correctly encoded replacement character is ordinary name text, not a decoding failure.
func Valid(s string) bool {
	for i := 0; i < len(s); {
		if c := s[i]; c < utf8.RuneSelf {
			if c < ' ' || c == '/' || c == 0x7f {
				return false
			}
			i++
			continue
		}
		r, width := utf8.DecodeRuneInString(s[i:])
		if width == 1 || unicode.IsControl(r) {
			return false
		}
		i += width
	}
	return s != ""
}
