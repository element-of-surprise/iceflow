package blobname

import (
	"net/url"
	"strings"
	"testing"
	"unicode/utf8"
)

// TestDecodeEscapes compares absolute decoding with unescape-and-reescape canonicality on pairs of path fragments.
func TestDecodeEscapes(t *testing.T) {
	t.Parallel()
	fragments := []string{"", "/", ".", "..", "%2E", "%2e", "a", "%61", "%2F", "%20", "%25", "%", "+", "%FF", "~"}
	for _, left := range fragments {
		for _, right := range fragments {
			path := left + right
			raw, err := url.PathUnescape(path)
			wantErr := err != nil || Escape(raw) != path
			got, err := DecodeName("c", "", "az://c/"+path)
			if (err != nil) != wantErr || !wantErr && got != raw || wantErr && got != "" {
				t.Errorf("DecodeName(%q) = %q, %v; raw %q, wantErr %t", path, got, err, raw, wantErr)
			}
		}
	}
}

// referenceEscape encodes each segment with the standard library, preserving separators and escaping whole dot segments.
func referenceEscape(raw string) string {
	segments := strings.Split(raw, "/")
	for i, s := range segments {
		switch s {
		case ".", "..":
			segments[i] = strings.Repeat("%2E", len(s))
		default:
			segments[i] = strings.ReplaceAll(url.QueryEscape(s), "+", "%20")
		}
	}
	return strings.Join(segments, "/")
}

// FuzzDecodeWire compares arbitrary absolute path spellings, not just encoder output, to decode-and-reencode.
// One selector byte supplies an optional boundary prefix so mutations need not retain thousands of literal bytes.
// Its oracle checks the size of the decoded bytes rather than estimating it from the wire spelling.
func FuzzDecodeWire(f *testing.F) {
	const limit = MaxRunes * utf8.UTFMax
	prefixes := [...]string{"", strings.Repeat("a", limit-1), strings.Repeat("%FF", limit-1)}
	for _, path := range []string{"", "a/%2E//%2E%2E/%25", "a/%2F/b", "a%2fb", "%2E.", "%61", "+", "%"} {
		f.Add("\x00" + path)
	}
	for _, input := range []string{"\x01%25", "\x01a%25", "\x02%FF", "\x02%FFa", "\x02%F%"} {
		f.Add(input)
	}
	f.Fuzz(func(t *testing.T, input string) {
		if len(input) == 0 || len(input)-1 > 3*limit+1 {
			return
		}
		path := prefixes[int(input[0])%len(prefixes)] + input[1:]
		raw, err := url.PathUnescape(path)
		valid := err == nil && len(raw) <= limit && referenceEscape(raw) == path
		got, err := DecodeName("warehouse", "", "az://warehouse/"+path)
		if (err == nil) != valid || valid && got != raw || !valid && got != "" {
			t.Fatalf("wire %q: got %q, %v; decoded %q, canonical within bound %t", path, got, err, raw, valid)
		}
	})
}

// FuzzEscapeRoundTrip checks opaque path bytes against a segment-wise standard-library encoder, then decodes
// the canonical location. This checks byte spelling and the decoder's byte ceiling, not whether Name permits it.
func FuzzEscapeRoundTrip(f *testing.F) {
	for _, raw := range []string{"", "a/.././%2F//", "/a+b &=:/", "caf\u00e9/\x00\xff", strings.Repeat("\U0001F600", MaxRunes),
		strings.Repeat("a", MaxRunes*utf8.UTFMax-1) + "%", strings.Repeat("a", MaxRunes*utf8.UTFMax) + "%",
		strings.Repeat("a", MaxRunes*utf8.UTFMax+1)} {
		f.Add(raw)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		if len(raw) > MaxRunes*utf8.UTFMax+1 {
			return
		}
		want := referenceEscape(raw)
		if got := Escape(raw); got != want {
			t.Fatalf("Escape(%q) = %q, want %q", raw, got, want)
		}
		got, err := DecodeName("warehouse", "", "az://warehouse/"+want)
		if len(raw) > MaxRunes*utf8.UTFMax {
			if err == nil || got != "" {
				t.Fatalf("oversized decoded name returned %d bytes, err %v", len(got), err)
			}
		} else if err != nil || got != raw {
			t.Fatalf("canonical round trip for %q returned %q, %v", raw, got, err)
		}
	})
}

// BenchmarkDecodeName measures absolute location decoding with one long escaped UTF-8 name.
func BenchmarkDecodeName(b *testing.B) {
	location := "az://c/" + Escape("tables/"+strings.Repeat("\u00e9", 900)+"/v1.json")
	b.ReportAllocs()
	for b.Loop() {
		if _, err := DecodeName("c", "", location); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkOversizedDecode measures rejecting an escaped path below the wire ceiling but above the decoded ceiling.
func BenchmarkOversizedDecode(b *testing.B) {
	location := "az://c/" + strings.Repeat("a", MaxRunes*utf8.UTFMax) + "%25"
	b.ReportAllocs()
	for b.Loop() {
		if got, err := DecodeName("c", "", location); got != "" || err == nil {
			b.Fatal("accepted oversized decoded bytes")
		}
	}
}

// TestNameSegments checks that internal empty components count toward the segment bound and dots may be interior.
func TestNameSegments(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name, input string
		wantErr     bool
	}{
		{"Success: 254 segments including empty ones", "a" + strings.Repeat("/", 253) + "b", false},
		{"Error: 255 segments including empty ones", "a" + strings.Repeat("/", 254) + "b", true},
		{"Success: dots inside components", "a.x//.b/x..y", false},
		{"Error: dot ends an interior component", "a.x.//b", true},
		{"Error: dot ends the last component", "a//b.", true},
	}
	for _, test := range tests {
		if err := Name(test.input); (err != nil) != test.wantErr {
			t.Errorf("%s: %v", test.name, err)
		}
	}
}

// TestEscape checks byte identity around encoded segments, including empty segments and literal percent sequences.
func TestEscape(t *testing.T) {
	t.Parallel()
	tests := []struct{ name, input, want string }{
		{"Success: unchanged ASCII path", "tables/ns/name/metadata/v1.json", "tables/ns/name/metadata/v1.json"},
		{"Success: only whole dot segments are special", ".//../.../.a/b./.", "%2E//%2E%2E/.../.a/b./%2E"},
		{"Success: literal escape and plus are bytes", "/%2E/+ /", "/%252E/%2B%20/"},
		{"Success: UTF-8 bytes between unchanged runs", "a/caf\u00e9/data", "a/caf%C3%A9/data"},
		{"Success: opaque bytes are not rune-replaced", "a\xff/\x00", "a%FF/%00"},
	}
	for _, test := range tests {
		if got := Escape(test.input); got != test.want {
			t.Errorf("%s: got %q, want %q", test.name, got, test.want)
		}
	}
}

// BenchmarkEscape measures canonical location construction for typical metadata and escaped user names.
func BenchmarkEscape(b *testing.B) {
	for _, test := range []struct{ label, name string }{
		{"ascii", "tables/iceflow/orders/metadata/v1.metadata.json"},
		{"mixed", "tables/caf\u00e9/a b/metadata/v1.metadata.json"},
		{"unicode", "tables/" + strings.Repeat("\u00e9", 900) + "/metadata/v1.metadata.json"},
	} {
		b.Run(test.label, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				Escape(test.name)
			}
		})
	}
}
