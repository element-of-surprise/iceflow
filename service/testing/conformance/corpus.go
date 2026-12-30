package main

import (
	"archive/tar"
	"bufio"
	"bytes"
	"compress/bzip2"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"unicode/utf8"

	"github.com/go-json-experiment/json/jsontext"
	"github.com/gostdlib/base/context"
	"github.com/gostdlib/base/errors"
	"github.com/gostdlib/base/values/sizes"
	pg "github.com/pganalyze/pg_query_go/v6"
)

const (
	upstreamRevision = "3d6a828938a5fa0444275d3d2f67b64ec3199eb7"
	upstreamArchive  = "https://ftp.postgresql.org/pub/source/v18.0/postgresql-18.0.tar.bz2"
	upstreamSHA256   = "0d5b903b1e5fe361bca7aa9507519933773eb34266b1357c4e7780fdee6d6078"
	maxSourceBytes   = 32 * sizes.MiB
)

type sourceFile struct {
	Path   string `json:"path"`
	Suite  string `json:"suite"`
	SHA256 string `json:"sha256"`
	Lines  int    `json:"lines"`
}

type corpusLock struct {
	Version       int          `json:"version"`
	Revision      string       `json:"revision"`
	Archive       string       `json:"archive"`
	ArchiveSHA256 string       `json:"archive_sha256"`
	Files         []sourceFile `json:"files"`
}

type sourceSpan struct {
	Path   string `json:"path"`
	First  int    `json:"first"`
	Last   int    `json:"last"`
	SHA256 string `json:"sha256"`
}

type regressionCase struct {
	ID          string            `json:"id"`
	Features    []string          `json:"features"`
	Sources     []sourceSpan      `json:"sources"`
	Expected    []sourceSpan      `json:"upstream_expected"`
	Adaptation  string            `json:"adaptation"`
	Observe     []string          `json:"observe_tables"`
	ActionCount int               `json:"action_count"`
	Failures    []expectedFailure `json:"failures"`
	Queries     []expectedQuery   `json:"queries"`
}

type expectedFailure struct {
	Action int    `json:"action"`
	Code   string `json:"code"`
	At     string `json:"at"`
}

type expectedQuery struct {
	Action int         `json:"action"`
	Result queryResult `json:"result"`
}

type caseManifest struct {
	Version          int              `json:"version"`
	Regression       []regressionCase `json:"regression"`
	Isolation        []isolationCase  `json:"isolation"`
	RequiredFeatures []string         `json:"required_features"`
	Unsupported      []exclusion      `json:"unsupported"`
}

type exclusion struct {
	Source       sourceSpan `json:"source"`
	Capabilities []string   `json:"capabilities"`
	Reason       string     `json:"reason"`
}

// decodeManifest requires explicit assertion coordinates and result shapes before stamping or executing cases.
// The strict typed pass validates the complete document; the projection distinguishes null and omitted members
// from an explicitly asserted zero ordinal or empty column label. An error returns no partial manifest.
func decodeManifest(data []byte) (caseManifest, error) {
	m, err := decodeJSON[caseManifest](data)
	if err != nil {
		return caseManifest{}, err
	}
	var projection struct {
		Regression []struct {
			Failures []struct {
				Action *int `json:"action"`
			} `json:"failures"`
			Queries []struct {
				Action *int           `json:"action"`
				Result resultPresence `json:"result"`
			} `json:"queries"`
		} `json:"regression"`
	}
	if err := json.Unmarshal(data, &projection); err != nil {
		return caseManifest{}, err
	}
	for i, group := range projection.Regression {
		test := m.Regression[i]
		for j, f := range group.Failures {
			if f.Action == nil {
				return caseManifest{}, fmt.Errorf("%s: failure %d lacks an action ordinal", test.ID, j)
			}
		}
		for j, q := range group.Queries {
			if q.Action == nil {
				return caseManifest{}, fmt.Errorf("%s: query %d lacks an action ordinal", test.ID, j)
			}
			if err := q.Result.check(test.Queries[j].Result); err != nil {
				return caseManifest{}, fmt.Errorf("%s: query %d: %w", test.ID, j, err)
			}
		}
	}
	return m, nil
}

func digest(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func readJSON[T any](name string) (T, error) {
	var value T
	data, err := os.ReadFile(name)
	if err != nil {
		return value, fmt.Errorf("read %s: %w", name, err)
	}
	value, err = decodeJSON[T](data)
	if err != nil {
		return value, fmt.Errorf("decode %s: %w", name, err)
	}
	return value, nil
}

// decodeJSON accepts one typed corpus document. Member names must have the lowercase ASCII spelling of
// their JSON tags; underscores and digits occur in names such as archive_sha256. Values are not folded.
func decodeJSON[T any](data []byte) (T, error) {
	return decodeJSONKeys[T](data, func(name string) bool {
		return name != "" && strings.Trim(name, "abcdefghijklmnopqrstuvwxyz0123456789_") == ""
	})
}

// lowerMember accepts the nonempty lowercase ASCII member names used by adapter responses and history documents.
func lowerMember(name string) bool {
	for _, c := range name {
		if c < 'a' || c > 'z' {
			return false
		}
	}
	return name != ""
}

// decodeJSONKeys checks Unicode, duplicate names and member spelling before encoding/json can replace invalid
// text or fold a name onto a typed field. A top-level null is not a document; nested nulls retain their typed meaning.
// Any failure returns the zero value, not a partially decoded document.
func decodeJSONKeys[T any](data []byte, keyOK func(string) bool) (T, error) {
	var value T
	tokens := jsontext.NewDecoder(bytes.NewReader(data))
	if tokens.PeekKind() == 'n' {
		return value, fmt.Errorf("expected a non-null JSON document")
	}
	if err := checkJSONValue(tokens, 0, keyOK); err != nil {
		return value, err
	}
	if _, err := tokens.ReadToken(); !errors.Is(err, io.EOF) {
		return value, fmt.Errorf("expected one JSON document")
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&value); err != nil {
		var zero T
		return zero, err
	}
	return value, nil
}

// checkJSONValue bounds nesting and applies protocol spelling rules; the token reader checks Unicode and uniqueness.
func checkJSONValue(decoder *jsontext.Decoder, depth int, keyOK func(string) bool) error {
	if depth > 128 {
		return fmt.Errorf("JSON nesting exceeds 128")
	}
	token, err := decoder.ReadToken()
	if err != nil {
		return err
	}
	kind := token.Kind()
	var end jsontext.Kind
	switch kind {
	case '{':
		end = '}'
	case '[':
		end = ']'
	default:
		return nil
	}
	for decoder.PeekKind() != end {
		if kind == '{' {
			key, err := decoder.ReadToken()
			if err != nil {
				return err
			}
			if keyOK != nil && !keyOK(key.String()) {
				return fmt.Errorf("invalid JSON member %q", key.String())
			}
		}
		if err := checkJSONValue(decoder, depth+1, keyOK); err != nil {
			return err
		}
	}
	_, err = decoder.ReadToken()
	return err
}

// writeJSON installs one complete private JSON file in an existing caller-controlled directory. It replaces only
// an absent or regular destination, not a symlink or device. It checks cancellation before encoding and before
// publishing; a rename already in progress cannot be canceled and does not establish crash durability.
func writeJSON(ctx context.Context, name string, value any) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	data, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return fmt.Errorf("encode %s: %w", name, err)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	parent, leaf := filepath.Split(name)
	if leaf == "" {
		return fmt.Errorf("write %s: missing output filename", name)
	}
	if parent == "" {
		parent = "."
	}
	dir, err := os.OpenRoot(parent)
	if err != nil {
		return fmt.Errorf("open output directory for %s: %w", name, err)
	}
	info, err := dir.Lstat(leaf)
	switch {
	case err == nil && !info.Mode().IsRegular():
		err = fmt.Errorf("output is not a regular file")
	case err == nil || errors.Is(err, os.ErrNotExist):
		err = replaceFile(ctx, dir, leaf, func(dst io.Writer) error {
			_, err := dst.Write(append(data, '\n'))
			return err
		})
	}
	if err := errors.Join(err, dir.Close()); err != nil {
		return fmt.Errorf("write %s: %w", name, err)
	}
	return nil
}

// sourceSuite classifies original archive paths. Native runner sources, build recipes, the regression result map
// and test library, text-search dictionary fixtures, and recovery's Perl and extension dependencies are support
// inputs, not executed assertions.
// Generated parser output and locally built executables are not archive inputs.
func sourceSuite(name string) string {
	const injection = "src/test/modules/injection_points/"
	const prewarm = "contrib/pg_prewarm/"
	const stats = "contrib/pg_stat_statements/"
	const script = stats + "pg_stat_statements--"
	switch name {
	case stats + "Makefile", stats + "meson.build", stats + "pg_stat_statements.c", stats + "pg_stat_statements.control",
		script + "1.4.sql", script + "1.0--1.1.sql", script + "1.1--1.2.sql", script + "1.2--1.3.sql",
		script + "1.3--1.4.sql", script + "1.4--1.5.sql", script + "1.5--1.6.sql", script + "1.6--1.7.sql",
		script + "1.7--1.8.sql", script + "1.8--1.9.sql", script + "1.9--1.10.sql", script + "1.10--1.11.sql",
		script + "1.11--1.12.sql":
		return "support"
	case prewarm + "Makefile", prewarm + "meson.build", prewarm + "pg_prewarm.control", prewarm + "pg_prewarm.c",
		prewarm + "autoprewarm.c", prewarm + "pg_prewarm--1.1.sql", prewarm + "pg_prewarm--1.0--1.1.sql", prewarm + "pg_prewarm--1.1--1.2.sql":
		return "support"
	case injection + "Makefile", injection + "meson.build", injection + "injection_points.control",
		injection + "injection_points--1.0.sql", injection + "injection_points.c", injection + "regress_injection.c",
		injection + "injection_stats.h", injection + "injection_stats.c", injection + "injection_stats_fixed.c":
		return "support"
	case "contrib/test_decoding/test_decoding.c", "contrib/test_decoding/Makefile", "contrib/test_decoding/meson.build":
		return "support"
	case "src/bin/pg_controldata/Makefile", "src/bin/pg_controldata/meson.build", "src/bin/pg_controldata/pg_controldata.c",
		"src/common/controldata_utils.c", "src/include/common/controldata_utils.h", "src/include/catalog/pg_control.h":
		return "support"
	case "src/backend/tsearch/dicts/ispell_sample.affix", "src/backend/tsearch/dicts/ispell_sample.dict",
		"src/backend/tsearch/dicts/hunspell_sample.affix", "src/backend/tsearch/dicts/hunspell_sample_long.affix",
		"src/backend/tsearch/dicts/hunspell_sample_long.dict", "src/backend/tsearch/dicts/hunspell_sample_num.affix",
		"src/backend/tsearch/dicts/hunspell_sample_num.dict", "src/backend/tsearch/dicts/synonym_sample.syn",
		"src/backend/tsearch/dicts/thesaurus_sample.ths":
		return "support"
	case "src/test/regress/GNUmakefile", "src/test/regress/meson.build", "src/test/regress/pg_regress_main.c",
		"src/test/regress/regress.c", "src/test/regress/resultmap":
		return "support"
	case "src/test/isolation/Makefile", "src/test/isolation/meson.build", "src/test/isolation/isolationtester.c",
		"src/test/isolation/isolationtester.h", "src/test/isolation/specparse.y", "src/test/isolation/specscanner.l",
		"src/test/isolation/isolation_main.c", "src/test/regress/pg_regress.c", "src/test/regress/pg_regress.h":
		return "support"
	case "src/test/recovery/Makefile", "src/test/recovery/meson.build", "src/test/perl/PostgreSQL/Version.pm",
		"src/test/perl/PostgreSQL/Test/Cluster.pm", "src/test/perl/PostgreSQL/Test/Utils.pm",
		"src/test/perl/PostgreSQL/Test/BackgroundPsql.pm", "src/test/perl/PostgreSQL/Test/RecursiveCopy.pm",
		"src/test/perl/PostgreSQL/Test/SimpleTee.pm":
		return "support"
	}
	if strings.HasPrefix(name, "src/test/locale/") {
		parts := strings.Split(strings.TrimPrefix(name, "src/test/locale/"), "/")
		switch {
		case len(parts) == 1 && (parts[0] == "Makefile" || parts[0] == "sort-test.pl" || parts[0] == "sort-test.py" || parts[0] == "test-ctype.c"):
			return "support"
		case len(parts) == 2 && strings.HasSuffix(parts[1], ".sql.in"):
			return "locale-template"
		case len(parts) == 3 && parts[1] == "expected" && strings.HasSuffix(parts[2], ".out"):
			return "locale-expected"
		case len(parts) == 2 && (parts[1] == "Makefile" || parts[1] == "runall" || strings.HasSuffix(parts[1], ".in")):
			return "support"
		}
	}
	switch {
	case path.Dir(name) == "src/test/regress/data" && strings.HasSuffix(name, ".data"):
		return "support"
	case strings.HasPrefix(name, "src/test/regress/sql/") && strings.HasSuffix(name, ".sql"):
		return "regression"
	case strings.HasPrefix(name, "src/test/isolation/specs/") && strings.HasSuffix(name, ".spec"):
		return "isolation"
	case strings.HasPrefix(name, "src/test/recovery/t/") && strings.HasSuffix(name, ".pl"):
		return "recovery"
	case strings.HasPrefix(name, "src/test/isolation/expected/") && strings.HasSuffix(name, ".out"):
		return "isolation-expected"
	case strings.HasPrefix(name, "src/test/regress/expected/") && strings.HasSuffix(name, ".out"):
		return "expected"
	case name == "COPYRIGHT", strings.HasSuffix(name, "_schedule"), strings.HasSuffix(name, "/README"):
		if name == "COPYRIGHT" || strings.HasPrefix(name, "src/test/") {
			return "support"
		}
	}
	return ""
}

// fetchCorpus verifies the compressed archive before opening the trusted cache directory. It installs each
// selected member separately, streaming the bytes through the same fingerprint calculation as verification.
// Observed cancellation before opening the input or cache stops the fetch. It never modifies a previously installed
// file in place. The inventory is not atomic.
func fetchCorpus(ctx context.Context, cache, archive string) (_ corpusLock, err error) {
	lock := corpusLock{Version: 1, Revision: upstreamRevision, Archive: upstreamArchive, ArchiveSHA256: upstreamSHA256}
	if err := ctx.Err(); err != nil {
		return lock, err
	}
	var src io.ReadCloser
	if archive != "" {
		file, openErr := os.Open(archive)
		if openErr != nil {
			return lock, fmt.Errorf("open upstream archive: %w", openErr)
		}
		src = file
	} else {
		req, requestErr := http.NewRequestWithContext(ctx, http.MethodGet, upstreamArchive, nil)
		if requestErr != nil {
			return lock, requestErr
		}
		response, fetchErr := http.DefaultClient.Do(req)
		if fetchErr != nil {
			return lock, fmt.Errorf("download pinned corpus: %w", fetchErr)
		}
		if response.StatusCode != http.StatusOK {
			return lock, errors.Join(fmt.Errorf("download pinned corpus: HTTP %d", response.StatusCode), response.Body.Close())
		}
		src = response.Body
	}
	data, err := readArchive(ctx, src, 64*sizes.MiB)
	if err != nil {
		return lock, fmt.Errorf("read upstream archive: %w", err)
	}
	if digest(data) != upstreamSHA256 {
		return lock, fmt.Errorf("upstream archive SHA-256 mismatch")
	}
	if err := ctx.Err(); err != nil {
		return lock, err
	}
	if err := os.MkdirAll(cache, 0700); err != nil {
		return lock, err
	}
	root, err := os.OpenRoot(cache)
	if err != nil {
		return lock, err
	}
	defer func() { err = errors.Join(err, root.Close()) }()
	reader := tar.NewReader(bzip2.NewReader(bytes.NewReader(data)))
	scratch := make([]byte, 32*sizes.KiB)
	seen := make(map[string]bool)
	for {
		if err := ctx.Err(); err != nil {
			return lock, err
		}
		header, err := reader.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return lock, fmt.Errorf("read upstream tar: %w", err)
		}
		name := strings.TrimPrefix(header.Name, "postgresql-18.0/")
		suite := sourceSuite(name)
		if suite == "" {
			continue
		}
		if header.Typeflag != tar.TypeReg || !filepath.IsLocal(name) || path.Clean(name) != name || seen[name] {
			return lock, fmt.Errorf("invalid or duplicate upstream member %q", name)
		}
		if header.Size < 0 || header.Size > maxSourceBytes {
			return lock, fmt.Errorf("oversized upstream member %q", name)
		}
		entry := sourceFile{Path: name, Suite: suite}
		if err := installMember(ctx, root, filepath.FromSlash(name), func(dst io.Writer) error {
			var err error
			entry.SHA256, entry.Lines, err = sourceFingerprint(ctx, io.TeeReader(reader, dst), scratch, header.Size)
			if err != nil {
				return err
			}
			return ctx.Err()
		}); err != nil {
			return lock, fmt.Errorf("install corpus member %s: %w", name, err)
		}
		seen[name] = true
		lock.Files = append(lock.Files, entry)
	}
	if len(lock.Files) == 0 {
		return lock, fmt.Errorf("upstream archive has no test inventory")
	}
	sort.Slice(lock.Files, func(i, j int) bool { return lock.Files[i].Path < lock.Files[j].Path })
	return lock, nil
}

// installMember lends a private sibling to write and closes it before replacing the destination. On failure
// it removes only its own temporary file. Cancellation before rename withholds the replacement. The caller owns the root.
func installMember(ctx context.Context, root *os.Root, name string, write func(io.Writer) error) (err error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	parent := filepath.Dir(name)
	if err := root.MkdirAll(parent, 0700); err != nil {
		return err
	}
	dir, err := root.OpenRoot(parent)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, dir.Close()) }()
	return replaceFile(ctx, dir, filepath.Base(name), write)
}

// replaceFile writes and closes a fresh 0600 sibling before renaming it to leaf within the caller's directory.
// On failure or cancellation observed through Close it removes only its own temporary file and reports any cleanup error.
func replaceFile(ctx context.Context, dir *os.Root, leaf string, write func(io.Writer) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	tmp := ".iceflow-write-" + rand.Text()
	file, err := dir.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	err = write(file)
	if err = errors.Join(err, file.Close(), ctx.Err()); err == nil {
		err = dir.Rename(tmp, leaf)
	}
	if err != nil {
		return errors.Join(err, dir.Remove(tmp))
	}
	return nil
}

// corpusReader checks for cancellation before each source read; it cannot interrupt an open or read already in progress.
type corpusReader struct {
	ctx context.Context
	src io.Reader
}

// Read delegates while the context is live. It refuses the hundredth consecutive empty read of a nonempty buffer
// but does not mistake a transient empty read for EOF. Impossible counts never reach a consumer's buffer slicing.
// Only clean reads and exact EOF deliver bytes: a buffered span consumer may stop before asking for a pending error.
func (r corpusReader) Read(p []byte) (int, error) {
	for range 100 {
		if err := r.ctx.Err(); err != nil {
			return 0, err
		}
		n, err := r.src.Read(p)
		if n < 0 || n > len(p) {
			return 0, errors.Join(fmt.Errorf("corpus source returned %d bytes for a %d-byte buffer", n, len(p)), err)
		}
		if err != nil && err != io.EOF {
			return 0, err
		}
		if n != 0 || err != nil || len(p) == 0 {
			return n, err
		}
	}
	return 0, io.ErrNoProgress
}

// readArchive owns and closes src even on cancellation. It accepts no bytes for extraction after a size, read or
// close failure or cancellation observed through close. Concurrent failures remain independently observable.
func readArchive(ctx context.Context, src io.ReadCloser, limit int64) ([]byte, error) {
	data, err := io.ReadAll(io.LimitReader(corpusReader{ctx, src}, limit+1))
	if int64(len(data)) > limit {
		err = errors.Join(err, fmt.Errorf("archive exceeds %d bytes", limit))
	}
	if err := errors.Join(err, src.Close(), ctx.Err()); err != nil {
		return nil, err
	}
	return data, nil
}

// verifyCorpus checks the pin and streams regular cache members through the extraction ceiling. Inventory and
// completeness checks use the same opened cache root and stop on observed cancellation. A matching digest alone
// does not admit a linked leaf.
func verifyCorpus(ctx context.Context, cache string, lock corpusLock) (err error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	if lock.Version != 1 || lock.Revision != upstreamRevision || lock.Archive != upstreamArchive || lock.ArchiveSHA256 != upstreamSHA256 {
		return fmt.Errorf("unsupported or changed upstream pin")
	}
	if len(lock.Files) == 0 {
		return fmt.Errorf("empty upstream inventory")
	}
	root, err := os.OpenRoot(cache)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, root.Close()) }()
	seen := make(map[string]bool)
	scratch := make([]byte, 32*sizes.KiB)
	for _, file := range lock.Files {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !filepath.IsLocal(file.Path) || path.Clean(file.Path) != file.Path || file.Suite == "" || sourceSuite(file.Path) != file.Suite || seen[file.Path] {
			return fmt.Errorf("invalid inventory path %q", file.Path)
		}
		src, err := openMember(root, file.Path)
		if err != nil {
			return fmt.Errorf("missing corpus file %s; run fetch: %w", file.Path, err)
		}
		sum, lines, err := sourceFingerprint(ctx, src, scratch, maxSourceBytes)
		if err := errors.Join(err, src.Close()); err != nil {
			return fmt.Errorf("verify corpus file %s: %w", file.Path, err)
		}
		if sum != file.SHA256 || lines != file.Lines {
			return fmt.Errorf("upstream drift in %s", file.Path)
		}
		seen[file.Path] = true
	}
	return fs.WalkDir(root.FS(), ".", func(name string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if entry.IsDir() {
			return nil
		}
		if sourceSuite(name) != "" && !seen[name] {
			return fmt.Errorf("upstream file omitted from inventory: %s", name)
		}
		return nil
	})
}

// openMember opens a regular member of an extracted directory tree through the trusted cache root and checks
// the opened file against the inspected leaf. A directory alias is not an extracted directory. The caller closes
// the file. These checks do not freeze its bytes or lock a concurrently changing cache.
func openMember(root *os.Root, path string) (*os.File, error) {
	name := filepath.FromSlash(path)
	for dir := filepath.Dir(name); dir != "."; dir = filepath.Dir(dir) {
		info, err := root.Lstat(dir)
		if err != nil {
			return nil, err
		}
		if !info.IsDir() {
			return nil, fmt.Errorf("corpus member parent %s is not a directory", dir)
		}
	}
	info, err := root.Lstat(name)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("corpus member %s is not a regular file", path)
	}
	f, err := root.Open(name)
	if err != nil {
		return nil, err
	}
	got, err := f.Stat()
	if err == nil && !os.SameFile(info, got) {
		err = fmt.Errorf("corpus member %s changed during open", path)
	}
	if err != nil {
		return nil, errors.Join(err, f.Close())
	}
	return f, nil
}

// sourceFingerprint hashes exact bytes and counts LF-terminated lines and a final unterminated line, with one
// line for an empty file. It reads at most limit plus one bytes using the caller's nonempty scratch buffer
// and returns no fingerprint after a size refusal, read failure or observed cancellation. It cannot interrupt a read.
func sourceFingerprint(ctx context.Context, src io.Reader, scratch []byte, limit int64) (string, int, error) {
	r := io.LimitReader(corpusReader{ctx, src}, limit+1)
	h := sha256.New()
	var size int64
	lines, endsLF := 0, false
	for {
		n, err := r.Read(scratch)
		size += int64(n)
		if size > limit {
			return "", 0, fmt.Errorf("corpus member exceeds %d bytes", limit)
		}
		if n > 0 {
			h.Write(scratch[:n])
			lines += bytes.Count(scratch[:n], []byte{'\n'})
			endsLF = scratch[n-1] == '\n'
		}
		if err == io.EOF {
			if stopped := ctx.Err(); stopped != nil {
				return "", 0, stopped
			}
			break
		}
		if err != nil {
			return "", 0, err
		}
		if n == 0 {
			return "", 0, io.ErrNoProgress
		}
	}
	if !endsLF {
		lines++
	}
	return hex.EncodeToString(h.Sum(nil)), lines, nil
}

// spanBytes returns the exact verified lines within the corpus member ceiling.
func spanBytes(ctx context.Context, cache string, span sourceSpan) ([]byte, error) {
	return boundedSpanBytes(ctx, cache, span, maxSourceBytes)
}

// boundedSpanBytes verifies a span without accumulating more than limit selected bytes.
func boundedSpanBytes(ctx context.Context, cache string, span sourceSpan, limit int) ([]byte, error) {
	excerpt := bytes.NewBuffer([]byte{})
	if err := copySpan(ctx, cache, span, limit, excerpt); err != nil {
		return nil, err
	}
	if err := span.checkDigest(digest(excerpt.Bytes())); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return excerpt.Bytes(), nil
}

// checkDigest requires the observed digest to match the selected lines' pinned digest exactly.
func (span sourceSpan) checkDigest(sum string) error {
	if sum != span.SHA256 {
		return fmt.Errorf("source span changed: %s:%d-%d", span.Path, span.First, span.Last)
	}
	return nil
}

// spanDigest hashes only the requested lines. Read or close failure returns no digest.
func spanDigest(ctx context.Context, cache string, span sourceSpan) (string, error) {
	h := sha256.New()
	if err := copySpan(ctx, cache, span, maxSourceBytes, h); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// verifySpan checks provenance without retaining the selected bytes.
func verifySpan(ctx context.Context, cache string, span sourceSpan) error {
	sum, err := spanDigest(ctx, cache, span)
	if err != nil {
		return err
	}
	return span.checkDigest(sum)
}

// copySpan copies the requested lines from a regular member of an opened cache root. A caller must discard
// the private destination if reading, writing or closing fails. The destination remains caller-owned.
func copySpan(ctx context.Context, cache string, span sourceSpan, limit int, dst io.Writer) (err error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !filepath.IsLocal(span.Path) || path.Clean(span.Path) != span.Path || span.First < 1 || span.Last < span.First {
		return fmt.Errorf("invalid source span %+v", span)
	}
	root, err := os.OpenRoot(cache)
	if err != nil {
		return err
	}
	defer func() {
		err = errors.Join(err, root.Close(), ctx.Err())
	}()
	f, err := openMember(root, span.Path)
	if err != nil {
		return fmt.Errorf("read source span: %w", err)
	}
	return errors.Join(copySpanLines(ctx, f, span, maxSourceBytes, limit, dst), f.Close())
}

// linePrefix returns the prefix ending at the nth LF, or the entire block if it contains fewer, and the LF count.
// Once the count is known it locates the boundary from the end with fewer delimiters to visit.
func linePrefix(block []byte, n int) ([]byte, int) {
	if n == 1 {
		if i := bytes.IndexByte(block, '\n'); i >= 0 {
			return block[:i+1], 1
		}
		return block, 0
	}
	count := bytes.Count(block, []byte{'\n'})
	if count < n {
		return block, count
	}
	if count-n+1 < n {
		end := len(block)
		for range count - n + 1 {
			end = bytes.LastIndexByte(block[:end], '\n')
		}
		return block[:end+1], n
	}
	end := 0
	for range n {
		end += bytes.IndexByte(block[end:], '\n') + 1
	}
	return block[:end], n
}

// copySpanLines copies validated one-based inclusive line bounds in buffered blocks. A terminal LF does not create
// an empty line at EOF. The prefix through the last requested line must fit limit bytes, including skipped lines. It reads
// at most one extra byte beyond that prefix limit. Only selected lines count toward the separate excerpt ceiling.
// Cancellation is checked between blocks and before handing off a complete excerpt, but cannot interrupt blocked I/O.
func copySpanLines(ctx context.Context, src io.Reader, span sourceSpan, limit int64, excerptLimit int, dst io.Writer) error {
	r := bufio.NewReader(io.LimitReader(corpusReader{ctx, src}, limit+1))
	left := excerptLimit
	line, partial := 1, false
	for {
		_, err := r.Peek(1)
		if stopped := ctx.Err(); stopped != nil {
			if err != nil && err != io.EOF {
				return errors.Join(stopped, err)
			}
			return stopped
		}
		if err != nil {
			if err != io.EOF {
				return fmt.Errorf("read source span: %w", err)
			}
			if line == span.Last && (line == 1 || partial) {
				return nil
			}
			return fmt.Errorf("source span exceeds %s", span.Path)
		}
		block, _ := r.Peek(r.Buffered())
		selected := line >= span.First
		lines := span.Last - line + 1
		if !selected {
			lines = span.First - line
		}
		fragment, ended := linePrefix(block, lines)
		limit -= int64(len(fragment))
		if limit < 0 {
			return fmt.Errorf("source span exceeds corpus member size ceiling: %s", span.Path)
		}
		if selected {
			if len(fragment) > left {
				return fmt.Errorf("selected span in %s exceeds %d bytes", span.Path, excerptLimit)
			}
			n, writeErr := dst.Write(fragment)
			if writeErr != nil {
				return writeErr
			}
			if n != len(fragment) {
				return io.ErrShortWrite
			}
			left -= n
		}
		if selected && ended == lines {
			return ctx.Err()
		}
		partial = fragment[len(fragment)-1] != '\n'
		line += ended
		r.Discard(len(fragment))
	}
}

// caseSQL joins verified regression excerpts up to the same byte ceiling as a single corpus member.
func caseSQL(ctx context.Context, cache string, test regressionCase) (string, error) {
	return boundedCaseSQL(ctx, cache, test, maxSourceBytes)
}

// boundedCaseSQL streams excerpts into a private builder while hashing each one without its separator. Each excerpt
// must end at an explicit SQL terminator: PostgreSQL could otherwise accept a prefix that omits a trailing clause.
// Transcript bytes are verified separately and are not part of the assembled SQL. A blank rationale or other failure
// returns no SQL.
func boundedCaseSQL(ctx context.Context, cache string, test regressionCase, limit int) (string, error) {
	var source strings.Builder
	for _, span := range test.Sources {
		if source.Len() >= limit {
			return "", fmt.Errorf("%s: assembled SQL exceeds %d bytes", test.ID, limit)
		}
		start := source.Len()
		h := sha256.New()
		if err := copySpan(ctx, cache, span, limit-start-1, io.MultiWriter(&source, h)); err != nil {
			return "", err
		}
		if err := span.checkDigest(hex.EncodeToString(h.Sum(nil))); err != nil {
			return "", err
		}
		if err := terminatedSQL(source.String()[start:]); err != nil {
			return "", fmt.Errorf("%s:%d-%d: %w", span.Path, span.First, span.Last, err)
		}
		source.WriteByte('\n')
	}

	for _, span := range test.Expected {
		if err := verifySpan(ctx, cache, span); err != nil {
			return "", err
		}
	}
	if len(test.Sources) == 0 || len(test.Expected) == 0 || strings.TrimSpace(test.Adaptation) == "" {
		return "", fmt.Errorf("%s: source, upstream expectations, and adaptation rationale are required", test.ID)
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	return source.String(), nil
}

// checkSQLText requires the native parser and scanner to see one complete UTF-8 string, including its comments.
func checkSQLText(source string) error {
	if strings.IndexByte(source, 0) >= 0 {
		return fmt.Errorf("regression SQL contains a NUL byte")
	}
	if !utf8.ValidString(source) {
		return fmt.Errorf("regression SQL is not valid UTF-8")
	}
	return nil
}

// terminatedSQL checks the whole NUL-free excerpt for a final semicolon token before optional trailing comments.
func terminatedSQL(source string) error {
	if err := checkSQLText(source); err != nil {
		return err
	}
	scan, err := pg.Scan(source)
	if err != nil {
		return err
	}
	for i := len(scan.Tokens) - 1; i >= 0; i-- {
		switch scan.Tokens[i].Token {
		case pg.Token_SQL_COMMENT, pg.Token_C_COMMENT:
			continue
		case pg.Token_ASCII_59:
			return nil
		}
		break
	}
	return fmt.Errorf("regression SQL excerpt is missing its final statement terminator")
}
