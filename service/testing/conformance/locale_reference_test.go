//go:build iceflow_pg_restart

package main

import (
	"bytes"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/gostdlib/base/context"
	"github.com/jackc/pgx/v5"
)

// localeOutput runs psql on the private socket using the driver's client encoding, without transcoding its byte streams.
func localeOutput(ctx context.Context, cfg *pgx.ConnConfig, locale, encoding, setup string, sql []byte) ([]byte, error) {
	psql := filepath.Join(os.Getenv("ICEFLOW_TEST_PG_BIN"), "psql")
	cmd := exec.CommandContext(ctx, psql, "-X", "-q", "-w", "-v", "ON_ERROR_STOP=1",
		"-h", cfg.Host, "-p", strconv.Itoa(int(cfg.Port)), "-U", cfg.User, "-d", "testlocale")
	cmd.Env = []string{"LC_ALL=" + locale, "PGCLIENTENCODING=" + encoding}
	cmd.Stdin = io.MultiReader(bytes.NewBufferString(setup), bytes.NewReader(sql))
	return cmd.CombinedOutput()
}

// TestReferenceRussianLocale checks the native KOI8-R and converted WIN1251 client transcripts on a KOI8-R database.
// Each regexp selection uses the text table populated by its own driver's preceding sort.
func TestReferenceRussianLocale(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	const cache = ".cache/upstream"
	const locale = "ru_RU.KOI8-R"
	lock, err := readJSON[corpusLock]("upstream.lock.json")
	if err != nil {
		t.Fatal(err)
	}
	if err := verifyCorpus(ctx, cache, lock); err != nil {
		t.Fatal(err)
	}
	read := func(path string) []byte {
		t.Helper()
		for _, file := range lock.Files {
			if file.Path == "src/test/locale/"+path {
				data, err := spanBytes(ctx, cache, sourceSpan{Path: file.Path, First: 1, Last: file.Lines, SHA256: file.SHA256})
				if err != nil {
					t.Fatal(err)
				}
				return data
			}
		}
		t.Fatalf("missing locked locale fixture %s", path)
		return nil
	}
	owner := privateOwner(t, ctx)
	if _, err := owner.Exec(ctx, `CREATE DATABASE testlocale TEMPLATE template0 ENCODING 'KOI8R'
		LOCALE_PROVIDER libc LC_COLLATE 'ru_RU.KOI8-R' LC_CTYPE 'ru_RU.KOI8-R'`); err != nil {
		t.Fatal(err)
	}
	tests := []struct{ dir, client string }{{"koi8-r", "KOI8R"}, {"koi8-to-win1251", "WIN1251"}}
	for _, test := range tests {
		for _, variant := range []struct{ name, typ string }{{"char", "char(60)"}, {"varchar", "varchar(60)"}, {"text", "text"}, {"select", ""}} {
			source, setup := "test-koi8-select.sql.in", ""
			if variant.typ != "" {
				source = "test-koi8.sql.in"
				setup = "SET client_min_messages=warning; DROP TABLE IF EXISTS usastates;\n" +
					"CREATE TABLE usastates (abbrev char(2), name_en char(20), name_ru " + variant.typ + ");\n"
			}
			want := read(test.dir + "/expected/test-koi8-" + variant.name + ".sql.out")
			got, err := localeOutput(ctx, owner.Config(), locale, test.client, setup, read(test.dir+"/"+source))
			if err != nil || !bytes.Equal(got, want) {
				t.Fatalf("%s/%s: %v\n got %q\nwant %q", test.dir, variant.name, err, got, want)
			}
		}
	}
}

// TestReferenceGermanLocale compares PostgreSQL's native wordlist transcripts as original LATIN1 bytes and records
// the upper(char) padding divergence separately from the six exact matches.
// It requires the named libc locale and uses only its own private cluster.
func TestReferenceGermanLocale(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	const cache = ".cache/upstream"
	const base = "src/test/locale/de_DE.ISO8859-1/"
	lock, err := readJSON[corpusLock]("upstream.lock.json")
	if err != nil {
		t.Fatal(err)
	}
	if err := verifyCorpus(ctx, cache, lock); err != nil {
		t.Fatal(err)
	}
	read := func(path string, lines int, sum string) []byte {
		t.Helper()
		data, err := spanBytes(ctx, cache, sourceSpan{Path: base + path, First: 1, Last: lines, SHA256: sum})
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	sortWords := read("test-de.sql.in", 22, "c9b35f8ffacfe287289f05e3e300e6a85ca13dd9b619ea2e69220e7ea1f175c6")
	upper := read("test-de-upper.sql.in", 22, "cc1ceeed5b0b83c6391f0f6d48c32cf0c70b61dcd9382ea28e814ba545445f3b")
	query := read("test-de-select.sql.in", 1, "d823cdbd42b22f558d1fd0eb9ebf63bc6535e7345e6096c89e5b1cb2c70fdfd9")
	owner := privateOwner(t, ctx)
	if _, err := owner.Exec(ctx, `CREATE DATABASE testlocale TEMPLATE template0 ENCODING 'LATIN1'
		LOCALE_PROVIDER libc LC_COLLATE 'de_DE.ISO8859-1' LC_CTYPE 'de_DE.ISO8859-1'`); err != nil {
		t.Fatal(err)
	}
	cfg := owner.Config()
	tests := []struct {
		name, typ, output, digest string
		lines                     int
		sql                       []byte
	}{
		{"Success: sort char", "char(30)", "test-de-char", "cbf809c3545a3132551baa4da63cb06a10fd7016d8ba6cbaae8a30b50abf619b", 23, sortWords},
		{"Success: sort varchar", "varchar(30)", "test-de-varchar", "817b506cb1387639191a1da2b803fa6e10d572909a72fb26877271561fd2d778", 23, sortWords},
		{"Success: sort text", "text", "test-de-text", "817b506cb1387639191a1da2b803fa6e10d572909a72fb26877271561fd2d778", 23, sortWords},
		{"Success: upper char", "char(30)", "test-de-upper-char", "99f2bb2eb0cdee252a2fa45d883b959b8c0029dafe3a4ca199f2b3ca7251845e", 23, upper},
		{"Success: upper varchar", "varchar(30)", "test-de-upper-varchar", "f1f38a207b421f9755f0ea27168c3cd655722b9bcd96cccb327052a9981f4476", 23, upper},
		{"Success: upper text", "text", "test-de-upper-text", "f1f38a207b421f9755f0ea27168c3cd655722b9bcd96cccb327052a9981f4476", 23, upper},
		{"Success: select from preceding text table", "", "test-de-select", "642ba56ac568b38520ba4b084ecbf39883b1d74b37fa09b8f3c25bee36d5ca4c", 7, query},
	}
	for _, test := range tests {
		want := read("expected/"+test.output+".sql.out", test.lines, test.digest)
		setup := ""
		if test.typ != "" {
			setup = "SET client_min_messages=warning; DROP TABLE IF EXISTS wordlist; CREATE TABLE wordlist (name_en char(20), name_de " + test.typ + ");\n"
		}
		got, err := localeOutput(ctx, cfg, "de_DE.ISO8859-1", "LATIN1", setup, test.sql)
		if test.output == "test-de-upper-char" && err == nil {
			// PostgreSQL 18 casts bpchar to text before upper. Its unpadded result matches the pinned text transcript,
			// not the driver's expected char transcript. A change to either observation needs investigation.
			unpadded := read("expected/test-de-upper-text.sql.out", 23, "f1f38a207b421f9755f0ea27168c3cd655722b9bcd96cccb327052a9981f4476")
			if bytes.Equal(got, want) || !bytes.Equal(got, unpadded) {
				t.Errorf("%s: unexpected upper(char) padding behavior: %q", test.name, got)
			}
			continue
		}
		if err != nil || !bytes.Equal(got, want) {
			t.Errorf("%s: %v\n got %q\nwant %q", test.name, err, got, want)
		}
	}
}
