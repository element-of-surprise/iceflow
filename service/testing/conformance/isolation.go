package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"math"
	"os"
	"os/exec"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/gostdlib/base/context"
	"github.com/gostdlib/base/errors"
	"github.com/gostdlib/base/values/sizes"
	"github.com/jackc/pgx/v5"
)

type isolationCase struct {
	ID         string     `json:"id"`
	Source     sourceSpan `json:"source"`
	Expected   sourceSpan `json:"upstream_expected"`
	Features   []string   `json:"features"`
	Adaptation string     `json:"adaptation"`
	// FreshDatabase selects a new template0 database for public-schema or database-wide observations.
	FreshDatabase bool `json:"fresh_database,omitempty"`
}

type isolationResult struct {
	ID           string   `json:"id"`
	Permutations []string `json:"permutations"`
	OutputSHA256 string   `json:"output_sha256"`
	TesterSHA256 string   `json:"tester_sha256"`
}

type isolationArgs struct {
	dsn, cache, tester string
	test               isolationCase
}

// validate requires a specific tester path so the executable read for the report is not selected through PATH at launch.
func (a isolationArgs) validate() error {
	if a.dsn == "" || a.cache == "" || a.tester == "" || a.test.ID == "" {
		return fmt.Errorf("isolation reference needs a DSN, cache, case, and -isolation-tester from the pinned PostgreSQL build")
	}
	return checkExecutablePath("-isolation-tester", a.tester)
}

// testerDigest streams the selected regular build's bytes into SHA-256. Check the file type before opening it:
// a device need not have an EOF and opening a FIFO could block. The caller must keep the path and file unchanged.
// Cancellation observed through close discards the digest; it cannot interrupt a blocked filesystem operation.
func testerDigest(ctx context.Context, name string) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	info, err := os.Stat(name)
	if err != nil {
		return "", err
	}
	if !info.Mode().IsRegular() {
		return "", fmt.Errorf("isolationtester must be a regular file")
	}
	file, err := os.Open(name)
	if err != nil {
		return "", err
	}
	sum, err := testerImageDigest(ctx, file, info.Size())
	if err := errors.Join(err, file.Close()); err != nil {
		return "", err
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	return sum, nil
}

// testerImageDigest reads at most one byte past the observed file size. Short, growing and canceled inputs
// yield no digest, even when the final read supplies bytes with EOF.
func testerImageDigest(ctx context.Context, r io.Reader, size int64) (string, error) {
	if size < 0 || size == math.MaxInt64 {
		return "", fmt.Errorf("isolationtester size outside digest range")
	}
	h := sha256.New()
	n, err := io.Copy(h, io.LimitReader(corpusReader{ctx, r}, size+1))
	if err != nil {
		return "", err
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if n != size {
		return "", fmt.Errorf("isolationtester size changed during hashing: read %d bytes, expected %d", n, size)
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// transcriptMismatch identifies the zero-based offset of the first changed or extra output byte.
type transcriptMismatch int

// Error identifies the mismatch without exposing any bytes from the tester.
func (m transcriptMismatch) Error() string {
	return fmt.Sprintf("native isolation output differs from the pinned transcript at byte offset %d", int(m))
}

// transcriptMatch tracks the matching prefix and retains the first mismatch until the process and its copy finish.
type transcriptMatch struct {
	expected []byte
	offset   int
	err      error
}

// Write consumes one matching prefix without retaining the caller's bytes. It rejects changed and extra bytes.
func (m *transcriptMatch) Write(p []byte) (int, error) {
	if m.err != nil {
		return 0, m.err
	}
	remaining := m.expected[m.offset:]
	if !bytes.HasPrefix(remaining, p) {
		n := 0
		for n < len(remaining) && n < len(p) && remaining[n] == p[n] {
			n++
		}
		m.offset += n
		m.err = transcriptMismatch(m.offset)
		return n, m.err
	}
	m.offset += len(p)
	return len(p), nil
}

// runIsolation runs the upstream tester on the checked owner's socket and compares its combined output as it arrives
// with the entire pinned transcript, including diagnostics, as PostgreSQL's native isolation runner does.
// The caller must keep the tester at its explicit path unchanged from hashing through execution.
// A fresh-database case requires CREATEDB. It never uses the original database's public schema, adopts an existing
// database or forces other connections to disconnect. Errors and cancellation observed after cleanup return no evidence.
func runIsolation(ctx context.Context, args isolationArgs) (result isolationResult, err error) {
	if err := args.validate(); err != nil {
		return result, err
	}
	source, err := spanBytes(ctx, args.cache, args.test.Source)
	if err != nil {
		return result, err
	}
	expected, err := boundedSpanBytes(ctx, args.cache, args.test.Expected, 4*sizes.MiB)
	if err != nil {
		return result, err
	}
	testerSHA, err := testerDigest(ctx, args.tester)
	if err != nil {
		return result, fmt.Errorf("read pinned-build isolationtester: %w", err)
	}
	conn, schema, err := openOracle(ctx, args.dsn)
	if err != nil {
		return result, err
	}
	defer func() {
		err = errors.Join(err, closeOracle(ctx, conn, schema), ctx.Err())
		if err != nil {
			result = isolationResult{}
		}
	}()
	config := conn.Config()
	database, search := config.Database, schema
	if args.test.FreshDatabase {
		// openOracle generated this identifier. Name collisions fail CREATE and install no drop.
		ident := pgx.Identifier{schema}.Sanitize()
		if _, err := conn.Exec(ctx, "CREATE DATABASE "+ident+" TEMPLATE template0"); err != nil {
			return result, fmt.Errorf("create disposable isolation database %s: %w", schema, err)
		}
		defer func() {
			cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
			defer cancel()
			if _, cause := conn.Exec(cleanup, "DROP DATABASE "+ident); cause != nil {
				err = errors.Join(err, fmt.Errorf("drop disposable isolation database %s: %w", schema, cause))
			}
		}()
		database, search = schema, "public"
	}
	// With no argument PostgreSQL 18's tester forces dbname=postgres, overriding PGDATABASE.
	command := exec.CommandContext(ctx, args.tester, "")
	command.WaitDelay = time.Second
	for _, value := range os.Environ() {
		if !strings.HasPrefix(value, "PG") {
			command.Env = append(command.Env, value)
		}
	}
	command.Env = append(command.Env,
		"PGHOST="+config.Host,
		"PGPORT="+strconv.Itoa(int(config.Port)),
		"PGDATABASE="+database,
		"PGUSER="+config.User,
		// The native driver names the spec; isolationtester appends each session name for pg_stat_activity.
		"PGAPPNAME=isolation/"+strings.TrimSuffix(path.Base(args.test.Source.Path), ".spec"),
		"PGCONNECT_TIMEOUT=5",
		"PG_TEST_TIMEOUT_DEFAULT=15",
		// Match the pinned pg_regress display policy; compare the upstream transcript without normalization.
		"PGTZ=America/Los_Angeles",
		"PGDATESTYLE=Postgres, MDY",
		"PGOPTIONS=-c search_path="+search+",pg_catalog -c statement_timeout=30000 -c intervalstyle=postgres_verbose",
	)
	command.Stdin = bytes.NewReader(source)
	output := transcriptMatch{expected: expected}
	command.Stdout, command.Stderr = &output, &output
	if err := command.Run(); err != nil {
		// os/exec prefers a process exit error to a copy error, including when the rejected write closed its pipe.
		if output.err != nil && !errors.Is(err, output.err) {
			err = errors.Join(err, output.err)
		}
		return result, fmt.Errorf("%s: upstream isolationtester failed: %w", args.test.ID, err)
	}
	if remaining := len(expected) - output.offset; remaining != 0 {
		return result, fmt.Errorf("%s: native isolation output ended %d bytes before the pinned transcript", args.test.ID, remaining)
	}
	result = isolationResult{ID: args.test.ID, TesterSHA256: testerSHA, OutputSHA256: args.test.Expected.SHA256}
	for line := range bytes.Lines(expected) {
		if permutation, ok := bytes.CutPrefix(line, []byte("starting permutation: ")); ok {
			result.Permutations = append(result.Permutations, string(bytes.TrimSuffix(permutation, []byte{'\n'})))
		}
	}
	if len(result.Permutations) == 0 {
		return result, fmt.Errorf("%s: no isolation permutations executed", args.test.ID)
	}
	return result, nil
}
