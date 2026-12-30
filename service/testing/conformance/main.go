package main

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"time"

	"github.com/gostdlib/base/context"
	"github.com/gostdlib/base/errors"
)

type harnessError string

func (e harnessError) Category() string { return "Conformance" }
func (e harnessError) Type() string     { return string(e) }

type runReport struct {
	Version        int               `json:"version"`
	Scope          string            `json:"scope"`
	Revision       string            `json:"upstream_revision"`
	ManifestSHA256 string            `json:"manifest_sha256"`
	Results        []caseResult      `json:"regression"`
	Isolation      []isolationResult `json:"isolation"`
	ACIDValidated  bool              `json:"acid_validated"`
}

// corpusFlags contains the options parsed for a single corpus command, not the stdin-only history checkers.
type corpusFlags struct {
	cache, archive, dsnEnv, report, target, tester, caseID string
	regions, writeLock                                     bool
}

// checkExecutablePath requires a caller-selected path rather than an executable name resolved through PATH.
func checkExecutablePath(flag, name string) error {
	if name == "" || filepath.Base(name) == name {
		return fmt.Errorf("%s requires an explicit executable path (no PATH lookup)", flag)
	}
	return nil
}

// parseCorpusFlags registers only options used by the selected command. It performs no corpus or backend access.
func parseCorpusFlags(command string, args []string) (corpusFlags, error) {
	var o corpusFlags
	f := flag.NewFlagSet(command, flag.ContinueOnError)
	f.StringVar(&o.cache, "cache", ".cache/upstream", "directory containing verified pinned upstream test files")
	switch command {
	case "fetch":
		f.StringVar(&o.archive, "archive", "", "local pinned PostgreSQL source archive instead of downloading it")
		f.BoolVar(&o.writeLock, "write-lock", false, "explicitly regenerate upstream.lock.json from the pinned archive")
	case "gate":
		f.BoolVar(&o.regions, "regions", false, "list inclusive unclassified source and unselected regression/isolation transcript ranges")
	case "reference", "compare", "reference-skew", "reference-balances", "reference-referential":
		f.StringVar(&o.dsnEnv, "dsn-env", "ICEFLOW_TEST_PG_DSN", "environment variable with a disposable PostgreSQL 18.0 DSN")
		f.StringVar(&o.report, "report", "", "write a machine-readable evidence report")
		if command == "compare" {
			f.StringVar(&o.target, "target", "", "explicit path to the Iceflow test adapter executable (no PATH lookup)")
		}
		if command == "reference" {
			f.StringVar(&o.tester, "isolation-tester", "", "explicit path to isolationtester built from the pinned PostgreSQL source (no PATH lookup)")
		}
		if command == "reference" || command == "compare" {
			f.Func("case", "execute one exact manifest case ID (compare accepts regression groups only)", func(id string) error {
				if id == "" || o.caseID != "" {
					return fmt.Errorf("supply exactly one nonempty case ID")
				}
				o.caseID = id
				return nil
			})
		}
	case "stamp", "verify", "inspect":
	default:
		return corpusFlags{}, fmt.Errorf("unknown command %q", command)
	}
	if err := f.Parse(args); err != nil {
		return corpusFlags{}, err
	}
	if f.NArg() != 0 {
		return corpusFlags{}, fmt.Errorf("unexpected positional arguments")
	}
	if command == "compare" {
		if err := checkExecutablePath("-target", o.target); err != nil {
			return corpusFlags{}, err
		}
	}
	return o, nil
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	if err := run(ctx, os.Args[1:]); err != nil {
		wrapped := errors.E(ctx, harnessError("Run"), harnessError("Run"), err)
		fmt.Fprintln(os.Stderr, wrapped)
		os.Exit(1)
	}
}

// run executes one conformance command. Inspection cannot emit execution evidence. A selected reference or comparison case
// still verifies the full manifest and reports only a single-case scope. Flags for another command are refused
// before any corpus, backend or report access.
func run(ctx context.Context, args []string) error {
	if len(args) == 0 {
		return fmt.Errorf("usage: go run . fetch|stamp|verify|inspect|reference|reference-skew|reference-balances|reference-referential|compare|check-skew|check-referential|check-balances|gate [flags]")
	}
	if args[0] == "check-skew" || args[0] == "check-referential" || args[0] == "check-balances" {
		if len(args) != 1 {
			return fmt.Errorf("%s takes one JSON history on stdin and no flags", args[0])
		}
		check := readSkewHistory
		if args[0] == "check-referential" {
			check = readRelationHistory
		} else if args[0] == "check-balances" {
			check = readBalanceHistory
		}
		if err := check(ctx, os.Stdin); err != nil {
			return err
		}
		fmt.Println("The supplied committed history has a serial explanation; this is not backend or release evidence.")
		return nil
	}
	opts, err := parseCorpusFlags(args[0], args[1:])
	if err != nil {
		return err
	}
	if args[0] == "fetch" {
		actual, err := fetchCorpus(ctx, opts.cache, opts.archive)
		if err != nil {
			return err
		}
		if opts.writeLock {
			return writeJSON(ctx, "upstream.lock.json", actual)
		}
		expected, err := readJSON[corpusLock]("upstream.lock.json")
		if err != nil {
			return err
		}
		if !reflect.DeepEqual(actual, expected) {
			return fmt.Errorf("discovered upstream inventory differs from upstream.lock.json")
		}
		fmt.Printf("Fetched and verified %d pinned upstream files.\n", len(actual.Files))
		return nil
	}
	lock, err := readJSON[corpusLock]("upstream.lock.json")
	if err != nil {
		return err
	}
	if err := verifyCorpus(ctx, opts.cache, lock); err != nil {
		return err
	}
	manifestBytes, err := os.ReadFile("cases.json")
	if err != nil {
		return err
	}
	manifest, err := decodeManifest(manifestBytes)
	if err != nil {
		return fmt.Errorf("decode cases.json: %w", err)
	}
	if args[0] == "stamp" {
		if err := stampManifest(ctx, opts.cache, lock, &manifest); err != nil {
			return err
		}
		return writeJSON(ctx, "cases.json", manifest)
	}
	if err := validateManifest(ctx, opts.cache, lock, manifest); err != nil {
		return err
	}
	if opts.caseID != "" {
		if err := manifest.selectCase(opts.caseID, args[0] == "reference"); err != nil {
			return err
		}
	}
	if args[0] == "gate" {
		return releaseGate(lock, manifest, opts.regions)
	}
	if args[0] == "verify" {
		fmt.Printf("Verified provenance and assertions for %d regression groups and %d isolation specs; this is not ACID validation.\n",
			len(manifest.Regression), len(manifest.Isolation))
		return nil
	}
	dsn := os.Getenv(opts.dsnEnv)
	if args[0] != "inspect" && dsn == "" {
		return fmt.Errorf("%s must contain a disposable PostgreSQL 18.0 DSN", opts.dsnEnv)
	}
	if args[0] == "reference-skew" {
		if opts.report == "" {
			return fmt.Errorf("reference-skew requires -report for both observed histories")
		}
		controls, err := skewReference(ctx, dsn)
		if err != nil {
			return err
		}
		if err := writeJSON(ctx, opts.report, controls); err != nil {
			return err
		}
		fmt.Println("PostgreSQL write-skew controls: overlapping writers have no serial explanation; sequential writers do. Not Iceflow evidence.")
		return nil
	}
	if args[0] == "reference-referential" {
		if opts.report == "" {
			return fmt.Errorf("reference-referential requires -report for all three observed histories")
		}
		controls, err := relationReference(ctx, dsn)
		if err != nil {
			return err
		}
		if err := writeJSON(ctx, opts.report, controls); err != nil {
			return err
		}
		fmt.Println("PostgreSQL referential controls: overlapping writers have no serial explanation; sequential writers do. Not Iceflow evidence.")
		return nil
	}
	if args[0] == "reference-balances" {
		if opts.report == "" {
			return fmt.Errorf("reference-balances requires -report for both observed histories")
		}
		controls, err := balanceReference(ctx, dsn)
		if err != nil {
			return err
		}
		if err := writeJSON(ctx, opts.report, controls); err != nil {
			return err
		}
		fmt.Println("PostgreSQL balance controls: early reader has no serial explanation; late reader does. Not Iceflow evidence.")
		return nil
	}
	if args[0] == "reference" && len(manifest.Isolation) != 0 {
		if err := checkExecutablePath("-isolation-tester", opts.tester); err != nil {
			return err
		}
	}
	report := runReport{Version: 1, Scope: "postgresql-reference", Revision: upstreamRevision, ManifestSHA256: digest(manifestBytes)}
	if args[0] == "compare" {
		report.Scope = "iceflow-regression-only"
		if opts.caseID != "" {
			report.Scope = "iceflow-single-case-regression-only"
		}
	} else if opts.caseID != "" {
		report.Scope = "postgresql-single-case-reference"
	}
	for _, test := range manifest.Regression {
		source, err := caseSQL(ctx, opts.cache, test)
		if err != nil {
			return err
		}
		actions, version, err := parseActions(source)
		if err != nil {
			return fmt.Errorf("%s: %w", test.ID, err)
		}
		if args[0] == "inspect" {
			fmt.Printf("%s (%d atomic requests)\n", test.ID, len(actions))
			for i, item := range actions {
				for j, node := range item.nodes {
					fmt.Printf("  %d/%d %T\n", i, j, node.Node)
				}
			}
			continue
		}
		wanted, err := expectedResults(test, actions)
		if err != nil {
			return err
		}
		baseline, err := runPostgres(ctx, dsn, test, actions)
		if err != nil {
			return err
		}
		if err := checkExpected(test.ID, wanted, baseline); err != nil {
			return err
		}
		if args[0] == "compare" {
			request, err := requestFor(test, actions, version)
			if err != nil {
				return err
			}
			actual, err := runAdapter(ctx, opts.target, opts.dsnEnv, request)
			if err != nil {
				return err
			}
			if err := compareResults(actions, baseline, actual); err != nil {
				return err
			}
			report.Results = append(report.Results, actual)
		} else {
			report.Results = append(report.Results, baseline)
		}
		fmt.Printf("PASS %s (%d atomic requests)\n", test.ID, len(actions))
	}
	if args[0] == "reference" {
		for _, test := range manifest.Isolation {
			result, err := runIsolation(ctx, isolationArgs{dsn: dsn, cache: opts.cache, tester: opts.tester, test: test})
			if err != nil {
				return err
			}
			report.Isolation = append(report.Isolation, result)
			fmt.Printf("PASS %s (%d upstream permutations)\n", test.ID, len(result.Permutations))
		}
	}
	if opts.report != "" {
		if err := writeJSON(ctx, opts.report, report); err != nil {
			return err
		}
	}
	if args[0] != "inspect" {
		fmt.Printf("Scope: %s. ACID conformance remains blocked; run gate for missing coverage.\n", report.Scope)
	}
	return nil
}

// selectCase narrows an already validated manifest to one exact regression group or, for a reference run, one whole
// isolation spec. An unknown ID or isolation spec selected for comparison leaves the manifest unchanged.
func (m *caseManifest) selectCase(id string, allowIsolation bool) error {
	for i, test := range m.Regression {
		if test.ID == id {
			m.Regression, m.Isolation = m.Regression[i:i+1], nil
			return nil
		}
	}
	for i, test := range m.Isolation {
		if test.ID == id {
			if !allowIsolation {
				return fmt.Errorf("cannot compare isolation case %q: target protocol supports regression groups only", id)
			}
			m.Regression, m.Isolation = nil, m.Isolation[i:i+1]
			return nil
		}
	}
	return fmt.Errorf("unknown manifest case %q", id)
}

// stampManifest fills missing hashes and end lines using only members of the verified lock. Its caller must discard
// the in-memory manifest on failure rather than persist a partially stamped document.
func stampManifest(ctx context.Context, cache string, lock corpusLock, manifest *caseManifest) error {
	lines := make(map[string]int, len(lock.Files))
	for _, file := range lock.Files {
		lines[file.Path] = file.Lines
	}
	stamp := func(span *sourceSpan) error {
		last, ok := lines[span.Path]
		if !ok || span.Last > last {
			return fmt.Errorf("source span outside locked inventory: %s:%d-%d", span.Path, span.First, span.Last)
		}
		if span.Last == 0 {
			span.Last = last
		}
		sum, err := spanDigest(ctx, cache, *span)
		if err != nil {
			return err
		}
		if span.SHA256 != "" && span.SHA256 != sum {
			return fmt.Errorf("refusing to overwrite changed provenance for %s", span.Path)
		}
		span.SHA256 = sum
		return nil
	}
	for i := range manifest.Regression {
		for _, spans := range [][]sourceSpan{manifest.Regression[i].Sources, manifest.Regression[i].Expected} {
			for j := range spans {
				if err := stamp(&spans[j]); err != nil {
					return err
				}
			}
		}
	}
	for i := range manifest.Isolation {
		if err := stamp(&manifest.Isolation[i].Source); err != nil {
			return err
		}
		if err := stamp(&manifest.Isolation[i].Expected); err != nil {
			return err
		}
	}
	for i := range manifest.Unsupported {
		if err := stamp(&manifest.Unsupported[i].Source); err != nil {
			return err
		}
	}
	return nil
}
