package main

import (
	"cmp"
	"fmt"
	"iter"
	"path"
	"slices"
	"sort"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/gostdlib/base/context"
	"github.com/gostdlib/base/errors"
)

var errConformanceBlocked = errors.New("ACID conformance blocked")

// checkObservedTables requires distinct, exact relation names representable in the reference profile's 63-byte
// PostgreSQL identifiers. Names are catalog values, not SQL fragments: do not fold case, trim, split or truncate them.
func checkObservedTables(names []string) error {
	if len(names) == 0 {
		return fmt.Errorf("no committed-state table observations")
	}
	seen := make(map[string]bool, len(names))
	for _, name := range names {
		if name == "" || len(name) > 63 || !utf8.ValidString(name) || strings.ContainsRune(name, 0) {
			return fmt.Errorf("invalid committed-state relation name %q", name)
		}
		if seen[name] {
			return fmt.Errorf("repeated committed-state relation name %q", name)
		}
		seen[name] = true
	}
	return nil
}

// canFailAt checks failure timing, not whether the schema produces the error. PostgreSQL may report
// feature_not_supported at commit when a temporary table's ON COMMIT action conflicts with a foreign key.
// ROLLBACK never attempts a commit. The profile neither defers statement errors nor permits deferred
// NOT NULL, CHECK or RESTRICT checks. Unknown codes gain no manifest support from a valid position.
func canFailAt(code, at string, operations int, rollback bool) bool {
	if at == "commit" {
		switch code {
		case "unique_violation", "foreign_key_violation", "exclusion_violation", "serialization_failure", "feature_not_supported":
			return !rollback
		default:
			return false
		}
	}
	raw, ok := strings.CutPrefix(at, "operation:")
	i, err := strconv.Atoi(raw)
	return ok && err == nil && i >= 0 && i < operations && raw == strconv.Itoa(i)
}

// validateManifest checks declared spans and assertions against the supplied locked corpus and local bytes.
// Case IDs and feature and capability names must be nonempty and unpadded; rationales must contain non-whitespace text.
// Each case names distinct declared features. A native isolation spec is selected at most once, with its entire source
// and one complete corresponding transcript; regression may select spans.
func validateManifest(ctx context.Context, cache string, lock corpusLock, manifest caseManifest) error {
	if manifest.Version != 1 || len(manifest.RequiredFeatures) == 0 || len(manifest.Regression) == 0 || len(manifest.Isolation) == 0 {
		return fmt.Errorf("manifest must declare features, regression cases, and isolation cases")
	}
	files := make(map[string]sourceFile)
	for _, file := range lock.Files {
		files[file.Path] = file
	}
	checkInventory := func(span sourceSpan, suite string) error {
		file, ok := files[span.Path]
		if !ok || file.Suite != suite || span.Last > file.Lines {
			return fmt.Errorf("untracked or wrong-suite source span %s", span.Path)
		}
		return nil
	}
	checkSpan := func(span sourceSpan, suite string) error {
		if err := checkInventory(span, suite); err != nil {
			return err
		}
		return verifySpan(ctx, cache, span)
	}
	features := make(map[string]bool)
	for _, feature := range manifest.RequiredFeatures {
		if feature == "" || strings.TrimSpace(feature) != feature || features[feature] {
			return fmt.Errorf("empty, padded or duplicate required feature")
		}
		features[feature] = true
	}
	ids := make(map[string]bool)
	checkCase := func(id string, selected []string) error {
		if id == "" || strings.TrimSpace(id) != id || ids[id] {
			return fmt.Errorf("empty, padded or duplicate case ID %q", id)
		}
		if len(selected) == 0 {
			return fmt.Errorf("%s: missing case features", id)
		}
		ids[id] = true
		seen := make(map[string]bool, len(selected))
		for _, feature := range selected {
			if !features[feature] {
				return fmt.Errorf("%s: undeclared feature %q", id, feature)
			}
			if seen[feature] {
				return fmt.Errorf("%s: repeated feature %q", id, feature)
			}
			seen[feature] = true
		}
		return nil
	}
	var adapted []sourceSpan
	for _, test := range manifest.Regression {
		if err := checkCase(test.ID, test.Features); err != nil {
			return err
		}
		if err := checkObservedTables(test.Observe); err != nil {
			return fmt.Errorf("%s: %w", test.ID, err)
		}
		// caseSQL verifies the bytes of every regression source and expected span before parsing.
		for _, span := range test.Sources {
			if err := checkInventory(span, "regression"); err != nil {
				return err
			}
			adapted = append(adapted, span)
		}
		for _, span := range test.Expected {
			if err := checkInventory(span, "expected"); err != nil {
				return err
			}
		}
		if err := regressionPairs(test); err != nil {
			return err
		}
		source, err := caseSQL(ctx, cache, test)
		if err != nil {
			return err
		}
		actions, _, err := parseActions(source)
		if err != nil {
			return fmt.Errorf("%s: %w", test.ID, err)
		}
		if _, err := expectedResults(test, actions); err != nil {
			return err
		}
	}
	specs := make(map[string]string, len(manifest.Isolation))
	for _, test := range manifest.Isolation {
		if err := checkCase(test.ID, test.Features); err != nil {
			return err
		}
		if strings.TrimSpace(test.Adaptation) == "" {
			return fmt.Errorf("%s: missing isolation adaptation rationale", test.ID)
		}
		if previous, ok := specs[test.Source.Path]; ok {
			return fmt.Errorf("%s: isolation spec %s already selected by %s", test.ID, test.Source.Path, previous)
		}
		specs[test.Source.Path] = test.ID
		if err := checkSpan(test.Source, "isolation"); err != nil {
			return err
		}
		if err := checkSpan(test.Expected, "isolation-expected"); err != nil {
			return err
		}
		if !transcriptPair(test.Source.Path, ".spec", test.Expected.Path) {
			return fmt.Errorf("%s: isolation transcript %s does not belong to spec %s", test.ID, test.Expected.Path, test.Source.Path)
		}
		if test.Source.First != 1 || test.Source.Last != files[test.Source.Path].Lines {
			return fmt.Errorf("%s: isolation specs must be executed whole, including every permutation", test.ID)
		}
		if test.Expected.First != 1 || test.Expected.Last != files[test.Expected.Path].Lines {
			return fmt.Errorf("%s: isolation expected output must cover every line of its locked file", test.ID)
		}
		adapted = append(adapted, test.Source)
	}
	for _, excluded := range manifest.Unsupported {
		file, ok := files[excluded.Source.Path]
		if !ok || (file.Suite != "regression" && file.Suite != "isolation" && file.Suite != "recovery") {
			return fmt.Errorf("unsupported exclusion source")
		}
		if err := checkSpan(excluded.Source, file.Suite); err != nil {
			return err
		}
		if strings.TrimSpace(excluded.Reason) == "" || len(excluded.Capabilities) == 0 {
			return fmt.Errorf("exclusions require exact unsupported capabilities and a reason")
		}
		for _, capability := range excluded.Capabilities {
			if capability == "" || strings.TrimSpace(capability) != capability || features[capability] {
				return fmt.Errorf("cannot exclude required capability %q", capability)
			}
		}
		for _, span := range adapted {
			if span.Path == excluded.Source.Path && span.First <= excluded.Source.Last && excluded.Source.First <= span.Last {
				return fmt.Errorf("unsupported exclusion overlaps adapted source in %s", span.Path)
			}
		}
	}
	return nil
}

// regressionPairs checks file-level provenance in both directions. Each SQL file uses a single transcript within
// this case, but spans need not be paired one-to-one. This does not verify row or diagnostic positions.
func regressionPairs(test regressionCase) error {
	matched := make(map[string]string)
	for _, out := range test.Expected {
		var source string
		for _, src := range test.Sources {
			if transcriptPair(src.Path, ".sql", out.Path) {
				if source != "" && src.Path != source {
					return fmt.Errorf("%s: ambiguous regression transcript %s matches %s and %s", test.ID, out.Path, source, src.Path)
				}
				source = src.Path
			}
		}
		if source == "" {
			return fmt.Errorf("%s: regression transcript %s matches no selected SQL file", test.ID, out.Path)
		}
		if previous, ok := matched[source]; ok && previous != out.Path {
			return fmt.Errorf("%s: regression SQL file %s mixes transcripts %s and %s", test.ID, source, previous, out.Path)
		}
		matched[source] = out.Path
	}
	for _, src := range test.Sources {
		if _, ok := matched[src.Path]; !ok {
			return fmt.Errorf("%s: regression SQL file %s has no corresponding transcript", test.ID, src.Path)
		}
	}
	return nil
}

// transcriptPair matches a PostgreSQL test basename to its primary or numbered variant output.
// The caller checks both paths against their locked suites before matching.
func transcriptPair(source, suffix, expected string) bool {
	name, ok := strings.CutSuffix(path.Base(source), suffix)
	output, outOK := strings.CutSuffix(path.Base(expected), ".out")
	if !ok || !outOK || name == "" {
		return false
	}
	if output == name {
		return true
	}
	n, ok := strings.CutPrefix(output, name+"_")
	return ok && n != "" && strings.Trim(n, "0123456789") == ""
}

// missingRegions yields maximal, ascending one-based inclusive intervals not covered by the validated spans of
// one source file. It merges overlaps without allocating per line or reordering the caller's spans.
func missingRegions(lines int, spans []sourceSpan) iter.Seq2[int, int] {
	return func(yield func(int, int) bool) {
		byStart := func(a, b sourceSpan) int { return cmp.Compare(a.First, b.First) }
		ordered := spans
		if !slices.IsSortedFunc(ordered, byStart) {
			ordered = slices.Clone(spans)
			slices.SortFunc(ordered, byStart)
		}
		end := 0
		for _, span := range ordered {
			if span.First-1 > end && !yield(end+1, span.First-1) {
				return
			}
			end = max(end, span.Last)
		}
		if end < lines {
			yield(end+1, lines)
		}
	}
}

// gapCounts counts files examined, files containing a gap, and total missing lines in one inventory.
type gapCounts struct{ files, incomplete, lines int }

// corpusGaps accounts for classified sources and selected expected transcripts separately in a validated manifest.
// Excluding a source classifies no expected output. Alternate transcripts count as their own files, not as mandatory
// platform results. A non-nil visit receives each inclusive gap in lock-file and line order.
func corpusGaps(lock corpusLock, manifest caseManifest, visit func(string, string, int, int)) (sources, transcripts gapCounts) {
	covered := make(map[string][]sourceSpan)
	add := func(s sourceSpan) { covered[s.Path] = append(covered[s.Path], s) }
	for _, test := range manifest.Regression {
		for _, span := range test.Sources {
			add(span)
		}
		for _, span := range test.Expected {
			add(span)
		}
	}
	for _, test := range manifest.Isolation {
		add(test.Source)
		add(test.Expected)
	}
	for _, excluded := range manifest.Unsupported {
		add(excluded.Source)
	}
	for _, file := range lock.Files {
		count, label := &sources, "unclassified"
		switch file.Suite {
		case "support", "locale-expected":
			continue
		case "expected", "isolation-expected":
			count, label = &transcripts, "unselected-transcript"
		}
		count.files++
		before := count.lines
		for first, last := range missingRegions(file.Lines, covered[file.Path]) {
			count.lines += last - first + 1
			if visit != nil {
				visit(label, file.Path, first, last)
			}
		}
		if before != count.lines {
			count.incomplete++
		}
	}
	return sources, transcripts
}

// releaseGate reports source and transcript span coverage and always refuses release without the required backend evidence.
// With regions it prints each gap, distinguishing unclassified source from transcript lines outside selected spans.
func releaseGate(lock corpusLock, manifest caseManifest, regions bool) error {
	features := make(map[string]bool)
	for _, test := range manifest.Regression {
		for _, feature := range test.Features {
			features[feature] = true
		}
	}
	for _, test := range manifest.Isolation {
		for _, feature := range test.Features {
			features[feature] = true
		}
	}
	var missingFeatures []string
	for _, feature := range manifest.RequiredFeatures {
		if !features[feature] {
			missingFeatures = append(missingFeatures, feature)
		}
	}
	sort.Strings(missingFeatures)
	var visit func(string, string, int, int)
	if regions {
		visit = func(label, path string, first, last int) {
			fmt.Printf("%s %s:%d-%d\n", label, path, first, last)
		}
	}
	source, transcript := corpusGaps(lock, manifest, visit)
	fmt.Printf("BLOCKED: %d/%d upstream test files have unclassified source regions (%d lines).\n", source.incomplete, source.files, source.lines)
	fmt.Printf("Unselected regression/isolation transcript regions: %d/%d files (%d lines, including variants).\n",
		transcript.incomplete, transcript.files, transcript.lines)
	fmt.Printf("Required features without an adapted group: %s\n", strings.Join(missingFeatures, ", "))
	fmt.Println("Missing release evidence: production Iceflow adapter; Iceflow isolation histories; crash/restart/durability schedules; real Azure fencing/GC runs.")
	fmt.Println("The German and Russian locale SQL probes are PostgreSQL-only; no locale driver is covered end to end. Transitive shared data and harness dependency coverage remains incomplete.")
	fmt.Println("Source-line accounting is a discovery guard, not proof that every assertion or permutation has been ported.")
	return errConformanceBlocked
}
