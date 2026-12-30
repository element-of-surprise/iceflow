package adapter

import (
	"slices"
	"strconv"
	"strings"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	pg "github.com/pganalyze/pg_query_go/v6"
)

// BenchmarkPageCoverage measures checking independently bound fields against the same keys in reverse order.
// It excludes SQL parsing, schema binding, freezing and query execution.
func BenchmarkPageCoverage(b *testing.B) {
	for _, width := range []int{2, 64, 1024} {
		b.Run(strconv.Itoa(width), func(b *testing.B) {
			plan := &pb.QueryPlan{From: &pb.Relation{Source: &pb.Relation_Table{Table: &pb.Scan{}}}}
			for i := range width {
				plan.Select = append(plan.Select, &pb.Projection{Expression: fieldExpr(int32(i + 1))})
				plan.OrderBy = append(plan.OrderBy, &pb.Ordering{Expression: fieldExpr(int32(width - i))})
			}
			limit := uint64(1)
			b.ReportAllocs()
			for b.Loop() {
				if err := bindPage(plan, false, &limit, nil); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// TestProjection parses real PostgreSQL statements but gives the translator only the AST. Stable IDs are neither
// consecutive nor in ID order, and a refused later target must not leak the earlier projection.
func TestProjection(t *testing.T) {
	t.Parallel()
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}
	tests := []struct {
		name, sql string
		ids       []int32
		labels    []string
		unknown   bool
		wantErr   bool
	}{
		{"Success: star follows schema order", `SELECT * FROM items`, []int32{9, 2}, []string{"X", "x"}, false, false},
		{"Success: qualified star and quoted field", `SELECT items.*, items."X" FROM items`, []int32{9, 2, 9}, []string{"X", "x", "X"}, false, false},
		{"Success: quoted relation alias preserves source identity", `SELECT "I".*, x FROM items AS "I"`, []int32{9, 2, 2}, []string{"X", "x", "x"}, false, false},
		{"Success: nested stars retain positional IDs and labels", `SELECT v.*, v.b FROM (SELECT m.* FROM (SELECT * FROM items AS i(a,b)) m(first)) v(final)`, []int32{9, 2, 2}, []string{"final", "b", "b"}, false, false},
		{"Error: inner DISTINCT cannot be flattened", `SELECT v.* FROM (SELECT DISTINCT * FROM items) v`, nil, nil, false, true},
		{"Error: outer filter cannot use hidden input qualifier", `SELECT v.* FROM (SELECT * FROM items) v WHERE items.x=0`, nil, nil, false, true},
		{"Error: alias hides original relation qualifier", `SELECT items.* FROM items AS i`, nil, nil, false, true},
		{"Error: predicate alias is case sensitive", `SELECT x FROM items AS "I" WHERE i.x IS NULL`, nil, nil, false, true},
		{"Error: relation alias cannot rebind the source table", `SELECT items.x FROM other AS items`, nil, nil, false, true},
		{"Success: renamed input binds by schema order, not original spelling", `SELECT x FROM items AS i(x,y)`, []int32{9}, []string{"x"}, false, false},
		{"Success: qualified star preserves unaliased suffix", `SELECT i.* FROM items i("First")`, []int32{9, 2}, []string{"First", "x"}, false, false},
		{"Error: original name hidden", `SELECT "X" FROM items i(y)`, nil, nil, false, true},
		{"Error: renamed input collides with suffix", `SELECT i.x FROM items i(x)`, nil, nil, false, true},
		{"Error: more aliases than fields", `SELECT i.* FROM items i(a,b,c)`, nil, nil, false, true},
		{"Error: wrong qualifier on star", `SELECT "Items".* FROM items`, nil, nil, false, true},
		{"Error: DISTINCT ON is not whole-row distinct", `SELECT DISTINCT ON (x) * FROM items ORDER BY x`, nil, nil, false, true},
		{"Error: shadowed DISTINCT ON key does not determine the source tie-breaker", `SELECT DISTINCT ON (x) "X" AS x,items.x AS k FROM items ORDER BY x,items.x DESC`, nil, nil, false, true},
		{"Success: DISTINCT ON keys cover both fields despite alias shadowing", `SELECT DISTINCT ON (x,2) "X" AS x, items.x AS y FROM items ORDER BY 2,1`, []int32{9, 2}, []string{"x", "y"}, false, false},
		{"Error: hidden DISTINCT ON key would preserve identical outputs", `SELECT DISTINCT ON (x,"X") x FROM items`, nil, nil, false, true},
		{"Error: DISTINCT ON cannot ignore an explicit collation", `SELECT DISTINCT ON (x COLLATE "C") x FROM items`, nil, nil, false, true},
		{"Success: overflow-free arithmetic on a projected key", `SELECT DISTINCT ON (x) x,x-x FROM items ORDER BY 1 LIMIT 2`, []int32{2, 0}, []string{"x", "?column?"}, false, false},
		{"Error: DISTINCT ON refuses potentially overflowing arithmetic", `SELECT DISTINCT ON (x) x,x+1 FROM items`, nil, nil, false, true},
		{"Error: hidden nullable operand is not fixed by DISTINCT ON keys", `SELECT DISTINCT ON (x) x,"X"-"X" FROM items`, nil, nil, false, true},
		{"Success: unordered DISTINCT retains a nullable comparison", `SELECT DISTINCT x < 2 AS flag FROM items`, []int32{0}, []string{"flag"}, false, false},
		{"Success: DISTINCT page with a repeated literal label", `SELECT DISTINCT x, NULL::integer AS n, '' AS n FROM items ORDER BY x LIMIT 2`, []int32{2, 0, 0}, []string{"x", "n", "n"}, false, false},
		{"Error: DISTINCT literal does not expose an input sort key", `SELECT DISTINCT 1 AS n FROM items ORDER BY x`, nil, nil, false, true},
		{"Error: literal output cannot represent a DISTINCT ON key", `SELECT DISTINCT ON (x) 1 AS x FROM items`, nil, nil, false, true},
		{"Success: literal beside a DISTINCT ON key", `SELECT DISTINCT ON (2) NULL::integer AS n,x FROM items ORDER BY 2 LIMIT 2`, []int32{0, 2}, []string{"n", "x"}, false, false},
		{"Success: null test of a DISTINCT ON key", `SELECT DISTINCT ON (2) x IS NOT NULL AS p,x FROM items ORDER BY 2 LIMIT 2`, []int32{0, 2}, []string{"p", "x"}, false, false},
		{"Success: three-valued predicate fixed by both DISTINCT ON keys", `SELECT DISTINCT ON (x,"X") x,"X",NOT (x = 2 AND "X" = 3) AS p FROM items ORDER BY 1,2 LIMIT 2`, []int32{2, 9, 0}, []string{"x", "X", "p"}, false, false},
		{"Error: a nested predicate can vary on a hidden field", `SELECT DISTINCT ON (x) x,NOT (x = 2 AND "X" = 3) AS p FROM items`, nil, nil, false, true},
		{"Error: null test of a non-key field can differ within one group", `SELECT DISTINCT ON (x) x,"X" IS NULL FROM items`, nil, nil, false, true},
		{"Error: null test cannot substitute for the initial DISTINCT ON sort key", `SELECT DISTINCT ON (x) x,x IS NULL FROM items ORDER BY 2`, nil, nil, false, true},
		{"Error: constant ordinal is not a DISTINCT ON field", `SELECT DISTINCT ON (1) 7 AS n,x FROM items`, nil, nil, false, true},
		{"Success: DISTINCT orders the projected comparison", `SELECT DISTINCT x < 2 AS flag FROM items ORDER BY flag`, []int32{0}, []string{"flag"}, false, false},
		{"Error: ordered comparison cannot resolve operand ties", `SELECT DISTINCT x < 2 AS flag,x FROM items ORDER BY flag LIMIT 1`, nil, nil, false, true},
		{"Success: page distinct tuples by the returned predicate operand", `SELECT DISTINCT x, NOT (x < 2) AS flag FROM items ORDER BY 1 NULLS LAST OFFSET 1 LIMIT 2`, []int32{2, 0}, []string{"x", "flag"}, false, false},
		{"Error: DISTINCT page cannot order by an unprojected operand", `SELECT DISTINCT x < 2 AS flag FROM items ORDER BY items.x LIMIT 2`, nil, nil, false, true},
		{"Error: unordered predicate operand can distinguish DISTINCT page ties", `SELECT DISTINCT x, x < "X" AS flag FROM items ORDER BY x LIMIT 2`, nil, nil, false, true},
		{"Error: cannot ignore aggregate filter", `SELECT count(*) FILTER (WHERE x = 1) FROM items`, nil, nil, false, true},
		{"Success: explicit built-ins across grouped clauses", `SELECT pg_catalog.count(*) FROM items GROUP BY x HAVING pg_catalog.min(x) > 0 ORDER BY pg_catalog.max(x)`, []int32{0}, []string{"count"}, false, false},
		{"Success: order global group by output label and hidden extremum", `SELECT count(*) AS x FROM items ORDER BY x, max(items.x) DESC LIMIT 1`, []int32{0}, []string{"x"}, false, false},
		{"Error: qualified field cannot sort a global group", `SELECT count(*) AS x FROM items ORDER BY items.x`, nil, nil, false, true},
		{"Success: ordering alone establishes a group for a literal output", `SELECT 7 AS marker FROM items ORDER BY count(x) LIMIT 1`, []int32{0}, []string{"marker"}, false, false},
		{"Error: earlier free order key cannot accompany an ordering-only aggregate", `SELECT 7 AS marker FROM items ORDER BY x, count(*)`, nil, nil, false, true},
		{"Error: do not treat another schema's count as a built-in", `SELECT fixture.count(*) FROM items`, nil, nil, false, true},
		{"Error: quoted aggregate schema is case-sensitive", `SELECT "PG_CATALOG".count(*) FROM items`, nil, nil, false, true},
		{"Error: cannot ignore aggregate window", `SELECT count(*) OVER () FROM items`, nil, nil, false, true},
		{"Error: cannot mix aggregate and ungrouped field", `SELECT count(*), x FROM items`, nil, nil, false, true},
		{"Success: named integer before a global aggregate", `SELECT 7 AS marker, count(*) FROM items`, []int32{0, 0}, []string{"marker", "count"}, false, false},
		{"Success: named row literals with a field", `SELECT NULL AS n, x, 9007199254740993 AS n FROM items`, []int32{0, 2, 0}, []string{"n", "x", "n"}, false, false},
		{"Success: repeated implicit literal labels on a page", `SELECT x, NULL, '', false, 9007199254740993 FROM items ORDER BY x LIMIT 2`, []int32{2, 0, 0, 0, 0}, []string{"x", "?column?", "?column?", "?column?", "?column?"}, false, false},
		{"Success: literal casts use the final parsed type name", `SELECT 1::bigint, NULL::pg_catalog.int8, false::boolean, DATE '2000-02-29' FROM items`,
			[]int32{0, 0, 0, 0}, []string{"int8", "int8", "bool", "date"}, false, false},
		{"Error: implicit type label does not admit a field cast", `SELECT x::text FROM items`, nil, nil, false, true},
		{"Success: literal returned once per input field group", `SELECT 1 AS n FROM items GROUP BY x`, []int32{0}, []string{"n"}, false, false},
		{"Error: literal output cannot supply a grouping field", `SELECT 1 AS n FROM items GROUP BY 1`, nil, nil, false, true},
		{"Success: paged literal can shadow a qualified input sort key", `SELECT x, NULL AS "X" FROM items ORDER BY x, items."X" OFFSET 1 LIMIT 2`, []int32{2, 0}, []string{"x", "X"}, false, false},
		{"Error: output literal shadows unqualified input sort key", `SELECT 1 AS x FROM items ORDER BY x LIMIT 1`, nil, nil, false, true},
		{"Error: literal does not cover an unordered output field", `SELECT "X", 1 AS k FROM items ORDER BY x LIMIT 1`, nil, nil, false, true},
		{"Error: repeated sort keys do not cover the last field of a wide page",
			`SELECT ` + strings.Repeat(`x,`, 8) + `"X" FROM items ORDER BY ` + strings.Repeat(`x,`, 8) + `x LIMIT 1`, nil, nil, false, true},
		{"Error: later aggregate cannot legitimize an earlier field", `SELECT x, count(*) FROM items`, nil, nil, false, true},
		{"Error: field-independent target cannot legitimize an unknown function", `SELECT 7 AS marker, abs(x) FROM items`, nil, nil, false, true},
		{"Error: ungrouped output field", `SELECT "X", count(*) FROM items GROUP BY x`, nil, nil, false, true},
		{"Success: group by output-only alias", `SELECT x AS y FROM items GROUP BY y`, []int32{2}, []string{"y"}, false, false},
		{"Error: input name wins over a conflicting output alias", `SELECT x AS "X" FROM items GROUP BY "X"`, nil, nil, false, true},
		{"Error: qualified name cannot select output-only alias", `SELECT x AS y FROM items i GROUP BY i.y`, nil, nil, false, true},
		{"Error: different fields share grouping alias", `SELECT x AS y, "X" AS y FROM items GROUP BY y`, nil, nil, false, true},
		{"Error: grouping alias collides with default aggregate label", `SELECT count(*), x AS count FROM items GROUP BY count`, nil, nil, false, true},
		{"Success: group position selects renamed input field", `SELECT i.x AS y FROM items i GROUP BY 1`, []int32{2}, []string{"y"}, false, false},
		{"Error: group position refers to aggregate", `SELECT count(*), x FROM items GROUP BY 1, 2`, nil, nil, false, true},
		{"Error: group position outside select list", `SELECT x FROM items GROUP BY 2`, nil, nil, false, true},
		{"Error: grouping sets are not flat keys", `SELECT x, count(*) FROM items GROUP BY ROLLUP(x)`, nil, nil, false, true},
		{"Success: grouping references resolve before deduplication", `SELECT x AS k, count(*) FROM items i GROUP BY k, 1, i.x ORDER BY k LIMIT 2`, []int32{2, 0}, []string{"k", "count"}, false, false},
		{"Error: repeated grouping key cannot cover a different output", `SELECT x, "X" FROM items GROUP BY x, 1`, nil, nil, false, true},
		{"Error: group page misses an unprojected grouping key", `SELECT x, count(*) FROM items GROUP BY x, "X" ORDER BY x LIMIT 1`, nil, nil, false, true},
		{"Success: grouped page orders by unprojected key", `SELECT count(*) FROM items i GROUP BY i.x ORDER BY i.x LIMIT 2`, []int32{0}, []string{"count"}, false, false},
		{"Success: aggregate label hides unqualified grouping field", `SELECT count(*) AS x FROM items GROUP BY x ORDER BY x`, []int32{0}, []string{"x"}, false, false},
		{"Success: groups tied on the ranked output have identical counts", `SELECT count(*) AS x FROM items GROUP BY x ORDER BY x LIMIT 1`, []int32{0}, []string{"x"}, false, false},
		{"Success: hidden second group key cannot distinguish visible tuples", `SELECT x, 1 FROM items GROUP BY x, "X" ORDER BY x LIMIT 1`, []int32{2, 0}, []string{"x", "?column?"}, false, false},
		{"Success: literals need no ordering across groups", `SELECT 7 AS k FROM items GROUP BY x OFFSET 1 LIMIT 2`, []int32{0}, []string{"k"}, false, false},
		{"Error: ambiguous aggregate and grouping labels", `SELECT x, count(*) AS x FROM items GROUP BY x ORDER BY x`, nil, nil, false, true},
		{"Success: identical counts share a sort label", `SELECT count(*) AS n, pg_catalog.count(*) AS n FROM items GROUP BY x ORDER BY n, x`, []int32{0, 0}, []string{"n", "n"}, false, false},
		{"Success: identical bound field aggregates share a sort label", `SELECT max(x) AS n, max(items.x) AS n FROM items GROUP BY x ORDER BY n`, []int32{0, 0}, []string{"n", "n"}, false, false},
		{"Error: different aggregate modifiers make the label ambiguous", `SELECT count(x) AS n, count(DISTINCT x) AS n FROM items GROUP BY x ORDER BY n`, nil, nil, false, true},
		{"Error: normalized null literals cannot establish label equivalence", `SELECT count(NULL) AS n, count(NULL::integer) AS n FROM items GROUP BY x ORDER BY n`, nil, nil, false, true},
		{"Error: grouped order cannot use ungrouped field", `SELECT count(*) FROM items GROUP BY x ORDER BY "X"`, nil, nil, false, true},
		{"Success: ordinal aggregate order with explicit tie breaker", `SELECT x, count(*) AS n FROM items GROUP BY x ORDER BY 2, x LIMIT 1`, []int32{2, 0}, []string{"x", "n"}, false, false},
		{"Success: order groups by an unprojected count", `SELECT x FROM items GROUP BY x ORDER BY count(DISTINCT "X"), x`, []int32{2}, []string{"x"}, false, false},
		{"Error: unprojected order aggregate still checks its input", `SELECT x FROM items GROUP BY x ORDER BY count(missing)`, nil, nil, false, true},
		{"Success: count only in HAVING", `SELECT x FROM items GROUP BY x HAVING 1 < count(*)`, []int32{2}, []string{"x"}, false, false},
		{"Success: compare a grouping key to an aggregate", `SELECT x FROM items GROUP BY x HAVING x < max("X")`, []int32{2}, []string{"x"}, false, false},
		{"Success: compare signed extrema at their literal width", `SELECT x FROM items GROUP BY x HAVING min(2) < max(3)`, []int32{2}, []string{"x"}, false, false},
		{"Error: extrema cannot infer a result type from bare NULL", `SELECT min(NULL) FROM items`, nil, nil, false, true},
		{"Error: default text collation cannot bind a literal extremum", `SELECT max('x'::text) FROM items`, nil, nil, false, true},
		{"Success: binary text literal extrema", `SELECT max(DISTINCT 'x'::text COLLATE pg_catalog."C"), min(NULL::text COLLATE pg_catalog."C") FROM items`, []int32{0, 0}, []string{"max", "min"}, false, false},
		{"Error: a binary collation cannot apply to an integer", `SELECT min(1 COLLATE pg_catalog."C") FROM items`, nil, nil, false, true},
		{"Error: a text literal cannot select an unchecked collation", `SELECT max('x'::text COLLATE fixture."C") FROM items`, nil, nil, false, true},
		{"Error: aggregate comparison needs a grouped field", `SELECT x FROM items GROUP BY x HAVING max(x) = "X"`, nil, nil, false, true},
		{"Error: implicit group has no key for an aggregate comparison", `SELECT count(*) FROM items HAVING max(x) = x`, nil, nil, false, true},
		{"Success: grouping key and aggregate over a non-key", `SELECT x FROM items GROUP BY x HAVING x IN (1, 2) AND max("X") > 0`, []int32{2}, []string{"x"}, false, false},
		{"Error: ungrouped field in membership", `SELECT x FROM items GROUP BY x HAVING x IN (1, "X")`, nil, nil, false, true},
		{"Error: output alias is not a HAVING field", `SELECT x AS y FROM items GROUP BY y HAVING y IS NULL`, nil, nil, false, true},
		{"Error: aggregate cannot legitimize an ungrouped target", `SELECT x FROM items HAVING count(*) > 1`, nil, nil, false, true},
		{"Success: integer literal comparison on the implicit group", `SELECT 1 AS one FROM items HAVING 1 < 2`, []int32{0}, []string{"one"}, false, false},
		{"Success: text and null literal targets on the implicit group", `SELECT '' AS s, NULL AS s FROM items HAVING true`, []int32{0, 0}, []string{"s", "s"}, false, false},
		{"Success: explicit temporal literals", `SELECT DATE '1969-12-31' AS d,NULL::pg_catalog.time AS t FROM items`, []int32{0, 0}, []string{"d", "t"}, false, false},
		{"Success: explicit text literals", `SELECT ''::pg_catalog.text AS s,NULL::text AS s FROM items`, []int32{0, 0}, []string{"s", "s"}, false, false},
		{"Error: text cast cannot stringify a column", `SELECT x::text AS s FROM items`, nil, nil, false, true},
		{"Error: text cast cannot stringify a number", `SELECT 42::text AS s FROM items`, nil, nil, false, true},
		{"Error: text type from another schema", `SELECT NULL::fixture.text AS s FROM items`, nil, nil, false, true},
		{"Error: temporal target cannot cast a field", `SELECT x::date AS d FROM items`, nil, nil, false, true},
		{"Error: noncatalog temporal type", `SELECT NULL::fixture.time AS t FROM items`, nil, nil, false, true},
		{"Error: UUID cast cannot normalize alternate spelling", `SELECT 'AB800203-0405-0607-0809-0A0B0C0D0EFF'::uuid AS u FROM items`, nil, nil, false, true},
		{"Error: cannot infer UUID from two unknown literals", `SELECT x FROM items WHERE '00000000-0000-0000-0000-000000000000' = NULL`, nil, nil, false, true},
		{"Error: clock precision would round", `SELECT '12:03:04.555'::time(2) AS t FROM items`, nil, nil, false, true},
		{"Error: instant has no explicit zone", `SELECT TIMESTAMPTZ '2000-01-01 00:00:00' AS t FROM items`, nil, nil, false, true},
		{"Success: leap day ends at the following midnight", `SELECT TIMESTAMP '2000-02-29 24:00:00.000' AS t FROM items`, []int32{0}, []string{"t"}, false, false},
		{"Error: nonzero fraction after end of day", `SELECT TIMESTAMP '2000-02-29 24:00:00.000001' AS t FROM items`, nil, nil, false, true},
		{"Error: local midnight outside supported years before offset", `SELECT TIMESTAMPTZ '9999-12-31 24:00:00+01' AS t FROM items`, nil, nil, false, true},
		{"Error: instant offset exceeds fifteen hours fifty-nine minutes", `SELECT TIMESTAMPTZ '1970-01-01 00:00:00+16:00' AS t FROM items`, nil, nil, false, true},
		{"Error: instant offset minute would normalize", `SELECT TIMESTAMPTZ '1970-01-01 00:00:00-01:60' AS t FROM items`, nil, nil, false, true},
		{"Error: short offset hour exceeds bound", `SELECT TIMESTAMPTZ '1970-01-01 00:00:00+16' AS t FROM items`, nil, nil, false, true},
		{"Error: compact offset minute exceeds bound", `SELECT TIMESTAMPTZ '1970-01-01 00:00:00-0460' AS t FROM items`, nil, nil, false, true},
		{"Success: compact three-digit offset ends in two minute digits", `SELECT TIMESTAMPTZ '1970-01-01 00:00:00+053' AS t FROM items`, []int32{0}, []string{"t"}, false, false},
		{"Error: compact offset with a single hour digit exceeds minute range", `SELECT TIMESTAMPTZ '1970-01-01 00:00:00+160' AS t FROM items`, nil, nil, false, true},
		{"Error: offset second would normalize", `SELECT TIMESTAMPTZ '1970-01-01 00:00:00-03:30:60' AS t FROM items`, nil, nil, false, true},
		{"Success: explicit offset has one-digit minutes and seconds", `SELECT TIMESTAMPTZ '1970-01-01 00:00:00+00:2:1' AS t FROM items`, []int32{0}, []string{"t"}, false, false},
		{"Error: offset lacks seconds after delimiter", `SELECT TIMESTAMPTZ '1970-01-01 00:00:00+00:00:' AS t FROM items`, nil, nil, false, true},
		{"Error: compact offsets cannot encode seconds", `SELECT TIMESTAMPTZ '1970-01-01 00:00:00+010203' AS t FROM items`, nil, nil, false, true},
		{"Error: UTC instant precedes year one", `SELECT TIMESTAMPTZ '0001-01-01 00:00:00+00:01' AS t FROM items`, nil, nil, false, true},
		{"Error: UTC instant exceeds year 9999", `SELECT TIMESTAMPTZ '9999-12-31 23:59:59-00:01' AS t FROM items`, nil, nil, false, true},
		{"Error: wall timestamp must not discard a zone", `SELECT TIMESTAMP '2000-01-01 00:00:00Z' AS t FROM items`, nil, nil, false, true},
		{"Error: timestamp would round", `SELECT TIMESTAMP '2000-01-01 00:00:00.0000005' AS t FROM items`, nil, nil, false, true},
		{"Error: timestamp type modifier", `SELECT '2000-01-01 00:00:00.123'::timestamp(1) AS t FROM items`, nil, nil, false, true},
		{"Error: comparison cannot assume wall timestamp is UTC", `SELECT x FROM items WHERE NULL::timestamp = NULL::timestamptz`, nil, nil, false, true},
		{"Error: numeric target cannot be rounded to bigint", `SELECT 2147483648.5 AS n FROM items HAVING true`, nil, nil, false, true},
		{"Success: widen integer literal for bigint comparison", `SELECT count(*) FROM items HAVING 1 < 2147483648`, []int32{0}, []string{"count"}, false, false},
		{"Success: exact bigint constants in WHERE", `SELECT x FROM items WHERE 9007199254740992 <> 9007199254740993`, []int32{2}, []string{"x"}, false, false},
		{"Success: Boolean literal types a null peer", `SELECT x FROM items WHERE NULL IS DISTINCT FROM false`, []int32{2}, []string{"x"}, false, false},
		{"Success: explicit Boolean types two nulls", `SELECT x FROM items WHERE NULL IS NOT DISTINCT FROM NULL::boolean`, []int32{2}, []string{"x"}, false, false},
		{"Success: typed Boolean ordering", `SELECT x FROM items WHERE false::boolean < true`, []int32{2}, []string{"x"}, false, false},
		{"Success: bigint literal types a null peer", `SELECT count(*) FROM items HAVING -9223372036854775808 > NULL`, []int32{0}, []string{"count"}, false, false},
		{"Error: two untyped nulls have no supported comparison type", `SELECT x FROM items WHERE NULL = NULL`, nil, nil, false, true},
		{"Success: right date types a bare calendar literal", `SELECT x FROM items WHERE '1969-12-31' < DATE '1970-01-01'`, []int32{2}, []string{"x"}, false, false},
		{"Success: clock types an unknown peer", `SELECT count(*) FROM items HAVING NULL IS DISTINCT FROM TIME '00:00:00'`, []int32{0}, []string{"count"}, false, false},
		{"Error: clock and calendar casts differ", `SELECT x FROM items WHERE NULL::time = NULL::date`, nil, nil, false, true},
		{"Error: clock cannot coerce an integer", `SELECT x FROM items WHERE 0 = TIME '00:00:00'`, nil, nil, false, true},
		{"Error: Boolean literal does not coerce an integer", `SELECT x FROM items WHERE true = 1`, nil, nil, false, true},
		{"Success: literal comparison on keyed groups", `SELECT x FROM items GROUP BY x HAVING 2 > 1`, []int32{2}, []string{"x"}, false, false},
		{"Error: no numeric-to-bigint rounding in WHERE", `SELECT x FROM items WHERE 1.5 < 2147483648`, nil, nil, false, true},
		{"Error: decimal global comparison cannot be rounded", `SELECT count(*) FROM items HAVING 1.0 < 2147483648`, nil, nil, false, true},
		{"Error: global comparison exceeds bigint range", `SELECT count(*) FROM items HAVING 1 < 9223372036854775808`, nil, nil, false, true},
		{"Success: global null test on comparison", `SELECT count(*) FROM items HAVING (NULL <> 2) IS NULL`, []int32{0}, []string{"count"}, false, false},
		{"Success: nested null tests on nullable predicate", `SELECT x FROM items WHERE ((x > 0) IS NULL) IS NOT NULL`, []int32{2}, []string{"x"}, false, false},
		{"Error: grouping does not make an ungrouped predicate nullable", `SELECT count(*) FROM items HAVING (x > 0) IS NULL`, nil, nil, false, true},
		{"Error: nested null tests exceed predicate depth", `SELECT x FROM items WHERE ` + strings.Repeat("(", 9) + `true` + strings.Repeat(") IS NULL", 9), nil, nil, false, true},
		{"Error: constant projection cannot legitimize an ungrouped HAVING input", `SELECT 1 AS one FROM items HAVING x > 1`, nil, nil, false, true},
		{"Error: no alias substitution in HAVING", `SELECT count(*) AS n FROM items HAVING n > 1`, nil, nil, false, true},
		{"Error: no nested HAVING aggregate", `SELECT count(*) FROM items HAVING max(min(x)) > 1`, nil, nil, false, true},
		{"Error: no narrowing HAVING literal", `SELECT count(*) FROM items HAVING count(*) < 2.5`, nil, nil, false, true},
		{"Error: HAVING cannot hide a free row inside OR", `SELECT count(*) FROM items HAVING count(*) = 0 OR x IS NULL`, nil, nil, false, true},
		{"Error: aggregate predicate and WHERE share budget", `SELECT count(*) FROM items WHERE ` + strings.Repeat("x IS NULL OR ", 30) + "x IS NULL HAVING count(*) = 0", nil, nil, false, true},
		{"Success: COUNT with a typed constant", `SELECT count(1), count(DISTINCT false) FROM items`, []int32{0, 0}, []string{"count", "count"}, false, false},
		{"Success: COUNT of explicitly typed literals", `SELECT count(DATE '2000-02-29'), count(DISTINCT NULL::uuid) FROM items`, []int32{0, 0}, []string{"count", "count"}, false, false},
		{"Error: COUNT cannot ignore an invalid date cast", `SELECT count(DATE '2001-02-29') FROM items`, nil, nil, false, true},
		{"Success: COUNT preserves empty text and typed NULL", `SELECT count(DISTINCT ''::pg_catalog.text), count(NULL::text) FROM items`, []int32{0, 0}, []string{"count", "count"}, false, false},
		{"Error: COUNT cannot stringify an integer", `SELECT count(1::text) FROM items`, nil, nil, false, true},
		{"Error: COUNT cannot discard a column cast", `SELECT count(x::date) FROM items`, nil, nil, false, true},
		{"Error: COUNT cannot narrow a PostgreSQL numeric", `SELECT count(9223372036854775808) FROM items`, nil, nil, false, true},
		{"Error: explicit int4 cast does not hide overflow", `SELECT count(2147483648::int4) FROM items`, nil, nil, false, true},
		{"Error: explicit bigint cast does not round fractions", `SELECT count(1.5::bigint) FROM items`, nil, nil, false, true},
		{"Error: explicit bigint cast cannot convert text", `SELECT count('1'::bigint) FROM items`, nil, nil, false, true},
		{"Error: COUNT cannot treat a decimal as bigint", `SELECT count(1.0) FROM items`, nil, nil, false, true},
		{"Error: no implicit literal coercion for COUNT", `SELECT count('1') FROM items`, nil, nil, false, true},
		{"Error: COUNT does not accept arbitrary expressions", `SELECT count(x+1) FROM items`, nil, nil, false, true},
		{"Success: bigint field plus int32 literal", `SELECT x + 1 AS n FROM items`, []int32{0}, []string{"n"}, false, false},
		{"Success: explicit bigint width on either side", `SELECT 1::bigint - x AS a, x - 1::bigint AS b FROM items`, []int32{0, 0}, []string{"a", "b"}, false, false},
		{"Success: COALESCE retains the implicit or explicit label", `SELECT COALESCE(NULL,x), COALESCE(x,1::bigint) AS n FROM items`, []int32{0, 0}, []string{"coalesce", "n"}, false, false},
		{"Success: order by fallback instead of the shadowed input", `SELECT coalesce("X",x) AS x FROM items ORDER BY x DESC NULLS LAST LIMIT 2`, []int32{0}, []string{"x"}, false, false},
		{"Success: repeated fallback binds inputs despite a shadowing label", `SELECT coalesce("X",x) AS x FROM items ORDER BY coalesce(items."X",x) DESC LIMIT 2`, []int32{0}, []string{"x"}, false, false},
		{"Error: reversed fallback is not the selected result", `SELECT coalesce("X",x) FROM items ORDER BY coalesce(x,"X")`, nil, nil, false, true},
		{"Error: an output alias cannot supply a fallback operand", `SELECT coalesce("X",x) AS n FROM items ORDER BY coalesce(n,x)`, nil, nil, false, true},
		{"Success: order by overflow-free arithmetic alias", `SELECT x-x AS x FROM items ORDER BY x DESC NULLS LAST LIMIT 2`, []int32{0}, []string{"x"}, false, false},
		{"Success: subtract field from negative one", `SELECT DISTINCT (-1)::bigint-x AS n FROM items ORDER BY n LIMIT 2`, []int32{0}, []string{"n"}, false, false},
		{"Error: subtracting negative one from field can overflow", `SELECT DISTINCT x-(-1)::bigint AS n FROM items ORDER BY n LIMIT 2`, nil, nil, false, true},
		{"Success: repeated difference uses the input under a shadowing label", `SELECT x-x AS x FROM items ORDER BY items.x-x DESC LIMIT 2`, []int32{0}, []string{"x"}, false, false},
		{"Error: repeated arithmetic can still overflow on skipped rows", `SELECT x+1::bigint FROM items ORDER BY x+1::bigint LIMIT 0`, nil, nil, false, true},
		{"Error: different overflow-free operation is not the selected result", `SELECT x-x FROM items ORDER BY x*0::bigint`, nil, nil, false, true},
		{"Success: ordinal distinguishes arithmetic from identically named field", `SELECT x AS n, x-x AS n FROM items ORDER BY 2,1 LIMIT 2`, []int32{2, 0}, []string{"n", "n"}, false, false},
		{"Error: equal arithmetic outputs do not order projected inputs", `SELECT x, x-x AS n FROM items ORDER BY n LIMIT 2`, nil, nil, false, true},
		{"Success: identity arithmetic orders its nullable input", `SELECT x, 0+x AS n FROM items ORDER BY n LIMIT 2`, []int32{2, 0}, []string{"x", "n"}, false, false},
		{"Success: reversing the signed domain preserves nullable input ties", `SELECT x, (-1)::bigint-x AS n FROM items ORDER BY n DESC LIMIT 2`, []int32{2, 0}, []string{"x", "n"}, false, false},
		{"Success: repeated fallback orders its nullable input", `SELECT x, coalesce(x,items.x) AS n FROM items ORDER BY n LIMIT 2`, []int32{2, 0}, []string{"x", "n"}, false, false},
		{"Error: integer quotient does not determine its input", `SELECT x, x/2 AS n FROM items ORDER BY n LIMIT 2`, nil, nil, false, true},
		{"Error: identity on a different field does not order the output", `SELECT x, "X"-0 AS n FROM items ORDER BY n LIMIT 2`, nil, nil, false, true},
		{"Error: potentially overflowing arithmetic is not an output sort key", `SELECT x+1::bigint AS n FROM items ORDER BY 1 LIMIT 0`, nil, nil, false, true},
		{"Success: DISTINCT arithmetic ordinal orders the computed value", `SELECT DISTINCT x-x AS n FROM items ORDER BY 1`, []int32{0}, []string{"n"}, false, false},
		{"Error: DISTINCT arithmetic cannot substitute a different operator", `SELECT DISTINCT x+0::bigint FROM items ORDER BY x-0::bigint`, nil, nil, false, true},
		{"Success: ordinal identifies fallback despite duplicate labels", `SELECT x AS n, coalesce(NULL,x) AS n FROM items ORDER BY 2,1 LIMIT 2`, []int32{2, 0}, []string{"n", "n"}, false, false},
		{"Success: NULL first fallback orders its other operand", `SELECT x, coalesce(NULL,x) AS n FROM items ORDER BY n LIMIT 2`, []int32{2, 0}, []string{"x", "n"}, false, false},
		{"Success: NULL last fallback orders its other operand", `SELECT x, coalesce(x,NULL::bigint) AS n FROM items ORDER BY 2 OFFSET 1`, []int32{2, 0}, []string{"x", "n"}, false, false},
		{"Error: non-NULL fallback can tie two different field values", `SELECT x, coalesce(x,1::bigint) AS n FROM items ORDER BY n LIMIT 2`, nil, nil, false, true},
		{"Error: ordering a fallback does not order its projected operand", `SELECT x, coalesce("X",x) AS n FROM items ORDER BY n LIMIT 2`, nil, nil, false, true},
		{"Error: two fallbacks cannot share a sort label", `SELECT coalesce("X",x) AS n, coalesce(x,"X") AS n FROM items ORDER BY n`, nil, nil, false, true},
		{"Success: DISTINCT page orders by projected fallback position", `SELECT DISTINCT coalesce("X",x) FROM items ORDER BY 1 LIMIT 2`, []int32{0}, []string{"coalesce"}, false, false},
		{"Error: DISTINCT fallback cannot substitute reversed operands", `SELECT DISTINCT coalesce("X",x) FROM items ORDER BY coalesce(x,"X")`, nil, nil, false, true},
		{"Error: DISTINCT fallback sort cannot change a literal", `SELECT DISTINCT coalesce(x,1::bigint) FROM items ORDER BY coalesce(x,2::bigint)`, nil, nil, false, true},
		{"Success: unordered DISTINCT of nullable COALESCE", `SELECT DISTINCT COALESCE("X",x) FROM items`, []int32{0}, []string{"coalesce"}, false, false},
		{"Error: DISTINCT ON cannot choose a fallback value", `SELECT DISTINCT ON (x) COALESCE(x,"X") FROM items`, nil, nil, false, true},
		{"Success: integer fallback determined by projected key", `SELECT DISTINCT ON (2) COALESCE(x,7::bigint),x FROM items ORDER BY 2 LIMIT 2`, []int32{0, 2}, []string{"coalesce", "x"}, false, false},
		{"Success: both fallback fields are projected keys", `SELECT DISTINCT ON (x,"X") x,"X",COALESCE(x,"X") FROM items ORDER BY 2,1 LIMIT 2`, []int32{2, 9, 0}, []string{"x", "X", "coalesce"}, false, false},
		{"Error: projected key does not fix a hidden fallback", `SELECT DISTINCT ON (x) x,COALESCE(x,"X") FROM items`, nil, nil, false, true},
		{"Error: fallback cannot substitute for the initial key order", `SELECT DISTINCT ON (x) x,COALESCE(x,7::bigint) FROM items ORDER BY 2`, nil, nil, false, true},
		{"Success: ordered DISTINCT retains a computed fallback", `SELECT DISTINCT x, COALESCE(x,"X") FROM items ORDER BY x`, []int32{2, 0}, []string{"x", "coalesce"}, false, false},
		{"Success: DISTINCT can page by its literal fallback", `SELECT DISTINCT COALESCE(x,7::bigint) AS k FROM items ORDER BY k LIMIT 2`, []int32{0}, []string{"k"}, false, false},
		{"Success: page DISTINCT with fallback and overflow-free arithmetic", `SELECT DISTINCT x, COALESCE(x,9::bigint) AS n, x-x AS n FROM items ORDER BY x LIMIT 2`, []int32{2, 0, 0}, []string{"x", "n", "n"}, false, false},
		{"Error: unordered fallback can distinguish DISTINCT page ties", `SELECT DISTINCT x, COALESCE(x,"X") FROM items ORDER BY x LIMIT 2`, nil, nil, false, true},
		{"Error: arithmetic overflow may not be masked by a DISTINCT page", `SELECT DISTINCT x, x+1::bigint AS n FROM items ORDER BY x LIMIT 0`, nil, nil, false, true},
		{"Error: COALESCE does not silently widen", `SELECT COALESCE(x,1) FROM items`, nil, nil, false, true},
		{"Error: page does not order the COALESCE input", `SELECT COALESCE(x,1::bigint) FROM items LIMIT 2`, nil, nil, false, true},
		{"Error: page omits the fallback field from its order", `SELECT COALESCE(x,"X") FROM items ORDER BY x LIMIT 1`, nil, nil, false, true},
		{"Error: third COALESCE operand cannot be dropped", `SELECT COALESCE(x,NULL,x) FROM items`, nil, nil, false, true},
		{"Success: explicit int4 minus bigint", `SELECT 1::integer - x AS n FROM items`, []int32{0}, []string{"n"}, false, false},
		{"Error: a cast column is not an integer literal", `SELECT x::bigint - x AS n FROM items`, nil, nil, false, true},
		{"Error: arithmetic cannot round a numeric literal", `SELECT 2147483648.5 - x AS n FROM items`, nil, nil, false, true},
		{"Error: arithmetic requires an input field", `SELECT 2 * 1 AS n FROM items`, nil, nil, false, true},
		{"Success: arithmetic keeps duplicate default labels", `SELECT x + x, x - x FROM items`, []int32{0, 0}, []string{"?column?", "?column?"}, false, false},
		{"Success: projected comparison and null test keep duplicate labels", `SELECT x < 3 AS p, x IS NULL AS p FROM items`, []int32{0, 0}, []string{"p", "p"}, false, false},
		{"Success: null tests retain duplicate implicit labels", `SELECT x IS NULL, x IS NOT NULL FROM items ORDER BY x LIMIT 2`,
			[]int32{0, 0}, []string{"?column?", "?column?"}, false, false},
		{"Success: comparisons retain duplicate implicit labels", `SELECT x < 3, x IS DISTINCT FROM NULL FROM items ORDER BY x LIMIT 2`,
			[]int32{0, 0}, []string{"?column?", "?column?"}, false, false},
		{"Error: NULLIF is not an unnamed comparison", `SELECT x, NULLIF(x,3) FROM items`, nil, nil, false, true},
		{"Error: symmetric range page omits the upper bound field", `SELECT x BETWEEN SYMMETRIC 1 AND "X" FROM items ORDER BY x LIMIT 2`, nil, nil, false, true},
		{"Success: unlabeled connectives retain duplicate PostgreSQL labels", `SELECT NOT (x IS NULL), x IS NULL OR x > 0 FROM items`,
			[]int32{0, 0}, []string{"?column?", "?column?"}, false, false},
		{"Error: predicate cannot refer to a preceding alias", `SELECT x AS y, y IS NULL AS p FROM items`, nil, nil, false, true},
		{"Error: budget shared with filter", `SELECT x IS NULL AS p FROM items WHERE ` + strings.Repeat("x IS NULL OR ", 30) + "x IS NULL", nil, nil, false, true},
		{"Success: arithmetic label does not hide a qualified input", `SELECT x - x AS x FROM items ORDER BY items.x`, []int32{0}, []string{"x"}, false, false},
		{"Error: unsafe arithmetic label shadows the unqualified input", `SELECT x + x AS x FROM items ORDER BY x`, nil, nil, false, true},
		{"Success: order by total arithmetic result position", `SELECT x - x AS n FROM items ORDER BY 1`, []int32{0}, []string{"n"}, false, false},
		{"Success: null-test label shadows sortable input", `SELECT x IS NULL AS x FROM items ORDER BY x LIMIT 2`, []int32{0}, []string{"x"}, false, false},
		{"Success: null-test ordinal with field tie breaker", `SELECT x, x IS NOT NULL AS p FROM items ORDER BY 2,1 LIMIT 2`, []int32{2, 0}, []string{"x", "p"}, false, false},
		{"Error: null-test key does not order distinct input values", `SELECT x, x IS NULL AS p FROM items ORDER BY 2 LIMIT 2`, nil, nil, false, true},
		{"Success: DISTINCT page orders projected null-test key", `SELECT DISTINCT x IS NULL AS p FROM items ORDER BY p LIMIT 1`, []int32{0}, []string{"p"}, false, false},
		{"Success: repeated predicate binds its input rather than its output alias", `SELECT DISTINCT x IS NULL AS x FROM items ORDER BY x IS NULL LIMIT 1`, []int32{0}, []string{"x"}, false, false},
		{"Error: output alias cannot be an operand of the repeated predicate", `SELECT DISTINCT x IS NULL AS p FROM items ORDER BY p IS NULL`, nil, nil, false, true},
		{"Error: reversed null-test polarity is not the selected expression", `SELECT DISTINCT x IS NULL FROM items ORDER BY x IS NOT NULL`, nil, nil, false, true},
		{"Error: DISTINCT page cannot split unordered input values", `SELECT DISTINCT x, x IS NULL AS p FROM items ORDER BY 2 LIMIT 1`, nil, nil, false, true},
		{"Success: ordering does not expose a hidden input", `SELECT x IS NULL AS p FROM items ORDER BY "X"`, []int32{0}, []string{"p"}, false, false},
		{"Success: page orders the input of both null tests", `SELECT x IS NULL AS x, x IS NOT NULL AS p FROM items ORDER BY items.x OFFSET 2 LIMIT 1`, []int32{0, 0}, []string{"x", "p"}, false, false},
		{"Error: page does not order the input of its null test", `SELECT x IS NULL AS p FROM items ORDER BY "X" LIMIT 1`, nil, nil, false, true},
		{"Success: both equality inputs ordered", `SELECT x = "X" AS p FROM items ORDER BY "X", x OFFSET 1`, []int32{0}, []string{"p"}, false, false},
		{"Success: null-safe comparison needs no sort key for NULL", `SELECT x IS DISTINCT FROM NULL AS p FROM items ORDER BY x LIMIT 1`, []int32{0}, []string{"p"}, false, false},
		{"Error: omitted right equality input", `SELECT x <> "X" AS p FROM items ORDER BY x LIMIT 1`, nil, nil, false, true},
		{"Success: ordered comparison with a literal first", `SELECT 4 >= x AS p FROM items ORDER BY x LIMIT 1`, []int32{0}, []string{"p"}, false, false},
		{"Error: omitted left comparison input", `SELECT x < "X" AS p FROM items ORDER BY "X" LIMIT 1`, nil, nil, false, true},
		{"Success: null test on a covered comparison", `SELECT (x > 0) IS NULL AS p FROM items ORDER BY x LIMIT 1`, []int32{0}, []string{"p"}, false, false},
		{"Error: null test hides an unordered peer", `SELECT (x > "X") IS NULL FROM items ORDER BY x LIMIT 1`, nil, nil, false, true},
		{"Error: DISTINCT cannot order by a hidden input", `SELECT DISTINCT x FROM items ORDER BY "X"`, nil, nil, false, true},
		{"Error: hidden sort key alone does not establish a deterministic page", `SELECT x FROM items ORDER BY "X" LIMIT 1`, nil, nil, false, true},
		{"Success: signed field divisor", `SELECT x / x AS n FROM items`, []int32{0}, []string{"n"}, false, false},
		{"Success: order by safe integer quotient", `SELECT DISTINCT x / -2 AS n FROM items ORDER BY n`, []int32{0}, []string{"n"}, false, false},
		{"Error: unsafe quotient sort key", `SELECT x / -1 AS n FROM items ORDER BY n`, nil, nil, false, true},
		{"Error: unknown aggregate", `SELECT avg(x) FROM items`, nil, nil, false, true},
		{"Error: bigint SUM cannot narrow the PostgreSQL numeric result", `SELECT sum(x) FROM items`, nil, nil, false, true},
		{"Success: bigint SUM with exact fixed result", `SELECT sum(DISTINCT x)::numeric(38) FROM items`, []int32{0}, []string{"sum"}, false, false},
		{"Success: order groups by decimal SUM result", `SELECT sum(x)::numeric(38,0) AS total FROM items GROUP BY "X" ORDER BY total`, []int32{0}, []string{"total"}, false, false},
		{"Error: narrower numeric SUM cast", `SELECT sum(x)::numeric(19,0) FROM items`, nil, nil, false, true},
		{"Error: rescaled numeric SUM cast", `SELECT sum(x)::numeric(38,1) FROM items`, nil, nil, false, true},
		{"Error: extrema require a column", `SELECT min(*) FROM items`, nil, nil, false, true},
		{"Error: even built-in binary collation cannot apply to integer", `SELECT min(x COLLATE pg_catalog."C") FROM items`, nil, nil, false, true},
		{"Success: aggregate DISTINCT on bigint maximum", `SELECT max(DISTINCT x) FROM items`, []int32{0}, []string{"max"}, false, false},
		{"Error: DISTINCT cannot narrow a bigint sum", `SELECT sum(DISTINCT x) FROM items`, nil, nil, false, true},
		{"Error: schema-qualified column", `SELECT fixture.items.x FROM items`, nil, nil, false, true},
		{"Success: repeated labels and quoted column", `SELECT x, "X" AS x FROM items`, []int32{2, 9}, []string{"x", "x"}, false, false},
		{"Error: missing second column", `SELECT x, missing FROM items`, nil, nil, false, true},
		{"Error: unknown field on recognized target", `SELECT x FROM items`, nil, nil, true, true},
		{"Success: synonymous repeated output label", `SELECT x, x FROM items ORDER BY x`, []int32{2, 2}, []string{"x", "x"}, false, false},
		{"Error: ambiguous output label", `SELECT x, "X" AS x FROM items ORDER BY x`, nil, nil, false, true},
		{"Success: input-only sort key", `SELECT x FROM items ORDER BY "X"`, []int32{2}, []string{"x"}, false, false},
		{"Success: qualified input unaffected by output rename", `SELECT x AS y FROM items ORDER BY items.x`, []int32{2}, []string{"y"}, false, false},
		{"Success: projected input name when no output label matches", `SELECT x AS y FROM items i ORDER BY x`, []int32{2}, []string{"y"}, false, false},
		{"Success: qualifier resolves a nonprojected input", `SELECT x FROM items i ORDER BY i."X"`, []int32{2}, []string{"x"}, false, false},
		{"Error: qualified output alias is not an input", `SELECT x AS y FROM items i ORDER BY i.y`, nil, nil, false, true},
		{"Error: collated output alias is not an input", `SELECT x AS y FROM items ORDER BY y COLLATE pg_catalog."C"`, nil, nil, false, true},
		{"Error: collation cannot be attached to integer order key", `SELECT x FROM items ORDER BY x COLLATE pg_catalog."C"`, nil, nil, false, true},
		{"Error: hidden range name in ORDER BY", `SELECT x FROM items i ORDER BY items.x`, nil, nil, false, true},
		{"Error: unordered limit", `SELECT x FROM items LIMIT 1`, nil, nil, false, true},
		{"Success: every row of an unordered literal page is identical", `SELECT NULL, 'fixed' FROM items LIMIT 3 OFFSET 1`, []int32{0, 0}, []string{"?column?", "?column?"}, false, false},
		{"Error: a literal does not make an unordered field constant", `SELECT 1, x FROM items LIMIT 2`, nil, nil, false, true},
		{"Success: typed NULL and zero impose no page", `SELECT x FROM items LIMIT NULL::bigint OFFSET 0::integer`, []int32{2}, []string{"x"}, false, false},
		{"Success: empty page preserves unordered field and literal labels", `SELECT x AS n, 1 AS n FROM items LIMIT 0 OFFSET 7`, []int32{2, 0}, []string{"n", "n"}, false, false},
		{"Error: typed finite limit still needs ordering", `SELECT x FROM items LIMIT 1::integer`, nil, nil, false, true},
		{"Error: page literal exceeds its cast width", `SELECT x FROM items ORDER BY x LIMIT 2147483648::integer`, nil, nil, false, true},
		{"Error: page cast cannot coerce a fractional literal", `SELECT x FROM items ORDER BY x LIMIT 1.5::bigint`, nil, nil, false, true},
		{"Success: NULL bounds select every unordered row", `SELECT x FROM items LIMIT ALL OFFSET NULL`, []int32{2}, []string{"x"}, false, false},
		{"Success: unbounded arithmetic needs no page order", `SELECT x - x AS n FROM items LIMIT ALL OFFSET NULL`, []int32{0}, []string{"n"}, false, false},
		{"Success: zero offset skips no unordered computed rows", `SELECT x - x AS n FROM items OFFSET 0`, []int32{0}, []string{"n"}, false, false},
		{"Error: zero offset cannot remove a finite limit", `SELECT x FROM items LIMIT 1 OFFSET 0`, nil, nil, false, true},
		{"Success: NULL limit on a nested predicate", `SELECT (x > 0) IS NULL AS n FROM items LIMIT NULL`, []int32{0}, []string{"n"}, false, false},
		{"Success: ordered same-field difference with offset", `SELECT x - x AS n FROM items ORDER BY x LIMIT ALL OFFSET 1`, []int32{0}, []string{"n"}, false, false},
		{"Success: ordered multiplication by zero", `SELECT 0::bigint * x AS n FROM items ORDER BY x LIMIT 1`, []int32{0}, []string{"n"}, false, false},
		{"Error: input order does not exclude overflow on skipped rows", `SELECT x + 1::bigint FROM items ORDER BY x LIMIT 1`, nil, nil, false, true},
		{"Error: subtracting the minimum from zero can overflow", `SELECT 0::bigint - x FROM items ORDER BY x LIMIT 1`, nil, nil, false, true},
		{"Error: a safe product still needs its nullable input ordered", `SELECT 0::bigint * x FROM items ORDER BY "X" LIMIT 1`, nil, nil, false, true},
		{"Error: NULL offset does not excuse unordered finite limit", `SELECT x FROM items LIMIT 1 OFFSET NULL`, nil, nil, false, true},
		{"Error: NULL limit does not excuse unordered offset", `SELECT x FROM items LIMIT NULL OFFSET 1`, nil, nil, false, true},
		{"Error: sort ties can split different projected rows", `SELECT * FROM items ORDER BY x OFFSET 1`, nil, nil, false, true},
		{"Error: WITH TIES is not a hard limit", `SELECT x FROM items ORDER BY x FETCH FIRST 1 ROW WITH TIES`, nil, nil, false, true},
		{"Error: negative offset", `SELECT x FROM items ORDER BY x OFFSET -1`, nil, nil, false, true},
		{"Error: page size requires evaluating an expression", `SELECT x FROM items ORDER BY x LIMIT (1+1)`, nil, nil, false, true},
		{"Error: zero is not an output position", `SELECT * FROM items ORDER BY 0`, nil, nil, false, true},
		{"Error: out-of-range position is not a stable ID", `SELECT * FROM items ORDER BY 9`, nil, nil, false, true},
		{"Success: false filter", `SELECT x FROM items WHERE false`, []int32{2}, []string{"x"}, false, false},
		{"Success: NULL filter under negation", `SELECT x FROM items WHERE NOT NULL`, []int32{2}, []string{"x"}, false, false},
		{"Error: integer predicate constant is not Boolean", `SELECT x FROM items WHERE 1`, nil, nil, false, true},
		{"Error: integer field has no implicit truth value", `SELECT x FROM items WHERE NOT items.x`, nil, nil, false, true},
		{"Success: truth test of a nullable comparison", `SELECT x FROM items WHERE (x = 2) IS NOT TRUE`, []int32{2}, []string{"x"}, false, false},
		{"Error: UNKNOWN does not coerce an integer", `SELECT x FROM items WHERE x IS UNKNOWN`, nil, nil, false, true},
		{"Success: bigint literal above int32 range", `SELECT x FROM items WHERE x < 2147483648`, []int32{2}, []string{"x"}, false, false},
		{"Error: integer above bigint range", `SELECT x FROM items WHERE x < 9223372036854775808`, nil, nil, false, true},
		{"Error: integer below bigint range", `SELECT x FROM items WHERE x < -9223372036854775809`, nil, nil, false, true},
		{"Error: decimal is not an integer literal", `SELECT x FROM items WHERE x = 2147483648.0`, nil, nil, false, true},
		{"Error: exponent is not an integer literal", `SELECT x FROM items WHERE x = 2e10`, nil, nil, false, true},
		{"Error: numeric text is not an integer literal", `SELECT x FROM items WHERE x = '1'`, nil, nil, false, true},
		{"Error: null-safe comparison cannot infer a text coercion", `SELECT x FROM items WHERE x IS DISTINCT FROM '2'`, nil, nil, false, true},
		{"Success: nullable integer membership", `SELECT x FROM items WHERE x IN (2, NULL, 3)`, []int32{2}, []string{"x"}, false, false},
		{"Error: membership cannot ignore an unsupported expression", `SELECT x FROM items WHERE x NOT IN (2, "X" * x)`, nil, nil, false, true},
		{"Error: subquery membership", `SELECT x FROM items WHERE x IN (SELECT x FROM items)`, nil, nil, false, true},
		{"Error: membership expansion exceeds node budget", `SELECT x FROM items WHERE x IN (` + strings.Repeat("1,", 31) + `2)`, nil, nil, false, true},
		{"Error: operator with explicit namespace", `SELECT x FROM items WHERE x OPERATOR(pg_catalog.=) 1`, nil, nil, false, true},
		{"Success: literal precedes input field", `SELECT x FROM items WHERE 1 < x`, []int32{2}, []string{"x"}, false, false},
		{"Success: qualified integer inputs compared in operand order", `SELECT x FROM items i WHERE i.x < i."X"`, []int32{2}, []string{"x"}, false, false},
		{"Error: output alias cannot supply right comparison field", `SELECT x AS y FROM items WHERE x IS DISTINCT FROM y`, nil, nil, false, true},
		{"Error: hidden range name cannot qualify right operand", `SELECT x FROM items i WHERE i.x = items.x`, nil, nil, false, true},
		{"Error: literal comparison cannot infer a text collation", `SELECT x FROM items WHERE 'a' < 'b'`, nil, nil, false, true},
		{"Success: reversed symmetric range", `SELECT x FROM items WHERE x BETWEEN SYMMETRIC 3 AND 1`, []int32{2}, []string{"x"}, false, false},
		{"Error: symmetric expansion exceeds node budget", `SELECT x FROM items WHERE ` + strings.Repeat(`x = 0 OR `, 25) + `x BETWEEN SYMMETRIC 3 AND 1`, nil, nil, false, true},
		{"Success: range mixes literal and input bounds", `SELECT x FROM items WHERE x BETWEEN 1 AND "X"`, []int32{2}, []string{"x"}, false, false},
		{"Success: membership uses renamed input field", `SELECT x FROM items i(y,x) WHERE x IN (i.y, NULL)`, []int32{2}, []string{"x"}, false, false},
		{"Error: range bound cannot refer to output alias", `SELECT x AS y FROM items WHERE x BETWEEN 1 AND y`, nil, nil, false, true},
		{"Error: range bound cannot be an arbitrary expression", `SELECT x FROM items WHERE x BETWEEN 1 AND x + 1`, nil, nil, false, true},
		{"Error: range expansion exceeds node budget", `SELECT x FROM items WHERE ` + strings.Repeat(`x = 0 OR `, 29) + `x BETWEEN 0 AND 1`, nil, nil, false, true},
		{"Error: unsupported late disjunct", `SELECT x FROM items WHERE x = 1 OR x IS NULL OR 'anything'`, nil, nil, false, true},
		{"Error: too many predicate nodes", `SELECT x FROM items WHERE ` + strings.Repeat(`x = 0 OR `, 31) + `x = 0`, nil, nil, false, true},
		{"Error: too much predicate nesting", `SELECT x FROM items WHERE ` + strings.Repeat(`NOT (`, 8) + `x = 1` + strings.Repeat(`)`, 8), nil, nil, false, true},
		{"Error: output alias is not an input binding", `SELECT x AS y FROM items WHERE y IS NULL`, nil, nil, false, true},
		{"Error: row null test is not scalar", `SELECT x FROM items WHERE ROW(x) IS NULL`, nil, nil, false, true},
		{"Error: wrong qualifier on null predicate", `SELECT x FROM items WHERE other.x IS NOT NULL`, nil, nil, false, true},
		{"Error: wrong table", `SELECT x FROM other`, nil, nil, false, true},
		{"Error: qualified relation not the fixture binding", `SELECT x FROM other.items`, nil, nil, false, true},
		{"Error: delete is never a select", `DELETE FROM items`, nil, nil, false, true},
	}

	for _, test := range tests {
		parsed, err := pg.Parse(test.sql)
		if err != nil {
			t.Fatal(err)
		}
		node := parsed.Stmts[0].Stmt
		if test.unknown {
			node.GetSelectStmt().TargetList[0].ProtoReflect().SetUnknown([]byte{0xa0, 0x06, 0x01})
		}
		info := &pb.TableInfo{Table: &pb.TableIdentifier{Namespace: "fixture", Name: "items"},
			Schema: &pb.Schema{Fields: []*pb.Field{{Id: 9, Name: "X", Type: typ}, {Id: 2, Name: "x", Type: typ}}}}
		q, err := Projection(t.Context(), node, info)
		if (err != nil) != test.wantErr || (q.Wire() == nil) != test.wantErr {
			t.Fatalf("%s: plan %v, error %v", test.name, q.Wire(), err)
		}
		if test.wantErr {
			continue
		}
		info.Table.Name = "changed"
		plan := q.Wire()
		if plan.Distinct != (len(node.GetSelectStmt().DistinctClause) != 0) {
			t.Fatalf("%s: wrong duplicate elimination", test.name)
		}
		var ids []int32
		var labels []string
		for _, p := range plan.Select {
			ids, labels = append(ids, p.Expression.GetColumn().GetFieldId()), append(labels, p.Label)
		}
		table := plan.From.GetTable().Table
		if table.Name != "items" || table.Namespace != "fixture" || !slices.Equal(ids, test.ids) || !slices.Equal(labels, test.labels) {
			t.Fatalf("%s: got %v", test.name, plan)
		}
	}
}

// TestCountLiteral checks the actual typed arguments; counting rows alone cannot detect integer rounding.
func TestCountLiteral(t *testing.T) {
	t.Parallel()
	parsed, err := pg.Parse("SELECT count(NULL), count(DISTINCT 9007199254740993), count(-2147483648) FROM items")
	if err != nil {
		t.Fatal(err)
	}
	var b filterBinding
	for i, target := range parsed.Stmts[0].Stmt.GetSelectStmt().TargetList {
		p, err := b.aggregateTarget(target.GetResTarget().Val, "")
		if err != nil {
			t.Fatal(err)
		}
		call := p.Expression.GetCall()
		if len(call.GetArguments()) != 1 || call.GetDistinct() != (i == 1) {
			t.Fatal(call)
		}
		lit := call.Arguments[0].GetLiteral()
		if i == 0 && lit.GetNull() == nil || i == 1 && (lit.GetInteger() != 9007199254740993 ||
			lit.GetType().GetPrimitive() != pb.PrimitiveType_PRIMITIVE_TYPE_INT64) ||
			i == 2 && (lit.GetInteger() != -2147483648 || lit.GetType().GetPrimitive() != pb.PrimitiveType_PRIMITIVE_TYPE_INT32) {
			t.Fatal(lit)
		}
	}
}

// TestWidePageCount checks the exact offset in the typed plan, even when adjacent counts select the same rows.
func TestWidePageCount(t *testing.T) {
	t.Parallel()
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT32}}
	info := &pb.TableInfo{Table: &pb.TableIdentifier{Namespace: "fixture", Name: "items"},
		Schema: &pb.Schema{Fields: []*pb.Field{{Id: 1, Name: "x", Type: typ}}}}
	for _, test := range []struct {
		name, token string
		want        uint64
		wantErr     bool
	}{
		{"Success: first wide integer token", "2147483648", 2147483648, false},
		{"Success: integer beyond exact float64 precision", "9007199254740993", 9007199254740993, false},
		{"Success: unknown string literal at the bigint ceiling", "'9223372036854775807'", 9223372036854775807, false},
		{"Error: quoted count exceeds bigint", "'9223372036854775808'", 0, true},
		{"Error: quoted count is not a decimal integer", "'1e2'", 0, true},
		{"Error: typed text is not an unknown literal", "'2'::text", 0, true},
		{"Error: offset exceeds signed range", "9223372036854775808", 0, true},
		{"Error: fractional count cannot be rounded", "1.5", 0, true},
	} {
		parsed, err := pg.Parse("SELECT count(*) FROM items OFFSET " + test.token)
		if err != nil {
			t.Fatal(test.name, err)
		}
		q, err := Projection(t.Context(), parsed.Stmts[0].Stmt, info)
		plan := q.Wire()
		if (err != nil) != test.wantErr || (plan == nil) != test.wantErr || plan.GetOffset() != test.want {
			t.Fatal(test.name, plan, err)
		}
	}
}

// TestHavingKeyWidth checks the grouping key against COUNT's result width, not its argument's width.
func TestHavingKeyWidth(t *testing.T) {
	t.Parallel()
	parsed, err := pg.Parse("SELECT x FROM items GROUP BY x HAVING count(x) = x")
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name    string
		kind    pb.PrimitiveType
		wantErr bool
	}{
		{"Success: bigint key matches count", pb.PrimitiveType_PRIMITIVE_TYPE_INT64, false},
		{"Error: integer key cannot widen implicitly", pb.PrimitiveType_PRIMITIVE_TYPE_INT32, true},
	}
	for _, test := range tests {
		typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: test.kind}}
		info := &pb.TableInfo{Table: &pb.TableIdentifier{Namespace: "fixture", Name: "items"},
			Schema: &pb.Schema{Fields: []*pb.Field{{Id: 2, Name: "x", Type: typ}}}}
		q, err := Projection(t.Context(), parsed.Stmts[0].Stmt, info)
		if (err != nil) != test.wantErr || (q.Wire() == nil) != test.wantErr {
			t.Fatal(test.name, q.Wire(), err)
		}
	}
}

// TestBinaryPredicate refuses collation guesses and implicit conversions while retaining a bound text literal.
func TestBinaryPredicate(t *testing.T) {
	t.Parallel()
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_STRING}}
	info := &pb.TableInfo{Table: &pb.TableIdentifier{Namespace: "fixture", Name: "items"},
		Schema: &pb.Schema{Fields: []*pb.Field{{Id: 2, Name: "x", Type: typ}}}}
	tests := []struct {
		name, predicate string
		wantErr         bool
	}{
		{"Success: literal stays first and preserves quote", `'a''b' >= x COLLATE pg_catalog."C"`, false},
		{"Success: literal supplies binary collation", `'a''b' COLLATE pg_catalog."C" >= x`, false},
		{"Error: literal conflicts with field collation", `'a' COLLATE pg_catalog."POSIX" >= x COLLATE pg_catalog."C"`, true},
		{"Error: collated literal does not supply an input field", `'a' COLLATE pg_catalog."C" >= 'b'`, true},
		{"Error: unqualified collation name", `x COLLATE "C" < 'z'`, true},
		{"Error: collation from another schema", `x COLLATE fixture."C" < 'z'`, true},
		{"Error: different catalog collation", `x COLLATE pg_catalog."POSIX" < 'z'`, true},
		{"Error: default collation not assumed binary", `x < 'z'`, true},
		{"Error: integer not converted to text", `x COLLATE pg_catalog."C" < 2`, true},
	}
	for _, test := range tests {
		parsed, err := pg.Parse("SELECT x FROM items WHERE " + test.predicate)
		if err != nil {
			t.Fatal(test.name, err)
		}
		q, err := Projection(t.Context(), parsed.Stmts[0].Stmt, info)
		if (err != nil) != test.wantErr || (q.Wire() == nil) != test.wantErr {
			t.Fatal(test.name, q.Wire(), err)
		}
		if !test.wantErr {
			call := q.Wire().Filter.GetCall()
			if call.GetFunction() != pb.Function_FUNCTION_GREATER_EQUAL || len(call.Arguments) != 2 ||
				call.Arguments[0].GetLiteral().GetText() != "a'b" || call.Arguments[1].GetColumn().GetFieldId() != 2 {
				t.Fatal(test.name, call)
			}
		}
	}
}

// TestBinaryFieldComparison checks operand order and field identity independently of collation placement.
func TestBinaryFieldComparison(t *testing.T) {
	t.Parallel()
	text := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_STRING}}
	number := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT32}}
	info := &pb.TableInfo{Table: &pb.TableIdentifier{Namespace: "fixture", Name: "items"},
		Schema: &pb.Schema{Fields: []*pb.Field{{Id: 7, Name: "x", Type: text}, {Id: 3, Name: "y", Type: text}, {Id: 2, Name: "n", Type: number}}}}
	tests := []struct {
		name, predicate string
		wantErr         bool
	}{
		{"Success: explicit left", `x COLLATE pg_catalog."C" < y`, false},
		{"Success: explicit right", `x < y COLLATE pg_catalog."C"`, false},
		{"Success: both explicit", `x COLLATE pg_catalog."C" < y COLLATE pg_catalog."C"`, false},
		{"Error: conflicting collations", `x COLLATE pg_catalog."C" < y COLLATE pg_catalog."POSIX"`, true},
		{"Error: implicit ordering", `x < y`, true},
		{"Error: numeric peer", `n < y COLLATE pg_catalog."C"`, true},
	}
	for _, test := range tests {
		parsed, err := pg.Parse("SELECT x FROM items WHERE " + test.predicate)
		if err != nil {
			t.Fatal(test.name, err)
		}
		q, err := Projection(t.Context(), parsed.Stmts[0].Stmt, info)
		if (err != nil) != test.wantErr {
			t.Fatal(test.name, err)
		}
		if !test.wantErr {
			call := q.Wire().Filter.GetCall()
			if call.GetFunction() != pb.Function_FUNCTION_LESS || len(call.Arguments) != 2 ||
				call.Arguments[0].GetColumn().GetFieldId() != 7 || call.Arguments[1].GetColumn().GetFieldId() != 3 {
				t.Fatal(test.name, call)
			}
		}
	}
}

// TestByteaPredicate checks exact bytea literal binding and refuses non-hex formats rather than guessing their bytes.
func TestByteaPredicate(t *testing.T) {
	t.Parallel()
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_BINARY}}
	info := &pb.TableInfo{Table: &pb.TableIdentifier{Namespace: "fixture", Name: "items"},
		Schema: &pb.Schema{Fields: []*pb.Field{{Id: 2, Name: "x", Type: typ}}}}
	tests := []struct {
		name, token, want string
		wantErr           bool
	}{
		{"Success: binary NUL and non-UTF8", `'\x00Ff'`, "\x00\xff", false},
		{"Success: qualified bytea cast preserves binary bytes", `'\x00Ff'::pg_catalog.bytea`, "\x00\xff", false},
		{"Success: typed empty bytes", `bytea '\x'`, "", false},
		{"Error: alternate type namespace", `'\xff'::fixture.bytea`, "", true},
		{"Error: bytea cast does not enable escape format", `bytea 'abc'`, "", true},
		{"Success: empty bytes are not NULL", `'\x'`, "", false},
		{"Error: missing prefix", `'ff'`, "", true},
		{"Error: partial hex pair", `'\x0'`, "", true},
		{"Error: invalid hex pair", `'\xgg'`, "", true},
		{"Error: integer not converted to bytea", `255`, "", true},
	}
	for _, test := range tests {
		parsed, err := pg.Parse("SELECT x FROM items WHERE " + test.token + " < x")
		if err != nil {
			t.Fatal(test.name, err)
		}
		q, err := Projection(t.Context(), parsed.Stmts[0].Stmt, info)
		if (err != nil) != test.wantErr || (q.Wire() == nil) != test.wantErr {
			t.Fatal(test.name, q.Wire(), err)
		}
		if !test.wantErr {
			call := q.Wire().Filter.GetCall()
			lit := call.Arguments[0].GetLiteral()
			value, ok := lit.GetValue().(*pb.Scalar_Binary)
			if !ok || string(value.Binary) != test.want || call.Arguments[1].GetColumn().GetFieldId() != 2 {
				t.Fatal(test.name, call)
			}
		}
	}
}

// TestDatePredicate binds ISO day literals by the input field's logical type and rejects other input conventions.
func TestDatePredicate(t *testing.T) {
	t.Parallel()
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_DATE}}
	info := &pb.TableInfo{Table: &pb.TableIdentifier{Namespace: "fixture", Name: "items"},
		Schema: &pb.Schema{Fields: []*pb.Field{{Id: 7, Name: "day", Type: typ}}}}
	for _, test := range []struct {
		name, token string
		wantErr     bool
	}{
		{"Success: pre-epoch ISO date", "'1969-12-31'", false},
		{"Success: explicit DATE literal", "DATE '1969-12-31'", false},
		{"Success: qualified built-in cast", "'1969-12-31'::pg_catalog.date", false},
		{"Error: noncatalog type with same name", "'1969-12-31'::other.date", true},
		{"Error: distinct target type", "'1969-12-31'::timestamp", true},
		{"Error: date array cast", "'1969-12-31'::date[]", true},
		{"Error: date type modifier", "'1969-12-31'::date(1)", true},
		{"Error: column cast is not a literal", "day::date", true},
		{"Error: nested cast", "'1969-12-31'::text::date", true},
		{"Error: ambiguous date ordering", "'01/02/2003'", true},
		{"Error: invalid leap day", "'1900-02-29'", true},
		{"Error: infinite date", "'infinity'", true},
		{"Error: untyped integer is not an epoch day", "-1", true},
	} {
		parsed, err := pg.Parse("SELECT day FROM items WHERE day = " + test.token)
		if err != nil {
			t.Fatal(test.name, err)
		}
		q, err := Projection(t.Context(), parsed.Stmts[0].Stmt, info)
		if (err != nil) != test.wantErr || (q.Wire() == nil) != test.wantErr {
			t.Fatal(test.name, q.Wire(), err)
		}
		if !test.wantErr {
			lit := q.Wire().Filter.GetCall().Arguments[1].GetLiteral()
			if lit.GetType().GetPrimitive() != typ.GetPrimitive() || lit.GetTemporal() != -1 {
				t.Fatal(test.name, lit)
			}
		}
	}
}

// TestTimePredicate checks the boundary between exact Iceflow microseconds and broader PostgreSQL time syntax.
func TestTimePredicate(t *testing.T) {
	t.Parallel()
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_TIME}}
	info := &pb.TableInfo{Table: &pb.TableIdentifier{Namespace: "fixture", Name: "items"},
		Schema: &pb.Schema{Fields: []*pb.Field{{Id: 7, Name: "clock", Type: typ}}}}
	for _, test := range []struct {
		name, token string
		wantErr     bool
	}{
		{"Success: explicit clock", "TIME '23:59:59.999999'", false},
		{"Error: PostgreSQL next midnight", "'24:00:00'", true},
		{"Error: rounding would change microseconds", "'23:59:59.9999991'", true},
		{"Error: empty fraction", "'01:00:00.'", true},
		{"Error: a zone is not a local clock", "'01:00:00+02'", true},
		{"Error: declared precision would round", "'01:00:00.123'::time(2)", true},
		{"Error: cast to a different temporal type", "DATE '2000-01-01'", true},
	} {
		parsed, err := pg.Parse("SELECT clock FROM items WHERE clock = " + test.token)
		if err != nil {
			t.Fatal(test.name, err)
		}
		q, err := Projection(t.Context(), parsed.Stmts[0].Stmt, info)
		if (err != nil) != test.wantErr || (q.Wire() == nil) != test.wantErr {
			t.Fatal(test.name, q.Wire(), err)
		}
		if !test.wantErr && q.Wire().Filter.GetCall().Arguments[1].GetLiteral().GetTemporal() != 86399999999 {
			t.Fatal(test.name, q.Wire().Filter)
		}
	}
}

// TestByteaHaving checks bytea and binary-collated text comparisons without coercing types or discarding collations.
func TestByteaHaving(t *testing.T) {
	t.Parallel()
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_BINARY}}
	info := &pb.TableInfo{Table: &pb.TableIdentifier{Namespace: "fixture", Name: "items"},
		Schema: &pb.Schema{Fields: []*pb.Field{{Id: 2, Name: "x", Type: typ},
			{Id: 3, Name: "s", Type: &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_STRING}}}}}}
	for _, test := range []struct {
		name, predicate string
		wantErr         bool
	}{
		{"Success: binary extrema with matching types", "min(x) < max(x)", false},
		{"Error: no common binary and integer type", "min(x) < count(*)", true},
		{"Error: invalid binary comparison literal", `min(x) < '\xf'`, true},
		{"Success: binary-collated text extrema", `min(s COLLATE pg_catalog."C") < max(s COLLATE pg_catalog."C")`, false},
		{"Error: no default text collation for extrema", `min(s) < 'z'`, true},
		{"Error: text and bytea remain distinct", `min(s COLLATE pg_catalog."C") < min(x)`, true},
		{"Error: conflicting literal collation", `max(s COLLATE pg_catalog."C") < 'z' COLLATE pg_catalog."POSIX"`, true},
	} {
		parsed, err := pg.Parse("SELECT count(*) FROM items HAVING " + test.predicate)
		if err != nil {
			t.Fatal(test.name, err)
		}
		q, err := Projection(t.Context(), parsed.Stmts[0].Stmt, info)
		if (err != nil) != test.wantErr || (q.Wire() == nil) != test.wantErr {
			t.Fatal(test.name, q.Wire(), err)
		}
	}
}

// TestBooleanPredicate binds equality, ranges and ordered Boolean comparisons without text or numeric coercion.
func TestBooleanPredicate(t *testing.T) {
	t.Parallel()
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN}}
	info := &pb.TableInfo{Table: &pb.TableIdentifier{Namespace: "fixture", Name: "items"},
		Schema: &pb.Schema{Fields: []*pb.Field{{Id: 2, Name: "x", Type: typ}}}}
	for _, test := range []struct {
		name, predicate string
		wantErr         bool
	}{
		{"Success: reversed typed equality", "false = x", false},
		{"Success: explicitly cast quoted true", "'true'::boolean = x", false},
		{"Success: explicitly qualified quoted false", "x = 'false'::pg_catalog.bool", false},
		{"Success: nullable membership", "x NOT IN (NULL, true)", false},
		{"Success: explicit Boolean membership with typed NULL", "x NOT IN (true::boolean, NULL::pg_catalog.bool)", false},
		{"Success: typed NULL and true in predicate position", "NULL::boolean IS NULL AND NOT false::boolean", false},
		{"Error: casting a column is not a literal predicate", "x::boolean", true},
		{"Error: noncanonical quoted Boolean spelling", "'yes'::boolean = x", true},
		{"Error: numeric Boolean coercion", "x = 0", true},
		{"Error: implicit text coercion", "x IN ('false')", true},
		{"Success: reversed ordered comparison", "false < x", false},
		{"Success: ordered range", "x BETWEEN false AND true", false},
	} {
		node, err := pg.Parse("SELECT x FROM items WHERE " + test.predicate)
		if err != nil {
			t.Fatal(test.name, err)
		}
		q, err := Projection(t.Context(), node.Stmts[0].Stmt, info)
		if (err != nil) != test.wantErr || (q.Wire() == nil) != test.wantErr {
			t.Fatal(test.name, q.Wire(), err)
		}
	}
}

// TestTruthTestPage requires page order to cover every direct Boolean operand, even when a target shadows one.
func TestTruthTestPage(t *testing.T) {
	t.Parallel()
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN}}
	info := &pb.TableInfo{Table: &pb.TableIdentifier{Namespace: "fixture", Name: "items"},
		Schema: &pb.Schema{Fields: []*pb.Field{{Id: 2, Name: "x", Type: typ}, {Id: 7, Name: "y", Type: typ}}}}
	for _, test := range []struct {
		name, query string
		wantErr     bool
	}{
		{"Success: direct input through its qualifier", "SELECT x IS NOT UNKNOWN AS x FROM items ORDER BY items.x LIMIT 2", false},
		{"Success: two Boolean inputs including a repeated operand", "SELECT x AND y AND x, NOT x FROM items ORDER BY y,x LIMIT 2", false},
		{"Error: unordered disjunction operand", "SELECT x OR y FROM items ORDER BY y LIMIT 2", true},
		{"Success: nested operand alongside a covered direct field", "SELECT x AND (NOT y) FROM items ORDER BY x,y LIMIT 2", false},
		{"Success: fields occur only below the outer call", "SELECT NOT (x OR y) FROM items ORDER BY y,x LIMIT 2", false},
		{"Error: uncovered field inside a nested call", "SELECT x AND (NOT y) FROM items ORDER BY x LIMIT 2", true},
		{"Error: literal-only logical tree", "SELECT NOT (true OR NULL) FROM items ORDER BY x LIMIT 2", true},
		{"Success: comparison inside an ordered logical tree", "SELECT x AND (x = y) FROM items ORDER BY x,y LIMIT 2", false},
		{"Error: unordered comparison operand inside a logical tree", "SELECT x AND (x = y) FROM items ORDER BY x LIMIT 2", true},
		{"Success: nullable membership with an ordered peer", "SELECT x IN (y,NULL) FROM items ORDER BY x,y LIMIT 2", false},
		{"Error: unordered peer in membership list", "SELECT x IN (NULL,y) FROM items ORDER BY x LIMIT 2", true},
		{"Error: ordering an unrelated Boolean", "SELECT x IS TRUE AS p FROM items ORDER BY y LIMIT 2", true},
		{"Error: DISTINCT cannot order by a different SQL predicate with the same lowering", "SELECT DISTINCT x IS UNKNOWN AS p FROM items ORDER BY x IS NULL", true},
		{"Success: nested truth test", "SELECT (NOT x) IS FALSE AS p FROM items ORDER BY x LIMIT 2", false},
		{"Error: truth test hides an unordered peer", "SELECT (x OR y) IS UNKNOWN FROM items ORDER BY x LIMIT 2", true},
		{"Error: paginated truth test without a field", "SELECT NULL IS UNKNOWN FROM items ORDER BY x LIMIT 2", true},
	} {
		node, err := pg.Parse(test.query)
		if err != nil {
			t.Fatal(test.name, err)
		}
		q, err := Projection(t.Context(), node.Stmts[0].Stmt, info)
		if (err != nil) != test.wantErr || (q.Wire() == nil) != test.wantErr {
			t.Fatal(test.name, q.Wire(), err)
		}
	}
}

// TestWidePredicate checks exact binding past float64 precision and refusal to narrow an INT32 comparison.
func TestWidePredicate(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name, token string
		kind        pb.PrimitiveType
		want        int64
		wantErr     bool
	}{
		{"Success: adjacent odd integer above float precision", "9007199254740993", pb.PrimitiveType_PRIMITIVE_TYPE_INT64, 9007199254740993, false},
		{"Success: minimum bigint", "-9223372036854775808", pb.PrimitiveType_PRIMITIVE_TYPE_INT64, -9223372036854775808, false},
		{"Success: minimum integer", "-2147483648", pb.PrimitiveType_PRIMITIVE_TYPE_INT32, -2147483648, false},
		{"Error: below minimum integer", "-2147483649", pb.PrimitiveType_PRIMITIVE_TYPE_INT32, 0, true},
		{"Error: wide literal against narrow column", "2147483648", pb.PrimitiveType_PRIMITIVE_TYPE_INT32, 0, true},
	} {
		parsed, err := pg.Parse("SELECT x FROM items WHERE x = " + test.token)
		if err != nil {
			t.Fatal(err)
		}
		typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: test.kind}}
		info := &pb.TableInfo{Table: &pb.TableIdentifier{Namespace: "fixture", Name: "items"},
			Schema: &pb.Schema{Fields: []*pb.Field{{Id: 2, Name: "x", Type: typ}}}}
		q, err := Projection(t.Context(), parsed.Stmts[0].Stmt, info)
		if (err != nil) != test.wantErr {
			t.Fatalf("%s: %v", test.name, err)
		}
		if !test.wantErr {
			lit := q.Wire().Filter.GetCall().Arguments[1].GetLiteral()
			if lit.GetInteger() != test.want || lit.GetType().GetPrimitive() != test.kind {
				t.Fatalf("%s: got %v", test.name, lit)
			}
		}
	}
}

// TestProjectionDistinct permits exact Boolean duplicate elimination but never guesses a text collation or
// ignores an unknown field on PostgreSQL's plain-DISTINCT marker.
func TestProjectionDistinct(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name    string
		kind    pb.PrimitiveType
		unknown bool
		wantErr bool
	}{
		{"Success: Boolean duplicates", pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN, false, false},
		{"Error: unbound text collation", pb.PrimitiveType_PRIMITIVE_TYPE_STRING, false, true},
		{"Error: unknown marker semantics", pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN, true, true},
	} {
		parsed, err := pg.Parse("SELECT DISTINCT * FROM items")
		if err != nil {
			t.Fatal(err)
		}
		node := parsed.Stmts[0].Stmt
		if test.unknown {
			node.GetSelectStmt().DistinctClause[0].ProtoReflect().SetUnknown([]byte{0xa0, 0x06, 0x01})
		}
		typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: test.kind}}
		info := &pb.TableInfo{Table: &pb.TableIdentifier{Namespace: "fixture", Name: "items"},
			Schema: &pb.Schema{Fields: []*pb.Field{{Id: 7, Name: "v", Type: typ}}}}
		plan, err := Projection(t.Context(), node, info)
		if (err != nil) != test.wantErr || (plan.Wire() == nil) != test.wantErr || err == nil && !plan.Wire().Distinct {
			t.Fatalf("%s: %v, %v", test.name, plan.Wire(), err)
		}
	}
}

// TestOrdinalOrder distinguishes positions, output aliases and hidden input IDs, checks PostgreSQL sort defaults
// and checks decimal ordering after a direct null test or same-type field comparison. A presence-filtered
// decimal projection may return null tests and same-type comparisons with direct ordering. Pages must be fully ordered.
func TestOrdinalOrder(t *testing.T) {
	t.Parallel()
	const star = "SELECT n AS k, * FROM items ORDER BY 2 DESC, n, k DESC NULLS LAST, 2 ASC NULLS FIRST"
	primitive := func(p pb.PrimitiveType) *pb.DataType { return &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: p}} }
	integer := primitive(pb.PrimitiveType_PRIMITIVE_TYPE_INT32)
	decimal := &pb.DataType{Kind: &pb.DataType_Decimal{Decimal: &pb.DecimalType{Precision: 38, Scale: 4}}}
	for _, test := range []struct {
		name    string
		sql     string
		typ     *pb.DataType
		wantIDs []int32
		wantErr bool
	}{
		{"Success: explicit integer order", star, integer, []int32{7, 4, 4, 7}, false},
		{"Success: explicit Boolean order", star, primitive(pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN), []int32{7, 4, 4, 7}, false},
		{"Success: explicit decimal order", star, decimal, []int32{7, 4, 4, 7}, false},
		{"Success: decimal comparison uses the visible relation alias", "SELECT DISTINCT n FROM items v WHERE v.i < v.n ORDER BY n DESC", decimal, []int32{4}, false},
		{"Success: unfiltered decimal membership ordered by both operands", "SELECT n IN (i,NULL::numeric(38,4)) FROM items ORDER BY n DESC,i LIMIT 2", decimal, []int32{4, 7}, false},
		{"Success: unfiltered comparison with decimal field on the right", "SELECT '-0.0001'::numeric(38,4) < n FROM items", decimal, nil, false},
		{"Success: page distinct unfiltered decimal presence by its label", "SELECT DISTINCT v.n IS NULL AS missing FROM items v ORDER BY missing DESC LIMIT 1", decimal, []int32{0}, false},
		{"Error: decimal presence cannot resolve the hidden relation name", "SELECT items.n IS NULL FROM items v", decimal, nil, true},
		{"Error: unfiltered decimal membership page lacks a peer tie breaker", "SELECT n IN (i,NULL::numeric(38,4)) FROM items ORDER BY n LIMIT 2", decimal, nil, true},
		{"Error: decimal comparison cannot coerce a literal", "SELECT n FROM items WHERE n < 1 ORDER BY n", decimal, nil, true},
		{"Success: explicit decimal threshold on the left", "SELECT n FROM items WHERE '-0.0001'::numeric(38,4) < n", decimal, nil, false},
		{"Success: explicit decimal NULL threshold", "SELECT n FROM items WHERE n IS NOT DISTINCT FROM NULL::numeric(38,4)", decimal, nil, false},
		{"Error: decimal threshold would require rounding", "SELECT n FROM items WHERE n < '0.00001'::numeric(38,4)", decimal, nil, true},
		{"Error: cast has different scale", "SELECT n FROM items WHERE n < '0.001'::numeric(38,3)", decimal, nil, true},
		{"Error: decimal comparison cannot resolve a hidden range name", "SELECT n FROM items v WHERE items.n = v.i", decimal, nil, true},
		{"Success: decimal null filter before ordered distinct page", "SELECT DISTINCT n FROM items WHERE i IS NULL ORDER BY n DESC LIMIT 1", decimal, []int32{4}, false},
		{"Success: presence-filtered decimal and compound presence output", "SELECT n, NOT (n IS NULL OR i IS NULL) FROM items WHERE i IS NOT NULL", decimal, nil, false},
		{"Success: project nullable decimal comparison truth", "SELECT (n = i) IS NOT FALSE FROM items WHERE (n IN (i,NULL::numeric(38,4))) IS UNKNOWN", decimal, nil, false},
		{"Success: direct filter and presence outputs use exactly 32 nodes", "SELECT " + strings.Repeat("n IS NULL, ", 14) + "i IS NULL FROM items WHERE n IS NULL", decimal, nil, false},
		{"Error: direct filter and compound output use 33 nodes", "SELECT " + strings.Repeat("n IS NULL OR ", 14) + "i IS NULL FROM items WHERE n IS NULL", decimal, nil, true},
		{"Success: deepest presence field is at depth eight", "SELECT " + strings.Repeat("NOT ", 6) + "(n IS NULL) FROM items WHERE i IS NULL", decimal, nil, false},
		{"Error: deepest presence field is at depth nine", "SELECT " + strings.Repeat("NOT ", 7) + "(n IS NULL) FROM items WHERE i IS NULL", decimal, nil, true},
		{"Error: decimal presence projection cannot admit an extra literal", "SELECT n IS NULL, 1 FROM items WHERE i IS NULL", decimal, nil, true},
		{"Success: only literals on a filtered decimal page", "SELECT true, NULL::text FROM items WHERE n IS NOT NULL LIMIT 2 OFFSET 1", decimal, nil, false},
		{"Success: literal beside an ordered distinct decimal", "SELECT DISTINCT n, true AS marker FROM items WHERE n IS NOT NULL ORDER BY n DESC LIMIT 2", decimal, []int32{4}, false},
		{"Error: literal cannot stabilize an unordered decimal page", "SELECT n, true AS marker FROM items LIMIT 2", decimal, nil, true},
		{"Success: DISTINCT collapses projected decimal presence", "SELECT DISTINCT n IS NULL FROM items WHERE i IS NULL", decimal, nil, false},
		{"Success: page orders the projected decimal presence bit", "SELECT DISTINCT n IS NULL AS missing FROM items WHERE i IS NULL ORDER BY missing DESC OFFSET 1", decimal, []int32{0}, false},
		{"Error: decimal presence sort differs from the projection", "SELECT DISTINCT n IS NULL FROM items WHERE i IS NULL ORDER BY n IS NOT NULL", decimal, nil, true},
		{"Success: DISTINCT decimal comparison with a directly projected sort field", "SELECT DISTINCT n, i < n FROM items WHERE i IS NOT NULL ORDER BY n DESC", decimal, []int32{4}, false},
		{"Error: DISTINCT decimal comparison does not expose its operand for sorting", "SELECT DISTINCT i < n FROM items WHERE i IS NOT NULL ORDER BY n", decimal, nil, true},
		{"Success: decimal comparison in both projection and filter", "SELECT n IS NULL OR i < n FROM items WHERE i = n", decimal, nil, false},
		{"Success: page orders both operands of the projected comparison", "SELECT i < n FROM items WHERE i IS NOT DISTINCT FROM n ORDER BY n DESC, i LIMIT 2 OFFSET 1", decimal, []int32{4, 7}, false},
		{"Error: decimal page omits one comparison operand", "SELECT i < n FROM items WHERE i IS NOT DISTINCT FROM n ORDER BY n DESC LIMIT 2 OFFSET 1", decimal, nil, true},
		{"Error: projected comparison cannot coerce an integer literal", "SELECT n < 1 FROM items WHERE i = n", decimal, nil, true},
		{"Success: DISTINCT can order a projected decimal", "SELECT DISTINCT n FROM items ORDER BY 1 DESC", decimal, []int32{4}, false},
		{"Error: DISTINCT cannot order by an unprojected decimal", "SELECT DISTINCT n FROM items ORDER BY i", decimal, nil, true},
		{"Success: decimal DISTINCT with a Boolean constant", "SELECT DISTINCT n FROM items WHERE true", decimal, nil, false},
		{"Success: decimal DISTINCT with pagination", "SELECT DISTINCT n FROM items ORDER BY n DESC LIMIT 1", decimal, []int32{4}, false},
		{"Success: alias shadows hidden input unless qualified", "SELECT n AS i FROM items ORDER BY i DESC, items.i",
			integer, []int32{4, 7}, false},
		{"Error: ordering text requires a PostgreSQL collation binding", star, primitive(pb.PrimitiveType_PRIMITIVE_TYPE_STRING), nil, true},
		{"Success: ordered decimal with nullable predicate", "SELECT n FROM items WHERE NULL::boolean OR n IS NULL ORDER BY n DESC", decimal, []int32{4}, false},
		{"Error: integer constant is not a Boolean filter", "SELECT n FROM items WHERE 1", decimal, nil, true},
		{"Success: decimal order with page", "SELECT n FROM items ORDER BY n DESC LIMIT 1 OFFSET 2", decimal, []int32{4}, false},
		{"Error: partially ordered decimal page", "SELECT i, n FROM items ORDER BY n DESC LIMIT 1", decimal, nil, true},
		{"Error: decimal order with computed target", "SELECT true AS k FROM items ORDER BY n", decimal, nil, true},
		{"Error: decimal order with text collation", `SELECT n FROM items ORDER BY n COLLATE pg_catalog."C"`, decimal, nil, true},
	} {
		ast, err := pg.Parse(test.sql)
		if err != nil {
			t.Fatal(err)
		}

		info := &pb.TableInfo{Table: &pb.TableIdentifier{Namespace: "fixture", Name: "items"},
			Schema: &pb.Schema{Fields: []*pb.Field{{Id: 7, Name: "i", Type: test.typ}, {Id: 4, Name: "n", Type: test.typ}}}}
		q, err := Projection(t.Context(), ast.Stmts[0].Stmt, info)
		if (err != nil) != test.wantErr || (q.Wire() == nil) != test.wantErr {
			t.Fatalf("%s: %v, %v", test.name, q.Wire(), err)
		}
		if test.wantErr {
			continue
		}
		order := q.Wire().OrderBy
		if len(order) != len(test.wantIDs) {
			t.Fatalf("%s: got %d order keys", test.name, len(order))
		}
		for i, id := range test.wantIDs {
			if order[i].Expression.GetColumn().GetFieldId() != id ||
				(order[i].Direction == pb.Direction_DIRECTION_DESCENDING) != (i == 0 || i == 2) ||
				(order[i].Nulls == pb.NullOrder_NULL_ORDER_FIRST) != (i == 0 || i == 3) {
				t.Fatalf("%s: key %d: %v", test.name, i, order[i])
			}
		}
	}
}

// TestDecimalComparison checks that the adapter does not rescale, change precision or coerce either input field.
func TestDecimalComparison(t *testing.T) {
	t.Parallel()
	ast, err := pg.Parse("SELECT a FROM items WHERE a IS DISTINCT FROM b")
	if err != nil {
		t.Fatal(err)
	}
	decimal := func(p, s uint32) *pb.DataType {
		return &pb.DataType{Kind: &pb.DataType_Decimal{Decimal: &pb.DecimalType{Precision: p, Scale: s}}}
	}
	for _, test := range []struct {
		name    string
		right   *pb.DataType
		wantErr bool
	}{
		{"Success: identical declaration", decimal(38, 4), false},
		{"Error: different declared scale", decimal(38, 3), true},
		{"Error: different declared precision", decimal(37, 4), true},
		{"Error: integer is not a decimal coefficient", &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}, true},
	} {
		info := &pb.TableInfo{Table: &pb.TableIdentifier{Namespace: "fixture", Name: "items"},
			Schema: &pb.Schema{Fields: []*pb.Field{{Id: 7, Name: "a", Type: decimal(38, 4)}, {Id: 3, Name: "b", Type: test.right}}}}
		q, err := Projection(t.Context(), ast.Stmts[0].Stmt, info)
		if (err != nil) != test.wantErr || (q.Wire() == nil) != test.wantErr {
			t.Fatal(test.name, q.Wire(), err)
		}
	}
}

// TestProjectionDecimalCounts checks decimal counts, exact typed literals, bounded Boolean filters and the
// 4096-row accumulation cutoff for projected literals and equality-constrained fields used only in HAVING.
func TestProjectionDecimalCounts(t *testing.T) {
	t.Parallel()
	const lastFit = "'-2441406249999999999999999999999.9999'::numeric(38,4)"
	const firstOverflow = "'-2441406250000000000000000000000.0000'::numeric(38,4)"
	typ := &pb.DataType{Kind: &pb.DataType_Decimal{Decimal: &pb.DecimalType{Precision: 38, Scale: 4}}}
	info := &pb.TableInfo{Table: &pb.TableIdentifier{Namespace: "fixture", Name: "items"},
		Schema: &pb.Schema{Fields: []*pb.Field{{Id: 7, Name: "n", Type: typ},
			{Id: 11, Name: "peer", Type: typ},
			{Id: 10, Name: "amount", Type: &pb.DataType{Kind: &pb.DataType_Decimal{Decimal: &pb.DecimalType{Precision: 34, Scale: 4}}}},
			{Id: 8, Name: "rank", Type: &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT32}}},
			{Id: 9, Name: "label", Type: &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_STRING}}}}}}
	for _, test := range []struct {
		name, sql string
		wantErr   bool
	}{
		{"Success: explicit decimal distinct count", "SELECT pg_catalog.count(DISTINCT n) FROM items", false},
		{"Success: declared decimal literals need no input type inference", "SELECT count(DISTINCT n), '0.01'::numeric(2,2), NULL::numeric(1) FROM items", false},
		{"Success: COUNT accepts exact decimal literals", "SELECT count(DISTINCT n), count(DISTINCT '-0.0001'::numeric(38,4)), count(NULL::numeric(38,4)) FROM items", false},
		{"Success: compound HAVING on a decimal group and its count", "SELECT count(DISTINCT n) FROM items GROUP BY n HAVING n > '0.0000'::numeric(38,4) OR count(*) > 2", false},
		{"Error: decimal literal cannot be rounded", "SELECT count('0.123'::numeric(2,2)) FROM items", true},
		{"Error: a typed NULL cannot exceed supported decimal precision", "SELECT NULL::numeric(39) FROM items", true},
		{"Success: widen fixed-scale coefficient sum", "SELECT count(DISTINCT n), sum(amount)::numeric(38,4) FROM items", false},
		{"Success: null test does not expose a bare sum as numeric output", "SELECT count(DISTINCT n) FROM items HAVING sum(amount) IS NULL", false},
		{"Success: rank by a hidden wide sum before the group key", "SELECT count(DISTINCT n) FROM items GROUP BY rank ORDER BY sum(amount), rank LIMIT 2", false},
		{"Error: hidden wide sum cannot replace the grouping tie breaker", "SELECT count(DISTINCT n) FROM items GROUP BY rank ORDER BY sum(amount) LIMIT 2", true},
		{"Error: wide sum still needs a result cast in SELECT", "SELECT count(DISTINCT n), sum(amount) FROM items", true},
		{"Error: decimal sum cannot drop a scale digit", "SELECT count(DISTINCT n), sum(amount)::numeric(38,3) FROM items", true},
		{"Error: wide input leaves no headroom", "SELECT count(DISTINCT n), sum(n)::numeric(38,4) FROM items", true},
		{"Success: global decimal extremum filters the aggregate row", "SELECT count(DISTINCT n) FROM items HAVING min(n) IS NULL", false},
		{"Success: literal admits global decimal group", "SELECT count(DISTINCT n) FROM items HAVING true", false},
		{"Success: null test of a typed decimal literal", "SELECT count(DISTINCT n) FROM items HAVING NULL::numeric(38,4) IS NULL", false},
		{"Error: null test cannot erase a rounding cast", "SELECT count(DISTINCT n) FROM items HAVING '0.001'::numeric(3,2) IS NOT NULL", true},
		{"Success: unknown combined with a grouping key", "SELECT count(DISTINCT n) FROM items GROUP BY n HAVING NULL::boolean OR n IS NULL", false},
		{"Error: true cannot put a free field in global scope", "SELECT count(DISTINCT n) FROM items HAVING true OR n IS NULL", true},
		{"Error: global decimal HAVING cannot test a free field", "SELECT count(DISTINCT n) FROM items HAVING n IS NULL", true},
		{"Error: global decimal HAVING cannot sum decimal values", "SELECT count(DISTINCT n) FROM items HAVING sum(n) IS NULL", true},
		{"Success: unbounded global decimal count", "SELECT count(DISTINCT n) FROM items LIMIT NULL OFFSET NULL", false},
		{"Success: zero limit on a single decimal aggregate row", "SELECT count(DISTINCT n) FROM items LIMIT 0 OFFSET NULL", false},
		{"Success: false predicate before global decimal count", "SELECT count(DISTINCT n) FROM items WHERE false", false},
		{"Success: null decimal input", "SELECT count(DISTINCT n) FROM items i WHERE i.n IS NULL", false},
		{"Success: nonnull integer input", "SELECT count(DISTINCT n) FROM items WHERE rank IS NOT NULL", false},
		{"Success: nested decimal presence filter", "SELECT count(DISTINCT n) FROM items WHERE NOT (n IS NULL OR rank IS NOT NULL)", false},
		{"Success: decimal presence filter contains a comparison", "SELECT count(DISTINCT n) FROM items WHERE rank IS NULL OR n = n", false},
		{"Success: decimal field and typed NULL range bounds", "SELECT count(DISTINCT n) FROM items WHERE n NOT BETWEEN SYMMETRIC n AND NULL::numeric(38,4)", false},
		{"Success: decimal membership with a peer and typed NULL", "SELECT count(DISTINCT n) FROM items WHERE n IN (peer) AND n NOT IN (peer,NULL::numeric(38,4))", false},
		{"Success: count unknown decimal comparisons", "SELECT count(DISTINCT n) FROM items WHERE (n = peer) IS UNKNOWN", false},
		{"Error: decimal truth test cannot implicitly coerce a number to Boolean", "SELECT count(*) FROM items WHERE n IS TRUE", true},
		{"Error: expanded membership leaves no room for both truth-test nodes", "SELECT n FROM items WHERE (n IN (" + strings.Repeat("peer,", 9) + "n)) IS TRUE", true},
		{"Error: membership cannot rescale an input field", "SELECT n FROM items WHERE n IN (peer,amount)", true},
		{"Error: decimal membership refuses implicit constant casts", "SELECT n FROM items WHERE n IN (1)", true},
		{"Error: grouped membership cannot read an ungrouped peer", "SELECT count(*) FROM items GROUP BY n HAVING n IN (peer)", true},
		{"Success: ten decimal comparisons fit", "SELECT count(DISTINCT n) FROM items WHERE n IN (" + strings.Repeat("peer,", 9) + "n)", false},
		{"Error: eleven decimal comparisons exceed the node budget", "SELECT n FROM items WHERE n IN (" + strings.Repeat("peer,", 10) + "n)", true},
		{"Error: decimal range bound cannot change precision", "SELECT count(*) FROM items WHERE n BETWEEN n AND amount", true},
		{"Error: numeric range refuses implicit rescaling", "SELECT count(*) FROM items WHERE n BETWEEN n AND 0", true},
		{"Error: decimal HAVING range cannot read a same-type ungrouped bound", "SELECT count(*) FROM items GROUP BY n HAVING n BETWEEN n AND peer", true},
		{"Success: symmetric decimal range fits at depth eight", "SELECT count(DISTINCT n) FROM items WHERE NOT (NOT (NOT (NOT (n BETWEEN SYMMETRIC n AND peer))))", false},
		{"Error: expanded symmetric range exceeds depth eight", "SELECT count(*) FROM items WHERE NOT (NOT (NOT (NOT (NOT (n BETWEEN SYMMETRIC n AND peer)))))", true},
		{"Error: symmetric decimal range expansion exceeds shared node budget", "SELECT count(*) FROM items WHERE n BETWEEN SYMMETRIC n AND n OR n IS NULL OR n BETWEEN SYMMETRIC n AND n", true},
		{"Error: nested comparison still refuses unlike types", "SELECT count(*) FROM items WHERE rank IS NULL OR rank = n", true},
		{"Error: decimal presence filter contains a nested null test", "SELECT count(DISTINCT n) FROM items WHERE (n IS NULL) IS NULL OR rank IS NULL", true},
		{"Error: decimal presence filter exceeds shared budget", "SELECT count(DISTINCT n) FROM items WHERE " + strings.Repeat("n IS NULL OR ", 15) + "rank IS NULL", true},
		{"Error: computed null test", "SELECT count(DISTINCT n) FROM items WHERE (rank + 1) IS NULL", true},
		{"Success: count mixed with a literal", "SELECT count(DISTINCT n), 1 AS k FROM items", false},
		{"Error: literal projection cannot hide an ungrouped decimal input", "SELECT 1 FROM items HAVING n IS NULL", true},
		{"Error: computed argument", "SELECT count(n + 1) FROM items", true},
		{"Success: count distinct decimal within each integer group", "SELECT count(DISTINCT n) FROM items GROUP BY rank", false},
		{"Error: decimal sums are not integral sums", "SELECT sum(n) FROM items GROUP BY rank", true},
		{"Error: grouped decimal extremum cannot implicitly lose its scale", "SELECT min(n) FROM items GROUP BY rank", true},
		{"Success: decimal groups order by the projected count", "SELECT count(DISTINCT n), count(*) AS k FROM items GROUP BY n ORDER BY k", false},
		{"Success: decimal global group orders by a hidden extremum", "SELECT count(DISTINCT n) AS k FROM items ORDER BY min(n), k OFFSET 1", false},
		{"Success: distinct global extrema ordered by cast output", "SELECT DISTINCT count(DISTINCT n), min(n)::numeric(38,4) AS lo FROM items ORDER BY lo", false},
		{"Success: DISTINCT repeats a projected decimal count", "SELECT DISTINCT count(DISTINCT n) FROM items ORDER BY count(DISTINCT n)", false},
		{"Error: aggregate argument multiplicity differs from the projection", "SELECT DISTINCT count(DISTINCT n) FROM items ORDER BY count(n)", true},
		{"Error: typed field identity cannot erase a projected collation", `SELECT DISTINCT count(label COLLATE pg_catalog."C") FROM items GROUP BY rank ORDER BY count(label)`, true},
		{"Success: DISTINCT repeats the projected extremum's exact cast", "SELECT DISTINCT count(DISTINCT n),min(n)::numeric(38,4) FROM items GROUP BY rank ORDER BY min(n)::numeric(38,4)", false},
		{"Error: grouped DISTINCT cannot drop the projected numeric cast", "SELECT DISTINCT min(n)::numeric(38,4) FROM items GROUP BY rank ORDER BY min(n)", true},
		{"Error: grouped DISTINCT cannot drop the wide SUM cast", "SELECT DISTINCT sum(amount)::numeric(38,4) FROM items GROUP BY rank ORDER BY sum(amount)", true},
		{"Error: distinct global aggregate cannot order by a hidden extremum", "SELECT DISTINCT count(*) FROM items ORDER BY min(n)", true},
		{"Error: bare ordering extremum is not the projected numeric cast", "SELECT DISTINCT min(n)::numeric(38,4) AS lo FROM items ORDER BY min(n)", true},
		{"Success: decimal groups page by an unprojected count and group key", "SELECT count(DISTINCT n) FROM items GROUP BY n ORDER BY count(DISTINCT rank), n LIMIT 2", false},
		{"Error: count alone cannot break group ties for a page", "SELECT n FROM items GROUP BY n ORDER BY count(n) LIMIT 1", true},
		{"Success: decimal groups order by an integer sum", "SELECT count(DISTINCT n), sum(rank) FROM items GROUP BY n ORDER BY 2", false},
		{"Success: sort by a decimal extremum without projecting it", "SELECT count(DISTINCT n) FROM items GROUP BY rank ORDER BY min(n), rank LIMIT 2", false},
		{"Error: equal extrema cannot order a page of distinct groups", "SELECT rank FROM items GROUP BY rank ORDER BY min(n) LIMIT 2", true},
		{"Error: DISTINCT cannot order by a hidden grouping key", "SELECT DISTINCT count(*) FROM items GROUP BY n ORDER BY n", true},
		{"Error: partial DISTINCT tuple order does not determine the page", "SELECT DISTINCT count(*),sum(rank) FROM items GROUP BY n ORDER BY 1 LIMIT 2", true},
		{"Error: an unprojected sum cannot widen decimal inputs", "SELECT rank FROM items GROUP BY rank ORDER BY sum(n)", true},
		{"Error: decimal count label collides with group key", "SELECT n, count(*) AS n FROM items GROUP BY n ORDER BY n", true},
		{"Success: HAVING null test on decimal group", "SELECT count(DISTINCT n) FROM items GROUP BY n HAVING n IS NULL", false},
		{"Success: project grouped decimal null test", "SELECT count(DISTINCT n),n IS NULL AS missing FROM items GROUP BY n ORDER BY missing,n", false},
		{"Success: order by global aggregate test alias", "SELECT count(DISTINCT n),min(n) IS NULL AS missing FROM items ORDER BY missing", false},
		{"Success: grouped DISTINCT orders by projected test ordinal", "SELECT DISTINCT count(DISTINCT n),max(n) IS NOT NULL FROM items GROUP BY rank ORDER BY 2", false},
		{"Error: DISTINCT cannot order by the inverse of a projected test", "SELECT DISTINCT max(n) IS NULL FROM items GROUP BY rank ORDER BY max(n) IS NOT NULL", true},
		{"Error: an aggregate null test in WHERE is not a group observation", "SELECT count(DISTINCT n) FROM items WHERE max(n) IS NULL", true},
		{"Error: aggregate null test cannot make a free field global", "SELECT rank FROM items ORDER BY min(n) IS NULL", true},
		{"Error: unsupported function inside null test", "SELECT count(DISTINCT n),random() IS NOT NULL FROM items", true},
		{"Success: sort by hidden grouped null test", "SELECT count(DISTINCT n) FROM items GROUP BY n ORDER BY n IS NULL,n", false},
		{"Error: project ungrouped decimal null test", "SELECT n IS NULL FROM items GROUP BY rank", true},
		{"Error: sort by ungrouped decimal null test", "SELECT rank FROM items GROUP BY rank ORDER BY n IS NULL", true},
		{"Success: decimal comparison fits after 29 filter nodes", "SELECT count(DISTINCT n) FROM items WHERE " + strings.Repeat("n IS NULL OR ", 13) + "n IS NULL GROUP BY n HAVING n = n", false},
		{"Error: decimal comparison cannot fit after 30 filter nodes", "SELECT count(DISTINCT n) FROM items WHERE NOT (" + strings.Repeat("n IS NULL OR ", 13) + "n IS NULL) GROUP BY n HAVING n = n", true},
		{"Error: group null test cannot fit after 31 filter nodes", "SELECT count(DISTINCT n) FROM items WHERE " + strings.Repeat("n IS NULL OR ", 14) + "n IS NULL GROUP BY n HAVING n IS NULL", true},
		{"Success: HAVING tests a decimal extremum over nongrouped inputs", "SELECT count(DISTINCT n) FROM items GROUP BY rank HAVING max(n) IS NULL", false},
		{"Error: decimal WHERE cannot use the same aggregate", "SELECT count(DISTINCT n) FROM items WHERE max(n) IS NULL GROUP BY rank", true},
		{"Error: HAVING null test on ungrouped decimal", "SELECT count(*) FROM items GROUP BY rank HAVING n IS NULL", true},
		{"Error: HAVING comparison of ungrouped decimals", "SELECT count(*) FROM items GROUP BY rank HAVING n = n", true},
		{"Error: OR cannot hide an ungrouped decimal operand", "SELECT count(*) FROM items GROUP BY rank HAVING count(*) > 0 OR n = n", true},
		{"Success: decimal groups filtered by row count", "SELECT count(DISTINCT n) FROM items GROUP BY n HAVING count(*) > 1", false},
		{"Error: decimal extrema need a decimal comparison binding", "SELECT n FROM items GROUP BY n HAVING max(n) > 1", true},
		{"Success: decimal extrema compare on either side of a typed literal", "SELECT count(DISTINCT n) FROM items HAVING min(n) < '0.0000'::numeric(38,4) OR NULL::numeric(38,4) IS NOT DISTINCT FROM max(n)", false},
		{"Success: extrema compare to a same-type grouping field or another extremum", "SELECT count(DISTINCT n) FROM items GROUP BY peer HAVING max(n) > peer AND min(n) < max(peer)", false},
		{"Error: decimal extrema cannot compare different precisions", "SELECT count(DISTINCT n) FROM items HAVING min(n) < max(amount)", true},
		{"Error: ungrouped field beside a decimal extremum", "SELECT count(DISTINCT n) FROM items HAVING min(n) = n", true},
		{"Error: a count cannot stand for a decimal extremum", "SELECT count(DISTINCT n) FROM items HAVING count(*) > max(n)", true},
		{"Error: count cannot be compared to an ungrouped field", "SELECT n FROM items GROUP BY n HAVING count(*) > rank", true},
		{"Error: grouped decimal inputs do not admit comparisons", "SELECT count(*) FROM items WHERE rank > 0 GROUP BY n", true},
		{"Success: count alongside typed extrema", "SELECT count(DISTINCT n), min(n)::numeric(38,4) AS lo, max(DISTINCT n)::numeric(38,4) AS hi FROM items", false},
		{"Error: untyped extremum", "SELECT min(n) FROM items", true},
		{"Success: decimal literal extremum with exact scale", "SELECT count(DISTINCT n), min(DISTINCT '-0.01'::numeric(2,2))::numeric(2,2) AS lo FROM items ORDER BY lo", false},
		{"Error: uncast decimal literal extremum", "SELECT min('0.01'::numeric(2,2)) FROM items", true},
		{"Error: decimal literal extremum cast changes scale", "SELECT min('0.01'::numeric(2,2))::numeric(2,1) FROM items", true},
		{"Success: decimal and integer extrema without aliases", "SELECT count(DISTINCT n), min(n)::numeric(38,4), max(rank) FROM items", false},
		{"Success: integer sum alongside decimal count", "SELECT count(DISTINCT n), sum(DISTINCT rank) FROM items", false},
		{"Success: binary text extremum alongside decimal count", `SELECT count(DISTINCT n), min(label COLLATE pg_catalog."C") FROM items`, false},
		{"Error: text extremum without binary collation", `SELECT count(DISTINCT n), min(label) FROM items`, true},
		{"Success: literal count beside decimal distinct count", `SELECT count(DISTINCT n), count(1) FROM items`, false},
		{"Success: literal sum beside decimal count", `SELECT count(DISTINCT n), sum(1) FROM items HAVING sum(DISTINCT -2) = -2`, false},
		{"Error: literal sum cannot assume an integer width for bare NULL", `SELECT sum(NULL) FROM items`, true},
		{"Success: cast preserves the exact wide literal sum", `SELECT count(DISTINCT n), sum(2147483648)::numeric(38) FROM items`, false},
		{"Success: distinct decimal literal sum needs no spare digits", `SELECT count(DISTINCT n), sum(DISTINCT '1.25'::numeric(38,2))::numeric(38,2) FROM items`, false},
		{"Error: decimal literal sum cannot change scale", `SELECT sum('1.25'::numeric(12,2))::numeric(38) FROM items`, true},
		{"Success: wide declared decimal literal with a small negative coefficient", `SELECT count(DISTINCT n), sum('-1.25'::numeric(38,2))::numeric(38,2) FROM items`, false},
		{"Error: repeated literal coefficient exceeds bounded input precision", `SELECT sum('9999999999999999999999999999999999.99'::numeric(38,2))::numeric(38,2) FROM items`, true},
		{"Success: DISTINCT wide sum grouped by projected position", "SELECT count(DISTINCT n), n AS k, sum(DISTINCT n)::numeric(38,4) FROM items GROUP BY 2", false},
		{"Error: plain wide sum repeats the grouped field", "SELECT n, sum(n)::numeric(38,4) FROM items GROUP BY 1", true},
		{"Error: a different grouped field cannot bound a wide DISTINCT sum", "SELECT rank, sum(DISTINCT n)::numeric(38,4) FROM items GROUP BY 1", true},
		{"Success: WHERE admits only NULL sum inputs", "SELECT count(DISTINCT n), sum(n)::numeric(38,4) FROM items WHERE n IS NULL", false},
		{"Success: comparison with NULL excludes all sum inputs", "SELECT count(DISTINCT n),sum(n)::numeric(38,4) FROM items WHERE n < NULL::numeric(38,4)", false},
		{"Success: null literal cannot be present", "SELECT count(DISTINCT n),sum(n)::numeric(38,4) FROM items WHERE NULL::boolean IS NOT NULL", false},
		{"Success: UNKNOWN comparison is never FALSE", "SELECT count(DISTINCT n),sum(n)::numeric(38,4) FROM items WHERE (n < NULL::numeric(38,4)) IS FALSE", false},
		{"Error: UNKNOWN comparison is not FALSE", "SELECT sum(n)::numeric(38,4) FROM items WHERE (n < NULL::numeric(38,4)) IS NOT FALSE", true},
		{"Error: false is present and does not bound the sum", "SELECT sum(n)::numeric(38,4) FROM items WHERE false IS NOT NULL", true},
		{"Success: negated disjunction excludes all sum inputs", "SELECT count(DISTINCT n),sum(n)::numeric(38,4) FROM items WHERE NOT (n < NULL::numeric(38,4) OR n IS NULL)", false},
		{"Error: negated conjunction may admit full-width values", "SELECT sum(n)::numeric(38,4) FROM items WHERE NOT (n < NULL::numeric(38,4) AND n IS NULL)", true},
		{"Error: null-safe inequality with NULL admits non-NULL coefficients", "SELECT sum(n)::numeric(38,4) FROM items WHERE n IS DISTINCT FROM NULL::numeric(38,4)", true},
		{"Success: bounded coefficient in a full-precision field", "SELECT count(DISTINCT n),sum(n)::numeric(38,4) FROM items WHERE '-0.0001'::numeric(38,4) = n", false},
		{"Success: two required conjuncts fix different wide sum fields", "SELECT count(DISTINCT n),sum(n)::numeric(38,4),sum(peer)::numeric(38,4) FROM items WHERE peer IS NULL AND n = '-0.0001'::numeric(38,4)", false},
		{"Error: an alternative need not satisfy the fixed coefficient", "SELECT sum(n)::numeric(38,4) FROM items WHERE peer IS NULL OR n = '-0.0001'::numeric(38,4)", true},
		{"Success: DISTINCT counts the fixed maximum coefficient once", "SELECT count(DISTINCT n),sum(DISTINCT n)::numeric(38,4) FROM items WHERE n IS NOT DISTINCT FROM '9999999999999999999999999999999999.9999'::numeric(38,4)", false},
		{"Error: ordinary sum can repeat the fixed maximum", "SELECT sum(n)::numeric(38,4) FROM items WHERE n = '9999999999999999999999999999999999.9999'::numeric(38,4)", true},
		{"Error: range predicate does not fix the coefficient", "SELECT sum(DISTINCT n)::numeric(38,4) FROM items WHERE n < '0.0001'::numeric(38,4)", true},
		{"Error: WHERE on another field cannot bound the sum", "SELECT sum(n)::numeric(38,4) FROM items WHERE rank IS NULL", true},
		{"Error: HAVING cannot exclude inputs before accumulation", "SELECT sum(n)::numeric(38,4) FROM items HAVING max(n) IS NULL", true},
		{"Success: 35-digit coefficient fits 4096 repetitions", `SELECT count(DISTINCT n), sum('-10000000000000000000000000000000000'::numeric(38,0))::numeric(38,0) FROM items`, false},
		{"Success: last fitting scale-four literal", "SELECT count(DISTINCT n),sum(" + lastFit + ")::numeric(38,4) FROM items", false},
		{"Error: next scale-four literal overflows", "SELECT count(DISTINCT n),sum(" + firstOverflow + ")::numeric(38,4) FROM items", true},
		{"Success: last fitting field coefficient in hidden sum", "SELECT count(DISTINCT n) FROM items WHERE n = " + lastFit + " HAVING sum(n) IS NOT NULL", false},
		{"Error: hidden sum still needs headroom", "SELECT count(DISTINCT n) FROM items WHERE n = " + firstOverflow + " HAVING sum(n) IS NOT NULL", true},
		{"Success: cast preserves a distinct typed NULL bigint sum", `SELECT count(DISTINCT n), sum(DISTINCT NULL::bigint)::numeric(38,0) FROM items`, false},
		{"Error: bare wide literal sum loses result precision", `SELECT sum(2147483648) FROM items`, true},
		{"Error: cast cannot rescale a wide literal sum", `SELECT sum(2147483648)::numeric(38,1) FROM items`, true},
		{"Error: cast changes the type of the integer sum", "SELECT sum(rank)::numeric(38,4) FROM items", true},
		{"Error: cast changes the type of an integer extremum", "SELECT max(rank)::numeric(38,4) FROM items", true},
		{"Error: rescaled extremum", "SELECT max(n)::numeric(38,3) AS hi FROM items", true},
		{"Error: omitted scale would round a fractional extremum", "SELECT max(n)::numeric(38) AS hi FROM items", true},
		{"Error: narrowed extremum", "SELECT min(n)::numeric(37,4) AS lo FROM items", true},
		{"Error: decimal extrema do not enable sum", "SELECT min(n)::numeric(38,4) AS lo, sum(n) FROM items", true},
		{"Error: no modifiers on numeric cast", "SELECT max(n)::numeric AS hi FROM items", true},
		{"Error: cast changes count output type", "SELECT count(n)::numeric(38,4) AS hi FROM items", true},
		{"Error: explicit collation on decimal", `SELECT count(DISTINCT n COLLATE pg_catalog."C") FROM items`, true},
	} {
		ast, err := pg.Parse(test.sql)
		if err != nil {
			t.Fatal(test.name, err)
		}
		q, err := Projection(t.Context(), ast.Stmts[0].Stmt, info)
		if (err != nil) != test.wantErr || (q.Wire() == nil) != test.wantErr {
			t.Fatal(test.name, q.Wire(), err)
		}
		if !test.wantErr {
			call := q.Wire().Select[0].Expression.GetCall()
			if call.GetFunction() != pb.Function_FUNCTION_COUNT || !call.Distinct || len(call.Arguments) != 1 ||
				call.Arguments[0].GetColumn().GetFieldId() != 7 {
				t.Fatal(test.name, call)
			}
		}
	}
}
