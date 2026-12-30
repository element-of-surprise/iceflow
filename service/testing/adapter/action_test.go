package adapter

import (
	"bytes"
	"encoding/json"
	"slices"
	"strings"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/gostdlib/base/values/sizes"
	pg "github.com/pganalyze/pg_query_go/v6"
	"google.golang.org/protobuf/encoding/protojson"
)

// TestReadJoinedAction checks star expansion, relation-qualified IDs, merged outer keys, predicate bounds and post-join filtering.
func TestReadJoinedAction(t *testing.T) {
	t.Parallel()
	i32 := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT32}}
	table := func(name string, fields ...*pb.Field) *pb.TableInfo {
		return &pb.TableInfo{Table: &pb.TableIdentifier{Namespace: "fixture", Name: name}, Schema: &pb.Schema{Fields: fields}}
	}
	text := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_STRING}}
	left := table("l", &pb.Field{Id: 17, Name: "v", Type: text}, &pb.Field{Id: 3, Name: "k", Type: i32})
	right := table("r", &pb.Field{Id: 17, Name: "k", Type: i32}, &pb.Field{Id: 3, Name: "w", Type: i32})
	nested := func(depth int) string {
		return "SELECT * FROM " + strings.Repeat("(SELECT * FROM ", depth) + "l" +
			strings.Repeat(") x", depth) + " JOIN r USING(k)"
	}
	tests := []struct {
		name, sql, key, filter string
		wantErr                bool
	}{
		{"Success: merged full key", `SELECT * FROM l FULL JOIN r USING (k) WHERE k = 1 ORDER BY k DESC NULLS LAST, v COLLATE pg_catalog."C"`, "both", "both", false},
		{"Success: left key and right filter", "SELECT * FROM l LEFT JOIN r USING (k) WHERE w = 1", "l", "r", false},
		{"Success: collated literal preserves qualified text input", `SELECT * FROM l RIGHT JOIN r USING(k) WHERE l.v < 'a' COLLATE pg_catalog."C"`, "r", "l", false},
		{"Error: joined comparison cannot assume default text collation", `SELECT * FROM l JOIN r USING(k) WHERE l.v = 'a'`, "", "", true},
		{"Error: compared counts cannot hide a computed full join key", `SELECT count(*) > count(k) FROM l FULL JOIN r USING(k)`, "", "", true},
		{"Error: compared count literal is outside the direct-field profile", `SELECT count(NULL) = count(*) FROM l JOIN r USING(k)`, "", "", true},
		{"Error: count threshold cannot discard a numeric cast", `SELECT count(*) > 1::numeric FROM l JOIN r USING(k)`, "", "", true},
		{"Error: joined count cannot truncate a fractional threshold", `SELECT count(*) < 2147483648.5 FROM l JOIN r USING(k)`, "", "", true},
		{"Error: joined count cannot wrap an oversized threshold", `SELECT 9223372036854775808 > count(*) FROM l JOIN r USING(k)`, "", "", true},
		{"Error: DISTINCT cannot order by reversed count comparison", `SELECT DISTINCT count(*) > count(r.w) FROM l JOIN r USING(k) GROUP BY l.k ORDER BY count(r.w) > count(*)`, "", "", true},
		{"Error: numeric cast cannot change the type of an INT32 join sum", `SELECT sum(r.w)::numeric(38) FROM l JOIN r USING(k)`, "", "", true},
		{"Error: numeric cast cannot change the type of a joined count", `SELECT count(*)::numeric(38) FROM l JOIN r USING(k)`, "", "", true},
		{"Error: joined comparison checks both collations", `SELECT * FROM l JOIN r USING(k) WHERE l.v COLLATE pg_catalog."C" = 'a' COLLATE bad`, "", "", true},
		{"Success: post-filter compares opposite inputs", "SELECT * FROM l LEFT JOIN r USING (k) WHERE l.k < w", "l", "l", false},
		{"Error: joined filter cannot compare integer to text", "SELECT * FROM l JOIN r USING (k) WHERE w = v", "", "", true},
		{"Error: literal-first comparison cannot coerce explicit bigint to integer", "SELECT * FROM l JOIN r USING(k) WHERE 1::bigint < r.w", "", "", true},
		{"Error: joined filter cannot infer ambiguous right operand", "SELECT * FROM l JOIN r ON l.k = r.k WHERE w = k", "", "", true},
		{"Error: unresolved branch after a true disjunct", "SELECT * FROM l JOIN r USING (k) WHERE true OR missing = 1", "", "", true},
		{"Error: joined predicate exceeds node budget", "SELECT * FROM l JOIN r USING (k) WHERE " + strings.Repeat("k = 1 OR ", 31) + "k = 2", "", "", true},
		{"Success: right key", "SELECT * FROM l RIGHT JOIN r USING (k)", "r", "", false},
		{"Success: USING alias star keeps both inputs visible", "SELECT x.*,l.v,r.w FROM l RIGHT JOIN r USING(k) AS x WHERE x.k = 1", "r", "r", false},
		{"Error: USING alias exposes no non-key column", "SELECT x.v FROM l JOIN r USING(k) AS x", "", "", true},
		{"Error: USING alias collides with an input qualifier", "SELECT * FROM l JOIN r USING(k) AS r", "", "", true},
		{"Success: aliases can exchange physical names", "SELECT * FROM l AS r LEFT JOIN r AS l USING (k) WHERE l.w = 1", "l", "r", false},
		{"Error: hidden physical qualifier", "SELECT l.* FROM l AS x JOIN r USING (k)", "", "", true},
		{"Success: identity subquery with positional alias", "SELECT k,x.label AS v,r.w FROM (SELECT * FROM l) AS x(label,k) LEFT JOIN r USING(k)", "l", "", false},
		{"Success: the inner alias qualifies only the projected star", "SELECT k,x.v,r.w FROM (SELECT z.* FROM l AS z) x LEFT JOIN r USING(k)", "l", "", false},
		{"Error: inner alias hides the physical qualifier", "SELECT * FROM (SELECT l.* FROM l AS z) x JOIN r USING(k)", "", "", true},
		{"Success: inner positional rename survives the derived star", "SELECT k,x.label AS v,r.w FROM (SELECT z.* FROM l AS z(label)) x JOIN r USING(k)", "l", "", false},
		{"Success: a shorter outer rename preserves the inner suffix", "SELECT x.key AS k,x.final AS v,r.w FROM (SELECT * FROM l AS z(label,key)) x(final) LEFT JOIN r ON x.key=r.k", "l", "", false},
		{"Success: nested aliases preserve key position", "SELECT x.key AS k,x.final AS v,r.w FROM (SELECT m.* FROM (SELECT z.* FROM l AS z(label,key)) m(mid)) x(final) JOIN r ON x.key=r.k", "l", "", false},
		{"Success: eight named star wrappers", nested(8), "l", "", false},
		{"Error: ninth star wrapper exceeds bound", nested(9), "", "", true},
		{"Error: outer star cannot see a twice-hidden qualifier", "SELECT * FROM (SELECT z.* FROM (SELECT * FROM l z) m) x JOIN r USING(k)", "", "", true},
		{"Error: inner filter is not an identity scan", "SELECT * FROM (SELECT * FROM (SELECT * FROM l WHERE false) m) x JOIN r USING(k)", "", "", true},
		{"Error: overwritten inner name is no longer visible", "SELECT x.label FROM (SELECT * FROM l AS z(label,key)) x(final) JOIN r ON x.key=r.k", "", "", true},
		{"Error: shorter outer prefix cannot hide too many inner aliases", "SELECT x.k FROM (SELECT * FROM l AS z(v,k,extra)) x(label) JOIN r USING(k)", "", "", true},
		{"Error: subquery alias hides the physical qualifier", "SELECT l.* FROM (SELECT * FROM l) x JOIN r USING(k)", "", "", true},
		{"Error: derived filter cannot be dropped", "SELECT * FROM (SELECT * FROM l WHERE false) x JOIN r USING(k)", "", "", true},
		{"Error: derived projection cannot be replaced with a star", "SELECT * FROM (SELECT k FROM l) x JOIN r USING(k)", "", "", true},
		{"Error: derived limit cannot be dropped", "SELECT * FROM (SELECT * FROM l LIMIT 1) x JOIN r USING(k)", "", "", true},
		{"Error: alias collides with unchanged qualifier", "SELECT * FROM l AS r JOIN r USING (k)", "", "", true},
		{"Error: renamed key has incompatible type", "SELECT * FROM l AS x(k,v) JOIN r USING (k)", "", "", true},
		{"Error: alias duplicates an unrenamed trailing field", "SELECT * FROM l AS x(k) JOIN r USING (k)", "", "", true},
		{"Error: excess alias cannot create a field", "SELECT * FROM l AS x(a,b,c) JOIN r ON x.b=r.k", "", "", true},
		{"Error: original name hidden by column alias", "SELECT x.v FROM l AS x(label) JOIN r USING(k)", "", "", true},
		{"Error: unbound peer", "SELECT * FROM l JOIN other USING (k)", "", "", true},
		{"Error: CROSS does not merge same-name columns", "SELECT k FROM l CROSS JOIN r", "", "", true},
		{"Success: NATURAL JOIN binds the single common name, not identical IDs", "SELECT * FROM l NATURAL JOIN r", "l", "", false},
		{"Error: comma list cannot omit a third input", "SELECT * FROM l,r,l x", "", "", true},
		{"Error: comma list cannot flatten a nested join", "SELECT * FROM l,r JOIN l x ON r.k=x.k", "", "", true},
		{"Error: DISTINCT cannot order by same field ID on peer", "SELECT DISTINCT l.k FROM l,r ORDER BY r.w", "", "", true},
		{"Error: literal label shadows a joined input sort key", "SELECT 1 AS k,r.w FROM l JOIN r USING(k) ORDER BY k", "", "", true},
		{"Error: a literal does not order the other joined projection", "SELECT 1,r.w FROM l,r LIMIT 2", "", "", true},
		{"Error: DISTINCT cannot sort one side of a projected merged FULL key", "SELECT DISTINCT k FROM l FULL JOIN r USING(k) ORDER BY l.k", "", "", true},
		{"Error: DISTINCT null test cannot order by its peer", "SELECT DISTINCT l.k IS NULL FROM l FULL JOIN r USING(k) ORDER BY r.k IS NULL", "", "", true},
		{"Error: DISTINCT merged null test cannot order by one input", "SELECT DISTINCT k IS NULL FROM l FULL JOIN r USING(k) ORDER BY l.k IS NULL", "", "", true},
		{"Error: DISTINCT null test cannot order by its negation", "SELECT DISTINCT l.k IS NULL FROM l FULL JOIN r USING(k) ORDER BY l.k IS NOT NULL", "", "", true},
		{"Error: DISTINCT negated null test cannot drop NOT in ordering", "SELECT DISTINCT NOT (l.k IS NULL) FROM l FULL JOIN r USING(k) ORDER BY l.k IS NULL", "", "", true},
		{"Error: joined projection cannot negate an arbitrary comparison", "SELECT NOT (l.k = r.k) FROM l FULL JOIN r USING(k)", "", "", true},
		{"Error: grouped projection cannot negate a field null test", "SELECT NOT (l.k IS NULL) FROM l FULL JOIN r USING(k) GROUP BY l.k", "", "", true},
		{"Error: DISTINCT cannot assume text collation", "SELECT DISTINCT l.v FROM l,r", "", "", true},
		{"Error: DISTINCT ON is not ordinary deduplication", "SELECT DISTINCT ON (l.k) r.w FROM l,r", "", "", true},
		{"Error: reversed first table cannot substitute itself for the peer", "SELECT * FROM r JOIN r USING (k)", "", "", true},
		{"Error: unknown qualified star", "SELECT other.* FROM l JOIN r USING (k)", "", "", true},
		{"Error: second USING key missing on the right", "SELECT * FROM l JOIN r USING (k,v)", "", "", true},
		{"Error: repeated USING key", "SELECT * FROM l JOIN r USING (k,k)", "", "", true},
		{"Error: ON does not merge identically named outputs", "SELECT * FROM l JOIN r ON l.k = r.k ORDER BY k", "", "", true},
		{"Error: FULL ON compares fields from only one table", "SELECT * FROM l FULL JOIN r ON r.w = r.k", "", "", true},
		{"Error: same-side comparison still needs matching field types", "SELECT * FROM l JOIN r ON l.k=r.k AND l.v=l.k", "", "", true},
		{"Error: explicit literal cast disagrees with joined field type", "SELECT * FROM l LEFT JOIN r ON r.w=1::bigint", "", "", true},
		{"Error: ON checks both text collations", `SELECT * FROM l JOIN r ON l.v COLLATE bad = 'a' COLLATE pg_catalog."C"`, "", "", true},
		{"Error: explicit collation does not stringify an ON key", `SELECT * FROM l JOIN r ON r.w COLLATE pg_catalog."C" = '1'`, "", "", true},
		{"Error: FULL join cannot substitute field-literal equality for an input key", "SELECT * FROM l FULL JOIN r ON r.w=1", "", "", true},
		{"Error: FULL disjunction does not supply a required equality", "SELECT * FROM l FULL JOIN r ON l.k=r.k OR l.k=r.k", "", "", true},
		{"Error: nested conjunction still resolves both operands", "SELECT * FROM l JOIN r ON l.k=r.k OR (l.k=r.k AND r.k=missing)", "", "", true},
		{"Error: nested negations exceed predicate depth", "SELECT * FROM l JOIN r ON " + strings.Repeat("NOT (", 8) + "l.k=r.k" + strings.Repeat(")", 8), "", "", true},
		{"Error: excess conjuncts exceed predicate budget", "SELECT * FROM l JOIN r ON " + strings.Repeat("l.k=r.k AND ", 31) + "l.k=r.k", "", "", true},
		{"Error: ON arithmetic is not a comparison", "SELECT * FROM l JOIN r ON l.k + r.k", "", "", true},
		{"Error: ON cannot coerce an integer literal to Boolean", "SELECT * FROM l JOIN r ON 1", "", "", true},
		{"Error: ON cannot discard a non-Boolean NULL cast", "SELECT * FROM l JOIN r ON NULL::integer", "", "", true},
		{"Error: ON null test cannot choose between two inputs named k", "SELECT * FROM l JOIN r ON k IS NULL", "", "", true},
		{"Error: other side is not the tested grouping key", "SELECT r.k IS NULL FROM l LEFT JOIN r USING(k) GROUP BY l.k", "", "", true},
		{"Error: sorting a joined null test does not order its projected operand", "SELECT l.k IS NULL,l.k FROM l LEFT JOIN r USING(k) GROUP BY l.k ORDER BY 1 LIMIT 2", "", "", true},
		{"Error: ON cannot coerce an integer field to Boolean", "SELECT * FROM l JOIN r ON r.w", "", "", true},
		{"Error: FULL null test supplies no equality key", "SELECT * FROM l FULL JOIN r ON r.w IS NOT NULL", "", "", true},
		{"Error: FULL inequality lacks a joinable equality key", "SELECT * FROM l FULL JOIN r ON l.k <= r.k", "", "", true},
		{"Error: FULL conjunction of comparisons has no ordinary equality", "SELECT * FROM l FULL JOIN r ON l.k <= r.k AND l.k IS NOT DISTINCT FROM r.w", "", "", true},
		{"Error: FULL null-safe equality is not a joinable equality key", "SELECT * FROM l FULL JOIN r ON l.k IS NOT DISTINCT FROM r.k", "", "", true},
		{"Success: ON binds the unique bare name of a positionally renamed input", "SELECT l.k,l.v,r.w FROM l JOIN r AS r(other,w) ON l.k=other", "l", "", false},
		{"Error: same label names different expressions", "SELECT l.k AS w, r.k AS w FROM l FULL JOIN r USING (k) ORDER BY w", "", "", true},
		{"Error: WHERE does not see select aliases", "SELECT l.k AS projected FROM l JOIN r USING (k) WHERE projected IS NULL", "", "", true},
		{"Error: ordinal exceeds expanded projection", "SELECT r.* FROM l JOIN r USING (k) ORDER BY 3", "", "", true},
		{"Error: same field ID on other input does not order the page", "SELECT l.k FROM l JOIN r USING(k) ORDER BY r.w LIMIT 1", "", "", true},
		{"Error: one input key does not order a FULL merged key", "SELECT k FROM l FULL JOIN r USING(k) ORDER BY l.k OFFSET 1", "", "", true},
		{"Error: one input does not determine the merged null test within a page", "SELECT k IS NULL FROM l FULL JOIN r USING(k) ORDER BY l.k LIMIT 1", "", "", true},
		{"Error: same field ID on a peer does not order a null test", "SELECT l.k IS NOT NULL FROM l,r ORDER BY r.w OFFSET 1", "", "", true},
		{"Error: whole join mixes a field with COUNT", "SELECT count(*), l.k FROM l JOIN r USING(k)", "", "", true},
		{"Error: qualified order key remains a free field", "SELECT count(*) AS k FROM l JOIN r USING(k) ORDER BY l.k", "", "", true},
		{"Error: joined COUNT cannot silently drop a computed argument", "SELECT count(1 + 1) FROM l JOIN r USING(k)", "", "", true},
		{"Error: merged FULL key is not a direct aggregate argument", "SELECT max(k) FROM l FULL JOIN r USING(k)", "", "", true},
		{"Error: same field ID on the other relation is not grouped", "SELECT r.w,count(*) FROM l JOIN r USING(k) GROUP BY l.k", "", "", true},
		{"Error: ambiguous input wins over a unique output label in GROUP BY", "SELECT l.k AS k FROM l JOIN r ON l.k=r.k GROUP BY k", "", "", true},
		{"Error: grouping ordinal refers to an aggregate", "SELECT r.w,count(*) FROM l JOIN r USING(k) GROUP BY 2", "", "", true},
		{"Error: ambiguous grouping output name", "SELECT r.w AS z,l.k AS z FROM l JOIN r USING(k) GROUP BY z", "", "", true},
		{"Error: FULL merged key is not the grouped input key", "SELECT k,count(*) FROM l FULL JOIN r USING(k) GROUP BY l.k", "", "", true},
		{"Error: ungrouped HAVING input", "SELECT count(*) FROM l JOIN r USING(k) GROUP BY l.k HAVING r.w IS NULL", "", "", true},
		{"Error: global HAVING cannot read a raw field", "SELECT count(*) FROM l JOIN r USING(k) HAVING r.w IS NULL", "", "", true},
		{"Error: HAVING cannot collapse an ungrouped projection", "SELECT l.k FROM l JOIN r USING(k) HAVING count(*)>0", "", "", true},
		{"Error: HAVING aggregate cannot read a projection alias", "SELECT l.k AS z FROM l JOIN r USING(k) GROUP BY l.k HAVING count(z)>0", "", "", true},
		{"Error: WHERE cannot compare a key to an aggregate", "SELECT l.k FROM l JOIN r USING(k) WHERE l.k=max(r.w) GROUP BY l.k", "", "", true},
		{"Error: sorting a count cannot order another projected count", "SELECT count(l.k) AS k,count(r.k) FROM l LEFT JOIN r USING(k) GROUP BY l.k ORDER BY k LIMIT 1", "", "", true},
		{"Error: hidden count cannot bind an output-only label", "SELECT l.k AS z FROM l JOIN r USING(k) GROUP BY l.k ORDER BY count(z)", "", "", true},
		{"Error: integer extremum alone cannot break group ties", "SELECT l.k FROM l JOIN r USING(k) GROUP BY l.k ORDER BY min(r.w) LIMIT 1", "", "", true},
		{"Error: outer collation cannot choose the inner extremum", `SELECT l.k FROM l JOIN r USING(k) GROUP BY l.k ORDER BY min(l.v) COLLATE pg_catalog."C"`, "", "", true},
		{"Error: same label for differently collated counts", `SELECT count(l.v) AS n, count(l.v COLLATE pg_catalog."C") AS n FROM l JOIN r USING(k) GROUP BY l.k ORDER BY n`, "", "", true},
		{"Error: unknown and integer NULL counts share an ambiguous label", `SELECT count(NULL) AS n, count(NULL::integer) AS n FROM l JOIN r USING(k) GROUP BY l.k ORDER BY n`, "", "", true},
		{"Error: testing both counts for nullness cannot resolve the ambiguous label", `SELECT count(NULL) IS NULL AS n, count(NULL::integer) IS NULL AS n FROM l JOIN r USING(k) ORDER BY n`, "", "", true},
		{"Error: testing both counts cannot erase a collation difference", `SELECT count(l.v) IS NULL AS n, count(l.v COLLATE pg_catalog."C") IS NULL AS n FROM l JOIN r USING(k) ORDER BY n`, "", "", true},
		{"Error: ordinal does not mask a nonbinary extremum", `SELECT max(l.v COLLATE pg_catalog."default") FROM l JOIN r USING(k) GROUP BY l.k ORDER BY 1`, "", "", true},
		{"Error: hidden count cannot use a computed full join key", "SELECT l.k FROM l FULL JOIN r USING(k) GROUP BY l.k ORDER BY count(k)", "", "", true},
		{"Error: grouped page omits peer grouping key", "SELECT count(*) FROM l JOIN r USING(k) GROUP BY l.k,r.w ORDER BY l.k LIMIT 1", "", "", true},
		{"Error: ordinal cannot imply text collation", "SELECT v FROM l JOIN r USING (k) ORDER BY 1", "", "", true},
		{"Error: implicit text collation is not silently replaced", "SELECT * FROM l JOIN r USING (k) ORDER BY v", "", "", true},
	}
	for _, test := range tests {
		parsed, err := pg.Parse(test.sql)
		if err != nil {
			t.Fatal(err)
		}
		wire, err := protojson.Marshal(parsed.Stmts[0].Stmt)
		if err != nil {
			t.Fatal(err)
		}
		q, err := ReadJoinedAction(t.Context(), "commit", []json.RawMessage{wire}, left, right)
		if (err != nil) != test.wantErr || (q.Wire() == nil) != test.wantErr {
			t.Fatalf("%s: plan %v, error %v", test.name, q.Wire(), err)
		}
		if test.wantErr {
			continue
		}
		p := q.Wire()
		if len(p.Select) != 3 || !slices.Equal([]string{p.Select[0].Label, p.Select[1].Label, p.Select[2].Label}, []string{"k", "v", "w"}) ||
			p.Select[1].Expression.GetColumn().GetBinding() != "l" || p.Select[2].Expression.GetColumn().GetBinding() != "r" {
			t.Fatalf("%s: wrong star expansion: %v", test.name, p)
		}
		on := p.From.GetJoin().Predicate.GetCall()
		if on.Function != pb.Function_FUNCTION_EQUAL || on.Arguments[0].GetColumn().GetFieldId() != 3 || on.Arguments[1].GetColumn().GetFieldId() != 17 {
			t.Fatalf("%s: wrong join key: %v", test.name, on)
		}
		source := func(e *pb.Expression) string {
			if e.GetCall().GetFunction() == pb.Function_FUNCTION_COALESCE && slices.EqualFunc(e.GetCall().Arguments, on.Arguments, (*pb.Expression).EqualVT) {
				return "both"
			}
			return e.GetColumn().GetBinding()
		}
		if source(p.Select[0].Expression) != test.key || (p.Filter != nil) != (test.filter != "") ||
			p.Filter != nil && source(p.Filter.GetCall().Arguments[0]) != test.filter {
			t.Fatalf("%s: wrong merged key or post-filter: %v", test.name, p)
		}
		if test.key == "both" && (len(p.OrderBy) != 2 || source(p.OrderBy[0].Expression) != "both" ||
			p.OrderBy[0].Direction != pb.Direction_DIRECTION_DESCENDING || p.OrderBy[0].Nulls != pb.NullOrder_NULL_ORDER_LAST ||
			!p.OrderBy[1].Expression.EqualVT(p.Select[1].Expression)) {
			t.Fatalf("%s: wrong ordering: %v", test.name, p.OrderBy)
		}
	}
}

// TestNaturalJoinColumns checks mixed integer and Boolean keys, their merge order, and refusals for missing
// or incompatible keys.
func TestNaturalJoinColumns(t *testing.T) {
	t.Parallel()
	integer := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT32}}
	flag := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN}}
	table := func(name string, names ...string) *pb.TableInfo {
		schema := &pb.Schema{}
		for i, field := range names {
			typ := integer
			if field == "v" {
				typ = flag
			}
			schema.Fields = append(schema.Fields, &pb.Field{Id: int32(i + 1), Name: field, Type: typ})
		}
		return &pb.TableInfo{Table: &pb.TableIdentifier{Namespace: "fixture", Name: name}, Schema: schema}
	}
	for _, test := range []struct {
		name, clause string
		fields       []string
		want         []string
		wantErr      bool
	}{
		{"Error: explicit missing key cannot become a keyless join", "LEFT JOIN r USING(k)", []string{"K", "other"}, nil, true},
		{"Success: natural keys follow left schema order", "NATURAL JOIN r", []string{"v", "k"}, []string{"k", "v"}, false},
		{"Success: explicit keys follow clause order", "JOIN r USING(v,k)", []string{"v", "k"}, []string{"v", "k"}, false},
		{"Error: negated equality is not a FULL join key", "FULL JOIN r ON NOT (l.k=r.k)", []string{"v", "k"}, nil, true},
		{"Success: ordered merged Boolean post-filter", "NATURAL JOIN r WHERE v >= false", []string{"v", "k"}, []string{"k", "v"}, false},
		{"Success: merged Boolean truth test", "NATURAL JOIN r WHERE NOT v IS UNKNOWN", []string{"v", "k"}, []string{"k", "v"}, false},
		{"Error: integer is not implicitly Boolean", "NATURAL JOIN r WHERE NOT k", []string{"v", "k"}, nil, true},
		{"Error: unqualified Boolean is ambiguous without merging", "JOIN r ON l.k=r.k WHERE v", []string{"v", "k"}, nil, true},
		{"Error: Boolean is not an integer key", "JOIN r ON l.v = r.k", []string{"v", "k"}, nil, true},
		{"Error: truth test needs a Boolean field", "LEFT JOIN r ON l.k IS UNKNOWN", []string{"v", "k"}, nil, true},
		{"Error: bare ON field is ambiguous", "LEFT JOIN r ON v IS UNKNOWN", []string{"v", "k"}, nil, true},
		{"Error: opposite operand does not disambiguate bare key", "JOIN r ON k=r.k", []string{"k"}, nil, true},
		{"Error: FULL truth test lacks equality key", "FULL JOIN r ON r.v IS TRUE", []string{"v", "k"}, nil, true},
	} {
		parsed, err := pg.Parse("SELECT * FROM l " + test.clause)
		if err != nil {
			t.Fatal(err)
		}
		q, err := JoinedProjection(t.Context(), parsed.Stmts[0].Stmt, table("l", "k", "v"), table("r", test.fields...))
		p := q.Wire()
		if (err != nil) != test.wantErr || (p == nil) != test.wantErr {
			t.Fatalf("%s: query %v, error %v", test.name, q.Wire(), err)
		}
		if !test.wantErr && (len(p.Select) != 2 || p.Select[0].Label != test.want[0] || p.Select[1].Label != test.want[1] ||
			p.From.GetJoin().Predicate.GetCall().Function != pb.Function_FUNCTION_AND) {
			t.Fatalf("%s: wrong merged columns or condition: %v", test.name, p)
		}
	}
}

// TestTemporalJoinTypes requires identical logical types on both sides, including in the post-join filter.
func TestTemporalJoinTypes(t *testing.T) {
	t.Parallel()
	const wall = pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMP
	const instant = pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMPTZ
	table := func(name string, kind pb.PrimitiveType) *pb.TableInfo {
		typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: kind}}
		return &pb.TableInfo{Table: &pb.TableIdentifier{Namespace: "fixture", Name: name},
			Schema: &pb.Schema{Fields: []*pb.Field{{Id: 1, Name: "t", Type: typ}}}}
	}
	tests := []struct {
		name, from string
		right      pb.PrimitiveType
		wantErr    bool
	}{
		{"Success: merged wall timestamp", "l FULL JOIN r USING(t) ORDER BY t", wall, false},
		{"Error: wall timestamp and instant are not the same join key", "l JOIN r USING(t)", instant, true},
		{"Error: post-join comparison cannot assume a time zone", "l CROSS JOIN r WHERE l.t = r.t", instant, true},
		{"Error: explicit instant literal cannot be compared to a wall timestamp", "l,r WHERE l.t = TIMESTAMPTZ '2000-01-01 00:00:00Z'", wall, true},
	}
	for _, test := range tests {
		tree, err := pg.Parse("SELECT * FROM " + test.from)
		if err != nil {
			t.Fatal(err)
		}
		plan, err := JoinedProjection(t.Context(), tree.Stmts[0].Stmt, table("l", wall), table("r", test.right))
		if (err != nil) != test.wantErr || (plan.Wire() == nil) != test.wantErr {
			t.Errorf("%s: plan %v, error %v", test.name, plan.Wire(), err)
		}
	}
}

// TestJoinedSumKeys checks the precision, cast, scope and ordering requirements for sums of BIGINT and decimal fields.
func TestJoinedSumKeys(t *testing.T) {
	t.Parallel()
	integer := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}
	decimal := func(p uint32) *pb.DataType {
		return &pb.DataType{Kind: &pb.DataType_Decimal{Decimal: &pb.DecimalType{Precision: p, Scale: 4}}}
	}
	tab := &pb.TableInfo{Table: &pb.TableIdentifier{Namespace: "fixture", Name: "items"},
		Schema: &pb.Schema{Fields: []*pb.Field{{Id: 1, Name: "n", Type: integer},
			{Id: 2, Name: "amount", Type: decimal(34)}, {Id: 3, Name: "wide", Type: decimal(35)}}}}
	const from = " FROM items l LEFT JOIN items r ON l.n=r.n "
	const sum = "sum(r.n)::numeric(38)"
	tests := []struct {
		name, sql string
		wantErr   bool
	}{
		{"Success: explicit decimal sum resolves as a hidden sort key", "SELECT l.n" + from + "GROUP BY l.n ORDER BY " + sum + ",l.n LIMIT 1", false},
		{"Success: casted aggregates compare as group values rather than literals", "SELECT count(*)" + from + "HAVING " + sum + " > sum(l.n)::numeric(38)", false},
		{"Success: unprojected BIGINT sums compare across bindings", "SELECT count(*)" + from + "HAVING sum(l.n) >= " + sum, false},
		{"Error: uncast BIGINT sum cannot escape as a projection", "SELECT sum(r.n)" + from, true},
		{"Success: only the Boolean escapes a wide sum null test", "SELECT sum(r.n) IS NOT NULL" + from, false},
		{"Success: ordering by a tested aggregate forms a group", "SELECT 1" + from + "ORDER BY sum(r.n) IS NULL", false},
		{"Success: sort a tested exact decimal cast by position", "SELECT DISTINCT " + sum + " IS NULL" + from + "GROUP BY l.n ORDER BY 1", false},
		{"Error: sort label cannot erase the cast inside a null test", "SELECT " + sum + " IS NULL AS v, sum(r.n) IS NULL AS v" + from + "ORDER BY v", true},
		{"Success: identical cast under a repeated test label", "SELECT " + sum + " IS NULL AS v, " + sum + " IS NULL AS v" + from + "ORDER BY v", false},
		{"Error: a null test cannot discard a rescaling cast", "SELECT sum(r.n)::numeric(38,1) IS NULL" + from, true},
		{"Error: a tested sum still needs headroom", "SELECT sum(r.wide) IS NULL" + from, true},
		{"Success: WHERE excludes every non-NULL contribution from the right binding", "SELECT sum(r.wide) IS NULL" + from + "WHERE r.wide IS NULL", false},
		{"Error: the same field ID on the left cannot bound the right sum", "SELECT sum(r.wide) IS NULL" + from + "WHERE l.wide IS NULL", true},
		{"Error: DISTINCT cannot order by a hidden aggregate test", "SELECT DISTINCT sum(r.n) IS NULL" + from + "ORDER BY sum(l.n) IS NULL", true},
		{"Success: wide literal sum compared with a joined field sum", "SELECT count(*)" + from + "HAVING sum(2147483648) > " + sum, false},
		{"Success: joined decimal literals compare at their input scale", "SELECT count(*)" + from + "HAVING sum('1.25'::numeric(12,2)) > sum(DISTINCT '1.00'::numeric(38,2))", false},
		{"Error: DISTINCT field sum still needs headroom", "SELECT sum(DISTINCT r.wide)::numeric(38,4)" + from, true},
		{"Success: wide joined sum grouped by its exact input", "SELECT l.wide AS k,sum(DISTINCT l.wide)::numeric(38,4)" + from + "GROUP BY k", false},
		{"Error: grouping the same ID on the peer cannot bound a second SUM", "SELECT sum(DISTINCT l.wide)::numeric(38,4),sum(DISTINCT r.wide)::numeric(38,4)" + from + "GROUP BY l.wide", true},
		{"Success: WHERE NULL excludes even preserved rows from a wide field sum", "SELECT sum(l.wide)::numeric(38,4)" + from + "WHERE NULL", false},
		{"Error: HAVING false cannot narrow a wide field sum", "SELECT sum(l.wide)::numeric(38,4)" + from + "HAVING false", true},
		{"Error: joined literal sum cannot lose its scale", "SELECT sum('1.25'::numeric(12,2))::numeric(38)" + from, true},
		{"Error: uncast BIGINT literal sum cannot escape as a projection", "SELECT sum(2147483648)" + from, true},
		{"Error: DISTINCT cannot replace the projected cast with its uncast sum", "SELECT DISTINCT " + sum + from + "ORDER BY sum(r.n)", true},
		{"Error: joined sums and integer counts have different result types", "SELECT count(*)" + from + "HAVING sum(r.n) > count(l.n)", true},
		{"Error: decimal sum does not break ties between grouping keys", "SELECT l.n" + from + "GROUP BY l.n ORDER BY " + sum + " LIMIT 1", true},
		{"Error: DISTINCT cannot order by the peer sum", "SELECT DISTINCT " + sum + from + "GROUP BY l.n ORDER BY sum(l.n)::numeric(38)", true},
		{"Error: HAVING cannot elide a rescaling cast", "SELECT count(*)" + from + "HAVING " + sum + " < sum(l.n)::numeric(38,1)", true},
		{"Error: aggregate comparison is unavailable before grouping", "SELECT l.n" + from + "WHERE " + sum + " = sum(l.n)::numeric(38)", true},
		{"Success: DISTINCT decimal input sum preserves scale", "SELECT sum(DISTINCT r.amount)::numeric(38,4)" + from, false},
		{"Error: decimal result without typmod", "SELECT sum(l.amount)" + from, true},
		{"Error: rounded decimal result", "SELECT sum(l.amount)::numeric(38,2)" + from, true},
		{"Error: decimal input lacks accumulation headroom", "SELECT sum(r.wide)::numeric(38,4)" + from, true},
		{"Success: counting distinct decimals needs no accumulation headroom", "SELECT count(DISTINCT r.wide)" + from, false},
		{"Error: decimal input does not turn a count into a numeric result", "SELECT count(r.wide)::numeric(38,4)" + from, true},
		{"Success: equal-scale sums compare across scans", "SELECT count(*)" + from + "HAVING sum(l.amount) >= sum(DISTINCT r.amount)", false},
		{"Error: BIGINT scale zero does not match scale four", "SELECT count(*)" + from + "HAVING sum(l.n) >= sum(r.amount)", true},
		{"Success: decimal extremum at full input precision", "SELECT max(DISTINCT l.wide)::numeric(35,4)" + from, false},
		{"Success: joined decimal NULL extremum", "SELECT max(NULL::numeric(5,2))::numeric(5,2)" + from, false},
		{"Error: joined decimal literal extremum changes precision", "SELECT max('0.01'::numeric(5,2))::numeric(6,2)" + from, true},
		{"Error: extremum cast changes precision", "SELECT min(r.amount)::numeric(38,4)" + from, true},
		{"Error: uncast extremum exposes unconstrained numeric", "SELECT max(r.amount)" + from, true},
		{"Error: group comparison has equal scales but different precisions", "SELECT count(*)" + from + "HAVING min(l.wide) < max(r.amount)", true},
		{"Success: decimal group key compared with its peer extremum", "SELECT DISTINCT l.amount" + from + "GROUP BY 1 HAVING l.amount = max(r.amount) ORDER BY 1", false},
		{"Error: decimal group key cannot use a peer extremum of different precision", "SELECT l.amount" + from + "GROUP BY 1 HAVING l.amount = max(r.wide)", true},
	}
	for _, test := range tests {
		tree, err := pg.Parse(test.sql)
		if err != nil {
			t.Fatal(err)
		}
		plan, err := JoinedProjection(t.Context(), tree.Stmts[0].Stmt, tab, tab)
		if (err != nil) != test.wantErr || (plan.Wire() == nil) != test.wantErr {
			t.Errorf("%s: plan %v, error %v", test.name, plan.Wire(), err)
		}
	}
}

// TestReadAction requires one complete committed operation and a bounded strict AST decode. A valid leading
// operation cannot yield a plan for a rollback, an extra operation or an AST with two statement alternatives.
func TestReadAction(t *testing.T) {
	t.Parallel()
	ast, err := pg.Parse("SELECT * FROM items")
	if err != nil {
		t.Fatal(err)
	}
	wire, err := protojson.Marshal(ast.Stmts[0].Stmt)
	if err != nil {
		t.Fatal(err)
	}
	one := []json.RawMessage{wire}
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT32}}
	binding := &pb.TableInfo{Table: &pb.TableIdentifier{Namespace: "fixture", Name: "items"},
		Schema: &pb.Schema{Fields: []*pb.Field{{Id: 7, Name: "id", Type: typ}}}}
	for _, test := range []struct {
		name, end string
		ops       []json.RawMessage
		wantErr   bool
	}{
		{"Success: exact AST from the harness serializer", "commit", one, false},
		{"Error: cannot replace rollback with commit", "rollback", one, true},
		{"Error: multi-operation read cannot be split", "commit", []json.RawMessage{wire, wire}, true},
		{"Error: unknown field", "commit", []json.RawMessage{append([]byte(`{"unsupported":1,`), wire[1:]...)}, true},
		{"Error: second statement alternative", "commit", []json.RawMessage{append([]byte(`{"deleteStmt":{},`), wire[1:]...)}, true},
		{"Error: extra JSON document", "commit", []json.RawMessage{append(bytes.Clone(wire), []byte(` {}`)...)}, true},
		{"Error: oversized otherwise valid operation", "commit", []json.RawMessage{append(bytes.Repeat([]byte(" "), 256*sizes.KiB), wire...)}, true},
	} {
		q, err := ReadAction(t.Context(), test.end, test.ops, binding)
		if (err != nil) != test.wantErr || (q.Wire() == nil) != test.wantErr {
			t.Fatalf("%s: plan %v, err %v", test.name, q.Wire(), err)
		}
	}
}
