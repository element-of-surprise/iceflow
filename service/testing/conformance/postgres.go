package main

import (
	"cmp"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/gostdlib/base/context"
	"github.com/gostdlib/base/errors"
	"github.com/gostdlib/base/values/isset"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	pg "github.com/pganalyze/pg_query_go/v6"
)

type column struct {
	Name string `json:"name"`
	Type string `json:"type"`
}

type queryResult struct {
	Operation int              `json:"operation"`
	Columns   []column         `json:"columns"`
	Rows      [][]isset.String `json:"rows"`
}

// resultPresence projects fields whose explicit zero or empty value is meaningful, without decoding row cells.
type resultPresence struct {
	Operation *int `json:"operation"`
	Columns   []struct {
		Name *string `json:"name"`
		Type *string `json:"type"`
	} `json:"columns"`
}

// check requires explicit ordinals, labels and types and checks the row shape decoded from the same document.
func (s resultPresence) check(q queryResult) error {
	if s.Operation == nil {
		return fmt.Errorf("missing operation ordinal")
	}
	for i, col := range s.Columns {
		if col.Name == nil || col.Type == nil {
			return fmt.Errorf("column %d lacks its label or type", i)
		}
	}
	return q.validateShape()
}

// validateShape requires a nonnegative operation index, a type for every column and explicit columns and rows,
// including for a zero-column result. SQL NULL is a cell, not a missing row; an empty label is valid.
func (q queryResult) validateShape() error {
	if q.Operation < 0 {
		return fmt.Errorf("negative operation ordinal")
	}
	if q.Columns == nil || q.Rows == nil {
		return fmt.Errorf("expected explicit columns and rows")
	}
	for i, col := range q.Columns {
		if col.Type == "" {
			return fmt.Errorf("column %d has no type name", i)
		}
	}
	for i, row := range q.Rows {
		if row == nil || len(row) != len(q.Columns) {
			return fmt.Errorf("row %d does not match the observed columns", i)
		}
	}
	return nil
}

type tableState struct {
	Name    string      `json:"name"`
	Present bool        `json:"present"`
	Data    queryResult `json:"data"`
}

// observation records one action's outcome, query results and independently observed committed table state.
type observation struct {
	Outcome string        `json:"outcome"`
	Error   string        `json:"error,omitempty"`
	At      string        `json:"at,omitempty"`
	Results []queryResult `json:"results"`
	State   []tableState  `json:"state"`
}

type caseResult struct {
	ID           string        `json:"id"`
	Observations []observation `json:"observations"`
}

// oracleConfig refuses a blank DSN before pgx applies environment defaults, then checks the resolved destination.
// A single Unix socket is necessary, not proof that the operator's database is disposable.
func oracleConfig(dsn string) (*pgx.ConnConfig, error) {
	if strings.TrimSpace(dsn) == "" {
		return nil, fmt.Errorf("reference execution requires a nonblank disposable PostgreSQL DSN")
	}
	cfg, err := pgx.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("parse PostgreSQL oracle DSN: %w", err)
	}
	if !strings.HasPrefix(cfg.Host, "/") || cfg.Password != "" || cfg.TLSConfig != nil || len(cfg.Fallbacks) != 0 {
		return nil, fmt.Errorf("reference execution requires one disposable local Unix socket without a password, TLS or fallback hosts")
	}
	return cfg, nil
}

// openOracle verifies PostgreSQL 18.0 and pgx's simple-protocol session settings before creating any test schema.
func openOracle(ctx context.Context, dsn string) (*pgx.Conn, string, error) {
	cfg, err := oracleConfig(dsn)
	if err != nil {
		return nil, "", err
	}
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		return nil, "", fmt.Errorf("connect to PostgreSQL oracle: %w", err)
	}
	return prepareOracle(ctx, conn)
}

// prepareOracle takes ownership of a connected oracle session. Failure closes it; success transfers the session and
// its private schema to the caller, which must pass both to closeOracle. Cancellation observed during setup
// after schema creation uses the same bounded cleanup as a failed session setting.
func prepareOracle(ctx context.Context, conn *pgx.Conn) (*pgx.Conn, string, error) {
	var version string
	if err := conn.QueryRow(ctx, "SHOW server_version_num").Scan(&version); err != nil {
		return nil, "", errors.Join(err, conn.Close(ctx))
	}
	if version != "180000" {
		return nil, "", errors.Join(fmt.Errorf("oracle must be PostgreSQL 18.0, got server_version_num=%s", version), conn.Close(ctx))
	}
	if conn.PgConn().ParameterStatus("client_encoding") != "UTF8" || conn.PgConn().ParameterStatus("standard_conforming_strings") != "on" {
		return nil, "", errors.Join(fmt.Errorf("reference execution requires client_encoding=UTF8 and standard_conforming_strings=on"), conn.Close(ctx))
	}
	var identity [12]byte
	if _, err := rand.Read(identity[:]); err != nil {
		return nil, "", errors.Join(err, conn.Close(ctx))
	}
	schema := "iceflow_conformance_" + hex.EncodeToString(identity[:])
	if _, err := conn.Exec(ctx, "CREATE SCHEMA "+pgx.Identifier{schema}.Sanitize()); err != nil {
		return nil, "", errors.Join(err, conn.Close(ctx))
	}
	for _, sql := range []string{
		"SET search_path TO " + pgx.Identifier{schema}.Sanitize() + ", pg_catalog",
		"SET statement_timeout = '15s'",
		"SET lock_timeout = '2s'",
		"SET timezone = 'UTC'",
		"SET datestyle = 'ISO, YMD'",
		"SET intervalstyle = 'postgres'",
		"SET extra_float_digits = 3",
		"SET bytea_output = 'hex'",
		"SET lc_monetary = 'C'",
	} {
		if _, err := conn.Exec(ctx, sql); err != nil {
			return nil, "", errors.Join(err, closeOracle(ctx, conn, schema))
		}
		if err := ctx.Err(); err != nil {
			return nil, "", errors.Join(err, closeOracle(ctx, conn, schema))
		}
	}
	return conn, schema, nil
}

func closeOracle(ctx context.Context, conn *pgx.Conn, schema string) error {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	_, rollbackErr := conn.Exec(cleanup, "ROLLBACK")
	_, dropErr := conn.Exec(cleanup, "DROP SCHEMA "+pgx.Identifier{schema}.Sanitize()+" CASCADE")
	return errors.Join(rollbackErr, dropErr, conn.Close(cleanup))
}

// referenceFailures maps the SQLSTATEs understood by the oracle to the failure names a manifest may declare.
var referenceFailures = map[string]string{
	"0A000": "feature_not_supported",
	"21000": "cardinality_violation",
	"22001": "string_data_right_truncation",
	"22026": "string_data_length_mismatch",
	"22023": "invalid_parameter_value",
	"42883": "undefined_function",
	"22P02": "invalid_text_representation",
	"22003": "numeric_value_out_of_range",
	"22007": "invalid_datetime_format",
	"22008": "datetime_field_overflow",
	"22012": "division_by_zero",
	"23001": "restrict_violation",
	"23502": "not_null_violation",
	"23503": "foreign_key_violation",
	"23505": "unique_violation",
	"23514": "check_violation",
	"23P01": "exclusion_violation",
	"2BP01": "dependent_objects_still_exist",
	"40001": "serialization_failure",
	"42501": "insufficient_privilege",
	"55000": "object_not_in_prerequisite_state",
	"42601": "syntax_error",
	"42702": "ambiguous_column",
	"42703": "undefined_column",
	"42704": "undefined_object",
	"42712": "duplicate_alias",
	"42725": "ambiguous_function",
	"42803": "grouping_error",
	"42804": "datatype_mismatch",
	"42809": "wrong_object_type",
	"42830": "invalid_foreign_key",
	"428C9": "generated_always",
	"42P01": "undefined_table",
	"42P07": "duplicate_table",
	"42P10": "invalid_column_reference",
	"42P16": "invalid_table_definition",
}

// pgErrorCode maps supported SQLSTATEs without conflating invalid table definitions and row constraint violations.
func pgErrorCode(err error) (string, bool) {
	var pgerr *pgconn.PgError
	if !errors.As(err, &pgerr) {
		return "", false
	}
	code, ok := referenceFailures[pgerr.Code]
	return code, ok
}

// knownFailure reports whether the PostgreSQL oracle can emit this exact manifest failure name.
func knownFailure(code string) bool {
	for _, name := range referenceFailures {
		if name == code {
			return true
		}
	}
	return false
}

// referenceTypes maps PostgreSQL 18 built-in OIDs whose result spelling does not depend on a type modifier.
var referenceTypes = map[uint32]string{
	16: "bool", 17: "binary", 18: "pg-char", 19: "name", 20: "int64", 21: "int16", 23: "int32", 25: "string",
	26: "oid", 114: "json", 600: "point", 601: "lseg", 602: "path", 603: "box", 604: "polygon", 628: "line", 650: "cidr",
	700: "float32", 701: "float64", 718: "circle", 774: "macaddr8", 790: "money", 829: "macaddr",
	869: "inet", 1082: "date", 2205: "regclass", 2950: "uuid", 3802: "jsonb",
	3904: "int4range", 3906: "numrange", 3908: "tsrange", 3910: "tstzrange", 3912: "daterange", 3926: "int8range",
	4451: "int4multirange", 4532: "nummultirange", 4533: "tsmultirange", 4534: "tstzmultirange",
	4535: "datemultirange", 4536: "int8multirange",
}

// referenceBits names bit-string types whose positive modifiers declare a width in bits.
var referenceBits = map[uint32]string{1560: "bit", 1562: "varbit"}

// referenceTimes names temporal types whose modifiers may declare fractional precision.
var referenceTimes = map[uint32]string{1083: "time", 1114: "timestamp", 1184: "timestamptz", 1266: "timetz"}

// intervalType decodes PostgreSQL 18's range mask and fractional precision, rejecting unknown combinations.
// Year/month components remain distinct from days and time; an interval is never a fixed-duration scalar.
func intervalType(mod int32) (string, bool) {
	if mod == -1 {
		return "interval", true
	}
	const month, year, day, hour, minute, second = 1 << 1, 1 << 2, 1 << 3, 1 << 10, 1 << 11, 1 << 12
	const full = 0x7fff
	fields, precision := mod>>16, mod&0xffff
	var qualifier string
	switch fields {
	case full:
	case year:
		qualifier = " year"
	case month:
		qualifier = " month"
	case year | month:
		qualifier = " year to month"
	case day:
		qualifier = " day"
	case hour:
		qualifier = " hour"
	case minute:
		qualifier = " minute"
	case second:
		qualifier = " second"
	case day | hour:
		qualifier = " day to hour"
	case day | hour | minute:
		qualifier = " day to minute"
	case day | hour | minute | second:
		qualifier = " day to second"
	case hour | minute:
		qualifier = " hour to minute"
	case hour | minute | second:
		qualifier = " hour to second"
	case minute | second:
		qualifier = " minute to second"
	default:
		return "", false
	}
	if precision == 0xffff {
		return "interval" + qualifier, true
	}
	if fields&second == 0 || precision > 6 {
		return "", false
	}
	return fmt.Sprintf("interval%s(%d)", qualifier, precision), true
}

// readQuery preserves the labels, types and text values in the caller's transaction, sorting only unordered rows.
// Every row must match the described width. A query, schema or row failure, or cancellation observed before
// handoff, returns no partial observation. A driver read already in progress relies on the driver to return.
// CHARACTER retains its declared width and padding. VARCHAR preserves its optional width, distinct from text. A constrained
// NUMERIC retains its precision and signed scale. An unconstrained NUMERIC, including an aggregate result with
// no typmod, has type "numeric"; neither form converts the server text or discards trailing zeros. DATE retains the
// server's ISO spelling, including BC, rather than passing through a host time type. TIMETZ retains
// the server's wall time and numeric offset, including a rounded 24:00:00. The internal one-byte "char"
// has its own pg-char label and keeps the server's text representation, not a decoded byte or CHAR(1).
// Catalog NAME and OID retain their own types, not text or signed integer. CIDR and INET retain distinct types
// and the server's network and host spellings, including any prefix length. MACADDR retains its six-byte address type
// and the server's canonical colon-separated spelling; MACADDR8 preserves its distinct eight-byte type and value.
// A bpchar result without a typmod retains its padding but claims no declared character width.
// BIT and VARBIT preserve the server's bit string, including leading zeroes, and any declared width in bits.
// INTERVAL retains its field range, optional fractional-second precision and the server's postgres-style text.
// Built-in ranges retain their subtype-specific identities and the server's bounds, inclusivity and empty spelling.
// Built-in multiranges retain their distinct types and the server's normalized sequence of component ranges.
// MONEY retains its native type and the server's C-locale spelling rather than converting through floating point.
// LSEG retains the server's endpoint order and coordinate text, including NaN. PATH retains vertex order and
// the server's distinct delimiters for open and closed paths. REGCLASS retains the server's relation spelling.
// POINT and CIRCLE preserve the server's coordinate and radius text without conversion to host floats.
// BOX retains PostgreSQL's normalized opposite corners even for zero-area boxes.
// POLYGON preserves the server's vertex sequence, including repeated points.
// JSON and JSONB retain their distinct types and server text; neither is decoded as a nested protocol value.
// Column labels and text-format cells must be valid UTF-8 so the JSON observation preserves them without replacement.
func readQuery(ctx context.Context, tx pgx.Tx, sql string, ordered bool) (queryResult, error) {
	if err := ctx.Err(); err != nil {
		return queryResult{}, err
	}
	rows, err := tx.Query(ctx, sql, pgx.QueryExecModeSimpleProtocol)
	if err != nil {
		return queryResult{}, err
	}
	defer rows.Close()
	fields := rows.FieldDescriptions()
	result := queryResult{Columns: make([]column, 0, len(fields)), Rows: [][]isset.String{}}
	for _, field := range fields {
		if !utf8.ValidString(field.Name) {
			return queryResult{}, errors.New("PostgreSQL result column label is not UTF-8")
		}
		kind, ok := referenceTypes[field.DataTypeOID]
		if field.DataTypeOID == 1186 {
			kind, ok = intervalType(field.TypeModifier)
		}
		if bits, known := referenceBits[field.DataTypeOID]; known {
			switch {
			case field.TypeModifier == -1:
				kind, ok = bits, true
			case field.TypeModifier > 0:
				kind, ok = fmt.Sprintf("%s(%d)", bits, field.TypeModifier), true
			}
		}
		if temporal, known := referenceTimes[field.DataTypeOID]; known {
			switch {
			case field.TypeModifier == -1:
				kind, ok = temporal, true
			case field.TypeModifier >= 0 && field.TypeModifier <= 6:
				kind, ok = fmt.Sprintf("%s(%d)", temporal, field.TypeModifier), true
			}
		}
		if field.DataTypeOID == 1042 {
			switch {
			case field.TypeModifier == -1:
				kind, ok = "bpchar", true
			case field.TypeModifier > 4:
				// BPCHAR typmod includes PostgreSQL's four-byte varlena header.
				kind, ok = fmt.Sprintf("char(%d)", field.TypeModifier-4), true
			}
		}
		if field.DataTypeOID == 1043 {
			switch {
			case field.TypeModifier == -1:
				kind, ok = "varchar", true
			case field.TypeModifier > 4:
				kind, ok = fmt.Sprintf("varchar(%d)", field.TypeModifier-4), true
			}
		}
		if field.DataTypeOID == 1700 && field.TypeModifier == -1 {
			kind, ok = "numeric", true
		} else if field.DataTypeOID == 1700 && field.TypeModifier >= 4 {
			// PostgreSQL 18 adds VARHDRSZ to a packed precision and signed 11-bit scale.
			mod := field.TypeModifier - 4
			precision, scale := mod>>16, mod&0x7ff
			if scale >= 1024 {
				scale -= 2048
			}
			if mod&0xf800 == 0 && precision >= 1 && precision <= 1000 && scale >= -1000 && scale <= 1000 {
				kind, ok = fmt.Sprintf("numeric(%d,%d)", precision, scale), true
			}
		}
		if !ok || field.Format != 0 {
			return queryResult{}, fmt.Errorf("unadapted result type OID=%d format=%d", field.DataTypeOID, field.Format)
		}
		result.Columns = append(result.Columns, column{Name: field.Name, Type: kind})
	}
	for rows.Next() {
		if err := ctx.Err(); err != nil {
			return queryResult{}, err
		}
		raw := rows.RawValues()
		if len(raw) != len(result.Columns) {
			return queryResult{}, fmt.Errorf("PostgreSQL result row has %d fields for %d columns", len(raw), len(result.Columns))
		}
		values := make([]isset.String, len(raw))
		for i, value := range raw {
			if value != nil {
				if !utf8.Valid(value) {
					return queryResult{}, fmt.Errorf("PostgreSQL text-format value in column %d is not UTF-8", i+1)
				}
				values[i] = values[i].Set(string(value))
			}
		}
		result.Rows = append(result.Rows, values)
	}
	if err := rows.Err(); err != nil {
		return queryResult{}, err
	}
	if !ordered {
		if err := ctx.Err(); err != nil {
			return queryResult{}, err
		}
		sortRows(result.Rows)
	}
	if err := ctx.Err(); err != nil {
		return queryResult{}, err
	}
	return result, nil
}

// sortRows normalizes an unordered row bag in place. Cells compare by exact text with SQL NULL before any text;
// the shorter row sorts first for an equal prefix. Duplicate rows are retained.
func sortRows(rows [][]isset.String) {
	slices.SortFunc(rows, func(left, right []isset.String) int {
		for i := range min(len(left), len(right)) {
			a, b := left[i], right[i]
			if !a.IsSet() {
				if b.IsSet() {
					return -1
				}
				continue
			}
			if !b.IsSet() {
				return 1
			}
			if order := strings.Compare(a.V(), b.V()); order != 0 {
				return order
			}
		}
		return cmp.Compare(len(left), len(right))
	})
}

// observeTables reads case-owned relations on an idle session with no outstanding results in one read-only
// repeatable-read transaction.
// Cancellation through the end of rollback discards the entire observation.
// Temporary relations shadow the private schema; unrelated relations on search_path are not case state. Only
// ordinary or partitioned tables and views (including materialized views) supply rows; a different kind is an
// unsupported observation, not an absent table or permission to look behind a temporary relation.
// One catalog query resolves all requested names before row reads, which retain request order and use the same snapshot.
// No state is returned unless the observation transaction rolls back.
func observeTables(ctx context.Context, conn *pgx.Conn, schema string, tables []string) (state []tableState, err error) {
	if pg := conn.PgConn(); pg.IsBusy() || pg.TxStatus() != 'I' {
		return nil, errors.New("committed-state observation requires an idle transaction session")
	}
	tx, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return nil, err
	}
	defer func() {
		if cause := errors.Join(rollbackOracle(ctx, tx), ctx.Err()); cause != nil {
			state, err = nil, errors.Join(err, cause)
		}
	}()
	state = make([]tableState, 0, len(tables))
	if len(tables) == 0 {
		return state, nil
	}
	rows, err := tx.Query(ctx, `SELECT DISTINCT ON (c.relname) c.relname, n.nspname, c.relkind::text
		FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
		WHERE c.relname::text = ANY($1::text[]) AND (n.nspname::text = $2 OR n.oid = pg_catalog.pg_my_temp_schema())
		ORDER BY c.relname, (n.oid = pg_catalog.pg_my_temp_schema()) DESC`, tables, schema)
	if err != nil {
		return nil, err
	}
	// relation identifies the winning catalog entry, including unsupported kinds that shadow a table.
	type relation struct{ namespace, kind string }
	found := make(map[string]relation, len(tables))
	var name string
	var rel relation
	if _, err := pgx.ForEachRow(rows, []any{&name, &rel.namespace, &rel.kind}, func() error {
		found[name] = rel
		return nil
	}); err != nil {
		return nil, err
	}
	for _, table := range tables {
		rel, present := found[table]
		entry := tableState{Name: table, Present: present, Data: queryResult{Columns: []column{}, Rows: [][]isset.String{}}}
		if present {
			switch rel.kind {
			case "r", "p", "v", "m":
			default:
				return nil, fmt.Errorf("unsupported committed-state relation kind %q for %q", rel.kind, table)
			}
			name := pgx.Identifier{rel.namespace, table}.Sanitize()
			data, err := readQuery(ctx, tx, "SELECT * FROM "+name, false)
			if err != nil {
				return nil, err
			}
			entry.Data = data
		}
		state = append(state, entry)
	}
	return state, nil
}

// rollbackOracle gives an already-open reference transaction one bounded rollback attempt independent of the
// action's cancellation. It does not retry a commit or establish its outcome.
func rollbackOracle(ctx context.Context, tx pgx.Tx) error {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	return tx.Rollback(cleanup)
}

// runAction requires an idle reference session and executes one original action at serializable isolation.
// It never adopts an existing transaction or interrupts outstanding results. Row-returning operations are retained after an
// explicit rollback or when the schema has no columns. A refusal discards provisional results. Cancellation
// observed before commit rolls back independently. Cancellation observed after dispatch discards the observation
// without inferring rollback, replaying the action or discarding an accompanying commit error.
func runAction(ctx context.Context, conn *pgx.Conn, item action) (observation, error) {
	if pg := conn.PgConn(); pg.IsBusy() || pg.TxStatus() != 'I' {
		return observation{}, errors.New("reference action requires an idle transaction session")
	}
	out := observation{Outcome: "committed", Results: []queryResult{}}
	tx, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.Serializable})
	if err != nil {
		return observation{}, err
	}
	for index, sql := range item.sql {
		selectNode := item.nodes[index].GetSelectStmt()
		ordered := selectNode != nil && len(selectNode.SortClause) > 0
		result, err := readQuery(ctx, tx, sql, ordered)
		if err != nil {
			rollbackErr := rollbackOracle(ctx, tx)
			code, expected := pgErrorCode(err)
			if !expected || rollbackErr != nil || ctx.Err() != nil {
				return observation{}, errors.Join(err, rollbackErr, ctx.Err())
			}
			return observation{Outcome: "aborted", Error: code, At: "operation:" + strconv.Itoa(index), Results: []queryResult{}}, nil
		}
		if returnsRows(item.nodes[index]) {
			result.Operation = index
			out.Results = append(out.Results, result)
		} else if len(result.Columns) != 0 || len(result.Rows) != 0 {
			return observation{}, errors.Join(errors.New("unadapted row-returning operation"), rollbackOracle(ctx, tx))
		}
	}
	if item.rollback || ctx.Err() != nil {
		if err := errors.Join(rollbackOracle(ctx, tx), ctx.Err()); err != nil {
			return observation{}, err
		}
		out.Outcome = "rolled_back"
		return out, nil
	}
	err = tx.Commit(ctx)
	if stopped := ctx.Err(); stopped != nil {
		return observation{}, errors.Join(err, stopped)
	}
	if err != nil {
		code, expected := pgErrorCode(err)
		if !expected {
			return observation{}, err
		}
		return observation{Outcome: "aborted", Error: code, At: "commit", Results: []queryResult{}}, nil
	}
	return out, nil
}

// runPostgres executes the case in an isolated schema and checks committed table state after each action.
// It returns observations only for a complete case, after cleanup succeeds and cancellation is checked.
func runPostgres(ctx context.Context, dsn string, test regressionCase, actions []action) (result caseResult, err error) {
	conn, schema, err := openOracle(ctx, dsn)
	if err != nil {
		return result, err
	}
	defer func() {
		err = errors.Join(err, closeOracle(ctx, conn, schema), ctx.Err())
		if err != nil {
			result = caseResult{}
		}
	}()
	result.ID = test.ID
	before, err := observeTables(ctx, conn, schema, test.Observe)
	if err != nil {
		return result, err
	}
	for index, item := range actions {
		got, err := runAction(ctx, conn, item)
		if err != nil {
			return result, fmt.Errorf("%s action %d: %w", test.ID, index, err)
		}
		got.State, err = observeTables(ctx, conn, schema, test.Observe)
		if err != nil {
			return result, err
		}
		if got.Outcome != "committed" && !reflect.DeepEqual(before, got.State) {
			return result, fmt.Errorf("%s action %d: %s transaction changed committed state", test.ID, index, got.Outcome)
		}
		before = got.State
		result.Observations = append(result.Observations, got)
	}
	return result, nil
}

// expectedResults requires one result assertion per row-returning operation in each action that ended without error,
// in operation order. It retains ordered rows and normalizes only the row order of unordered results.
// It refuses unknown failure codes or impossible failure positions before returning any expectations.
func expectedResults(test regressionCase, actions []action) ([]observation, error) {
	if test.ActionCount != len(actions) {
		return nil, fmt.Errorf("%s: %d declared actions for %d parsed actions", test.ID, test.ActionCount, len(actions))
	}
	wanted := make([]observation, test.ActionCount)
	for i := range wanted {
		wanted[i] = observation{Outcome: "committed", Results: []queryResult{}}
	}
	for _, failure := range test.Failures {
		if failure.Action < 0 || failure.Action >= len(wanted) || wanted[failure.Action].Outcome != "committed" {
			return nil, fmt.Errorf("%s: invalid or duplicate failure index", test.ID)
		}
		if !knownFailure(failure.Code) {
			return nil, fmt.Errorf("%s: unrecognized expected failure", test.ID)
		}
		a := actions[failure.Action]
		if !canFailAt(failure.Code, failure.At, len(a.nodes), a.rollback) {
			return nil, fmt.Errorf("%s: invalid expected failure location %q in action %d", test.ID, failure.At, failure.Action)
		}
		wanted[failure.Action] = observation{Outcome: "aborted", Error: failure.Code, At: failure.At, Results: []queryResult{}}
	}
	for i, action := range actions {
		if action.rollback && wanted[i].Outcome != "aborted" {
			wanted[i].Outcome = "rolled_back"
		}
	}
	for _, query := range test.Queries {
		if query.Action < 0 || query.Action >= len(wanted) || wanted[query.Action].Outcome == "aborted" {
			return nil, fmt.Errorf("%s: invalid query action", test.ID)
		}
		operation := query.Result.Operation
		if operation < 0 || operation >= len(actions[query.Action].nodes) {
			return nil, fmt.Errorf("%s: invalid query operation", test.ID)
		}
		if err := query.Result.validateShape(); err != nil {
			return nil, fmt.Errorf("%s: action %d operation %d: %w", test.ID, query.Action, operation, err)
		}
		if !orderedQuery(actions[query.Action].nodes[operation]) {
			query.Result.Rows = slices.Clone(query.Result.Rows)
			sortRows(query.Result.Rows)
		}
		wanted[query.Action].Results = append(wanted[query.Action].Results, query.Result)
	}
	for i, item := range wanted {
		if err := actions[i].checkResultSequence(item); err != nil {
			return nil, fmt.Errorf("%s action %d: %w", test.ID, i, err)
		}
	}
	return wanted, nil
}

// checkResultSequence requires a result at every row-returning operation, in order, unless the action aborted.
func (a action) checkResultSequence(item observation) error {
	if item.Outcome == "aborted" {
		if len(item.Results) != 0 {
			return fmt.Errorf("aborted action has provisional results")
		}
		return nil
	}
	n := 0
	for op, node := range a.nodes {
		if !returnsRows(node) {
			continue
		}
		if n >= len(item.Results) || item.Results[n].Operation != op {
			return fmt.Errorf("expected a result in sequence for operation %d", op)
		}
		n++
	}
	if n != len(item.Results) {
		return fmt.Errorf("unexpected extra result")
	}
	return nil
}

// returnsRows identifies a top-level SELECT without INTO or a supported mutation with RETURNING.
func returnsRows(node *pg.Node) bool {
	if s := node.GetSelectStmt(); s != nil {
		return s.IntoClause == nil
	}
	return len(node.GetMergeStmt().GetReturningList()) != 0 || len(node.GetInsertStmt().GetReturningList()) != 0 ||
		len(node.GetUpdateStmt().GetReturningList()) != 0 || len(node.GetDeleteStmt().GetReturningList()) != 0
}

// checkExpected compares the named case's manifest assertions to reference actions without printing observed values.
// Table state is checked independently by runPostgres and is not a manifest result assertion.
func checkExpected(id string, wanted []observation, actual caseResult) error {
	if id != actual.ID {
		return fmt.Errorf("%s: reference case identity mismatch", id)
	}
	if len(wanted) != len(actual.Observations) {
		return fmt.Errorf("%s: %d action expectations for %d observations", id, len(wanted), len(actual.Observations))
	}
	for index, want := range wanted {
		got := actual.Observations[index]
		got.State = nil
		if err := compareObservation(want, got); err != nil {
			return fmt.Errorf("%s action %d: %w", id, index, err)
		}
	}
	return nil
}

func orderedQuery(node *pg.Node) bool {
	query := node.GetSelectStmt()
	return query != nil && len(query.SortClause) != 0
}
