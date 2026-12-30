// Package duckdbx supplies DuckDB's trusted SQL-builder boundary.
package duckdbx

import "github.com/gostdlib/db/sqldb"

func Builder() *sqldb.Builder {
	return sqldb.NewBuilder(sqldb.NewDialect(sqldb.QuestionMark, sqldb.DoubleQuoteIdent))
}
