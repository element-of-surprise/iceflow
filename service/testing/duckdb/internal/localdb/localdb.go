// Package localdb opens the fixed nonspilling DuckDB profile used by the local projection tools.
package localdb

import (
	"fmt"

	_ "github.com/duckdb/duckdb-go/v2"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/gostdlib/db/safe"
	"github.com/gostdlib/db/sqldb"
)

// Open returns a caller-owned in-memory database after locking configuration and checking the pinned engine's
// effective thread, memory, spill and external-access settings. The pool allows one connection. The native
// memory setting is not a process memory quota. Failure closes any database created by this call.
func Open(ctx context.Context) (*sqldb.DB, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	db, err := sqldb.Open("duckdb", "?threads=1&memory_limit=32MiB&max_temp_directory_size=0B&enable_external_access=false",
		sqldb.NewDialect(sqldb.QuestionMark, sqldb.DoubleQuoteIdent))
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	if _, err := db.Exec(ctx, safe.NewSafe("SET lock_configuration = true")); err != nil {
		return nil, errors.Join(err, db.Close())
	}
	var locked, external bool
	var threads int
	var memory, spill string
	q := safe.NewSafe(`SELECT current_setting('lock_configuration'), current_setting('enable_external_access'),
		current_setting('threads'), current_setting('memory_limit'), current_setting('max_temp_directory_size')`)
	if err := db.QueryRow(ctx, q).Scan(&locked, &external, &threads, &memory, &spill); err != nil {
		return nil, errors.Join(err, db.Close())
	}
	if !locked || external || threads != 1 || memory != "32.0 MiB" || spill != "0 bytes" {
		err := fmt.Errorf("unexpected local DuckDB profile: locked=%t external=%t threads=%d memory=%q spill=%q", locked, external, threads, memory, spill)
		return nil, errors.Join(err, db.Close())
	}
	return db, nil
}
