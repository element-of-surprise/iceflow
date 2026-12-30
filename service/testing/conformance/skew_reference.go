package main

import (
	"fmt"
	"time"

	"github.com/gostdlib/base/context"
	"github.com/gostdlib/base/errors"
	"github.com/jackc/pgx/v5"
)

// skewControls contains two independently collected PostgreSQL histories, not Iceflow observations.
type skewControls struct {
	Scope   string      `json:"scope"`
	Anomaly skewHistory `json:"anomaly"`
	Serial  skewHistory `json:"serial"`
}

// skewReference reports both controls only after the named writers' timing and observed effects match each schedule.
func skewReference(ctx context.Context, dsn string) (skewControls, error) {
	out := skewControls{Scope: "postgresql-reference"}
	for _, overlap := range []bool{true, false} {
		h, err := collectSkew(ctx, dsn, overlap)
		if err != nil {
			return skewControls{}, err
		}
		if err := checkSkewControl(h, overlap); err != nil {
			return skewControls{}, err
		}
		if overlap {
			out.Anomaly = h
		} else {
			out.Serial = h
		}
	}
	return out, nil
}

// checkSkewControl checks the observed s1/s2 schedule regardless of the order in which the two calls are listed.
// In the sequential control s1 must return before s2 starts; a serializable overlap is not equivalent evidence.
func checkSkewControl(h skewHistory, overlap bool) error {
	if len(h.Commits) != 2 {
		return fmt.Errorf("expected two observed writers")
	}
	first, second := h.Commits[0], h.Commits[1]
	if first.Session == "s2" {
		first, second = second, first
	}
	if first.Session != "s1" || second.Session != "s2" {
		return fmt.Errorf("missing write-skew control session")
	}
	if !overlap {
		if first.Return >= second.Invoke {
			return fmt.Errorf("s1 did not return before s2 began")
		}
		return checkSkewHistory(h)
	}
	if !(first.Invoke < second.Invoke && second.Invoke < first.Return && first.Return < second.Return) ||
		!skewRowsEqual(first.Matched, map[int]string{7: "pear"}) || !skewRowsEqual(first.Written, map[int]string{7: "apple"}) ||
		!skewRowsEqual(second.Matched, map[int]string{5: "apple"}) || !skewRowsEqual(second.Written, map[int]string{5: "pear"}) ||
		!skewRowsEqual(h.Final, map[int]string{5: "pear", 7: "apple", 11: "banana"}) || !errors.Is(checkSkewHistory(h), errSkewOrder) {
		return fmt.Errorf("unexpected overlapping write-skew history: %+v", h)
	}
	return nil
}

// collectSkew executes both updates once under REPEATABLE READ on distinct connections. PostgreSQL 18's
// RETURNING OLD/NEW gives the actual predicate matches and effects from each statement, without a separate SELECT.
func collectSkew(ctx context.Context, dsn string, overlap bool) (_ skewHistory, err error) {
	first, schema, err := openOracle(ctx, dsn)
	if err != nil {
		return skewHistory{}, err
	}
	defer func() { err = errors.Join(err, closeOracle(ctx, first, schema)) }()
	second, err := pgx.ConnectConfig(ctx, first.Config())
	if err != nil {
		return skewHistory{}, err
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		err = errors.Join(err, second.Close(cleanup))
	}()
	table := pgx.Identifier{schema, "fruit"}.Sanitize()
	if _, err := first.Exec(ctx, "CREATE TABLE "+table+" (id integer PRIMARY KEY, value text NOT NULL); INSERT INTO "+table+
		" VALUES (5,'apple'),(7,'pear'),(11,'banana')"); err != nil {
		return skewHistory{}, err
	}
	h := skewHistory{Version: 1, Case: "pg-simple-write-skew", Commits: []skewAttempt{{Session: "s1"}, {Session: "s2"}}}
	ordinal := 0
	update := func(c *pgx.Conn, op *skewAttempt, before, after string) error {
		ordinal++
		op.Invoke = ordinal
		if _, err := c.Exec(ctx, "BEGIN ISOLATION LEVEL REPEATABLE READ"); err != nil {
			return err
		}
		rows, err := c.Query(ctx, "UPDATE "+table+" SET value=$1 WHERE value=$2 RETURNING OLD.id, OLD.value, NEW.id, NEW.value", after, before)
		if err != nil {
			return err
		}
		defer rows.Close()
		op.Matched, op.Written = []skewRow{}, []skewRow{}
		for rows.Next() {
			var old, next skewRow
			if err := rows.Scan(&old.ID, &old.Value, &next.ID, &next.Value); err != nil {
				return err
			}
			op.Matched, op.Written = append(op.Matched, old), append(op.Written, next)
		}
		return rows.Err()
	}
	commit := func(c *pgx.Conn, op *skewAttempt) error {
		tag, err := c.Exec(ctx, "COMMIT")
		if err != nil {
			return err
		}
		if tag.String() != "COMMIT" {
			return fmt.Errorf("%s did not commit: %s", op.Session, tag)
		}
		ordinal++
		op.Return = ordinal
		return nil
	}
	if err := update(first, &h.Commits[0], "pear", "apple"); err != nil {
		return skewHistory{}, err
	}
	if !overlap {
		if err := commit(first, &h.Commits[0]); err != nil {
			return skewHistory{}, err
		}
	}
	if err := update(second, &h.Commits[1], "apple", "pear"); err != nil {
		return skewHistory{}, err
	}
	if overlap {
		if err := commit(first, &h.Commits[0]); err != nil {
			return skewHistory{}, err
		}
	}
	if err := commit(second, &h.Commits[1]); err != nil {
		return skewHistory{}, err
	}
	rows, err := first.Query(ctx, "SELECT id, value FROM "+table+" ORDER BY id")
	if err != nil {
		return skewHistory{}, err
	}
	h.Final, err = pgx.CollectRows(rows, pgx.RowToStructByPos[skewRow])
	return h, err
}
