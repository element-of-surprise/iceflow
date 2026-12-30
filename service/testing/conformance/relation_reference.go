package main

import (
	"fmt"
	"slices"
	"time"

	"github.com/gostdlib/base/context"
	"github.com/gostdlib/base/errors"
	"github.com/jackc/pgx/v5"
)

// relationControls records a write-skew history and both serial controls on disposable PostgreSQL.
type relationControls struct {
	Scope   string          `json:"scope"`
	Anomaly relationHistory `json:"anomaly"`
	Serial  relationHistory `json:"serial"`
	Reverse relationHistory `json:"reverse"`
}

// relationSchedule selects the relative timing of the same two transactions.
type relationSchedule int

const (
	relationOverlap relationSchedule = iota
	relationInsertFirst
	relationDeleteFirst
)

// relationReference checks each schedule's actual event order, reads and serial verdict against its control.
func relationReference(ctx context.Context, dsn string) (relationControls, error) {
	out := relationControls{Scope: "postgresql-reference"}
	for _, control := range []struct {
		schedule relationSchedule
		report   *relationHistory
	}{{relationOverlap, &out.Anomaly}, {relationInsertFirst, &out.Serial}, {relationDeleteFirst, &out.Reverse}} {
		h, err := collectRelation(ctx, dsn, control.schedule)
		if err != nil {
			return relationControls{}, err
		}
		if err := checkRelationControl(h, control.schedule); err != nil {
			return relationControls{}, err
		}
		*control.report = h
	}
	return out, nil
}

// checkRelationControl requires the specified control's real-time order and serial verdict. For the overlap it
// also distinguishes the observed missed child write from other reads that likewise have no serial explanation.
func checkRelationControl(h relationHistory, schedule relationSchedule) error {
	i, d := h.Insert, h.Delete
	err := checkRelationHistory(h)
	switch schedule {
	case relationOverlap:
		if i.Invoke < d.Invoke && d.Invoke < i.Return && i.Return < d.Return &&
			slices.Equal(i.Parent, []int{1}) && len(d.Child) == 0 && errors.Is(err, errRelationOrder) {
			return nil
		}
	case relationInsertFirst:
		if i.Return < d.Invoke && err == nil {
			return nil
		}
	case relationDeleteFirst:
		if d.Return < i.Invoke && err == nil {
			return nil
		}
	}
	return fmt.Errorf("unexpected referential history for schedule %d: %+v, %v", schedule, h, err)
}

// collectRelation records two REPEATABLE READ transactions on distinct connections. Every row bag is read
// from PostgreSQL, including both RETURNING results and both full final relations. It retries no command.
func collectRelation(ctx context.Context, dsn string, schedule relationSchedule) (_ relationHistory, err error) {
	if schedule != relationOverlap && schedule != relationInsertFirst && schedule != relationDeleteFirst {
		return relationHistory{}, fmt.Errorf("unknown referential schedule %d", schedule)
	}
	insert, schema, err := openOracle(ctx, dsn)
	if err != nil {
		return relationHistory{}, err
	}
	defer func() { err = errors.Join(err, closeOracle(ctx, insert, schema)) }()
	del, err := pgx.ConnectConfig(ctx, insert.Config())
	if err != nil {
		return relationHistory{}, err
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		err = errors.Join(err, del.Close(cleanup))
	}()
	a, b := pgx.Identifier{schema, "a"}.Sanitize(), pgx.Identifier{schema, "b"}.Sanitize()
	if _, err := insert.Exec(ctx, "CREATE TABLE "+a+" (i int PRIMARY KEY); CREATE TABLE "+b+" (a_id int); INSERT INTO "+a+" VALUES (1)"); err != nil {
		return relationHistory{}, err
	}
	h := relationHistory{Version: 1, Case: "pg-referential-read-write-skew"}
	ord := 0
	event := func(c *pgx.Conn, sql, tag string, dest *int) error {
		result, err := c.Exec(ctx, sql)
		if err != nil {
			return err
		}
		if result.String() != tag {
			return fmt.Errorf("expected %s, observed %s", tag, result)
		}
		ord++
		*dest = ord
		return nil
	}
	read := func(c *pgx.Conn, sql string, dest *[]int) error {
		rows, err := c.Query(ctx, sql)
		if err != nil {
			return err
		}
		defer rows.Close()
		result := []int{}
		for rows.Next() {
			var value int
			if err := rows.Scan(&value); err != nil {
				return err
			}
			result = append(result, value)
		}
		if err := rows.Err(); err != nil {
			return err
		}
		*dest = result
		return nil
	}
	const begin = "BEGIN ISOLATION LEVEL REPEATABLE READ"
	observeDelete := func() error {
		if err := event(del, begin, "BEGIN", &h.Delete.Invoke); err != nil {
			return err
		}
		if err := read(del, "SELECT i FROM "+a+" WHERE i=1", &h.Delete.Parent); err != nil {
			return err
		}
		return read(del, "SELECT a_id FROM "+b+" WHERE a_id=1", &h.Delete.Child)
	}
	finishDelete := func() error {
		if err := read(del, "DELETE FROM "+a+" WHERE i=1 RETURNING i", &h.Delete.Deleted); err != nil {
			return err
		}
		return event(del, "COMMIT", "COMMIT", &h.Delete.Return)
	}
	if schedule == relationDeleteFirst {
		if err := observeDelete(); err != nil {
			return relationHistory{}, err
		}
		if err := finishDelete(); err != nil {
			return relationHistory{}, err
		}
	}
	if err := event(insert, begin, "BEGIN", &h.Insert.Invoke); err != nil {
		return relationHistory{}, err
	}
	if err := read(insert, "SELECT i FROM "+a+" WHERE i=1", &h.Insert.Parent); err != nil {
		return relationHistory{}, err
	}
	if schedule == relationOverlap {
		if err := observeDelete(); err != nil {
			return relationHistory{}, err
		}
	}
	if err := read(insert, "INSERT INTO "+b+" VALUES (1) RETURNING a_id", &h.Insert.Inserted); err != nil {
		return relationHistory{}, err
	}
	if err := event(insert, "COMMIT", "COMMIT", &h.Insert.Return); err != nil {
		return relationHistory{}, err
	}
	if schedule == relationInsertFirst {
		if err := observeDelete(); err != nil {
			return relationHistory{}, err
		}
	}
	if schedule != relationDeleteFirst {
		if err := finishDelete(); err != nil {
			return relationHistory{}, err
		}
	}
	if err := read(insert, "SELECT i FROM "+a, &h.Parents); err != nil {
		return relationHistory{}, err
	}
	if err := read(insert, "SELECT a_id FROM "+b, &h.Children); err != nil {
		return relationHistory{}, err
	}
	return h, nil
}
