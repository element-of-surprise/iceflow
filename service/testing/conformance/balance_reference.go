package main

import (
	"fmt"
	"slices"
	"time"

	"github.com/gostdlib/base/context"
	"github.com/gostdlib/base/errors"
	"github.com/jackc/pgx/v5"
)

// balanceControls contains two instrumented PostgreSQL schedules, not upstream transcripts or Iceflow evidence.
type balanceControls struct {
	Scope   string         `json:"scope"`
	Anomaly balanceHistory `json:"anomaly"`
	Serial  balanceHistory `json:"serial"`
}

// balanceReference runs the same two overlapping repeatable-read writers twice, moving only the reader.
// Both controls must commit all three transactions and match the event order and observations of their schedules.
func balanceReference(ctx context.Context, dsn string) (balanceControls, error) {
	var out balanceControls
	for _, early := range []bool{true, false} {
		h, err := collectBalance(ctx, dsn, early)
		if err != nil {
			return balanceControls{}, err
		}
		if err := checkBalanceControl(h, early); err != nil {
			return balanceControls{}, err
		}
		if early {
			out.Anomaly = h
		} else {
			out.Serial = h
		}
	}
	out.Scope = "postgresql-reference"
	return out, nil
}

// checkBalanceControl requires the collector's six events in schedule order, not consecutive ordinals.
// A serial-order verdict alone does not establish which schedule the recorder observed.
func checkBalanceControl(h balanceHistory, early bool) error {
	f, s, r := h.First, h.Second, h.Reader
	fourth, fifth := s.Return, r.Invoke
	want := []string{"-11", "20"}
	if early {
		fourth, fifth = r.Invoke, s.Return
		want[0] = "0"
	}
	if !(s.Invoke < f.Invoke && f.Invoke < f.Return && f.Return < fourth && fourth < fifth && fifth < r.Return) {
		return fmt.Errorf("unexpected balance event order with early reader=%t", early)
	}
	if !slices.Equal(f.Reads, []string{"0"}) || !slices.Equal(s.Reads, []string{"0", "0"}) || !slices.Equal(r.Reads, want) {
		return fmt.Errorf("unexpected balance reads with early reader=%t: %+v", early, h)
	}
	err := checkBalanceHistory(h)
	if early && !errors.Is(err, errBalanceOrder) || !early && err != nil {
		return fmt.Errorf("unexpected serial-order verdict with early reader=%t: %v", early, err)
	}
	return nil
}

// collectBalance owns one disposable schema and three PostgreSQL sessions. Each transaction's invocation and
// successful commit are recorded in caller order. After both writers commit, the reader must repeat its
// original observations while a fresh read sees both writes. Reads and UPDATE RETURNING values come from the server;
// all connections close before returning, including on failure. No transaction or statement is retried.
func collectBalance(ctx context.Context, dsn string, early bool) (_ balanceHistory, err error) {
	first, schema, err := openOracle(ctx, dsn)
	if err != nil {
		return balanceHistory{}, err
	}
	defer func() { err = errors.Join(err, closeOracle(ctx, first, schema)) }()
	name := pgx.Identifier{schema, "bank_account"}.Sanitize()
	if _, err := first.Exec(ctx, "CREATE TABLE "+name+" (id text PRIMARY KEY, balance decimal NOT NULL); INSERT INTO "+name+" VALUES ('X',0),('Y',0)"); err != nil {
		return balanceHistory{}, err
	}
	var peers [2]*pgx.Conn
	for i := range peers {
		c, connectErr := pgx.ConnectConfig(ctx, first.Config())
		if connectErr != nil {
			return balanceHistory{}, connectErr
		}
		peers[i] = c
		defer func() {
			cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
			defer cancel()
			// Closing an active peer aborts its transaction before the owning session drops the schema.
			err = errors.Join(err, c.Close(cleanup))
		}()
	}
	second, reader := peers[0], peers[1]
	h := balanceHistory{Version: 1, Case: "pg-read-only-anomaly"}
	ordinal := 0
	begin := func(c *pgx.Conn, call *balanceCall) error {
		ordinal++
		call.Invoke = ordinal
		call.Writes = []string{}
		_, err := c.Exec(ctx, "BEGIN ISOLATION LEVEL REPEATABLE READ")
		return err
	}
	commit := func(c *pgx.Conn, call *balanceCall) error {
		tag, err := c.Exec(ctx, "COMMIT")
		if err != nil {
			return err
		}
		if tag.String() != "COMMIT" {
			return fmt.Errorf("expected a successful commit, got %s", tag)
		}
		ordinal++
		call.Return = ordinal
		return nil
	}
	read := func(c *pgx.Conn, call *balanceCall, id string) error {
		var value string
		if err := c.QueryRow(ctx, "SELECT balance::text FROM "+name+" WHERE id=$1", id).Scan(&value); err != nil {
			return err
		}
		call.Reads = append(call.Reads, value)
		return nil
	}
	write := func(c *pgx.Conn, call *balanceCall, id, amount string) error {
		var value string
		if err := c.QueryRow(ctx, "UPDATE "+name+" SET balance=$2::text::decimal WHERE id=$1 RETURNING balance::text", id, amount).Scan(&value); err != nil {
			return err
		}
		call.Writes = append(call.Writes, value)
		return nil
	}
	observe := func() error {
		if err := begin(reader, &h.Reader); err != nil {
			return err
		}
		var err error
		h.Reader.Reads, err = accountBalances(ctx, reader, name)
		return err
	}
	if err := begin(second, &h.Second); err != nil {
		return balanceHistory{}, err
	}
	for _, id := range []string{"X", "Y"} {
		if err := read(second, &h.Second, id); err != nil {
			return balanceHistory{}, err
		}
	}
	if err := begin(first, &h.First); err != nil {
		return balanceHistory{}, err
	}
	if err := read(first, &h.First, "Y"); err != nil {
		return balanceHistory{}, err
	}
	if err := write(first, &h.First, "Y", "20"); err != nil {
		return balanceHistory{}, err
	}
	if err := commit(first, &h.First); err != nil {
		return balanceHistory{}, err
	}
	if early {
		if err := observe(); err != nil {
			return balanceHistory{}, err
		}
	}
	if err := write(second, &h.Second, "X", "-11"); err != nil {
		return balanceHistory{}, err
	}
	if err := commit(second, &h.Second); err != nil {
		return balanceHistory{}, err
	}
	if !early {
		if err := observe(); err != nil {
			return balanceHistory{}, err
		}
	}
	again, err := accountBalances(ctx, reader, name)
	if err != nil {
		return balanceHistory{}, err
	}
	if !slices.Equal(again, h.Reader.Reads) {
		return balanceHistory{}, fmt.Errorf("reader balances changed from %v to %v before commit", h.Reader.Reads, again)
	}
	fresh, err := accountBalances(ctx, second, name)
	if err != nil {
		return balanceHistory{}, err
	}
	if !slices.Equal(fresh, []string{"-11", "20"}) {
		return balanceHistory{}, fmt.Errorf("fresh read while reader remained open returned %v", fresh)
	}
	if err := commit(reader, &h.Reader); err != nil {
		return balanceHistory{}, err
	}
	h.Final, err = accountBalances(ctx, first, name)
	return h, err
}

// accountBalances reads the complete fixture, requiring exactly X then Y, without filling missing values.
func accountBalances(ctx context.Context, c *pgx.Conn, name string) ([]string, error) {
	rows, err := c.Query(ctx, "SELECT id,balance::text FROM "+name+" ORDER BY id")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	ids := [...]string{"X", "Y"}
	var out []string
	for rows.Next() {
		var id, value string
		if err := rows.Scan(&id, &value); err != nil {
			return nil, err
		}
		if len(out) >= len(ids) || id != ids[len(out)] {
			return nil, fmt.Errorf("unexpected account at position %d: %s", len(out), id)
		}
		out = append(out, value)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(out) != len(ids) {
		return nil, fmt.Errorf("missing balance account")
	}
	return out, nil
}
