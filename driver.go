package rdb

import (
	"context"
	"database/sql"
	"database/sql/driver"

	"github.com/tpyle/rdb/internal/store"
)

// connector hands database/sql connections to a store. The connections
// hold no state of their own outside a transaction: the store has its own
// pool of SQLite connections.
type connector struct{ st *store.Store }

func (c *connector) Connect(context.Context) (driver.Conn, error) { return &conn{st: c.st}, nil }
func (c *connector) Driver() driver.Driver                        { return drv{} }

// drv exists because driver.Connector must name a driver. Connections
// are only made through Open.
type drv struct{}

func (drv) Open(string) (driver.Conn, error) {
	return nil, driver.ErrBadConn
}

type conn struct {
	st *store.Store
	tx *store.Tx
}

func (c *conn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	if c.tx != nil {
		return c.tx.Exec(ctx, query, args)
	}
	return c.st.Exec(ctx, query, args)
}

func (c *conn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	if c.tx != nil {
		return c.tx.Query(ctx, query, args)
	}
	return c.st.Query(ctx, query, args)
}

func (c *conn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	switch sql.IsolationLevel(opts.Isolation) {
	case sql.LevelDefault, sql.LevelSerializable:
	default:
		return nil, ErrIsolation
	}
	tx, err := c.st.Begin(ctx, opts.ReadOnly)
	if err != nil {
		return nil, err
	}
	c.tx = tx
	return &txn{c: c}, nil
}

func (c *conn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}

func (c *conn) PrepareContext(_ context.Context, query string) (driver.Stmt, error) {
	return &stmt{c: c, query: query}, nil
}

func (c *conn) Prepare(query string) (driver.Stmt, error) {
	return &stmt{c: c, query: query}, nil
}

// Close ends a transaction that database/sql left open.
func (c *conn) Close() error {
	if c.tx != nil {
		err := c.tx.Rollback()
		c.tx = nil
		return err
	}
	return nil
}

type txn struct{ c *conn }

func (t *txn) Commit() error {
	tx := t.c.tx
	t.c.tx = nil
	return tx.Commit()
}

func (t *txn) Rollback() error {
	tx := t.c.tx
	t.c.tx = nil
	return tx.Rollback()
}

// stmt is a prepared statement. The store keeps statements compiled per
// SQLite connection, so preparing here only remembers the text.
type stmt struct {
	c     *conn
	query string
}

func (s *stmt) Close() error  { return nil }
func (s *stmt) NumInput() int { return -1 }

func (s *stmt) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	return s.c.ExecContext(ctx, s.query, args)
}

func (s *stmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	return s.c.QueryContext(ctx, s.query, args)
}

func (s *stmt) Exec(args []driver.Value) (driver.Result, error) {
	return s.c.ExecContext(context.Background(), s.query, positional(args))
}

func (s *stmt) Query(args []driver.Value) (driver.Rows, error) {
	return s.c.QueryContext(context.Background(), s.query, positional(args))
}

func positional(args []driver.Value) []driver.NamedValue {
	out := make([]driver.NamedValue, len(args))
	for i, a := range args {
		out[i] = driver.NamedValue{Ordinal: i + 1, Value: a}
	}
	return out
}
