package store

import (
	"context"
	"database/sql/driver"
	"errors"
	"io"
	"reflect"
	"strings"
)

// stmtCacheSize is the number of prepared statements a connection keeps.
const stmtCacheSize = 256

// SQLite result codes this package looks for.
const (
	codeReadOnly   = 8
	codeConstraint = 19
	// codeForeignKey is the extended code of a failed foreign key.
	codeForeignKey = codeConstraint | 3<<8
)

// coder is implemented by the errors of the SQLite driver.
type coder interface{ Code() int }

// hasCode reports whether err is a SQLite error with the primary result
// code want.
func hasCode(err error, want int) bool {
	var c coder
	return errors.As(err, &c) && c.Code()&0xff == want
}

// IsReadOnly reports whether err says that a statement tried to write on a
// read-only connection.
func IsReadOnly(err error) bool { return hasCode(err, codeReadOnly) }

// IsConstraint reports whether err is a constraint violation.
func IsConstraint(err error) bool { return hasCode(err, codeConstraint) }

// isForeignKey reports whether err is a foreign key violation.
func isForeignKey(err error) bool {
	if err == nil {
		return false
	}
	var c coder
	if errors.As(err, &c) && c.Code() == codeForeignKey {
		return true
	}
	return strings.Contains(err.Error(), "FOREIGN KEY constraint failed")
}

// conn is a raw SQLite connection with a cache of prepared statements. It
// is not safe for concurrent use.
//
// Compiling a statement costs about as much as running a small one, more
// so when triggers are attached to the table, so statements stay prepared.
// SQLite recompiles them by itself when the schema changes.
type conn struct {
	dc     driver.Conn
	stmts  map[string]*cachedStmt
	closed bool
}

type cachedStmt struct {
	stmt driver.Stmt
	// busy is set while rows of the statement are open: running it again
	// would reset them.
	busy bool
}

func openConn(drv driver.Driver, dsn string) (*conn, error) {
	dc, err := drv.Open(dsn)
	if err != nil {
		return nil, err
	}
	return &conn{dc: dc, stmts: make(map[string]*cachedStmt)}, nil
}

// leadingWord returns the first word of sql in upper case.
func leadingWord(sql string) string {
	sql = strings.TrimLeft(sql, " \t\r\n(")
	end := 0
	for end < len(sql) && (sql[end]|0x20 >= 'a' && sql[end]|0x20 <= 'z') {
		end++
	}
	return strings.ToUpper(sql[:end])
}

// cacheable reports whether sql is a single statement that reads or
// changes data. Other statements are rare, and some PRAGMA statements take
// effect when compiled.
func cacheable(sql string) bool {
	switch leadingWord(sql) {
	case "SELECT", "INSERT", "UPDATE", "DELETE", "REPLACE", "WITH", "VALUES":
	default:
		return false
	}
	semi := strings.IndexByte(sql, ';')
	return semi < 0 || strings.TrimSpace(sql[semi+1:]) == ""
}

// prepared returns a cached statement for sql that is free to run, or nil
// if the statement should run unprepared.
func (c *conn) prepared(ctx context.Context, sql string) (*cachedStmt, error) {
	if c.closed {
		return nil, ErrClosed
	}
	if cs, ok := c.stmts[sql]; ok {
		if cs.busy {
			return nil, nil
		}
		return cs, nil
	}
	if !cacheable(sql) {
		return nil, nil
	}
	st, err := c.dc.(driver.ConnPrepareContext).PrepareContext(ctx, sql)
	if err != nil {
		return nil, err
	}
	if len(c.stmts) >= stmtCacheSize {
		for key, old := range c.stmts {
			if !old.busy {
				_ = old.stmt.Close()
				delete(c.stmts, key)
				break
			}
		}
	}
	cs := &cachedStmt{stmt: st}
	c.stmts[sql] = cs
	return cs, nil
}

// exec runs a statement that returns no rows.
func (c *conn) exec(ctx context.Context, sql string, args []driver.NamedValue) (driver.Result, error) {
	cs, err := c.prepared(ctx, sql)
	if err != nil {
		return nil, err
	}
	if cs != nil {
		return cs.stmt.(driver.StmtExecContext).ExecContext(ctx, args)
	}
	return c.dc.(driver.ExecerContext).ExecContext(ctx, sql, args)
}

// query runs a statement and returns its rows, which must be closed.
func (c *conn) query(ctx context.Context, sql string, args []driver.NamedValue) (driver.Rows, error) {
	cs, err := c.prepared(ctx, sql)
	if err != nil {
		return nil, err
	}
	if cs == nil {
		return c.dc.(driver.QueryerContext).QueryContext(ctx, sql, args)
	}
	rows, err := cs.stmt.(driver.StmtQueryContext).QueryContext(ctx, args)
	if err != nil {
		return nil, err
	}
	cs.busy = true
	return &stmtRows{Rows: rows, cs: cs}, nil
}

// stmtRows marks its cached statement free again when closed.
type stmtRows struct {
	driver.Rows
	cs *cachedStmt
}

func (r *stmtRows) Close() error {
	r.cs.busy = false
	return r.Rows.Close()
}

// ColumnTypeDatabaseTypeName implements
// driver.RowsColumnTypeDatabaseTypeName.
func (r *stmtRows) ColumnTypeDatabaseTypeName(i int) string { return typeName(r.Rows, i) }

// ColumnTypeScanType implements driver.RowsColumnTypeScanType.
func (r *stmtRows) ColumnTypeScanType(i int) reflect.Type { return scanType(r.Rows, i) }

// typeName returns the declared type of column i of rows from the SQLite
// driver.
func typeName(rows driver.Rows, i int) string {
	if t, ok := rows.(driver.RowsColumnTypeDatabaseTypeName); ok {
		return t.ColumnTypeDatabaseTypeName(i)
	}
	return ""
}

// scanType returns the Go type that column i of rows scans into.
func scanType(rows driver.Rows, i int) reflect.Type {
	if t, ok := rows.(driver.RowsColumnTypeScanType); ok {
		return t.ColumnTypeScanType(i)
	}
	return reflect.TypeFor[any]()
}

func (c *conn) close() error {
	if c.closed {
		return nil
	}
	c.closed = true
	for _, cs := range c.stmts {
		_ = cs.stmt.Close()
	}
	c.stmts = nil
	return c.dc.Close()
}

// named converts positional arguments to the form the driver takes.
func named(args []any) []driver.NamedValue {
	if len(args) == 0 {
		return nil
	}
	out := make([]driver.NamedValue, len(args))
	for i, a := range args {
		if u, ok := a.(uint64); ok {
			a = int64(u)
		}
		if n, ok := a.(int); ok {
			a = int64(n)
		}
		out[i] = driver.NamedValue{Ordinal: i + 1, Value: a}
	}
	return out
}

// run executes a statement with positional arguments.
func (c *conn) run(ctx context.Context, sql string, args ...any) error {
	_, err := c.exec(ctx, sql, named(args))
	return err
}

// all runs a query and returns every row. Byte slices are copied.
func (c *conn) all(ctx context.Context, sql string, args ...any) ([][]any, error) {
	rows, err := c.query(ctx, sql, named(args))
	if err != nil {
		return nil, err
	}
	return buffer(rows)
}

// first runs a query and stores its first row in dest, which must have
// one element per column. It reports whether there was a row. Byte slices
// are copied.
func (c *conn) first(ctx context.Context, sql string, args []driver.NamedValue, dest []driver.Value) (bool, error) {
	rows, err := c.query(ctx, sql, args)
	if err != nil {
		return false, err
	}
	err = rows.Next(dest)
	if err == nil {
		for i, v := range dest {
			if b, ok := v.([]byte); ok {
				dest[i] = append([]byte{}, b...)
			}
		}
	}
	cerr := rows.Close()
	if err == io.EOF {
		return false, cerr
	}
	if err != nil {
		return false, err
	}
	return true, cerr
}

// buffer reads rows to the end and closes them.
func buffer(rows driver.Rows) ([][]any, error) {
	defer func() { _ = rows.Close() }()
	n := len(rows.Columns())
	var out [][]any
	for {
		dest := make([]driver.Value, n)
		if err := rows.Next(dest); err != nil {
			if err == io.EOF {
				return out, nil
			}
			return nil, err
		}
		row := make([]any, n)
		for i, v := range dest {
			if b, ok := v.([]byte); ok {
				v = append([]byte{}, b...)
			}
			row[i] = v
		}
		out = append(out, row)
	}
}

// querier adapts a conn to schema.Querier.
type querier struct{ c *conn }

func (q querier) Query(ctx context.Context, sql string, args ...any) ([][]any, error) {
	return q.c.all(ctx, sql, args...)
}

func (q querier) Exec(ctx context.Context, sql string, args ...any) error {
	return q.c.run(ctx, sql, args...)
}
