package store

import (
	"database/sql/driver"
	"io"
	"reflect"
)

// pooledRows returns its connection to the pool when closed. It passes the
// column type information of the SQLite driver through.
type pooledRows struct {
	driver.Rows
	release func()
	closed  bool
}

func (r *pooledRows) Close() error {
	if r.closed {
		return nil
	}
	r.closed = true
	err := r.Rows.Close()
	r.release()
	return err
}

// ColumnTypeDatabaseTypeName implements
// driver.RowsColumnTypeDatabaseTypeName.
func (r *pooledRows) ColumnTypeDatabaseTypeName(i int) string { return typeName(r.Rows, i) }

// ColumnTypeScanType implements driver.RowsColumnTypeScanType.
func (r *pooledRows) ColumnTypeScanType(i int) reflect.Type { return scanType(r.Rows, i) }

// memRows serves rows that were read to the end beforehand.
type memRows struct {
	cols []string
	data [][]any
	next int
}

func (r *memRows) Columns() []string { return r.cols }
func (r *memRows) Close() error      { return nil }

func (r *memRows) Next(dest []driver.Value) error {
	if r.next >= len(r.data) {
		return io.EOF
	}
	for i, v := range r.data[r.next] {
		dest[i] = v
	}
	r.next++
	return nil
}
