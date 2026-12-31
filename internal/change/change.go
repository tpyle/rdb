// Package change defines the data nodes exchange: batches of row changes
// with the clock information needed to merge them, and their binary
// encoding.
package change

import (
	"bytes"
	"encoding/hex"
)

// SiteID identifies a node. The zero value stands for data that came from
// a schema migration rather than from a write on some node.
type SiteID [16]byte

// String returns the ID in hexadecimal.
func (s SiteID) String() string { return hex.EncodeToString(s[:]) }

// IsZero reports whether s is the zero ID.
func (s SiteID) IsZero() bool { return s == SiteID{} }

// Stamp says when and where a value was written. The stamp that compares
// greater belongs to the later write.
type Stamp struct {
	// H is a hybrid logical timestamp.
	H uint64
	// Site is the node that made the write.
	Site SiteID
}

// Compare returns -1, 0 or 1 when a is older than, the same as or newer
// than b. Timestamps decide; the site ID breaks ties.
func (a Stamp) Compare(b Stamp) int {
	switch {
	case a.H < b.H:
		return -1
	case a.H > b.H:
		return 1
	}
	return bytes.Compare(a.Site[:], b.Site[:])
}

// CounterEntry is one node's share of a counter column: the totals of all
// increments and of all decrements that node has made.
type CounterEntry struct {
	Site SiteID
	Pos  int64
	Neg  int64
}

// Cell is the value of one column of a row.
type Cell struct {
	// Col indexes TableDef.Cols of the row's table.
	Col int
	// Val is nil, int64, float64, string or []byte.
	Val any
	Stamp
	// Counter holds the per-node totals of a counter column. It is nil
	// for ordinary columns.
	Counter []CounterEntry
}

// Row is the state of one row: whether it exists, and the cells that the
// receiver may not have yet.
type Row struct {
	// Table indexes Batch.Tables.
	Table int
	// PK holds the primary key values in the order of TableDef.PK.
	PK []any
	// CL is the row's causal length. It starts at 1 when the row is first
	// inserted and grows by one on each delete and each re-insert, so odd
	// means the row exists and even means it is deleted.
	CL uint64
	// Stamp is the write that last created or deleted the row.
	Stamp
	// Cells is empty for a deleted row.
	Cells []Cell
}

// Alive reports whether the row exists.
func (r *Row) Alive() bool { return r.CL%2 == 1 }

// TableDef names the columns that the rows of a batch refer to.
type TableDef struct {
	Name string
	// PK lists the primary key columns in key order.
	PK []string
	// Cols lists the remaining columns.
	Cols []string
}

// Batch is a set of row changes that the receiver applies atomically.
type Batch struct {
	Tables []TableDef
	Rows   []Row
}
