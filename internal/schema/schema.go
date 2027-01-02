// Package schema reads the tables of a database, checks that they can be
// replicated, and generates the bookkeeping tables and triggers that record
// when and where every value was written.
//
// For each replicated table T there is a clock table. It has one row per
// row of T that exists or has been deleted, keyed like T, with these
// columns:
//
//	__cl          causal length: odd while the row exists, even once deleted
//	__h, __s      timestamp and site of the write that created or deleted it
//	__v           local sequence number of the last change to the row
//	c__h, c__s    timestamp and site of the last write to column c
//	c__v          local sequence number of the last change to column c
//
// A second table, the change log, lists which rows changed in which
// transaction: one row per changed row with the sequence number and the
// key. It answers "what changed after sequence number n" without an index
// on the clock table, which every write would have to update. The store
// appends to it in batches rather than with every write, and an entry
// counts only while the clock row still carries its sequence number.
//
// Sites are stored as small integers that index the sites table: 0 is the
// zero site (data from migrations) and 1 is the local node.
package schema

import (
	"context"
	"fmt"
	"strings"
)

// Names of the bookkeeping objects.
const (
	// ClockSuffix is appended to a table's name to name its clock table.
	ClockSuffix = "__rdb_clock"
	// LogSuffix is appended to a table's name to name its change log.
	LogSuffix = "__rdb_log"
	// CounterTable holds the per-site totals of counter columns.
	CounterTable = "__rdb_counter"
	// SiteZero and SiteLocal are the fixed site numbers.
	SiteZero  = 0
	SiteLocal = 1
)

// Querier runs SQL for this package.
type Querier interface {
	// Query returns all rows of a statement.
	Query(ctx context.Context, sql string, args ...any) ([][]any, error)
	// Exec runs a statement that returns no rows.
	Exec(ctx context.Context, sql string, args ...any) error
}

// Column is a column of a table.
type Column struct {
	Name    string
	Type    string
	NotNull bool
	// Default is the SQL text of the default value, empty if none.
	Default string
	// PK is the 1-based position in the primary key, 0 for other columns.
	PK int
}

// ForeignKey is a reference from a table to a parent table.
type ForeignKey struct {
	Cols       []string
	Parent     string
	ParentCols []string
	// OnDelete is the action in upper case, for example "CASCADE" or
	// "NO ACTION".
	OnDelete string
}

// Unique is a unique index over plain columns, other than the primary key.
type Unique struct {
	Name string
	Cols []string
}

// Table describes a table of the main database.
type Table struct {
	Name         string
	Strict       bool
	WithoutRowid bool
	// Cols lists all stored columns in declaration order.
	Cols []Column
	// PK and Data split the column names into key and non-key columns.
	PK   []string
	Data []string
	FKs  []ForeignKey
	// Uniques lists the unique indexes that can be checked by value.
	Uniques []Unique
	// Counters marks the data columns that merge as counters.
	Counters map[string]bool
	// Merged marks the data columns that have a merge function.
	Merged map[string]bool
}

// Column returns the column called name, or nil.
func (t *Table) Column(name string) *Column {
	for i := range t.Cols {
		if t.Cols[i].Name == name {
			return &t.Cols[i]
		}
	}
	return nil
}

// Clock returns the name of the table's clock table.
func (t *Table) Clock() string { return t.Name + ClockSuffix }

// Log returns the name of the table's change log.
func (t *Table) Log() string { return t.Name + LogSuffix }

// Quote returns name as a quoted SQL identifier.
func Quote(name string) string {
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}

// QuoteText returns s as a SQL string literal.
func QuoteText(s string) string {
	return `'` + strings.ReplaceAll(s, `'`, `''`) + `'`
}

// Reserved reports whether a table name belongs to the library.
func Reserved(name string) bool {
	return strings.HasPrefix(name, "rdb_") || strings.Contains(name, "__rdb") || strings.HasPrefix(name, "sqlite_")
}

// Load reads the definitions of all tables of the main database that do
// not belong to the library or to SQLite.
func Load(ctx context.Context, q Querier) ([]*Table, error) {
	rows, err := q.Query(ctx, `SELECT name, strict, wr FROM pragma_table_list WHERE schema = 'main' AND type = 'table' ORDER BY name`)
	if err != nil {
		return nil, err
	}
	var tables []*Table
	for _, r := range rows {
		name := text(r[0])
		if Reserved(name) {
			continue
		}
		t := &Table{Name: name, Strict: integer(r[1]) != 0, WithoutRowid: integer(r[2]) != 0}
		if err := loadTable(ctx, q, t); err != nil {
			return nil, fmt.Errorf("table %s: %w", name, err)
		}
		tables = append(tables, t)
	}
	return tables, nil
}

func loadTable(ctx context.Context, q Querier, t *Table) error {
	cols, err := q.Query(ctx, `SELECT name, type, "notnull", dflt_value, pk, hidden FROM pragma_table_xinfo(?) ORDER BY cid`, t.Name)
	if err != nil {
		return err
	}
	for _, r := range cols {
		if integer(r[5]) != 0 {
			continue // generated columns are computed on every node
		}
		c := Column{Name: text(r[0]), Type: strings.ToUpper(text(r[1])), NotNull: integer(r[2]) != 0, Default: text(r[3]), PK: int(integer(r[4]))}
		t.Cols = append(t.Cols, c)
		if c.PK == 0 {
			t.Data = append(t.Data, c.Name)
		}
	}
	for pos := 1; ; pos++ {
		found := false
		for _, c := range t.Cols {
			if c.PK == pos {
				t.PK = append(t.PK, c.Name)
				found = true
			}
		}
		if !found {
			break
		}
	}

	fks, err := q.Query(ctx, `SELECT id, "table", "from", "to", on_delete FROM pragma_foreign_key_list(?) ORDER BY id, seq`, t.Name)
	if err != nil {
		return err
	}
	last := int64(-1)
	for _, r := range fks {
		if id := integer(r[0]); id != last {
			last = id
			t.FKs = append(t.FKs, ForeignKey{Parent: text(r[1]), OnDelete: strings.ToUpper(text(r[4]))})
		}
		fk := &t.FKs[len(t.FKs)-1]
		fk.Cols = append(fk.Cols, text(r[2]))
		if to := text(r[3]); to != "" {
			fk.ParentCols = append(fk.ParentCols, to)
		}
	}

	idx, err := q.Query(ctx, `SELECT name, "unique", origin, partial FROM pragma_index_list(?) ORDER BY name`, t.Name)
	if err != nil {
		return err
	}
	for _, r := range idx {
		if integer(r[1]) == 0 || text(r[2]) == "pk" || integer(r[3]) != 0 {
			continue
		}
		u := Unique{Name: text(r[0])}
		parts, err := q.Query(ctx, `SELECT name FROM pragma_index_info(?) ORDER BY seqno`, u.Name)
		if err != nil {
			return err
		}
		plain := len(parts) > 0
		for _, p := range parts {
			if p[0] == nil {
				plain = false // an expression, which cannot be checked by value
				break
			}
			u.Cols = append(u.Cols, text(p[0]))
		}
		if plain {
			t.Uniques = append(t.Uniques, u)
		}
	}
	return nil
}

// ResolveParents fills in the parent columns of foreign keys that refer to
// a parent's primary key without naming its columns.
func ResolveParents(tables []*Table) {
	byName := make(map[string]*Table, len(tables))
	for _, t := range tables {
		byName[strings.ToLower(t.Name)] = t
	}
	for _, t := range tables {
		for i := range t.FKs {
			fk := &t.FKs[i]
			if p := byName[strings.ToLower(fk.Parent)]; p != nil {
				fk.Parent = p.Name
				if len(fk.ParentCols) == 0 {
					fk.ParentCols = append([]string(nil), p.PK...)
				}
			}
		}
	}
}

// Validate reports why t cannot be replicated, or nil if it can.
func Validate(t *Table) error {
	fail := func(format string, args ...any) error {
		return fmt.Errorf("table %s: "+format, append([]any{t.Name}, args...)...)
	}
	if !t.Strict {
		return fail("must be declared STRICT")
	}
	if len(t.PK) == 0 {
		return fail("must have a primary key")
	}
	for _, name := range t.PK {
		c := t.Column(name)
		if !t.WithoutRowid && len(t.PK) == 1 && c.Type == "INTEGER" {
			return fail("an INTEGER primary key gets automatic values that clash between nodes; declare the table WITHOUT ROWID or use a TEXT or BLOB key")
		}
		if !t.WithoutRowid && !c.NotNull {
			return fail("primary key column %s must be NOT NULL, or the table WITHOUT ROWID", name)
		}
	}
	for _, c := range t.Cols {
		if strings.HasPrefix(c.Name, "__") || strings.HasSuffix(c.Name, "__h") || strings.HasSuffix(c.Name, "__s") || strings.HasSuffix(c.Name, "__v") {
			return fail("column name %s is reserved", c.Name)
		}
	}
	for name := range t.Counters {
		c := t.Column(name)
		switch {
		case c == nil:
			return fail("counter column %s does not exist", name)
		case c.PK != 0:
			return fail("counter column %s is part of the primary key", name)
		case c.Type != "INTEGER" && c.Type != "INT":
			return fail("counter column %s must be INTEGER", name)
		case !c.NotNull:
			return fail("counter column %s must be NOT NULL", name)
		}
	}
	return nil
}

func text(v any) string {
	switch v := v.(type) {
	case string:
		return v
	case []byte:
		return string(v)
	}
	return ""
}

func integer(v any) int64 {
	n, _ := v.(int64)
	return n
}
