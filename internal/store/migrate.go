package store

import (
	"context"
	"crypto/sha256"
	"database/sql/driver"
	"encoding/hex"
	"fmt"
	"strings"

	"github.com/tpyle/rdb/internal/schema"
)

// table is a replicated table with what the store derives from it.
type table struct {
	*schema.Table
	// dataIdx maps a data column name to its index in Data.
	dataIdx map[string]int
	// refs lists the foreign keys of other tables that point at this one.
	refs []ref
	// mergers holds the custom merge function of each data column, by
	// index; nil entries merge by timestamp.
	mergers []MergeFunc
	// counters marks the data columns that are counters, by index.
	counters []bool
	// uniqueCols marks the data columns that take part in a unique index.
	uniqueCols []bool
	// fkCols marks the data columns that take part in a foreign key.
	fkCols []bool
	// idx is the table's position in Store.order, which the triggers
	// pass to rdb_skip.
	idx int
	// selfRef is set when a foreign key of the table points at the table
	// itself. A statement on such a table can change other rows of it
	// through a foreign key action, so its triggers are never skipped.
	selfRef bool
	// hasCounters is set when the table has a counter column.
	hasCounters bool

	// Statements for merging, see prepareSQL. The maps are only used by
	// the holder of the write connection.
	sqlClock, sqlRow, sqlDelete, sqlSentinel, sqlStamp string
	// sqlLog adds an entry to the change log. sqlFromLog reads the rows
	// that the log lists for a range of sequence numbers, sqlOne a row
	// by key if its last change lies in a range.
	sqlLog, sqlFromLog, sqlOne string
	adoptSQL                   map[string]adoptStmts
	cellSQL                    map[string]cellStmts
}

// adoptStmts insert a row and its clock row for one set of columns.
type adoptStmts struct{ data, clock string }

// cellStmts update columns of a row and their stamps.
type cellStmts struct{ data, clock string }

// prepareSQL builds the statements that do not depend on the columns a
// change carries.
func (t *table) prepareSQL() {
	var b strings.Builder
	b.WriteString("SELECT __cl, __h, __s")
	for _, c := range t.Data {
		b.WriteString(", " + schema.Quote(c+"__h") + ", " + schema.Quote(c+"__s"))
	}
	b.WriteString(" FROM " + schema.Quote(t.Clock()) + " WHERE " + t.Where(""))
	t.sqlClock = b.String()

	cols := "1"
	if len(t.Data) > 0 {
		cols = quoteList(t.Data)
	}
	t.sqlRow = "SELECT " + cols + " FROM " + schema.Quote(t.Name) + " WHERE " + t.Where("")
	t.sqlDelete = "DELETE FROM " + schema.Quote(t.Name) + " WHERE " + t.Where("")
	t.sqlSentinel = "INSERT INTO " + schema.Quote(t.Clock()) + "(" + quoteList(t.PK) + ", __cl, __h, __s, __v) VALUES(" +
		placeholders(len(t.PK)+4) + ") ON CONFLICT DO UPDATE SET __cl = excluded.__cl, __h = excluded.__h, __s = excluded.__s, __v = excluded.__v"
	t.sqlStamp = "UPDATE " + schema.Quote(t.Clock()) + " SET __h = ?, __s = ?, __v = ? WHERE " + t.Where("")
	t.sqlLog = "INSERT OR IGNORE INTO " + schema.Quote(t.Log()) + " VALUES(" + placeholders(len(t.PK)+1) + ")"
	t.sqlFromLog = t.extractSQL(true, "l.v > ? AND l.v <= ? ORDER BY l.v LIMIT ?")
	t.sqlOne = t.extractSQL(false, t.Where("k.")+" AND k.__v > ? AND k.__v <= ?")
	t.adoptSQL = map[string]adoptStmts{}
	t.cellSQL = map[string]cellStmts{}
	for _, c := range t.counters {
		t.hasCounters = t.hasCounters || c
	}
}

// ref is a foreign key seen from the parent.
type ref struct {
	child *table
	fk    *schema.ForeignKey
}

// chainHash returns the hash of migration sql following a chain with hash
// prev.
func chainHash(prev, sql string) string {
	sum := sha256.Sum256([]byte(prev + "\n" + sql))
	return hex.EncodeToString(sum[:])
}

// migrate applies the migrations that have not run yet. Each runs in its
// own transaction together with the update of the schema version. Writes
// made by migrations are not tracked as changes: every node runs the same
// migrations and so arrives at the same data.
func (s *Store) migrate(ctx context.Context) error {
	m := s.opts.Migrations
	if s.schemaVersion > len(m) {
		return fmt.Errorf("%w: the database has %d applied, only %d were given", ErrMigration, s.schemaVersion, len(m))
	}
	hash := ""
	for i := 0; i < s.schemaVersion; i++ {
		hash = chainHash(hash, m[i])
	}
	if hash != s.schemaHash {
		return fmt.Errorf("%w: one of the first %d was edited", ErrMigration, s.schemaVersion)
	}
	exec := s.wc.dc.(driver.ExecerContext)
	for i := s.schemaVersion; i < len(m); i++ {
		hash = chainHash(hash, m[i])
		err := s.wc.run(ctx, "BEGIN IMMEDIATE")
		if err == nil {
			_, err = exec.ExecContext(ctx, m[i], nil)
		}
		if err == nil {
			err = s.wc.run(ctx, `INSERT INTO __rdb_meta VALUES('schema', ?), ('schema_hash', ?)
				ON CONFLICT(k) DO UPDATE SET v = excluded.v`, i+1, hash)
		}
		if err == nil {
			err = s.wc.run(ctx, "COMMIT")
		}
		if err != nil {
			_ = s.wc.run(ctx, "ROLLBACK")
			return fmt.Errorf("migration %d: %w", i+1, err)
		}
		s.schemaVersion, s.schemaHash = i+1, hash
		s.migrated = true
	}
	return nil
}

// prepareSchema loads the tables, checks that the replicated ones can be
// replicated, brings their clock tables up to date and creates the
// triggers on the write connection.
func (s *Store) prepareSchema(ctx context.Context) error {
	q := querier{s.wc}
	all, err := schema.Load(ctx, q)
	if err != nil {
		return err
	}
	schema.ResolveParents(all)
	local := map[string]bool{}
	for _, name := range s.opts.Local {
		local[strings.ToLower(name)] = true
	}
	s.tables = map[string]*table{}
	s.order = nil
	for _, st := range all {
		key := strings.ToLower(st.Name)
		if local[key] {
			continue
		}
		for name, cols := range s.opts.Counters {
			if strings.ToLower(name) != key {
				continue
			}
			st.Counters = map[string]bool{}
			for _, c := range cols {
				st.Counters[c] = true
			}
		}
		if err := schema.Validate(st); err != nil {
			return err
		}
		t := &table{Table: st, dataIdx: map[string]int{}}
		for i, c := range st.Data {
			t.dataIdx[c] = i
		}
		t.mergers = make([]MergeFunc, len(st.Data))
		t.counters = make([]bool, len(st.Data))
		t.uniqueCols = make([]bool, len(st.Data))
		t.fkCols = make([]bool, len(st.Data))
		for i, c := range st.Data {
			t.counters[i] = st.Counters[c]
		}
		for name, fns := range s.opts.Mergers {
			if strings.ToLower(name) != key {
				continue
			}
			for col, fn := range fns {
				i, ok := t.dataIdx[col]
				if !ok {
					return fmt.Errorf("table %s: merge column %s does not exist or is part of the primary key", st.Name, col)
				}
				if t.counters[i] {
					return fmt.Errorf("table %s: column %s is both a counter and has a merge function", st.Name, col)
				}
				t.mergers[i] = fn
				if st.Merged == nil {
					st.Merged = map[string]bool{}
				}
				st.Merged[col] = true
			}
		}
		for _, u := range st.Uniques {
			for _, c := range u.Cols {
				if i, ok := t.dataIdx[c]; ok {
					t.uniqueCols[i] = true
				}
			}
		}
		for _, fk := range st.FKs {
			for _, c := range fk.Cols {
				if i, ok := t.dataIdx[c]; ok {
					t.fkCols[i] = true
				}
			}
		}
		s.tables[key] = t
		s.order = append(s.order, t)
	}

	// A trigger on a replicated table would fire once where a statement
	// runs and again on every node its changes are merged on, where
	// what it writes is not tracked.
	trig, err := s.wc.all(ctx, `SELECT name, tbl_name FROM sqlite_schema WHERE type = 'trigger'`)
	if err != nil {
		return err
	}
	for _, r := range trig {
		name, _ := r[0].(string)
		on, _ := r[1].(string)
		if _, replicated := s.tables[strings.ToLower(on)]; replicated {
			return fmt.Errorf("table %s: trigger %s: triggers on replicated tables are not supported", on, name)
		}
	}

	// Foreign keys must stay within the replicated tables, except that a
	// local table may follow a replicated parent with an action SQLite
	// carries out by itself.
	for _, st := range all {
		child := s.tables[strings.ToLower(st.Name)]
		for i := range st.FKs {
			fk := &st.FKs[i]
			parent := s.tables[strings.ToLower(fk.Parent)]
			switch {
			case child != nil && parent == nil:
				return fmt.Errorf("table %s: foreign key to %s, which is not replicated", st.Name, fk.Parent)
			case child != nil:
				parent.refs = append(parent.refs, ref{child: child, fk: fk})
				if parent == child {
					child.selfRef = true
				}
			case parent != nil && restricts(fk):
				return fmt.Errorf("table %s: a table that is not replicated needs ON DELETE CASCADE, SET NULL or SET DEFAULT on its foreign key to %s", st.Name, fk.Parent)
			}
		}
	}

	if err := s.wc.run(ctx, "BEGIN IMMEDIATE"); err != nil {
		return err
	}
	err = func() error {
		for _, t := range s.order {
			created, err := schema.EnsureClock(ctx, q, t.Table)
			if err != nil {
				return err
			}
			// Only migrations write without change tracking, so a scan
			// of the table is needed only after one ran.
			if created || s.migrated {
				if err := schema.Backfill(ctx, q, t.Table); err != nil {
					return err
				}
			}
		}
		return s.wc.run(ctx, "COMMIT")
	}()
	if err != nil {
		_ = s.wc.run(ctx, "ROLLBACK")
		return err
	}
	for i, t := range s.order {
		t.idx = i
		t.prepareSQL()
		for _, sql := range schema.Triggers(t.Table, i) {
			if err := s.wc.run(ctx, sql); err != nil {
				return fmt.Errorf("table %s: %w", t.Name, err)
			}
		}
	}
	return nil
}

// restricts reports whether deleting a parent row fails while fk still
// has children pointing at it.
func restricts(fk *schema.ForeignKey) bool {
	switch fk.OnDelete {
	case "CASCADE", "SET NULL", "SET DEFAULT":
		return false
	}
	return true
}
