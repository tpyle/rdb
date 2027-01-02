package schema

import (
	"context"
	"strconv"
	"strings"
)

// CounterDDL creates the table that holds counter totals. The key column
// holds the encoded primary key of the counted row.
const CounterDDL = `CREATE TABLE IF NOT EXISTS ` + CounterTable + `(
	tbl TEXT NOT NULL, key BLOB NOT NULL, col TEXT NOT NULL, site INTEGER NOT NULL,
	pos INTEGER NOT NULL, neg INTEGER NOT NULL,
	PRIMARY KEY(tbl, key, col, site)) STRICT, WITHOUT ROWID`

// list joins the quoted names with commas, each with prefix in front.
func list(prefix string, names []string) string {
	parts := make([]string, len(names))
	for i, n := range names {
		parts[i] = prefix + Quote(n)
	}
	return strings.Join(parts, ", ")
}

// match returns a condition that compares the key columns of two row
// references, for example match("OLD.", "NEW.").
func (t *Table) match(left, right string) string {
	parts := make([]string, len(t.PK))
	for i, n := range t.PK {
		parts[i] = left + Quote(n) + " IS " + right + Quote(n)
	}
	return strings.Join(parts, " AND ")
}

// Where returns a condition that selects one row by primary key with
// positional parameters, the columns qualified by prefix.
func (t *Table) Where(prefix string) string {
	parts := make([]string, len(t.PK))
	for i, n := range t.PK {
		parts[i] = prefix + Quote(n) + " IS ?"
	}
	return strings.Join(parts, " AND ")
}

// EnsureClock creates the clock table and the change log of t, or adds
// the clock columns for data columns that have none yet. It reports
// whether it created the clock table.
func EnsureClock(ctx context.Context, q Querier, t *Table) (created bool, err error) {
	have, err := q.Query(ctx, `SELECT name FROM pragma_table_info(?)`, t.Clock())
	if err != nil {
		return false, err
	}
	created = len(have) == 0
	if err := ensureClock(ctx, q, t, have); err != nil {
		return false, err
	}
	logged, err := q.Query(ctx, `SELECT name FROM pragma_table_info(?)`, t.Log())
	if err != nil || len(logged) > 0 {
		return created, err
	}
	var b strings.Builder
	b.WriteString("CREATE TABLE " + Quote(t.Log()) + "(v INTEGER NOT NULL, ")
	for _, name := range t.PK {
		b.WriteString(Quote(name) + " " + t.Column(name).Type + " NOT NULL, ")
	}
	b.WriteString("PRIMARY KEY(v, " + list("", t.PK) + ")) STRICT, WITHOUT ROWID")
	if err := q.Exec(ctx, b.String()); err != nil {
		return false, err
	}
	// A clock table that is older than its log lists its changes itself,
	// and may still have the index that the log replaces.
	if err := q.Exec(ctx, "DROP INDEX IF EXISTS "+Quote(t.Clock()+"_v")); err != nil {
		return false, err
	}
	return created, q.Exec(ctx, LogFromClock(t), 0)
}

// LogFromClock returns a statement that adds to the change log of t the
// entries of all clock rows with a sequence number above its one
// parameter.
func LogFromClock(t *Table) string {
	return "INSERT OR IGNORE INTO " + Quote(t.Log()) + " SELECT __v, " + list("", t.PK) + " FROM " + Quote(t.Clock()) + " WHERE __v > ?"
}

func ensureClock(ctx context.Context, q Querier, t *Table, have [][]any) error {
	clock := Quote(t.Clock())
	if len(have) == 0 {
		var b strings.Builder
		b.WriteString("CREATE TABLE " + clock + "(")
		for _, name := range t.PK {
			c := t.Column(name)
			b.WriteString(Quote(name) + " " + c.Type + " NOT NULL, ")
		}
		b.WriteString("__cl INTEGER NOT NULL, __h INTEGER NOT NULL, __s INTEGER NOT NULL, __v INTEGER NOT NULL, ")
		for _, c := range t.Data {
			b.WriteString(clockColumns(c) + ", ")
		}
		b.WriteString("PRIMARY KEY(" + list("", t.PK) + ")) STRICT, WITHOUT ROWID")
		return q.Exec(ctx, b.String())
	}
	known := make(map[string]bool, len(have))
	for _, r := range have {
		known[text(r[0])] = true
	}
	for _, c := range t.Data {
		if known[c+"__h"] {
			continue
		}
		for _, def := range strings.Split(clockColumns(c), ", ") {
			if err := q.Exec(ctx, "ALTER TABLE "+clock+" ADD COLUMN "+def); err != nil {
				return err
			}
		}
	}
	return nil
}

// Backfill brings the clock table of t in line with rows that were added
// or removed without change tracking, as migrations do. Rows without a
// clock row get one stamped as coming from the zero site, which is the
// same on every node; clock rows of rows that no longer exist are removed.
func Backfill(ctx context.Context, q Querier, t *Table) error {
	clock, tbl := Quote(t.Clock()), Quote(t.Name)
	if err := q.Exec(ctx, "INSERT OR IGNORE INTO "+clock+"("+list("", t.PK)+", __cl, __h, __s, __v) SELECT "+
		list("", t.PK)+", 1, 0, 0, 0 FROM "+tbl); err != nil {
		return err
	}
	return q.Exec(ctx, "DELETE FROM "+clock+" WHERE __cl % 2 = 1 AND NOT EXISTS (SELECT 1 FROM "+tbl+" WHERE "+
		t.match(tbl+".", clock+".")+")")
}

func clockColumns(col string) string {
	return Quote(col+"__h") + " INTEGER NOT NULL DEFAULT 0, " +
		Quote(col+"__s") + " INTEGER NOT NULL DEFAULT 0, " +
		Quote(col+"__v") + " INTEGER NOT NULL DEFAULT 0"
}

// keyExpr returns a call of rdb_key over the key columns of a row
// reference.
func (t *Table) keyExpr(ref string) string {
	return "rdb_key(" + list(ref, t.PK) + ")"
}

// Triggers returns the statements that create the temporary triggers of t.
// The triggers call these SQL functions, which the connection must define:
//
//	rdb_hlc()       timestamp of the current transaction
//	rdb_seq()       sequence number of the current transaction
//	rdb_mark(n, key...)
//	                the same, and notes that the row with that key of
//	                table number n changed, for the change log
//	rdb_floor()     an even number at least as great as the causal length
//	                of every deleted row whose clock row was dropped
//	rdb_applying()  1 while changes from another node are being applied
//	rdb_skip(n)     1 while the statement at hand writes table number n and
//	                its clock row is written by the caller instead
//	rdb_key(...)    encoding of a primary key, for the counter table
//	rdb_merge(table, column, old, new)
//	                result of the column's merge function
//
// The connection must have recursive triggers enabled, so that a row
// replaced by INSERT OR REPLACE counts as deleted and inserted again.
//
// Statements inside a trigger cannot qualify table names, so the triggers
// rely on no temporary table shadowing a table of the main database.
//
// idx is the number of the table that rdb_skip and rdb_mark are called
// with.
func Triggers(t *Table, idx int) []string {
	skip := "rdb_skip(" + strconv.Itoa(idx) + ")"
	mark := func(ref string) string { return "rdb_mark(" + strconv.Itoa(idx) + ", " + list(ref, t.PK) + ")" }
	clock := Quote(t.Clock())
	name := func(kind string) string { return Quote(t.Name + "__rdb_" + kind) }
	on := " ON main." + Quote(t.Name)

	// stampNew creates or revives the clock row of NEW. A row without a
	// clock row starts above the floor: the row may have existed before
	// and other nodes may still hold the record of its deletion, which
	// the new row must outrank.
	var cols, vals, sets strings.Builder
	for _, c := range t.Data {
		h, s, v := Quote(c+"__h"), Quote(c+"__s"), Quote(c+"__v")
		cols.WriteString(", " + h + ", " + s + ", " + v)
		vals.WriteString(", rdb_hlc(), 1, rdb_seq()")
		sets.WriteString(", " + h + " = excluded.__h, " + s + " = 1, " + v + " = excluded.__v")
	}
	stampNew := "INSERT INTO " + clock + "(" + list("", t.PK) + ", __cl, __h, __s, __v" + cols.String() + ") VALUES(" +
		list("NEW.", t.PK) + ", rdb_floor() + 1, rdb_hlc(), 1, " + mark("NEW.") + vals.String() + ") ON CONFLICT DO UPDATE SET " +
		"__cl = __cl + 1 - __cl % 2, " +
		"__h = CASE WHEN __cl % 2 = 0 THEN excluded.__h ELSE __h END, " +
		"__s = CASE WHEN __cl % 2 = 0 THEN 1 ELSE __s END, " +
		"__v = excluded.__v" + sets.String() + ";"
	stampOld := "UPDATE " + clock + " SET __cl = __cl + __cl % 2, __h = rdb_hlc(), __s = 1, __v = " + mark("OLD.") + " WHERE " +
		t.match("", "OLD.") + ";"

	counters := make([]string, 0, len(t.Counters))
	for _, c := range t.Data {
		if t.Counters[c] {
			counters = append(counters, c)
		}
	}
	tbl := QuoteText(t.Name)
	dropCounts := "DELETE FROM " + CounterTable + " WHERE tbl = " + tbl + " AND key = " + t.keyExpr("OLD.") + ";"
	var startCounts strings.Builder
	for _, c := range counters {
		startCounts.WriteString("INSERT OR REPLACE INTO " + CounterTable + " VALUES(" + tbl + ", " + t.keyExpr("NEW.") + ", " +
			QuoteText(c) + ", 1, max(NEW." + Quote(c) + ", 0), max(-NEW." + Quote(c) + ", 0));")
	}

	out := []string{
		"CREATE TEMP TRIGGER " + name("ins") + " AFTER INSERT" + on + " WHEN NOT " + skip + " BEGIN " + stampNew + " END",
	}
	del := "CREATE TEMP TRIGGER " + name("del") + " AFTER DELETE" + on + " WHEN NOT " + skip + " BEGIN " + stampOld
	if len(counters) > 0 {
		del += dropCounts
		out = append(out, "CREATE TEMP TRIGGER "+name("cins")+" AFTER INSERT"+on+" WHEN NOT rdb_applying() BEGIN "+
			"DELETE FROM "+CounterTable+" WHERE tbl = "+tbl+" AND key = "+t.keyExpr("NEW.")+";"+startCounts.String()+" END")
	}
	out = append(out, del+" END")

	samePK := t.match("OLD.", "NEW.")
	if len(t.Data) > 0 {
		var set strings.Builder
		changed := make([]string, len(t.Data))
		for i, c := range t.Data {
			diff := "NEW." + Quote(c) + " IS NOT OLD." + Quote(c)
			changed[i] = diff
			h, s, v := Quote(c+"__h"), Quote(c+"__s"), Quote(c+"__v")
			set.WriteString(", " + h + " = CASE WHEN " + diff + " THEN rdb_hlc() ELSE " + h + " END")
			set.WriteString(", " + s + " = CASE WHEN " + diff + " THEN 1 ELSE " + s + " END")
			set.WriteString(", " + v + " = CASE WHEN " + diff + " THEN rdb_seq() ELSE " + v + " END")
		}
		out = append(out, "CREATE TEMP TRIGGER "+name("upd")+" AFTER UPDATE"+on+" WHEN "+samePK+
			" AND ("+strings.Join(changed, " OR ")+") AND NOT "+skip+" BEGIN UPDATE "+clock+" SET __v = "+mark("NEW.")+set.String()+
			" WHERE "+t.match("", "NEW.")+"; END")
	}
	for _, c := range counters {
		col := Quote(c)
		out = append(out, "CREATE TEMP TRIGGER "+Quote(t.Name+"__rdb_cnt_"+c)+" AFTER UPDATE OF "+col+on+
			" WHEN NOT rdb_applying() AND "+samePK+" AND NEW."+col+" IS NOT OLD."+col+" BEGIN "+
			"INSERT INTO "+CounterTable+" VALUES("+tbl+", "+t.keyExpr("NEW.")+", "+QuoteText(c)+", 1, "+
			"max(NEW."+col+" - OLD."+col+", 0), max(OLD."+col+" - NEW."+col+", 0)) "+
			"ON CONFLICT DO UPDATE SET pos = pos + excluded.pos, neg = neg + excluded.neg; END")
	}

	// A local write to a column with a merge function stores the merge of
	// the old and the new value, so the column never loses what was
	// merged into it before.
	for _, c := range t.Data {
		if !t.Merged[c] {
			continue
		}
		col := Quote(c)
		merged := "rdb_merge(" + tbl + ", " + QuoteText(c) + ", OLD." + col + ", NEW." + col + ")"
		out = append(out, "CREATE TEMP TRIGGER "+Quote(t.Name+"__rdb_mrg_"+c)+" AFTER UPDATE OF "+col+on+
			" WHEN NOT rdb_applying() AND "+samePK+" AND NEW."+col+" IS NOT OLD."+col+" AND "+merged+" IS NOT NEW."+col+
			" BEGIN UPDATE "+Quote(t.Name)+" SET "+col+" = "+merged+" WHERE "+t.match("", "NEW.")+"; END")
	}

	// A changed primary key is a delete of the old row and an insert of
	// the new one.
	pk := "CREATE TEMP TRIGGER " + name("pk") + " AFTER UPDATE" + on + " WHEN NOT (" + samePK + ") BEGIN " + stampOld + stampNew
	if len(counters) > 0 {
		pk += dropCounts + startCounts.String()
	}
	out = append(out, pk+" END")
	return out
}
