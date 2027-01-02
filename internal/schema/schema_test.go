package schema

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	_ "modernc.org/sqlite"
)

// db adapts database/sql to Querier.
type db struct{ *sql.DB }

func (d db) Query(ctx context.Context, query string, args ...any) ([][]any, error) {
	rows, err := d.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	cols, _ := rows.Columns()
	var out [][]any
	for rows.Next() {
		vals := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return nil, err
		}
		out = append(out, vals)
	}
	return out, rows.Err()
}

func (d db) Exec(ctx context.Context, query string, args ...any) error {
	_, err := d.ExecContext(ctx, query, args...)
	return err
}

var ctx = context.Background()

func open(t *testing.T, ddl string) db {
	t.Helper()
	conn, err := sql.Open("sqlite", filepath.Join(t.TempDir(), "t.db"))
	if err != nil {
		t.Fatal(err)
	}
	conn.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = conn.Close() })
	if _, err := conn.Exec(ddl); err != nil {
		t.Fatal(err)
	}
	return db{conn}
}

func load(t *testing.T, d db) map[string]*Table {
	t.Helper()
	tables, err := Load(ctx, d)
	if err != nil {
		t.Fatal(err)
	}
	ResolveParents(tables)
	out := map[string]*Table{}
	for _, tb := range tables {
		out[tb.Name] = tb
	}
	return out
}

func TestLoad(t *testing.T) {
	d := open(t, `
		CREATE TABLE users(id TEXT PRIMARY KEY, name TEXT NOT NULL DEFAULT 'x', email TEXT UNIQUE, age INTEGER) STRICT, WITHOUT ROWID;
		CREATE UNIQUE INDEX users_name ON users(name, age);
		CREATE INDEX users_age ON users(age);
		CREATE UNIQUE INDEX users_partial ON users(age) WHERE age > 3;
		CREATE TABLE posts(
			tenant TEXT NOT NULL, id BLOB NOT NULL, author TEXT REFERENCES Users ON DELETE SET NULL, title TEXT,
			PRIMARY KEY(tenant, id),
			FOREIGN KEY(tenant, title) REFERENCES pairs(a, b) ON DELETE CASCADE) STRICT;
		CREATE TABLE pairs(a TEXT NOT NULL, b TEXT NOT NULL, PRIMARY KEY(a, b)) STRICT;
		CREATE TABLE loose(id INTEGER PRIMARY KEY, v);
		CREATE TABLE rdb_conflicts(id INTEGER PRIMARY KEY);
		CREATE TABLE users__rdb_clock(id TEXT PRIMARY KEY);
		CREATE VIEW names AS SELECT name FROM users;`)
	tables := load(t, d)
	if len(tables) != 4 {
		t.Fatalf("loaded %d tables: %v", len(tables), tables)
	}

	u := tables["users"]
	if !u.Strict || !u.WithoutRowid || !reflect.DeepEqual(u.PK, []string{"id"}) || !reflect.DeepEqual(u.Data, []string{"name", "email", "age"}) {
		t.Fatalf("users: %+v", u)
	}
	if c := u.Column("name"); c == nil || c.Type != "TEXT" || !c.NotNull || c.Default != "'x'" || c.PK != 0 {
		t.Fatalf("users.name: %+v", c)
	}
	if c := u.Column("id"); c == nil || c.PK != 1 {
		t.Fatalf("users.id: %+v", c)
	}
	if u.Column("nope") != nil {
		t.Fatal("found a column that does not exist")
	}
	if u.Clock() != "users__rdb_clock" {
		t.Fatalf("clock name %q", u.Clock())
	}
	var uniques []string
	for _, x := range u.Uniques {
		uniques = append(uniques, strings.Join(x.Cols, ","))
	}
	// The primary key is not listed, a plain index is not unique, and a
	// partial index does not cover all rows.
	want := map[string]bool{"email": true, "name,age": true}
	if len(uniques) != len(want) {
		t.Fatalf("uniques: %v", uniques)
	}
	for _, x := range uniques {
		if !want[x] {
			t.Fatalf("uniques: %v", uniques)
		}
	}

	p := tables["posts"]
	if p.WithoutRowid || !reflect.DeepEqual(p.PK, []string{"tenant", "id"}) || len(p.FKs) != 2 {
		t.Fatalf("posts: %+v", p)
	}
	byParent := map[string]ForeignKey{}
	for _, fk := range p.FKs {
		byParent[fk.Parent] = fk
	}
	// The parent's name is spelled as declared and its key filled in.
	if fk := byParent["users"]; !reflect.DeepEqual(fk.Cols, []string{"author"}) || !reflect.DeepEqual(fk.ParentCols, []string{"id"}) || fk.OnDelete != "SET NULL" {
		t.Fatalf("posts -> users: %+v", fk)
	}
	if fk := byParent["pairs"]; !reflect.DeepEqual(fk.Cols, []string{"tenant", "title"}) || !reflect.DeepEqual(fk.ParentCols, []string{"a", "b"}) || fk.OnDelete != "CASCADE" {
		t.Fatalf("posts -> pairs: %+v", fk)
	}
	if l := tables["loose"]; l.Strict || l.WithoutRowid {
		t.Fatalf("loose: %+v", l)
	}
}

func TestValidate(t *testing.T) {
	cases := []struct {
		ddl      string
		counters []string
		want     string // empty: valid
	}{
		{`CREATE TABLE t(id TEXT PRIMARY KEY, v TEXT) STRICT, WITHOUT ROWID`, nil, ""},
		{`CREATE TABLE t(id TEXT NOT NULL PRIMARY KEY, v TEXT) STRICT`, nil, ""},
		{`CREATE TABLE t(a TEXT NOT NULL, b INTEGER NOT NULL, PRIMARY KEY(a, b)) STRICT`, nil, ""},
		{`CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT) STRICT, WITHOUT ROWID`, nil, ""},
		{`CREATE TABLE t(id TEXT PRIMARY KEY, n INTEGER NOT NULL DEFAULT 0) STRICT, WITHOUT ROWID`, []string{"n"}, ""},
		{`CREATE TABLE t(id TEXT PRIMARY KEY, v TEXT) WITHOUT ROWID`, nil, "STRICT"},
		{`CREATE TABLE t(v TEXT) STRICT`, nil, "primary key"},
		{`CREATE TABLE t(id TEXT PRIMARY KEY, v TEXT) STRICT`, nil, ""},
		{`CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT) STRICT`, nil, "automatic values"},
		{`CREATE TABLE t(id TEXT PRIMARY KEY, __x TEXT) STRICT, WITHOUT ROWID`, nil, "reserved"},
		{`CREATE TABLE t(id TEXT PRIMARY KEY, a__h TEXT) STRICT, WITHOUT ROWID`, nil, "reserved"},
		{`CREATE TABLE t(id TEXT PRIMARY KEY, a__s TEXT) STRICT, WITHOUT ROWID`, nil, "reserved"},
		{`CREATE TABLE t(id TEXT PRIMARY KEY, a__v TEXT) STRICT, WITHOUT ROWID`, nil, "reserved"},
		{`CREATE TABLE t(id TEXT PRIMARY KEY, n INTEGER NOT NULL) STRICT, WITHOUT ROWID`, []string{"m"}, "does not exist"},
		{`CREATE TABLE t(id INTEGER PRIMARY KEY, n INTEGER NOT NULL) STRICT, WITHOUT ROWID`, []string{"id"}, "primary key"},
		{`CREATE TABLE t(id TEXT PRIMARY KEY, n TEXT NOT NULL) STRICT, WITHOUT ROWID`, []string{"n"}, "INTEGER"},
		{`CREATE TABLE t(id TEXT PRIMARY KEY, n INTEGER) STRICT, WITHOUT ROWID`, []string{"n"}, "NOT NULL"},
	}
	for _, c := range cases {
		tb := load(t, open(t, c.ddl))["t"]
		tb.Counters = map[string]bool{}
		for _, name := range c.counters {
			tb.Counters[name] = true
		}
		err := Validate(tb)
		switch {
		case c.want == "" && err != nil:
			t.Errorf("%s: %v", c.ddl, err)
		case c.want != "" && (err == nil || !strings.Contains(err.Error(), c.want) || !strings.Contains(err.Error(), "table t")):
			t.Errorf("%s: got %v, want an error about %q", c.ddl, err, c.want)
		}
	}
}

func TestQuoting(t *testing.T) {
	if got := Quote(`we"ird`); got != `"we""ird"` {
		t.Errorf("Quote: %s", got)
	}
	if got := QuoteText(`it's`); got != `'it''s'` {
		t.Errorf("QuoteText: %s", got)
	}
	for name, want := range map[string]bool{
		"users": false, "rdb": false, "my_rdb": false,
		"rdb_conflicts": true, "users__rdb_clock": true, "__rdb_meta": true, "sqlite_sequence": true,
	} {
		if Reserved(name) != want {
			t.Errorf("Reserved(%q) = %v", name, !want)
		}
	}
}

func columns(t *testing.T, d db, table string) []string {
	t.Helper()
	rows, err := d.Query(ctx, `SELECT name FROM pragma_table_info(?)`, table)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, r := range rows {
		out = append(out, text(r[0]))
	}
	return out
}

func TestEnsureClockAndBackfill(t *testing.T) {
	d := open(t, `CREATE TABLE "odd name"(a TEXT NOT NULL, b INTEGER NOT NULL, "the value" TEXT, PRIMARY KEY(a, b)) STRICT;
		INSERT INTO "odd name" VALUES('x', 1, 'one'), ('y', 2, 'two')`)
	tb := load(t, d)["odd name"]
	created, err := EnsureClock(ctx, d, tb)
	if err != nil || !created {
		t.Fatalf("create: %v, %v", created, err)
	}
	want := []string{"a", "b", "__cl", "__h", "__s", "__v", "the value__h", "the value__s", "the value__v"}
	if got := columns(t, d, tb.Clock()); !reflect.DeepEqual(got, want) {
		t.Fatalf("clock columns: %v", got)
	}
	// Doing it again changes nothing.
	if created, err := EnsureClock(ctx, d, tb); err != nil || created {
		t.Fatalf("second call: %v, %v", created, err)
	}

	if err := Backfill(ctx, d, tb); err != nil {
		t.Fatal(err)
	}
	rows, err := d.Query(ctx, `SELECT a, b, __cl, __h, __s, __v, "the value__h" FROM "odd name__rdb_clock" ORDER BY a`)
	if err != nil {
		t.Fatal(err)
	}
	if got := fmt.Sprint(rows); got != "[[x 1 1 0 0 0 0] [y 2 1 0 0 0 0]]" {
		t.Fatalf("backfilled: %s", got)
	}

	// A new column gets its clock columns; rows that went away without
	// tracking lose their clock row, deleted rows keep theirs.
	if err := d.Exec(ctx, `ALTER TABLE "odd name" ADD COLUMN extra INTEGER;
		DELETE FROM "odd name" WHERE a = 'x';
		INSERT INTO "odd name__rdb_clock"(a, b, __cl, __h, __s, __v) VALUES('gone', 9, 2, 5, 1, 7);
		INSERT INTO "odd name" VALUES('z', 3, 'three', 1)`); err != nil {
		t.Fatal(err)
	}
	tb = load(t, d)["odd name"]
	if created, err := EnsureClock(ctx, d, tb); err != nil || created {
		t.Fatalf("extend: %v, %v", created, err)
	}
	if got := columns(t, d, tb.Clock()); !reflect.DeepEqual(got, append(want, "extra__h", "extra__s", "extra__v")) {
		t.Fatalf("clock columns after ALTER: %v", got)
	}
	if err := Backfill(ctx, d, tb); err != nil {
		t.Fatal(err)
	}
	rows, _ = d.Query(ctx, `SELECT a, __cl, extra__h FROM "odd name__rdb_clock" ORDER BY a`)
	if got := fmt.Sprint(rows); got != "[[gone 2 0] [y 1 0] [z 1 0]]" {
		t.Fatalf("after second backfill: %s", got)
	}
}

func TestTriggersAreValidSQL(t *testing.T) {
	d := open(t, `
		CREATE TABLE users(id TEXT PRIMARY KEY, name TEXT, visits INTEGER NOT NULL DEFAULT 0, best INTEGER) STRICT, WITHOUT ROWID;
		CREATE TABLE pairs(a TEXT NOT NULL, b BLOB NOT NULL, "v v" REAL, PRIMARY KEY(a, b)) STRICT;
		CREATE TABLE keysonly(a TEXT NOT NULL, b TEXT NOT NULL, PRIMARY KEY(a, b)) STRICT;`)
	if err := d.Exec(ctx, CounterDDL); err != nil {
		t.Fatal(err)
	}
	tables := load(t, d)
	tables["users"].Counters = map[string]bool{"visits": true}
	tables["users"].Merged = map[string]bool{"best": true}
	for name, tb := range tables {
		if _, err := EnsureClock(ctx, d, tb); err != nil {
			t.Fatal(err)
		}
		stmts := Triggers(tb, 0)
		if len(stmts) < 3 {
			t.Fatalf("%s: only %d triggers", name, len(stmts))
		}
		for _, stmt := range stmts {
			if !strings.HasPrefix(stmt, "CREATE TEMP TRIGGER") {
				t.Errorf("%s: not a temporary trigger: %.60s", name, stmt)
			}
			if err := d.Exec(ctx, stmt); err != nil {
				t.Errorf("%s: %v\n%s", name, err, stmt)
			}
		}
	}
	all := strings.Join(Triggers(tables["users"], 0), "\n")
	for _, want := range []string{"rdb_hlc()", "rdb_seq()", "rdb_applying()", "rdb_floor()", "rdb_merge(", "__rdb_counter"} {
		if !strings.Contains(all, want) {
			t.Errorf("the users triggers do not use %s", want)
		}
	}
	if strings.Contains(strings.Join(Triggers(tables["pairs"], 0), "\n"), "rdb_merge(") {
		t.Error("a table without merged columns calls rdb_merge")
	}
}

// failing is a Querier whose calls fail after a number of them.
type failing struct {
	db
	left int
}

var errBoom = errors.New("boom")

func (f *failing) Query(ctx context.Context, query string, args ...any) ([][]any, error) {
	if f.left--; f.left < 0 {
		return nil, errBoom
	}
	return f.db.Query(ctx, query, args...)
}

func (f *failing) Exec(ctx context.Context, query string, args ...any) error {
	if f.left--; f.left < 0 {
		return errBoom
	}
	return f.db.Exec(ctx, query, args...)
}

func TestErrorsArePassedOn(t *testing.T) {
	d := open(t, `CREATE TABLE t(id TEXT PRIMARY KEY, v TEXT UNIQUE, p TEXT REFERENCES t(id)) STRICT, WITHOUT ROWID`)
	tb := load(t, d)["t"]
	// Whichever call fails, the error comes back.
	for n := 0; ; n++ {
		f := &failing{db: d, left: n}
		_, err := Load(ctx, f)
		if err == nil {
			if n == 0 {
				t.Fatal("Load made no calls")
			}
			break
		}
		if !errors.Is(err, errBoom) {
			t.Fatalf("Load after %d calls: %v", n, err)
		}
	}
	for n := 0; n < 2; n++ {
		if _, err := EnsureClock(ctx, &failing{db: d, left: n}, tb); !errors.Is(err, errBoom) {
			t.Fatalf("EnsureClock after %d calls: %v", n, err)
		}
	}
	if _, err := EnsureClock(ctx, d, tb); err != nil {
		t.Fatal(err)
	}
	for n := 0; n < 2; n++ {
		if err := Backfill(ctx, &failing{db: d, left: n}, tb); !errors.Is(err, errBoom) {
			t.Fatalf("Backfill after %d calls: %v", n, err)
		}
	}
}
