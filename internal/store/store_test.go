package store

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/tpyle/rdb/internal/change"
)

func TestExecAndQuery(t *testing.T) {
	n := newNode(t)
	n.exec(t, `INSERT INTO users(id, name, age) VALUES(?, ?, ?)`, "u1", "ann", 30)
	n.exec(t, `INSERT INTO users(id, name, age) VALUES(?, ?, ?)`, "u2", "bob", 40)
	got := n.query(t, `SELECT id, name, age FROM users ORDER BY id`)
	want := [][]any{{"u1", "ann", int64(30)}, {"u2", "bob", int64(40)}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v", got)
	}
	// A join, to show that plain SQL works.
	n.exec(t, `INSERT INTO posts VALUES('p1', 'u1', 'hello')`)
	got = n.query(t, `SELECT u.name, p.title FROM posts p JOIN users u ON u.id = p.author`)
	if !reflect.DeepEqual(got, [][]any{{"ann", "hello"}}) {
		t.Fatalf("join: %v", got)
	}
}

func TestQueryThatWritesRunsOnTheWriteConnection(t *testing.T) {
	n := newNode(t)
	got := n.query(t, `INSERT INTO users(id, name) VALUES('u1', 'ann') RETURNING id, name`)
	if !reflect.DeepEqual(got, [][]any{{"u1", "ann"}}) {
		t.Fatalf("got %v", got)
	}
	if n.Seq() == 0 || n.one(t, `SELECT count(*) FROM users`) != int64(1) {
		t.Fatal("the insert did not happen")
	}
}

func TestRejectedStatements(t *testing.T) {
	n := newNode(t)
	cases := map[string]error{
		"BEGIN":                          ErrTxControl,
		"  commit":                       ErrTxControl,
		"ROLLBACK":                       ErrTxControl,
		"SAVEPOINT a":                    ErrTxControl,
		"CREATE TABLE x(id)":             ErrSchemaChange,
		"DROP TABLE users":               ErrSchemaChange,
		"ALTER TABLE users ADD COLUMN x": ErrSchemaChange,
		"PRAGMA foreign_keys = OFF":      ErrNotAllowed,
		"ATTACH 'x' AS y":                ErrNotAllowed,
		"VACUUM":                         ErrNotAllowed,
	}
	for sql, want := range cases {
		if err := n.tryExec(sql); !errors.Is(err, want) {
			t.Errorf("exec %q: %v, want %v", sql, err, want)
		}
		if _, err := n.Query(ctx, sql, nil); !errors.Is(err, want) {
			t.Errorf("query %q: %v, want %v", sql, err, want)
		}
	}
}

func TestStrictTypesAndConstraintsAreEnforced(t *testing.T) {
	n := newNode(t)
	if err := n.tryExec(`INSERT INTO users(id, age) VALUES('u1', 'old')`); err == nil {
		t.Fatal("a text value in an INTEGER column was accepted")
	}
	n.exec(t, `INSERT INTO users(id, email) VALUES('u1', 'a@x')`)
	if err := n.tryExec(`INSERT INTO users(id, email) VALUES('u2', 'a@x')`); !IsConstraint(err) {
		t.Fatalf("duplicate unique value: %v", err)
	}
	if err := n.tryExec(`INSERT INTO posts VALUES('p1', 'nobody', 't')`); !IsConstraint(err) {
		t.Fatalf("missing parent: %v", err)
	}
}

func TestWriteTransaction(t *testing.T) {
	n := newNode(t)
	tx, err := n.Begin(ctx, false)
	if err != nil {
		t.Fatal(err)
	}
	before := n.Seq()
	for _, id := range []string{"u1", "u2", "u3"} {
		if _, err := tx.Exec(ctx, `INSERT INTO users(id) VALUES(?)`, named([]any{id})); err != nil {
			t.Fatal(err)
		}
	}
	rows, err := tx.Query(ctx, `SELECT count(*) FROM users`, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := drain(t, rows); got[0][0] != int64(3) {
		t.Fatalf("inside: %v", got)
	}
	if n.one(t, `SELECT count(*) FROM users`) != int64(0) {
		t.Fatal("uncommitted rows are visible outside")
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if n.Seq() != before+1 {
		t.Fatalf("a transaction must take one sequence number, took %d", n.Seq()-before)
	}
	if n.one(t, `SELECT count(DISTINCT __v) FROM users__rdb_clock`) != int64(1) {
		t.Fatal("rows of one transaction must share a sequence number")
	}
	if err := tx.Rollback(); err != nil {
		t.Fatalf("rollback after commit: %v", err)
	}
	if _, err := tx.Exec(ctx, `DELETE FROM users`, nil); !errors.Is(err, ErrTxAborted) {
		t.Fatalf("exec after commit: %v", err)
	}
}

func TestRollbackLeavesNoTrace(t *testing.T) {
	n := newNode(t)
	before := n.Seq()
	tx, _ := n.Begin(ctx, false)
	if _, err := tx.Exec(ctx, `INSERT INTO users(id) VALUES('u1')`, nil); err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if n.Seq() != before {
		t.Fatal("a rolled back transaction took a sequence number")
	}
	if n.one(t, `SELECT count(*) FROM users__rdb_clock`) != int64(0) {
		t.Fatal("clock rows survived the rollback")
	}
	n.exec(t, `INSERT INTO users(id) VALUES('u2')`)
	if n.Seq() != before+1 {
		t.Fatalf("seq = %d, want %d", n.Seq(), before+1)
	}
}

func TestSavepointsInsideTransaction(t *testing.T) {
	n := newNode(t)
	tx, _ := n.Begin(ctx, false)
	steps := []string{
		`INSERT INTO users(id) VALUES('u1')`,
		`SAVEPOINT s`,
		`INSERT INTO users(id) VALUES('u2')`,
		`ROLLBACK TO s`,
		`RELEASE s`,
	}
	for _, sql := range steps {
		if _, err := tx.Exec(ctx, sql, nil); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	if _, err := tx.Exec(ctx, `COMMIT`, nil); !errors.Is(err, ErrTxControl) {
		t.Fatalf("COMMIT as a statement: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if got := n.query(t, `SELECT id FROM users`); !reflect.DeepEqual(got, [][]any{{"u1"}}) {
		t.Fatalf("got %v", got)
	}
	n.requireConsistent(t)
}

func TestFailedStatementKeepsTransactionOpen(t *testing.T) {
	n := newNode(t)
	tx, _ := n.Begin(ctx, false)
	_, _ = tx.Exec(ctx, `INSERT INTO users(id) VALUES('u1')`, nil)
	if _, err := tx.Exec(ctx, `INSERT INTO users(id) VALUES('u1')`, nil); !IsConstraint(err) {
		t.Fatalf("duplicate key: %v", err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO users(id) VALUES('u2')`, nil); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if n.one(t, `SELECT count(*) FROM users`) != int64(2) {
		t.Fatal("want both rows")
	}
}

func TestStatementThatRollsBackEndsTransaction(t *testing.T) {
	n := newNode(t)
	tx, _ := n.Begin(ctx, false)
	_, _ = tx.Exec(ctx, `INSERT INTO users(id) VALUES('u1')`, nil)
	_, err := tx.Exec(ctx, `INSERT OR ROLLBACK INTO users(id) VALUES('u1')`, nil)
	if !errors.Is(err, ErrTxAborted) {
		t.Fatalf("got %v", err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO users(id) VALUES('u2')`, nil); !errors.Is(err, ErrTxAborted) {
		t.Fatalf("later statement: %v", err)
	}
	if err := tx.Commit(); !errors.Is(err, ErrTxAborted) {
		t.Fatalf("commit: %v", err)
	}
	// The write connection is free again.
	n.exec(t, `INSERT INTO users(id) VALUES('u3')`)
	if got := n.query(t, `SELECT id FROM users`); !reflect.DeepEqual(got, [][]any{{"u3"}}) {
		t.Fatalf("got %v", got)
	}
}

func TestReadOnlyTransaction(t *testing.T) {
	n := newNode(t)
	n.exec(t, `INSERT INTO users(id) VALUES('u1')`)
	tx, err := n.Begin(ctx, true)
	if err != nil {
		t.Fatal(err)
	}
	// Writers are not blocked, and the transaction keeps its snapshot.
	rows, _ := tx.Query(ctx, `SELECT count(*) FROM users`, nil)
	drain(t, rows)
	n.exec(t, `INSERT INTO users(id) VALUES('u2')`)
	rows, _ = tx.Query(ctx, `SELECT count(*) FROM users`, nil)
	if got := drain(t, rows); got[0][0] != int64(1) {
		t.Fatalf("snapshot moved: %v", got)
	}
	if _, err := tx.Exec(ctx, `DELETE FROM users`, nil); !IsReadOnly(err) {
		t.Fatalf("write in a read-only transaction: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
}

func TestChangeTracking(t *testing.T) {
	n := newNode(t)
	n.exec(t, `INSERT INTO users(id, name, age) VALUES('u1', 'ann', 30)`)
	clock := func() []any {
		return n.query(t, `SELECT __cl, __s, __v, name__v, age__v, name__h = __h, age__h > __h FROM users__rdb_clock WHERE id = 'u1'`)[0]
	}
	s1 := int64(n.Seq())
	if got := clock(); !reflect.DeepEqual(got, []any{int64(1), int64(1), s1, s1, s1, int64(1), int64(0)}) {
		t.Fatalf("after insert: %v", got)
	}
	n.time.advance(time.Second)
	n.exec(t, `UPDATE users SET age = 31 WHERE id = 'u1'`)
	s2 := int64(n.Seq())
	if got := clock(); !reflect.DeepEqual(got, []any{int64(1), int64(1), s2, s1, s2, int64(1), int64(1)}) {
		t.Fatalf("after update: %v", got)
	}
	// An update that changes nothing is not a change.
	n.exec(t, `UPDATE users SET age = 31 WHERE id = 'u1'`)
	if int64(n.Seq()) != s2 {
		t.Fatal("a no-op update took a sequence number")
	}
	n.exec(t, `DELETE FROM users WHERE id = 'u1'`)
	if got := clock(); got[0] != int64(2) || got[2] != int64(n.Seq()) {
		t.Fatalf("after delete: %v", got)
	}
	n.exec(t, `INSERT INTO users(id, name) VALUES('u1', 'ann again')`)
	if got := clock(); got[0] != int64(3) || got[3] != int64(n.Seq()) {
		t.Fatalf("after re-insert: %v", got)
	}
	// Replacing a row that exists deletes it and inserts it again.
	n.exec(t, `INSERT OR REPLACE INTO users(id, name) VALUES('u1', 'replaced')`)
	if got := clock(); got[0] != int64(5) {
		t.Fatalf("after replace: %v", got)
	}
	n.requireConsistent(t)
}

func TestPrimaryKeyChangeIsDeleteAndInsert(t *testing.T) {
	n := newNode(t)
	n.exec(t, `INSERT INTO users(id, name) VALUES('u1', 'ann')`)
	n.exec(t, `UPDATE users SET id = 'u9' WHERE id = 'u1'`)
	got := n.query(t, `SELECT id, __cl FROM users__rdb_clock ORDER BY id`)
	if !reflect.DeepEqual(got, [][]any{{"u1", int64(2)}, {"u9", int64(1)}}) {
		t.Fatalf("got %v", got)
	}
	n.requireConsistent(t)
}

func TestCascadesAreTracked(t *testing.T) {
	n := newNode(t)
	n.exec(t, `INSERT INTO users(id) VALUES('u1')`)
	n.exec(t, `INSERT INTO posts VALUES('p1', 'u1', 't')`)
	n.exec(t, `INSERT INTO notes VALUES('n1', 'u1', 'b')`)
	n.exec(t, `DELETE FROM users WHERE id = 'u1'`)
	seq := int64(n.Seq())
	if got := n.query(t, `SELECT __cl, __v FROM posts__rdb_clock`); !reflect.DeepEqual(got, [][]any{{int64(2), seq}}) {
		t.Fatalf("cascade delete: %v", got)
	}
	if got := n.query(t, `SELECT __cl, owner__v FROM notes__rdb_clock`); !reflect.DeepEqual(got, [][]any{{int64(1), seq}}) {
		t.Fatalf("set null: %v", got)
	}
	n.requireConsistent(t)
}

func TestReopenKeepsIdentityAndNumbering(t *testing.T) {
	dir := t.TempDir()
	n := openNode(t, Options{Dir: dir})
	n.exec(t, `INSERT INTO users(id) VALUES('u1')`)
	site, seq := n.SiteID(), n.Seq()
	if err := n.Close(); err != nil {
		t.Fatal(err)
	}
	if err := n.tryExec(`INSERT INTO users(id) VALUES('u2')`); !errors.Is(err, ErrClosed) {
		t.Fatalf("exec after close: %v", err)
	}
	m := openNode(t, Options{Dir: dir})
	if m.SiteID() != site {
		t.Fatal("site ID changed")
	}
	if m.Seq() < seq {
		t.Fatalf("seq went back from %d to %d", seq, m.Seq())
	}
	m.exec(t, `INSERT INTO users(id) VALUES('u2')`)
	if m.Seq() <= seq {
		t.Fatal("sequence number reused")
	}
	m.requireConsistent(t)
}

func TestMigrations(t *testing.T) {
	dir := t.TempDir()
	m1 := `CREATE TABLE a(id TEXT PRIMARY KEY, x TEXT) STRICT, WITHOUT ROWID; INSERT INTO a VALUES('seed', 'one');`
	n := openNode(t, Options{Dir: dir, Migrations: []string{m1}})
	if v, _ := n.SchemaVersion(); v != 1 {
		t.Fatalf("version %d", v)
	}
	// Rows written by a migration are known to change tracking.
	n.requireConsistent(t)
	n.exec(t, `UPDATE a SET x = 'two' WHERE id = 'seed'`)
	_ = n.Close()

	m2 := `ALTER TABLE a ADD COLUMN y INTEGER; CREATE TABLE b(id TEXT PRIMARY KEY, a TEXT REFERENCES a(id)) STRICT, WITHOUT ROWID; DELETE FROM a WHERE x = 'nothing';`
	n = openNode(t, Options{Dir: dir, Migrations: []string{m1, m2}})
	if v, _ := n.SchemaVersion(); v != 2 {
		t.Fatalf("version %d", v)
	}
	n.exec(t, `UPDATE a SET y = 5`)
	n.exec(t, `INSERT INTO b VALUES('b1', 'seed')`)
	if got := n.one(t, `SELECT y__v FROM a__rdb_clock`); got != int64(n.Seq()-1) {
		t.Fatalf("new column is not tracked: %v", got)
	}
	n.requireConsistent(t)
	_ = n.Close()

	if _, err := Open(ctx, Options{Dir: dir, Migrations: []string{m1}}); !errors.Is(err, ErrMigration) {
		t.Fatalf("fewer migrations: %v", err)
	}
	if _, err := Open(ctx, Options{Dir: dir, Migrations: []string{m1 + " ", m2}}); !errors.Is(err, ErrMigration) {
		t.Fatalf("edited migration: %v", err)
	}
	if _, err := Open(ctx, Options{Dir: dir, Migrations: []string{m1, m2, `CREATE TABLE broken(`}}); err == nil {
		t.Fatal("broken migration accepted")
	}
	// The failed migration left nothing behind.
	n = openNode(t, Options{Dir: dir, Migrations: []string{m1, m2}})
	if v, _ := n.SchemaVersion(); v != 2 {
		t.Fatalf("version %d", v)
	}
}

func TestSchemaRules(t *testing.T) {
	bad := map[string]string{
		"not strict":       `CREATE TABLE a(id TEXT PRIMARY KEY) WITHOUT ROWID`,
		"no key":           `CREATE TABLE a(x TEXT) STRICT`,
		"rowid key":        `CREATE TABLE a(id INTEGER PRIMARY KEY) STRICT`,
		"reserved column":  `CREATE TABLE a(id TEXT PRIMARY KEY, x__h TEXT) STRICT, WITHOUT ROWID`,
		"local parent":     `CREATE TABLE loc(id TEXT PRIMARY KEY); CREATE TABLE a(id TEXT PRIMARY KEY, l TEXT REFERENCES loc(id)) STRICT, WITHOUT ROWID`,
		"restricted local": `CREATE TABLE a(id TEXT PRIMARY KEY) STRICT, WITHOUT ROWID; CREATE TABLE loc(id TEXT PRIMARY KEY, a TEXT REFERENCES a(id))`,
	}
	for name, ddl := range bad {
		s, err := Open(ctx, Options{Dir: t.TempDir(), Migrations: []string{ddl}, Local: []string{"loc"}})
		if err == nil {
			_ = s.Close()
			t.Errorf("%s: accepted", name)
		}
	}
	// Local tables are free of the rules and are not tracked.
	n := openNode(t, Options{
		Migrations: []string{`CREATE TABLE a(id TEXT PRIMARY KEY) STRICT, WITHOUT ROWID;
			CREATE TABLE Loc(id INTEGER PRIMARY KEY, a TEXT REFERENCES a(id) ON DELETE CASCADE, note)`},
		Local: []string{"loc"},
	})
	n.exec(t, `INSERT INTO a VALUES('x')`)
	seq := n.Seq()
	n.exec(t, `INSERT INTO Loc(a, note) VALUES('x', 1.5)`)
	if n.Seq() != seq {
		t.Fatal("a write to a local table took a sequence number")
	}
}

func TestWaitChange(t *testing.T) {
	n := newNode(t)
	done := make(chan error, 1)
	go func() { done <- n.WaitChange(ctx, n.Seq()) }()
	select {
	case err := <-done:
		t.Fatalf("returned early: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	n.exec(t, `INSERT INTO users(id) VALUES('u1')`)
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("not woken by a write")
	}
	if err := n.WaitChange(ctx, 0); err != nil {
		t.Fatalf("already passed: %v", err)
	}
	go func() { done <- n.WaitChange(ctx, n.Seq()) }()
	time.Sleep(10 * time.Millisecond)
	_ = n.Close()
	if err := <-done; !errors.Is(err, ErrClosed) {
		t.Fatalf("after close: %v", err)
	}
}

// A sequence number must not be announced before readers can see its
// transaction: a reader that extracts up to Seq would skip it for good.
func TestSeqIsVisibleToReaders(t *testing.T) {
	n := newNode(t)
	stop := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		defer close(done)
		var cursor uint64
		seen := 0
		for {
			select {
			case <-stop:
				// One last pass picks up the rest.
				ex, err := n.Extract(ctx, cursor, cursor, 1000, Filter{})
				if err != nil {
					done <- err
					return
				}
				seen += len(ex.Batch.Rows)
				if seen != 400 {
					done <- fmt.Errorf("extracted %d rows, want 400", seen)
				}
				return
			default:
			}
			ex, err := n.Extract(ctx, cursor, cursor, 1000, Filter{})
			if err != nil {
				done <- err
				return
			}
			seen += len(ex.Batch.Rows)
			cursor = ex.Upto
		}
	}()
	for i := 0; i < 400; i++ {
		n.exec(t, `INSERT INTO users(id) VALUES(?)`, fmt.Sprintf("u%d", i))
	}
	close(stop)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestRecoveryState(t *testing.T) {
	dir := t.TempDir()
	other := change.SiteID{7}
	open := func() *Store {
		t.Helper()
		s, err := Open(ctx, Options{Dir: dir, Migrations: []string{testSchema}})
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	write := func(s *Store, id string) {
		t.Helper()
		if _, err := s.Exec(ctx, `INSERT INTO users(id) VALUES(?)`, named([]any{id})); err != nil {
			t.Fatal(err)
		}
	}
	// snapshot copies the directory while the store is open, which is
	// what a failure leaves behind.
	snapshot := func() map[string][]byte {
		t.Helper()
		files := map[string][]byte{}
		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range entries {
			data, err := os.ReadFile(filepath.Join(dir, e.Name()))
			if err != nil {
				t.Fatal(err)
			}
			files[e.Name()] = data
		}
		return files
	}
	restore := func(files map[string][]byte) {
		t.Helper()
		if err := os.RemoveAll(dir); err != nil {
			t.Fatal(err)
		}
		if err := os.Mkdir(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		for name, data := range files {
			if err := os.WriteFile(filepath.Join(dir, name), data, 0o600); err != nil {
				t.Fatal(err)
			}
		}
	}

	// A new store and a properly closed one have lost nothing.
	s := open()
	if _, ok := s.Recovering(other); ok {
		t.Fatal("a new store is recovering")
	}
	write(s, "u1")
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s = open()
	if _, ok := s.Recovering(other); ok {
		t.Fatal("a properly closed store is recovering")
	}
	write(s, "u2")
	kept := s.Clock().Now()
	failed := snapshot()
	write(s, "u3")
	_ = s.Close()

	// After a failure the store knows up to when its own writes survive.
	restore(failed)
	s = open()
	limit, ok := s.Recovering(other)
	if !ok || limit == 0 || limit >= uint64(kept) {
		t.Fatalf("after a failure: limit %d (ok %v), want below %d", limit, ok, kept)
	}
	if err := s.MarkRecovered(ctx, other); err != nil {
		t.Fatal(err)
	}
	if _, ok := s.Recovering(other); ok {
		t.Fatal("still recovering from a node that was read to the end")
	}
	if _, ok := s.Recovering(change.SiteID{8}); !ok {
		t.Fatal("recovery ended for a node that was not read")
	}
	// The state survives a proper restart.
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s = open()
	if _, ok := s.Recovering(other); ok {
		t.Fatal("the recovered node was forgotten")
	}
	if got, ok := s.Recovering(change.SiteID{8}); !ok || got != limit {
		t.Fatalf("after a proper restart: limit %d (ok %v), want %d", got, ok, limit)
	}
	write(s, "u4")
	failed = snapshot()
	_ = s.Close()

	// Another failure starts recovery afresh, from the later write.
	restore(failed)
	s = open()
	defer func() { _ = s.Close() }()
	again, ok := s.Recovering(other)
	if !ok || again <= limit {
		t.Fatalf("after a second failure: limit %d (ok %v), want above %d", again, ok, limit)
	}
}

func TestFilterSendsBackLostWrites(t *testing.T) {
	a, b := newNode(t), newNode(t)
	a.exec(t, `INSERT INTO users(id, name) VALUES('u1', 'one')`)
	early := uint64(a.Clock().Now())
	a.exec(t, `INSERT INTO users(id, name) VALUES('u2', 'two')`)
	syncAll(t, a, b)

	count := func(f Filter) int {
		t.Helper()
		ex, err := b.Extract(ctx, 0, 0, 100, f)
		if err != nil {
			t.Fatal(err)
		}
		return len(ex.Batch.Rows)
	}
	// Normally a node's own writes are not sent back to it.
	if n := count(Filter{Peer: a.SiteID()}); n != 0 {
		t.Fatalf("%d rows sent back", n)
	}
	// A node that holds its writes only up to a point gets the rest.
	if n := count(Filter{Peer: a.SiteID(), Marks: map[change.SiteID]uint64{a.SiteID(): early}}); n != 1 {
		t.Fatalf("%d rows sent back, want the one written later", n)
	}
	if n := count(Filter{Peer: a.SiteID(), Marks: map[change.SiteID]uint64{a.SiteID(): 0}}); n != 2 {
		t.Fatalf("%d rows sent back, want both", n)
	}
}
