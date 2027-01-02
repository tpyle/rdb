package store

import (
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/tpyle/rdb/internal/schema"
)

// smallLog makes a node write its change list to the log tables after
// every few entries and keep few of them in memory, so that readers are
// served from the tables.
func smallLog(n *node, flushAt, keep int) *node {
	n.flushAt, n.keepFlushed = flushAt, keep
	return n
}

// flush writes the change list of a node to its log tables.
func (n *node) flush(t testing.TB) {
	t.Helper()
	if err := n.lock(ctx); err != nil {
		t.Fatal(err)
	}
	err := n.flushLog(ctx)
	n.unlock(n.Seq())
	if err != nil {
		t.Fatal(err)
	}
}

// requireLogComplete checks that the log tables list the last change of
// every row that changed.
func requireLogComplete(t testing.TB, n *node) {
	t.Helper()
	n.flush(t)
	for _, tb := range n.order {
		missing := n.one(t, "SELECT count(*) FROM "+schema.Quote(tb.Clock())+" k WHERE k.__v > 0 AND NOT EXISTS (SELECT 1 FROM "+
			schema.Quote(tb.Log())+" WHERE "+tb.matchLog("k.")+" AND v = k.__v)")
		if missing != int64(0) {
			t.Fatalf("table %s: %v rows are missing from the change log", tb.Name, missing)
		}
	}
}

func TestRecentEntries(t *testing.T) {
	s := &Store{}
	tb := &table{}
	add := func(v uint64, n int) {
		for i := 0; i < n; i++ {
			s.tail = append(s.tail, touch{v: v, t: tb, pk: []any{fmt.Sprint(v, "-", i)}})
		}
	}
	s.tailFrom = 10
	add(11, 1)
	add(12, 3)
	add(14, 1)
	add(15, 2)
	add(16, 1) // committed, not announced yet
	s.seq.Store(15)

	vs := func(es []touch) []uint64 {
		out := []uint64{}
		for _, e := range es {
			out = append(out, e.v)
		}
		return out
	}
	cases := []struct {
		since uint64
		limit int
		ok    bool
		cut   uint64
		want  []uint64
	}{
		{since: 9, limit: 10, ok: false},
		{since: 10, limit: 10, ok: true, cut: 15, want: []uint64{11, 12, 12, 12, 14, 15, 15}},
		{since: 10, limit: 7, ok: true, cut: 15, want: []uint64{11, 12, 12, 12, 14, 15, 15}},
		{since: 10, limit: 6, ok: true, cut: 14, want: []uint64{11, 12, 12, 12, 14}},
		{since: 10, limit: 2, ok: true, cut: 11, want: []uint64{11}},
		{since: 10, limit: 1, ok: true, cut: 11, want: []uint64{11}},
		{since: 11, limit: 1, ok: true, cut: 12, want: []uint64{12, 12, 12}},
		{since: 11, limit: 3, ok: true, cut: 13, want: []uint64{12, 12, 12}},
		{since: 12, limit: 1, ok: true, cut: 14, want: []uint64{14}},
		{since: 14, limit: 1, ok: true, cut: 15, want: []uint64{15, 15}},
		{since: 15, limit: 5, ok: true, cut: 15, want: []uint64{}},
	}
	for _, c := range cases {
		hi, from, cut, entries, ok := s.recent(c.since, c.limit)
		if hi != 15 || from != 10 || ok != c.ok {
			t.Fatalf("since %d limit %d: hi %d from %d ok %v", c.since, c.limit, hi, from, ok)
		}
		if !ok {
			continue
		}
		if cut != c.cut || !reflect.DeepEqual(vs(entries), c.want) {
			t.Fatalf("since %d limit %d: cut %d entries %v, want %d %v", c.since, c.limit, cut, vs(entries), c.cut, c.want)
		}
	}
}

func TestReadersAreServedFromLogTables(t *testing.T) {
	a, b, c := smallLog(newNode(t), 3, 2), newNode(t), newNode(t)
	for i := 0; i < 40; i++ {
		a.exec(t, `INSERT INTO users(id, name) VALUES(?, 'n')`, fmt.Sprintf("u%02d", i))
		if i%3 == 0 {
			a.exec(t, `UPDATE users SET name = ? WHERE id = 'u00'`, fmt.Sprint(i))
		}
		if i%7 == 0 {
			a.exec(t, `DELETE FROM users WHERE id = ?`, fmt.Sprintf("u%02d", i/2+1))
		}
		if i == 20 {
			// b is level here and reads the rest from memory or the
			// tables, whichever holds it.
			pull(t, b, a, 4)
		}
	}
	if _, _, _, _, ok := a.recent(0, 10); ok {
		t.Fatal("the test expects a to have dropped its first entries from memory")
	}
	pull(t, b, a, 4)
	pull(t, c, a, 1000)
	requireSame(t, a, b, c)
	requireLogComplete(t, a)
	requireLogComplete(t, b)
}

func TestLargeTransactionFromLogTables(t *testing.T) {
	a, b := smallLog(newNode(t), 5, 0), newNode(t)
	tx, _ := a.Begin(ctx, false)
	for i := 0; i < 50; i++ {
		if _, err := tx.Exec(ctx, `INSERT INTO users(id) VALUES(?)`, named([]any{fmt.Sprintf("u%02d", i)})); err != nil {
			t.Fatal(err)
		}
	}
	_ = tx.Commit()
	a.exec(t, `INSERT INTO users(id) VALUES('last')`)
	a.flush(t)
	ex, err := a.Extract(ctx, 0, 0, 10, Filter{})
	if err != nil {
		t.Fatal(err)
	}
	if len(ex.Batch.Rows) != 50 || ex.Head {
		t.Fatalf("got %d rows, head %v; want the whole transaction and more to come", len(ex.Batch.Rows), ex.Head)
	}
	pull(t, b, a, 10)
	requireSame(t, a, b)
}

func TestRolledBackChangesAreNotListed(t *testing.T) {
	a, b := newNode(t), newNode(t)
	tx, _ := a.Begin(ctx, false)
	if _, err := tx.Exec(ctx, `INSERT INTO users(id) VALUES('gone')`, nil); err != nil {
		t.Fatal(err)
	}
	_ = tx.Rollback()
	if err := a.tryExec(`INSERT INTO posts VALUES('p', 'nobody', 't')`); err == nil {
		t.Fatal("the insert should fail")
	}
	a.exec(t, `INSERT INTO users(id) VALUES('kept')`)
	if len(a.tail) != 1 {
		t.Fatalf("%d entries listed, want 1", len(a.tail))
	}
	pull(t, b, a, 10)
	requireSame(t, a, b)
}

func TestCompactLog(t *testing.T) {
	a, b := smallLog(newNode(t), 1, 0), newNode(t)
	for i := 0; i < 5; i++ {
		a.exec(t, `INSERT INTO users(id) VALUES(?)`, fmt.Sprintf("u%d", i))
	}
	for i := 0; i < 30; i++ {
		a.exec(t, `UPDATE users SET name = ? WHERE id = ?`, fmt.Sprint(i), fmt.Sprintf("u%d", i%5))
	}
	a.exec(t, `DELETE FROM users WHERE id = 'u4'`)
	a.flush(t)
	if got := a.one(t, `SELECT count(*) FROM users__rdb_log`); got != int64(36) {
		t.Fatalf("%v entries before compaction, want 36", got)
	}
	n, err := a.CompactLog(ctx)
	if err != nil || n != 31 {
		t.Fatalf("removed %d, %v; want 31", n, err)
	}
	if n, err := a.CompactLog(ctx); err != nil || n != 0 {
		t.Fatalf("second run removed %d, %v", n, err)
	}
	requireLogComplete(t, a)
	pull(t, b, a, 3)
	requireSame(t, a, b)
}

// A store that was not closed has lost the entries that were only in
// memory; they come back from the clock tables.
func TestChangeLogAfterUncleanStop(t *testing.T) {
	dir := t.TempDir()
	a := openNode(t, Options{Dir: dir})
	for i := 0; i < 10; i++ {
		a.exec(t, `INSERT INTO users(id) VALUES(?)`, fmt.Sprintf("u%d", i))
	}
	a.flush(t)
	for i := 10; i < 20; i++ {
		a.exec(t, `INSERT INTO users(id) VALUES(?)`, fmt.Sprintf("u%d", i))
	}
	a.exec(t, `UPDATE users SET name = 'x' WHERE id = 'u3'`)

	copyTo := t.TempDir()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		data, err := os.ReadFile(filepath.Join(dir, e.Name()))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(copyTo, e.Name()), data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	crashed := openNode(t, Options{Dir: copyTo})
	requireLogComplete(t, crashed)
	b := newNode(t)
	pull(t, b, crashed, 7)
	if got := b.one(t, `SELECT count(*) FROM users`); got != int64(20) {
		t.Fatalf("b got %v rows, want 20", got)
	}
	if got := b.one(t, `SELECT name FROM users WHERE id = 'u3'`); got != "x" {
		t.Fatalf("b got name %v", got)
	}
}

func TestChangeLogSurvivesRestart(t *testing.T) {
	dir := t.TempDir()
	a := openNode(t, Options{Dir: dir})
	for i := 0; i < 10; i++ {
		a.exec(t, `INSERT INTO users(id) VALUES(?)`, fmt.Sprintf("u%d", i))
	}
	want := a.dump(t)
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	a = openNode(t, Options{Dir: dir})
	a.exec(t, `INSERT INTO users(id) VALUES('after')`)
	b := newNode(t)
	pull(t, b, a, 4)
	requireSame(t, a, b)
	if a.dump(t) == want {
		t.Fatal("the row written after the restart is missing")
	}
}

// Readers must see every change while writers keep adding to the list in
// memory and moving it to the log tables.
func TestReadingWhileWritingAndFlushing(t *testing.T) {
	a, b := smallLog(newNode(t), 4, 3), newNode(t)
	const writers, each = 4, 600
	done := make(chan error, writers)
	for w := 0; w < writers; w++ {
		go func() {
			for i := 0; i < each; i++ {
				id := fmt.Sprintf("w%d-%d", w, i)
				if err := a.tryExec(`INSERT INTO users(id, name) VALUES(?, 'n')`, id); err != nil {
					done <- err
					return
				}
				if i%5 == 0 {
					if err := a.tryExec(`UPDATE users SET name = 'm' WHERE id = ?`, id); err != nil {
						done <- err
						return
					}
				}
			}
			done <- nil
		}()
	}
	for running := writers; running > 0; {
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
			running--
		default:
			pull(t, b, a, 7)
		}
	}
	pull(t, b, a, 7)
	requireSame(t, a, b)
	if got := b.one(t, `SELECT count(*) FROM users`); got != int64(writers*each) {
		t.Fatalf("b holds %v rows, want %d", got, writers*each)
	}
	requireLogComplete(t, a)
}
