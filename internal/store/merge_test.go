package store

import (
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/tpyle/rdb/internal/change"
)

func TestChangesFlowBetweenNodes(t *testing.T) {
	a, b := newNode(t), newNode(t)
	a.exec(t, `INSERT INTO users(id, name, age) VALUES('u1', 'ann', 30)`)
	a.exec(t, `INSERT INTO posts VALUES('p1', 'u1', 'hello')`)
	b.exec(t, `INSERT INTO users(id, name) VALUES('u2', 'bob')`)
	syncAll(t, a, b)
	requireSame(t, a, b)
	if a.one(t, `SELECT count(*) FROM users`) != int64(2) {
		t.Fatal("want both users on both nodes")
	}
	a.exec(t, `UPDATE users SET age = 31 WHERE id = 'u1'`)
	b.exec(t, `DELETE FROM users WHERE id = 'u2'`)
	syncAll(t, a, b)
	requireSame(t, a, b)
	if got := b.query(t, `SELECT id, age FROM users`); !reflect.DeepEqual(got, [][]any{{"u1", int64(31)}}) {
		t.Fatalf("got %v", got)
	}
	if len(a.kinds())+len(b.kinds()) != 0 {
		t.Fatalf("unexpected conflicts: %v %v", a.kinds(), b.kinds())
	}
}

func TestConcurrentEditsOfDifferentColumnsBothSurvive(t *testing.T) {
	a, b := newNode(t), newNode(t)
	a.exec(t, `INSERT INTO users(id, name, age) VALUES('u1', 'ann', 30)`)
	syncAll(t, a, b)
	a.exec(t, `UPDATE users SET name = 'anna' WHERE id = 'u1'`)
	b.exec(t, `UPDATE users SET age = 31 WHERE id = 'u1'`)
	syncAll(t, a, b)
	requireSame(t, a, b)
	if got := a.query(t, `SELECT name, age FROM users`); !reflect.DeepEqual(got, [][]any{{"anna", int64(31)}}) {
		t.Fatalf("got %v", got)
	}
}

func TestLaterWriteToSameColumnWins(t *testing.T) {
	a, b := newNode(t), newNode(t)
	a.exec(t, `INSERT INTO users(id, name) VALUES('u1', 'ann')`)
	syncAll(t, a, b)
	b.time.advance(time.Second)
	b.exec(t, `UPDATE users SET name = 'from b' WHERE id = 'u1'`)
	a.time.advance(2 * time.Second)
	a.exec(t, `UPDATE users SET name = 'from a' WHERE id = 'u1'`)
	syncAll(t, a, b)
	requireSame(t, a, b)
	if got := b.one(t, `SELECT name FROM users`); got != "from a" {
		t.Fatalf("got %v", got)
	}
}

func TestSameTimestampIsDecidedBySite(t *testing.T) {
	a, b := newNode(t), newNode(t)
	a.exec(t, `INSERT INTO users(id, name) VALUES('u1', 'ann')`)
	syncAll(t, a, b)
	a.time.advance(time.Second)
	b.time.advance(time.Second)
	a.exec(t, `UPDATE users SET name = 'from a' WHERE id = 'u1'`)
	b.exec(t, `UPDATE users SET name = 'from b' WHERE id = 'u1'`)
	syncAll(t, a, b)
	requireSame(t, a, b)
	want := "from a"
	if (change.Stamp{Site: b.SiteID()}).Compare(change.Stamp{Site: a.SiteID()}) > 0 {
		want = "from b"
	}
	if got := a.one(t, `SELECT name FROM users`); got != want {
		t.Fatalf("got %v, want %v", got, want)
	}
}

func TestDeleteBeatsConcurrentUpdate(t *testing.T) {
	a, b := newNode(t), newNode(t)
	a.exec(t, `INSERT INTO users(id, name) VALUES('u1', 'ann')`)
	syncAll(t, a, b)
	a.exec(t, `DELETE FROM users WHERE id = 'u1'`)
	b.time.advance(20 * time.Second)
	b.exec(t, `UPDATE users SET name = 'later' WHERE id = 'u1'`)
	syncAll(t, a, b)
	requireSame(t, a, b)
	if a.one(t, `SELECT count(*) FROM users`) != int64(0) {
		t.Fatal("the row came back")
	}
}

func TestReinsertAfterDelete(t *testing.T) {
	a, b := newNode(t), newNode(t)
	a.exec(t, `INSERT INTO users(id, name, age) VALUES('u1', 'ann', 30)`)
	syncAll(t, a, b)
	a.exec(t, `DELETE FROM users WHERE id = 'u1'`)
	a.exec(t, `INSERT INTO users(id, name) VALUES('u1', 'new ann')`)
	// b still edits the old incarnation.
	b.time.advance(20 * time.Second)
	b.exec(t, `UPDATE users SET age = 99 WHERE id = 'u1'`)
	syncAll(t, a, b)
	requireSame(t, a, b)
	if got := b.query(t, `SELECT name, age FROM users`); !reflect.DeepEqual(got, [][]any{{"new ann", nil}}) {
		t.Fatalf("got %v", got)
	}
}

func TestConcurrentInsertOfSameKeyMergesByColumn(t *testing.T) {
	a, b := newNode(t), newNode(t)
	a.exec(t, `INSERT INTO users(id, name) VALUES('u1', 'from a')`)
	b.time.advance(time.Second)
	b.exec(t, `INSERT INTO users(id, name, age) VALUES('u1', 'from b', 7)`)
	syncAll(t, a, b)
	requireSame(t, a, b)
	if got := a.query(t, `SELECT name, age FROM users`); !reflect.DeepEqual(got, [][]any{{"from b", int64(7)}}) {
		t.Fatalf("got %v", got)
	}
}

func TestApplyIsIdempotentAndOrderFree(t *testing.T) {
	a := newNode(t)
	a.exec(t, `INSERT INTO users(id, name) VALUES('u1', 'ann')`)
	first, err := a.Extract(ctx, 0, 0, 100, Filter{})
	if err != nil {
		t.Fatal(err)
	}
	a.time.advance(time.Second)
	a.exec(t, `UPDATE users SET name = 'anna', age = 5 WHERE id = 'u1'`)
	a.exec(t, `INSERT INTO posts VALUES('p1', 'u1', 't')`)
	second, err := a.Extract(ctx, first.Upto, first.Upto, 100, Filter{})
	if err != nil {
		t.Fatal(err)
	}
	a.exec(t, `DELETE FROM posts`)
	third, err := a.Extract(ctx, second.Upto, second.Upto, 100, Filter{})
	if err != nil {
		t.Fatal(err)
	}

	orders := [][]*Extract{
		{first, second, third},
		{third, second, first},
		{second, third, first, first, second, third},
		{third, first, second, second},
	}
	for i, order := range orders {
		n := newNode(t)
		for _, ex := range order {
			if _, err := n.Apply(ctx, ex.Batch, PeerUpdate{}); err != nil {
				t.Fatalf("order %d: %v", i, err)
			}
		}
		seq := n.Seq()
		res, err := n.Apply(ctx, second.Batch, PeerUpdate{})
		if err != nil || res.Changed != 0 || n.Seq() != seq {
			t.Fatalf("order %d: applying again changed something: %+v %v", i, res, err)
		}
		if got, want := n.dump(t), a.dump(t); got != want {
			t.Fatalf("order %d:\n%s\nwant\n%s", i, got, want)
		}
		if got, want := n.clockDump(t), a.clockDump(t); got != want {
			t.Fatalf("order %d clocks:\n%s\nwant\n%s", i, got, want)
		}
		n.requireConsistent(t)
	}
}

func TestUniqueClashKeepsOlderRow(t *testing.T) {
	a, b, c := newNode(t), newNode(t), newNode(t)
	a.exec(t, `INSERT INTO users(id, email) VALUES('ua', 'same@x')`)
	b.time.advance(time.Second)
	b.exec(t, `INSERT INTO users(id, email) VALUES('ub', 'same@x')`)
	b.exec(t, `INSERT INTO posts VALUES('pb', 'ub', 'goes with ub')`)
	syncAll(t, a, b, c)
	requireSame(t, a, b, c)
	if got := c.query(t, `SELECT id FROM users`); !reflect.DeepEqual(got, [][]any{{"ua"}}) {
		t.Fatalf("got %v", got)
	}
	if c.one(t, `SELECT count(*) FROM posts`) != int64(0) {
		t.Fatal("the removed user's posts must go with it")
	}
	// The node that notices the clash reports the row that lost. Which
	// node that is depends on who hears of both rows first.
	found := false
	for _, n := range []*node{a, b, c} {
		for _, cf := range n.conflicts {
			if cf.Table == "users" && cf.Kind == KindUnique && cf.Key[0] == "ub" && cf.Row["email"] == "same@x" {
				found = true
				if got := n.query(t, `SELECT tbl, kind, key FROM rdb_conflicts WHERE tbl = 'users'`); !reflect.DeepEqual(got, [][]any{{"users", "unique", `["ub"]`}}) {
					t.Fatalf("rdb_conflicts: %v", got)
				}
			}
		}
	}
	if !found {
		t.Fatalf("no node reported the clash: %+v %+v %+v", a.conflicts, b.conflicts, c.conflicts)
	}
}

func TestUniqueClashFromUpdate(t *testing.T) {
	a, b := newNode(t), newNode(t)
	a.exec(t, `INSERT INTO users(id, email) VALUES('u1', 'one@x')`)
	a.time.advance(time.Second)
	a.exec(t, `INSERT INTO users(id, email) VALUES('u2', 'two@x')`)
	syncAll(t, a, b)
	a.exec(t, `UPDATE users SET email = 'new@x' WHERE id = 'u1'`)
	b.exec(t, `UPDATE users SET email = 'new@x' WHERE id = 'u2'`)
	syncAll(t, a, b)
	requireSame(t, a, b)
	if got := a.query(t, `SELECT id, email FROM users`); !reflect.DeepEqual(got, [][]any{{"u1", "new@x"}}) {
		t.Fatalf("got %v", got)
	}
}

func TestValuesSwappedInOneTransaction(t *testing.T) {
	a, b := newNode(t), newNode(t)
	a.exec(t, `INSERT INTO users(id, email) VALUES('u1', 'one@x'), ('u2', 'two@x')`)
	syncAll(t, a, b)
	tx, _ := a.Begin(ctx, false)
	for _, sql := range []string{
		`UPDATE users SET email = NULL WHERE id = 'u1'`,
		`UPDATE users SET email = 'one@x' WHERE id = 'u2'`,
		`UPDATE users SET email = 'two@x' WHERE id = 'u1'`,
	} {
		if _, err := tx.Exec(ctx, sql, nil); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	syncAll(t, a, b)
	// A swap cannot be replayed row by row: the second row of the pair
	// is treated as a clash. What matters is that the nodes agree.
	requireSame(t, a, b)
}

func TestChildOfDeletedParent(t *testing.T) {
	a, b := newNode(t), newNode(t)
	a.exec(t, `INSERT INTO users(id) VALUES('u1')`)
	syncAll(t, a, b)
	a.exec(t, `DELETE FROM users WHERE id = 'u1'`)
	b.exec(t, `INSERT INTO posts VALUES('p1', 'u1', 'cascade')`)
	b.exec(t, `INSERT INTO notes VALUES('n1', 'u1', 'set null')`)
	b.exec(t, `INSERT INTO locks(id, holder) VALUES('l1', 'u1')`)
	syncAll(t, a, b)
	requireSame(t, a, b)
	if a.one(t, `SELECT count(*) FROM posts`) != int64(0) || a.one(t, `SELECT count(*) FROM locks`) != int64(0) {
		t.Fatal("children of a deleted parent must be gone")
	}
	if got := a.query(t, `SELECT id, owner FROM notes`); !reflect.DeepEqual(got, [][]any{{"n1", nil}}) {
		t.Fatalf("set null: %v", got)
	}
	// b loses the lock row when the delete arrives; a refuses the rows
	// that arrive for a parent it has deleted.
	if got := b.kinds(); !reflect.DeepEqual(got, []string{"locks:foreign_key"}) {
		t.Fatalf("conflicts on b: %v", got)
	}
	if len(a.kinds()) == 0 {
		t.Fatal("a reported no conflict")
	}
}

func TestParentTravelsWithChild(t *testing.T) {
	a, b := newNode(t), newNode(t)
	a.exec(t, `INSERT INTO users(id) VALUES('u1')`)
	a.exec(t, `INSERT INTO posts VALUES('p1', 'u1', 't')`)
	// The parent changes after the child, so in order of last change the
	// child comes first.
	a.exec(t, `UPDATE users SET name = 'later' WHERE id = 'u1'`)
	for i := 0; i < 5; i++ {
		a.exec(t, `INSERT INTO users(id) VALUES(?)`, fmt.Sprintf("x%d", i))
	}
	pull(t, b, a, 1)
	requireSame(t, a, b)
	if len(b.kinds()) != 0 {
		t.Fatalf("conflicts: %v", b.kinds())
	}
}

func TestLargeTransactionStaysWhole(t *testing.T) {
	a, b := newNode(t), newNode(t)
	tx, _ := a.Begin(ctx, false)
	for i := 0; i < 50; i++ {
		if _, err := tx.Exec(ctx, `INSERT INTO users(id) VALUES(?)`, named([]any{fmt.Sprintf("u%02d", i)})); err != nil {
			t.Fatal(err)
		}
	}
	_ = tx.Commit()
	a.exec(t, `INSERT INTO users(id) VALUES('last')`)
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

func TestFilterLeavesOutWhatTheReceiverHas(t *testing.T) {
	a, b, c := newNode(t), newNode(t), newNode(t)
	a.exec(t, `INSERT INTO users(id, name) VALUES('u1', 'ann')`)
	pull(t, b, a, 100)
	pull(t, c, a, 100)
	// c has read a's write from a itself, so b does not send it again.
	ex, err := b.Extract(ctx, 0, 0, 100, c.filterFor(t))
	if err != nil {
		t.Fatal(err)
	}
	if len(ex.Batch.Rows) != 0 || !ex.Head {
		t.Fatalf("b sent %d rows to c", len(ex.Batch.Rows))
	}
	// A node never gets its own writes back.
	ex, _ = b.Extract(ctx, 0, 0, 100, a.filterFor(t))
	if len(ex.Batch.Rows) != 0 {
		t.Fatalf("b sent %d rows back to a", len(ex.Batch.Rows))
	}
	// Without a filter everything is sent.
	ex, _ = b.Extract(ctx, 0, 0, 100, Filter{})
	if len(ex.Batch.Rows) != 1 || ex.LocalOnly {
		t.Fatalf("unfiltered: %d rows, local only %v", len(ex.Batch.Rows), ex.LocalOnly)
	}
	ex, _ = a.Extract(ctx, 0, 0, 100, Filter{})
	if !ex.LocalOnly || ex.Mark == 0 {
		t.Fatalf("a's own batch: local only %v, mark %d", ex.LocalOnly, ex.Mark)
	}
}

func TestPositionsAreInherited(t *testing.T) {
	a, b, c := newNode(t), newNode(t), newNode(t)
	a.exec(t, `INSERT INTO users(id) VALUES('u1')`)
	pull(t, b, a, 100)
	// c reads only from b, and learns how far b has read a.
	pull(t, c, b, 100)
	got, want := c.cursorOn(t, a), b.cursorOn(t, a)
	want.Seen = 0 // c has not read from a itself
	if got != want || got.Cursor == 0 {
		t.Fatalf("c's position on a = %+v, b's = %+v", got, want)
	}
	requireSame(t, a, b, c)
}

func TestCursorAhead(t *testing.T) {
	a := newNode(t)
	if _, err := a.Extract(ctx, a.Seq()+1, a.Seq()+1, 10, Filter{}); !errors.Is(err, ErrCursorAhead) {
		t.Fatalf("got %v", err)
	}
}

func TestClockDriftIsRejected(t *testing.T) {
	a, b := newNode(t), newNode(t)
	a.time.advance(2 * time.Minute)
	a.exec(t, `INSERT INTO users(id) VALUES('u1')`)
	ex, _ := a.Extract(ctx, 0, 0, 10, Filter{})
	if _, err := b.Apply(ctx, ex.Batch, PeerUpdate{}); !errors.Is(err, ErrClockDrift) {
		t.Fatalf("got %v", err)
	}
	b.time.advance(90 * time.Second)
	if _, err := b.Apply(ctx, ex.Batch, PeerUpdate{}); err != nil {
		t.Fatalf("within the limit: %v", err)
	}
	// Local writes after the merge are newer than what was merged.
	b.exec(t, `UPDATE users SET name = 'b' WHERE id = 'u1'`)
	syncAll(t, a, b)
	requireSame(t, a, b)
	if a.one(t, `SELECT name FROM users`) != "b" {
		t.Fatal("b's later write lost")
	}
}

func TestUnknownTableOrColumnIsRejected(t *testing.T) {
	n := newNode(t)
	for name, b := range map[string]*change.Batch{
		"table":  {Tables: []change.TableDef{{Name: "nope", PK: []string{"id"}}}},
		"column": {Tables: []change.TableDef{{Name: "users", PK: []string{"id"}, Cols: []string{"nope"}}}},
		"key":    {Tables: []change.TableDef{{Name: "users", PK: []string{"other"}}}},
		"row":    {Tables: []change.TableDef{{Name: "users", PK: []string{"id"}}}, Rows: []change.Row{{Table: 3}}},
	} {
		if _, err := n.Apply(ctx, b, PeerUpdate{}); !errors.Is(err, ErrSchema) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestCompositeKeysAndBlobs(t *testing.T) {
	a, b := newNode(t), newNode(t)
	a.exec(t, `INSERT INTO pairs VALUES(1, 'x', 'one'), (1, 'y', 'two'), (2, 'x', NULL)`)
	syncAll(t, a, b)
	b.exec(t, `UPDATE pairs SET v = 'changed' WHERE a = 1 AND b = 'y'`)
	b.exec(t, `DELETE FROM pairs WHERE a = 2`)
	syncAll(t, a, b)
	requireSame(t, a, b)
	if got := a.query(t, `SELECT a, b, v FROM pairs ORDER BY a, b`); !reflect.DeepEqual(got, [][]any{{int64(1), "x", "one"}, {int64(1), "y", "changed"}}) {
		t.Fatalf("got %v", got)
	}
}

func TestCounters(t *testing.T) {
	opts := func() Options { return Options{Counters: map[string][]string{"locks": {"n"}}} }
	a, b, c := openNode(t, opts()), openNode(t, opts()), openNode(t, opts())
	a.exec(t, `INSERT INTO users(id) VALUES('u1')`)
	a.exec(t, `INSERT INTO locks(id, holder, n) VALUES('l1', 'u1', 10)`)
	syncAll(t, a, b, c)
	for i := 0; i < 3; i++ {
		a.exec(t, `UPDATE locks SET n = n + 1 WHERE id = 'l1'`)
		b.exec(t, `UPDATE locks SET n = n + 5 WHERE id = 'l1'`)
		c.exec(t, `UPDATE locks SET n = n - 2 WHERE id = 'l1'`)
	}
	syncAll(t, a, b, c)
	requireSame(t, a, b, c)
	if got := c.one(t, `SELECT n FROM locks`); got != int64(10+3+15-6) {
		t.Fatalf("n = %v, want 22", got)
	}
	// Deleting and re-creating the row starts the count again.
	a.exec(t, `DELETE FROM locks`)
	a.exec(t, `INSERT INTO locks(id, holder, n) VALUES('l1', 'u1', 1)`)
	b.exec(t, `UPDATE locks SET n = n + 100 WHERE id = 'l1'`)
	syncAll(t, a, b, c)
	requireSame(t, a, b, c)
	if got := b.one(t, `SELECT n FROM locks`); got != int64(1) {
		t.Fatalf("n = %v, want 1", got)
	}
}

func TestCounterRules(t *testing.T) {
	for name, opts := range map[string]Options{
		"missing":  {Counters: map[string][]string{"users": {"nope"}}},
		"not int":  {Counters: map[string][]string{"users": {"name"}}},
		"nullable": {Counters: map[string][]string{"users": {"age"}}},
		"both":     {Counters: map[string][]string{"locks": {"n"}}, Mergers: map[string]map[string]MergeFunc{"locks": {"n": func(l, r any) any { return l }}}},
		"no merge": {Mergers: map[string]map[string]MergeFunc{"users": {"id": func(l, r any) any { return l }}}},
	} {
		opts.Dir = t.TempDir()
		opts.Migrations = []string{testSchema}
		if s, err := Open(ctx, opts); err == nil {
			_ = s.Close()
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestMergeFunction(t *testing.T) {
	// The greater number wins, whoever wrote last.
	maxInt := func(l, r any) any {
		li, _ := l.(int64)
		ri, _ := r.(int64)
		return max(li, ri)
	}
	opts := func() Options {
		return Options{Mergers: map[string]map[string]MergeFunc{"users": {"age": maxInt}}}
	}
	a, b, c := openNode(t, opts()), openNode(t, opts()), openNode(t, opts())
	a.exec(t, `INSERT INTO users(id, age) VALUES('u1', 1)`)
	syncAll(t, a, b, c)
	a.exec(t, `UPDATE users SET age = 50 WHERE id = 'u1'`)
	b.time.advance(20 * time.Second)
	b.exec(t, `UPDATE users SET age = 20 WHERE id = 'u1'`)
	c.time.advance(40 * time.Second)
	c.exec(t, `UPDATE users SET age = 30 WHERE id = 'u1'`)
	syncAll(t, a, b, c)
	requireSame(t, a, b, c)
	if got := b.one(t, `SELECT age FROM users`); got != int64(50) {
		t.Fatalf("age = %v, want 50", got)
	}
}

func TestMergeFunctionWithNewResult(t *testing.T) {
	// The union of two comma separated sets differs from both inputs.
	union := func(l, r any) any {
		ls, _ := l.(string)
		rs, _ := r.(string)
		set := map[byte]bool{}
		for i := 0; i < len(ls); i++ {
			set[ls[i]] = true
		}
		for i := 0; i < len(rs); i++ {
			set[rs[i]] = true
		}
		out := []byte{}
		for ch := byte('a'); ch <= 'z'; ch++ {
			if set[ch] {
				out = append(out, ch)
			}
		}
		return string(out)
	}
	opts := func() Options {
		return Options{Mergers: map[string]map[string]MergeFunc{"users": {"name": union}}}
	}
	a, b, c := openNode(t, opts()), openNode(t, opts()), openNode(t, opts())
	a.exec(t, `INSERT INTO users(id, name) VALUES('u1', 'a')`)
	syncAll(t, a, b, c)
	a.exec(t, `UPDATE users SET name = 'ax' WHERE id = 'u1'`)
	b.exec(t, `UPDATE users SET name = 'ay' WHERE id = 'u1'`)
	c.exec(t, `UPDATE users SET name = 'az' WHERE id = 'u1'`)
	syncAll(t, a, b, c)
	requireSame(t, a, b, c)
	if got := a.one(t, `SELECT name FROM users`); got != "axyz" {
		t.Fatalf("name = %v", got)
	}
}

func TestDropTombstones(t *testing.T) {
	a := newNode(t)
	a.exec(t, `INSERT INTO users(id) VALUES('u1'), ('u2')`)
	a.exec(t, `DELETE FROM users WHERE id = 'u1'`)
	mid := a.Seq()
	a.exec(t, `DELETE FROM users WHERE id = 'u2'`)
	if n, err := a.DropTombstones(ctx, mid); err != nil || n != 1 {
		t.Fatalf("dropped %d, %v", n, err)
	}
	if n, err := a.DropTombstones(ctx, mid); err != nil || n != 0 {
		t.Fatalf("second run dropped %d, %v", n, err)
	}
	if got := a.query(t, `SELECT id FROM users__rdb_clock`); !reflect.DeepEqual(got, [][]any{{"u2"}}) {
		t.Fatalf("got %v", got)
	}
	a.requireConsistent(t)
}

func TestAcksAndForget(t *testing.T) {
	dir := t.TempDir()
	a, b := openNode(t, Options{Dir: dir}), newNode(t)
	a.SetAcked(b.SiteID(), 7)
	a.SetAcked(b.SiteID(), 3) // never goes back
	if a.Acked(b.SiteID()) != 7 {
		t.Fatal("ack lost")
	}
	if err := a.SaveAcks(ctx); err != nil {
		t.Fatal(err)
	}
	_ = a.Close()
	a = openNode(t, Options{Dir: dir})
	if a.Acked(b.SiteID()) != 7 {
		t.Fatal("ack not stored")
	}
	b.exec(t, `INSERT INTO users(id) VALUES('u1')`)
	pull(t, a, b, 10)
	if a.cursorOn(t, b).Cursor == 0 {
		t.Fatal("no position")
	}
	if err := a.ResetCursor(ctx, b.SiteID()); err != nil || a.cursorOn(t, b).Cursor != 0 {
		t.Fatalf("reset: %v", err)
	}
	if err := a.Forget(ctx, b.SiteID()); err != nil {
		t.Fatal(err)
	}
	if peers, _ := a.Peers(ctx); len(peers) != 0 || a.Acked(b.SiteID()) != 0 || len(a.AckedAll()) != 0 {
		t.Fatalf("still known: %v", peers)
	}
	if err := a.Forget(ctx, change.SiteID{9}); err != nil {
		t.Fatal(err)
	}
	_ = a.Close()
	a = openNode(t, Options{Dir: dir})
	if !a.Forgotten(b.SiteID()) || !a.Forgotten(change.SiteID{9}) || a.Forgotten(a.SiteID()) {
		t.Fatal("forgotten nodes are not remembered as such")
	}
}

func TestRowDeletedEverywhereCanComeBack(t *testing.T) {
	a, b, c := newNode(t), newNode(t), newNode(t)
	a.exec(t, `INSERT INTO users(id, name) VALUES('u1', 'first')`)
	a.exec(t, `DELETE FROM users WHERE id = 'u1'`)
	a.exec(t, `INSERT INTO users(id, name) VALUES('u1', 'second')`)
	a.exec(t, `DELETE FROM users WHERE id = 'u1'`)
	syncAll(t, a, b, c)
	// a drops its record of the deleted row; b and c keep theirs.
	if n, err := a.DropTombstones(ctx, a.Seq()); err != nil || n != 1 {
		t.Fatalf("dropped %d, %v", n, err)
	}
	if a.Floor() != 4 {
		t.Fatalf("floor = %d, want 4", a.Floor())
	}
	a.exec(t, `INSERT INTO users(id, name) VALUES('u1', 'third')`)
	syncAll(t, a, b, c)
	requireSame(t, a, b, c)
	if got := c.one(t, `SELECT name FROM users`); got != "third" {
		t.Fatalf("got %v", got)
	}
	// A node that reads from a starts its own rows above a's floor.
	if b.Floor() != 4 || c.Floor() != 4 {
		t.Fatalf("floors %d %d, want 4", b.Floor(), c.Floor())
	}
}

// Putting foreign key checks off to the commit makes SQLite compile every
// cached statement again, so a batch only does it after a foreign key
// failed.
func TestForeignKeyChecksArePutOffOnlyWhenNeeded(t *testing.T) {
	a, b := newNode(t), newNode(t)
	a.exec(t, `INSERT INTO users(id) VALUES('u1')`)
	a.exec(t, `INSERT INTO posts VALUES('p1', 'u1', 't')`)
	a.exec(t, `UPDATE posts SET title = 'new' WHERE id = 'p1'`)
	syncAll(t, a, b)
	requireSame(t, a, b)
	if b.fkRetries != 0 {
		t.Fatalf("an ordinary batch ran %d times with checks put off", b.fkRetries)
	}
	a.exec(t, `DELETE FROM users WHERE id = 'u1'`)
	b.exec(t, `INSERT INTO posts VALUES('p2', 'u1', 'orphan')`)
	pull(t, a, b, 1000)
	if a.fkRetries == 0 {
		t.Fatal("a child of a deleted parent was merged without putting the checks off")
	}
	syncAll(t, a, b)
	requireSame(t, a, b)
}
