package store

import (
	"context"
	"database/sql/driver"
	"fmt"
	"io"
	"reflect"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tpyle/rdb/internal/change"
	"github.com/tpyle/rdb/internal/hlc"
	"github.com/tpyle/rdb/internal/schema"
)

var ctx = context.Background()

// fakeTime is a wall clock that tests move by hand.
type fakeTime struct {
	mu sync.Mutex
	at time.Time
}

func newFakeTime() *fakeTime { return &fakeTime{at: time.UnixMilli(1_700_000_000_000)} }

func (f *fakeTime) now() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.at
}

func (f *fakeTime) advance(d time.Duration) {
	f.mu.Lock()
	f.at = f.at.Add(d)
	f.mu.Unlock()
}

const testSchema = `
CREATE TABLE users(id TEXT PRIMARY KEY, name TEXT, email TEXT UNIQUE, age INTEGER) STRICT, WITHOUT ROWID;
CREATE TABLE posts(id TEXT PRIMARY KEY, author TEXT NOT NULL REFERENCES users(id) ON DELETE CASCADE, title TEXT) STRICT, WITHOUT ROWID;
CREATE TABLE notes(id TEXT PRIMARY KEY, owner TEXT REFERENCES users(id) ON DELETE SET NULL, body TEXT) STRICT, WITHOUT ROWID;
CREATE TABLE locks(id TEXT PRIMARY KEY, holder TEXT NOT NULL REFERENCES users(id), n INTEGER NOT NULL DEFAULT 0) STRICT, WITHOUT ROWID;
CREATE TABLE pairs(a INTEGER NOT NULL, b TEXT NOT NULL, v TEXT, PRIMARY KEY(a, b)) STRICT;
`

// node is a store with its fake clock and recorded conflicts.
type node struct {
	*Store
	time      *fakeTime
	mu        sync.Mutex
	conflicts []Conflict
}

func openNode(t testing.TB, opts Options) *node {
	t.Helper()
	n := &node{time: newFakeTime()}
	if opts.Dir == "" {
		opts.Dir = t.TempDir()
	}
	if opts.Migrations == nil {
		opts.Migrations = []string{testSchema}
	}
	if opts.Clock == nil {
		opts.Clock = hlc.New(n.time.now)
	}
	opts.OnConflict = func(c Conflict) {
		n.mu.Lock()
		n.conflicts = append(n.conflicts, c)
		n.mu.Unlock()
	}
	s, err := Open(ctx, opts)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	n.Store = s
	t.Cleanup(func() { _ = s.Close() })
	return n
}

func newNode(t testing.TB) *node { return openNode(t, Options{}) }

func (n *node) exec(t testing.TB, sql string, args ...any) {
	t.Helper()
	if _, err := n.Exec(ctx, sql, named(args)); err != nil {
		t.Fatalf("exec %s: %v", sql, err)
	}
}

func (n *node) tryExec(sql string, args ...any) error {
	_, err := n.Exec(ctx, sql, named(args))
	return err
}

func (n *node) query(t testing.TB, sql string, args ...any) [][]any {
	t.Helper()
	rows, err := n.Query(ctx, sql, named(args))
	if err != nil {
		t.Fatalf("query %s: %v", sql, err)
	}
	return drain(t, rows)
}

func drain(t testing.TB, rows driver.Rows) [][]any {
	t.Helper()
	defer func() { _ = rows.Close() }()
	var out [][]any
	for {
		dest := make([]driver.Value, len(rows.Columns()))
		err := rows.Next(dest)
		if err == io.EOF {
			return out
		}
		if err != nil {
			t.Fatalf("next: %v", err)
		}
		row := make([]any, len(dest))
		for i, v := range dest {
			if b, ok := v.([]byte); ok {
				v = string(b)
			}
			row[i] = v
		}
		out = append(out, row)
	}
}

// one returns the single value of a query.
func (n *node) one(t testing.TB, sql string, args ...any) any {
	t.Helper()
	rows := n.query(t, sql, args...)
	if len(rows) != 1 || len(rows[0]) != 1 {
		t.Fatalf("%s: got %v, want one value", sql, rows)
	}
	return rows[0][0]
}

// cursorOn returns the node's reading position on another node.
func (n *node) cursorOn(t testing.TB, other *node) PeerState {
	t.Helper()
	peers, err := n.Peers(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range peers {
		if p.Site == other.SiteID() {
			return p
		}
	}
	return PeerState{Site: other.SiteID()}
}

// filterFor returns the filter a node sends when reading from src.
func (n *node) filterFor(t testing.TB) Filter {
	t.Helper()
	peers, err := n.Peers(ctx)
	if err != nil {
		t.Fatal(err)
	}
	f := Filter{Peer: n.SiteID(), Marks: map[change.SiteID]uint64{}}
	for _, p := range peers {
		f.Marks[p.Site] = p.Mark
	}
	return f
}

// pull merges everything src has into dst, in batches of limit rows.
func pull(t testing.TB, dst, src *node, limit int) {
	t.Helper()
	for {
		cur := dst.cursorOn(t, src)
		ex, err := src.Extract(ctx, cur.Cursor, cur.Base, limit, dst.filterFor(t))
		if err != nil {
			t.Fatalf("extract: %v", err)
		}
		// The batch travels in its encoded form, as it does between
		// real nodes.
		data, err := change.Encode(ex.Batch)
		if err != nil {
			t.Fatalf("encode: %v", err)
		}
		b, err := change.Decode(data)
		if err != nil {
			t.Fatalf("decode: %v", err)
		}
		up := ex.Update(src.SiteID())
		if _, err := dst.Apply(ctx, b, up); err != nil {
			t.Fatalf("apply: %v", err)
		}
		if ex.Head {
			return
		}
	}
}

// syncAll exchanges changes between all nodes until none of them changes
// any more.
func syncAll(t testing.TB, nodes ...*node) {
	t.Helper()
	for round := 0; round < 50; round++ {
		before := make([]uint64, len(nodes))
		for i, n := range nodes {
			before[i] = n.Seq()
		}
		for _, dst := range nodes {
			for _, src := range nodes {
				if dst != src {
					pull(t, dst, src, 1000)
				}
			}
		}
		quiet := true
		for i, n := range nodes {
			quiet = quiet && before[i] == n.Seq()
		}
		if quiet {
			return
		}
	}
	t.Fatal("nodes keep changing each other")
}

// dump returns the contents of all replicated tables, one line per row.
func (n *node) dump(t testing.TB) string {
	t.Helper()
	var b strings.Builder
	for _, tb := range n.order {
		rows := n.query(t, "SELECT * FROM "+schema.Quote(tb.Name))
		lines := make([]string, len(rows))
		for i, r := range rows {
			lines[i] = fmt.Sprintf("%s %#v", tb.Name, r)
		}
		sort.Strings(lines)
		for _, l := range lines {
			b.WriteString(l + "\n")
		}
	}
	return b.String()
}

// clockDump returns the replicated part of the clock tables: causal
// lengths and stamps, with site numbers resolved.
func (n *node) clockDump(t testing.TB) string {
	t.Helper()
	var lines []string
	for _, tb := range n.order {
		rows := n.query(t, tb.extractSQL(false, "1"))
		for _, raw := range rows {
			for i, v := range raw {
				if s, ok := v.(string); ok && i < len(tb.PK) && tb.Column(tb.PK[i]).Type == "BLOB" {
					raw[i] = []byte(s)
				}
			}
			r := n.scan(tb, raw)
			line := fmt.Sprintf("%s %v cl=%d", tb.Name, r.pk, r.cl)
			if r.cl%2 == 1 {
				line += fmt.Sprintf(" %d@%s", r.stamp.H, r.stamp.Site.String()[:4])
				for i := range tb.Data {
					line += fmt.Sprintf(" %s=%d@%s", tb.Data[i], r.stamps[i].H, r.stamps[i].Site.String()[:4])
				}
			}
			lines = append(lines, line)
		}
	}
	sort.Strings(lines)
	return strings.Join(lines, "\n")
}

// requireSame fails unless all nodes hold the same data and clocks, and
// every node's database is consistent.
func requireSame(t testing.TB, nodes ...*node) {
	t.Helper()
	want, wantClock := nodes[0].dump(t), nodes[0].clockDump(t)
	for i, n := range nodes {
		if got := n.dump(t); got != want {
			t.Fatalf("node %d differs from node 0\n--- node 0\n%s--- node %d\n%s", i, want, i, got)
		}
		if got := n.clockDump(t); got != wantClock {
			t.Fatalf("clocks of node %d differ from node 0\n--- node 0\n%s\n--- node %d\n%s", i, wantClock, i, got)
		}
		n.requireConsistent(t)
	}
}

// requireConsistent checks SQLite's own integrity and foreign key checks
// and that data rows and clock rows agree.
func (n *node) requireConsistent(t testing.TB) {
	t.Helper()
	if got := n.query(t, "SELECT * FROM pragma_integrity_check"); !reflect.DeepEqual(got, [][]any{{"ok"}}) {
		t.Fatalf("integrity check: %v", got)
	}
	if got := n.query(t, "SELECT * FROM pragma_foreign_key_check"); len(got) != 0 {
		t.Fatalf("foreign key check: %v", got)
	}
	for _, tb := range n.order {
		name, clock := schema.Quote(tb.Name), schema.Quote(tb.Clock())
		on := make([]string, len(tb.PK))
		for i, c := range tb.PK {
			on[i] = "t." + schema.Quote(c) + " = k." + schema.Quote(c)
		}
		join := strings.Join(on, " AND ")
		if c := n.one(t, "SELECT count(*) FROM "+name+" t WHERE NOT EXISTS (SELECT 1 FROM "+clock+" k WHERE "+join+" AND k.__cl % 2 = 1)"); c != int64(0) {
			t.Fatalf("%s: %v rows without a live clock row", tb.Name, c)
		}
		if c := n.one(t, "SELECT count(*) FROM "+clock+" k WHERE k.__cl % 2 = 1 AND NOT EXISTS (SELECT 1 FROM "+name+" t WHERE "+join+")"); c != int64(0) {
			t.Fatalf("%s: %v live clock rows without a row", tb.Name, c)
		}
	}
}

func (n *node) kinds() []string {
	n.mu.Lock()
	defer n.mu.Unlock()
	out := make([]string, len(n.conflicts))
	for i, c := range n.conflicts {
		out[i] = c.Table + ":" + c.Kind
	}
	return out
}
