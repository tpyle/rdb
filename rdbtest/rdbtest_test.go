package rdbtest_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/tpyle/rdb"
	"github.com/tpyle/rdb/rdbtest"
)

func maxInt(a, b any) any {
	x, _ := a.(int64)
	y, _ := b.(int64)
	if a == nil {
		return b
	}
	if b == nil || x >= y {
		return a
	}
	return b
}

func TestCheckMerge(t *testing.T) {
	if err := rdbtest.CheckMerge(maxInt, nil, int64(1), int64(2), int64(2), int64(-5)); err != nil {
		t.Fatal(err)
	}
	calls := 0
	bad := map[string]rdb.MergeFunc{
		"not idempotent":  func(a, b any) any { return a.(int64) + b.(int64) },
		"not commutative": func(a, b any) any { return a },
		"not associative": func(a, b any) any {
			if a == b {
				return a
			}
			x, y := a.(int64), b.(int64)
			return (x + y) / 2
		},
		"not deterministic": func(a, b any) any {
			if a == b {
				return a
			}
			calls++
			return int64(calls)
		},
	}
	for want, fn := range bad {
		err := rdbtest.CheckMerge(fn, int64(1), int64(2), int64(4))
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: got %v", want, err)
		}
	}
}

func TestCluster(t *testing.T) {
	c := rdbtest.NewCluster(t, 3, rdb.WithMigrations(rdb.Migration{Version: 1,
		SQL: `CREATE TABLE notes(id TEXT PRIMARY KEY, body TEXT) STRICT, WITHOUT ROWID`}))
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	count := func(i int) (n int) {
		t.Helper()
		if err := c.Nodes[i].DB().QueryRow(`SELECT count(*) FROM notes`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	insert := func(i int, id string) {
		t.Helper()
		if _, err := c.Nodes[i].DB().Exec(`INSERT INTO notes VALUES(?, 'x')`, id); err != nil {
			t.Fatal(err)
		}
	}

	insert(0, "a")
	insert(1, "b")
	if err := c.Settle(ctx); err != nil {
		t.Fatal(err)
	}
	for i := range c.Nodes {
		if count(i) != 2 {
			t.Fatalf("node %d has %d notes, want 2", i, count(i))
		}
	}

	// A node that is cut off catches up after healing.
	c.Network.Partition(c.Addr(0), c.Addr(2))
	c.Network.Partition(c.Addr(1), c.Addr(2))
	insert(0, "c")
	if err := c.Settle(ctx); err != nil {
		t.Fatal(err)
	}
	if count(1) != 3 || count(2) != 2 {
		t.Fatalf("during the partition: %d and %d notes", count(1), count(2))
	}
	c.Network.Heal(c.Addr(0), c.Addr(2))
	c.Network.HealAll()
	if err := c.Settle(ctx); err != nil {
		t.Fatal(err)
	}
	if count(2) != 3 {
		t.Fatalf("after healing: %d notes", count(2))
	}

	// A stopped node keeps its data and catches up when it is back.
	c.Stop(2)
	c.Stop(2)
	insert(0, "d")
	if err := c.Settle(ctx); err != nil {
		t.Fatal(err)
	}
	c.Start(2)
	if err := c.Settle(ctx); err != nil {
		t.Fatal(err)
	}
	if count(2) != 4 {
		t.Fatalf("after the restart: %d notes", count(2))
	}

	c.Network.SetDelay(time.Millisecond)
	insert(2, "e")
	if err := c.Settle(ctx); err != nil {
		t.Fatal(err)
	}
	if count(0) != 5 {
		t.Fatalf("with a delay: %d notes", count(0))
	}
}

func TestSettleEndsWithContext(t *testing.T) {
	c := rdbtest.NewCluster(t, 2, rdb.WithMigrations(rdb.Migration{Version: 1,
		SQL: `CREATE TABLE notes(id TEXT PRIMARY KEY) STRICT, WITHOUT ROWID`}))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := c.Nodes[0].DB().Exec(`INSERT INTO notes VALUES('a')`); err != nil {
		t.Fatal(err)
	}
	// With a cancelled context Settle either finds nothing to wait for
	// or reports the context.
	if err := c.Settle(ctx); err != nil && !strings.Contains(err.Error(), "context canceled") {
		t.Fatal(err)
	}
}
