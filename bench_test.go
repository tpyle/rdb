package rdb_test

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	_ "modernc.org/sqlite"

	"github.com/tpyle/rdb"
	"github.com/tpyle/rdb/rdbtest"
)

const benchSchema = `CREATE TABLE items(id TEXT PRIMARY KEY, name TEXT, qty INTEGER NOT NULL DEFAULT 0) STRICT, WITHOUT ROWID`

// plainDB opens SQLite without rdb, set up the way rdb sets it up, as the
// baseline the benchmarks compare against.
func plainDB(b *testing.B) *sql.DB {
	b.Helper()
	dsn := "file:" + filepath.Join(b.TempDir(), "plain.db") +
		"?_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)&_pragma=foreign_keys(ON)&_pragma=busy_timeout(5000)"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		b.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	b.Cleanup(func() { _ = db.Close() })
	if _, err := db.Exec(benchSchema); err != nil {
		b.Fatal(err)
	}
	return db
}

func rdbDB(b *testing.B) *sql.DB {
	b.Helper()
	db, err := rdb.Open(b.TempDir(), rdb.WithMigrations(rdb.Migration{Version: 1, SQL: benchSchema}))
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = db.Close() })
	return db.DB()
}

// both runs fn against plain SQLite and against rdb.
func both(b *testing.B, fn func(b *testing.B, db *sql.DB)) {
	b.Run("sqlite", func(b *testing.B) { fn(b, plainDB(b)) })
	b.Run("rdb", func(b *testing.B) { fn(b, rdbDB(b)) })
}

func BenchmarkInsert(b *testing.B) {
	both(b, func(b *testing.B, db *sql.DB) {
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, err := db.Exec(`INSERT INTO items(id, name, qty) VALUES(?, ?, ?)`, fmt.Sprintf("id-%09d", i), "name", i); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkInsertInTx(b *testing.B) {
	both(b, func(b *testing.B, db *sql.DB) {
		b.ResetTimer()
		for i := 0; i < b.N; {
			tx, err := db.Begin()
			if err != nil {
				b.Fatal(err)
			}
			for k := 0; k < 100 && i < b.N; k, i = k+1, i+1 {
				if _, err := tx.Exec(`INSERT INTO items(id, name, qty) VALUES(?, ?, ?)`, fmt.Sprintf("id-%09d", i), "name", i); err != nil {
					b.Fatal(err)
				}
			}
			if err := tx.Commit(); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func fill(b *testing.B, db *sql.DB, n int) {
	b.Helper()
	tx, err := db.Begin()
	if err != nil {
		b.Fatal(err)
	}
	for i := 0; i < n; i++ {
		if _, err := tx.Exec(`INSERT INTO items(id, name, qty) VALUES(?, ?, ?)`, fmt.Sprintf("id-%09d", i), "name", i); err != nil {
			b.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		b.Fatal(err)
	}
}

func BenchmarkUpdate(b *testing.B) {
	both(b, func(b *testing.B, db *sql.DB) {
		fill(b, db, 1000)
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, err := db.Exec(`UPDATE items SET qty = ? WHERE id = ?`, i, fmt.Sprintf("id-%09d", i%1000)); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkSelectByKey(b *testing.B) {
	both(b, func(b *testing.B, db *sql.DB) {
		fill(b, db, 1000)
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			var name string
			if err := db.QueryRow(`SELECT name FROM items WHERE id = ?`, fmt.Sprintf("id-%09d", i%1000)).Scan(&name); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkSelectParallel(b *testing.B) {
	db := rdbDB(b)
	fill(b, db, 1000)
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			i++
			var name string
			if err := db.QueryRow(`SELECT name FROM items WHERE id = ?`, fmt.Sprintf("id-%09d", i%1000)).Scan(&name); err != nil {
				b.Error(err)
				return
			}
		}
	})
}

// BenchmarkReplicate measures rows written on one node and arriving on
// another, end to end.
func BenchmarkReplicate(b *testing.B) {
	c := rdbtest.NewCluster(b, 2, rdb.WithMigrations(rdb.Migration{Version: 1, SQL: benchSchema}))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	if err := c.Settle(ctx); err != nil {
		b.Fatal(err)
	}
	src := c.Nodes[0].DB()
	b.ResetTimer()
	for i := 0; i < b.N; {
		tx, err := src.Begin()
		if err != nil {
			b.Fatal(err)
		}
		for k := 0; k < 100 && i < b.N; k, i = k+1, i+1 {
			if _, err := tx.Exec(`INSERT INTO items(id, name, qty) VALUES(?, ?, ?)`, fmt.Sprintf("id-%09d", i), "name", i); err != nil {
				b.Fatal(err)
			}
		}
		if err := tx.Commit(); err != nil {
			b.Fatal(err)
		}
	}
	if err := c.Nodes[0].WaitSynced(ctx); err != nil {
		b.Fatal(err)
	}
	b.StopTimer()
	var n int
	if err := c.Nodes[1].DB().QueryRow(`SELECT count(*) FROM items`).Scan(&n); err != nil || n != b.N {
		b.Fatalf("%d of %d rows arrived, %v", n, b.N, err)
	}
}

// BenchmarkCatchUp measures a node that was away reading b.N rows which
// were written in one transaction.
func BenchmarkCatchUp(b *testing.B) {
	c := rdbtest.NewCluster(b, 2, rdb.WithMigrations(rdb.Migration{Version: 1, SQL: benchSchema}))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	if err := c.Settle(ctx); err != nil {
		b.Fatal(err)
	}
	c.Stop(1)
	fill(b, c.Nodes[0].DB(), b.N)
	b.ResetTimer()
	c.Start(1)
	if err := c.Settle(ctx); err != nil {
		b.Fatal(err)
	}
	b.StopTimer()
	var n int
	if err := c.Nodes[1].DB().QueryRow(`SELECT count(*) FROM items`).Scan(&n); err != nil || n != b.N {
		b.Fatalf("%d of %d rows arrived, %v", n, b.N, err)
	}
}
