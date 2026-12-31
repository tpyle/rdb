// Command conflicts shows what happens when two nodes that cannot reach
// each other change the same data, and then meet again.
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/tpyle/rdb"
	"github.com/tpyle/rdb/discovery"
	"github.com/tpyle/rdb/rdbtest"
)

var migrations = []rdb.Migration{
	{Version: 1, Name: "accounts", SQL: `
		CREATE TABLE accounts(
			id       TEXT PRIMARY KEY,
			username TEXT NOT NULL UNIQUE,
			name     TEXT,
			city     TEXT
		) STRICT, WITHOUT ROWID;
		CREATE TABLE orders(
			id      TEXT PRIMARY KEY,
			account TEXT NOT NULL REFERENCES accounts(id),
			item    TEXT NOT NULL
		) STRICT, WITHOUT ROWID`},
}

func main() {
	root, err := os.MkdirTemp("", "rdb-conflicts-")
	if err != nil {
		log.Fatal(err)
	}
	defer func() { _ = os.RemoveAll(root) }()

	// An in-memory network that can be cut, from the test helpers.
	network := rdbtest.NewNetwork()
	open := func(name string) *rdb.DB {
		node, err := rdb.Open(root+"/"+name,
			rdb.WithMigrations(migrations...),
			rdb.WithTransport(network.Transport(name)),
			rdb.WithPeers(discovery.Static("east", "west")),
			rdb.WithConflictHandler(func(c rdb.Conflict) {
				fmt.Printf("  [%s] repaired %s %v: %s\n", name, c.Table, c.Key, c.Detail)
			}),
		)
		if err != nil {
			log.Fatal(err)
		}
		return node
	}
	east, west := open("east"), open("west")
	defer func() { _ = east.Close() }()
	defer func() { _ = west.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	sync := func() {
		// Repairs are changes too, so go round twice.
		for i := 0; i < 2; i++ {
			for _, node := range []*rdb.DB{east, west} {
				if err := node.WaitSynced(ctx); err != nil {
					log.Fatal(err)
				}
			}
		}
	}
	must := func(node *rdb.DB, query string, args ...any) {
		if _, err := node.DB().Exec(query, args...); err != nil {
			log.Fatal(err)
		}
	}
	show := func(title, query string) {
		fmt.Println(title)
		for _, n := range []struct {
			name string
			node *rdb.DB
		}{{"east", east}, {"west", west}} {
			rows, err := n.node.DB().Query(query)
			if err != nil {
				log.Fatal(err)
			}
			for rows.Next() {
				var line string
				if err := rows.Scan(&line); err != nil {
					log.Fatal(err)
				}
				fmt.Printf("  [%s] %s\n", n.name, line)
			}
			_ = rows.Close()
		}
	}

	must(east, `INSERT INTO accounts VALUES('a1', 'ann', 'Ann', 'Oslo')`)
	must(east, `INSERT INTO accounts VALUES('a2', 'bob', 'Bob', 'Lima')`)
	sync()

	fmt.Println("The connection between east and west is cut.")
	network.Partition("east", "west")

	// 1. Different columns of one row: both changes are kept.
	must(east, `UPDATE accounts SET name = 'Ann Lee' WHERE id = 'a1'`)
	must(west, `UPDATE accounts SET city = 'Bergen' WHERE id = 'a1'`)

	// 2. The same column: the later write wins.
	must(east, `UPDATE accounts SET city = 'Cusco' WHERE id = 'a2'`)
	time.Sleep(10 * time.Millisecond)
	must(west, `UPDATE accounts SET city = 'Quito' WHERE id = 'a2'`)

	// 3. The same unique value twice: the row created first keeps it.
	must(east, `INSERT INTO accounts VALUES('a3', 'cat', 'Cat (east)', NULL)`)
	time.Sleep(10 * time.Millisecond)
	must(west, `INSERT INTO accounts VALUES('a4', 'cat', 'Cat (west)', NULL)`)

	// 4. An order for an account that the other side deletes.
	must(east, `DELETE FROM accounts WHERE id = 'a2'`)
	must(west, `INSERT INTO orders VALUES('o1', 'a2', 'kettle')`)

	fmt.Println("The connection is back.")
	network.HealAll()
	sync()

	show("\nAccounts:", `SELECT id || '  ' || username || '  ' || coalesce(name, '-') || '  ' || coalesce(city, '-') FROM accounts ORDER BY id`)
	show("\nOrders:", `SELECT count(*) || ' orders' FROM orders`)
	show("\nWhat the repairs removed (table rdb_conflicts, on the node that repaired):",
		`SELECT kind || ' in ' || tbl || ' ' || key FROM rdb_conflicts ORDER BY id`)
}
