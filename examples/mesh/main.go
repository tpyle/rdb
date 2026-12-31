// Command mesh runs three nodes in one process, connected over TCP on
// this machine. Each node writes locally; all of them end up with the
// same rows.
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"sync"
	"time"

	"github.com/tpyle/rdb"
	"github.com/tpyle/rdb/discovery"
)

var migrations = []rdb.Migration{
	{Version: 1, Name: "messages", SQL: `
		CREATE TABLE messages(
			id   TEXT PRIMARY KEY,
			node TEXT NOT NULL,
			body TEXT NOT NULL
		) STRICT, WITHOUT ROWID`},
}

func main() {
	root, err := os.MkdirTemp("", "rdb-mesh-")
	if err != nil {
		log.Fatal(err)
	}
	defer func() { _ = os.RemoveAll(root) }()

	// The nodes find each other through this list. A real deployment
	// would use discovery.Static with fixed addresses, or discovery.DNS.
	var mu sync.Mutex
	var addrs []string
	peers := discovery.Func(func(context.Context) ([]string, error) {
		mu.Lock()
		defer mu.Unlock()
		return append([]string(nil), addrs...), nil
	})

	names := []string{"amsterdam", "boston", "chennai"}
	nodes := make([]*rdb.DB, len(names))
	for i, name := range names {
		node, err := rdb.Open(root+"/"+name,
			rdb.WithMigrations(migrations...),
			rdb.WithListen("127.0.0.1:0"),
			rdb.WithPeers(peers),
		)
		if err != nil {
			log.Fatal(err)
		}
		defer func() { _ = node.Close() }()
		nodes[i] = node
		mu.Lock()
		addrs = append(addrs, node.Addr().String())
		mu.Unlock()
	}

	// Every node writes on its own, without waiting for the others.
	for i, node := range nodes {
		start := time.Now()
		if _, err := node.DB().Exec(`INSERT INTO messages VALUES(?, ?, ?)`,
			rdb.NewID(), names[i], "hello from "+names[i]); err != nil {
			log.Fatal(err)
		}
		fmt.Printf("%-10s wrote locally in %v\n", names[i], time.Since(start).Round(time.Microsecond))
	}

	// Programs normally just keep going; this example waits so that it
	// can show the result.
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	for _, node := range nodes {
		if err := node.WaitSynced(ctx); err != nil {
			log.Fatal(err)
		}
	}

	for i, node := range nodes {
		rows, err := node.DB().Query(`SELECT node, body FROM messages ORDER BY node`)
		if err != nil {
			log.Fatal(err)
		}
		fmt.Printf("\n%s sees:\n", names[i])
		for rows.Next() {
			var from, body string
			if err := rows.Scan(&from, &body); err != nil {
				log.Fatal(err)
			}
			fmt.Printf("  %-10s %s\n", from, body)
		}
		_ = rows.Close()
	}
}
