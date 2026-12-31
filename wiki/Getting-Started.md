# Getting started

## Install

```sh
go get github.com/tpyle/rdb
```

rdb needs Go 1.27 or later and no cgo.

## Open a database

```go
package main

import (
	"log"

	"github.com/tpyle/rdb"
)

func main() {
	node, err := rdb.Open("data",
		rdb.WithMigrations(
			rdb.Migration{Version: 1, Name: "users", SQL: `
				CREATE TABLE users(
					id    TEXT PRIMARY KEY,
					name  TEXT NOT NULL,
					email TEXT UNIQUE
				) STRICT, WITHOUT ROWID`},
		),
	)
	if err != nil {
		log.Fatal(err)
	}
	defer node.Close()

	db := node.DB()
	if _, err := db.Exec(`INSERT INTO users(id, name) VALUES(?, ?)`, rdb.NewID(), "Ann"); err != nil {
		log.Fatal(err)
	}
}
```

`"data"` is a directory that belongs to this node. `node.DB()` is a
`*sql.DB` from the standard library; use it as you would any other.

Tables are created by migrations, never by `CREATE TABLE` at run time.
They must be `STRICT` and have a primary key you choose yourself.
`rdb.NewID()` makes keys that never clash between nodes. The details are
in [Schema rules](Schema-Rules.md).

## Connect nodes

Give every node an address to listen on and a way to find the others:

```go
node, err := rdb.Open("data",
	rdb.WithMigrations(migrations...),
	rdb.WithListen(":7000"),
	rdb.WithPeers(discovery.Static("a.example.com:7000", "b.example.com:7000", "c.example.com:7000")),
	rdb.WithTLS(tlsConfig),
)
```

- Every node should list every node. A node's own address in the list is
  ignored, so all nodes can share one list.
- `discovery.DNS("nodes.internal", 7000)` uses one DNS name that resolves
  to all nodes, such as a Kubernetes headless service.
- `discovery.Func` lets you plug in anything else.
- Use `rdb.WithTLS` whenever the network is not private. See
  [Running it](Operations.md#encryption).

A new node starts with an empty directory and copies the data from the
others. That is all there is to adding one.

## Read and write

Statements run against the local copy and return at local speed.

```go
// A transaction that writes. One of these runs at a time on a node.
tx, err := db.BeginTx(ctx, nil)

// A transaction that only reads. Any number run side by side, and each
// sees the data as it was when it began.
tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
```

A write is visible on its own node at once and on the others a moment
later. If a caller must know that a write has reached the connected
nodes, `node.WaitSynced(ctx)` waits for that. Most programs never need it.

## Statements that are refused

| Statement | Why | Instead |
|---|---|---|
| `BEGIN`, `COMMIT`, `ROLLBACK`, `SAVEPOINT` | Transactions belong to `database/sql` | `db.BeginTx` |
| `CREATE`, `ALTER`, `DROP` | The schema must be the same on all nodes | A migration |
| `PRAGMA`, `ATTACH`, `DETACH`, `VACUUM` | They change how the connection works | Options of `rdb.Open` |

## Testing your program

Package `rdbtest` runs several nodes inside one test, on a network in
memory that can be cut and healed:

```go
func TestTwoNodes(t *testing.T) {
	c := rdbtest.NewCluster(t, 2, rdb.WithMigrations(migrations...))
	c.Nodes[0].DB().Exec(`INSERT INTO users(id, name) VALUES('u1', 'Ann')`)
	if err := c.Settle(context.Background()); err != nil {
		t.Fatal(err)
	}
	// c.Nodes[1] now has the row.
}
```

## Next

- [How conflicts are settled](Conflict-Resolution.md)
- The programs in [examples](https://github.com/tpyle/rdb/tree/trunk/examples)
