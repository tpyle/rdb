# rdb

A relational database that lives inside your Go program and keeps itself
in step across every instance of it, anywhere in the world.

Each instance has all the data in a local SQLite file. Reads and writes
are local, so they are as fast as the disk and keep working when the
network does not. Changes travel to the other instances in the
background, and when two instances change the same data at the same time,
fixed rules settle it the same way everywhere.

- Plain SQL through `database/sql`: tables with typed columns, joins,
  indexes, foreign keys, transactions.
- Every instance accepts writes. There is no leader and no quorum.
- Conflicts are settled per column; counters and your own merge functions
  are available where "the last write wins" is not what you want.
- Pure Go, no cgo. Ships in a static binary or an empty container image.

```go
node, err := rdb.Open("data",
	rdb.WithMigrations(rdb.Migration{Version: 1, Name: "users", SQL: `
		CREATE TABLE users(
			id   TEXT PRIMARY KEY,
			name TEXT NOT NULL
		) STRICT, WITHOUT ROWID`}),
	rdb.WithListen(":7000"),
	rdb.WithPeers(discovery.Static("eu.example.com:7000", "us.example.com:7000")),
)
if err != nil {
	log.Fatal(err)
}
defer node.Close()

db := node.DB() // a *sql.DB
_, err = db.Exec(`INSERT INTO users VALUES(?, ?)`, rdb.NewID(), "Ann")
```

## Install

```sh
go get github.com/tpyle/rdb
```

Requires Go 1.27 or later.

## Is it for you?

rdb chooses fast local writes over a single global order of events. That
suits data that is mostly edited in one place at a time and read
everywhere: profiles, settings, catalogues, content, counters, presence.

It is the wrong tool where two instances must never both succeed, such as
moving money between accounts or selling the last seat. A write that is
valid on its own instance can be undone later when it meets a write from
elsewhere (see [Constraints](wiki/Constraints.md)). For that kind of data
use a database built on consensus.

## How fast is it?

Measured on one machine against plain SQLite set up the same way
(`go test -bench . .`):

| Operation | SQLite | rdb |
|---|---|---|
| Insert one row | 15 µs | 19 µs |
| Insert, 100 rows per transaction | 3.7 µs per row | 5.4 µs per row |
| Update one row | 14 µs | 17 µs |
| Read one row by key | 5.6 µs | 2.2 µs |

Writes cost a quarter to a half more, because every change is also
recorded for the other instances. Reads cost nothing extra. Between two
instances in one process about 90,000 rows per second arrive on the
other side.

## Documentation

- [Getting started](wiki/Getting-Started.md)
- [Schema rules](wiki/Schema-Rules.md)
- [How conflicts are settled](wiki/Conflict-Resolution.md)
- [Constraints](wiki/Constraints.md)
- [Replication](wiki/Replication.md)
- [Running it](wiki/Operations.md)
- [Limits](wiki/Limits.md)

Runnable programs are in [examples/](examples):

| Example | Shows |
|---|---|
| [single](examples/single) | One instance: migrations, a join, a transaction |
| [mesh](examples/mesh) | Three instances over TCP |
| [conflicts](examples/conflicts) | What happens when instances disagree |
| [counter](examples/counter) | Counters and a merge function |
| [service](examples/service) | An HTTP service with a Dockerfile and compose file |

## License

MIT, see [LICENSE](LICENSE).
