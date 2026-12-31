// Package rdb is a relational database that a Go program embeds and that
// replicates itself between the instances of that program.
//
// Every node holds all the data in a local SQLite database. Reads and
// writes are local and never wait for another node: a write commits on the
// node that made it and travels to the others afterwards. When two nodes
// change the same data at the same time, fixed rules decide the outcome,
// the same way on every node, so that all nodes end up with the same data.
//
// # Using it
//
// Open a node, get a [database/sql.DB] from it and use plain SQL:
//
//	db, err := rdb.Open("data",
//		rdb.WithMigrations(rdb.Migration{Version: 1, Name: "users", SQL: `
//			CREATE TABLE users(id TEXT PRIMARY KEY, name TEXT) STRICT, WITHOUT ROWID`}),
//		rdb.WithListen(":7000"),
//		rdb.WithPeers(discovery.Static("eu.example.com:7000", "us.example.com:7000")),
//	)
//	...
//	_, err = db.DB().Exec(`INSERT INTO users VALUES(?, ?)`, rdb.NewID(), "ann")
//
// The schema comes from migrations, which every node runs. Tables must be
// STRICT and have a primary key that does not rely on automatic row
// numbers; [NewID] makes suitable keys.
//
// # How conflicts are settled
//
// Each column of a row is merged on its own: the value written last wins,
// by a clock that combines wall time with a counter. Two nodes changing
// different columns of one row both keep their change. A delete wins over
// a change made at the same time. A column can instead count (see
// [Counter]) or be merged by a function of your own (see [Merge]).
//
// Constraints are checked when a statement runs, on the node that runs
// it. Two nodes can each accept a write that is valid alone but not
// together: the same unique value twice, or a row that refers to a row
// deleted elsewhere. When the changes meet, the node that notices repairs
// the data by a fixed rule: of two rows with the same unique value the
// one created first stays, and a row whose parent is gone is treated as
// the foreign key's ON DELETE action says. What a repair removed is kept
// in the table rdb_conflicts and passed to the handler given with
// [WithConflictHandler].
//
// # What it does not do
//
// There are no transactions that span nodes: a transaction is atomic and
// isolated on its node, and its changes arrive together on the others,
// but it cannot see or wait for concurrent work elsewhere. Programs that
// need one global order of writes should use a database built on
// consensus instead.
package rdb
