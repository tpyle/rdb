# Limits

rdb trades a single global order of events for writes that are local and
always available. These are the consequences. None of them is hidden by
the library; plan for them.

## A write can be undone by a write from elsewhere

- The last write to a column wins; the earlier one is gone.
- A row can be removed by a repair if another node took its unique value
  first, or deleted the row it refers to. See [Constraints](Constraints.md).

A node only knows its own copy. `INSERT` succeeding means the row is
valid there and then.

## No transactions across nodes

A transaction is atomic and isolated on its node. Two transactions on
different nodes do not see each other, so a rule like "the balance never
goes below zero" can be kept by each and broken by both together. Keep
such rules out of rdb, or route all writes that touch them through one
node.

## Reads can be behind

A node shows what it has. A write made elsewhere a moment ago may not
have arrived yet. A node always sees its own writes.

## Clocks matter

Which write is "last" depends on the nodes' clocks. With clocks kept by a
time service the error is a few milliseconds, which only matters for
writes that close together. A clock that is far ahead is refused rather
than trusted.

## Merge functions cannot take things away

A column with a merge function only moves one way, because the function
must give the same result in any order. A set merged by union cannot lose
a member. Model removal explicitly (a second set of removed members) or
use a row per member, which can be deleted.

## Counters and fixed values

Setting a counter to a fixed value is recorded as the difference from
what the node sees. Concurrent changes from other nodes are added on top.

## Size and shape of a cluster

- Every node holds all the data. There is no sharding.
- Every node connects to every other node. That suits a handful to a few
  dozen nodes, not hundreds.
- One write transaction runs at a time on a node, as in SQLite.

## Very large transactions

A node keeps a short note in memory for every row a transaction changes,
roughly a hundred bytes each, until the transaction has committed and
the notes were written out. A transaction that changes millions of rows
therefore needs a few hundred megabytes for a moment. It also travels to
the other nodes in one piece. Split bulk loads into transactions of some
thousand rows where you can.

## Power failures

By default a commit does not wait for the disk, so a node whose machine
loses power can lose its last few transactions. When it starts again it
notices, and gets back from the other nodes whatever they had already
read. Transactions that no other node had read are gone. The first
start after such a stop, or after the program was killed, also reads
through every table once, which takes a moment on a large database. Use
`rdb.WithFullSync()` where that is not acceptable; writes then take as
long as the disk needs to confirm them.

## Deleted rows leave a trace for a while

A node keeps a small record of each deleted row until every node it knows
has confirmed the deletion. A node that is away keeps these records alive
on the others until it returns or is dropped.

## Schema changes are additive

Dropping or renaming tables and columns needs all nodes stopped together.
See [Schema rules](Schema-Rules.md).

## SQL that is not available

- `CREATE`, `ALTER`, `DROP` outside migrations.
- `PRAGMA`, `ATTACH`, `DETACH`, `VACUUM`.
- `BEGIN`, `COMMIT`, `ROLLBACK`, `SAVEPOINT` as statements.
- Automatic row numbers as primary keys of replicated tables.
- Triggers on replicated tables. A trigger on a table that is not
  replicated is fine, also when it writes to a replicated table.
