# How conflicts are settled

Two nodes are in conflict when both change the same row before either has
heard of the other's change. rdb settles every conflict by fixed rules, so
that all nodes arrive at the same data no matter in which order the
changes reach them. Nothing is asked of your program.

## Columns: the last write wins

Each column of a row is settled on its own.

| Node A | Node B | Result everywhere |
|---|---|---|
| sets `name` | sets `city` | both changes are kept |
| sets `city = 'Oslo'` at 10:00:01 | sets `city = 'Lima'` at 10:00:02 | `Lima` |

"Last" is decided by a clock that combines the time of day with a
counter. Nodes should keep their clocks set by a time service such as
NTP. A node whose clock runs ahead would win conflicts it should lose, so
changes dated more than a minute into the future are refused until the
clock is fixed (`rdb.WithMaxClockDrift` changes the limit).

## Rows: delete wins over a concurrent change

| Node A | Node B | Result everywhere |
|---|---|---|
| deletes the row | changes a column | the row is deleted |
| deletes the row | deletes the row | the row is deleted |
| deletes the row, later inserts it again | changes a column of the old row | the new row, without B's change |

Inserting a row again after deleting it starts a new life for it. Changes
aimed at its earlier life are dropped.

Two nodes that insert a row with the same primary key are treated as
having written the same row: the columns are merged as above. Keys from
`rdb.NewID()` never coincide.

## Counters

"The last write wins" loses updates when two nodes add to a number at the
same time. Declare the column a counter instead:

```go
rdb.WithTable("pages", rdb.Counter("views"))
```

```sql
UPDATE pages SET views = views + 1 WHERE path = '/home'
```

Now additions and subtractions made on different nodes all count. The
column must be `INTEGER NOT NULL`.

Setting a counter to a fixed value (`SET views = 0`) is recorded as
adding the difference from what the node sees, so it is exact only if no
other node changes the counter at the same time.

## Merge functions

For anything else, supply a function that combines two values:

```go
// Keep the larger number.
func largest(local, remote any) any {
	a, _ := local.(int64)
	b, _ := remote.(int64)
	if b > a {
		return remote
	}
	return local
}

rdb.WithTable("players", rdb.Merge("high_score", largest))
```

Values arrive as `nil`, `int64`, `float64`, `string` or `[]byte`.

The function must give the same answer on every node, whatever order the
values meet in. That means it must be:

| Rule | Meaning |
|---|---|
| Deterministic | The same inputs always give the same result |
| Commutative | `f(a, b)` equals `f(b, a)` |
| Associative | `f(f(a, b), c)` equals `f(a, f(b, c))` |
| Idempotent | `f(a, a)` equals `a` |

The larger of two numbers and the union of two sets obey these rules.
"Add the two numbers" does not (use a counter), and neither does "prefer
the local value".

Check your function in a unit test:

```go
if err := rdbtest.CheckMerge(largest, nil, int64(1), int64(2), int64(7)); err != nil {
	t.Fatal(err)
}
```

A write on a node goes through the function too, together with the value
the column holds. So a column with `largest` can only grow, and a set
merged by union can only gain members. To start over, delete the row and
insert it again.

Every node must be given the same counters and merge functions.

## Transactions

A transaction is all-or-nothing on its node, and its changes reach every
other node together. It cannot see or wait for transactions on other
nodes, so the rules above apply to each of its changes. See
[Limits](Limits.md).
