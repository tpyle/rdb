# Constraints

Unique indexes, foreign keys, `NOT NULL` and `CHECK` are enforced when a
statement runs, against the data the node has. A statement that breaks
one fails as usual; `rdb.IsConstraintError(err)` recognises the error.

What a node cannot know is what other nodes are doing at the same moment.
Two writes can each be valid where they are made and break a constraint
together. When such writes meet, the node that notices repairs the data
by a fixed rule, and the repair travels to the other nodes like any other
change.

## Unique values

Two nodes insert different rows with the same unique value:

| Node A | Node B |
|---|---|
| `INSERT INTO users VALUES('u1', 'cat')` | `INSERT INTO users VALUES('u2', 'cat')` |

The row that was created first keeps the value. The other row is removed.

If your program must not lose such a row, give it a way to notice (see
below) and to ask the user for another value. Or make the value part of
the primary key: rows with the same key are merged rather than removed.

A program that swaps the unique values of two rows should do it in two
transactions; inside one transaction other nodes can mistake the swap for
a clash.

## Foreign keys

One node deletes a row while another inserts a row that refers to it:

| Node A | Node B |
|---|---|
| `DELETE FROM users WHERE id = 'u1'` | `INSERT INTO posts VALUES('p1', 'u1', ...)` |

The delete stands, and the foreign key's `ON DELETE` action is applied to
the row that refers to it:

| `ON DELETE` | What happens to the row |
|---|---|
| `CASCADE` | It is removed |
| `SET NULL` | Its reference is set to `NULL` |
| `SET DEFAULT` | Its reference is set to the column's default |
| `RESTRICT`, `NO ACTION` or nothing | It is removed |

## Other constraints

A row that breaks `NOT NULL` or `CHECK` after its columns are merged is
removed. This is rare: it takes a constraint that spans several columns
and nodes changing those columns at the same time.

## Finding out

Every repair is recorded on the node that made it:

```sql
SELECT at, tbl, key, kind, detail, data FROM rdb_conflicts ORDER BY id;
```

| Column | Content |
|---|---|
| `at` | When, in milliseconds since 1970 |
| `tbl` | The table of the row |
| `key` | The row's primary key, as JSON |
| `kind` | `unique`, `foreign_key` or `constraint` |
| `detail` | What happened |
| `data` | The row's values before the repair, as JSON |

`rdb_conflicts` is an ordinary local table. Delete from it what you no
longer need.

To react at once, register a handler:

```go
rdb.WithConflictHandler(func(c rdb.Conflict) {
	log.Printf("%s %v was repaired: %s", c.Table, c.Key, c.Detail)
})
```

A repair is reported on the node that made it, which is not always the
node that wrote the row. If the user who wrote the row must be told, keep
the record in a replicated table of your own from within the handler.
