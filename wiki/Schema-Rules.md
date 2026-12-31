# Schema rules

## Migrations

The schema is a list of migrations that every node runs:

```go
var migrations = []rdb.Migration{
	{Version: 1, Name: "users", SQL: `CREATE TABLE users(...) STRICT, WITHOUT ROWID`},
	{Version: 2, Name: "user age", SQL: `ALTER TABLE users ADD COLUMN age INTEGER`},
}
```

- `rdb.Open` runs the migrations a node has not run yet, in order of
  `Version`, each in one transaction.
- Once a migration is released, do not change, remove or reorder it. Add a
  new one. A node whose stored migrations differ from the list it is given
  refuses to open (`rdb.ErrMigration`).
- Rows inserted by a migration are part of the schema. Every node gets
  them by running the migration.

## Tables

A replicated table must:

| Rule | Reason |
|---|---|
| Be declared `STRICT` | Column types mean the same on every node |
| Have a primary key | A row is recognised across nodes by its key |
| Not use an `INTEGER PRIMARY KEY` that SQLite numbers by itself | Two nodes would hand out the same number. Use `rdb.NewID()` with a `TEXT` key, or declare the table `WITHOUT ROWID` if you supply the integers yourself |
| Not have columns named `__...`, `...__h`, `...__s` or `...__v` | Reserved for bookkeeping |
| Not be named `rdb_...` or contain `__rdb` | Reserved for bookkeeping |
| Not have triggers | A trigger would run again on every node the change reaches |

`WITHOUT ROWID` is recommended for tables with a `TEXT` or composite key:
it stores the row in the key's index and saves a lookup.

A good default:

```sql
CREATE TABLE orders(
	id       TEXT PRIMARY KEY,           -- rdb.NewID()
	customer TEXT NOT NULL REFERENCES customers(id) ON DELETE CASCADE,
	total    INTEGER NOT NULL DEFAULT 0,
	note     TEXT
) STRICT, WITHOUT ROWID;
```

The primary key of a row does not change in the eyes of the other nodes:
updating it is a delete of the old row and an insert of a new one.

## Changing the schema while nodes are running

Nodes are upgraded one after another, so for a while some run the new
schema and some the old. During that time:

- A node with the old schema stops reading from nodes with the new one
  (they may send columns it does not know) and resumes once it is
  upgraded. It reports `rdb.ErrNewerSchema` in its status meanwhile.
- A node with the new schema keeps reading from nodes with the old one.

For that to work, a migration may:

- add a table,
- add a column that is nullable or has a default,
- add an index.

Dropping or renaming tables and columns, or changing a column's type,
needs all nodes to be stopped together. A unique index added to existing
data can meet rows that break it; see [Constraints](Constraints.md).

## Tables that are not replicated

```go
rdb.WithLocalTable("cache", "sessions")
```

Each node has its own rows in a local table, and the rules above do not
apply to it. A local table may refer to a replicated one if its foreign
key says `ON DELETE CASCADE`, `SET NULL` or `SET DEFAULT`. A replicated
table may not refer to a local one.

## Foreign keys

Foreign keys are enforced. `ON DELETE CASCADE`, `SET NULL` and
`SET DEFAULT` also decide what happens to a row whose parent was deleted
on another node; see [Constraints](Constraints.md).
