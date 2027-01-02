# AGENTS.md

Notes for agents and maintainers working on rdb. `CLAUDE.md` is a symlink
to this file. Keep it current when you change or discover something that
the next person would want to know.

## What this is

rdb is an embeddable relational database for Go: SQLite (pure Go, via
`modernc.org/sqlite`) plus multi-writer replication between the instances
of a program. Every node is a full replica, accepts writes locally, and
merges changes from the others with deterministic rules. The public
interface is `database/sql`. Module `github.com/tpyle/rdb`, MIT, no cgo.

Its sibling `../msql` makes the opposite trade (SQLite + Raft, one
leader). Conventions (CI, options style, discovery interface, wiki layout)
are shared with it on purpose.

## Layout

| Path | Purpose |
|---|---|
| `rdb.go` | `Open`, `DB`, `Status`, `WaitSynced`, `Forget`, `Conflict` |
| `options.go` | All `With...` options, `Transport`, `MergeFunc`, `Counter`, `Merge` |
| `driver.go` | `database/sql/driver` glue over the store |
| `migrations.go`, `errors.go`, `id.go`, `doc.go` | Migration type, sentinel errors, UUIDv7 `NewID`, package docs |
| `discovery/` | `Discoverer`, `Static`, `DNS`, `Func` (same shape as msql's) |
| `rdbtest/` | In-memory `Network`, `Cluster`, `CheckMerge` for users' tests |
| `internal/hlc/` | Hybrid logical clock (48-bit ms, 16-bit counter), injectable time |
| `internal/change/` | Wire types (`Row`, `Cell`, `Stamp`, `Batch`) and binary codec, fuzzed |
| `internal/schema/` | Introspection, validation, clock tables, capture triggers |
| `internal/store/` | One node's database: connections, statement routing, migrations, change log (`changelog.go`), extract, apply (merge + constraint repair), peer positions, tombstone cleanup, crash recovery |
| `internal/replica/` | Connections between nodes: reader and sender sessions, discovery loop, `WaitSynced`, housekeeping; wire frames in `wire.go` |
| `internal/transport/` | TCP/TLS transport and the in-memory network |
| `examples/` | `single`, `mesh`, `conflicts`, `counter`, `service` (HTTP, Dockerfile, compose) |
| `wiki/` | User documentation, published to the GitHub wiki by `.github/workflows/wiki.yaml` |
| `go.sh` | Runs Go in a container, see below |

## Running things

The host Go is too old; everything runs in podman through `./go.sh`:

```sh
./go.sh go test ./...                      # CGO_ENABLED=0
CGO=1 ./go.sh go test -race ./...          # the race detector needs cgo
./go.sh go test ./internal/store -seeds 400          # more convergence seeds
./go.sh go test ./internal/store -seed 377 -run TestConvergence   # replay one
./go.sh go test -run xxx -bench . .        # benchmarks against plain SQLite
./go.sh sh -c 'gofmt -l . ; go vet ./...'
```

- `go.sh` sets `TMPDIR=/src/.tmp`. SQLite on the container's own `/tmp`
  (fuse overlay) is several times slower and makes benchmarks meaningless.
  `.tmp/` is git-ignored; clean it out now and then.
- `GOTOOLCHAIN=auto` is set because the image may lag behind `go.mod`.
- Lint as CI does:
  `podman run --rm -v "$PWD":/src:z -v gomodcache:/go/pkg/mod -w /src -e GOTOOLCHAIN=auto -e GOFLAGS=-buildvcs=false docker.io/golangci/golangci-lint:v2.16.0 golangci-lint run ./...`
  The default linters include `errcheck` for tests and examples too.
- Commits are signed with a hardware key. Stage changes and hand the
  user a commit command; never commit.

## How it works

### Storage and statements

- One write connection (behind a channel semaphore) and a pool of
  `query_only` read connections, all raw driver connections with a
  prepared-statement cache. VFS `unix-excl`, WAL, `synchronous=NORMAL`.
- No SQL parser. `Query` runs on a read connection first and is rerun on
  the write connection if SQLite says the statement writes
  (`SQLITE_READONLY`). `checkStatement` refuses transaction control,
  schema changes and connection-level statements by their first keyword.
- Sequence numbers (`seq`) number the write transactions of a node. They
  are reserved in chunks of 1024 in `__rdb_meta`, so after a crash the
  node continues above anything it handed out.
- `seq` is published in `unlock`, after the commit is visible to readers.
  SQLite's commit hook fires before that; publishing there lets a
  concurrent `Extract` skip a transaction for good.

### Change capture

- Each replicated table `T` has a clock table `T__rdb_clock` with one
  row per data row: the key, `__cl` (causal length: odd alive, even
  deleted), the row's creation stamp `__h`/`__s`, the sequence number of
  its last change `__v`, and per data column `c__h`, `c__s`, `c__v`. Site numbers are local: 0 is the zero site (rows from
  migrations), 1 is this node, others are assigned in `__rdb_sites`.
- TEMP triggers on the write connection fill the clock rows, calling Go
  SQL functions `rdb_hlc()`, `rdb_seq()`, `rdb_mark()`, `rdb_skip()`,
  `rdb_applying()`, `rdb_floor()`, `rdb_key()`, `rdb_merge()`. The counter
  and merge triggers are off while remote changes are applied. The
  triggers that stamp clock rows stay on, so that repairs and foreign key
  actions are recorded as local writes; `Apply` skips them only for the
  one statement that writes the row it is merging (`execQuiet`,
  `rdb_skip(table number)`), and then writes that clock row itself. A
  table with a foreign key to itself is never skipped, because such a
  statement can change other rows of the same table.
- Change log (`changelog.go`): "which rows changed after sequence number
  n" has no index on `__v`. An index cost two extra page writes per
  commit, which made a single-row update about twice as slow as plain
  SQLite. Instead `rdb_mark()` notes each changed row in memory. The
  list is appended to per-table log tables `T__rdb_log(v, key)` in one
  transaction per 2048 entries (in `unlock`) and at close. `Extract`
  serves readers that are close behind from memory and others from the
  log tables, never both in one call. A log entry counts only if the
  clock row still has that `__v`; `CompactLog` (run by housekeeping)
  deletes the rest. After an unclean stop the missing entries are
  restored by scanning the clock tables (`rebuildLog`). Writing out
  2048 entries takes about 2 ms (up to 7 ms measured), paid by the
  write that fills the list; WAL checkpoints cause stalls of the same
  size.
- `Extract` starts its read transaction while it holds the write lock
  for a moment, so the transaction sees exactly the commits up to the
  sequence number the batch is cut at. Without that a row changed by a
  commit in between is left out as too new while the batch still counts
  as complete, and the row's earlier changes are never sent. `Extract`
  has its own two read connections so that waiting for the write lock
  cannot starve callers' queries. `recursive_triggers` is on so that `INSERT OR REPLACE` counts
  as delete plus insert.
- One wide clock row per data row was chosen by benchmark: a clock row
  per cell cost about 4x on writes, this costs about 1.5x.

### Merge

- Cell: within the same causal length the greater `(h, site)` wins. A
  higher causal length wins the whole row.
- Counters keep per-site positive and negative totals in `__rdb_counter`,
  merged by per-site max. Columns with a merge function store
  `fn(local, remote)`. For both, the stamp works as a content ID: equal
  content has equal stamps on all nodes, new merged content gets a new
  local stamp. Local writes to a merge column go through the function too
  (trigger `mrg`), otherwise nodes diverge.
- `rdb_floor()`: when tombstones are dropped, the highest dropped causal
  length is kept as a floor (also passed between nodes), and new rows
  start above it. Without it a row that is inserted again after its
  tombstone was dropped would lose to tombstones still held elsewhere.

### Constraint repair (in `Apply`)

- `PRAGMA defer_foreign_keys = ON` expires every cached statement on the
  connection (any flag pragma does), so the next use of each statement,
  local writes included, is compiled again: tens of microseconds with
  the triggers. A batch therefore runs first with immediate foreign key
  checks; only if one fails is it rolled back and run again with the
  checks deferred, and a third time checking every row if the commit
  still fails. `repairable` decides whether a constraint error is
  repaired in place or ends the run.
- Statements for merging are built once per table (`prepareSQL`) or
  cached per set of columns (`adoptSQL`, `cellSQL`). Statements in
  `Apply` and `Extract` run with a context that cannot be cancelled,
  because the SQLite driver starts a goroutine per statement otherwise;
  the caller's context is checked between rows.

- Unique clash: the row created first (creation stamp, ties by key)
  keeps the value, the other row is removed.
- Child of a missing parent: the foreign key's `ON DELETE` action; rows
  with `RESTRICT`/`NO ACTION` are removed. The sender includes parents
  that changed later than the batch (`withParents`), so a parent missing
  on the receiver always means "deleted".
- Other constraint failures remove the row.
- Repairs are local writes, captured by the triggers and replicated.
  They are recorded in `rdb_conflicts` and passed to the handler on the
  node that made them.

### Replication

- Every node dials every other. On a connection the dialer reads the
  other node's stream: rows ordered by `__v`, after a cursor. There are
  no per-origin version vectors; a node's stream carries everything it
  holds, whoever wrote it.
- Per upstream a reader keeps `cursor`, `base` (a point reached at the
  head of the stream; cells are filtered by `c__v > base`) and `mark`
  (time up to which it holds all of that node's own writes; only
  reported with head batches).
- To avoid sending what the reader has, the sender skips cells the reader
  wrote itself and cells at or below the reader's mark for their origin.
  Changes that a node only passes on are held back for `RelayDelay` to
  give the origin time to deliver them first.
- A reader at the head of a stream inherits the sender's positions on
  third nodes (`PeerUpdate.Inherit`). That is how a new node avoids
  reading everything N times.
- Schema skew: a node does not read from a node with a newer schema
  (`ErrNewerSchema`); the other direction works. Different migration
  hashes at the same version refuse each other.
- Housekeeping (`Replica.Clean`): drops tombstones up to what every known
  node had confirmed at the previous round, and forgets nodes not seen
  for `Retention`. A forgotten node is refused with `ErrStale`.
- Crash recovery (`internal/store/recover.go`): a `clean` flag in
  `__rdb_meta` is cleared (with a forced sync) on open and set on close.
  After an unclean stop the node reports the time of its last surviving
  own write in its marks, under its own site, until it has read each
  peer to the head; senders then send its own later writes back. Lost
  writes are always a suffix of the commits, and the cursors fall back
  with them, which is why reading on from the stored cursors is enough.
- Connection timeouts: the sender pings from its own goroutine, because
  collecting a large batch can take longer than the reader waits. Sender
  writes have no deadline after the subscribe frame; a reader busy
  applying does not read, and a dead reader is noticed when its
  confirmations stop. Reads use a deadline per read call (`patient`), so
  a large frame on a slow link gets through as long as data arrives.
- A reader stores a position only together with the rows it came with,
  or later if it came with no rows. A position must never be stored
  after applying its rows failed; the rows would be skipped for good.
- `WaitSynced` uses a generation counter: it forces a discovery round and
  a connection attempt to every peer, then waits for each connected
  upstream to echo the generation (sent in acks, returned in pings once
  the sender has sent everything it had) and for each reader to confirm
  this node's `seq`.

## Differences from the original plan

Recorded because the plan document describes an earlier design:

- Per-node sequence streams with cursor/base/mark replaced per-origin
  version vectors and the `__rdb_seen` table.
- No `__rdb_pending`: FK closure on the sender and the schema-skew rule
  made parking unnecessary.
- No `VACUUM INTO` bootstrap: a new node streams from zero.
- `internal/merge`, `internal/repair`, `internal/seen` and
  `internal/sync` became `internal/store` (extract, apply, repair) and
  `internal/replica`; `internal/memtransport` is part of
  `internal/transport`.

## Known limits worth remembering

- Swapping the unique values of two rows within one transaction can be
  taken for a clash by other nodes.
- A conflict is reported on the node that repairs it, not necessarily
  the one that wrote the row.
- Merge-function columns only move one way.
- Tombstone cleanup assumes a full mesh: a node only drops tombstones
  that every node it knows has confirmed.
- A transaction keeps about a hundred bytes in memory per row it
  changes until its change log entries are written, and is sent to other
  nodes as one batch.
- The first open after an unclean stop scans every clock table.
- Restoring an old copy of a directory under a running cluster can bring
  back rows whose tombstones were already dropped. The wiki tells users
  to start such a node empty instead.

## Testing notes

- The compose stack in `examples/service` runs under podman with
  `podman-compose` (`pip install podman-compose` in a virtual
  environment; it is not installed on the host). podman builds images
  in OCI format, which drops the Dockerfile's `HEALTHCHECK`, so the
  compose file repeats it. Checked by hand: replication, likes from two
  nodes, stop/start, and `podman kill -s KILL` followed by a start.

- `internal/store/converge_test.go` is the main safety net: random
  operations on several stores with random sync order, checked for equal
  data, equal clock tables and intact constraints. Every divergence found
  so far was first seen there; run many seeds after touching merge,
  extract or apply.
- `internal/replica` tests run real stores on the in-memory network.
  Wait with `settle`/`waitFor`, never with fixed sleeps.
- Test helpers that share state with replica goroutines need locks; the
  race detector is part of CI.
- `smallLog` in the store tests makes a node write its change log after
  a few entries, which is the only way small tests reach the log tables.
  The convergence test does that for half of its nodes.
- When a test covers a bug in replication, check that it fails without
  the fix. Several bugs here only showed with concurrent writers.

## Conventions

- Comments describe what the code does now, not how it got there.
- No emojis; plain ASCII in code and logs.
- User-facing text (errors, wiki, README) uses plain words: "node",
  "change", "repair". Avoid CRDT jargon there.
- Standard library first. The only dependency is `modernc.org/sqlite`
  (BSD-3). No copyleft dependencies.
- The public API follows semantic versioning. The wire protocol has a
  version byte in `hello` (`protocolVersion`) and in the batch codec.
