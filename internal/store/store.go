// Package store is the node-local engine: it owns the SQLite database,
// runs the caller's SQL, records every local write with a timestamp and a
// sequence number, hands out the changes since a sequence number, and
// merges changes from other nodes.
//
// All writes go through one connection, guarded by a lock. Each write
// transaction gets the next local sequence number and one timestamp;
// triggers store both in the clock tables (see package schema). Reads use
// a pool of read-only connections.
package store

import (
	"context"
	"crypto/rand"
	"database/sql/driver"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"modernc.org/sqlite"

	"github.com/tpyle/rdb/internal/change"
	"github.com/tpyle/rdb/internal/hlc"
	"github.com/tpyle/rdb/internal/schema"
)

// Errors returned by the store.
var (
	ErrClosed       = errors.New("store: closed")
	ErrTxControl    = errors.New("store: transaction statements are not allowed here; use a transaction of database/sql")
	ErrSchemaChange = errors.New("store: schema changes are only allowed in migrations")
	ErrNotAllowed   = errors.New("store: statement is not allowed")
	ErrTxAborted    = errors.New("store: the transaction was rolled back by a failed statement")
	ErrClockDrift   = errors.New("store: changes carry a timestamp too far in the future")
	ErrSchema       = errors.New("store: changes refer to a table or column this node does not have")
	ErrMigration    = errors.New("store: applied migrations differ from the ones given")
)

// extractConns is the number of read connections kept for Extract.
const extractConns = 2

// seqChunk is how many sequence numbers are reserved on disk at a time.
// After a restart numbering continues past the reservation, so a number is
// never used twice even though most transactions do not store it.
const seqChunk = 1024

// MergeFunc combines the local and the remote value of a column. It must
// be deterministic, commutative, associative and idempotent.
type MergeFunc func(local, remote any) any

// Options configure a store.
type Options struct {
	// Dir is the directory that holds the database file.
	Dir string
	// Clock issues timestamps. Nil means a clock on the system time.
	Clock *hlc.Clock
	// ReadConns is the number of read connections; 0 picks a default.
	ReadConns int
	// FullSync makes every commit wait for the disk.
	FullSync bool
	// Local lists tables that are not replicated.
	Local []string
	// Counters lists, per table, the columns that merge as counters.
	Counters map[string][]string
	// Mergers holds custom merge functions per table and column.
	Mergers map[string]map[string]MergeFunc
	// OnConflict is called, after the transaction that repaired it has
	// committed, for every row removed or changed by a repair.
	OnConflict func(Conflict)
	// MaxDrift bounds how far in the future the timestamps of incoming
	// changes may lie; 0 means one minute.
	MaxDrift time.Duration
	// Migrations are the schema migrations in order; each may hold
	// several statements.
	Migrations []string
}

// Store is an open database. It is safe for concurrent use.
type Store struct {
	opts  Options
	clock *hlc.Clock
	site  change.SiteID

	// wsem holds a token while the write connection is in use.
	wsem chan struct{}
	wc   *conn
	// The fields below belong to whoever holds the write connection.
	reserved uint64
	// last is the sequence number of the last commit. It runs ahead of
	// seq between a commit and the release of the write connection:
	// SQLite reports a commit before readers can see it, and seq must
	// never name a transaction that a reader cannot see yet.
	last     uint64
	txSeq    uint64
	txH      hlc.Timestamp
	applying bool
	// pend lists the rows changed by the current transaction, done
	// those of the transactions committed since the connection was
	// taken. See changelog.go.
	pend, done []touch
	// fkRetries counts the batches that had to run again with foreign
	// key checks put off to the commit.
	fkRetries int
	// skip is the number of the table whose triggers stay quiet for the
	// statement at hand, or -1.
	skip int

	readers chan *conn
	nread   int
	// extractors are read connections for Extract alone. Extract waits
	// for the write connection while it holds one, which must not keep
	// the callers' queries from getting a connection.
	extractors chan *conn

	// seq is the sequence number of the last committed write transaction.
	seq atomic.Uint64
	// floor is an even number at least as great as the causal length of
	// every deleted row whose clock row this node, or a node it has read
	// from, has dropped. New rows start above it.
	floor atomic.Uint64

	// logMu guards the list of recent changes. tail holds, in order, the
	// entries of every committed change after sequence number tailFrom;
	// its first flushedN entries are in the log tables as well. Only the
	// holder of the write connection changes these fields.
	logMu    sync.Mutex
	tail     []touch
	tailFrom uint64
	flushedN int
	// flushAt and keepFlushed are the limits described in changelog.go.
	flushAt, keepFlushed int

	mu      sync.Mutex
	changed chan struct{} // closed and replaced when seq advances
	closed  bool
	acked   map[change.SiteID]uint64
	// forgotten holds the nodes that Forget was called for.
	forgotten map[change.SiteID]bool
	// recovering is set after the node was not closed properly, see
	// recover.go. recoverLimit is then the time of the last write of
	// its own that it still holds, and recovered the nodes it has read
	// to the end since.
	recovering   bool
	recoverLimit uint64
	recovered    map[change.SiteID]bool
	fullSync     bool

	sitesMu sync.RWMutex
	siteOrd map[change.SiteID]int64
	siteIDs []change.SiteID

	tables        map[string]*table // by lower case name
	order         []*table
	schemaVersion int
	schemaHash    string
	// migrated is set when a migration ran while opening.
	migrated bool
}

// systemDDL creates the bookkeeping tables.
var systemDDL = []string{
	`CREATE TABLE IF NOT EXISTS __rdb_meta(k TEXT PRIMARY KEY, v ANY) STRICT, WITHOUT ROWID`,
	`CREATE TABLE IF NOT EXISTS __rdb_sites(ord INTEGER PRIMARY KEY, id BLOB NOT NULL UNIQUE) STRICT`,
	`CREATE TABLE IF NOT EXISTS __rdb_peers(site INTEGER PRIMARY KEY,
		cursor INTEGER NOT NULL DEFAULT 0, base INTEGER NOT NULL DEFAULT 0, mark INTEGER NOT NULL DEFAULT 0,
		acked INTEGER NOT NULL DEFAULT 0, seen INTEGER NOT NULL DEFAULT 0) STRICT`,
	`CREATE TABLE IF NOT EXISTS rdb_conflicts(id INTEGER PRIMARY KEY, at INTEGER NOT NULL,
		tbl TEXT NOT NULL, key TEXT NOT NULL, kind TEXT NOT NULL, detail TEXT NOT NULL, data TEXT NOT NULL) STRICT`,
	`CREATE TABLE IF NOT EXISTS __rdb_forgotten(site INTEGER PRIMARY KEY) STRICT`,
	`CREATE TABLE IF NOT EXISTS __rdb_recovered(site INTEGER PRIMARY KEY) STRICT`,
	schema.CounterDDL,
}

func dsn(path string, readOnly, fullSync bool) string {
	q := url.Values{}
	q.Add("_pragma", "journal_mode(WAL)")
	if fullSync {
		q.Add("_pragma", "synchronous(FULL)")
	} else {
		q.Add("_pragma", "synchronous(NORMAL)")
	}
	q.Add("_pragma", "foreign_keys(ON)")
	q.Add("_pragma", "busy_timeout(10000)")
	if readOnly {
		q.Add("_pragma", "query_only(ON)")
	} else {
		// The triggers of package schema need this.
		q.Add("_pragma", "recursive_triggers(ON)")
	}
	if exclusiveVFS != "" {
		q.Set("vfs", exclusiveVFS)
	}
	return "file:" + (&url.URL{Path: path}).EscapedPath() + "?" + q.Encode()
}

// Open opens the database in opts.Dir, creating it if needed, applies
// pending migrations and prepares every replicated table for change
// tracking.
func Open(ctx context.Context, opts Options) (*Store, error) {
	if err := os.MkdirAll(opts.Dir, 0o700); err != nil {
		return nil, err
	}
	dir, err := filepath.Abs(opts.Dir)
	if err != nil {
		return nil, err
	}
	path := filepath.Join(dir, "rdb.db")
	s := &Store{
		opts:      opts,
		clock:     opts.Clock,
		wsem:      make(chan struct{}, 1),
		changed:   make(chan struct{}),
		acked:     make(map[change.SiteID]uint64),
		forgotten: make(map[change.SiteID]bool),
		recovered: make(map[change.SiteID]bool),
		fullSync:  opts.FullSync,
		siteOrd:   make(map[change.SiteID]int64),
		skip:      -1,

		flushAt:     defaultFlushAt,
		keepFlushed: defaultKeepFlushed,
	}
	if s.clock == nil {
		s.clock = hlc.New(nil)
	}
	if s.opts.MaxDrift <= 0 {
		s.opts.MaxDrift = time.Minute
	}

	s.wc, err = openConn(s.writeDriver(), dsn(path, false, opts.FullSync))
	if err != nil {
		return nil, err
	}
	if err := s.init(ctx); err != nil {
		_ = s.wc.close()
		return nil, err
	}
	s.seq.Store(s.last)
	s.tailFrom = s.last

	s.nread = opts.ReadConns
	if s.nread <= 0 {
		s.nread = min(max(runtime.GOMAXPROCS(0), 2), 16)
	}
	s.readers = make(chan *conn, s.nread)
	rdrv := &sqlite.Driver{}
	for i := 0; i < s.nread; i++ {
		rc, err := openConn(rdrv, dsn(path, true, opts.FullSync))
		if err != nil {
			_ = s.Close()
			return nil, err
		}
		s.readers <- rc
	}
	s.extractors = make(chan *conn, extractConns)
	for i := 0; i < extractConns; i++ {
		rc, err := openConn(rdrv, dsn(path, true, opts.FullSync))
		if err != nil {
			_ = s.Close()
			return nil, err
		}
		s.extractors <- rc
	}
	return s, nil
}

// writeDriver returns a driver whose connections define the SQL functions
// the triggers call and report commits and rollbacks to the store.
func (s *Store) writeDriver() *sqlite.Driver {
	drv := &sqlite.Driver{}
	fn := func(name string, nargs int32, f func(args []driver.Value) (driver.Value, error)) {
		drv.MustRegisterScalarFunction(name, nargs, func(_ *sqlite.FunctionContext, args []driver.Value) (driver.Value, error) {
			return f(args)
		})
	}
	fn("rdb_seq", 0, func([]driver.Value) (driver.Value, error) {
		s.stamp()
		return int64(s.txSeq), nil
	})
	fn("rdb_mark", -1, func(args []driver.Value) (driver.Value, error) {
		s.stamp()
		if n, ok := args[0].(int64); ok && n >= 0 && int(n) < len(s.order) {
			pk := make([]any, len(args)-1)
			for i, a := range args[1:] {
				pk[i] = copyValue(a)
			}
			s.pend = append(s.pend, touch{v: s.txSeq, t: s.order[n], pk: pk})
		}
		return int64(s.txSeq), nil
	})
	fn("rdb_hlc", 0, func([]driver.Value) (driver.Value, error) {
		s.stamp()
		return int64(s.txH), nil
	})
	fn("rdb_floor", 0, func([]driver.Value) (driver.Value, error) {
		return int64(s.floor.Load()), nil
	})
	fn("rdb_applying", 0, func([]driver.Value) (driver.Value, error) {
		if s.applying {
			return int64(1), nil
		}
		return int64(0), nil
	})
	fn("rdb_skip", 1, func(args []driver.Value) (driver.Value, error) {
		if n, _ := args[0].(int64); s.skip >= 0 && n == int64(s.skip) {
			return int64(1), nil
		}
		return int64(0), nil
	})
	fn("rdb_key", -1, func(args []driver.Value) (driver.Value, error) {
		pk := make([]any, len(args))
		for i, a := range args {
			pk[i] = a
		}
		return change.EncodeKey(pk)
	})
	fn("rdb_merge", 4, func(args []driver.Value) (driver.Value, error) {
		tbl, _ := args[0].(string)
		col, _ := args[1].(string)
		if t := s.tables[strings.ToLower(tbl)]; t != nil {
			if i, ok := t.dataIdx[col]; ok && t.mergers[i] != nil {
				return normalize(t.mergers[i](copyValue(args[2]), copyValue(args[3]))), nil
			}
		}
		return args[3], nil
	})
	drv.RegisterConnectionHook(func(ec sqlite.ExecQuerierContext, _ string) error {
		c, ok := ec.(interface {
			RegisterCommitHook(sqlite.CommitHookFn)
			RegisterRollbackHook(sqlite.RollbackHookFn)
		})
		if !ok {
			return errors.New("store: the SQLite driver does not report commits")
		}
		c.RegisterCommitHook(func() int32 {
			if s.txSeq != 0 {
				s.last = s.txSeq
				s.txSeq = 0
			}
			s.done = append(s.done, s.pend...)
			s.pend = s.pend[:0]
			return 0
		})
		c.RegisterRollbackHook(func() {
			s.txSeq = 0
			s.pend = s.pend[:0]
		})
		return nil
	})
	return drv
}

// stamp gives the current write transaction its sequence number and
// timestamp on first use.
func (s *Store) stamp() {
	if s.txSeq == 0 {
		s.txSeq = s.last + 1
		s.txH = s.clock.Now()
	}
}

// init creates the bookkeeping tables, loads or creates the node's
// identity and prepares the schema.
func (s *Store) init(ctx context.Context) error {
	for _, ddl := range systemDDL {
		if err := s.wc.run(ctx, ddl); err != nil {
			return err
		}
	}
	rows, err := s.wc.all(ctx, `SELECT k, v FROM __rdb_meta`)
	if err != nil {
		return err
	}
	meta := map[string]any{}
	for _, r := range rows {
		meta[r[0].(string)] = r[1]
	}
	fresh := false
	if id, ok := meta["site"].([]byte); ok && len(id) == len(s.site) {
		copy(s.site[:], id)
	} else {
		fresh = true
		if _, err := rand.Read(s.site[:]); err != nil {
			return err
		}
		if err := s.wc.run(ctx, `INSERT INTO __rdb_meta VALUES('site', ?)`, s.site[:]); err != nil {
			return err
		}
		if err := s.wc.run(ctx, `INSERT INTO __rdb_sites VALUES(?, ?), (?, ?)`,
			schema.SiteZero, make([]byte, len(s.site)), schema.SiteLocal, s.site[:]); err != nil {
			return err
		}
		if err := s.wc.run(ctx, `INSERT INTO __rdb_meta VALUES('seq', 0)`); err != nil {
			return err
		}
	}
	if n, ok := meta["seq"].(int64); ok {
		s.reserved = uint64(n)
		s.last = uint64(n)
		s.seq.Store(uint64(n))
	}
	if n, ok := meta["floor"].(int64); ok {
		s.floor.Store(uint64(n))
	}
	if n, ok := meta["schema"].(int64); ok {
		s.schemaVersion = int(n)
	}
	s.schemaHash, _ = meta["schema_hash"].(string)

	sites, err := s.wc.all(ctx, `SELECT ord, id FROM __rdb_sites ORDER BY ord`)
	if err != nil {
		return err
	}
	for _, r := range sites {
		var id change.SiteID
		copy(id[:], r[1].([]byte))
		ord := r[0].(int64)
		for int64(len(s.siteIDs)) <= ord {
			s.siteIDs = append(s.siteIDs, change.SiteID{})
		}
		s.siteIDs[ord] = id
		s.siteOrd[id] = ord
	}
	acks, err := s.wc.all(ctx, `SELECT site, acked FROM __rdb_peers WHERE acked > 0`)
	if err != nil {
		return err
	}
	for _, r := range acks {
		s.acked[s.siteByOrd(r[0].(int64))] = uint64(r[1].(int64))
	}

	gone, err := s.wc.all(ctx, `SELECT site FROM __rdb_forgotten`)
	if err != nil {
		return err
	}
	for _, r := range gone {
		s.forgotten[s.siteByOrd(r[0].(int64))] = true
	}

	if err := s.migrate(ctx); err != nil {
		return err
	}
	if err := s.prepareSchema(ctx); err != nil {
		return err
	}
	return s.startRecovery(ctx, fresh, meta)
}

// SiteID returns the node's identity.
func (s *Store) SiteID() change.SiteID { return s.site }

// Seq returns the sequence number of the last committed write.
func (s *Store) Seq() uint64 { return s.seq.Load() }

// Clock returns the store's clock.
func (s *Store) Clock() *hlc.Clock { return s.clock }

// Floor returns the causal length that new rows start above.
func (s *Store) Floor() uint64 { return s.floor.Load() }

// raiseFloor stores a higher floor. The caller holds the write connection,
// inside or outside a transaction; the value takes effect right away,
// which is harmless if the transaction rolls back.
func (s *Store) raiseFloor(ctx context.Context, floor uint64) error {
	floor += floor % 2
	if floor <= s.floor.Load() {
		return nil
	}
	if err := s.wc.run(ctx, `INSERT INTO __rdb_meta VALUES('floor', ?) ON CONFLICT(k) DO UPDATE SET v = excluded.v`, floor); err != nil {
		return err
	}
	s.floor.Store(floor)
	return nil
}

// SchemaVersion returns the number of applied migrations and a hash over
// their text.
func (s *Store) SchemaVersion() (int, string) { return s.schemaVersion, s.schemaHash }

// WaitChange blocks until a write with a sequence number above after has
// committed, the store is closed, or ctx is done.
func (s *Store) WaitChange(ctx context.Context, after uint64) error {
	for {
		s.mu.Lock()
		ch, closed := s.changed, s.closed
		s.mu.Unlock()
		if closed {
			return ErrClosed
		}
		if s.seq.Load() > after {
			return nil
		}
		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// publish wakes the waiters of WaitChange.
func (s *Store) publish() {
	s.mu.Lock()
	close(s.changed)
	s.changed = make(chan struct{})
	s.mu.Unlock()
}

// lock takes the write connection.
func (s *Store) lock(ctx context.Context) error {
	select {
	case s.wsem <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	s.mu.Lock()
	closed := s.closed
	s.mu.Unlock()
	if closed {
		<-s.wsem
		return ErrClosed
	}
	// A statement that failed outside a transaction reports neither a
	// commit nor a rollback, and would leave its number and timestamp
	// behind for the next write.
	s.txSeq = 0
	s.pend = s.pend[:0]
	return nil
}

// unlock announces the commits made while the write connection was held
// and releases it. Callers pass the sequence number seen when they took
// the connection.
func (s *Store) unlock(before uint64) {
	last := s.last
	if len(s.done) > 0 {
		// The entries must be listed before their sequence number is
		// announced, see recent.
		s.logMu.Lock()
		s.tail = append(s.tail, s.done...)
		s.logMu.Unlock()
		clear(s.done)
		s.done = s.done[:0]
	}
	if last != before {
		s.seq.Store(last)
	}
	if len(s.tail)-s.flushedN >= s.flushAt {
		// If this fails the entries stay in memory for the next try.
		_ = s.flushLog(context.Background())
	}
	<-s.wsem
	if last != before {
		s.publish()
	}
}

// reserve makes sure a sequence number is available for the next write
// transaction. The caller holds the write connection.
func (s *Store) reserve(ctx context.Context) error {
	if seq := s.last; seq >= s.reserved {
		next := seq + seqChunk
		if err := s.wc.run(ctx, `UPDATE __rdb_meta SET v = ? WHERE k = 'seq'`, next); err != nil {
			return err
		}
		s.reserved = next
	}
	return nil
}

// reader takes a read connection from the pool.
func (s *Store) reader(ctx context.Context) (*conn, error) {
	return take(ctx, s.readers)
}

// take takes a connection from a pool.
func take(ctx context.Context, pool chan *conn) (*conn, error) {
	select {
	case c := <-pool:
		if c.closed {
			pool <- c
			return nil, ErrClosed
		}
		return c, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// siteByOrd returns the ID stored under a site number.
func (s *Store) siteByOrd(ord int64) change.SiteID {
	s.sitesMu.RLock()
	defer s.sitesMu.RUnlock()
	if ord < 0 || ord >= int64(len(s.siteIDs)) {
		return change.SiteID{}
	}
	return s.siteIDs[ord]
}

// ordOf returns the site number of id.
func (s *Store) ordOf(id change.SiteID) (int64, bool) {
	s.sitesMu.RLock()
	defer s.sitesMu.RUnlock()
	ord, ok := s.siteOrd[id]
	return ord, ok
}

// ensureSites gives a number to every site in ids that has none. The
// caller holds the write connection outside a transaction, so numbers are
// committed before any row refers to them.
func (s *Store) ensureSites(ctx context.Context, ids []change.SiteID) error {
	for _, id := range ids {
		if _, ok := s.ordOf(id); ok {
			continue
		}
		s.sitesMu.RLock()
		ord := int64(len(s.siteIDs))
		s.sitesMu.RUnlock()
		if err := s.wc.run(ctx, `INSERT INTO __rdb_sites VALUES(?, ?)`, ord, id[:]); err != nil {
			return err
		}
		s.sitesMu.Lock()
		s.siteIDs = append(s.siteIDs, id)
		s.siteOrd[id] = ord
		s.sitesMu.Unlock()
	}
	return nil
}

// checkStatement rejects statements that would break the store's control
// over transactions, the schema and connection settings.
func checkStatement(sql string, inTx bool) error {
	switch leadingWord(sql) {
	case "BEGIN", "COMMIT", "END":
		return ErrTxControl
	case "ROLLBACK":
		if !inTx || !strings.Contains(strings.ToUpper(sql), " TO ") {
			return ErrTxControl
		}
	case "SAVEPOINT", "RELEASE":
		if !inTx {
			return ErrTxControl
		}
	case "CREATE", "ALTER", "DROP":
		return ErrSchemaChange
	case "PRAGMA", "ATTACH", "DETACH", "VACUUM":
		return fmt.Errorf("%w: %s", ErrNotAllowed, leadingWord(sql))
	}
	return nil
}

// Exec runs a statement that changes data.
func (s *Store) Exec(ctx context.Context, sql string, args []driver.NamedValue) (driver.Result, error) {
	if err := checkStatement(sql, false); err != nil {
		return nil, err
	}
	if err := s.lock(ctx); err != nil {
		return nil, err
	}
	defer s.unlock(s.seq.Load())
	if err := s.reserve(ctx); err != nil {
		return nil, err
	}
	return s.wc.exec(ctx, sql, args)
}

// Query runs a statement that returns rows. It runs on a read connection;
// if it turns out to write (INSERT ... RETURNING), it runs again on the
// write connection and its rows are buffered.
func (s *Store) Query(ctx context.Context, sql string, args []driver.NamedValue) (driver.Rows, error) {
	if err := checkStatement(sql, false); err != nil {
		return nil, err
	}
	c, err := s.reader(ctx)
	if err != nil {
		return nil, err
	}
	rows, err := c.query(ctx, sql, args)
	if err == nil {
		return &pooledRows{Rows: rows, release: func() { s.readers <- c }}, nil
	}
	s.readers <- c
	if !IsReadOnly(err) {
		return nil, err
	}
	if err := s.lock(ctx); err != nil {
		return nil, err
	}
	defer s.unlock(s.seq.Load())
	if err := s.reserve(ctx); err != nil {
		return nil, err
	}
	rows, err = s.wc.query(ctx, sql, args)
	if err != nil {
		return nil, err
	}
	cols := rows.Columns()
	data, err := buffer(rows)
	if err != nil {
		return nil, err
	}
	return &memRows{cols: cols, data: data}, nil
}

// Tx is a transaction. A write transaction holds the write connection
// until it ends; a read-only one holds a read connection.
type Tx struct {
	s      *Store
	c      *conn
	write  bool
	before uint64
	done   bool
}

// Begin starts a transaction.
func (s *Store) Begin(ctx context.Context, readOnly bool) (*Tx, error) {
	if readOnly {
		c, err := s.reader(ctx)
		if err != nil {
			return nil, err
		}
		if err := c.run(ctx, "BEGIN"); err != nil {
			s.readers <- c
			return nil, err
		}
		return &Tx{s: s, c: c}, nil
	}
	if err := s.lock(ctx); err != nil {
		return nil, err
	}
	before := s.seq.Load()
	err := s.reserve(ctx)
	if err == nil {
		err = s.wc.run(ctx, "BEGIN IMMEDIATE")
	}
	if err != nil {
		s.unlock(before)
		return nil, err
	}
	return &Tx{s: s, c: s.wc, write: true, before: before}, nil
}

// Exec runs a statement in the transaction.
func (t *Tx) Exec(ctx context.Context, sql string, args []driver.NamedValue) (driver.Result, error) {
	if t.done {
		return nil, ErrTxAborted
	}
	if err := checkStatement(sql, true); err != nil {
		return nil, err
	}
	res, err := t.c.exec(ctx, sql, args)
	if err != nil {
		return nil, t.afterError(err)
	}
	return res, nil
}

// Query runs a statement in the transaction. The rows must be closed
// before the transaction is used again.
func (t *Tx) Query(ctx context.Context, sql string, args []driver.NamedValue) (driver.Rows, error) {
	if t.done {
		return nil, ErrTxAborted
	}
	if err := checkStatement(sql, true); err != nil {
		return nil, err
	}
	rows, err := t.c.query(ctx, sql, args)
	if err != nil {
		return nil, t.afterError(err)
	}
	return rows, nil
}

// afterError finds out whether a failed statement made SQLite roll the
// whole transaction back (INSERT OR ROLLBACK, for example). Later
// statements would otherwise run outside any transaction. BEGIN succeeds
// only if no transaction is open.
func (t *Tx) afterError(err error) error {
	if t.c.run(context.Background(), "BEGIN") == nil {
		_ = t.c.run(context.Background(), "ROLLBACK")
		t.finish()
		return fmt.Errorf("%w: %w", ErrTxAborted, err)
	}
	return err
}

// finish releases the connection.
func (t *Tx) finish() {
	if t.done {
		return
	}
	t.done = true
	if t.write {
		t.s.unlock(t.before)
	} else {
		t.s.readers <- t.c
	}
}

// Commit commits the transaction.
func (t *Tx) Commit() error {
	if t.done {
		return ErrTxAborted
	}
	err := t.c.run(context.Background(), "COMMIT")
	if err != nil {
		_ = t.c.run(context.Background(), "ROLLBACK")
	}
	t.finish()
	return err
}

// Rollback abandons the transaction. It does nothing after the
// transaction has ended.
func (t *Tx) Rollback() error {
	if t.done {
		return nil
	}
	err := t.c.run(context.Background(), "ROLLBACK")
	t.finish()
	return err
}

// Close closes the database. It waits for a running write and for open
// result sets and read transactions, up to a few seconds.
func (s *Store) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	close(s.changed)
	s.changed = make(chan struct{})
	s.mu.Unlock()

	s.wsem <- struct{}{}
	// Without its last entries the change log is restored from the
	// clock tables at the next start, as after a crash.
	err := s.flushLog(context.Background())
	if err == nil {
		err = s.markClean()
	}
	err = errors.Join(err, s.wc.close())
	<-s.wsem

	timeout := time.After(5 * time.Second)
	for i := 0; i < s.nread && s.readers != nil; i++ {
		select {
		case c := <-s.readers:
			_ = c.close()
			defer func() { s.readers <- c }()
		case <-timeout:
			return errors.Join(err, errors.New("store: result sets or read transactions were still open at close"))
		}
	}
	for i := 0; i < extractConns && s.extractors != nil; i++ {
		select {
		case c := <-s.extractors:
			_ = c.close()
			defer func() { s.extractors <- c }()
		case <-timeout:
			return errors.Join(err, errors.New("store: changes were still being read at close"))
		}
	}
	return err
}

// copyValue returns v in a form that stays valid after the SQL function
// call it was passed to.
func copyValue(v driver.Value) any {
	if b, ok := v.([]byte); ok {
		return append([]byte{}, b...)
	}
	return v
}
