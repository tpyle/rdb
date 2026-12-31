package rdb

import (
	"context"
	"crypto/tls"
	"log/slog"
	"net"
	"time"

	"github.com/tpyle/rdb/discovery"
	"github.com/tpyle/rdb/internal/store"
)

// Option configures Open.
type Option func(*config)

// Transport connects nodes. The default is TCP, see WithListen and
// WithTLS; tests can use the in-memory network of package rdbtest.
type Transport interface {
	// Listen starts accepting connections from other nodes.
	Listen() (net.Listener, error)
	// Dial connects to the node at addr.
	Dial(ctx context.Context, addr string) (net.Conn, error)
}

// MergeFunc combines two values of a column into one: the value a node
// has (local) and a value written on another node (remote). Values are
// nil, int64, float64, string or []byte.
//
// All nodes must arrive at the same value whatever order the writes reach
// them in, so the function must be deterministic and
//
//	commutative:  f(a, b) = f(b, a)
//	associative:  f(f(a, b), c) = f(a, f(b, c))
//	idempotent:   f(a, a) = a
//
// The larger of two numbers and the union of two sets are such
// functions. Package rdbtest has a helper that checks a function against
// these rules.
type MergeFunc func(local, remote any) any

// TableOption configures one table, see WithTable.
type TableOption func(*tableConfig)

type tableConfig struct {
	counters []string
	mergers  map[string]MergeFunc
}

// Counter makes an INTEGER NOT NULL column a counter: when several nodes
// add to it or subtract from it at the same time, all of their changes
// count, instead of the last one replacing the others. Change the column
// with statements such as UPDATE t SET n = n + 1.
func Counter(column string) TableOption {
	return func(t *tableConfig) { t.counters = append(t.counters, column) }
}

// Merge makes fn decide the value of a column when nodes have written
// different values to it. A write on a node also goes through fn, with
// the column's current value, so the column never loses what was merged
// into it: with a function that keeps the larger number, the column can
// only grow. Deleting the row and inserting it again starts it afresh.
func Merge(column string, fn MergeFunc) TableOption {
	return func(t *tableConfig) { t.mergers[column] = fn }
}

type config struct {
	migrations []Migration
	listen     string
	tls        *tls.Config
	transport  Transport
	peers      discovery.Discoverer
	tables     map[string]*tableConfig
	local      []string
	onConflict func(Conflict)
	maxDrift   time.Duration
	retention  time.Duration
	fullSync   bool
	readConns  int
	logger     *slog.Logger
	now        func() time.Time

	// Timing of replication; zero values pick the defaults of package
	// replica. Tests shorten them.
	heartbeat, relayDelay, retryMin, retryMax, discoverEvery, cleanEvery time.Duration
	batchRows                                                            int
}

// WithMigrations sets the schema migrations, see Migration.
func WithMigrations(migrations ...Migration) Option {
	return func(c *config) { c.migrations = append(c.migrations, migrations...) }
}

// WithListen makes the node accept connections from other nodes on a TCP
// address such as ":7000". Without it other nodes cannot read from this
// one.
func WithListen(addr string) Option { return func(c *config) { c.listen = addr } }

// WithTLS encrypts the connections between nodes. The configuration is
// used both for accepting and for dialing: for mutual TLS give it the
// node's certificate, RootCAs to verify the nodes it dials, and ClientCAs
// with ClientAuth set to tls.RequireAndVerifyClientCert to verify the
// nodes that dial it. Without TLS anyone who can reach the listen address
// can read and change the data.
func WithTLS(cfg *tls.Config) Option { return func(c *config) { c.tls = cfg } }

// WithTransport replaces TCP by another way to connect nodes. WithListen
// and WithTLS then have no effect; the node listens if the transport's
// Listen succeeds.
func WithTransport(t Transport) Option { return func(c *config) { c.transport = t } }

// WithPeers tells the node how to find the other nodes. Every node should
// know of every other node. The node's own address may be among the
// results.
func WithPeers(d discovery.Discoverer) Option { return func(c *config) { c.peers = d } }

// WithTable sets how columns of a table are merged, see Counter and
// Merge. Every node must use the same settings.
func WithTable(name string, opts ...TableOption) Option {
	return func(c *config) {
		t := c.tables[name]
		if t == nil {
			t = &tableConfig{mergers: map[string]MergeFunc{}}
			c.tables[name] = t
		}
		for _, o := range opts {
			o(t)
		}
	}
}

// WithLocalTable excludes tables from replication. Each node has its own
// rows in them, and the rules for replicated tables do not apply. A local
// table may refer to a replicated one with ON DELETE CASCADE, SET NULL or
// SET DEFAULT; a replicated table may not refer to a local one.
func WithLocalTable(names ...string) Option {
	return func(c *config) { c.local = append(c.local, names...) }
}

// WithConflictHandler sets a function that is called for every row that
// was removed or changed to repair a constraint, after the repair is
// committed. Calls are made one at a time. The same information is in the
// table rdb_conflicts.
func WithConflictHandler(fn func(Conflict)) Option {
	return func(c *config) { c.onConflict = fn }
}

// WithMaxClockDrift sets how far ahead of this node's clock the changes
// of another node may be dated before they are refused. The default is
// one minute. Nodes should run a time service such as NTP: a node whose
// clock runs ahead wins conflicts it should lose.
func WithMaxClockDrift(d time.Duration) Option { return func(c *config) { c.maxDrift = d } }

// WithRetention sets how long a node may be away before the others drop
// it. The default is 30 days. Until a node is dropped, the others keep a
// small record of every deleted row for it; a node that comes back after
// it was dropped is turned away with ErrStale and must start again with
// an empty directory.
func WithRetention(d time.Duration) Option { return func(c *config) { c.retention = d } }

// WithFullSync makes every commit wait until the data is on disk. By
// default a commit is safe against a crash of the program, but the last
// few transactions can be lost if the machine loses power; they then
// never reached other nodes either, unless they were sent before.
func WithFullSync() Option { return func(c *config) { c.fullSync = true } }

// WithReadConns sets the number of connections used for reading, which
// bounds the number of queries and read-only transactions that run at
// the same time. The default is the number of CPUs, at least 2 and at
// most 16.
func WithReadConns(n int) Option { return func(c *config) { c.readConns = n } }

// WithLogger sets where the node reports events such as lost connections.
// The default discards them.
func WithLogger(l *slog.Logger) Option { return func(c *config) { c.logger = l } }

// WithClock replaces the system clock, for tests.
func WithClock(now func() time.Time) Option { return func(c *config) { c.now = now } }

// WithHeartbeat sets the interval of the keep-alive messages between
// nodes. A connection that is silent for four intervals is dropped and
// dialed again. The default is one second.
func WithHeartbeat(d time.Duration) Option { return func(c *config) { c.heartbeat = d } }

// storeOptions translates the configuration for the store.
func (c *config) storeOptions(dir string, migrations []string) store.Options {
	o := store.Options{
		Dir:        dir,
		ReadConns:  c.readConns,
		FullSync:   c.fullSync,
		Local:      c.local,
		MaxDrift:   c.maxDrift,
		Migrations: migrations,
		Counters:   map[string][]string{},
		Mergers:    map[string]map[string]store.MergeFunc{},
	}
	for name, t := range c.tables {
		if len(t.counters) > 0 {
			o.Counters[name] = t.counters
		}
		for col, fn := range t.mergers {
			if o.Mergers[name] == nil {
				o.Mergers[name] = map[string]store.MergeFunc{}
			}
			o.Mergers[name][col] = store.MergeFunc(fn)
		}
	}
	if c.onConflict != nil {
		handler := c.onConflict
		o.OnConflict = func(sc store.Conflict) {
			handler(Conflict{At: sc.At, Table: sc.Table, Key: sc.Key, Kind: ConflictKind(sc.Kind), Detail: sc.Detail, Row: sc.Row})
		}
	}
	return o
}
