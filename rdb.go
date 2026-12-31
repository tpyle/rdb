package rdb

import (
	"context"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	"github.com/tpyle/rdb/internal/change"
	"github.com/tpyle/rdb/internal/hlc"
	"github.com/tpyle/rdb/internal/replica"
	"github.com/tpyle/rdb/internal/store"
	"github.com/tpyle/rdb/internal/transport"
)

// ConflictKind says which kind of constraint a repair restored.
type ConflictKind string

// Kinds of conflict.
const (
	// ConflictUnique: two rows had the same value in a unique index.
	// The row created later was removed.
	ConflictUnique ConflictKind = store.KindUnique
	// ConflictForeignKey: a row referred to a row that was deleted on
	// another node. It was removed, or its reference was set to NULL or
	// to the default, as the foreign key's ON DELETE action says.
	ConflictForeignKey ConflictKind = store.KindForeignKey
	// ConflictConstraint: a row broke a NOT NULL, CHECK or other
	// constraint after merging and was removed.
	ConflictConstraint ConflictKind = store.KindConstraint
)

// Conflict describes a row that was removed or changed because the data
// of two nodes, each valid alone, broke a constraint together.
type Conflict struct {
	// At is when the repair was made.
	At time.Time
	// Table is the row's table.
	Table string
	// Key holds the row's primary key values.
	Key []any
	// Kind is the kind of constraint.
	Kind ConflictKind
	// Detail describes what happened.
	Detail string
	// Row holds the row's other values before the repair, by column
	// name.
	Row map[string]any
}

// PeerStatus describes this node's reading from another node.
type PeerStatus struct {
	// Addr is the address the node was found at.
	Addr string
	// SiteID identifies the node; empty until first connected.
	SiteID string
	// Connected reports whether a connection is up.
	Connected bool
	// Err is why the last connection ended or could not be made; nil
	// while connected. See ErrNewerSchema, ErrSchemaDiffers, ErrStale
	// and ErrClockDrift for reasons that need attention.
	Err error
	// LastContact is when the node was last heard from.
	LastContact time.Time
}

// ReaderStatus describes a node that reads from this one.
type ReaderStatus struct {
	// SiteID identifies the node.
	SiteID string
	// Behind is the number of local write transactions the node has not
	// yet confirmed.
	Behind uint64
}

// Status is a snapshot of a node.
type Status struct {
	// SiteID identifies this node.
	SiteID string
	// SchemaVersion is the number of migrations applied.
	SchemaVersion int
	// Version grows with every change to the local data, whether it
	// was written here or came from another node.
	Version uint64
	// Peers lists the nodes this node reads from.
	Peers []PeerStatus
	// Readers lists the nodes that currently read from this node.
	Readers []ReaderStatus
}

// DB is a node: a local database and its connections to other nodes. It
// is safe for concurrent use.
type DB struct {
	st  *store.Store
	rep *replica.Replica
	sql *sql.DB

	closeOnce sync.Once
	closeErr  error
}

// Open opens the node whose data lives in dir, creating it if the
// directory is empty. It applies pending migrations and starts exchanging
// changes with the nodes found through WithPeers.
//
// A directory belongs to one node. To add a node, start it with an empty
// directory: it copies the data from the others. Never copy a directory
// to make a second node.
func Open(dir string, opts ...Option) (*DB, error) {
	c := &config{tables: map[string]*tableConfig{}}
	for _, o := range opts {
		o(c)
	}
	migrations, err := migrationSQL(c.migrations)
	if err != nil {
		return nil, err
	}
	so := c.storeOptions(dir, migrations)
	so.Clock = hlc.New(c.now)
	if so.OnConflict != nil {
		// Merges from several nodes run one after another, but their
		// handlers are called after each has finished.
		var mu sync.Mutex
		inner := so.OnConflict
		so.OnConflict = func(sc store.Conflict) {
			mu.Lock()
			defer mu.Unlock()
			inner(sc)
		}
	}
	st, err := store.Open(context.Background(), so)
	if err != nil {
		return nil, fmt.Errorf("rdb: %w", err)
	}

	rc := replica.Config{
		Store:         st,
		BatchRows:     c.batchRows,
		RelayDelay:    c.relayDelay,
		Heartbeat:     c.heartbeat,
		RetryMin:      c.retryMin,
		RetryMax:      c.retryMax,
		DiscoverEvery: c.discoverEvery,
		CleanEvery:    c.cleanEvery,
		Retention:     c.retention,
	}
	switch {
	case c.transport != nil:
		rc.Transport, rc.Listen = c.transport, true
	case c.listen != "" || c.peers != nil:
		rc.Transport, rc.Listen = &transport.TCP{Addr: c.listen, TLS: c.tls}, c.listen != ""
	}
	if c.peers != nil {
		rc.Discover = c.peers.Discover
	}
	if c.logger != nil {
		logger := c.logger
		rc.Logf = func(format string, args ...any) { logger.Info(fmt.Sprintf(format, args...)) }
	}
	rep, err := replica.Start(rc)
	if err != nil {
		_ = st.Close()
		return nil, fmt.Errorf("rdb: %w", err)
	}
	return &DB{st: st, rep: rep, sql: sql.OpenDB(&connector{st: st})}, nil
}

// DB returns the database/sql handle for reading and writing the local
// data. Statements run against the local database only and never wait
// for other nodes.
//
// A transaction started without options may write, and only one such
// transaction runs at a time. Start transactions that only read with
// sql.TxOptions{ReadOnly: true}: they do not wait for writers and see a
// stable snapshot.
func (db *DB) DB() *sql.DB { return db.sql }

// SiteID returns the identifier of this node, which is created with the
// directory and never changes.
func (db *DB) SiteID() string { return db.st.SiteID().String() }

// Addr returns the address the node accepts other nodes on, or nil if it
// does not listen. With WithListen(":0") this is how to learn the port.
func (db *DB) Addr() net.Addr { return db.rep.Addr() }

// Status reports the state of the node and of its connections.
func (db *DB) Status() Status {
	ver, _ := db.st.SchemaVersion()
	rs := db.rep.Status()
	seq := db.st.Seq()
	s := Status{SiteID: db.SiteID(), SchemaVersion: ver, Version: seq}
	for _, p := range rs.Peers {
		ps := PeerStatus{Addr: p.Addr, Connected: p.Connected, LastContact: p.LastContact}
		if !p.Site.IsZero() {
			ps.SiteID = p.Site.String()
		}
		if p.Error != "" {
			ps.Err = statusError(p.Error)
		}
		s.Peers = append(s.Peers, ps)
	}
	for _, r := range rs.Readers {
		behind := uint64(0)
		if r.Acked < seq {
			behind = seq - r.Acked
		}
		s.Readers = append(s.Readers, ReaderStatus{SiteID: r.Site.String(), Behind: behind})
	}
	return s
}

// statusError turns the text of a connection error back into an error
// that errors.Is recognises.
func statusError(text string) error {
	for _, known := range []error{ErrNewerSchema, ErrSchemaDiffers, ErrStale, ErrClockDrift} {
		if len(text) >= len(known.Error()) && text[:len(known.Error())] == known.Error() {
			return fmt.Errorf("%w%s", known, text[len(known.Error()):])
		}
	}
	return errors.New(text)
}

// WaitSynced blocks until this node and the nodes it is connected to hold
// each other's changes as of the moment of the call. Nodes that cannot be
// reached are not waited for. It is meant for tests, for tools, and for
// the rare caller that must know a write has left the node; ordinary
// reads and writes never need it.
func (db *DB) WaitSynced(ctx context.Context) error { return db.rep.WaitSynced(ctx) }

// Forget drops a node that has left for good, by its site ID. The
// remaining nodes stop keeping records of deleted rows for it. Each node
// drops nodes by itself once they have been away for the retention time;
// Forget does it at once, on this node. A dropped node cannot come back
// with its old data.
func (db *DB) Forget(ctx context.Context, siteID string) error {
	raw, err := hex.DecodeString(siteID)
	var site change.SiteID
	if err != nil || len(raw) != len(site) {
		return fmt.Errorf("rdb: %q is not a site ID", siteID)
	}
	copy(site[:], raw)
	if site == db.st.SiteID() {
		return errors.New("rdb: a node cannot drop itself")
	}
	return db.st.Forget(ctx, site)
}

// Close stops the connections to other nodes and closes the database.
// Result sets and transactions should be finished first.
func (db *DB) Close() error {
	db.closeOnce.Do(func() {
		db.closeErr = errors.Join(db.rep.Close(), db.sql.Close(), db.st.Close())
	})
	return db.closeErr
}
