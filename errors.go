package rdb

import (
	"errors"

	"github.com/tpyle/rdb/internal/replica"
	"github.com/tpyle/rdb/internal/store"
)

// Errors returned by a DB. Test for them with errors.Is.
var (
	// ErrClosed is returned by operations on a closed DB.
	ErrClosed = store.ErrClosed
	// ErrTxControl is returned for BEGIN, COMMIT and ROLLBACK statements.
	// Use the transactions of database/sql instead.
	ErrTxControl = store.ErrTxControl
	// ErrSchemaChange is returned for CREATE, ALTER and DROP statements.
	// The schema changes through migrations only.
	ErrSchemaChange = store.ErrSchemaChange
	// ErrNotAllowed is returned for statements that change how the
	// database connection works, such as PRAGMA and ATTACH.
	ErrNotAllowed = store.ErrNotAllowed
	// ErrTxAborted is returned when a statement such as INSERT OR
	// ROLLBACK has ended the transaction it ran in.
	ErrTxAborted = store.ErrTxAborted
	// ErrMigration is returned by Open when the database has applied
	// migrations that differ from the ones given.
	ErrMigration = store.ErrMigration
	// ErrIsolation is returned for transaction isolation levels other
	// than the default and serializable.
	ErrIsolation = errors.New("rdb: unsupported isolation level")
)

// Reasons why a node does not read from another, as found in
// PeerStatus.Err.
var (
	// ErrNewerSchema: the other node has run migrations that this node
	// has not. This node reads from it again once it is upgraded.
	ErrNewerSchema = replica.ErrNewerSchema
	// ErrSchemaDiffers: the two nodes have run different migrations.
	ErrSchemaDiffers = replica.ErrSchemaDiffers
	// ErrStale: one of the two nodes was away for longer than the
	// retention time and was dropped by the other. The node that was
	// away must start again with an empty directory.
	ErrStale = replica.ErrStale
	// ErrClockDrift: the other node's clock is ahead of this node's by
	// more than the allowed drift.
	ErrClockDrift = store.ErrClockDrift
)

// IsConstraintError reports whether err is a statement failing a
// constraint: a duplicate key or unique value, a missing foreign key
// parent, NOT NULL or CHECK.
func IsConstraintError(err error) bool { return store.IsConstraint(err) }
