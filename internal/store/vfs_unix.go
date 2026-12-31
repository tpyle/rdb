//go:build unix

package store

// exclusiveVFS names the SQLite VFS used for the database. A node is the
// only process that opens its database file, so it uses the VFS that takes
// one exclusive file lock when the file is opened and keeps the WAL index
// in process memory. Transactions then make no locking system calls.
const exclusiveVFS = "unix-excl"
