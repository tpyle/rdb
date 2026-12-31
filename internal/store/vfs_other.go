//go:build !unix

package store

// exclusiveVFS is empty where the exclusive locking VFS does not exist;
// the default VFS is used.
const exclusiveVFS = ""
