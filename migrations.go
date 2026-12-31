package rdb

import (
	"fmt"
	"sort"
	"strings"
)

// Migration is one step in the evolution of the database schema.
//
// Every instance of the program passes the same list to WithMigrations.
// Open applies the migrations the node has not applied yet, in order of
// Version, each in one transaction.
//
// Migrations that have been released must not be changed, removed or
// reordered; add a new one instead. A migration may add tables, add
// columns that are nullable or have a default, and add indexes. Nodes
// that have not applied a migration yet stop reading from nodes that
// have, until they are upgraded.
//
// Rows a migration inserts are part of the schema: every node gets them
// by running the migration, not by replication.
type Migration struct {
	// Version orders the migrations. It must be positive and unique.
	Version int
	// Name is a human readable label used in error messages.
	Name string
	// SQL is executed when the migration is applied. It may contain
	// several statements separated by semicolons.
	SQL string
}

// migrationSQL checks the migrations and returns their SQL in order of
// version.
func migrationSQL(in []Migration) ([]string, error) {
	ms := append([]Migration(nil), in...)
	sort.SliceStable(ms, func(i, j int) bool { return ms[i].Version < ms[j].Version })
	out := make([]string, len(ms))
	for i, m := range ms {
		if m.Version <= 0 {
			return nil, fmt.Errorf("rdb: migration %q has a non-positive version %d", m.Name, m.Version)
		}
		if i > 0 && ms[i-1].Version == m.Version {
			return nil, fmt.Errorf("rdb: migration version %d is used more than once", m.Version)
		}
		if strings.TrimSpace(m.SQL) == "" {
			return nil, fmt.Errorf("rdb: migration %d has no SQL", m.Version)
		}
		out[i] = m.SQL
	}
	return out, nil
}
