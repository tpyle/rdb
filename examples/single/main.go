// Command single uses rdb as a plain embedded database on one node:
// migrations, inserts, a join and a transaction.
package main

import (
	"fmt"
	"log"
	"os"

	"github.com/tpyle/rdb"
)

var migrations = []rdb.Migration{
	{Version: 1, Name: "authors and books", SQL: `
		CREATE TABLE authors(
			id   TEXT PRIMARY KEY,
			name TEXT NOT NULL
		) STRICT, WITHOUT ROWID;
		CREATE TABLE books(
			id     TEXT PRIMARY KEY,
			author TEXT NOT NULL REFERENCES authors(id) ON DELETE CASCADE,
			title  TEXT NOT NULL,
			year   INTEGER
		) STRICT, WITHOUT ROWID;
		CREATE INDEX books_author ON books(author);`},
}

func main() {
	dir, err := os.MkdirTemp("", "rdb-single-")
	if err != nil {
		log.Fatal(err)
	}
	defer func() { _ = os.RemoveAll(dir) }()

	node, err := rdb.Open(dir, rdb.WithMigrations(migrations...))
	if err != nil {
		log.Fatal(err)
	}
	defer func() { _ = node.Close() }()
	db := node.DB()

	// Several statements that belong together go in a transaction.
	tx, err := db.Begin()
	if err != nil {
		log.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	author := rdb.NewID()
	if _, err := tx.Exec(`INSERT INTO authors VALUES(?, ?)`, author, "Ursula K. Le Guin"); err != nil {
		log.Fatal(err)
	}
	for title, year := range map[string]int{"A Wizard of Earthsea": 1968, "The Dispossessed": 1974} {
		if _, err := tx.Exec(`INSERT INTO books VALUES(?, ?, ?, ?)`, rdb.NewID(), author, title, year); err != nil {
			log.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		log.Fatal(err)
	}

	rows, err := db.Query(`
		SELECT a.name, b.title, b.year
		FROM books b JOIN authors a ON a.id = b.author
		ORDER BY b.year`)
	if err != nil {
		log.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var name, title string
		var year int
		if err := rows.Scan(&name, &title, &year); err != nil {
			log.Fatal(err)
		}
		fmt.Printf("%d  %s, by %s\n", year, title, name)
	}
	if err := rows.Err(); err != nil {
		log.Fatal(err)
	}

	// Constraints are enforced as usual.
	_, err = db.Exec(`INSERT INTO books VALUES(?, 'nobody', 'Orphan', 2000)`, rdb.NewID())
	fmt.Println("book without an author refused:", rdb.IsConstraintError(err))
}
