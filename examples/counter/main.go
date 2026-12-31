// Command counter shows the two ways to merge a column other than "the
// last write wins": a counter, and a merge function of your own.
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/tpyle/rdb"
	"github.com/tpyle/rdb/discovery"
	"github.com/tpyle/rdb/rdbtest"
)

var migrations = []rdb.Migration{
	{Version: 1, Name: "pages", SQL: `
		CREATE TABLE pages(
			path  TEXT PRIMARY KEY,
			views INTEGER NOT NULL DEFAULT 0,
			tags  TEXT NOT NULL DEFAULT ''
		) STRICT, WITHOUT ROWID`},
}

// unionTags merges two comma separated lists of tags into one that holds
// every tag once, in alphabetical order. Whatever order nodes merge in,
// the result is the same, which is what a merge function must guarantee.
func unionTags(local, remote any) any {
	set := map[string]bool{}
	for _, v := range []any{local, remote} {
		list, _ := v.(string)
		for _, tag := range strings.Split(list, ",") {
			if tag != "" {
				set[tag] = true
			}
		}
	}
	tags := make([]string, 0, len(set))
	for tag := range set {
		tags = append(tags, tag)
	}
	sort.Strings(tags)
	return strings.Join(tags, ",")
}

func main() {
	// A merge function that breaks the rules makes nodes disagree for
	// good, so check it. This belongs in a unit test.
	if err := rdbtest.CheckMerge(unionTags, "", "a", "a,b", "b,c", "c"); err != nil {
		log.Fatal(err)
	}

	root, err := os.MkdirTemp("", "rdb-counter-")
	if err != nil {
		log.Fatal(err)
	}
	defer func() { _ = os.RemoveAll(root) }()

	network := rdbtest.NewNetwork()
	names := []string{"n1", "n2", "n3"}
	var nodes []*rdb.DB
	for _, name := range names {
		node, err := rdb.Open(root+"/"+name,
			rdb.WithMigrations(migrations...),
			rdb.WithTable("pages", rdb.Counter("views"), rdb.Merge("tags", unionTags)),
			rdb.WithTransport(network.Transport(name)),
			rdb.WithPeers(discovery.Static(names...)),
		)
		if err != nil {
			log.Fatal(err)
		}
		defer func() { _ = node.Close() }()
		nodes = append(nodes, node)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	sync := func() {
		for _, node := range nodes {
			if err := node.WaitSynced(ctx); err != nil {
				log.Fatal(err)
			}
		}
	}

	if _, err := nodes[0].DB().Exec(`INSERT INTO pages(path) VALUES('/home')`); err != nil {
		log.Fatal(err)
	}
	sync()

	// All three count views and add tags at the same time.
	for i, node := range nodes {
		for k := 0; k <= i; k++ {
			if _, err := node.DB().Exec(`UPDATE pages SET views = views + 1 WHERE path = '/home'`); err != nil {
				log.Fatal(err)
			}
		}
		tag := []string{"news", "popular", "news,featured"}[i]
		if _, err := node.DB().Exec(`UPDATE pages SET tags = ? WHERE path = '/home'`, tag); err != nil {
			log.Fatal(err)
		}
	}
	sync()

	for i, node := range nodes {
		var views int
		var tags string
		if err := node.DB().QueryRow(`SELECT views, tags FROM pages WHERE path = '/home'`).Scan(&views, &tags); err != nil {
			log.Fatal(err)
		}
		// 1 + 2 + 3 views, and every tag once.
		fmt.Printf("%s: %d views, tags: %s\n", names[i], views, tags)
	}
}
