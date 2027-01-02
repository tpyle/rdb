package store

import (
	"flag"
	"fmt"
	"math/rand"
	"testing"
	"time"

	"github.com/tpyle/rdb/internal/change"
)

var (
	seedFlag  = flag.Int64("seed", 0, "run the convergence test with this seed only")
	seedCount = flag.Int("seeds", 40, "number of seeds the convergence test runs")
)

// TestConvergence runs random writes on several nodes while they exchange
// changes at random moments and in batches of random size, then lets them
// catch up and checks that all hold the same data, the same clocks and a
// database that satisfies every constraint.
func TestConvergence(t *testing.T) {
	if *seedFlag != 0 {
		converge(t, *seedFlag)
		return
	}
	n := *seedCount
	if testing.Short() {
		n = 5
	}
	for seed := int64(1); seed <= int64(n); seed++ {
		t.Run(fmt.Sprintf("seed%d", seed), func(t *testing.T) { converge(t, seed) })
	}
}

func converge(t *testing.T, seed int64) {
	t.Logf("replay with: go test ./internal/store -run TestConvergence -seed %d", seed)
	rng := rand.New(rand.NewSource(seed))
	union := func(l, r any) any {
		ls, _ := l.(string)
		rs, _ := r.(string)
		if ls >= rs {
			return l
		}
		return r
	}
	nodes := make([]*node, 2+rng.Intn(3))
	for i := range nodes {
		nodes[i] = openNode(t, Options{
			ReadConns: 2,
			Counters:  map[string][]string{"locks": {"n"}},
			Mergers:   map[string]map[string]MergeFunc{"notes": {"body": union}},
		})
	}
	// Some nodes keep next to nothing of their change list in memory,
	// so that both ways of reading it are covered.
	for _, n := range nodes {
		if rng.Intn(2) == 0 {
			smallLog(n, 1+rng.Intn(6), rng.Intn(4))
		}
	}
	pick := func(prefix string, n int) string { return fmt.Sprintf("%s%d", prefix, rng.Intn(n)) }
	maybe := func(v any) any {
		if rng.Intn(4) == 0 {
			return nil
		}
		return v
	}
	op := func() (string, []any) {
		switch rng.Intn(22) {
		case 0, 1, 2:
			return `INSERT INTO users(id, name, email, age) VALUES(?, ?, ?, ?)`, []any{pick("u", 6), pick("name", 50), maybe(pick("mail", 5)), maybe(rng.Intn(90))}
		case 3:
			return `INSERT OR REPLACE INTO users(id, name) VALUES(?, ?)`, []any{pick("u", 6), pick("name", 50)}
		case 4, 5:
			return `UPDATE users SET name = ? WHERE id = ?`, []any{pick("name", 50), pick("u", 6)}
		case 6:
			return `UPDATE users SET email = ? WHERE id = ?`, []any{maybe(pick("mail", 5)), pick("u", 6)}
		case 7:
			return `UPDATE users SET age = ?, name = ? WHERE id = ?`, []any{rng.Intn(90), pick("name", 50), pick("u", 6)}
		case 8:
			return `DELETE FROM users WHERE id = ?`, []any{pick("u", 6)}
		case 9:
			return `UPDATE users SET id = ? WHERE id = ?`, []any{pick("u", 6), pick("u", 6)}
		case 10, 11:
			return `INSERT INTO posts VALUES(?, ?, ?)`, []any{pick("p", 8), pick("u", 6), pick("title", 50)}
		case 12:
			return `UPDATE posts SET author = ?, title = ? WHERE id = ?`, []any{pick("u", 6), pick("title", 50), pick("p", 8)}
		case 13:
			return `DELETE FROM posts WHERE id = ?`, []any{pick("p", 8)}
		case 14:
			return `INSERT INTO notes VALUES(?, ?, ?)`, []any{pick("n", 5), maybe(pick("u", 6)), pick("body", 50)}
		case 15:
			return `UPDATE notes SET body = ?, owner = ? WHERE id = ?`, []any{pick("body", 50), maybe(pick("u", 6)), pick("n", 5)}
		case 16:
			return `INSERT INTO locks(id, holder, n) VALUES(?, ?, ?)`, []any{pick("l", 4), pick("u", 6), rng.Intn(10)}
		case 17:
			return `UPDATE locks SET n = n + ? WHERE id = ?`, []any{rng.Intn(11) - 5, pick("l", 4)}
		case 18:
			return `DELETE FROM locks WHERE id = ?`, []any{pick("l", 4)}
		case 19:
			return `INSERT INTO pairs VALUES(?, ?, ?)`, []any{rng.Intn(3), pick("b", 3), maybe(pick("v", 50))}
		case 20:
			return `UPDATE pairs SET v = ? WHERE a = ?`, []any{maybe(pick("v", 50)), rng.Intn(3)}
		default:
			return `DELETE FROM pairs WHERE a = ? AND b = ?`, []any{rng.Intn(3), pick("b", 3)}
		}
	}

	steps := 150 + rng.Intn(150)
	for i := 0; i < steps; i++ {
		n := nodes[rng.Intn(len(nodes))]
		n.time.advance(time.Duration(rng.Intn(40)) * time.Millisecond)
		switch r := rng.Intn(10); {
		case r < 6:
			// Statements that break a constraint locally fail, as they
			// would for any caller.
			sql, args := op()
			_ = n.tryExec(sql, args...)
		case r < 7:
			tx, err := n.Begin(ctx, false)
			if err != nil {
				t.Fatal(err)
			}
			for k := rng.Intn(5); k >= 0; k-- {
				sql, args := op()
				if _, err := tx.Exec(ctx, sql, named(args)); err != nil && !IsConstraint(err) {
					t.Fatalf("%s: %v", sql, err)
				}
			}
			if rng.Intn(5) == 0 {
				_ = tx.Rollback()
			} else if err := tx.Commit(); err != nil && !IsConstraint(err) {
				t.Fatal(err)
			}
		default:
			src := nodes[rng.Intn(len(nodes))]
			if src == n {
				continue
			}
			if rng.Intn(8) == 0 {
				if _, err := src.CompactLog(ctx); err != nil {
					t.Fatal(err)
				}
			}
			if rng.Intn(3) == 0 {
				pullOnce(t, n, src, 1+rng.Intn(5))
			} else {
				pull(t, n, src, 1+rng.Intn(20))
			}
		}
	}
	syncAll(t, nodes...)
	requireSame(t, nodes...)
	for _, n := range nodes {
		requireLogComplete(t, n)
	}
}

// pullOnce merges a single batch from src into dst.
func pullOnce(t testing.TB, dst, src *node, limit int) {
	t.Helper()
	cur := dst.cursorOn(t, src)
	ex, err := src.Extract(ctx, cur.Cursor, cur.Base, limit, dst.filterFor(t))
	if err != nil {
		t.Fatalf("extract: %v", err)
	}
	if _, err := dst.Apply(ctx, ex.Batch, ex.Update(src.SiteID())); err != nil {
		t.Fatalf("apply: %v", err)
	}
}

// TestConvergenceWithoutFilters delivers unfiltered batches in random
// order, more than once, with no positions kept: merging alone must make
// the nodes agree.
func TestConvergenceWithoutFilters(t *testing.T) {
	for seed := int64(1); seed <= 10; seed++ {
		rng := rand.New(rand.NewSource(seed))
		nodes := []*node{newNode(t), newNode(t), newNode(t)}
		for i := 0; i < 120; i++ {
			n := nodes[rng.Intn(len(nodes))]
			n.time.advance(time.Duration(rng.Intn(40)) * time.Millisecond)
			id := fmt.Sprintf("u%d", rng.Intn(5))
			switch rng.Intn(4) {
			case 0:
				_ = n.tryExec(`INSERT INTO users(id, name) VALUES(?, ?)`, id, fmt.Sprint(i))
			case 1:
				_ = n.tryExec(`UPDATE users SET age = ? WHERE id = ?`, i, id)
			case 2:
				_ = n.tryExec(`DELETE FROM users WHERE id = ?`, id)
			default:
				_ = n.tryExec(`INSERT INTO posts VALUES(?, ?, 't')`, fmt.Sprintf("p%d", rng.Intn(5)), id)
			}
		}
		for round := 0; round < 6; round++ {
			var batches []*change.Batch
			for _, n := range nodes {
				ex, err := n.Extract(ctx, 0, 0, 1<<20, Filter{})
				if err != nil {
					t.Fatal(err)
				}
				batches = append(batches, ex.Batch, ex.Batch)
			}
			for _, n := range nodes {
				rng.Shuffle(len(batches), func(i, j int) { batches[i], batches[j] = batches[j], batches[i] })
				for _, b := range batches {
					if _, err := n.Apply(ctx, b, PeerUpdate{}); err != nil {
						t.Fatalf("seed %d: %v", seed, err)
					}
				}
			}
		}
		requireSame(t, nodes...)
	}
}
