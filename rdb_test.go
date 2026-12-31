package rdb_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"database/sql"
	"errors"
	"fmt"
	"math/big"
	"net"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tpyle/rdb"
	"github.com/tpyle/rdb/discovery"
	"github.com/tpyle/rdb/rdbtest"
)

var migrations = []rdb.Migration{
	{Version: 1, Name: "users", SQL: `
		CREATE TABLE users(id TEXT PRIMARY KEY, name TEXT, email TEXT UNIQUE,
			visits INTEGER NOT NULL DEFAULT 0, best INTEGER) STRICT, WITHOUT ROWID`},
	{Version: 2, Name: "posts", SQL: `
		CREATE TABLE posts(id TEXT PRIMARY KEY, author TEXT NOT NULL REFERENCES users(id) ON DELETE CASCADE,
			title TEXT) STRICT, WITHOUT ROWID;
		CREATE INDEX posts_author ON posts(author);
		CREATE TABLE cache(k TEXT PRIMARY KEY, v TEXT) STRICT`},
}

// largest keeps the larger of two numbers; NULL counts as smallest.
func largest(a, b any) any {
	x, okx := a.(int64)
	y, oky := b.(int64)
	switch {
	case !okx:
		return b
	case !oky || x >= y:
		return a
	}
	return b
}

func options() []rdb.Option {
	return []rdb.Option{
		rdb.WithMigrations(migrations...),
		rdb.WithTable("users", rdb.Counter("visits"), rdb.Merge("best", largest)),
		rdb.WithLocalTable("cache"),
	}
}

func open(t *testing.T, dir string, opts ...rdb.Option) *rdb.DB {
	t.Helper()
	db, err := rdb.Open(dir, append(options(), opts...)...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func exec(t *testing.T, db *rdb.DB, query string, args ...any) {
	t.Helper()
	if _, err := db.DB().Exec(query, args...); err != nil {
		t.Fatalf("%s: %v", query, err)
	}
}

// rows returns the result of a query as one string per row.
func rows(t *testing.T, db *rdb.DB, query string, args ...any) []string {
	t.Helper()
	rs, err := db.DB().Query(query, args...)
	if err != nil {
		t.Fatalf("%s: %v", query, err)
	}
	defer func() { _ = rs.Close() }()
	cols, _ := rs.Columns()
	var out []string
	for rs.Next() {
		vals := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rs.Scan(ptrs...); err != nil {
			t.Fatal(err)
		}
		out = append(out, strings.TrimSpace(fmt.Sprintln(vals...)))
	}
	if err := rs.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

func one(t *testing.T, db *rdb.DB, query string, args ...any) string {
	t.Helper()
	got := rows(t, db, query, args...)
	if len(got) != 1 {
		t.Fatalf("%s: %d rows", query, len(got))
	}
	return got[0]
}

func settle(t *testing.T, c *rdbtest.Cluster) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := c.Settle(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestSingleNode(t *testing.T) {
	dir := t.TempDir()
	db := open(t, dir)
	if db.Addr() != nil {
		t.Fatal("a node without WithListen has an address")
	}
	id := rdb.NewID()
	exec(t, db, `INSERT INTO users(id, name, email) VALUES(?, ?, ?)`, id, "ann", "ann@example.com")
	exec(t, db, `INSERT INTO posts VALUES(?, ?, 'hello')`, rdb.NewID(), id)
	exec(t, db, `UPDATE users SET visits = visits + 2 WHERE id = ?`, id)
	exec(t, db, `INSERT INTO cache VALUES('k', 'v')`)
	if got := one(t, db, `SELECT u.name, u.visits, p.title FROM users u JOIN posts p ON p.author = u.id`); got != "ann 2 hello" {
		t.Fatalf("join: %q", got)
	}

	// Constraints hold locally.
	_, err := db.DB().Exec(`INSERT INTO users(id, email) VALUES('x', 'ann@example.com')`)
	if !rdb.IsConstraintError(err) {
		t.Fatalf("duplicate email: %v", err)
	}
	_, err = db.DB().Exec(`INSERT INTO posts VALUES('p', 'nobody', 't')`)
	if !rdb.IsConstraintError(err) {
		t.Fatalf("missing author: %v", err)
	}
	if rdb.IsConstraintError(errors.New("other")) || rdb.IsConstraintError(nil) {
		t.Fatal("IsConstraintError is too generous")
	}
	exec(t, db, `DELETE FROM users WHERE id = ?`, id)
	if got := one(t, db, `SELECT count(*) FROM posts`); got != "0" {
		t.Fatalf("posts after cascade: %s", got)
	}

	st := db.Status()
	if st.SiteID != db.SiteID() || len(st.SiteID) != 32 || st.SchemaVersion != 2 || st.Version == 0 || len(st.Peers) != 0 {
		t.Fatalf("status: %+v", st)
	}
	if err := db.WaitSynced(context.Background()); err != nil {
		t.Fatal(err)
	}

	// The data and the identity survive a restart.
	site := db.SiteID()
	exec(t, db, `INSERT INTO users(id, name) VALUES('u2', 'bob')`)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if _, err := db.DB().Exec(`SELECT 1`); err == nil {
		t.Fatal("statement on a closed node succeeded")
	}
	db = open(t, dir)
	if db.SiteID() != site {
		t.Fatal("the site ID changed")
	}
	if got := one(t, db, `SELECT name FROM users`); got != "bob" {
		t.Fatalf("after reopen: %q", got)
	}
	if got := one(t, db, `SELECT v FROM cache`); got != "v" {
		t.Fatalf("local table after reopen: %q", got)
	}
}

func TestTransactions(t *testing.T) {
	db := open(t, t.TempDir())
	ctx := context.Background()

	tx, err := db.DB().BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(`INSERT INTO users(id) VALUES('a')`); err != nil {
		t.Fatal(err)
	}
	var n int
	if err := tx.QueryRow(`SELECT count(*) FROM users`).Scan(&n); err != nil || n != 1 {
		t.Fatalf("own write inside the transaction: %d, %v", n, err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if got := one(t, db, `SELECT count(*) FROM users`); got != "0" {
		t.Fatalf("after rollback: %s", got)
	}

	tx, err = db.DB().BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	if err != nil {
		t.Fatal(err)
	}
	stmt, err := tx.Prepare(`INSERT INTO users(id, name) VALUES(?, ?)`)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"a", "b", "c"} {
		if _, err := stmt.Exec(id, "n-"+id); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if got := one(t, db, `SELECT count(*) FROM users`); got != "3" {
		t.Fatalf("after commit: %s", got)
	}

	// A read-only transaction sees a stable snapshot and cannot write.
	ro, err := db.DB().BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := ro.QueryRow(`SELECT count(*) FROM users`).Scan(&n); err != nil || n != 3 {
		t.Fatalf("read-only: %d, %v", n, err)
	}
	exec(t, db, `INSERT INTO users(id) VALUES('d')`)
	if err := ro.QueryRow(`SELECT count(*) FROM users`).Scan(&n); err != nil || n != 3 {
		t.Fatalf("snapshot moved: %d, %v", n, err)
	}
	if _, err := ro.Exec(`DELETE FROM users`); err == nil {
		t.Fatal("write in a read-only transaction succeeded")
	}
	_ = ro.Rollback()

	if _, err := db.DB().BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadUncommitted}); !errors.Is(err, rdb.ErrIsolation) {
		t.Fatalf("isolation: %v", err)
	}

	// Prepared statements outside a transaction, with named arguments.
	q, err := db.DB().Prepare(`SELECT name FROM users WHERE id = :id`)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = q.Close() }()
	var name string
	if err := q.QueryRow(sql.Named("id", "b")).Scan(&name); err != nil || name != "n-b" {
		t.Fatalf("prepared: %q, %v", name, err)
	}
	// INSERT ... RETURNING goes through Query and still writes.
	if got := one(t, db, `INSERT INTO users(id, name) VALUES('e', 'eve') RETURNING name`); got != "eve" {
		t.Fatalf("returning: %q", got)
	}
}

func TestStatementsThatAreRefused(t *testing.T) {
	db := open(t, t.TempDir())
	for query, want := range map[string]error{
		`BEGIN`:                        rdb.ErrTxControl,
		`COMMIT`:                       rdb.ErrTxControl,
		`  rollback`:                   rdb.ErrTxControl,
		`CREATE TABLE t(a)`:            rdb.ErrSchemaChange,
		`DROP TABLE users`:             rdb.ErrSchemaChange,
		`ALTER TABLE users ADD x TEXT`: rdb.ErrSchemaChange,
		`PRAGMA foreign_keys = OFF`:    rdb.ErrNotAllowed,
		`VACUUM`:                       rdb.ErrNotAllowed,
		`ATTACH 'x' AS y`:              rdb.ErrNotAllowed,
	} {
		if _, err := db.DB().Exec(query); !errors.Is(err, want) {
			t.Errorf("%s: got %v, want %v", query, err, want)
		}
	}
}

func TestOpenErrors(t *testing.T) {
	bad := map[string][]rdb.Migration{
		"non-positive": {{Version: 0, SQL: "x"}},
		"more than":    {{Version: 1, SQL: "x"}, {Version: 1, SQL: "y"}},
		"no SQL":       {{Version: 1, SQL: " "}},
		"near":         {{Version: 1, SQL: "CREATE NONSENSE"}},
		"STRICT":       {{Version: 1, SQL: "CREATE TABLE t(id TEXT PRIMARY KEY)"}},
		"triggers": {{Version: 1, SQL: `CREATE TABLE t(id TEXT PRIMARY KEY, n INTEGER) STRICT, WITHOUT ROWID;
			CREATE TRIGGER count AFTER INSERT ON t BEGIN UPDATE t SET n = 1; END`}},
	}
	for want, ms := range bad {
		db, err := rdb.Open(t.TempDir(), rdb.WithMigrations(ms...))
		if err == nil {
			_ = db.Close()
			t.Errorf("%s: Open succeeded", want)
		} else if !strings.Contains(err.Error(), want) {
			t.Errorf("%s: got %v", want, err)
		}
	}

	// Released migrations must not change.
	dir := t.TempDir()
	db := open(t, dir)
	_ = db.Close()
	changed := append([]rdb.Migration{}, migrations...)
	changed[0].SQL += " "
	if _, err := rdb.Open(dir, rdb.WithMigrations(changed...)); !errors.Is(err, rdb.ErrMigration) {
		t.Fatalf("changed migration: %v", err)
	}
	// Unknown table settings are reported.
	if _, err := rdb.Open(t.TempDir(), rdb.WithMigrations(migrations...), rdb.WithTable("users", rdb.Counter("nope"))); err == nil {
		t.Fatal("counter on a missing column accepted")
	}
	// The listen address must be usable.
	if _, err := rdb.Open(t.TempDir(), rdb.WithMigrations(migrations...), rdb.WithListen("256.0.0.1:1")); err == nil {
		t.Fatal("bad listen address accepted")
	}
}

func TestClusterConverges(t *testing.T) {
	c := rdbtest.NewCluster(t, 3, options()...)
	a, b, d := c.Nodes[0], c.Nodes[1], c.Nodes[2]
	exec(t, a, `INSERT INTO users(id, name, email) VALUES('u1', 'ann', 'a@x')`)
	settle(t, c)

	// Different columns of one row, changed on different nodes.
	exec(t, a, `UPDATE users SET name = 'anna' WHERE id = 'u1'`)
	exec(t, b, `UPDATE users SET email = 'anna@x' WHERE id = 'u1'`)
	// A counter counts on every node.
	exec(t, a, `UPDATE users SET visits = visits + 1 WHERE id = 'u1'`)
	exec(t, b, `UPDATE users SET visits = visits + 2 WHERE id = 'u1'`)
	exec(t, d, `UPDATE users SET visits = visits - 1 WHERE id = 'u1'`)
	// A merged column keeps the largest value.
	exec(t, a, `UPDATE users SET best = 7 WHERE id = 'u1'`)
	exec(t, b, `UPDATE users SET best = 9 WHERE id = 'u1'`)
	exec(t, d, `UPDATE users SET best = 3 WHERE id = 'u1'`)
	// Local tables stay where they are.
	exec(t, a, `INSERT INTO cache VALUES('k', 'only on a')`)
	settle(t, c)

	for i, db := range c.Nodes {
		if got := one(t, db, `SELECT name, email, visits, best FROM users`); got != "anna anna@x 2 9" {
			t.Errorf("node %d: %q", i, got)
		}
	}
	if got := one(t, b, `SELECT count(*) FROM cache`); got != "0" {
		t.Fatalf("local table was replicated: %s rows", got)
	}

	st := a.Status()
	if len(st.Peers) != 2 || len(st.Readers) != 2 {
		t.Fatalf("status: %+v", st)
	}
	sort.Slice(st.Peers, func(i, j int) bool { return st.Peers[i].Addr < st.Peers[j].Addr })
	if p := st.Peers[0]; p.Addr != "node1" || p.SiteID != b.SiteID() || !p.Connected || p.Err != nil || p.LastContact.IsZero() {
		t.Fatalf("peer: %+v", p)
	}
	for _, r := range st.Readers {
		if r.Behind != 0 {
			t.Fatalf("reader behind after settling: %+v", r)
		}
	}
	if a.Addr() == nil || a.Addr().String() != "node0" {
		t.Fatalf("addr: %v", a.Addr())
	}
}

func TestConflictsAreRepairedAndReported(t *testing.T) {
	var mu sync.Mutex
	var seen []rdb.Conflict
	handler := rdb.WithConflictHandler(func(c rdb.Conflict) {
		mu.Lock()
		seen = append(seen, c)
		mu.Unlock()
	})
	c := rdbtest.NewCluster(t, 2, append(options(), handler)...)
	a, b := c.Nodes[0], c.Nodes[1]
	exec(t, a, `INSERT INTO users(id, name) VALUES('parent', 'p')`)
	settle(t, c)

	c.Network.Partition(c.Addr(0), c.Addr(1))
	// Both take the same email address.
	exec(t, a, `INSERT INTO users(id, email) VALUES('ua', 'same@x')`)
	time.Sleep(5 * time.Millisecond)
	exec(t, b, `INSERT INTO users(id, email) VALUES('ub', 'same@x')`)
	// One deletes a user, the other writes a post for that user.
	exec(t, a, `DELETE FROM users WHERE id = 'parent'`)
	exec(t, b, `INSERT INTO posts VALUES('orphan', 'parent', 't')`)
	c.Network.HealAll()
	settle(t, c)

	for i, db := range c.Nodes {
		if got := rows(t, db, `SELECT id FROM users ORDER BY id`); fmt.Sprint(got) != "[ua]" {
			t.Errorf("node %d users: %v", i, got)
		}
		if got := one(t, db, `SELECT count(*) FROM posts`); got != "0" {
			t.Errorf("node %d posts: %s", i, got)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	kinds := map[rdb.ConflictKind]rdb.Conflict{}
	for _, c := range seen {
		kinds[c.Kind] = c
	}
	u, ok := kinds[rdb.ConflictUnique]
	if !ok || u.Table != "users" || fmt.Sprint(u.Key) != "[ub]" || u.Row["email"] != "same@x" || u.At.IsZero() || u.Detail == "" {
		t.Fatalf("unique conflict: %+v (all: %+v)", u, seen)
	}
	f, ok := kinds[rdb.ConflictForeignKey]
	if !ok || f.Table != "posts" || fmt.Sprint(f.Key) != "[orphan]" {
		t.Fatalf("foreign key conflict: %+v (all: %+v)", f, seen)
	}
	// The same is in the table, on the node that made the repair.
	total := 0
	for _, db := range c.Nodes {
		total += len(rows(t, db, `SELECT tbl, kind, key, detail, data FROM rdb_conflicts`))
	}
	if total != len(seen) {
		t.Fatalf("%d rows in rdb_conflicts, %d calls of the handler", total, len(seen))
	}
}

func TestForget(t *testing.T) {
	c := rdbtest.NewCluster(t, 2, options()...)
	a, b := c.Nodes[0], c.Nodes[1]
	settle(t, c)
	ctx := context.Background()
	if err := a.Forget(ctx, "nonsense"); err == nil {
		t.Fatal("bad site ID accepted")
	}
	if err := a.Forget(ctx, a.SiteID()); err == nil {
		t.Fatal("a node dropped itself")
	}
	if err := a.Forget(ctx, b.SiteID()); err != nil {
		t.Fatal(err)
	}
	// Existing connections end at the next reconnect.
	c.Network.Partition(c.Addr(0), c.Addr(1))
	c.Network.HealAll()
	deadline := time.Now().Add(20 * time.Second)
	for {
		st := b.Status()
		if len(st.Peers) == 1 && errors.Is(st.Peers[0].Err, rdb.ErrStale) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("b was not turned away: %+v", st)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestSchemaSkew(t *testing.T) {
	c := rdbtest.NewCluster(t, 2, options()...)
	settle(t, c)
	c.Stop(1)
	next := rdb.Migration{Version: 3, SQL: `ALTER TABLE users ADD COLUMN age INTEGER`}
	c.Start(1, rdb.WithMigrations(next))
	exec(t, c.Nodes[1], `INSERT INTO users(id, age) VALUES('new', 4)`)
	deadline := time.Now().Add(20 * time.Second)
	for {
		st := c.Nodes[0].Status()
		if len(st.Peers) == 1 && errors.Is(st.Peers[0].Err, rdb.ErrNewerSchema) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the newer schema was not reported: %+v", st)
		}
		time.Sleep(5 * time.Millisecond)
	}
	c.Stop(0)
	c.Start(0, rdb.WithMigrations(next))
	settle(t, c)
	if got := one(t, c.Nodes[0], `SELECT age FROM users WHERE id = 'new'`); got != "4" {
		t.Fatalf("after the upgrade: %q", got)
	}
}

// testCert makes a certificate for 127.0.0.1 that is its own authority.
func testCert(t *testing.T) *tls.Config {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "rdb test"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		IPAddresses:           []net.IP{net.ParseIP("127.0.0.1")},
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(cert)
	return &tls.Config{
		Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}},
		RootCAs:      pool,
		ClientCAs:    pool,
		ClientAuth:   tls.RequireAndVerifyClientCert,
		MinVersion:   tls.VersionTLS13,
	}
}

func TestTCP(t *testing.T) {
	for name, cfg := range map[string]*tls.Config{"plain": nil, "tls": testCert(t)} {
		t.Run(name, func(t *testing.T) {
			var mu sync.Mutex
			var addrs []string
			peers := discovery.Func(func(context.Context) ([]string, error) {
				mu.Lock()
				defer mu.Unlock()
				return append([]string{}, addrs...), nil
			})
			var nodes []*rdb.DB
			for i := 0; i < 2; i++ {
				opts := []rdb.Option{rdb.WithListen("127.0.0.1:0"), rdb.WithPeers(peers), rdb.WithHeartbeat(100 * time.Millisecond)}
				if cfg != nil {
					opts = append(opts, rdb.WithTLS(cfg))
				}
				db := open(t, t.TempDir(), opts...)
				mu.Lock()
				addrs = append(addrs, db.Addr().String())
				mu.Unlock()
				nodes = append(nodes, db)
			}
			exec(t, nodes[0], `INSERT INTO users(id, name) VALUES('u1', 'over tcp')`)
			deadline := time.Now().Add(30 * time.Second)
			for len(rows(t, nodes[1], `SELECT 1 FROM users`)) == 0 {
				if time.Now().After(deadline) {
					t.Fatalf("the row did not arrive: %+v", nodes[1].Status())
				}
				time.Sleep(10 * time.Millisecond)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			if err := nodes[1].WaitSynced(ctx); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestTLSKeepsStrangersOut(t *testing.T) {
	inside := open(t, t.TempDir(), rdb.WithListen("127.0.0.1:0"), rdb.WithTLS(testCert(t)))
	exec(t, inside, `INSERT INTO users(id) VALUES('secret')`)
	// A node with another certificate cannot read.
	outside := open(t, t.TempDir(), rdb.WithTLS(testCert(t)), rdb.WithHeartbeat(50*time.Millisecond),
		rdb.WithPeers(discovery.Static(inside.Addr().String())))
	deadline := time.Now().Add(20 * time.Second)
	for {
		st := outside.Status()
		if len(st.Peers) == 1 && st.Peers[0].Err != nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("no error reported: %+v", st)
		}
		time.Sleep(5 * time.Millisecond)
	}
	if got := one(t, outside, `SELECT count(*) FROM users`); got != "0" {
		t.Fatal("a stranger read the data")
	}
}

func TestConcurrentUse(t *testing.T) {
	c := rdbtest.NewCluster(t, 3, options()...)
	exec(t, c.Nodes[0], `INSERT INTO users(id) VALUES('shared')`)
	settle(t, c)
	var wg sync.WaitGroup
	for i, db := range c.Nodes {
		for w := 0; w < 3; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for k := 0; k < 40; k++ {
					id := fmt.Sprintf("u-%d-%d-%d", i, w, k)
					if _, err := db.DB().Exec(`INSERT INTO users(id, name) VALUES(?, ?)`, id, "x"); err != nil {
						t.Error(err)
						return
					}
					if _, err := db.DB().Exec(`UPDATE users SET visits = visits + 1 WHERE id = 'shared'`); err != nil {
						t.Error(err)
						return
					}
					var n int
					if err := db.DB().QueryRow(`SELECT count(*) FROM users`).Scan(&n); err != nil {
						t.Error(err)
						return
					}
				}
			}()
		}
	}
	wg.Wait()
	settle(t, c)
	for i, db := range c.Nodes {
		if got := one(t, db, `SELECT count(*) FROM users`); got != "361" {
			t.Errorf("node %d: %s users", i, got)
		}
		if got := one(t, db, `SELECT visits FROM users WHERE id = 'shared'`); got != "360" {
			t.Errorf("node %d: %s visits", i, got)
		}
	}
}
