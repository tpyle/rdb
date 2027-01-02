package replica

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tpyle/rdb/internal/change"
	"github.com/tpyle/rdb/internal/hlc"
	"github.com/tpyle/rdb/internal/store"
	"github.com/tpyle/rdb/internal/transport"
)

const testSchema = `
CREATE TABLE users(id TEXT PRIMARY KEY, name TEXT, email TEXT UNIQUE) STRICT, WITHOUT ROWID;
CREATE TABLE posts(id TEXT PRIMARY KEY, author TEXT NOT NULL REFERENCES users(id) ON DELETE CASCADE, title TEXT) STRICT, WITHOUT ROWID;
`

var tables = []string{"users", "posts"}

// addrList is the list of node addresses that discovery reports.
type addrList struct {
	mu    sync.Mutex
	addrs []string
}

func (l *addrList) get() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string{}, l.addrs...)
}

func (l *addrList) set(addrs ...string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.addrs = addrs
}

func (l *addrList) add(addr string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.addrs = append(l.addrs, addr)
}

// node is a store with its replica on an in-memory network.
type node struct {
	t    *testing.T
	addr string
	dir  string
	net  *transport.Network
	all  *addrList
	st   *store.Store
	rep  *Replica
	migr []string
	// every overrides the interval of discovery.
	every time.Duration
	// heartbeat overrides the keep-alive interval.
	heartbeat time.Duration
	// clock replaces the system clock of the store.
	clock *hlc.Clock

	mu   sync.Mutex
	logs []string
}

func (n *node) config() Config {
	every := 20 * time.Millisecond
	if n.every > 0 {
		every = n.every
	}
	heartbeat := 50 * time.Millisecond
	if n.heartbeat > 0 {
		heartbeat = n.heartbeat
	}
	return Config{
		Store:         n.st,
		Transport:     n.net.Transport(n.addr),
		Listen:        true,
		Discover:      func(context.Context) ([]string, error) { return n.all.get(), nil },
		BatchRows:     50,
		RelayDelay:    2 * time.Millisecond,
		Heartbeat:     heartbeat,
		RetryMin:      5 * time.Millisecond,
		RetryMax:      40 * time.Millisecond,
		DiscoverEvery: every,
		CleanEvery:    time.Hour,
		Logf: func(format string, args ...any) {
			n.mu.Lock()
			n.logs = append(n.logs, fmt.Sprintf(format, args...))
			n.mu.Unlock()
		},
	}
}

// start opens the store and the replica.
func (n *node) start() {
	n.t.Helper()
	st, err := store.Open(context.Background(), store.Options{Dir: n.dir, Migrations: n.migr, ReadConns: 2, Clock: n.clock})
	if err != nil {
		n.t.Fatalf("open %s: %v", n.addr, err)
	}
	n.st = st
	if n.rep, err = Start(n.config()); err != nil {
		n.t.Fatalf("start %s: %v", n.addr, err)
	}
}

// log returns what the replica has reported so far.
func (n *node) log() string {
	n.mu.Lock()
	defer n.mu.Unlock()
	return strings.Join(n.logs, "\n")
}

func (n *node) stop() {
	if n.rep != nil {
		_ = n.rep.Close()
		_ = n.st.Close()
		n.rep = nil
	}
}

// cluster starts count nodes that know of each other.
func cluster(t *testing.T, count int) []*node {
	t.Helper()
	network := transport.NewNetwork()
	addrs := new(addrList)
	nodes := make([]*node, count)
	for i := range nodes {
		nodes[i] = &node{t: t, addr: fmt.Sprintf("node%d", i), dir: t.TempDir(), net: network, all: addrs, migr: []string{testSchema}}
		addrs.add(nodes[i].addr)
	}
	for _, n := range nodes {
		n.start()
		t.Cleanup(n.stop)
	}
	return nodes
}

func (n *node) exec(sql string, args ...any) {
	n.t.Helper()
	if err := n.tryExec(sql, args...); err != nil {
		n.t.Fatalf("%s: %s: %v", n.addr, sql, err)
	}
}

func (n *node) tryExec(sql string, args ...any) error {
	named := make([]driver.NamedValue, len(args))
	for i, a := range args {
		if v, ok := a.(int); ok {
			a = int64(v)
		}
		named[i] = driver.NamedValue{Ordinal: i + 1, Value: a}
	}
	_, err := n.st.Exec(context.Background(), sql, named)
	return err
}

func (n *node) dump() string {
	n.t.Helper()
	var lines []string
	for _, tb := range tables {
		rows, err := n.st.Query(context.Background(), "SELECT * FROM "+tb, nil)
		if err != nil {
			n.t.Fatal(err)
		}
		for {
			dest := make([]driver.Value, len(rows.Columns()))
			if err := rows.Next(dest); err == io.EOF {
				break
			} else if err != nil {
				n.t.Fatal(err)
			}
			lines = append(lines, fmt.Sprintf("%s %v", tb, dest))
		}
		_ = rows.Close()
	}
	sort.Strings(lines)
	return strings.Join(lines, "\n")
}

// settle waits until all running nodes have exchanged everything.
func settle(t *testing.T, nodes ...*node) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	// Merging can create new changes (repairs), so go round until a
	// full round changes nothing.
	for {
		before := make([]uint64, len(nodes))
		for i, n := range nodes {
			before[i] = n.st.Seq()
		}
		for _, n := range nodes {
			if err := n.rep.WaitSynced(ctx); err != nil {
				for _, m := range nodes {
					t.Logf("%s: %+v\n%s", m.addr, m.rep.Status(), m.log())
				}
				t.Fatalf("%s: wait: %v", n.addr, err)
			}
		}
		quiet := true
		for i, n := range nodes {
			quiet = quiet && before[i] == n.st.Seq()
		}
		if quiet {
			return
		}
	}
}

func requireSame(t *testing.T, nodes ...*node) {
	t.Helper()
	want := nodes[0].dump()
	for _, n := range nodes[1:] {
		if got := n.dump(); got != want {
			for _, m := range nodes {
				t.Logf("%s: %+v\n%s", m.addr, m.rep.Status(), m.log())
			}
			t.Fatalf("%s differs from %s\n--- %s\n%s\n--- %s\n%s", n.addr, nodes[0].addr, nodes[0].addr, want, n.addr, got)
		}
	}
}

// waitFor polls until cond holds.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// connected waits until every node reads from every other node.
func connected(t *testing.T, nodes ...*node) {
	t.Helper()
	waitFor(t, "connections", func() bool {
		for _, n := range nodes {
			st := n.rep.Status()
			up := 0
			for _, p := range st.Peers {
				if p.Connected {
					up++
				}
			}
			if up != len(nodes)-1 || len(st.Readers) != len(nodes)-1 {
				return false
			}
		}
		return true
	})
}

func TestTwoNodes(t *testing.T) {
	nodes := cluster(t, 2)
	a, b := nodes[0], nodes[1]
	a.exec(`INSERT INTO users(id, name) VALUES('u1', 'ann')`)
	b.exec(`INSERT INTO users(id, name) VALUES('u2', 'bob')`)
	settle(t, a, b)
	requireSame(t, a, b)
	if !strings.Contains(a.dump(), "u2") || !strings.Contains(b.dump(), "u1") {
		t.Fatalf("missing rows:\n%s", a.dump())
	}
	// Changes arrive without anyone asking.
	a.exec(`UPDATE users SET name = 'anna' WHERE id = 'u1'`)
	waitFor(t, "the update on b", func() bool { return strings.Contains(b.dump(), "anna") })

	st := a.rep.Status()
	if len(st.Peers) != 1 || !st.Peers[0].Connected || st.Peers[0].Site != b.st.SiteID() || st.Peers[0].Addr != "node1" {
		t.Fatalf("status of a: %+v", st)
	}
	if len(st.Readers) != 1 || st.Readers[0].Site != b.st.SiteID() {
		t.Fatalf("readers of a: %+v", st.Readers)
	}
	if a.rep.Addr().String() != "node0" {
		t.Fatalf("addr %v", a.rep.Addr())
	}
}

func TestMeshWithConcurrentWriters(t *testing.T) {
	nodes := cluster(t, 4)
	connected(t, nodes...)
	var wg sync.WaitGroup
	for i, n := range nodes {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for k := 0; k < 60; k++ {
				id := fmt.Sprintf("u%d", k%12)
				switch k % 5 {
				case 0, 1:
					_ = n.tryExec(`INSERT INTO users(id, name, email) VALUES(?, ?, ?)`, id, fmt.Sprintf("n%d-%d", i, k), fmt.Sprintf("mail%d", k%7))
				case 2:
					_ = n.tryExec(`UPDATE users SET name = ? WHERE id = ?`, fmt.Sprintf("n%d-%d", i, k), id)
				case 3:
					_ = n.tryExec(`INSERT INTO posts VALUES(?, ?, 't')`, fmt.Sprintf("p%d-%d", i, k), id)
				default:
					_ = n.tryExec(`DELETE FROM users WHERE id = ?`, id)
				}
			}
		}()
	}
	wg.Wait()
	settle(t, nodes...)
	requireSame(t, nodes...)
}

func TestPartitionAndHeal(t *testing.T) {
	nodes := cluster(t, 3)
	a, b, c := nodes[0], nodes[1], nodes[2]
	a.exec(`INSERT INTO users(id, name) VALUES('u1', 'ann')`)
	settle(t, nodes...)

	a.net.Partition("node0", "node1")
	a.net.Partition("node0", "node2")
	a.exec(`UPDATE users SET name = 'from a' WHERE id = 'u1'`)
	a.exec(`INSERT INTO users(id) VALUES('only-a')`)
	b.exec(`INSERT INTO users(id) VALUES('only-b')`)
	settle(t, b, c)
	if strings.Contains(c.dump(), "only-a") || !strings.Contains(c.dump(), "only-b") {
		t.Fatalf("during the partition c has:\n%s", c.dump())
	}
	waitFor(t, "a to notice", func() bool {
		for _, p := range a.rep.Status().Peers {
			if p.Connected || p.Error == "" {
				return false
			}
		}
		return true
	})

	a.net.HealAll()
	connected(t, nodes...)
	settle(t, nodes...)
	requireSame(t, nodes...)
	if !strings.Contains(c.dump(), "only-a") || !strings.Contains(c.dump(), "from a") {
		t.Fatalf("after healing c has:\n%s", c.dump())
	}
}

func TestChangesTravelThroughAThirdNode(t *testing.T) {
	nodes := cluster(t, 3)
	a, b, c := nodes[0], nodes[1], nodes[2]
	connected(t, nodes...)
	a.net.Partition("node0", "node2")
	a.exec(`INSERT INTO users(id) VALUES('via-b')`)
	waitFor(t, "the row on c", func() bool { return strings.Contains(c.dump(), "via-b") })
	c.exec(`INSERT INTO users(id) VALUES('back')`)
	waitFor(t, "the row on a", func() bool { return strings.Contains(a.dump(), "back") })
	_ = b
}

func TestWritesWhileBeingRead(t *testing.T) {
	nodes := cluster(t, 3)
	a := nodes[0]
	connected(t, nodes...)
	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 150; i++ {
				a.exec(`INSERT INTO users(id) VALUES(?)`, fmt.Sprintf("u%d-%d", w, i))
			}
		}()
	}
	wg.Wait()
	settle(t, nodes...)
	requireSame(t, nodes...)
	if got := strings.Count(nodes[2].dump(), "\n") + 1; got != 600 {
		t.Fatalf("%d rows arrived, want 600", got)
	}
}

func TestWaitSyncedRetriesUnreachableNodes(t *testing.T) {
	nodes := cluster(t, 2)
	a, b := nodes[0], nodes[1]
	// a starts first, so its first attempt to reach b may have failed.
	a.exec(`INSERT INTO users(id) VALUES('u1')`)
	b.exec(`INSERT INTO users(id) VALUES('u2')`)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := a.rep.WaitSynced(ctx); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(a.dump(), "u2") {
		t.Fatal("WaitSynced returned before a had read b")
	}
}

func TestWaitSyncedFindsNewNodes(t *testing.T) {
	addrs := new(addrList)
	addrs.set("node0")
	a := &node{t: t, addr: "node0", dir: t.TempDir(), net: transport.NewNetwork(), all: addrs, migr: []string{testSchema}, every: time.Hour}
	a.start()
	t.Cleanup(a.stop)
	waitFor(t, "the first discovery", func() bool {
		a.rep.mu.Lock()
		defer a.rep.mu.Unlock()
		return a.rep.discovered > 0
	})
	time.Sleep(30 * time.Millisecond) // let the next round begin its long wait
	b := &node{t: t, addr: "node1", dir: t.TempDir(), net: a.net, all: a.all, migr: a.migr}
	a.all.add(b.addr)
	b.start()
	t.Cleanup(b.stop)
	b.exec(`INSERT INTO users(id) VALUES('from-b')`)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := a.rep.WaitSynced(ctx); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(a.dump(), "from-b") {
		t.Fatal("WaitSynced did not look for new nodes")
	}
}

// copyDir copies the files of a node's directory.
func copyDir(t *testing.T, from, to string) {
	t.Helper()
	entries, err := os.ReadDir(from)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		data, err := os.ReadFile(filepath.Join(from, e.Name()))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(to, e.Name()), data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

// A node that loses its last transactions, as in a power failure, gets
// them back from the nodes that had read them.
func TestLostWritesComeBack(t *testing.T) {
	nodes := cluster(t, 3)
	a, b, c := nodes[0], nodes[1], nodes[2]
	a.exec(`INSERT INTO users(id, name) VALUES('kept', 'old name'), ('doomed', 'x')`)
	b.exec(`INSERT INTO users(id) VALUES('from-b')`)
	settle(t, nodes...)

	// This is the state a will fall back to.
	saved := t.TempDir()
	copyDir(t, a.dir, saved)

	a.exec(`INSERT INTO users(id, name) VALUES('lost', 'written just before the failure')`)
	a.exec(`UPDATE users SET name = 'new name' WHERE id = 'kept'`)
	a.exec(`DELETE FROM users WHERE id = 'doomed'`)
	a.exec(`INSERT INTO posts VALUES('p1', 'lost', 'post')`)
	settle(t, nodes...)
	want := b.dump()
	if !strings.Contains(want, "lost") || !strings.Contains(want, "new name") || strings.Contains(want, "doomed") {
		t.Fatalf("b before the failure:\n%s", want)
	}

	a.stop()
	if err := os.RemoveAll(a.dir); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(a.dir, 0o700); err != nil {
		t.Fatal(err)
	}
	copyDir(t, saved, a.dir)
	a.start()
	if strings.Contains(a.dump(), "lost") {
		t.Fatal("the test did not take a's writes away")
	}
	if _, ok := a.st.Recovering(b.st.SiteID()); !ok {
		t.Fatal("a does not know that it was not closed properly")
	}
	// Writes made after the failure are not confused with the lost ones.
	a.exec(`INSERT INTO users(id) VALUES('after')`)

	connected(t, nodes...)
	settle(t, nodes...)
	requireSame(t, nodes...)
	if got := a.dump(); !strings.Contains(got, "lost") || !strings.Contains(got, "new name") || strings.Contains(got, "doomed") || !strings.Contains(got, "p1") || !strings.Contains(got, "after") {
		t.Fatalf("a after recovery:\n%s", got)
	}
	for _, n := range []*node{b, c} {
		if _, ok := a.st.Recovering(n.st.SiteID()); ok {
			t.Fatalf("a is still recovering from %s", n.addr)
		}
	}

	// From here on a's own writes are not sent back to it any more,
	// also after a proper restart.
	a.stop()
	a.start()
	if _, ok := a.st.Recovering(b.st.SiteID()); ok {
		t.Fatal("recovery started again after a proper restart")
	}
	connected(t, nodes...)
	settle(t, nodes...)
	requireSame(t, nodes...)
}

func TestRestart(t *testing.T) {
	nodes := cluster(t, 2)
	a, b := nodes[0], nodes[1]
	a.exec(`INSERT INTO users(id) VALUES('u1')`)
	settle(t, a, b)
	b.stop()
	for i := 0; i < 120; i++ {
		a.exec(`INSERT INTO users(id) VALUES(?)`, fmt.Sprintf("while-down-%d", i))
	}
	b.start()
	b.exec(`INSERT INTO users(id) VALUES('after-restart')`)
	connected(t, a, b)
	settle(t, a, b)
	requireSame(t, a, b)
	if !strings.Contains(b.dump(), "while-down-119") {
		t.Fatal("b did not catch up")
	}
}

// A transaction that takes longer to collect and to apply than a
// connection may stay silent must still arrive.
func TestLargeTransactionReachesNodeThatWasAway(t *testing.T) {
	nodes := cluster(t, 2)
	a, b := nodes[0], nodes[1]
	settle(t, a, b)
	a.stop()
	b.stop()
	a.heartbeat, b.heartbeat = 10*time.Millisecond, 10*time.Millisecond
	a.start()
	a.exec(`INSERT INTO users(id)
		WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM c WHERE i < 5000)
		SELECT 'u' || i FROM c`)
	b.start()
	// With a heartbeat this short a session can end for other reasons
	// too, and settle does not wait for nodes that are not connected.
	// The race detector slows SQLite down many times, hence the long
	// limit.
	deadline := time.Now().Add(90 * time.Second)
	for {
		peers, err := b.st.Peers(context.Background())
		if err == nil && len(peers) > 0 && peers[0].Cursor >= a.st.Seq() {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the rows did not arrive\n%s\n%s", a.log(), b.log())
		}
		time.Sleep(20 * time.Millisecond)
	}
	settle(t, a, b)
	requireSame(t, a, b)
	if !strings.Contains(b.dump(), "u5000") {
		t.Fatalf("b did not get the rows\n%s", b.log())
	}
}

// A batch that a node refuses must stay unread: its position is not
// stored, so the rows are read again once the reason is gone.
func TestRefusedBatchIsNotSkipped(t *testing.T) {
	nodes := cluster(t, 2)
	a, b := nodes[0], nodes[1]
	settle(t, a, b)
	a.stop()
	a.clock = hlc.New(func() time.Time { return time.Now().Add(time.Hour) })
	a.start()
	connected(t, a, b)
	a.exec(`INSERT INTO users(id) VALUES('from-the-future')`)
	waitFor(t, "b to refuse the row", func() bool { return strings.Contains(b.log(), "too far in the future") })
	peers, err := b.st.Peers(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range peers {
		if p.Site == a.st.SiteID() && p.Cursor >= a.st.Seq() {
			t.Fatalf("b stored position %d for a, which is at %d, without holding the row", p.Cursor, a.st.Seq())
		}
	}
	if strings.Contains(b.dump(), "from-the-future") {
		t.Fatal("b took a row it should refuse")
	}
}

func TestLateJoinerTakesOverPositions(t *testing.T) {
	nodes := cluster(t, 2)
	a, b := nodes[0], nodes[1]
	for i := 0; i < 130; i++ {
		a.exec(`INSERT INTO users(id) VALUES(?)`, fmt.Sprintf("u%d", i))
	}
	settle(t, a, b)

	c := &node{t: t, addr: "node2", dir: t.TempDir(), net: a.net, all: a.all, migr: a.migr}
	a.all.add(c.addr)
	c.start()
	t.Cleanup(c.stop)
	all := []*node{a, b, c}
	connected(t, all...)
	settle(t, all...)
	requireSame(t, all...)
	peers, err := c.st.Peers(context.Background())
	if err != nil || len(peers) != 2 {
		t.Fatalf("positions of c: %+v, %v", peers, err)
	}
}

func TestOwnAddressInDiscovery(t *testing.T) {
	nodes := cluster(t, 1)
	a := nodes[0]
	waitFor(t, "a to recognise itself", func() bool {
		a.rep.mu.Lock()
		defer a.rep.mu.Unlock()
		u := a.rep.ups["node0"]
		return u != nil && u.self
	})
	if st := a.rep.Status(); len(st.Peers) != 0 || len(st.Readers) != 0 {
		t.Fatalf("status: %+v", st)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := a.rep.WaitSynced(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestAddressRemovedFromDiscovery(t *testing.T) {
	nodes := cluster(t, 2)
	a, b := nodes[0], nodes[1]
	connected(t, a, b)
	a.all.set("node0")
	waitFor(t, "the connection to close", func() bool {
		return len(a.rep.Status().Peers) == 0 && len(b.rep.Status().Readers) == 0
	})
}

func TestOlderSchemaDoesNotReadNewer(t *testing.T) {
	nodes := cluster(t, 2)
	a, b := nodes[0], nodes[1]
	settle(t, a, b)
	// b is upgraded first.
	b.stop()
	b.migr = []string{testSchema, `ALTER TABLE users ADD COLUMN age INTEGER`}
	b.start()
	b.exec(`INSERT INTO users(id, age) VALUES('new', 5)`)
	a.exec(`INSERT INTO users(id) VALUES('old')`)
	waitFor(t, "b to read a", func() bool { return strings.Contains(b.dump(), "old") })
	waitFor(t, "a to report the newer schema", func() bool {
		st := a.rep.Status()
		return len(st.Peers) == 1 && strings.Contains(st.Peers[0].Error, "newer schema")
	})
	if strings.Contains(a.dump(), "new") {
		t.Fatal("a read from a node with a newer schema")
	}
	// Once a is upgraded it catches up.
	a.stop()
	a.migr = b.migr
	a.start()
	connected(t, a, b)
	settle(t, a, b)
	requireSame(t, a, b)
}

func TestDifferentSchemaIsRefused(t *testing.T) {
	network := transport.NewNetwork()
	addrs := new(addrList)
	addrs.set("node0", "node1")
	a := &node{t: t, addr: "node0", dir: t.TempDir(), net: network, all: addrs, migr: []string{testSchema}}
	b := &node{t: t, addr: "node1", dir: t.TempDir(), net: network, all: addrs, migr: []string{testSchema + " "}}
	a.start()
	b.start()
	t.Cleanup(a.stop)
	t.Cleanup(b.stop)
	waitFor(t, "the refusal", func() bool {
		st := a.rep.Status()
		return len(st.Peers) == 1 && strings.Contains(st.Peers[0].Error, "schema") && !st.Peers[0].Connected
	})
}

func TestForgottenNodeIsTurnedAway(t *testing.T) {
	nodes := cluster(t, 2)
	a, b := nodes[0], nodes[1]
	settle(t, a, b)
	if err := a.st.Forget(context.Background(), b.st.SiteID()); err != nil {
		t.Fatal(err)
	}
	a.net.Partition("node0", "node1") // break the open connections
	a.net.HealAll()
	waitFor(t, "b to be told", func() bool {
		st := b.rep.Status()
		return len(st.Peers) == 1 && strings.Contains(st.Peers[0].Error, "dropped")
	})
	waitFor(t, "a to refuse b", func() bool {
		st := a.rep.Status()
		return len(st.Peers) == 1 && strings.Contains(st.Peers[0].Error, "dropped")
	})
}

func TestReaderAheadStartsOver(t *testing.T) {
	nodes := cluster(t, 2)
	a, b := nodes[0], nodes[1]
	a.exec(`INSERT INTO users(id) VALUES('u1')`)
	settle(t, a, b)
	// Pretend b has read further than a has ever written.
	b.stop()
	st, err := store.Open(context.Background(), store.Options{Dir: b.dir, Migrations: b.migr})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.Apply(context.Background(), &change.Batch{}, store.PeerUpdate{Site: a.st.SiteID(), Upto: 1 << 40, Base: 1 << 40}); err != nil {
		t.Fatal(err)
	}
	_ = st.Close()
	b.start()
	a.exec(`INSERT INTO users(id) VALUES('u2')`)
	waitFor(t, "b to read a again", func() bool { return strings.Contains(b.dump(), "u2") })
	settle(t, a, b)
	requireSame(t, a, b)
}

func TestCleanDropsDeletedRowRecords(t *testing.T) {
	nodes := cluster(t, 3)
	a := nodes[0]
	a.exec(`INSERT INTO users(id) VALUES('u1'), ('u2')`)
	a.exec(`DELETE FROM users WHERE id = 'u1'`)
	settle(t, nodes...)
	count := func() any {
		rows, err := a.st.Query(context.Background(), `SELECT count(*) FROM users__rdb_clock`, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = rows.Close() }()
		dest := make([]driver.Value, 1)
		_ = rows.Next(dest)
		return dest[0]
	}
	ctx := context.Background()
	// The first round only notes what everyone has confirmed.
	if err := a.rep.Clean(ctx); err != nil || count() != int64(2) {
		t.Fatalf("first round: %v, %v records", err, count())
	}
	if err := a.rep.Clean(ctx); err != nil || count() != int64(1) {
		t.Fatalf("second round: %v, %v records", err, count())
	}
	// The cluster still works afterwards.
	a.exec(`INSERT INTO users(id) VALUES('u1')`)
	settle(t, nodes...)
	requireSame(t, nodes...)
}

func TestCleanWaitsForNodesThatAreDown(t *testing.T) {
	nodes := cluster(t, 2)
	a, b := nodes[0], nodes[1]
	settle(t, a, b)
	b.stop()
	a.exec(`INSERT INTO users(id) VALUES('u1')`)
	a.exec(`DELETE FROM users WHERE id = 'u1'`)
	ctx := context.Background()
	for i := 0; i < 3; i++ {
		if err := a.rep.Clean(ctx); err != nil {
			t.Fatal(err)
		}
	}
	rows, _ := a.st.Query(ctx, `SELECT count(*) FROM users__rdb_clock`, nil)
	dest := make([]driver.Value, 1)
	_ = rows.Next(dest)
	_ = rows.Close()
	if dest[0] != int64(1) {
		t.Fatalf("the record was dropped although b has not seen the delete (%v records)", dest[0])
	}
}

func TestCleanDropsNodesAwayTooLong(t *testing.T) {
	nodes := cluster(t, 2)
	a, b := nodes[0], nodes[1]
	b.exec(`INSERT INTO users(id) VALUES('u1')`)
	settle(t, a, b)
	site := b.st.SiteID()
	b.stop()
	waitFor(t, "a to notice", func() bool { return len(a.rep.Status().Readers) == 0 && !a.rep.Status().Peers[0].Connected })
	a.rep.cfg.Retention = time.Nanosecond
	time.Sleep(5 * time.Millisecond)
	if err := a.rep.Clean(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !a.st.Forgotten(site) {
		t.Fatal("b was not dropped")
	}
}

func TestWaitSyncedEndsWithContextAndClose(t *testing.T) {
	nodes := cluster(t, 2)
	a, b := nodes[0], nodes[1]
	connected(t, a, b)
	// b stops answering but the connection stays up for a while.
	a.net.SetDelay(time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	a.exec(`INSERT INTO users(id) VALUES('u1')`)
	if err := a.rep.WaitSynced(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v", err)
	}
	done := make(chan error, 1)
	go func() { done <- a.rep.WaitSynced(context.Background()) }()
	time.Sleep(10 * time.Millisecond)
	a.net.SetDelay(0)
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		a.stop()
	}()
	select {
	case err := <-done:
		if err != nil && !errors.Is(err, store.ErrClosed) {
			t.Fatalf("WaitSynced: %v", err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("WaitSynced did not return")
	}
	<-stopped
	_ = b
}

func TestStartWithoutNetwork(t *testing.T) {
	st, err := store.Open(context.Background(), store.Options{Dir: t.TempDir(), Migrations: []string{testSchema}})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()
	r, err := Start(Config{Store: st})
	if err != nil {
		t.Fatal(err)
	}
	if r.Addr() != nil {
		t.Fatal("address without a listener")
	}
	if err := r.WaitSynced(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestListenFailure(t *testing.T) {
	nodes := cluster(t, 1)
	cfg := nodes[0].config() // same address again
	if _, err := Start(cfg); !errors.Is(err, transport.ErrAddrInUse) {
		t.Fatalf("got %v", err)
	}
}
