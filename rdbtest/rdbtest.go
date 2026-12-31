// Package rdbtest helps to test programs that use rdb: it runs several
// nodes in one process on a network that lives in memory and can be cut
// and healed, and it checks merge functions against the rules they must
// obey.
package rdbtest

import (
	"context"
	"fmt"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/tpyle/rdb"
	"github.com/tpyle/rdb/discovery"
	"github.com/tpyle/rdb/internal/transport"
)

// Network connects nodes within one process.
type Network struct{ n *transport.Network }

// NewNetwork returns a network with no nodes on it.
func NewNetwork() *Network { return &Network{n: transport.NewNetwork()} }

// Transport returns the network as seen by the node with the given
// address, for rdb.WithTransport. An address is any name that is unique
// on the network.
func (n *Network) Transport(addr string) rdb.Transport { return n.n.Transport(addr) }

// Partition cuts the connection between two addresses, in both
// directions, until Heal or HealAll.
func (n *Network) Partition(a, b string) { n.n.Partition(a, b) }

// Heal undoes Partition for two addresses.
func (n *Network) Heal(a, b string) { n.n.Heal(a, b) }

// HealAll undoes every Partition.
func (n *Network) HealAll() { n.n.HealAll() }

// SetDelay makes every message take this long to arrive.
func (n *Network) SetDelay(d time.Duration) { n.n.SetDelay(d) }

// Cluster is a set of nodes on one Network that all know each other.
type Cluster struct {
	// Network connects the nodes.
	Network *Network
	// Nodes holds the nodes; node i has the address Addr(i).
	Nodes []*rdb.DB

	tb    testing.TB
	dir   string
	opts  []rdb.Option
	addrs []string
}

// NewCluster starts n nodes with the given options, each with its own
// directory under tb.TempDir(). The nodes are closed when the test ends.
func NewCluster(tb testing.TB, n int, opts ...rdb.Option) *Cluster {
	tb.Helper()
	c := &Cluster{Network: NewNetwork(), tb: tb, dir: tb.TempDir(), opts: opts}
	for i := 0; i < n; i++ {
		c.addrs = append(c.addrs, fmt.Sprintf("node%d", i))
	}
	c.Nodes = make([]*rdb.DB, n)
	for i := range c.Nodes {
		c.Start(i)
	}
	tb.Cleanup(func() {
		for _, db := range c.Nodes {
			if db != nil {
				_ = db.Close()
			}
		}
	})
	return c
}

// Addr returns the address of node i on the network.
func (c *Cluster) Addr(i int) string { return c.addrs[i] }

// Stop closes node i. Its data stays, and Start brings it back.
func (c *Cluster) Stop(i int) {
	c.tb.Helper()
	if c.Nodes[i] == nil {
		return
	}
	if err := c.Nodes[i].Close(); err != nil {
		c.tb.Fatalf("rdbtest: close node %d: %v", i, err)
	}
	c.Nodes[i] = nil
}

// Start opens node i, which must be new or stopped. Options given here
// come after the options of the cluster.
func (c *Cluster) Start(i int, opts ...rdb.Option) {
	c.tb.Helper()
	all := []rdb.Option{
		rdb.WithHeartbeat(100 * time.Millisecond),
	}
	all = append(all, c.opts...)
	all = append(all, opts...)
	all = append(all,
		rdb.WithTransport(c.Network.Transport(c.addrs[i])),
		rdb.WithPeers(discovery.Static(c.addrs...)),
	)
	db, err := rdb.Open(filepath.Join(c.dir, c.addrs[i]), all...)
	if err != nil {
		c.tb.Fatalf("rdbtest: open node %d: %v", i, err)
	}
	c.Nodes[i] = db
}

// Settle waits until the running nodes that can reach each other hold
// the same data and nothing is on its way any more.
func (c *Cluster) Settle(ctx context.Context) error {
	// Merging can lead to further changes, when a node repairs a
	// constraint, so go round until a whole round changes nothing.
	for {
		before := c.versions()
		for i, db := range c.Nodes {
			if db == nil {
				continue
			}
			if err := db.WaitSynced(ctx); err != nil {
				return fmt.Errorf("rdbtest: node %d: %w", i, err)
			}
		}
		if reflect.DeepEqual(before, c.versions()) {
			return nil
		}
	}
}

func (c *Cluster) versions() []uint64 {
	out := make([]uint64, len(c.Nodes))
	for i, db := range c.Nodes {
		if db != nil {
			out[i] = db.Status().Version
		}
	}
	return out
}

// CheckMerge tests a merge function against the rules that make all
// nodes arrive at the same value: for every combination of the given
// values it must be commutative, associative and idempotent, and it must
// return the same result when called again. Give it values of the kind
// the column holds, including nil if the column can be NULL, and include
// values that are equal, values that overlap and values that differ. It
// returns nil if no rule is broken, otherwise an error that names the
// rule and the values.
func CheckMerge(fn rdb.MergeFunc, values ...any) error {
	eq := reflect.DeepEqual
	for _, a := range values {
		for _, b := range values {
			first, again := fn(a, b), fn(a, b)
			if !eq(first, again) {
				return fmt.Errorf("rdbtest: not deterministic: f(%#v, %#v) = %#v, then %#v", a, b, first, again)
			}
		}
	}
	for _, a := range values {
		if got := fn(a, a); !eq(got, a) {
			return fmt.Errorf("rdbtest: not idempotent: f(%#v, %#v) = %#v", a, a, got)
		}
	}
	for _, a := range values {
		for _, b := range values {
			if ab, ba := fn(a, b), fn(b, a); !eq(ab, ba) {
				return fmt.Errorf("rdbtest: not commutative: f(%#v, %#v) = %#v but f(%#v, %#v) = %#v", a, b, ab, b, a, ba)
			}
		}
	}
	for _, a := range values {
		for _, b := range values {
			for _, c := range values {
				left, right := fn(fn(a, b), c), fn(a, fn(b, c))
				if !eq(left, right) {
					return fmt.Errorf("rdbtest: not associative: f(f(%#v, %#v), %#v) = %#v but f(%#v, f(%#v, %#v)) = %#v", a, b, c, left, a, b, c, right)
				}
			}
		}
	}
	return nil
}
