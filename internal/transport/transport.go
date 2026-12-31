// Package transport connects nodes. It offers TCP, with or without TLS,
// and an in-memory network for tests that can cut and delay connections.
package transport

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"sync"
	"time"
)

// Transport opens and accepts connections between nodes.
type Transport interface {
	// Listen starts accepting connections on the transport's address.
	Listen() (net.Listener, error)
	// Dial connects to the node at addr.
	Dial(ctx context.Context, addr string) (net.Conn, error)
}

// TCP is a Transport over TCP.
type TCP struct {
	// Addr is the address to listen on, for example ":7000".
	Addr string
	// TLS, if set, is used for both accepted and dialed connections. For
	// mutual TLS it holds the node's certificate, RootCAs to verify the
	// nodes it dials and ClientCAs with ClientAuth to verify the nodes
	// that dial it.
	TLS *tls.Config
}

// Listen implements Transport.
func (t *TCP) Listen() (net.Listener, error) {
	l, err := net.Listen("tcp", t.Addr)
	if err != nil {
		return nil, err
	}
	if t.TLS != nil {
		return tls.NewListener(l, t.TLS), nil
	}
	return l, nil
}

// Dial implements Transport.
func (t *TCP) Dial(ctx context.Context, addr string) (net.Conn, error) {
	if t.TLS == nil {
		var d net.Dialer
		return d.DialContext(ctx, "tcp", addr)
	}
	cfg := t.TLS.Clone()
	if cfg.ServerName == "" {
		if host, _, err := net.SplitHostPort(addr); err == nil {
			cfg.ServerName = host
		}
	}
	d := tls.Dialer{Config: cfg}
	return d.DialContext(ctx, "tcp", addr)
}

// Errors of the in-memory network.
var (
	ErrUnreachable = errors.New("transport: address is unreachable")
	ErrAddrInUse   = errors.New("transport: address already in use")
)

// Network is an in-memory network. Each node gets a Transport bound to
// its address with Transport. It is safe for concurrent use.
type Network struct {
	mu        sync.Mutex
	listeners map[string]*memListener
	cut       map[[2]string]bool
	conns     map[*memConn]struct{}
	delay     time.Duration
}

// NewNetwork returns an empty network.
func NewNetwork() *Network {
	return &Network{
		listeners: map[string]*memListener{},
		cut:       map[[2]string]bool{},
		conns:     map[*memConn]struct{}{},
	}
}

// Transport returns the transport of the node with address addr.
func (n *Network) Transport(addr string) Transport { return &memTransport{n: n, addr: addr} }

func pair(a, b string) [2]string {
	if a > b {
		a, b = b, a
	}
	return [2]string{a, b}
}

// Partition cuts the link between two addresses: open connections break
// and new ones fail until Heal.
func (n *Network) Partition(a, b string) {
	n.mu.Lock()
	n.cut[pair(a, b)] = true
	var broken []*memConn
	for c := range n.conns {
		if pair(c.local, c.remote) == pair(a, b) {
			broken = append(broken, c)
		}
	}
	n.mu.Unlock()
	for _, c := range broken {
		_ = c.Close()
	}
}

// Heal restores the link between two addresses.
func (n *Network) Heal(a, b string) {
	n.mu.Lock()
	delete(n.cut, pair(a, b))
	n.mu.Unlock()
}

// HealAll restores every link.
func (n *Network) HealAll() {
	n.mu.Lock()
	n.cut = map[[2]string]bool{}
	n.mu.Unlock()
}

// SetDelay makes every write wait d before it is delivered.
func (n *Network) SetDelay(d time.Duration) {
	n.mu.Lock()
	n.delay = d
	n.mu.Unlock()
}

type memTransport struct {
	n    *Network
	addr string
}

func (t *memTransport) Listen() (net.Listener, error) {
	t.n.mu.Lock()
	defer t.n.mu.Unlock()
	if _, ok := t.n.listeners[t.addr]; ok {
		return nil, ErrAddrInUse
	}
	l := &memListener{n: t.n, addr: t.addr, incoming: make(chan net.Conn), done: make(chan struct{})}
	t.n.listeners[t.addr] = l
	return l, nil
}

func (t *memTransport) Dial(ctx context.Context, addr string) (net.Conn, error) {
	t.n.mu.Lock()
	l := t.n.listeners[addr]
	blocked := t.n.cut[pair(t.addr, addr)]
	t.n.mu.Unlock()
	if l == nil || blocked {
		return nil, ErrUnreachable
	}
	near, far := net.Pipe()
	client := &memConn{Conn: near, n: t.n, local: t.addr, remote: addr}
	server := &memConn{Conn: far, n: t.n, local: addr, remote: t.addr}
	select {
	case l.incoming <- server:
	case <-l.done:
		return nil, ErrUnreachable
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	t.n.mu.Lock()
	t.n.conns[client] = struct{}{}
	t.n.conns[server] = struct{}{}
	t.n.mu.Unlock()
	return client, nil
}

type memListener struct {
	n        *Network
	addr     string
	incoming chan net.Conn
	done     chan struct{}
	once     sync.Once
}

func (l *memListener) Accept() (net.Conn, error) {
	select {
	case c := <-l.incoming:
		return c, nil
	case <-l.done:
		return nil, net.ErrClosed
	}
}

func (l *memListener) Close() error {
	l.once.Do(func() {
		close(l.done)
		l.n.mu.Lock()
		delete(l.n.listeners, l.addr)
		l.n.mu.Unlock()
	})
	return nil
}

func (l *memListener) Addr() net.Addr { return memAddr(l.addr) }

type memAddr string

func (a memAddr) Network() string { return "mem" }
func (a memAddr) String() string  { return string(a) }

// memConn is one end of an in-memory connection.
type memConn struct {
	net.Conn
	n             *Network
	local, remote string
}

func (c *memConn) Write(p []byte) (int, error) {
	c.n.mu.Lock()
	delay := c.n.delay
	c.n.mu.Unlock()
	if delay > 0 {
		time.Sleep(delay)
	}
	return c.Conn.Write(p)
}

func (c *memConn) Close() error {
	c.n.mu.Lock()
	delete(c.n.conns, c)
	c.n.mu.Unlock()
	return c.Conn.Close()
}

func (c *memConn) LocalAddr() net.Addr  { return memAddr(c.local) }
func (c *memConn) RemoteAddr() net.Addr { return memAddr(c.remote) }
