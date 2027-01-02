// Package replica keeps a store in step with the stores of other nodes.
//
// Every node dials every other node. On a connection the dialing node is
// the reader: it says how far it has read the other node's changes, and
// the other node, the sender, streams everything after that position and
// then every new change as it commits. The reader merges what it gets and
// confirms its position, which also tells the sender what the reader
// already has, so that changes are not sent to a node that got them from
// somewhere else.
package replica

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"sort"
	"sync"
	"time"

	"github.com/tpyle/rdb/internal/change"
	"github.com/tpyle/rdb/internal/store"
	"github.com/tpyle/rdb/internal/transport"
)

// Reasons a reader gives up on a sender.
var (
	// ErrSelf: the address belongs to this node.
	ErrSelf = errors.New("replica: the address is this node's own")
	// ErrNewerSchema: the other node has run migrations this node has
	// not; reading resumes once this node is upgraded.
	ErrNewerSchema = errors.New("replica: the other node has a newer schema")
	// ErrSchemaDiffers: both nodes ran the same number of migrations but
	// not the same ones.
	ErrSchemaDiffers = errors.New("replica: the other node has a different schema")
	// ErrStale: this node, or the other one, was away for longer than
	// the retention time and has been dropped. Its data may hold rows
	// whose deletion the others no longer remember, so it must start
	// again with an empty directory.
	ErrStale = errors.New("replica: node was dropped from the cluster after being away too long")
)

// Config configures a Replica. Zero durations and counts get defaults.
type Config struct {
	Store     *store.Store
	Transport transport.Transport
	// Listen makes the replica accept readers.
	Listen bool
	// Discover returns the addresses of the other nodes. It may include
	// this node's own address.
	Discover func(ctx context.Context) ([]string, error)
	// BatchRows is the number of rows sent per batch.
	BatchRows int
	// RelayDelay is how long a sender holds back changes that were not
	// written on it, to give the reader time to get them from the node
	// that wrote them and say so.
	RelayDelay time.Duration
	// Heartbeat is the interval of keep-alive messages; a connection
	// silent for four intervals is dropped.
	Heartbeat time.Duration
	// RetryMin and RetryMax bound the wait between connection attempts.
	RetryMin, RetryMax time.Duration
	// DiscoverEvery is the interval between calls of Discover.
	DiscoverEvery time.Duration
	// CleanEvery is the interval of housekeeping: dropping the records
	// of deleted rows that every node has seen, and dropping nodes that
	// have been away longer than Retention.
	CleanEvery time.Duration
	// Retention is how long a node may be away before it is dropped.
	Retention time.Duration
	// Logf, if set, receives notable events.
	Logf func(format string, args ...any)
}

func (c *Config) defaults() {
	def := func(d *time.Duration, v time.Duration) {
		if *d <= 0 {
			*d = v
		}
	}
	if c.BatchRows <= 0 {
		c.BatchRows = 1000
	}
	def(&c.RelayDelay, 20*time.Millisecond)
	def(&c.Heartbeat, time.Second)
	def(&c.RetryMin, 100*time.Millisecond)
	def(&c.RetryMax, 10*time.Second)
	def(&c.DiscoverEvery, 10*time.Second)
	def(&c.CleanEvery, 10*time.Minute)
	def(&c.Retention, 30*24*time.Hour)
	if c.Logf == nil {
		c.Logf = func(string, ...any) {}
	}
}

// flushEvery is how often a reader stores its position when it receives
// nothing but empty batches.
const flushEvery = time.Second

// PeerStatus describes reading from one address.
type PeerStatus struct {
	Addr string
	// Site is the node at the address, zero until first connected.
	Site      change.SiteID
	Connected bool
	// Error is the reason of the last failure, empty while connected.
	Error string
	// Cursor is how far that node's changes have been read.
	Cursor uint64
	// LastContact is when the node was last heard from.
	LastContact time.Time
}

// ReaderStatus describes a node that reads from this one.
type ReaderStatus struct {
	Site change.SiteID
	// Acked is this node's sequence number up to which the reader has
	// confirmed holding everything.
	Acked uint64
}

// Status is a snapshot of a Replica.
type Status struct {
	Peers   []PeerStatus
	Readers []ReaderStatus
}

// upstream is a node this one reads from. Fields are guarded by
// Replica.mu.
type upstream struct {
	addr   string
	cancel context.CancelFunc
	kick   chan struct{}

	site      change.SiteID
	connected bool
	// tried is the WaitSynced generation that was current when the
	// last failed attempt to connect began, plus one; zero before any
	// attempt has failed.
	tried       uint64
	self        bool
	err         string
	cursor      uint64
	base        uint64
	echoed      uint64
	lastContact time.Time
}

// downstream is a node that reads from this one. Fields are guarded by
// Replica.mu.
type downstream struct {
	site     change.SiteID
	marks    map[change.SiteID]uint64
	acked    uint64
	token    uint64
	tokenSeq uint64
	wake     context.CancelFunc
}

// Replica runs the connections of a node.
type Replica struct {
	cfg    Config
	st     *store.Store
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
	ln     net.Listener

	mu      sync.Mutex
	changed chan struct{} // closed and replaced on every state change
	marks   map[change.SiteID]uint64
	ups     map[string]*upstream
	downs   map[*downstream]struct{}
	// discovered is the WaitSynced generation that was current when
	// the last finished discovery began, plus one. Without discovery
	// it is never looked at.
	discovered uint64
	rediscover chan struct{}
	syncGen    uint64
	// lastMinAck is the position every member had confirmed at the
	// previous housekeeping run.
	lastMinAck uint64
}

// Start starts replication for cfg.Store.
func Start(cfg Config) (*Replica, error) {
	cfg.defaults()
	r := &Replica{
		cfg:        cfg,
		st:         cfg.Store,
		changed:    make(chan struct{}),
		rediscover: make(chan struct{}, 1),
		marks:      map[change.SiteID]uint64{},
		ups:        map[string]*upstream{},
		downs:      map[*downstream]struct{}{},
	}
	r.ctx, r.cancel = context.WithCancel(context.Background())
	peers, err := r.st.Peers(r.ctx)
	if err != nil {
		return nil, err
	}
	for _, p := range peers {
		r.marks[p.Site] = p.Mark
	}
	if cfg.Listen && cfg.Transport != nil {
		if r.ln, err = cfg.Transport.Listen(); err != nil {
			return nil, err
		}
		r.wg.Add(1)
		go r.accept()
	}
	if cfg.Discover != nil && cfg.Transport != nil {
		r.wg.Add(1)
		go r.discover()
	}
	r.wg.Add(1)
	go r.clean()
	return r, nil
}

// Addr returns the address the replica listens on, or nil.
func (r *Replica) Addr() net.Addr {
	if r.ln == nil {
		return nil
	}
	return r.ln.Addr()
}

// Close stops all connections and stores the confirmed positions.
func (r *Replica) Close() error {
	r.cancel()
	if r.ln != nil {
		_ = r.ln.Close()
	}
	r.wg.Wait()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return r.st.SaveAcks(ctx)
}

// notify wakes everything that waits for a state change. The caller
// holds r.mu.
func (r *Replica) notify() {
	close(r.changed)
	r.changed = make(chan struct{})
}

// sleep waits for d or until ctx ends, and reports whether d passed.
func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}

// Status returns the state of all connections.
func (r *Replica) Status() Status {
	r.mu.Lock()
	defer r.mu.Unlock()
	var s Status
	for _, u := range r.ups {
		if u.self {
			continue
		}
		s.Peers = append(s.Peers, PeerStatus{Addr: u.addr, Site: u.site, Connected: u.connected, Error: u.err, Cursor: u.cursor, LastContact: u.lastContact})
	}
	sort.Slice(s.Peers, func(i, j int) bool { return s.Peers[i].Addr < s.Peers[j].Addr })
	for d := range r.downs {
		s.Readers = append(s.Readers, ReaderStatus{Site: d.site, Acked: d.acked})
	}
	sort.Slice(s.Readers, func(i, j int) bool { return s.Readers[i].Site.String() < s.Readers[j].Site.String() })
	return s
}

// WaitSynced blocks until this node and the nodes it is connected to hold
// each other's changes as of the moment of the call: every connected node
// has sent all it had, and every connected reader has confirmed all this
// node had. Nodes that cannot be reached are not waited for.
func (r *Replica) WaitSynced(ctx context.Context) error {
	r.mu.Lock()
	r.syncGen++
	gen := r.syncGen
	target := r.st.Seq()
	for _, u := range r.ups {
		select {
		case u.kick <- struct{}{}:
		default:
		}
	}
	r.mu.Unlock()
	// Nodes may have appeared since discovery last ran.
	discovers := r.cfg.Discover != nil && r.cfg.Transport != nil
	select {
	case r.rediscover <- struct{}{}:
	default:
	}
	for {
		r.mu.Lock()
		done := !discovers || r.discovered > gen
		for _, u := range r.ups {
			if u.self {
				continue
			}
			if u.connected && u.echoed < gen || !u.connected && u.tried <= gen {
				done = false
			}
		}
		for d := range r.downs {
			if d.acked < target {
				done = false
			}
		}
		ch := r.changed
		r.mu.Unlock()
		if done {
			return nil
		}
		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		case <-r.ctx.Done():
			return store.ErrClosed
		}
	}
}

// discover keeps the set of upstreams equal to what Discover returns.
func (r *Replica) discover() {
	defer r.wg.Done()
	for {
		r.mu.Lock()
		gen := r.syncGen
		r.mu.Unlock()
		addrs, err := r.cfg.Discover(r.ctx)
		if err != nil {
			r.cfg.Logf("rdb: discovery failed: %v", err)
		} else {
			r.setPeers(addrs)
		}
		r.mu.Lock()
		r.discovered = gen + 1
		r.notify()
		r.mu.Unlock()
		pause := time.NewTimer(r.cfg.DiscoverEvery)
		select {
		case <-pause.C:
		case <-r.rediscover:
			pause.Stop()
		case <-r.ctx.Done():
			pause.Stop()
			return
		}
	}
}

func (r *Replica) setPeers(addrs []string) {
	want := make(map[string]bool, len(addrs))
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, addr := range addrs {
		want[addr] = true
		if _, ok := r.ups[addr]; ok {
			continue
		}
		ctx, cancel := context.WithCancel(r.ctx)
		u := &upstream{addr: addr, cancel: cancel, kick: make(chan struct{}, 1)}
		r.ups[addr] = u
		r.wg.Add(1)
		go r.read(ctx, u)
	}
	for addr, u := range r.ups {
		if !want[addr] {
			u.cancel()
			delete(r.ups, addr)
		}
	}
	r.notify()
}

// read connects to an upstream again and again.
func (r *Replica) read(ctx context.Context, u *upstream) {
	defer r.wg.Done()
	wait := r.cfg.RetryMin
	for {
		started := time.Now()
		r.mu.Lock()
		gen := r.syncGen
		r.mu.Unlock()
		err := r.session(ctx, u)
		r.mu.Lock()
		u.connected = false
		u.tried = gen + 1
		if err != nil {
			u.err = err.Error()
		}
		if errors.Is(err, ErrSelf) {
			u.self = true
		}
		r.notify()
		r.mu.Unlock()
		if ctx.Err() != nil || errors.Is(err, ErrSelf) {
			return
		}
		r.cfg.Logf("rdb: reading from %s stopped: %v", u.addr, err)
		switch {
		case errors.Is(err, ErrNewerSchema), errors.Is(err, ErrSchemaDiffers), errors.Is(err, ErrStale), errors.Is(err, store.ErrClockDrift):
			wait = r.cfg.RetryMax
		case time.Since(started) > 4*r.cfg.Heartbeat:
			wait = r.cfg.RetryMin
		}
		// Jitter keeps nodes from retrying in step. WaitSynced cuts
		// the wait short.
		pause := time.NewTimer(wait/2 + rand.N(wait/2+1))
		select {
		case <-pause.C:
		case <-u.kick:
			pause.Stop()
		case <-ctx.Done():
			pause.Stop()
			return
		}
		if wait *= 2; wait > r.cfg.RetryMax {
			wait = r.cfg.RetryMax
		}
	}
}

// handshake exchanges hellos on a fresh connection.
func (r *Replica) handshake(conn net.Conn) (hello, error) {
	ver, hash := r.st.SchemaVersion()
	_ = conn.SetDeadline(time.Now().Add(4 * r.cfg.Heartbeat))
	defer func() { _ = conn.SetDeadline(time.Time{}) }()
	if err := writeFrame(conn, frameHello, hello{Site: r.st.SiteID(), Schema: ver, Hash: hash}.encode()); err != nil {
		return hello{}, err
	}
	typ, payload, err := readFrame(conn)
	if err != nil {
		return hello{}, err
	}
	if typ == frameError {
		return hello{}, remoteError(payload)
	}
	if typ != frameHello {
		return hello{}, errCorrupt
	}
	return decodeHello(payload)
}

// remoteError turns an error frame into an error.
func remoteError(payload []byte) error {
	code, text, err := decodeError(payload)
	if err != nil {
		return err
	}
	switch code {
	case codeSchema:
		return fmt.Errorf("%w: %s", ErrNewerSchema, text)
	case codeStale:
		return ErrStale
	case codeReset:
		return errReset
	}
	return fmt.Errorf("replica: the other node reported: %s", text)
}

var errReset = errors.New("replica: the other node lost data; reading it again from the start")

// session runs one connection as the reader.
func (r *Replica) session(ctx context.Context, u *upstream) error {
	dctx, cancel := context.WithTimeout(ctx, 4*r.cfg.Heartbeat)
	conn, err := r.cfg.Transport.Dial(dctx, u.addr)
	cancel()
	if err != nil {
		return err
	}
	sctx, stop := context.WithCancel(ctx)
	defer stop()
	go func() {
		<-sctx.Done()
		_ = conn.Close()
	}()

	h, err := r.handshake(conn)
	if err != nil {
		return err
	}
	ver, hash := r.st.SchemaVersion()
	switch {
	case h.Site == r.st.SiteID():
		return ErrSelf
	case r.st.Forgotten(h.Site):
		return ErrStale
	case h.Schema > ver:
		return ErrNewerSchema
	case h.Schema == ver && h.Hash != hash:
		return ErrSchemaDiffers
	}

	var pos store.PeerState
	peers, err := r.st.Peers(sctx)
	if err != nil {
		return err
	}
	for _, p := range peers {
		if p.Site == h.Site {
			pos = p
		}
	}
	r.mu.Lock()
	u.site, u.connected, u.err = h.Site, true, ""
	u.cursor, u.base = pos.Cursor, pos.Base
	u.lastContact = time.Now()
	sub := subscribe{Since: pos.Cursor, Base: pos.Base, Marks: r.marksFor(h.Site)}
	_, recovering := sub.Marks[r.st.SiteID()]
	r.notify()
	r.mu.Unlock()
	if err := writeFrame(conn, frameSubscribe, sub.encode()); err != nil {
		return err
	}

	// From here on only this goroutine writes to the connection.
	go func() {
		tick := time.NewTicker(r.cfg.Heartbeat)
		defer tick.Stop()
		for {
			select {
			case <-tick.C:
			case <-u.kick:
			case <-sctx.Done():
				return
			}
			r.mu.Lock()
			a := ack{Base: u.base, Marks: r.marksFor(h.Site), Token: r.syncGen}
			r.mu.Unlock()
			_ = conn.SetWriteDeadline(time.Now().Add(4 * r.cfg.Heartbeat))
			if writeFrame(conn, frameAck, a.encode()) != nil {
				stop()
				return
			}
		}
	}()

	// Positions that came with empty batches are stored now and then
	// rather than each in a transaction of its own. Losing them in a
	// crash only means reading a little again.
	var pending *store.PeerUpdate
	lastFlush := time.Now()
	defer func() {
		if pending != nil {
			fctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			_, _ = r.st.Apply(fctx, &change.Batch{}, *pending)
			cancel()
		}
	}()
	in := patient{conn: conn, timeout: 4 * r.cfg.Heartbeat}
	for {
		typ, payload, err := readFrame(in)
		if err != nil {
			return err
		}
		switch typ {
		case frameBatch:
			m, err := decodeBatch(payload)
			if err != nil {
				return err
			}
			b, err := change.Decode(m.Data)
			if err != nil {
				return err
			}
			up := store.PeerUpdate{Site: h.Site, Upto: m.Upto, Mark: m.Mark, Inherit: m.Peers, Floor: m.Floor}
			if m.Head {
				up.Base = m.Upto
			}
			// A position is only kept for later while no rows came
			// with it. If applying rows fails, their position must
			// not be stored, or the rows would be skipped for good.
			merged := mergeUpdates(pending, up)
			pending = nil
			if len(b.Rows) > 0 || time.Since(lastFlush) > flushEvery {
				if _, err := r.st.Apply(sctx, b, *merged); err != nil {
					return err
				}
				lastFlush = time.Now()
			} else {
				pending = merged
			}
			if recovering && m.Head {
				// Everything the sender holds has arrived,
				// including writes of this node that it lost.
				if pending != nil {
					if _, err := r.st.Apply(sctx, &change.Batch{}, *pending); err != nil {
						return err
					}
					pending, lastFlush = nil, time.Now()
				}
				if err := r.st.MarkRecovered(sctx, h.Site); err != nil {
					return err
				}
				recovering = false
			}
			r.mu.Lock()
			u.cursor = m.Upto
			if m.Head {
				u.base = m.Upto
			}
			u.lastContact = time.Now()
			if m.Mark > r.marks[h.Site] {
				r.marks[h.Site] = m.Mark
			}
			for _, p := range m.Peers {
				if p.Site != r.st.SiteID() && p.Mark > r.marks[p.Site] {
					r.marks[p.Site] = p.Mark
				}
			}
			r.notify()
			r.mu.Unlock()
			select {
			case u.kick <- struct{}{}:
			default:
			}
		case framePing:
			token, err := decodePing(payload)
			if err != nil {
				return err
			}
			r.mu.Lock()
			if token > u.echoed {
				u.echoed = token
			}
			u.lastContact = time.Now()
			r.notify()
			r.mu.Unlock()
		case frameError:
			err := remoteError(payload)
			if errors.Is(err, errReset) {
				pending = nil
				if rerr := r.st.ResetCursor(sctx, h.Site); rerr != nil {
					return rerr
				}
			}
			return err
		default:
			return errCorrupt
		}
	}
}

// mergeUpdates combines the record of an earlier batch with a later one.
func mergeUpdates(old *store.PeerUpdate, next store.PeerUpdate) *store.PeerUpdate {
	if old == nil {
		return &next
	}
	if next.Base < old.Base {
		next.Base = old.Base
	}
	if next.Mark < old.Mark {
		next.Mark = old.Mark
	}
	if next.Floor < old.Floor {
		next.Floor = old.Floor
	}
	have := make(map[change.SiteID]int, len(next.Inherit))
	for i, p := range next.Inherit {
		have[p.Site] = i
	}
	for _, p := range old.Inherit {
		i, ok := have[p.Site]
		if !ok {
			next.Inherit = append(next.Inherit, p)
			continue
		}
		n := &next.Inherit[i]
		n.Base, n.Cursor, n.Mark = max(n.Base, p.Base), max(n.Cursor, p.Cursor), max(n.Mark, p.Mark)
	}
	return &next
}

// marksFor returns the marks to report to the node this one reads from.
// While this node may have lost writes of its own that the other node
// holds, they include an entry for this node itself, which makes the
// other node send those writes back. The caller holds r.mu.
func (r *Replica) marksFor(site change.SiteID) map[change.SiteID]uint64 {
	out := r.marksCopy()
	if limit, ok := r.st.Recovering(site); ok {
		out[r.st.SiteID()] = limit
	}
	return out
}

// marksCopy returns a copy of the marks. The caller holds r.mu.
func (r *Replica) marksCopy() map[change.SiteID]uint64 {
	out := make(map[change.SiteID]uint64, len(r.marks))
	for s, h := range r.marks {
		out[s] = h
	}
	return out
}

// accept serves the readers that connect.
func (r *Replica) accept() {
	defer r.wg.Done()
	for {
		conn, err := r.ln.Accept()
		if err != nil {
			if r.ctx.Err() != nil {
				return
			}
			r.cfg.Logf("rdb: accept failed: %v", err)
			if !sleep(r.ctx, r.cfg.RetryMin) {
				return
			}
			continue
		}
		r.wg.Add(1)
		go func() {
			defer r.wg.Done()
			if err := r.serve(conn); err != nil && r.ctx.Err() == nil {
				r.cfg.Logf("rdb: sending to %s stopped: %v", conn.RemoteAddr(), err)
			}
		}()
	}
}

// serve runs one connection as the sender.
func (r *Replica) serve(conn net.Conn) error {
	sctx, stop := context.WithCancel(r.ctx)
	defer stop()
	go func() {
		<-sctx.Done()
		_ = conn.Close()
	}()
	var lastSent time.Time
	// Once the reader has subscribed, writes have no deadline: a reader
	// that is busy applying a large batch does not take frames off the
	// connection for a while, and that must not end the session. A
	// reader that is gone is noticed by its confirmations, which stop
	// arriving.
	var wmu sync.Mutex
	subscribed := false
	write := func(typ byte, payload []byte) error {
		wmu.Lock()
		defer wmu.Unlock()
		deadline := time.Time{}
		if !subscribed {
			deadline = time.Now().Add(4 * r.cfg.Heartbeat)
		}
		_ = conn.SetWriteDeadline(deadline)
		lastSent = time.Now()
		return writeFrame(conn, typ, payload)
	}

	_ = conn.SetReadDeadline(time.Now().Add(4 * r.cfg.Heartbeat))
	typ, payload, err := readFrame(conn)
	if err != nil {
		return err
	}
	if typ != frameHello {
		return errCorrupt
	}
	h, err := decodeHello(payload)
	if err != nil {
		_ = write(frameError, encodeError(codeOther, err.Error()))
		return err
	}
	ver, hash := r.st.SchemaVersion()
	switch {
	case r.st.Forgotten(h.Site):
		_ = write(frameError, encodeError(codeStale, ""))
		return ErrStale
	case h.Schema < ver, h.Schema == ver && h.Hash != hash:
		// A reader must know every table and column the sender has.
		_ = write(frameError, encodeError(codeSchema, fmt.Sprintf("reader has schema version %d, sender %d", h.Schema, ver)))
		return nil
	}
	if err := write(frameHello, hello{Site: r.st.SiteID(), Schema: ver, Hash: hash}.encode()); err != nil {
		return err
	}
	if h.Site == r.st.SiteID() {
		return nil // this node dialed itself and will hang up
	}
	if typ, payload, err = readFrame(conn); err != nil {
		return err
	}
	if typ != frameSubscribe {
		return errCorrupt
	}
	sub, err := decodeSubscribe(payload)
	if err != nil {
		return err
	}

	d := &downstream{site: h.Site, marks: sub.Marks, wake: func() {}}
	r.mu.Lock()
	r.downs[d] = struct{}{}
	r.notify()
	r.mu.Unlock()
	defer func() {
		r.mu.Lock()
		delete(r.downs, d)
		r.notify()
		r.mu.Unlock()
	}()

	// Confirmations arrive on their own goroutine.
	go func() {
		defer stop()
		in := patient{conn: conn, timeout: 4 * r.cfg.Heartbeat}
		for {
			typ, payload, err := readFrame(in)
			if err != nil || typ != frameAck {
				return
			}
			a, err := decodeAck(payload)
			if err != nil {
				return
			}
			r.st.SetAcked(d.site, a.Base)
			r.mu.Lock()
			d.marks = a.Marks
			if a.Base > d.acked {
				d.acked = a.Base
			}
			if a.Token > d.token {
				d.token, d.tokenSeq = a.Token, r.st.Seq()
			}
			d.wake()
			r.notify()
			r.mu.Unlock()
		}
	}()

	wmu.Lock()
	subscribed = true
	wmu.Unlock()

	// The heartbeat runs beside the sending loop, because collecting a
	// large batch can take longer than the reader waits for a frame.
	go func() {
		tick := time.NewTicker(r.cfg.Heartbeat)
		defer tick.Stop()
		for {
			select {
			case <-tick.C:
			case <-sctx.Done():
				return
			}
			wmu.Lock()
			idle := time.Since(lastSent) >= r.cfg.Heartbeat
			wmu.Unlock()
			if idle && write(framePing, encodePing(0)) != nil {
				stop()
				return
			}
		}
	}()

	cursor, base := sub.Since, sub.Base
	var echoed uint64
	first, delayed := true, false
	for {
		r.mu.Lock()
		f := store.Filter{Peer: d.site, Marks: d.marks}
		r.mu.Unlock()
		ex, err := r.st.Extract(sctx, cursor, base, r.cfg.BatchRows, f)
		if errors.Is(err, store.ErrCursorAhead) {
			_ = write(frameError, encodeError(codeReset, ""))
			return nil
		}
		if err != nil {
			return err
		}
		if len(ex.Batch.Rows) > 0 && !ex.LocalOnly && !delayed {
			// Changes this node only passes on: the reader may be
			// getting them from their origin right now.
			delayed = true
			if !sleep(sctx, r.cfg.RelayDelay) {
				return nil
			}
			continue
		}
		delayed = false
		if len(ex.Batch.Rows) > 0 || ex.Upto > cursor || first {
			data, err := change.Encode(ex.Batch)
			if err != nil {
				return err
			}
			m := batchMsg{Upto: ex.Upto, Mark: ex.Mark, Floor: ex.Floor, Head: ex.Head, Peers: ex.Peers, Data: data}
			if err := write(frameBatch, m.encode()); err != nil {
				return err
			}
			first = false
		}
		cursor = ex.Upto
		if !ex.Head {
			continue
		}
		base = cursor

		// Everything is sent. Answer a pending token, then wait for a
		// new change, a confirmation or the heartbeat.
		wctx, cancel := context.WithTimeout(sctx, r.cfg.Heartbeat)
		r.mu.Lock()
		token, due := d.token, d.token > echoed && cursor >= d.tokenSeq
		d.wake = cancel
		r.mu.Unlock()
		if due {
			cancel()
			if err := write(framePing, encodePing(token)); err != nil {
				return err
			}
			echoed = token
			continue
		}
		err = r.st.WaitChange(wctx, cursor)
		cancel()
		if sctx.Err() != nil || errors.Is(err, store.ErrClosed) {
			return nil
		}
	}
}

// clean runs the housekeeping.
func (r *Replica) clean() {
	defer r.wg.Done()
	for sleep(r.ctx, r.cfg.CleanEvery) {
		if err := r.Clean(r.ctx); err != nil && r.ctx.Err() == nil {
			r.cfg.Logf("rdb: housekeeping failed: %v", err)
		}
	}
}

// Clean runs one round of housekeeping. It drops nodes that have been
// away for longer than the retention time, then drops the records of
// deleted rows that every remaining node had confirmed by the previous
// round. Waiting a round lets changes that were on their way when a
// confirmation was sent arrive first.
func (r *Replica) Clean(ctx context.Context) error {
	peers, err := r.st.Peers(ctx)
	if err != nil {
		return err
	}
	r.mu.Lock()
	connected := map[change.SiteID]bool{}
	for _, u := range r.ups {
		if u.connected {
			connected[u.site] = true
		}
	}
	for d := range r.downs {
		connected[d.site] = true
	}
	r.mu.Unlock()

	acked := r.st.AckedAll()
	members := map[change.SiteID]bool{}
	for site := range acked {
		members[site] = true
	}
	now := r.st.Clock().Now().Time()
	for _, p := range peers {
		if p.Seen > 0 && !connected[p.Site] && now.Sub(time.UnixMilli(p.Seen)) > r.cfg.Retention {
			r.cfg.Logf("rdb: dropping node %s, not seen since %s", p.Site, time.UnixMilli(p.Seen).Format(time.RFC3339))
			if err := r.st.Forget(ctx, p.Site); err != nil {
				return err
			}
			delete(members, p.Site)
			continue
		}
		members[p.Site] = true
	}

	minAck := r.st.Seq()
	for site := range members {
		if a := acked[site]; a < minAck {
			minAck = a
		}
	}
	r.mu.Lock()
	upto := r.lastMinAck
	r.lastMinAck = minAck
	r.mu.Unlock()
	if len(members) > 0 && upto > 0 {
		n, err := r.st.DropTombstones(ctx, upto)
		if err != nil {
			return err
		}
		if n > 0 {
			r.cfg.Logf("rdb: dropped the records of %d deleted rows", n)
		}
	}
	// The change log keeps an entry for every change; only the last one
	// of each row is still of use.
	if _, err := r.st.CompactLog(ctx); err != nil {
		return err
	}
	return r.st.SaveAcks(ctx)
}
